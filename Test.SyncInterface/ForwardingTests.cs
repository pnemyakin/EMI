using System.Collections.Concurrent;
using System.Buffers.Binary;
using EMI;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[RpcContract]
public interface IRelay
{
    Task<int> Ask(int value, Client caller, ForwardingContext context, CancellationToken token);
    Task Confirm(ForwardingContext context);
    void Publish(int value, ForwardingContext context);
    [Fast, OneWay] Task Push(int value);
    [Ordered(4), OneWay] Task OrderedEvent(int value);
}

[TestClass]
public sealed class ForwardingTests
{
    private sealed class Destination : IRelay
    {
        internal readonly ConcurrentDictionary<int, (Client Caller, long? Origin, TaskCompletionSource<int> Reply)> Started = [];
        internal readonly ConcurrentQueue<(long? Origin, int Value)> Posted = [];
        public Task<int> Ask(int value, Client caller, ForwardingContext context, CancellationToken token)
        {
            var answer = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            if (!Started.TryAdd(value, (caller, context.OriginalSender, answer))) throw new InvalidOperationException();
            return answer.Task.WaitAsync(token);
        }
        public Task Confirm(ForwardingContext context)
        {
            Posted.Enqueue((context.OriginalSender, -1));
            return Task.CompletedTask;
        }
        public void Publish(int value, ForwardingContext context) => Posted.Enqueue((context.OriginalSender, value));
        public Task OrderedEvent(int value) => Push(value);
        public Task Push(int value) { Posted.Enqueue((null, value)); return Task.CompletedTask; }
    }

    private sealed class Room : IAsyncDisposable
    {
        internal readonly Loop Wire = new();
        internal readonly Server Host;
        internal readonly List<Client> Users = [];
        internal readonly List<Client> Peers = [];
        internal readonly List<Link> Links = [];
        internal Room(NetworkOptions? options = null)
        {
            Host = new Server(Wire.Service, Config, options ?? Quiet);
            Host.Start("room");
        }
        internal async Task Join(string name)
        {
            var user = new Client(Wire.Service, Config, Quiet);
            Users.Add(user);
            Assert.IsTrue(await user.Connect(name));
            Peers.Add(await Host.Accept());
            Links.Add(Wire.Last);
            Wire.Last.Sent.Clear();
            Wire.Last.Peer.Sent.Clear();
        }
        public async ValueTask DisposeAsync()
        {
            await Task.WhenAll(Users.Select(u => u.CloseAsync()));
            await Host.DisposeAsync();
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task ForwardingNotifiesEveryDistinctLiveDestinationExceptSender()
    {
        await using var room = new Room();
        foreach (var name in new[] { "sender", "gone", "viewer" }) await room.Join(name);
        var sink = new Destination();
        using var bind = IRelayRpc.Bind(room.Users[2], sink);
        var stale = room.Peers[1];
        await stale.CloseAsync();
        var sender = room.Peers[0];
        var targets = room.Host.Clients.Append(stale).Append(room.Peers[2]).Select(p => new ForwardTarget(p)).ToArray();
        using var route = sender.Forward(IRelayRpc.Description(), (_, _, _) => targets);
        IRelayRpc.Remote(room.Users[0]).Publish(42);
        await Until(() => sink.Posted.Count == 1 && sender.Load.Running == 0);
        Assert.AreEqual((sender.Id, 42), sink.Posted.Single());
        Assert.IsTrue(room.Links[0].Peer.Sent.IsEmpty);
        Assert.IsTrue(sender.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task FullForwardingQueueOnlyClosesTheAffectedGuaranteedDestination()
    {
        await using var room = new Room(Quiet with { Limits = new() { SendQueue = 1 } });
        foreach (var name in new[] { "source", "slow", "ready" }) await room.Join(name);
        var slow = room.Peers[1];
        var other = room.Peers[2];
        var sink = new Destination();
        using var receiving = IRelayRpc.Bind(room.Users[2], sink);
        using var handling = IRelayRpc.Bind(room.Users[1], new Destination());
        using var route = room.Peers[0].Forward(IRelayRpc.Description(), (_, _, _) => [new(slow), new(other)]);
        var warnings = new ConcurrentQueue<RpcWarning>();
        room.Host.Warning += warnings.Enqueue;
        var wire = room.Links[1].Peer;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        wire.SendHook = async (data, _, token) =>
        {
            if (entered.TrySetResult()) await release.Task.WaitAsync(token);
            wire.Deliver(data.ToArray());
        };
        try
        {
            var proxy = IRelayRpc.Remote(room.Users[0]);
            await proxy.OrderedEvent(10);
            await entered.Task;
            await Until(() => sink.Posted.Count == 1 && other.Load.Sending == 0);
            await proxy.Push(20);
            await Until(() => sink.Posted.Count == 2 && other.Load.Sending == 0 && slow.Load.FastSkipped > 0);
            Assert.IsTrue(slow.IsConnect);
            await proxy.OrderedEvent(11);
            await Until(() => sink.Posted.Count == 3 && !slow.IsConnect && !warnings.IsEmpty);
            Assert.AreEqual(DisconnectCode.GuaranteeLost, slow.DisconnectReason!.Code);
            Assert.IsTrue(warnings.Any(w => w.Recipient == slow.Id &&
                w.Exception is RpcException { Code: RpcError.RpcBusy }));
            CollectionAssert.AreEqual(new[] { 10, 20, 11 }, sink.Posted.Select(p => p.Value).ToArray());
            Assert.IsTrue(room.Peers[0].IsConnect && other.IsConnect);
        }
        finally { release.TrySetResult(); wire.SendHook = null; }
    }

    [TestMethod, Timeout(15000)]
    public async Task ReverseRepliesOverlappingIdsAndWrongConnection()
    {
        await using var room = new Room();
        await room.Join("alice");
        await room.Join("bob");
        await room.Join("cara");
        var a = room.Peers[0];
        var b = room.Peers[1];
        var c = room.Peers[2];
        var game = new Destination();
        using var bind = IRelayRpc.Bind(room.Users[1], game);
        using var fromA = a.Forward(IRelayRpc.Description(), (_, _, _) => [new(b)]);
        using var fromC = c.Forward(IRelayRpc.Description(), (_, _, _) => [new(b)]);
        var proxyA = IRelayRpc.Remote(room.Users[0]);
        var proxyC = IRelayRpc.Remote(room.Users[2]);
        var first = proxyA.Ask(1);
        var second = proxyC.Ask(2);
        await Until(() => game.Started.Count == 2);
        long RequestId(Link link) => BinaryPrimitives.ReadInt64LittleEndian(link.Sent.Single().AsSpan(2));
        Assert.AreEqual(RequestId(room.Links[0]), RequestId(room.Links[2]));
        Assert.AreSame(room.Users[1], game.Started[1].Caller);
        Assert.AreSame(room.Users[1], game.Started[2].Caller);
        Assert.AreEqual(a.Id, game.Started[1].Origin);
        Assert.AreEqual(c.Id, game.Started[2].Origin);
        byte[]? held = null;
        room.Links[1].Intercept = bytes => { held = bytes; return true; };
        game.Started[2].Reply.SetResult(22);
        await Until(() => held != null);
        room.Links[1].Intercept = null;
        room.Links[0].Deliver(held!); // a reply with the right number on a different connection
        await proxyA.Confirm();
        Assert.IsFalse(first.IsCompleted || second.IsCompleted);
        Assert.AreEqual(2, b.Load.PendingReplies);
        room.Links[1].Deliver(held!);
        Assert.AreEqual(22, await second);
        Assert.IsFalse(first.IsCompleted);
        game.Started[1].Reply.SetResult(11);
        Assert.AreEqual(11, await first);
        room.Links[1].Deliver(held!);
        proxyC.Publish(88);
        await Until(() => game.Posted.Count == 2 && b.Load.PendingReplies == 0);
        CollectionAssert.AreEqual(new (long?, int)[] { (a.Id, -1), (c.Id, 88) }, game.Posted.ToArray());
        await Until(() => room.Host.BufferedBytes == 0);
    }

    [TestMethod, Timeout(15000)]
    public async Task LimitTimeoutRejoinAndSourceDisconnectNeverReplay()
    {
        await using var room = new Room(Quiet with
        {
            ReplyTimeout = TimeSpan.FromMilliseconds(500), Limits = new() { PendingForwards = 1 }
        });
        await room.Join("alice");
        await room.Join("bob");
        var target = room.Peers[1];
        var proxy = IRelayRpc.Remote(room.Users[0]);
        using var route = room.Peers[0].Forward(IRelayRpc.Description(), (_, _, _) => [new(target)]);
        await Rejected(proxy.Ask(0), RpcError.HandlerNotRegistered);
        var previous = new Destination();
        using var bind = IRelayRpc.Bind(room.Users[1], previous);
        var first = proxy.Ask(1);
        await Until(() => previous.Started.ContainsKey(1));
        await Rejected(proxy.Ask(2), RpcError.RpcBusy);
        Assert.IsFalse(previous.Started.ContainsKey(2));
        await Rejected(first, RpcError.HandlerTimeout);
        await Until(() => target.Load.PendingReplies == 0);
        byte[]? late = null;
        room.Links[1].Intercept = data => { late = data; return true; };
        previous.Started[1].Reply.SetResult(101);
        await Until(() => late != null);
        room.Links[1].Intercept = null;

        var pending = proxy.Ask(3);
        await Until(() => previous.Started.ContainsKey(3));
        await room.Users[1].CloseAsync();
        await Rejected(pending, RpcError.RouteUnavailable);
        await room.Join("bob");
        target = room.Peers[2];
        var current = new Destination();
        using var replacement = IRelayRpc.Bind(room.Users[2], current);
        var fresh = proxy.Ask(4);
        await Until(() => current.Started.ContainsKey(4));
        room.Links[1].Deliver(late!);
        Assert.IsFalse(fresh.IsCompleted);
        current.Started[4].Reply.SetResult(44);
        Assert.AreEqual(44, await fresh);
        Assert.AreEqual(1, current.Started.Count);
        var abandoned = proxy.Ask(5);
        await Until(() => current.Started.ContainsKey(5));
        await room.Users[0].CloseAsync();
        await Assert.ThrowsExceptionAsync<IOException>(() => abandoned);
        await Until(() => target.Load.PendingReplies == 0);
        current.Started[5].Reply.SetResult(55);
        await Until(() => room.Host.BufferedBytes == 0);
        Assert.IsTrue(target.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task FastOneWayKeepsEverySkippedIdWhenOnlySomePeersCanSend()
    {
        await using var room = new Room(Quiet with { Limits = new() { SendQueue = 1 } });
        var targets = new Destination[5];
        var bindings = new List<IDisposable>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            for (int i = 0; i < targets.Length; ++i)
            {
                await room.Join($"user{i}");
                targets[i] = new Destination();
                bindings.Add(IRelayRpc.Bind(room.Users[i], targets[i]));
                if ((i & 1) != 0) continue;
                var wire = room.Links[i].Peer;
                wire.SendHook = async (data, _, token) =>
                {
                    await release.Task.WaitAsync(token);
                    wire.Deliver(data.ToArray());
                };
                IRelayRpc.Remote(room.Peers[i]).Publish(37);
            }
            var proxy = IRelayRpc.Broadcast(room.Peers);
            Task sent = proxy.Push(42);
            await Assert.ThrowsExceptionAsync<IOException>(() => sent);
            var expected = new[] { 0, 2, 4 }.Select(i => $"Recipient {room.Peers[i].Id}").ToArray();
            CollectionAssert.AreEquivalent(expected, sent.Exception!.InnerExceptions.Select(e => e.Message).ToArray());
            await Until(() => targets[1].Posted.Count == 1 && targets[3].Posted.Count == 1);
            release.SetResult();
            await Until(() => targets.All(t => t.Posted.Count == 1) && room.Host.BufferedBytes == 0);
            for (int i = 0; i < targets.Length; ++i)
            {
                bool full = (i & 1) == 0;
                Assert.AreEqual(full ? 1L : 0L, room.Peers[i].Load.FastSkipped);
                Assert.AreEqual(full ? 37 : 42, targets[i].Posted.Single().Value);
            }
        }
        finally
        {
            foreach (var link in room.Links) link.Peer.SendHook = null;
            release.TrySetResult();
            foreach (var binding in bindings) binding.Dispose();
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task FastAdmissionFiltersBeforePackingAndKeepsOtherRecipients()
    {
        await using var room = new Room(Quiet with { Limits = new() { SendQueue = 1 } });
        await room.Join("one");
        await room.Join("two");
        var recipients = room.Peers;
        var one = new Destination();
        var two = new Destination();
        using var a = IRelayRpc.Bind(room.Users[0], one);
        using var b = IRelayRpc.Bind(room.Users[1], two);
        var gates = new[] { new TaskCompletionSource(), new TaskCompletionSource() };
        for (int i = 0; i < 2; i++)
        {
            int index = i;
            var link = room.Links[i].Peer;
            link.SendHook = async (data, _, token) =>
            {
                await gates[index].Task.WaitAsync(token);
                link.Deliver(data.ToArray());
            };
        }
        var group = IRelayRpc.Broadcast(recipients);
        var fast = IMovementRpc.Broadcast(recipients);
        group.Publish(17);
        try
        {
            Assert.IsTrue(recipients.All(c => c.Load.Sending == 1));
#if EMI_PROFILE
            using var trace = NetworkProfiler.Start();
#endif
            fast.Preview(1);
            await Rejected(group.Push(2), RpcError.RpcBusy);
            Assert.IsTrue(recipients.All(c => c.Load.FastSkipped == 2));
#if EMI_PROFILE
            Assert.AreEqual(0, trace.Stop().Methods.Count);
#endif
            gates[1].SetResult();
            await Until(() => recipients[1].Load.Sending == 0 && two.Posted.Count == 1);
            var failure = Assert.ThrowsException<AggregateException>(() => group.Publish(18));
            Assert.AreEqual(1, failure.InnerExceptions.Count);
            StringAssert.Contains(failure.InnerExceptions.Single().Message, recipients[0].Id.ToString());
            await Until(() => two.Posted.Count == 2 && recipients[1].Load.Sending == 0);
            await Assert.ThrowsExceptionAsync<IOException>(() => group.Push(3));
            await Until(() => two.Posted.Count == 3);
            Assert.AreEqual(3, two.Posted.Last().Value);
            Assert.IsTrue(one.Posted.IsEmpty);
        }
        finally { foreach (var gate in gates) gate.TrySetResult(); }
        await Until(() => one.Posted.Count == 1 && room.Host.BufferedBytes == 0);
        Assert.AreEqual(17, one.Posted.Single().Value);
    }
}
