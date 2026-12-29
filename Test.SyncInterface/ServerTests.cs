using EMI;
using EMI.NetTCP;
using EMI.NetUDP;
using EMI.Network;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass]
public sealed class ServerTests
{
    [TestMethod, Timeout(15000)]
    public async Task ReconnectCreatesFreshSessionAndReusesDialSettings()
    {
        await using var pair = new Pair();
        var original = pair.Local;
        Assert.AreEqual(0, original.SendByteSpeed);
        await pair.Open();
        var old = pair.Proxy;
        await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => original.ReconnectAsync());
        Assert.AreEqual(1f, original.DeliveredRate);
        await original.CloseAsync();
        await pair.Peer.Completion;
        Assert.AreEqual(0f, original.DeliveredRate);
        var game = new Movement();
        await using var second = await original.ReconnectAsync(c => IMovementRpc.Bind(c, game));
        var peer = await pair.Server.Accept();
        Assert.AreSame(original.Configuration, second.Configuration);
        Assert.AreNotEqual(original.Id, second.Id);
        Assert.AreEqual("player", peer.Peer.Source);
        Assert.AreEqual(7, await IMovementRpc.Remote(peer).Health(2));
        Assert.ThrowsException<IOException>(() => old.Move(1, 0, 0, 0));
        Assert.IsTrue(second.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task PerSourceLimitIncludesExistingSessionsAcrossListenersAndReleasesSlots()
    {
        using var first = new Loop();
        using var second = new Loop();
        await using var server = new Server(Config, Quiet, new() { MaxConnectionsPerSource = 1 });
        using var a = server.Listen(first.Service, "a", "first");
        using var b = server.Listen(second.Service, "b", "second");
        await using var client = new Client(first.Service, Config, Quiet);
        Assert.AreEqual(default(ClockSnapshot), client.Clock);
        Assert.IsTrue(await client.Connect("user"));
        var peer = await server.Accept();
        var denied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        second.Created = link => link.Peer.OnDispose = () => denied.TrySetResult();
        var raw = second.Service.GetNewClient();
        Assert.IsTrue(await raw.Connect("user", default));
        await denied.Task.WaitAsync(TimeSpan.FromSeconds(3));
        raw.Disconnect("done");
        second.Created = null;
        Assert.AreEqual(1, server.Clients.Count);
        await peer.CloseAsync();
        await using var next = new Client(second.Service, Config, Quiet);
        Assert.IsTrue(await next.Connect("user"));
        Assert.AreEqual("second", (await server.Accept()).Peer.Transport);
    }

    [TestMethod, Timeout(15000)]
    public async Task SessionFactoryMayRejectAfterHandshakeWithoutLeakingTheSourceSlot()
    {
        using var wire = new Loop();
        int calls = 0;
        var refused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var server = new Server<Session>(Config, client =>
        {
            int number = Interlocked.Increment(ref calls);
            if (number == 1) client.CloseAsync().GetAwaiter().GetResult();
            return new(client, number);
        }, Quiet, new() { MaxConnectionsPerSource = 1, MaxConnections = 1 });
        server.AdmissionFailed += (_, _) => refused.TrySetResult();
        server.Listen(wire.Service, "room", "external");
        await using var first = new Client(wire.Service, Config, Quiet);
        await first.Connect("same-source");
        await refused.Task.WaitAsync(TimeSpan.FromSeconds(3));
        Assert.AreEqual(0, server.Clients.Count);
        await using var second = new Client(wire.Service, Config, Quiet);
        Assert.IsTrue(await second.Connect("same-source"));
        Assert.AreEqual(2, server.Session(await server.Accept()).Number);
    }

    [TestMethod, Timeout(20000)]
    public async Task SingleAdmissionSlotThreeTransportsTwoSessionsOneAddressSpace()
    {
        using var loop = new Loop();
        int number = 0;
        var options = Quiet with { UseCompression = true };
        await using var server = new Server<Session>(Config, c => new(c, Interlocked.Increment(ref number)),
            options, new() { MaxHandshakes = 1 });
        using var tcp = server.Listen(NetTCPService.Service, "127.0.0.1#42310", "tcp");
        using var udp = server.Listen(NetUDPService.Service, "127.0.0.1#42310", "udp");
        using var external = server.Listen(loop.Service, "room", "friends");
        var door = new Door();
        using var shared = IDoorRpc.Share(server, door);
        await using var first = new Client(loop.Service, Config, Quiet);
        await using var second = new Client(NetUDPService.Service, Config, options);
        await using var third = new Client(NetTCPService.Service, Config, options);
        Assert.IsTrue(await first.Connect("alice"));
        var a = await server.Accept();
        Assert.IsTrue(await second.Connect("127.0.0.1#42310"));
        var b = await server.Accept();
        Assert.IsTrue(await third.Connect("127.0.0.1#42310"));
        var c = await server.Accept();
        CollectionAssert.AreEqual(new[] { "friends", "udp", "tcp" }, server.Clients.Select(x => x.Peer.Transport).ToArray());
        Assert.AreEqual("alice", a.Peer.Source);
        Assert.IsFalse(a.Settings.Compression);
        Assert.IsTrue(b.Settings.Compression && c.Settings.Compression);
        Assert.AreEqual(3, server.Session(c).Number);
        Assert.ThrowsException<InvalidOperationException>(() => IDoorRpc.Bind(first, door));
        var one = IDoorRpc.Remote(first).Enter();
        var two = IDoorRpc.Remote(second).Enter();
        await Until(() => door.Arrival.Count == 2);
        door.Arrival[2].SetResult();
        Assert.AreEqual(2, await two);
        Assert.IsFalse(one.IsCompleted);
        door.Arrival[1].SetResult();
        Assert.AreEqual(1, await one);

        var recipient = new Movement();
        using var destination = IMovementRpc.Bind(second, recipient);
        using var routeA = a.Forward(IMovementRpc.Description(), (_, _, _) => [new(b)]);
        using var routeC = c.Forward(IMovementRpc.Description(), (_, _, _) => [new(b)]);
        Assert.IsTrue(b.Inspect(IDoorRpc.Description()).All(i => i.Shared && i.Registered && !i.Forwarded));
        Assert.IsTrue(a.Inspect(IMovementRpc.Description()).All(i => !i.Shared && i.Registered && i.Forwarded));
        Assert.IsTrue(second.Inspect(IMovementRpc.Description()).All(i => !i.Shared && i.Registered && !i.Forwarded));
        var proxyA = IMovementRpc.Remote(first, routeA.Address);
        var proxyC = IMovementRpc.Remote(third, routeC.Address);
        var results = await Task.WhenAll(proxyA.Relay(7), proxyC.Relay(8));
        CollectionAssert.AreEqual(new[] { 7, 8 }, results);
        Assert.AreEqual(17, await proxyA.Relay(17));
        Assert.AreEqual(a.Id, recipient.Origin);
        Assert.AreSame(second, recipient.Immediate);
        proxyC.Move(81, 1, 2, 3);
        await Until(() => recipient.Calls.Contains(81));
        Assert.AreEqual("large".PadRight(8000), await proxyA.Echo("large".PadRight(8000)));
        var lost = proxyA.Wait(41);
        await recipient.Entered.Task;
        await second.CloseAsync(DisconnectCode.Normal, "leave");
        await Rejected(lost, RpcError.RouteUnavailable);
        await Until(() => server.Clients.Count == 2 && b.Load.PendingReplies == 0);
        await Rejected(proxyC.Open(), RpcError.RouteUnavailable);
        Assert.IsTrue(a.IsConnect && c.IsConnect);
        await server.StopAsync();
        await server.StopAsync();
        await Until(() => server.BufferedBytes == 0);
        Assert.AreEqual(0, server.Clients.Count);
        Assert.AreEqual(DisconnectCode.ServerStopped, first.DisconnectReason!.Code);
        await Assert.ThrowsExceptionAsync<System.Threading.Channels.ChannelClosedException>(() => server.Accept());
    }

    [TestMethod, Timeout(15000)]
    public async Task WaitingOnTheSharedSendLimitResumesWhenAnotherClientDrains()
    {
        using var loop = new Loop();
        await using var server = new Server(loop.Service, Config, Quiet, new() { Limits = new() { SendQueue = 1 } });
        server.Start("room");
        await using var first = new Client(loop.Service, Config, Quiet);
        await using var second = new Client(loop.Service, Config, Quiet);
        await first.Connect("one");
        var a = await server.Accept();
        var firstLink = loop.Last.Peer;
        await second.Connect("two");
        var b = await server.Accept();
        var gameA = new Movement();
        var gameB = new Movement();
        using var h1 = IMovementRpc.Bind(first, gameA);
        using var h2 = IMovementRpc.Bind(second, gameB);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        firstLink.SendHook = async (data, _, token) =>
        {
            await hold.Task.WaitAsync(token);
            firstLink.Deliver(data.ToArray());
        };
        var taskA = IMovementRpc.Remote(a).Upload([1]);
        var proxyB = IMovementRpc.Remote(b);
        var taskB = proxyB.Upload([2]);
        Assert.IsFalse(taskB.IsCompleted);
        Assert.ThrowsException<RpcException>(() => proxyB.Move(9, 1, 2, 3));
        hold.SetResult();
        await Task.WhenAll(taskA, taskB).WaitAsync(TimeSpan.FromSeconds(4));
        await Task.WhenAll(gameA.Entered.Task, gameB.Entered.Task);
        gameA.Release.SetResult();
        gameB.Release.SetResult();
        await Until(() => server.BufferedBytes == 0);
        Assert.AreEqual(0, b.Load.PendingReplies);
    }

    [TestMethod, Timeout(15000)]
    public async Task PerClientRightsAndShutdown()
    {
        await using var p = new Pair();
        await p.Open();
        await using var other = new Client(p.Loop.Service, Config, Quiet);
        await other.Connect("guest");
        var guest = await p.Server.Accept();
        var game = new Movement();
        var old = IMovementRpc.Bind(p.Peer, game);
        var before = p.Local.Configuration.Hash;
        await p.Proxy.Open();
        await Rejected(IMovementRpc.Remote(other).Open(), RpcError.HandlerNotRegistered);
        Assert.IsFalse(guest.Inspect(IMovementRpc.Description()).Any(x => x.Registered));
        old.Dispose();
        var replacement = IMovementRpc.Bind(p.Peer, game);
        await Rejected(p.Proxy.Open(), RpcError.HandlerNotRegistered);
        await IMovementRpc.Remote(p.Local, replacement.Address).Open();
        Assert.AreEqual(2, game.Calls.Count);
        Assert.AreEqual(before, p.Peer.Configuration.Hash);
        Assert.AreEqual(before, guest.Configuration.Hash);
        await p.Server.StopAsync();
        Assert.IsFalse(replacement.Active);
    }

    [TestMethod, Timeout(15000)]
    public async Task DeniedAndMultipleRecipientsDoNotCreateRequests()
    {
        await using var p = new Pair();
        await p.Open();
        using var deny = p.Peer.Forward(IMovementRpc.Description(), (_, _, _) => []);
        await Rejected(p.Proxy.Open(), RpcError.RouteDenied);
        Assert.AreEqual(0, p.Peer.Load.PendingReplies);
        Assert.ThrowsException<InvalidOperationException>(() => p.Local.Forward(IMovementRpc.Description(), (_, _, _) => []));
        // The generated group deliberately excludes requests. Manual targets enforce it at runtime too.
        var description = IMovementRpc.Description();
        int request = description.Methods.Select((m, i) => (m, i)).Single(x => x.m.Signature == "Open()").i;
        var group = RpcTarget.Group([p.Local, p.Peer], description);
        Assert.ThrowsException<InvalidOperationException>(() => group.CheckSend(request));
        deny.Dispose();
        using var invalid = p.Peer.Forward(IMovementRpc.Description(), (_, _, _) => [new(p.Peer)]);
        await Rejected(IMovementRpc.Remote(p.Local, invalid.Address).Open(), RpcError.RouteUnavailable);
    }

    [TestMethod, Timeout(15000)]
    public async Task HandlerTimeoutBeforeReturningTaskAndBusyCostsOneSlot()
    {
        await using var p = new Pair(Quiet with { Limits = new() { RunningCalls = 1 } });
        await p.Open();
        var shut = new SlowDoor();
        using var registration = IBlockingRpc.Bind(p.Peer, shut, options: new() { ExecutionTimeout = TimeSpan.FromMilliseconds(100) });
        var proxy = IBlockingRpc.Remote(p.Local);
        var hung = proxy.Start();
        try
        {
            await shut.Entered.Task;
            await Rejected(hung, RpcError.HandlerTimeout);
            await Rejected(proxy.Start(), RpcError.RpcBusy);
            Assert.AreEqual(1, p.Peer.Load.Running);
        }
        finally { shut.Release.Set(); }
        await Until(() => p.Peer.Load.Running == 0);
        await proxy.Start();
        Assert.AreEqual(3, p.Link.Peer.Sent.Count);
    }
}

[RpcContract]
public interface IBlocking { Task Start(); }

public sealed class SlowDoor : IBlocking
{
    public readonly ManualResetEventSlim Release = new();
    public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public Task Start()
    {
        Entered.TrySetResult();
        Release.Wait(5000);
        return Task.CompletedTask;
    }
}
