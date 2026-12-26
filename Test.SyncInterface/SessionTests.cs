using System.Buffers;
using System.Collections.Concurrent;
using System.Globalization;
using EMI;
using EMI.Generated;
using EMI.Handshake;
using EMI.MyException;
using EMI.NGC;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.SyncInterface;

[TestClass]
public sealed class SessionTests
{
    internal static readonly NetworkConfiguration Config = new NetworkConfigurationBuilder()
        .AddModule(Test_SyncInterfaceContracts.Instance).Build();
    internal static readonly NetworkOptions Quiet = new() { PingMode = PingMode.Off };

    internal sealed class Pair : IAsyncDisposable
    {
        internal readonly Loop Loop = new();
        internal readonly Server Server;
        internal readonly Client Local;
        internal Client Peer = null!;
        internal Link Link => Loop.Last;
        internal IMovementProxy Proxy => IMovementRpc.Remote(Local);
        internal Pair(NetworkOptions? options = null, NetworkOptions? local = null, ServerOptions? limits = null)
        {
            Server = new(Loop.Service, Config, options ?? Quiet, limits);
            Local = new(Loop.Service, Config, local ?? options ?? Quiet);
            Server.Start("external");
        }
        internal async Task Open()
        {
            Assert.IsTrue(await Local.Connect("player"));
            Peer = await Server.Accept().WaitAsync(TimeSpan.FromSeconds(3));
            Link.Sent.Clear();
            Link.Peer.Sent.Clear();
        }
        public async ValueTask DisposeAsync()
        {
            await Local.DisposeAsync();
            await Server.DisposeAsync();
        }
    }

    internal static async Task Until(Func<bool> ready)
    {
        using var limit = new CancellationTokenSource(5000);
        while (!ready()) await Task.Delay(1, limit.Token);
    }

    internal static async Task Rejected(Task task, RpcError reason)
    {
        var error = await Assert.ThrowsExceptionAsync<RpcException>(async () => await task.WaitAsync(TimeSpan.FromSeconds(4)));
        Assert.AreEqual(reason, error.Code);
    }

    [TestMethod, Timeout(15000)]
    public async Task MoveAndMixedCalls()
    {
        await using var p = new Pair();
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        proxy.Move(23, 1, 2, 3);
        await Until(() => game.Calls.Count == 1);
        var wire = p.Link.Sent.Single();
        Assert.AreEqual(18, wire.Length);
        Assert.AreEqual("170000000000803F0000004000004040", Convert.ToHexString(wire.AsSpan(2)));
        Assert.AreEqual(23, game.Calls.Single());
        Assert.AreEqual(0, p.Link.Peer.Sent.Count);
        Assert.AreEqual(7, await proxy.Health(2));
        Assert.AreEqual("Привет", await proxy.Echo("Привет"));
        await proxy.Upload([2, 3]);
        await game.Entered.Task;
        Assert.AreEqual(0, p.Local.Load.PendingReplies);
        Assert.AreEqual(0L, p.Peer.Load.QueuedBytes);
        Assert.AreEqual(3, game.Bytes![1]);
        var waiting = proxy.Wait(9);
        await Until(() => p.Peer.Load.Running == 2);
        Assert.IsFalse(waiting.IsCompleted);
        game.Release.SetResult();
        await waiting;
        proxy.Peek(new RpcBytes([77]));
        await Until(() => game.Calls.Contains(77));
        using var a = new RawBuffer(1);
        using var b = new RawBuffer(2);
        a.Span[0] = 4;
        b.Span[0] = 5;
        b.Span[1] = 6;
        using var result = await proxy.RoundTrip(a, b);
        Assert.AreEqual("040506", Convert.ToHexString(result.Span));
    }

    [TestMethod, Timeout(15000)]
    public async Task ReplacementRejectsQueuedAndLateCalls()
    {
        await using var p = new Pair();
        await p.Open();
        var proxy = p.Proxy;
        int missing = 0;
        p.Peer.Warning += w => { if (w.Error == RpcError.HandlerNotRegistered) Interlocked.Increment(ref missing); };
        await Rejected(proxy.Open(), RpcError.HandlerNotRegistered);
        var game = new Movement();
        var pump = new PumpDispatcher();
        var binding = IMovementRpc.Bind(p.Peer, game, options: new() { Dispatcher = pump });
        Assert.ThrowsException<InvalidOperationException>(() => IMovementRpc.Bind(p.Peer, new Movement()));
        var accepted = proxy.Open();
        await Until(() => pump.PendingCount == 1);
        pump.Pump();
        await accepted;
        var queued = proxy.Open();
        await Until(() => pump.PendingCount == 1);
        byte[]? held = null;
        p.Link.Intercept = bytes => { held = bytes; return true; };
        var late = proxy.Open();
        await Until(() => held != null);
        p.Link.Intercept = null;
        binding.Dispose();
        binding.Dispose();
        var replacement = new Movement();
        using var fresh = IMovementRpc.Bind(p.Peer, replacement);
        Assert.AreNotEqual(binding.Address, fresh.Address);
        pump.Pump();
        p.Link.Deliver(held!);
        await Rejected(queued, RpcError.HandlerNotRegistered);
        await Rejected(late, RpcError.HandlerNotRegistered);
        Assert.AreEqual(3, missing);
        Assert.AreEqual(1, game.Calls.Count);
        Assert.AreEqual(0, replacement.Calls.Count);
        var current = IMovementRpc.Remote(p.Local, fresh.Address);
        await current.Open();
        Assert.AreEqual(1, replacement.Calls.Count);
        replacement.Fail = true;
        await Rejected(current.Open(), RpcError.HandlerFailed);
        Assert.IsTrue(p.Local.IsConnect);
        Assert.IsTrue(p.Peer.Inspect(IMovementRpc.Description()).All(m => m.Registered));
    }

    [TestMethod, Timeout(15000)]
    public async Task TwoHundredAddressesAndTwoNetworkNames()
    {
        await using var p = new Pair();
        await p.Open();
        var players = Enumerable.Range(1, 200).Select(i => new Movement()).ToArray();
        var bindings = players.Select((player, index) => IMovementRpc.Bind(p.Peer, player,
            index % 100, name: index < 100 ? "player" : "spectator")).ToArray();
        IMovementRpc.Remote(p.Local, bindings[136].Address, "spectator").Move(1, 1, 2, 3);
        await Until(() => players[136].Calls.Count == 1);
        Assert.AreEqual(1, players.Sum(player => player.Calls.Count));
        Assert.AreEqual(1, Config.IndexWidth);
        foreach (var binding in bindings) binding.Dispose();
    }

    [TestMethod, Timeout(15000)]
    public async Task LatestAndIndependentOrderedChannels()
    {
        await using var p = new Pair();
        await p.Open();
        var game = new Movement();
        var pump = new PumpDispatcher();
        using var handler = IMovementRpc.Bind(p.Peer, game, options: new() { Dispatcher = pump });
        var proxy = p.Proxy;
        var hold = new ConcurrentQueue<byte[]>();
        p.Link.Intercept = data => { hold.Enqueue(data); return true; };
        var first = proxy.FilePart(1);
        await Until(() => hold.Count == 1);
        p.Link.Intercept = null;
        var second = proxy.FilePart(2);
        var a = proxy.Shot(3);
        var b = proxy.Shot(4);
        await Until(() => { pump.Pump(); return a.IsCompleted && b.IsCompleted; });
        await Task.WhenAll(a, b);
        CollectionAssert.AreEqual(new[] { 3, 4 }, game.Calls.ToArray());
        p.Link.Deliver(hold.Single());
        await Until(() => { pump.Pump(); return second.IsCompleted; });
        Assert.IsFalse(first.IsCompleted);
        game.Release.SetResult();
        await Task.WhenAll(first, second);
        CollectionAssert.AreEqual(new[] { 3, 4, 1, 2 }, game.Calls.ToArray());
        game.Calls.Clear();
        proxy.Preview(10);
        proxy.Final(11);
        proxy.Lock(12);
        await Until(() => p.Peer.Load.Queued == 3);
        pump.Pump();
        pump.Pump();
        await Until(() => game.Calls.Count == 2);
        CollectionAssert.AreEquivalent(new[] { 11, 12 }, game.Calls.ToArray());
    }

    [TestMethod, Timeout(15000)]
    public async Task CancellationTimeoutAndCapacity()
    {
        await using var p = new Pair(Quiet with { Limits = new() { RunningCalls = 1 } });
        await p.Open();
        var game = new Movement();
        var binding = IMovementRpc.Bind(p.Peer, game, options: new() { ExecutionTimeout = TimeSpan.FromMilliseconds(150) });
        var proxy = p.Proxy;
        using var data = new OwnedBlock(MemoryPool<byte>.Shared.Rent(4), 4);
        var pending = proxy.Hold(data);
        await game.Entered.Task;
        await Rejected(proxy.Open(), RpcError.RpcBusy);
        await Rejected(pending, RpcError.HandlerTimeout);
        binding.Dispose();
        Assert.AreEqual(1, p.Peer.Load.Running);
        Assert.AreEqual(4, game.Owned!.Length);
        game.Release.SetResult();
        await Until(() => p.Peer.Load.Running == 0);
        Assert.IsTrue(p.Peer.Load.QueuedBytes > 0);
        game.Owned.Dispose();
        game.Owned.Dispose();
        Assert.AreEqual(0L, p.Peer.Load.QueuedBytes);
        var second = new Movement();
        var next = IMovementRpc.Bind(p.Peer, second);
        var task = IMovementRpc.Remote(p.Local, next.Address).Wait(42);
        await second.Entered.Task;
        next.Dispose();
        await Rejected(task, RpcError.HandlerCancelled);
        Assert.AreEqual(0, p.Local.Load.PendingReplies);
    }

    [TestMethod, Timeout(15000)]
    public async Task NestedRpcThroughManualPump()
    {
        var pump = new PumpDispatcher();
        await using var p = new Pair(Quiet with { Dispatcher = pump });
        await p.Open();
        using var handler = IMovementRpc.Bind(p.Peer, new Movement());
        using var callback = IMovementRpc.Bind(p.Local, new Movement());
        var task = p.Proxy.Nested();
        await Until(() => { pump.Pump(); return task.IsCompleted; });
        Assert.AreEqual("nested", await task);
    }

    [TestMethod, Timeout(15000)]
    public async Task SilentPeerAndRootMismatch()
    {
        using var loop = new Loop();
        await using var server = new Server(loop.Service, Config, Quiet);
        server.Start("host");
        await using var client = new Client(loop.Service, NetworkConfiguration.Empty, Quiet);
        var rejection = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(() => client.Connect("x"));
        Assert.AreEqual(HandshakeRejectReason.ContractMismatch, rejection.Reason);
        Assert.AreEqual(0, server.Clients.Count);
    }
}
