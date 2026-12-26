using System.Collections.Concurrent;
using EMI;
using EMI.Batching;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[RpcContract]
public interface IAdmin
{
    [OnlyServer] Task Open();
}

[RpcContract]
public interface IDoorBell
{
    [OnlyServer] Task Ring();
    [OnlyServer] Task<int> Read();
    [OnlyServer] void Chime();
}

[TestClass]
public sealed class BindingTests
{
    private sealed class Admin : IAdmin
    {
        public int Opens;
        public Task Open() { Interlocked.Increment(ref Opens); return Task.CompletedTask; }
    }

    private sealed class Gate : IDoor<Session>
    {
        public Task<int> Enter(Session caller) => Task.FromResult(caller.Number);
    }

    private sealed class Bell : IDoorBell
    {
        public int Calls;
        public Task Ring() { Chime(); return Task.CompletedTask; }
        public Task<int> Read() => Task.FromResult(Volatile.Read(ref Calls));
        public void Chime() => Interlocked.Increment(ref Calls);
    }

    private static RegisteredMethod[] Registry(Client peer) =>
        Enumerable.Range(1, peer.Configuration.MethodCount).Select(i => peer.Configuration[i]).ToArray();

    [TestMethod, Timeout(15000)]
    public async Task AdminIsPerConnectionAndRegrantCannotActivateStalePackets()
    {
        await using var p = new Pair();
        await p.Open();
        var wire = p.Link;
        await using var other = new Client(p.Loop.Service, Config, Quiet);
        Assert.IsTrue(await other.Connect("second"));
        var guest = await p.Server.Accept();
        var initial = Registry(guest);
        var hash = p.Local.Configuration.Hash;
        var admin = new Admin();
        var calls = IAdminRpc.Remote(p.Local);
        var missing = new ConcurrentQueue<RpcWarning>();
        p.Peer.Warning += missing.Enqueue;
        var descriptor = IAdminRpc.Description();
        Assert.IsFalse(p.Peer.Inspect(descriptor).Single().Registered);
        await Rejected(calls.Open(), RpcError.HandlerNotRegistered);
        var privilege = IAdminRpc.Bind(p.Peer, admin);
        Assert.IsTrue(p.Peer.Inspect(descriptor).Single().Registered);
        await calls.Open();
        await Rejected(IAdminRpc.Remote(other).Open(), RpcError.HandlerNotRegistered);
        Assert.IsFalse(guest.Inspect(descriptor).Single().Registered);
        privilege.Dispose();
        Assert.IsFalse(p.Peer.Inspect(descriptor).Single().Registered);
        await Rejected(calls.Open(), RpcError.HandlerNotRegistered);
        Assert.AreEqual(1, admin.Opens);
        CollectionAssert.AreEqual(new long[] { 1, 2 }, missing.Select(w => w.Count).ToArray());
        Assert.IsTrue(missing.All(w => w.Contract == descriptor.Name && w.Method == "Open()" &&
            w.Connection == p.Peer.Id && w.Error == RpcError.HandlerNotRegistered));

        using var temporary = IAdminRpc.Bind(p.Peer, admin);
        var held = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        wire.Intercept = frame => held.TrySetResult(frame);
        var late = IAdminRpc.Remote(p.Local, temporary.Address).Open();
        var packet = await held.Task;
        wire.Intercept = null;
        temporary.Dispose();
        using var active = IAdminRpc.Bind(p.Peer, admin);
        wire.Deliver(packet);
        await Rejected(late, RpcError.HandlerNotRegistered);
        Assert.AreEqual(1, admin.Opens);
        await IAdminRpc.Remote(p.Local, active.Address).Open();
        Assert.AreEqual(2, admin.Opens);
        foreach (var connection in new[] { p.Local, other, p.Peer, guest })
        {
            Assert.AreEqual(hash, connection.Configuration.Hash);
            CollectionAssert.AreEqual(initial, Registry(connection));
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task ReplacingBellIsIndependentOfDoorOtherPlayerAndDeliveryStage()
    {
        const long id = 415;
        using var loop = new Loop();
        var options = Quiet with { Batching = new RpcBatching(1024) };
        int number = 0;
        await using var server = new Server<Session>(Config, c => new(c, Interlocked.Increment(ref number)), options);
        using var listener = server.Listen(loop.Service, "room");
        await using var one = new Client(loop.Service, Config, options);
        await using var two = new Client(loop.Service, Config, options);
        Assert.IsTrue(await one.Connect("one"));
        var a = await server.Accept();
        var wire = loop.Last;
        Assert.IsTrue(await two.Connect("two"));
        var b = await server.Accept();
        wire.Peer.Sent.Clear(); // exclude Offer and Ready
        var initial = Registry(a);
        var hash = one.Configuration.Hash;
        var pump = new PumpDispatcher();
        var old = new Bell();
        var current = new Bell();
        var neighbor = new Bell();
        var rejected = new ConcurrentQueue<RpcWarning>();
        a.Warning += rejected.Enqueue;
        using var door = IDoorRpc.Bind(a, new Gate(), id);
        using var addon = IDoorBellRpc.Bind(a, old, id, new() { Dispatcher = pump });
        using var other = IDoorBellRpc.Bind(b, neighbor, id);
        Assert.ThrowsException<InvalidOperationException>(() => IDoorBellRpc.Bind(a, new Bell(), id));
        var bell = IDoorBellRpc.Remote(one, addon.Address);
        var queued = bell.Ring();
        await Until(() => pump.PendingCount == 1);

        var held = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        wire.Intercept = frame => held.TrySetResult(frame);
        var late = bell.Ring();
        var frame = await held.Task;
        wire.Intercept = null;
        bell.Chime(); // waiting inside the batch, still using the old address
        addon.Dispose();
        using var replacement = IDoorBellRpc.Bind(a, current, id);
        Assert.AreNotEqual(addon.Address, replacement.Address);
        pump.Pump();
        wire.Deliver(frame);
        await Rejected(queued, RpcError.HandlerNotRegistered);
        await Rejected(late, RpcError.HandlerNotRegistered);
        await Rejected(bell.Read(), RpcError.HandlerNotRegistered);
        Assert.AreEqual(3, wire.Peer.Sent.Count);
        one.Flush();
        await Until(() => rejected.Count == 4);
        Assert.AreEqual(3, wire.Peer.Sent.Count);
        Assert.AreEqual(1, rejected.Count(w => w.Method == "Chime()"));
        Assert.IsTrue(rejected.All(w => w.Error == RpcError.HandlerNotRegistered && w.Address == addon.Address));
        Assert.AreEqual(0, old.Calls);
        Assert.AreEqual(0, current.Calls);

        var fresh = IDoorBellRpc.Remote(one, replacement.Address);
        await fresh.Ring();
        Assert.AreEqual(1, await fresh.Read());
        Assert.AreEqual(1, await IDoorRpc.Remote(one, door.Address).Enter());
        await IDoorBellRpc.Remote(two, other.Address).Ring();
        Assert.AreEqual(1, neighbor.Calls);
        Assert.AreEqual(1, current.Calls);
        Assert.AreEqual(0, old.Calls);
        Assert.IsTrue(a.Inspect(IDoorBellRpc.Description(), id).All(x =>
            x.Registered && x.Address == replacement.Address));
        Assert.AreEqual(hash, b.Configuration.Hash);
        CollectionAssert.AreEqual(initial, Registry(a));
    }
}
