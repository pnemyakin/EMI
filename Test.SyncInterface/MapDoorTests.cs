using System.Buffers.Binary;
using EMI;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[RpcContract]
public interface IMapDoor
{
    [Latest(1), Fast, OnlyClient] void Open();
    [Latest(1), OnlyClient] void Close();
    [Latest(1), OnlyClient] void Break();
    [Latest(2), OnlyClient] void Lock();
}

[TestClass]
public sealed class MapDoorTests
{
    private sealed class MapDoor : IMapDoor
    {
        public int Updates;
        public bool IsOpen, Locked;
        public bool Visible = true, Collision = true;
        public void Open() { IsOpen = true; ++Updates; }
        public void Close() { Visible = Collision = true; IsOpen = false; ++Updates; }
        public void Break() { Visible = Collision = false; ++Updates; }
        public void Lock() => Locked = true;
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(false)]
    [DataRow(true)]
    public async Task RevisionsAreIndependentPerObjectAndCheckedAtExecution(bool queued)
    {
        await using var p = new Pair();
        await p.Open();
        var pump = new PumpDispatcher();
        var a = new MapDoor { IsOpen = true };
        var b = new MapDoor();
        using var first = IMapDoorRpc.Bind(p.Local, a, 17, new() { Dispatcher = pump });
        using var second = IMapDoorRpc.Bind(p.Local, b, 18, new() { Dispatcher = pump });
        var door = IMapDoorRpc.Remote(p.Peer, first.Address);
        p.Link.Peer.Intercept = _ => true;
        for (int i = 0; i < 41; ++i) door.Open();
        door.Close();
        door.Lock();
        IMapDoorRpc.Remote(p.Peer, second.Address).Open();
        await Until(() => p.Link.Peer.Sent.Count == 44);
        var packets = p.Link.Peer.Sent.ToDictionary(x =>
            (BinaryPrimitives.ReadInt64LittleEndian(x.AsSpan(2)), BinaryPrimitives.ReadInt64LittleEndian(x.AsSpan(10)), x[1]),
            x => x);
        byte[] At(long revision) => packets.Single(x => x.Key.Item2 == revision).Value;
        var close = At(42);
        var open = At(41);
        if (queued)
        {
            p.Link.Peer.Deliver(open);
            await Until(() => pump.PendingCount == 1);
        }
        p.Link.Peer.Deliver(close);
        p.Link.Peer.Deliver(open);
        p.Link.Peer.Deliver(close);
        foreach (var packet in packets.Where(x => x.Key.Item2 == 1 && x.Key.Item3 != open[1] ||
            x.Key.Item1 == second.Address.Value)) p.Link.Peer.Deliver(packet.Value);
        await Until(() => pump.PendingCount >= 3);
        await Until(() => { pump.Pump(); return a.Updates != 0 && b.Updates != 0 && a.Locked; });
        Assert.IsFalse(a.IsOpen);
        Assert.IsTrue(b.IsOpen);
        Assert.AreEqual(1, a.Updates);
        Assert.AreEqual(1, b.Updates);
        Assert.AreEqual(0, p.Link.Sent.Count);
    }

    [TestMethod, Timeout(15000)]
    public async Task StateSupersededDuringAdmissionNeverReachesTheHandler()
    {
        await using var p = new Pair();
        await p.Open();
        var local = new MapDoor();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        using var target = IMapDoorRpc.Bind(p.Local, local, 1, new()
        {
            SelectGroup = _ =>
            {
                if (started.TrySetResult() && !release.Wait(8000)) throw new TimeoutException();
                return null;
            }
        });
        var door = IMapDoorRpc.Remote(p.Peer, target.Address);
        try
        {
            door.Open();
            await started.Task;
            door.Close();
            await Until(() => p.Local.Load.Queued == 1);
            // A different group gets through only after Close reached its lane.
            door.Lock();
            await Until(() => Volatile.Read(ref local.Locked));
        }
        finally { release.Set(); }
        await Until(() => Volatile.Read(ref local.Updates) > 0 &&
            p.Local.Load.Queued == 0 && p.Local.Load.Running == 0);
        Assert.IsFalse(local.IsOpen);
        Assert.AreEqual(1, local.Updates);
    }

    [TestMethod, Timeout(15000)]
    public async Task CounterEvictionNeverRollsBackAReusedAddress()
    {
        await using var p = new Pair(Quiet with { Limits = new() { LatestCounters = 2 } });
        await p.Open();
        var pump = new PumpDispatcher();
        var local = new MapDoor();
        using var a = IMapDoorRpc.Bind(p.Local, local, 1, new() { Dispatcher = pump });
        using var b = IMapDoorRpc.Bind(p.Local, new MapDoor(), 2);
        var door = IMapDoorRpc.Remote(p.Peer, a.Address);
        var other = IMapDoorRpc.Remote(p.Peer, b.Address);
        var wire = p.Link.Peer;
        wire.Intercept = _ => true;
        door.Open();
        door.Open();
        door.Lock(); // second group, still independent
        other.Break(); // third group rotates the bounded sender table
        door.Close();
        await Until(() => wire.Sent.Count == 5);
        var packets = wire.Sent.ToArray();
        long Revision(int i) => BinaryPrimitives.ReadInt64LittleEndian(packets[i].AsSpan(10));
        Assert.AreEqual(1L, Revision(2));
        Assert.IsTrue(Revision(3) > Revision(1));
        Assert.IsTrue(Revision(4) > Revision(1));

        wire.Deliver(packets[1]);
        await Until(() => { pump.Pump(); return local.Updates == 1; });
        Assert.IsTrue(local.IsOpen);
        wire.Deliver(packets[4]);
        wire.Deliver(packets[1]);
        wire.Deliver(packets[0]);
        wire.Deliver(packets[2]);
        await Until(() => { pump.Pump(); return local.Locked; });
        Assert.AreEqual(2, local.Updates);
        Assert.IsFalse(local.IsOpen);
        wire.Intercept = null;
    }

    [TestMethod, Timeout(15000)]
    public async Task ExistingDoorIsRepairedInPlaceWithoutReplication()
    {
        await using var p = new Pair();
        await p.Open();
        var local = new MapDoor();
        const int id = 12;
        var pump = new PumpDispatcher();
        using var binding = IMapDoorRpc.Bind(p.Local, local, id, new() { Dispatcher = pump });
        var door = IMapDoorRpc.Remote(p.Peer, binding.Address);
        door.Break(); // authoritative state on late arrival
        await Until(() => { pump.Pump(); return local.Updates == 1; });
        Assert.IsFalse(local.Visible || local.Collision);
        local.Visible = local.Collision = true; // map returned to memory with its defaults
        door.Break();
        await Until(() => { pump.Pump(); return local.Updates == 2; });
        Assert.IsFalse(local.Visible || local.Collision);
        door.Close();
        await Until(() => { pump.Pump(); return local.Updates == 3; });
        Assert.IsTrue(local.Visible && local.Collision && !local.IsOpen);
        Assert.AreEqual(3, p.Link.Peer.Sent.Count);
        Assert.IsTrue(p.Local.Inspect(IMapDoorRpc.Description(), id).All(m =>
            m.Registered && m.Address == binding.Address));
        Assert.AreEqual(0, p.Link.Sent.Count);
    }
}
