using EMI;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using SmartPackager;
using SmartPackager.Generated;
using SP.Contracts;
using Test.SyncInterface;

[assembly: PackRoot(typeof(Cell), "PositionCell")]

namespace Test.SyncInterface;

public readonly record struct Cell(int X, int Y);

[PackAs<Cell, ushort>(version: 3)]
internal static class CellFormat
{
    public static ushort ToWire(Cell p) => (ushort)(checked((byte)p.X) | (checked((byte)p.Y) << 8));
    public static Cell FromWire(ushort data) => new(data & 255, data >> 8);
}

[PackWithoutConstructor]
public sealed class MoveState
{
    public Cell Position;
    public EquipmentId Item;
    [SmartPackager.Automatic.NotPack] public int Local = 99;
    public MoveState(string context) => Local = context.Length;
}

public sealed class Waypoint
{
    public Cell Position;
    public Waypoint? Next;
}

[PackBody<Waypoint>(version: 2, lifetime: PayloadLifetime.Independent)]
internal static class WaypointCodec
{
    public static int Measure(ref MeasureContext c, Waypoint v, WireCodec<Cell> cell, WireCodec<Waypoint?> next) =>
        checked(cell.Measure(ref c, v.Position) + next.Measure(ref c, v.Next));

    public static void Write(ref WireWriter w, Waypoint v, WireCodec<Cell> cell, WireCodec<Waypoint?> next)
    {
        cell.Write(ref w, v.Position);
        next.Write(ref w, v.Next);
    }

    public static void Read(ref WireReader r, Waypoint v, WireCodec<Cell> cell, WireCodec<Waypoint?> next)
    {
        v.Position = cell.Read(ref r);
        v.Next = next.Read(ref r);
    }
}

[RpcContract]
public interface IPosition
{
    void Set(Cell point);
    void Equip(EquipmentId item);
    Task<Cell> Echo(Cell point);
    Task<MoveState> Move(MoveState state);
    void SetRoute(Waypoint start);
    Task<Waypoint> EchoRoute(Waypoint start);
}

[TestClass]
public sealed class PackagerTests
{
    private sealed class Sink : IPosition
    {
        public readonly TaskCompletionSource<Cell> Position = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<EquipmentId> Item = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<Waypoint> Route = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public void SetRoute(Waypoint start) => Route.TrySetResult(start);
        public Task<Waypoint> EchoRoute(Waypoint start) => Task.FromResult(start);
        public void Set(Cell point) => Position.TrySetResult(point);
        public void Equip(EquipmentId item) => Item.TrySetResult(item);
        public Task<Cell> Echo(Cell point) => Task.FromResult(point);
        public Task<MoveState> Move(MoveState state)
        {
            if (state.Local != 0) throw new InvalidDataException("A constructor or field initializer ran.");
            return Task.FromResult(state);
        }
    }

    [TestMethod]
    public void StandaloneAndRpcGeneratorsDescribeTheSameRepresentation()
    {
        MethodDescriptor Method(string name) =>
            IPositionRpc.Description().Methods.Single(m => m.Signature.StartsWith(name + "(", StringComparison.Ordinal));
        var local = Packager.Create<Cell>();
        var external = Packager.Create<EquipmentId>();
        Assert.AreSame(Test_SyncInterfacePacks.PositionCell, local);
        Assert.AreEqual(2, local.FixedSize);
        Assert.AreEqual(2, Method("Set").FixedSize);
        Assert.AreEqual(local.Schema, Method("Set").Arguments);
        Assert.AreEqual(local.Schema, Method("Echo").Response);
        Assert.AreEqual(SP_ContractsPacks.Equipment.Schema, external.Schema);
        Assert.AreEqual(external.Schema, Method("Equip").Arguments);
        Assert.AreEqual(Packager.Create<MoveState>().Schema, Method("Move").Arguments);
        Assert.AreEqual(Method("Move").Arguments, Method("Move").Response);
        var route = Packager.Create<Waypoint>();
        Assert.AreEqual(route.Schema, Method("SetRoute").Arguments);
        Assert.AreEqual(route.Schema, Method("EchoRoute").Response);
        StringAssert.Contains(route.Schema, "body:global::Test.SyncInterface.Waypoint");
        StringAssert.Contains(route.Schema, "as:global::Test.SyncInterface.Cell");
    }

    [TestMethod, Timeout(15000)]
    public async Task PackBodySharesTheRpcContextAndKeepsTheExactPayload()
    {
        await using var pair = new SessionTests.Pair();
        await pair.Open();
        var sink = new Sink();
        using var binding = IPositionRpc.Bind(pair.Peer, sink);
        var proxy = IPositionRpc.Remote(pair.Local);
        var route = new Waypoint { Position = new Cell(17, 200) };
        route.Next = route;
        proxy.SetRoute(route);
        var delivered = await sink.Route.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreSame(delivered, delivered.Next);
        Assert.AreEqual(route.Position, delivered.Position);
        byte[] body = pair.Link.Sent.Single()[2..];
        CollectionAssert.AreEqual(new byte[] { 1, 17, 200, 2, 1, 0, 0, 0 }, body);
        CollectionAssert.AreEqual(Packager.Pack(route), body);
        var reply = await proxy.EchoRoute(route);
        Assert.AreSame(reply, reply.Next);
        Assert.AreEqual(route.Position, reply.Position);
        CollectionAssert.AreEqual(body, Packager.Pack(reply));
    }

    [TestMethod, Timeout(15000)]
    public async Task PackAsBytesMatchNotificationBodiesAndImportedCodecs()
    {
        await using var pair = new SessionTests.Pair();
        await pair.Open();
        var sink = new Sink();
        using var binding = IPositionRpc.Bind(pair.Peer, sink);
        var proxy = IPositionRpc.Remote(pair.Local);
        var cell = new Cell(17, 200);
        var item = new EquipmentId(513);
        proxy.Set(cell);
        Assert.AreEqual(cell, await sink.Position.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        // A notification has a two-byte method identifier, followed by Fast data.
        byte[] body = pair.Link.Sent.Single()[2..];
        CollectionAssert.AreEqual(new byte[] { 17, 200 }, body);
        CollectionAssert.AreEqual(Test_SyncInterfacePacks.PositionCell.Pack(cell), body);
        CollectionAssert.AreEqual(Packager.Pack(cell), body);
        pair.Link.Sent.Clear();
        proxy.Equip(item);
        Assert.AreEqual(item, await sink.Item.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        var imported = pair.Link.Sent.Single()[2..];
        CollectionAssert.AreEqual(new byte[] { 1, 2 }, imported);
        CollectionAssert.AreEqual(SP_ContractsPacks.Equipment.Pack(item), imported);
        CollectionAssert.AreEqual(Packager.Pack(item), imported);
        Assert.AreEqual(cell, await proxy.Echo(cell));
        var result = await proxy.Move(new MoveState("session") { Position = cell, Item = item });
        Assert.AreEqual(cell, result.Position);
        Assert.AreEqual(item, result.Item);
        Assert.AreEqual(0, result.Local);
    }
}
