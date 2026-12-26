using EMI;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

public struct Pixel { public short X, Y; }
public struct Region { public int Id; public Pixel Origin; }
public sealed class Tile { public int[]? Data; public string? Name; }

[RpcContract]
public interface ILayout
{
    Task<Region> Fixed(int key, Region region, bool visible);
    Task<Tile> Change(int key, Region start, Tile tile, Pixel end, int flags);
    Task<bool> IsSame(Tile first, Tile second);
    Task<bool> SharesData(Tile tile, int[] data);
}

[TestClass]
public sealed class GeneratedLayoutTests
{
    private sealed class Layout : ILayout
    {
        public Task<Region> Fixed(int key, Region region, bool visible) =>
            Task.FromResult(visible && key == 23 ? region : default);

        public Task<Tile> Change(int key, Region start, Tile tile, Pixel end, int flags)
        {
            tile.Name += $"/{key}/{start.Id}/{start.Origin.Y}/{end.X}/{flags}";
            return Task.FromResult(tile);
        }

        public Task<bool> IsSame(Tile first, Tile second) => Task.FromResult(ReferenceEquals(first, second));
        public Task<bool> SharesData(Tile tile, int[] data) => Task.FromResult(ReferenceEquals(tile.Data, data));
    }

    [TestMethod, Timeout(15000)]
    public async Task FixedBlocksAndIndependentArgumentsRoundTripThroughTheProxy()
    {
        await using var p = new Pair();
        await p.Open();
        using var binding = ILayoutRpc.Bind(p.Peer, new Layout());
        var proxy = ILayoutRpc.Remote(p.Local);
        var region = new Region { Id = 7, Origin = new Pixel { X = 3, Y = -4 } };
        var result = await proxy.Fixed(23, region, true);
        Assert.AreEqual(region.Id, result.Id);
        Assert.AreEqual(region.Origin.Y, result.Origin.Y);
        var tile = new Tile { Data = [1, 2, 3], Name = "Посёлок" };
        var changed = await proxy.Change(5, region, tile, new Pixel { X = 6 }, 42);
        Assert.AreEqual("Посёлок/5/7/-4/6/42", changed.Name);
        CollectionAssert.AreEqual(tile.Data, changed.Data);
    }

    [TestMethod, Timeout(15000)]
    public async Task AnArgumentCanReferToAPreviousArgumentOrOneOfItsChildren()
    {
        await using var p = new Pair();
        await p.Open();
        using var binding = ILayoutRpc.Bind(p.Peer, new Layout());
        var proxy = ILayoutRpc.Remote(p.Local);
        var tile = new Tile { Data = [41] };
        Assert.IsTrue(await proxy.IsSame(tile, tile));
        Assert.IsFalse(await proxy.IsSame(tile, new Tile { Data = tile.Data }));
        Assert.IsTrue(await proxy.SharesData(tile, tile.Data));
        Assert.IsFalse(await proxy.SharesData(tile, [41]));
    }
}
