using EMI;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using SmartPackager;

namespace Test.SyncInterface;

[RpcContract]
public interface IMixedNotification
{
    void Apply(float x, float y, MixedPayload state, long tick, int[] items, bool valid);
}

public sealed class MixedPayload
{
    public Dictionary<string, decimal>? Balances;
    [PackVarInt] public int[]? Ids;
}

[TestClass]
public sealed class MixedNotificationTests
{
    private sealed class Sink : IMixedNotification
    {
        public readonly TaskCompletionSource<(float X, float Y, MixedPayload State, long Tick, int[] Items, bool Valid)>
            Received = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Apply(float x, float y, MixedPayload state, long tick, int[] items, bool valid) =>
            Received.TrySetResult((x, y, state, tick, items, valid));
    }

    [TestMethod, Timeout(15000)]
    public async Task FixedRunsAndVariableFieldsUseOneContextForVoidCalls()
    {
        await using var pair = new SessionTests.Pair();
        await pair.Open();
        var sink = new Sink();
        using var binding = IMixedNotificationRpc.Bind(pair.Peer, sink);
        var proxy = IMixedNotificationRpc.Remote(pair.Local);
        int[] values = [0, 127, 128, 1000];
        var state = new MixedPayload
        {
            Balances = new(StringComparer.OrdinalIgnoreCase) { ["Gold"] = 1.2345m },
            Ids = values
        };
        proxy.Apply(2.5f, -7, state, long.MaxValue, values, true);
        var result = await sink.Received.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual((2.5f, -7f, long.MaxValue, true), (result.X, result.Y, result.Tick, result.Valid));
        Assert.AreEqual(1.2345m, result.State.Balances!["gold"]);
        Assert.AreSame(result.Items, result.State.Ids);
        Assert.AreNotSame(values, result.Items);
        CollectionAssert.AreEqual(values, result.Items);
    }
}
