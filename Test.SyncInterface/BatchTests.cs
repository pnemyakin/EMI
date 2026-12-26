using EMI;
using EMI.Batching;
using EMI.Handshake;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass]
public sealed class BatchTests
{
    private static NetworkOptions Manual(int size = 100) => Quiet with { Batching = new RpcBatching(size) };

    [DataTestMethod, Timeout(15000)]
    [DataRow(45, 45)]
    [DataRow(44, 23)]
    [DataRow(23, 23)]
    [DataRow(22, 18)]
    public async Task FillBoundaryAndFinalFlush(int capacity, int firstSize)
    {
        await using var p = new Pair(Manual(capacity));
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        proxy.Move(1, 1, 2, 3);
        proxy.Move(2, 1, 2, 3);
        await Until(() => !p.Link.Sent.IsEmpty);
        Assert.AreEqual(firstSize, p.Link.Sent.First().Length);
        p.Local.Flush();
        p.Local.Flush();
        await Until(() => game.Calls.Count == 2 && p.Local.Load.Sending == 0);
        Assert.AreEqual(capacity == 45 ? 1 : 2, p.Link.Sent.Count);
        Assert.AreEqual(0L, p.Local.Load.SendBytes);
        CollectionAssert.AreEquivalent(new[] { 1, 2 }, game.Calls.ToArray());
    }

    [TestMethod, Timeout(15000)]
    public async Task NoBatchPeerAndOversizeFallback()
    {
        await using var p = new Pair(Quiet, Manual());
        await p.Open();
        Assert.IsFalse(p.Local.Settings.Capabilities.HasFlag(EMICapabilities.Batch));
        using var h = IMovementRpc.Bind(p.Peer, new Movement());
        p.Proxy.Move(1, 1, 2, 3);
        await Until(() => p.Link.Sent.Count == 1);
        Assert.AreEqual(18, p.Link.Sent.Single().Length);
    }

    [TestMethod, Timeout(15000)]
    public async Task UrgentRequestsAndOneWayBypassAndOrderedFlush()
    {
        await using var p = new Pair(Manual(1024));
        await p.Open();
        var game = new Movement();
        using var h = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        proxy.Aim(1);
        Assert.AreEqual(1, p.Local.Load.Sending);
        Assert.IsTrue(p.Link.Sent.IsEmpty);
        proxy.Signal(2);
        Assert.AreEqual(9, await proxy.Health(4));
        await proxy.Upload(new byte[4000]);
        await game.Entered.Task;
        await Until(() => game.Calls.Count == 1);
        Assert.AreEqual(2, game.Calls.Single());
        Assert.AreEqual(3, p.Link.Sent.Count);
        await proxy.Shot(3);
        CollectionAssert.AreEqual(new[] { 2, 1, 3 }, game.Calls.ToArray());
        game.Release.SetResult();
    }

    [TestMethod, Timeout(15000)]
    public async Task ObsoleteBindingsFastAndReliableRemainSeparate()
    {
        await using var p = new Pair(Manual());
        await p.Open();
        var game = new Movement();
        var h = IMovementRpc.Bind(p.Peer, game);
        int missing = 0;
        p.Peer.Warning += w => { if (w.Error == RpcError.HandlerNotRegistered) Interlocked.Increment(ref missing); };
        p.Proxy.Preview(2);
        p.Proxy.Move(1, 1, 2, 3);
        Assert.AreEqual(2, p.Local.Load.Sending);
        h.Dispose();
        using var next = IMovementRpc.Bind(p.Peer, game);
        p.Local.Flush();
        await Until(() => missing == 2);
        Assert.AreEqual(2, p.Link.Sent.Count);
        Assert.AreEqual(0, p.Link.Peer.Sent.Count);
        Assert.AreEqual(0, game.Calls.Count);
        IMovementRpc.Remote(p.Local, next.Address).Move(3, 1, 2, 3);
        p.Local.Flush();
        await Until(() => game.Calls.Count == 1);
        Assert.AreEqual(3, game.Calls.Single());
    }

    [TestMethod, Timeout(15000)]
    public async Task OneSlotAndReceiverLimit()
    {
        await using var p = new Pair(Quiet with { AcceptBatches = true, MaxPacketAcceptSize = 128 },
            Manual(2048) with { Limits = new() { SendQueue = 1, SendBytes = 128 } });
        await p.Open();
        var game = new Movement();
        using var h = IMovementRpc.Bind(p.Peer, game);
        for (int i = 0; i < 5; ++i) p.Proxy.Move(i, 1, 2, 3);
        Assert.AreEqual(128L, p.Local.Load.SendBytes);
        await p.Proxy.Upload([1]);
        game.Release.SetResult();
        await Until(() => game.Calls.Count == 5 && p.Local.Load.Sending == 0);
        Assert.IsTrue(p.Link.Sent.All(d => d.Length <= 128));
        Assert.IsTrue(p.Local.IsConnect);
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(false, 45, 3)]
    [DataRow(false, 18, 5)]
    [DataRow(true, 37, 3)]
    [DataRow(true, 14, 5)]
    public async Task SmallerLimitReslicesBeforeWrite(bool fast, int limit, int packets)
    {
        await using var p = new Pair(Manual(256));
        await p.Open();
        var game = new Movement();
        using var h = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        for (int id = 1; id <= 5; id++)
        {
            if (fast) proxy.Preview(id);
            else proxy.Move(id, 1, 2, 3);
        }
        Assert.IsTrue(p.Link.Sent.IsEmpty);
        p.Link.MaxMessage = limit;
        p.Local.Flush();
        await Until(() => p.Local.Load.Sending == 0 && game.Calls.Contains(5) && (fast || game.Calls.Count == 5));
        Assert.AreEqual(packets, p.Link.Sent.Count);
        Assert.IsTrue(p.Link.Sent.All(d => d.Length <= limit));
        Assert.IsTrue(p.Local.IsConnect && p.Peer.IsConnect);
        Assert.AreEqual(0L, p.Local.Load.SendBytes);
        if (!fast) CollectionAssert.AreEquivalent(new[] { 1, 2, 3, 4, 5 }, game.Calls.ToArray());
        else Assert.AreEqual(5, game.Calls.Last());
    }

    [TestMethod, Timeout(15000)]
    public async Task LimitCanFallAfterFlushWhileWaitingForSlot()
    {
        await using var p = new Pair(Manual(256) with { Limits = new() { ParallelSends = 1 } });
        await p.Open();
        var game = new Movement();
        using var h = IMovementRpc.Bind(p.Peer, game);
        var go = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        p.Link.SendHook = async (data, _, token) =>
        {
            entered.TrySetResult();
            await go.Task.WaitAsync(token);
            p.Link.Deliver(data.ToArray());
        };
        try
        {
            p.Proxy.Signal(8);
            await entered.Task;
            for (int i = 0; i < 5; i++) p.Proxy.Move(i, 1, 2, 3);
            p.Local.Flush();
            Assert.AreEqual(2, p.Local.Load.Sending);
            p.Link.SendHook = null;
            p.Link.MaxMessage = 45;
            go.TrySetResult();
            await Until(() => p.Local.Load.Sending == 0 && game.Calls.Count == 6);
            CollectionAssert.AreEquivalent(new[] { 8, 0, 1, 2, 3, 4 }, game.Calls.ToArray());
            CollectionAssert.AreEqual(new[] { 45, 45, 23 }, p.Link.Sent.Select(d => d.Length).ToArray());
            Assert.AreEqual(0L, p.Local.BufferedBytes);
        }
        finally { go.TrySetResult(); p.Link.SendHook = null; }
    }

    [TestMethod, Timeout(15000)]
    public async Task DeadlineIsAnchoredToOldestRecord()
    {
        var time = new ManualTime();
        await using var p = new Pair(Quiet with { AcceptBatches = true }, Quiet with
        {
            TimeProvider = time, Batching = new RpcBatching(200, TimeSpan.FromMilliseconds(20))
        });
        await p.Open();
        var game = new Movement();
        using var h = IMovementRpc.Bind(p.Peer, game);
        p.Proxy.Move(1, 1, 2, 3);
        time.Advance(19);
        p.Proxy.Move(2, 1, 2, 3);
        Assert.AreEqual(0, p.Link.Sent.Count);
        time.Advance(1);
        await Until(() => game.Calls.Count == 2);
        Assert.AreEqual(1, p.Link.Sent.Count);
        Assert.AreEqual(45, p.Link.Sent.Single().Length);
    }

    private sealed class ManualTime : TimeProvider
    {
        public override long TimestampFrequency => 1000;
        private long _now;
        public override long GetTimestamp() => _now;
        private readonly List<Timer> _timers = [];
        internal void Advance(long ms)
        {
            _now += ms;
            foreach (var t in _timers.ToArray()) t.Run();
        }
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new Timer(this, callback, state);
            timer.Change(dueTime, period);
            _timers.Add(timer);
            return timer;
        }
        private sealed class Timer(ManualTime time, TimerCallback callback, object? state) : ITimer
        {
            private long _due = long.MaxValue;
            public bool Change(TimeSpan delay, TimeSpan period)
            {
                _due = delay < TimeSpan.Zero ? long.MaxValue : time._now + (long)delay.TotalMilliseconds;
                return true;
            }
            public void Run()
            {
                if (_due > time._now) return;
                _due = long.MaxValue;
                callback(state);
            }
            public void Dispose() => time._timers.Remove(this);
            public ValueTask DisposeAsync() { Dispose(); return default; }
        }
    }
}
