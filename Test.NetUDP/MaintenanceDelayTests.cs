using EMI.NetUDP;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.NetUDP;

[TestClass]
public sealed class MaintenanceDelayTests
{
    private sealed class Clock : TimeProvider, ITimer
    {
        private TimerCallback? _fire;
        private object? _state;
        internal int Created, Armed, Disposed;
        internal bool Pending;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Assert.AreEqual(Timeout.InfiniteTimeSpan, dueTime);
            Assert.AreEqual(Timeout.InfiniteTimeSpan, period);
            _fire = callback;
            _state = state;
            ++Created;
            return this;
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            if (Disposed != 0 || Pending || period != Timeout.InfiniteTimeSpan ||
                dueTime != TimeSpan.FromMilliseconds(V2Constants.RetransmitTickIntervalMs))
                throw new InvalidOperationException("Expected a single new maintenance wait");
            Pending = true;
            ++Armed;
            return true;
        }

        internal void Fire()
        {
            if (!Pending || Disposed != 0) throw new InvalidOperationException();
            Pending = false;
            _fire!(_state);
        }
        public void Dispose() => ++Disposed;
        public ValueTask DisposeAsync() { Dispose(); return default; }
    }

    [TestMethod, Timeout(10000)]
    public async Task SingleTimerOneShotAcrossVersionWrapAndPause()
    {
        var clock = new Clock();
        using (var ticks = new MaintenanceDelay(clock))
        {
            Assert.IsFalse(clock.Pending);
            // Complete before awaiting, including more than a full cycle of short tokens.
            const int count = 65537;
            for (int i = 0; i < count; ++i)
            {
                var wait = ticks.WaitAsync();
                if (wait.IsCompleted) Assert.Fail("Unexpected early tick");
                clock.Fire();
                await wait.ConfigureAwait(false);
            }
            Assert.IsFalse(clock.Pending);
            Assert.AreEqual(1, clock.Created);
            Assert.AreEqual(count, clock.Armed);
        }
        Assert.AreEqual(1, clock.Disposed);
    }

    [TestMethod, Timeout(10000)]
    public async Task SecondWaitDoesNotStartUntilWorkCompletes()
    {
        var clock = new Clock();
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var next = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task Run()
        {
            using var ticks = new MaintenanceDelay(clock);
            await ticks.WaitAsync().ConfigureAwait(false);
            started.SetResult();
            await resume.Task.ConfigureAwait(false);
            var pending = ticks.WaitAsync();
            next.SetResult();
            await pending.ConfigureAwait(false);
        }

        var loop = Run();
        Assert.IsTrue(clock.Pending);
        clock.Fire();
        await started.Task;
        Assert.IsFalse(clock.Pending);
        Assert.AreEqual(1, clock.Armed);
        resume.SetResult();
        await next.Task;
        Assert.IsTrue(clock.Pending);
        Assert.IsFalse(loop.IsCompleted);
        clock.Fire();
        await loop;
        Assert.IsFalse(clock.Pending);
        Assert.AreEqual(1, clock.Created);
        Assert.AreEqual(2, clock.Armed);
        Assert.AreEqual(1, clock.Disposed);
    }
}
