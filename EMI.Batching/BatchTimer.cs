using System.Diagnostics;
using EMI.Timing;

namespace EMI.Batching;

/// <summary>One deadline per connection. Windows defaults to coarse system timer ticks for short waits.</summary>
internal sealed class BatchTimer(Client.BatchPort port) : IDisposable
{
    private static readonly AutoResetEvent Changed = new(false);
    private static readonly SortedSet<BatchTimer> Pending = new(Comparer<BatchTimer>.Create(static (a, b) =>
    {
        int comparison = a._deadline.CompareTo(b._deadline);
        return comparison != 0 ? comparison : a._id.CompareTo(b._id);
    }));
    private static bool _running;
    private static long _counter;
    private readonly long _id = Interlocked.Increment(ref _counter);
    private long _deadline;
    private ITimer? _managed;

    internal void Set(TimeSpan due)
    {
        if (port.Time != TimeProvider.System || !OperatingSystem.IsWindowsVersionAtLeast(10, 0, 17134))
        {
            if (_managed == null)
                _managed = port.Time.CreateTimer(static p => ((Client.BatchPort)p!).Tick(), port, due, Timeout.InfiniteTimeSpan);
            else _managed.Change(due, Timeout.InfiniteTimeSpan);
            return;
        }

        long deadline = Stopwatch.GetTimestamp() + (long)Math.Ceiling(due.TotalSeconds * Stopwatch.Frequency);
        lock (Pending)
        {
            // An earlier wakeup is harmless. Tick rechecks both lanes against their first append time.
            if (_deadline != 0 && _deadline <= deadline) return;
            if (_deadline != 0) Pending.Remove(this);
            _deadline = deadline;
            Pending.Add(this);
            if (!_running)
            {
                var thread = new Thread(Run) { IsBackground = true, Name = "EMI batch timer" };
                thread.UnsafeStart();
                _running = true;
            }
            else if (ReferenceEquals(Pending.Min, this)) Changed.Set();
        }
    }

    internal void Cancel()
    {
        _managed?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        lock (Pending)
        {
            if (_deadline == 0) return;
            bool next = ReferenceEquals(Pending.Min, this);
            Pending.Remove(this);
            _deadline = 0;
            if (next) Changed.Set();
        }
    }

    public void Dispose()
    {
        Cancel();
        _managed?.Dispose();
    }

    private void Fire() => port.Tick();

    private static void Run()
    {
        using var timer = new WindowsDeadline();
        WaitHandle[] handles = [Changed, timer];
        while (true)
        {
            BatchTimer? ready = null;
            TimeSpan remaining = TimeSpan.Zero;
            lock (Pending)
            {
                if (Pending.Min is { } first)
                {
                    long now = Stopwatch.GetTimestamp();
                    if (now >= first._deadline)
                    {
                        Pending.Remove(first);
                        first._deadline = 0;
                        ready = first;
                    }
                    else remaining = Stopwatch.GetElapsedTime(now, first._deadline);
                }
                else remaining = Timeout.InfiniteTimeSpan;
            }
            // Never enter the connection lock with the timer queue locked.
            if (ready != null) ready.Fire();
            else if (remaining == Timeout.InfiniteTimeSpan)
            {
                if (Changed.WaitOne(10000)) continue;
                lock (Pending)
                {
                    if (Pending.Count != 0) continue;
                    _running = false;
                    return;
                }
            }
            else if (timer.Arm(remaining)) WaitHandle.WaitAny(handles);
            else Changed.WaitOne(Math.Clamp((int)Math.Ceiling(remaining.TotalMilliseconds), 1, int.MaxValue));
        }
    }
}
