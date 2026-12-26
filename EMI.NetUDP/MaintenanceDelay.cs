#nullable enable
using System;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;

namespace EMI.NetUDP;

/// <summary>One non-overlapping, one-shot wait per active maintenance loop.</summary>
internal sealed class MaintenanceDelay : IValueTaskSource, IDisposable
{
    private static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(V2Constants.RetransmitTickIntervalMs);
    private readonly ITimer _timer;
    private ManualResetValueTaskSourceCore<bool> _completion;

    internal MaintenanceDelay(TimeProvider clock)
    {
        _timer = clock.CreateTimer(static state => ((MaintenanceDelay)state!)._completion.SetResult(true),
            this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
    }

    // The loop is the only consumer. It awaits each result exactly once before rearming or
    // disposing. No early cancellation or periodic callback can complete a later wait.
    internal ValueTask WaitAsync()
    {
        _completion.Reset();
        _timer.Change(Interval, Timeout.InfiniteTimeSpan);
        return new ValueTask(this, _completion.Version);
    }

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _completion.GetStatus(token);
    void IValueTaskSource.GetResult(short token) => _completion.GetResult(token);
    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token,
        ValueTaskSourceOnCompletedFlags flags) => _completion.OnCompleted(continuation, state, token, flags);

    public void Dispose() => _timer.Dispose();
}
