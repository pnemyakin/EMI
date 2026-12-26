using System.Buffers.Binary;

namespace EMI.Batching;

/// <summary>Manual by default. An interval sets the maximum age of the first frame in each batch.</summary>
public sealed class RpcBatching : IBatchFactory
{
    public int Capacity { get; }
    public TimeSpan? Interval { get; }
    public RpcBatching(int capacity = 1200, TimeSpan? interval = null)
    {
        if (capacity < 7) throw new ArgumentOutOfRangeException(nameof(capacity));
        if (interval is { } time && (time < TimeSpan.FromMilliseconds(1) || time.TotalMilliseconds > int.MaxValue))
            throw new ArgumentOutOfRangeException(nameof(interval));
        Capacity = capacity;
        Interval = interval;
    }

    public IRpcBatch Create(Client.BatchPort port) => new Accumulator(this, port);

    private sealed class Accumulator(RpcBatching settings, Client.BatchPort port) : IRpcBatch
    {
        private sealed class Lane
        {
            // Count is the active record count. The handle can stay with this lane
            // after Send has transferred its buffer and reservation to the queue.
            internal Client.BatchPacket? Packet;
            internal int Used, Count;
            internal long Started;

            internal void Submit(BatchFlush reason)
            {
                int count = Count;
                if (count == 0) return;
                Count = 0;
                Packet!.Send(Used, count, reason);
            }
        }

        private readonly Lane _guaranteed = new(), _fast = new();
        private BatchTimer? _timer;
        private Lane Select(bool reliable) => reliable ? _guaranteed : _fast;

        public Span<byte> Begin(int frameBytes, bool reliable)
        {
            var lane = Select(reliable);
            if (lane.Count != 0 && frameBytes > Math.Min(lane.Packet!.Capacity, port.Limit) - lane.Used - 4)
                lane.Submit(BatchFlush.Overflow);
            if (lane.Count == 0)
            {
                var packet = port.OpenFor(frameBytes, settings.Capacity, reliable, lane.Packet, out bool pressure);
                if (packet == null)
                {
                    if (pressure) Flush(BatchFlush.Pressure);
                    return default;
                }
                lane.Packet ??= packet;
                lane.Used = 1;
                if (settings.Interval != null) lane.Started = port.Time.GetTimestamp();
            }
            var buffer = lane.Packet!.Buffer;
            BinaryPrimitives.WriteInt32LittleEndian(buffer[lane.Used..], frameBytes);
            lane.Used += 4 + frameBytes;
            ++lane.Count;
            return buffer.Slice(lane.Used - frameBytes, frameBytes);
        }

        public void Commit(bool reliable)
        {
            var lane = Select(reliable);
            if (lane.Used == lane.Packet!.Capacity) lane.Submit(BatchFlush.Full);
            else if (lane.Count == 1 && settings.Interval != null) Schedule();
        }

        public void Flush(BatchFlush reason)
        {
            _guaranteed.Submit(reason);
            _fast.Submit(reason);
            _timer?.Cancel();
        }

        private TimeSpan Remaining(Lane lane) => lane.Count == 0 ? TimeSpan.MaxValue :
            settings.Interval!.Value - port.Time.GetElapsedTime(lane.Started);

        private void Schedule()
        {
            var left = Remaining(_guaranteed);
            var right = Remaining(_fast);
            var due = left < right ? left : right;
            if (due == TimeSpan.MaxValue) { _timer?.Cancel(); return; }
            if (due < TimeSpan.Zero) due = TimeSpan.Zero;
            (_timer ??= new BatchTimer(port)).Set(due);
        }

        public void Tick()
        {
            // A callback queued before a Flush may run after a new batch started.
            if (Remaining(_guaranteed) <= TimeSpan.Zero) _guaranteed.Submit(BatchFlush.Deadline);
            if (Remaining(_fast) <= TimeSpan.Zero) _fast.Submit(BatchFlush.Deadline);
            Schedule();
        }

        public void Dispose()
        {
            _timer?.Dispose();
            _guaranteed.Packet?.Dispose();
            _fast.Packet?.Dispose();
        }
    }
}
