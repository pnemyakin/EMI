using System;
using System.Threading;

namespace EMI.NetUDP;

public partial class NetUDPClient
{
    private const int FeedbackBytes = 18;
    private const int FeedbackLifetimeMs = 2000;
    private readonly object _feedbackGate = new();
    private readonly byte[] _feedbackBytes = new byte[FeedbackBytes + sizeof(ulong)];
    private uint _fastSequence, _highestFast, _reportHigh, _receivedFast, _rejectedFast, _report;
    private ulong _recentFast;
    private int _sinceReport;
    private long _reportedAt;
    private byte _lastPressure;
    private uint _peerReport, _peerHighest, _peerCount, _peerRejected;
    private long _skippedFast, _peerRejectedTotal;
    private volatile Sample _sample;
    private sealed record Sample(long At, float? Loss, float Pressure, long Rejected, float Rate);

    public DeliveryFeedback? Feedback
    {
        get
        {
            var sample = _sample;
            if (sample == null) return null;
            long age = _sw.ElapsedMilliseconds - sample.At;
            if (age > FeedbackLifetimeMs) return null;
            return new(TimeSpan.FromMilliseconds(age), sample.Loss, sample.Pressure,
                sample.Rejected, Interlocked.Read(ref _skippedFast), sample.Rate);
        }
    }

    private float Acceptance
    {
        get
        {
            var sample = _sample;
            long now = _sw.ElapsedMilliseconds;
            float rate = sample != null && now - sample.At <= FeedbackLifetimeMs ? sample.Rate : 1f;
            long rttAt = Volatile.Read(ref _lastRtt);
            return rttAt >= 0 && now - rttAt <= FeedbackLifetimeMs
                ? Math.Min(rate, _congestion?.DeliveredRate ?? 1f) : rate;
        }
    }

    private void ResetFeedback()
    {
        _fastSequence = _highestFast = _reportHigh = _receivedFast = _rejectedFast = _report = 0;
        _recentFast = 0;
        _peerReport = _peerHighest = _peerCount = _peerRejected = 0;
        _skippedFast = _peerRejectedTotal = _reportedAt = _sinceReport = _lastPressure = 0;
        _sample = null;
        _lastRtt = -1;
    }

    private void FastArrived(byte[] data, int length, bool fragment)
    {
        if (length <= V2Headers.ReliableHeaderSize) return;
        uint sequence = V2Headers.ReadUInt32(data, 1);
        // The socket has one reader. Ignore duplicates within the recent window.
        int gap = unchecked((int)(sequence - _highestFast));
        if (gap > 0)
        {
            _recentFast = gap >= 64 ? 1UL : (_recentFast << gap) | 1UL;
            _highestFast = sequence;
        }
        else
        {
            if (gap <= -64 || (_recentFast & (1UL << -gap)) != 0) return;
            _recentFast |= 1UL << -gap;
        }
        bool admitted = fragment
            ? ReceiveFragment(data, length, V2Headers.ReliableHeaderSize, false)
            : EnqueuePayload(data, V2Headers.ReliableHeaderSize, length - V2Headers.ReliableHeaderSize);
        lock (_feedbackGate)
        {
            _reportHigh = _highestFast;
            ++_receivedFast;
            if (!admitted) ++_rejectedFast;
            if (++_sinceReport >= 64) ReportFast(_sw.ElapsedMilliseconds);
        }
    }

    private byte Pressure()
    {
        float count = _receiveQueue.Reader.Count / (float)V2Constants.ReceiveQueueCapacity;
        float bytes = Interlocked.Read(ref _queuedBytes) / (float)Math.Max(128L << 20, _receiveLimit);
        return (byte)Math.Clamp(Math.Max(count, bytes) * 255, 0, 255);
    }

    private void FlushFeedback(long now)
    {
        if (now - _reportedAt < 100 || _sinceReport == 0 && _lastPressure < 128) return;
        lock (_feedbackGate)
        {
            if (now - _reportedAt >= 100 && (_sinceReport > 0 || _lastPressure >= 128 && Pressure() < 128))
                ReportFast(now);
        }
    }

    private void ReportFast(long now)
    {
        var data = _feedbackBytes;
        data[0] = (byte)V2PacketType.Feedback;
        V2Headers.WriteUInt32(data, 1, ++_report);
        V2Headers.WriteUInt32(data, 5, _reportHigh);
        V2Headers.WriteUInt32(data, 9, _receivedFast);
        V2Headers.WriteUInt32(data, 13, _rejectedFast);
        data[17] = _lastPressure = Pressure();
        _reportedAt = now;
        _sinceReport = 0;
        SendRaw(data, FeedbackBytes);
    }

    private void ReceiveFeedback(byte[] data, int length)
    {
        if (length != FeedbackBytes) return;
        uint report = V2Headers.ReadUInt32(data, 1);
        if (unchecked((int)(report - _peerReport)) <= 0) return;
        uint highest = V2Headers.ReadUInt32(data, 5), count = V2Headers.ReadUInt32(data, 9);
        uint rejected = V2Headers.ReadUInt32(data, 13);
        uint sent = unchecked(highest - _peerHighest), seen = unchecked(count - _peerCount);
        uint drops = unchecked(rejected - _peerRejected);
        if (drops > seen || unchecked((int)(highest - _fastSequence)) > 0 || sent > int.MaxValue) return;
        float? loss = sent == 0 ? null : Math.Max(0, 1f - seen / (float)sent);
        float pressure = data[17] / 255f;
        float queueRate = Math.Clamp((1 - pressure) * 4, .05f, 1f);
        if (seen != 0) queueRate = Math.Min(queueRate, Math.Max(.05f, 1f - drops / (float)seen));
        float rate = Math.Min(queueRate, Math.Max(.05f, 1 - (loss ?? 0)));
        _peerRejectedTotal += drops;
        _sample = new(_sw.ElapsedMilliseconds, loss, pressure, _peerRejectedTotal, rate);
        (_peerReport, _peerHighest, _peerCount, _peerRejected) = (report, highest, count, rejected);
    }
}
