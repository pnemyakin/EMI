using System;
using System.Collections.Generic;

namespace EMI.NetUDP;

/// <summary>
/// Accepted sequence intervals in a sliding window. Unwrap against the last accepted
/// sequence, so adjacent values straddling uint.MaxValue remain a single interval.
/// Only the current tail changes for sequential arrivals.
/// </summary>
internal sealed class AckHistory
{
    internal const int Window = 8192;
    private readonly List<(long First, long Last)> _ranges = new();
    private long _top;
    internal bool Any => _ranges.Count != 0;
    internal uint Newest => unchecked((uint)_top);
    internal void Clear() { _ranges.Clear(); _top = 0; }

    internal void Record(uint sequence)
    {
        if (_ranges.Count == 0)
        {
            _ranges.Add((sequence, sequence));
            _top = sequence;
            return;
        }
        long point = _top + unchecked((int)(sequence - Newest));
        if (point < _top - Window) return;
        if (point > _top)
        {
            if (point == _top + 1) _ranges[^1] = (_ranges[^1].First, point);
            else _ranges.Add((point, point));
            _top = point;
            long floor = point - Window;
            int expired = 0;
            while (_ranges[expired].Last < floor) ++expired;
            if (expired != 0) _ranges.RemoveRange(0, expired);
            if (_ranges[0].First < floor) _ranges[0] = (floor, _ranges[0].Last);
            return;
        }

        int low = 0, high = _ranges.Count - 1;
        while (low < high)
        {
            int mid = (low + high) / 2;
            if (_ranges[mid].Last < point) low = mid + 1;
            else high = mid;
        }
        var next = _ranges[low];
        if (point >= next.First) return;
        bool left = low != 0 && _ranges[low - 1].Last + 1 == point;
        bool right = point + 1 == next.First;
        if (left)
        {
            _ranges[low - 1] = (_ranges[low - 1].First, right ? next.Last : point);
            if (right) _ranges.RemoveAt(low);
        }
        else if (right) _ranges[low] = (point, next.Last);
        else _ranges.Insert(low, (point, point));
    }

    internal int Snapshot(Span<SackRange> output, out ulong bits)
    {
        bits = 0;
        int n = 0;
        for (int i = _ranges.Count - 1; i >= 0; --i)
        {
            var (first, last) = _ranges[i];
            int lo = Math.Max(0, (int)(_top - last) - 1);
            int hi = Math.Min(64, (int)(_top - first));
            if (lo < hi) bits |= (ulong.MaxValue >> (64 - (hi - lo))) << lo;
            last = Math.Min(last, _top - 65);
            if (first > last) continue;
            if (n == output.Length) break;
            output[n++] = new SackRange(unchecked((uint)first), unchecked((uint)last));
        }
        return n;
    }
}
