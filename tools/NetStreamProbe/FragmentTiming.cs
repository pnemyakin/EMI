#if EMI_PROFILE
using System.Buffers.Binary;
using System.Diagnostics;

// Observe a single direction at the proxy input. Every sequence is recorded at its first
// appearance, before the traffic shaper makes its loss and queue decisions.
internal sealed class FragmentTiming
{
    private readonly List<long> _gaps = [];
    private readonly Dictionary<uint, (long First, long Last)> _messages = [];
    private long _previous;

    internal void Record(ReadOnlySpan<byte> datagram, long now)
    {
        uint message = BinaryPrimitives.ReadUInt32LittleEndian(datagram[5..]);
        lock (_gaps)
        {
            if (_previous != 0) _gaps.Add(now - _previous);
            _previous = now;
            long first = _messages.TryGetValue(message, out var observed) ? observed.First : now;
            _messages[message] = (first, now);
        }
    }

    public override string ToString()
    {
        lock (_gaps)
        {
            if (_gaps.Count == 0) return " fragmentTiming=n/a";
            var gaps = _gaps.Order().ToArray();
            double Micros(double q) => gaps[(int)Math.Ceiling(q * gaps.Length) - 1] * 1e6 / Stopwatch.Frequency;
            var messages = _messages.Values.OrderBy(interval => interval.First).ToArray();
            int overlapping = 0;
            long end = messages[0].Last;
            double largest = 0;
            foreach (var next in messages.Skip(1))
            {
                if (next.First < end) ++overlapping;
                else largest = Math.Max(largest, Stopwatch.GetElapsedTime(end, next.First).TotalMilliseconds);
                end = Math.Max(next.Last, end);
            }
            return FormattableString.Invariant(
                $" fragmentGapUs={Micros(.50):F1}/{Micros(.95):F1}/{Micros(.99):F1} blocks={messages.Length} overlap={overlapping} blockIdleMaxMs={largest:F2}");
        }
    }
}
#endif
