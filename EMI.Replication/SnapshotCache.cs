using EMI.Network;
using SmartPackager;

namespace EMI.Replication;

// Protected by the host gate. Only the creation and state sections are shared.
// Headers contain private, connection-specific addresses, subscriptions and revisions.
internal sealed class SnapshotCache(BufferBudget budget, int capacity, TimeProvider time) : IDisposable
{
    private readonly record struct Key(EntityKey Entity, long Revision, bool Show, ulong Mask, int BaseBytes)
    {
        internal Key(RecordHeader record) : this(record.Key, record.Revision, record.Kind == Change.Show,
            record.Mask, WireNumbers.Size((ulong)record.BaseRevision)) { }
    }

    internal readonly record struct Entry(ReadOnlyMemory<byte> Bytes, int Creation, bool Full);
    private readonly Dictionary<Key, Entry> _values = [];
    private readonly List<byte[]> _pages = [];
    private Memory<byte> _free;
    private readonly int _capacity = capacity;
    private int _remaining = capacity;
    internal int Users;
    private long _since = time.GetTimestamp();

    // A continuous stream of overlapping flushes need not have an idle period.
    // Recycle old pages on a new publication instead of pinning the first revisions indefinitely.
    internal void Expire()
    {
        long now = time.GetTimestamp();
        if (time.GetElapsedTime(_since, now) < TimeSpan.FromSeconds(1)) return;
        Clear();
        _remaining = _capacity;
        _since = now;
    }

    internal bool Find(RecordHeader record, out Entry value) => _values.TryGetValue(new(record), out value);

    internal void Remember(RecordHeader record, ReadOnlySpan<byte> bytes, int creation, bool full)
    {
        // Bound dictionary growth even for zero-byte values. A miss just packs normally.
        const int entry = 96;
        if (_remaining < entry) return;
        if (bytes.Length > _free.Length)
        {
            if (bytes.Length > _remaining - entry) return;
            int request = Math.Min(_remaining - entry, Math.Max(bytes.Length, 4096));
            if (request < 4096) request = 1 << System.Numerics.BitOperations.Log2((uint)request);
            if (request < bytes.Length) return;
            byte[] page;
            try { page = BufferBudget.Rent(request, budget); }
            catch (BufferLimitException) { return; }
            if (page.Length > _remaining - entry)
            {
                BufferBudget.Return(page, budget);
                return;
            }
            _remaining -= page.Length;
            _pages.Add(page);
            _free = page;
        }
        bytes.CopyTo(_free.Span);
        _values.Add(new(record), new(_free[..bytes.Length], creation, full));
        _remaining -= entry;
        _free = _free[bytes.Length..];
    }

    public void Dispose() => Clear();

    private void Clear()
    {
        _values.Clear();
        foreach (var page in _pages) BufferBudget.Return(page, budget);
        _pages.Clear();
        _free = default;
        _remaining = 0;
    }
}
