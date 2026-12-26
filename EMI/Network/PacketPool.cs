#nullable enable
using EMI.NGC;

namespace EMI.Network;

/// <summary>Packet leases for one transport session. Only empty holders are cached.</summary>
public sealed class PacketPool
{
    private readonly BufferBudget _budget;
    internal PacketPool(BufferBudget budget) => _budget = budget;
    private readonly Stack<Holder> _free = [];
    private readonly System.Threading.Lock _gate = new();

    /// <summary>Rent an exclusive packet with zero offset. Transfer it or dispose
    /// it exactly once. Never access the holder or its bytes after either action.</summary>
    public INGCArray Rent(int length)
    {
        Holder holder;
        lock (_gate) holder = _free.TryPop(out var free) ? free : new Holder(this);
        holder.Initialize(BufferBudget.Rent(length, _budget), length);
        return holder;
    }

    private void Return(Holder holder, byte[] bytes)
    {
        BufferBudget.Return(bytes, _budget);
        lock (_gate) if (_free.Count < 128) _free.Push(holder);
    }

    // Only the packet's current owner can begin a batch. All its readers must
    // release their references before the holder can return to this pool.
    internal static SharedPacket Share(INGCArray storage)
    {
        var packet = storage is Holder holder ? holder.Batch ??= new(holder) : new SharedPacket(storage);
        packet.Begin();
        return packet;
    }

    internal sealed class SharedPacket(INGCArray storage) : IDisposable
    {
        private int _references;
        internal void Begin() => _references = 1;
        internal SharedPacket Retain()
        {
            Interlocked.Increment(ref _references);
            return this;
        }
        public void Dispose()
        {
            if (Interlocked.Decrement(ref _references) == 0) storage.Dispose();
        }
    }

    private sealed class Holder(PacketPool owner) : INGCArray
    {
        internal SharedPacket? Batch;
        private byte[]? _bytes;
        public byte[] Bytes => _bytes ?? throw new ObjectDisposedException(nameof(Holder));
        public int Length { get; private set; }
        public int Offset { get; set; }
        internal void Initialize(byte[] bytes, int length) => (_bytes, Length, Offset) = (bytes, length, 0);
        public void Dispose()
        {
            var bytes = Interlocked.Exchange(ref _bytes, null);
            if (bytes != null) owner.Return(this, bytes);
        }
    }
}
