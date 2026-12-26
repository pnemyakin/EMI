#nullable enable
using System.Buffers;
using System.Numerics;
using EMI.NGC;

namespace EMI.Network;

/// <summary>Accounts for retained storage across a connection and, on a server, every listener.</summary>
public sealed class BufferBudget
{
    private readonly BufferBudget? _server;
    private readonly long _limit;
    private long _held;
    public long Held => Volatile.Read(ref _held);
    public long Limit => _limit;

    internal BufferBudget(long bytes, BufferBudget? server = null) => (_limit, _server) = (bytes, server);

    public bool TryReserve(int bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        long before;
        do
        {
            before = Held;
            if (bytes > _limit - before) return false;
        }
        while (Interlocked.CompareExchange(ref _held, before + bytes, before) != before);
        if (_server == null || _server.TryReserve(bytes)) return true;
        Interlocked.Add(ref _held, -bytes);
        return false;
    }

    public void Release(int bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        _server?.Release(bytes);
        Interlocked.Add(ref _held, -bytes);
    }

    // Bursts often leave the producer's thread and return from the transport.
    // Keep an exact-size, bounded cache above the shared pool for this case only.
    private sealed class PacketBucket
    {
        private readonly Stack<byte[]> _free = [];
        private readonly System.Threading.Lock _gate = new();

        internal byte[] Take(int length)
        {
            lock (_gate)
                if (_free.TryPop(out var packet)) return packet;
            return ArrayPool<byte>.Shared.Rent(length);
        }

        internal void Put(byte[] packet)
        {
            lock (_gate)
            {
                if (_free.Count < 512)
                {
                    _free.Push(packet);
                    return;
                }
            }
            ArrayPool<byte>.Shared.Return(packet);
        }
    }

    private static class SmallPackets
    {
        // Eight process-wide partitions, five size classes (16..256 bytes).
        // At most 8 * 512 * (16 + 32 + 64 + 128 + 256) = 1,984 KiB of array data.
        private static readonly PacketBucket[] Buckets = CreateBuckets();

        private static PacketBucket[] CreateBuckets()
        {
            var buckets = new PacketBucket[8 * 5];
            for (int i = 0; i < buckets.Length; ++i) buckets[i] = new();
            return buckets;
        }

        internal static PacketBucket For(long clientId, int exponent) =>
            Buckets[(int)(clientId & 7) * 5 + exponent - 4];
    }

    internal byte[] RentPacket(int length, long clientId)
    {
        if (length is < 1 or > 256) return Rent(length, this);
        int exponent = Math.Max(4, BitOperations.Log2((uint)(length - 1)) + 1);
        // Reserve the entire size class once, including on a cache hit.
        return Rent(1 << exponent, this, SmallPackets.For(clientId, exponent));
    }

    internal void ReturnPacket(byte[] array, long clientId)
    {
        if (array.Length is >= 16 and <= 256 && BitOperations.IsPow2(array.Length))
        {
            SmallPackets.For(clientId, BitOperations.Log2((uint)array.Length)).Put(array);
            Release(array.Length);
        }
        else Return(array, this);
    }

    internal static byte[] Rent(int length, BufferBudget? budget)
    {
        // Small transport frames have the same size classes as the shared pool.
        // Reserve once for the full array. The rent below still checks its actual capacity.
        if (budget != null && length is > 0 and <= 8192)
            length = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(length, 16));
        return Rent(length, budget, null);
    }

    private static byte[] Rent(int length, BufferBudget? budget, PacketBucket? bucket)
    {
        if ((uint)length > Array.MaxLength) throw new ArgumentOutOfRangeException(nameof(length));
        if (budget != null && !budget.TryReserve(length)) throw new BufferLimitException();
        byte[] array;
        try { array = bucket?.Take(length) ?? ArrayPool<byte>.Shared.Rent(length); }
        catch { budget?.Release(length); throw; }
        if (budget == null || array.Length == length || budget.TryReserve(array.Length - length)) return array;
        ArrayPool<byte>.Shared.Return(array);
        budget.Release(length);
        throw new BufferLimitException();
    }

    internal static void Return(byte[] array, BufferBudget? budget)
    {
        ArrayPool<byte>.Shared.Return(array);
        budget?.Release(array.Length);
    }
}

public sealed class BufferLimitException() : IOException("EMI buffer budget exceeded");

/// <summary>Single-owner pool lease. A partial message can hand its buffer directly to the RPC reader.</summary>
public sealed class PacketBuffer : INGCArray
{
    private readonly BufferBudget? _budget;
    private byte[]? _bytes;
    public int Length { get; private set; }
    public int Offset { get; set; }
    internal byte[]? Storage => Volatile.Read(ref _bytes);
    public byte[] Bytes => _bytes ?? throw new ObjectDisposedException(nameof(PacketBuffer));

    public PacketBuffer(int length, BufferBudget? budget = null)
    {
        Length = length;
        _budget = budget;
        _bytes = BufferBudget.Rent(length, budget);
    }

    public void SetLength(int length) => Length = (uint)length <= Bytes.Length ? length :
        throw new ArgumentOutOfRangeException(nameof(length));

    public void Dispose()
    {
        var data = Interlocked.Exchange(ref _bytes, null);
        if (data != null) BufferBudget.Return(data, _budget);
    }
}
