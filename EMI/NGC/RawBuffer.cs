#nullable enable
using System;
using EMI.Network;

namespace EMI.NGC;

/// <summary>
/// A pool lease with a logical length. All copies share one release. Incoming parameters
/// are returned by EMI after the handler finishes. Copy retained data or use OwnedBlock.
/// A RawBuffer returned from an RPC is owned by its caller.
/// </summary>
public struct RawBuffer : IDisposable
{
    private PacketBuffer? _array;
    private int _length;

    public RawBuffer(int size) : this(new PacketBuffer(size)) { }
    internal RawBuffer(PacketBuffer array) => (_array, _length) = (array, array.Length);

    public readonly byte[]? Bytes => _array?.Storage;
    public readonly int Offset => _array?.Offset ?? 0;
    public readonly int Length => Bytes == null ? 0 : _length;
    public readonly bool IsEmpty => Length == 0;
    public readonly Span<byte> Span => Bytes is { } data ? data.AsSpan(Offset, _length) : default;
    public readonly Memory<byte> Memory => Bytes is { } data ? data.AsMemory(Offset, _length) : default;

    public void Truncate(int length)
    {
        if ((uint)length > (uint)Length) throw new ArgumentOutOfRangeException(nameof(length));
        _length = length;
    }

    public void Dispose()
    {
        _array?.Dispose();
        _array = null;
    }

    public override readonly string ToString() => Bytes == null ? "RawBuffer(disposed)" : $"RawBuffer({Length} bytes)";
}
