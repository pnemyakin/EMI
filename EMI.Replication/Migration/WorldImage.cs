using System.Security.Cryptography;
using SmartPackager;

namespace EMI.Replication.Migration;

/// <summary>One complete immutable world. Local preferences and private player data stay outside TWorld.</summary>
public sealed class WorldImage<TWorld>
{
    private readonly WireCodec<TWorld> _codec;
    private readonly byte[] _bytes;
    public WorldHead Head { get; }
    public int Length => _bytes.Length;
    public ReadOnlySpan<byte> Bytes => _bytes;

    internal WorldImage(WireCodec<TWorld> codec, byte[] bytes, WorldHead head) =>
        (_codec, _bytes, Head) = (codec, bytes, head);

    public static WorldImage<TWorld> Capture(HostSession host, long revision, NetworkConfiguration configuration,
        WireCodec<TWorld> codec, TWorld world)
    {
        if (codec.Lifetime != PayloadLifetime.Independent || revision < 0)
            throw new ArgumentException("Expected a complete independent world");
        byte[] bytes = codec.Pack(world);
        return new(codec, bytes, new(host, revision, Fingerprint(codec, bytes), configuration.Hash));
    }

    internal static string Fingerprint(WireCodec<TWorld> codec, ReadOnlySpan<byte> data)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        hash.AppendData(System.Text.Encoding.UTF8.GetBytes(codec.Schema));
        hash.AppendData([0]);
        hash.AppendData(data);
        return Convert.ToHexString(hash.GetHashAndReset());
    }

    public TWorld Restore() => _codec.Unpack(_bytes);

    internal WorldImage<TWorld> Reassign(WorldHead head)
    {
        if (head != (Head with { Session = head.Session })) throw new InvalidOperationException("Different checkpoint");
        return new(_codec, _bytes, head);
    }
}

/// <summary>Only a complete, verified transfer can replace a local checkpoint.</summary>
public sealed class WorldTransfer<TWorld> : IDisposable
{
    private readonly WireCodec<TWorld> _codec;
    private readonly WorldHead _expected;
    private byte[]? _bytes;
    private int _written;

    public WorldTransfer(WireCodec<TWorld> codec, WorldHead expected, int length, int limit)
    {
        if (length < 0 || length > limit || codec.Lifetime != PayloadLifetime.Independent)
            throw new ArgumentOutOfRangeException(nameof(length));
        (_codec, _expected, _bytes) = (codec, expected, new byte[length]);
    }

    public void Append(int position, ReadOnlySpan<byte> chunk)
    {
        var bytes = _bytes ?? throw new ObjectDisposedException(nameof(WorldTransfer<TWorld>));
        if (position != _written || chunk.Length > bytes.Length - position)
            throw new InvalidDataException("Non-contiguous world transfer");
        chunk.CopyTo(bytes.AsSpan(position));
        _written += chunk.Length;
    }

    public WorldImage<TWorld> Finish()
    {
        var bytes = _bytes ?? throw new ObjectDisposedException(nameof(WorldTransfer<TWorld>));
        if (_written != bytes.Length || WorldImage<TWorld>.Fingerprint(_codec, bytes) != _expected.Digest)
            throw new InvalidDataException("Incomplete or corrupt world");
        _ = _codec.Unpack(bytes);
        _bytes = null;
        return new(_codec, bytes, _expected);
    }

    public void Dispose() => _bytes = null;
}
