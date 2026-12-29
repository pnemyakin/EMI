using EMI.NGC;

namespace EMI.NetStream;

/// <summary>Asynchronous positional operations. Each instance has its own cursor.</summary>
public sealed class NetStreamRemote : Stream
{
    private readonly IRemoteStreamProxy _proxy;
    private readonly Client _client;
    private StreamInfo _info;
    private Task? _closing;
    public override bool CanRead => Volatile.Read(ref _closing) == null && _info.CanRead;
    public override bool CanSeek => Volatile.Read(ref _closing) == null && _info.CanSeek;
    public override bool CanWrite => Volatile.Read(ref _closing) == null && _info.CanWrite;
    public override long Length => CanSeek ? _info.Length : throw new NotSupportedException();
    public override long Position { get => _info.Position; set => Seek(value, SeekOrigin.Begin); }

    private NetStreamRemote(Client client, IRemoteStreamProxy proxy, StreamInfo info) =>
        (_client, _proxy, _info) = (client, proxy, info);

    public static async Task<NetStreamRemote> Open(Client client, long id, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(id);
        var proxy = IRemoteStreamRpc.Remote(client, new(id));
        var info = await proxy.Describe(cancellationToken).ConfigureAwait(false);
        if (info.Position < 0 || info.CanSeek && info.Length < 0) throw new InvalidDataException("Invalid remote stream");
        return new(client, proxy, info);
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        if (!CanSeek) throw new NotSupportedException();
        long next = checked(offset + (origin switch
        {
            SeekOrigin.Begin => 0,
            SeekOrigin.Current => _info.Position,
            SeekOrigin.End => _info.Length,
            _ => throw new ArgumentOutOfRangeException(nameof(origin))
        }));
        if (next < 0) throw new IOException("Seek before start");
        return _info.Position = next;
    }

    public Task<long> SeekAsync(long offset, SeekOrigin origin, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(Seek(offset, origin));
    }

    public Task SetPositionAsync(long value, CancellationToken cancellationToken = default) =>
        SeekAsync(value, SeekOrigin.Begin, cancellationToken);

    public async Task SetLengthAsync(long value, CancellationToken cancellationToken = default)
    {
        if (!CanWrite || !CanSeek) throw new NotSupportedException();
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        await _proxy.Resize(value, cancellationToken).ConfigureAwait(false);
        _info.Length = value;
        _info.Position = Math.Min(Position, value);
    }

    internal Task<RawBuffer> ReadAt(long offset, int count, CancellationToken token) => _proxy.Read(offset, count, token);

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        if (!CanRead) throw new NotSupportedException();
        if (buffer.IsEmpty || CanSeek && Position >= Length) return 0;
        int count = Math.Min(buffer.Length, StreamContracts.ReadLimit(_client.Settings.ReceiveLimit));
        if (CanSeek) count = (int)Math.Min(count, Length - Position);
        using var data = await ReadAt(Position, count, cancellationToken).ConfigureAwait(false);
        if (data.Length > count) throw new InvalidDataException("Oversized stream reply");
        data.Memory.CopyTo(buffer);
        _info.Position = checked(_info.Position + data.Length);
        return data.Length;
    }

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        if (!CanWrite) throw new NotSupportedException();
        while (!buffer.IsEmpty)
        {
            int length = Math.Min(buffer.Length, StreamContracts.WriteLimit(_client));
            using var data = _client.RentBlock(length);
            buffer[..length].CopyTo(data.Memory);
            await _proxy.Write(Position, data, cancellationToken).ConfigureAwait(false);
            _info.Position = checked(Position + length);
            _info.Length = Math.Max(_info.Length, Position);
            buffer = buffer[length..];
        }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken token) =>
        ReadAsync(buffer.AsMemory(offset, count), token).AsTask();
    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken token) =>
        WriteAsync(buffer.AsMemory(offset, count), token).AsTask();
    public override Task FlushAsync(CancellationToken token) => _proxy.Flush(token);
    // Stream-based consumers such as BinaryReader require synchronous methods. Use
    // the same checked, bounded operations. Never wait here on a thread needed by
    // the peer's dispatcher (for instance the single pump of a local game).
    public override void Flush() => FlushAsync(default).GetAwaiter().GetResult();
    public override int Read(byte[] buffer, int offset, int count) =>
        ReadAsync(buffer, offset, count, default).GetAwaiter().GetResult();
    public override void Write(byte[] buffer, int offset, int count) =>
        WriteAsync(buffer, offset, count, default).GetAwaiter().GetResult();
    public override void SetLength(long value) => SetLengthAsync(value).GetAwaiter().GetResult();

    public async Task CloseAsync(CancellationToken cancellationToken = default)
    {
        Task close;
        lock (_proxy)
        {
            if (_closing == null)
            {
                cancellationToken.ThrowIfCancellationRequested();
                // Once started, cancellation affects only this caller's wait.
                // DisposeAsync and concurrent closes observe the same send.
                _closing = _client.IsConnect ? _proxy.Close() : Task.CompletedTask;
            }
            close = _closing;
        }
        await close.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    public override async ValueTask DisposeAsync()
    {
        try { await CloseAsync().ConfigureAwait(false); }
        finally { base.Dispose(true); GC.SuppressFinalize(this); }
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing) _ = CloseAsync();
        base.Dispose(disposing);
    }
}
