using EMI.Generated;
using EMI.NGC;
using System.Runtime.CompilerServices;

namespace EMI.NetStream;

public static class StreamContracts
{
    public static IContractModule Instance => EMI_NetStreamContracts.Instance;
    public const int MaxBlock = 4 << 20;
    // Reply kind, correlation, status, RawBuffer size.
    internal static int ReadLimit(int limit) => Math.Min(MaxBlock, limit - 10 - 4);
    // Kind, index, instance, correlation, ordered sequence, position, RawBuffer size.
    internal static int WriteLimit(Client client) =>
        Math.Min(MaxBlock, client.Settings.SendLimit - (1 + client.Configuration.IndexWidth + 8 + 8 + 8 + 8 + 4));

    private static readonly ConditionalWeakTable<Client, SemaphoreSlim> Active = new();
    internal static SemaphoreSlim Window(Client client) => Active.GetValue(client, static _ => new(4, 4));
}

public struct StreamInfo
{
    public bool CanRead, CanWrite, CanSeek;
    public long Position, Length;
}

[RpcContract]
public interface IRemoteStream
{
    Task<StreamInfo> Describe();
    [Ordered(254)] Task<RawBuffer> Read(long position, int count, CancellationToken token);
    [Ordered(254)] Task Write(long position, RawBuffer bytes, CancellationToken token);
    [Ordered(254)] Task Flush(CancellationToken token);
    [Ordered(254)] Task Resize(long length, CancellationToken token);
    [Ordered(254), OneWay] Task Close();
}

[RpcContract]
public interface IFileSource
{
    Task<long> OpenFile(string name);
}

public sealed class NetStreamHost : IRemoteStream, IDisposable
{
    private static long _next;
    private readonly Stream _stream;
    private readonly Client _client;
    private readonly SemaphoreSlim _access = new(1, 1);
    private readonly RpcBinding _binding;
    private int _closed;
    private Timer? _unclaimed;
    internal event Action<NetStreamHost>? Closed;
    public long ID => _binding.Address.Value;
    public bool IsOpen => Volatile.Read(ref _closed) == 0;
    public static NetStreamHost Create(Client client, Stream stream) => new(client, stream);

    private NetStreamHost(Client client, Stream stream)
    {
        _stream = stream ?? throw new ArgumentNullException(nameof(stream));
        _client = client;
        _binding = IRemoteStreamRpc.Bind(client, this, Interlocked.Increment(ref _next));
        client.Disconnected += Disconnected;
        if (!client.IsConnect) Dispose();
    }

    private void Disconnected(DisconnectInfo _) => Dispose();

    // FilesHost can lose the client before it learns the returned address.
    // Standalone streams have no such timer. A claimed stream can remain idle.
    internal void ExpectOpen(TimeSpan timeout)
    {
        var timer = new Timer(static state => ((NetStreamHost)state!).Expire(), this,
            Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        _unclaimed = timer;
        if (IsOpen) timer.Change(timeout, Timeout.InfiniteTimeSpan);
        else CancelExpiry();
    }

    private bool CancelExpiry()
    {
        var timer = Interlocked.Exchange(ref _unclaimed, null);
        timer?.Dispose();
        return timer != null;
    }

    private void Expire()
    {
        if (CancelExpiry()) Dispose();
    }

    async Task<StreamInfo> IRemoteStream.Describe()
    {
        CancelExpiry();
        await _access.WaitAsync(_client.Lifetime).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(!IsOpen, this);
            return new StreamInfo
            {
                CanRead = _stream.CanRead, CanWrite = _stream.CanWrite, CanSeek = _stream.CanSeek,
                Length = _stream.CanSeek ? _stream.Length : -1,
                Position = _stream.CanSeek ? _stream.Position : 0
            };
        }
        finally { _access.Release(); }
    }

    private void Move(long position)
    {
        ObjectDisposedException.ThrowIf(!IsOpen, this);
        ArgumentOutOfRangeException.ThrowIfNegative(position);
        if (_stream.CanSeek && _stream.Position != position) _stream.Position = position;
    }

    async Task<RawBuffer> IRemoteStream.Read(long position, int count, CancellationToken token)
    {
        if (count < 0 || count > StreamContracts.ReadLimit(_client.Settings.SendLimit))
            throw new ArgumentOutOfRangeException(nameof(count));
        var window = StreamContracts.Window(_client);
        await window.WaitAsync(token).ConfigureAwait(false);
        try
        {
            await _access.WaitAsync(token).ConfigureAwait(false);
            try
            {
                Move(position);
                var result = _client.RentBlock(count);
                try
                {
                    int n = await _stream.ReadAtLeastAsync(result.Memory, _stream.CanSeek ? count : Math.Min(1, count),
                        throwOnEndOfStream: false, token).ConfigureAwait(false);
                    result.Truncate(n);
                    return result;
                }
                catch { result.Dispose(); throw; }
            }
            finally { _access.Release(); }
        }
        finally { window.Release(); }
    }

    async Task IRemoteStream.Write(long position, RawBuffer bytes, CancellationToken token)
    {
        if (bytes.Length > StreamContracts.MaxBlock) throw new ArgumentOutOfRangeException(nameof(bytes));
        await _access.WaitAsync(token).ConfigureAwait(false);
        try
        {
            Move(position);
            await _stream.WriteAsync(bytes.Memory, token).ConfigureAwait(false);
        }
        finally { _access.Release(); }
    }

    async Task IRemoteStream.Flush(CancellationToken token)
    {
        await _access.WaitAsync(token).ConfigureAwait(false);
        try { await _stream.FlushAsync(token).ConfigureAwait(false); }
        finally { _access.Release(); }
    }

    async Task IRemoteStream.Resize(long length, CancellationToken token)
    {
        await _access.WaitAsync(token).ConfigureAwait(false);
        try { _stream.SetLength(length); }
        finally { _access.Release(); }
    }

    Task IRemoteStream.Close() { Dispose(); return Task.CompletedTask; }
    public void Close() => Dispose();
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _closed, 1) != 0) return;
        CancelExpiry();
        _client.Disconnected -= Disconnected;
        _binding.Dispose();
        try { Closed?.Invoke(this); }
        finally { _ = CloseStream(); }
    }

    private async Task CloseStream()
    {
        await _access.WaitAsync().ConfigureAwait(false);
        try { await _stream.DisposeAsync().ConfigureAwait(false); }
        finally { _access.Release(); }
    }
}
