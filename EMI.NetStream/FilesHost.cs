namespace EMI.NetStream;

/// <summary>The application resolves names to streams and decides which files may be served.</summary>
public sealed class FilesHost : IDisposable, IFileSource
{
    private readonly Client _client;
    private readonly Func<string, Stream?> _resolve;
    private readonly HashSet<NetStreamHost> _open = [];
    private readonly RpcBinding _binding;
    private readonly int _maximum;
    private readonly TimeSpan _openTimeout;
    private int _resolving;
    private bool _disposed;
    /// <summary>Send this connection-specific address to the downloader. It changes on rebind.</summary>
    public RpcAddress Address => _binding.Address;
    public int OpenStreams { get { lock (_open) return _open.Count; } }

    /// <param name="openTimeout">Time allowed to claim a returned address with Describe. Defaults to one minute.</param>
    public FilesHost(Client client, long id, Func<string, Stream?> getFile, int maximumStreams = 32,
        TimeSpan? openTimeout = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maximumStreams, 1);
        _maximum = maximumStreams;
        _openTimeout = openTimeout ?? TimeSpan.FromMinutes(1);
        if (_openTimeout.TotalMilliseconds is < 1 or > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(openTimeout));
        _client = client;
        _resolve = getFile ?? throw new ArgumentNullException(nameof(getFile));
        _binding = IFileSourceRpc.Bind(client, this, id);
        client.Disconnected += Disconnected;
        if (!client.IsConnect) Dispose();
    }

    private void Disconnected(DisconnectInfo _) => Dispose();
    private void Removed(NetStreamHost host) { lock (_open) _open.Remove(host); }

    Task<long> IFileSource.OpenFile(string name)
    {
        lock (_open)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_open.Count + _resolving >= _maximum) throw new IOException("Too many open streams");
            ++_resolving;
        }
        Stream? stream = null;
        NetStreamHost? host = null;
        bool reserved = true;
        try
        {
            stream = _resolve(name);
            if (stream == null) return Task.FromResult(-1L);
            lock (_open)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                host = NetStreamHost.Create(_client, stream);
                host.Closed += Removed;
                if (!host.IsOpen) throw new IOException("Connection closed");
                _open.Add(host);
                --_resolving;
                reserved = false;
                host.ExpectOpen(_openTimeout);
                return Task.FromResult(host.ID);
            }
        }
        catch
        {
            if (host != null) host.Dispose();
            else stream?.Dispose();
            throw;
        }
        finally
        {
            if (reserved) lock (_open) --_resolving;
        }
    }

    public void Dispose()
    {
        NetStreamHost[] streams;
        lock (_open)
        {
            if (_disposed) return;
            _disposed = true;
            streams = _open.ToArray();
            _open.Clear();
        }
        _binding.Dispose();
        _client.Disconnected -= Disconnected;
        foreach (var stream in streams) stream.Close();
    }
}
