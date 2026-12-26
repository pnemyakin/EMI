using System.Globalization;
using EMI.Network;

namespace EMI.Steam;

public enum SteamState { Connecting, Connected, Closed }
public enum SteamSend { Sent, Busy, Failed }
public readonly record struct SteamStatus(uint Connection, uint Listener, ulong Remote, SteamState State);

/// <summary>Adapter over a single Steamworks instance. Calls are serialized by SteamTransport.</summary>
public interface ISteamSocketApi : IDisposable
{
    int MaxMessage { get; }
    uint CreateListenSocketP2P(int port);
    uint ConnectP2P(ulong steamId, int port);
    bool AcceptConnection(uint connection);
    void CloseConnection(uint connection);
    void CloseListenSocket(uint listener);
    SteamSend Send(uint connection, ReadOnlySpan<byte> packet, bool reliable);
    void Poll(Action<SteamStatus> report);
    // Invoke receive synchronously while the buffer is valid. Return false on transport failure.
    bool Receive(uint connection, Action<ReadOnlyMemory<byte>> receive, int maximum);
}

/// <summary>
/// Steam addresses use decimal SteamID64#virtualPort. Listeners take the port alone.
/// Owns the supplied API. Call Pump frequently, including during scene loading, or run RunAsync.
/// </summary>
public sealed class SteamTransport : INetworkService, IDisposable
{
    private readonly object _gate = new();
    private readonly ISteamSocketApi _api;
    private readonly Func<ulong, bool> _admit;
    private readonly int _limit;
    private readonly ExternalTransport _transport;
    private readonly Dictionary<uint, Action<IMessageLink>> _listeners = [];
    private readonly Dictionary<uint, Link> _links = [];
    private readonly List<Link> _active = [];
    private readonly Action<SteamStatus> _report;
    private bool _disposed, _pumping;

    public SteamTransport(ISteamSocketApi api, Func<ulong, bool> admit, int maxConnections = 256)
    {
        ArgumentNullException.ThrowIfNull(api);
        ArgumentNullException.ThrowIfNull(admit);
        if (maxConnections < 1 || api.MaxMessage < 128) throw new ArgumentOutOfRangeException(nameof(maxConnections));
        _api = api;
        _admit = admit;
        _limit = maxConnections;
        _report = Status;
        _transport = new ExternalTransport(Connect, Listen, capacity: 4096);
    }

    public INetworkClient GetNewClient() => _transport.GetNewClient();
    public INetworkServer GetNewServer() => _transport.GetNewServer();

    private static int Port(ReadOnlySpan<char> address) =>
        int.TryParse(address, NumberStyles.None, CultureInfo.InvariantCulture, out int port) && port <= ushort.MaxValue
            ? port : throw new FormatException("Expected Steam virtual port 0..65535");

    private IDisposable Listen(string address, Action<IMessageLink> accept)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var id = _api.CreateListenSocketP2P(Port(address));
            if (id == 0) throw new IOException("Steam could not open virtual port");
            _listeners.Add(id, accept);
            return new Listener(this, id);
        }
    }

    private sealed class Listener(SteamTransport owner, uint id) : IDisposable
    {
        public void Dispose()
        {
            lock (owner._gate)
                if (owner._listeners.Remove(id)) owner._api.CloseListenSocket(id);
        }
    }

    private async ValueTask<IMessageLink> Connect(string address, CancellationToken token)
    {
        int at = address.IndexOf('#');
        if (at <= 0 || !ulong.TryParse(address.AsSpan(0, at), NumberStyles.None, CultureInfo.InvariantCulture, out var remote)
            || remote == 0) throw new FormatException("Expected SteamID64#virtualPort");
        int port = Port(address.AsSpan(at + 1));
        token.ThrowIfCancellationRequested();
        Link link;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_links.Count >= _limit) throw new IOException("Steam connection limit");
            var connection = _api.ConnectP2P(remote, port);
            if (connection == 0) throw new IOException("Steam could not start a connection");
            link = new Link(this, connection, remote, 0);
            _links.Add(connection, link);
        }
        try { await link.Ready.Task.WaitAsync(token).ConfigureAwait(false); return link; }
        catch { link.Dispose(); throw; }
    }

    private void Status(SteamStatus status)
    {
        uint id = status.Connection;
        if (!_links.TryGetValue(id, out var link))
        {
            // Callbacks are process-wide. Ignore sockets owned by another subsystem.
            if (status.State != SteamState.Connecting || !_listeners.ContainsKey(status.Listener)) return;
            try
            {
                if (status.Remote != 0 && _links.Count < _limit && _admit(status.Remote) &&
                    _api.AcceptConnection(id))
                {
                    _links.Add(id, new Link(this, id, status.Remote, status.Listener));
                    return;
                }
            }
            catch { _api.CloseConnection(id); throw; }
            _api.CloseConnection(id);
            return;
        }

        if (status.State == SteamState.Closed) { link.End("Steam connection ended"); return; }
        if (status.State != SteamState.Connected || link.Ready.Task.IsCompleted) return;
        if (status.Remote != link.Remote) { link.End("Steam identity changed"); return; }
        if (link.Listener != 0)
        {
            if (!_listeners.TryGetValue(link.Listener, out var accept)) { link.End("Steam listener closed"); return; }
            accept(link);
        }
        link.Ready.TrySetResult(true);
    }

    public void Pump()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_pumping) throw new InvalidOperationException("Reentrant Steam pump");
            _pumping = true;
            try
            {
                _api.Poll(_report);
                foreach (var link in _links.Values)
                    if (link.Receiver != null) _active.Add(link);
                foreach (var link in _active)
                {
                    if (link.Receiver is not { } receiver) continue;
                    if (!_api.Receive(link.Connection, receiver, 64)) link.End("Steam receive failed");
                }
            }
            finally { _active.Clear(); _pumping = false; }
        }
    }

    /// <summary>Run on a worker only if all application Steam callbacks support that thread.</summary>
    public async Task RunAsync(CancellationToken token)
    {
        try
        {
            while (!token.IsCancellationRequested)
            {
                Pump();
                await Task.Delay(5, token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
    }

    private sealed class Link(SteamTransport owner, uint id, ulong remote, uint listener) : IMessageLink
    {
        public uint Connection => id;
        public ulong Remote => remote;
        public uint Listener => listener;
        public string Identity { get; } = "steam:" + remote.ToString(CultureInfo.InvariantCulture);
        public bool Reliable => true;
        public int MaxMessage => owner._api.MaxMessage;
        internal readonly TaskCompletionSource<bool> Ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Action<ReadOnlyMemory<byte>>? Receiver;
        private Action<string>? _disconnected;
        private bool _closed;

        public void Start(Action<ReadOnlyMemory<byte>> receive, Action<string> disconnected)
        {
            lock (owner._gate)
            {
                if (_closed) throw new IOException("Steam connection closed before handshake");
                Receiver = receive;
                _disconnected = disconnected;
            }
        }

        public async ValueTask SendAsync(ReadOnlyMemory<byte> packet, bool reliable, CancellationToken token)
        {
            long start = Environment.TickCount64;
            while (true)
            {
                token.ThrowIfCancellationRequested();
                lock (owner._gate)
                {
                    if (_closed) throw new IOException("Steam connection closed");
                    switch (owner._api.Send(id, packet.Span, reliable))
                    {
                        case SteamSend.Sent: return;
                        case SteamSend.Busy when !reliable: return;
                        case SteamSend.Busy when Environment.TickCount64 - start < 10000: break;
                        default: throw new IOException("Steam send failed");
                    }
                }
                await Task.Delay(5, token).ConfigureAwait(false);
            }
        }

        internal void End(string reason)
        {
            if (_closed) return;
            _closed = true;
            owner._links.Remove(id);
            Receiver = null;
            if (listener == 0) Ready.TrySetException(new IOException(reason));
            try { owner._api.CloseConnection(id); }
            finally { _disconnected?.Invoke(reason); }
        }

        public void Dispose()
        {
            lock (owner._gate)
            {
                Ready.TrySetCanceled();
                End("Steam link closed");
            }
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            foreach (var link in _links.Values.ToArray()) link.End("Steam transport disposed");
            foreach (var id in _listeners.Keys) _api.CloseListenSocket(id);
            _listeners.Clear();
            _api.Dispose();
        }
    }
}
