#nullable enable
using System.Collections.Concurrent;
using System.Net;
using System.Threading.Channels;
using EMI.Handshake;
using EMI.MyException;
using EMI.Network;

namespace EMI;

public sealed class Listener : IDisposable
{
    internal readonly INetworkServer Transport;
    internal readonly CancellationTokenSource Stop = new();
    public string Name { get; }
    public string Address { get; }
    internal Task Loop = Task.CompletedTask;
    private int _stopped;

    internal Listener(INetworkServer transport, string name, string address)
    {
        Transport = transport;
        Name = name;
        Address = address;
        transport.StartServer(address);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _stopped, 1) != 0) return;
        Stop.Cancel();
        Transport.StopServer();
    }
}

public class Server : IAsyncDisposable, IDisposable
{
    private readonly object _gate = new();
    private readonly ServerOptions _limits;
    private readonly NetworkOptions _options;
    private readonly INetworkService? _defaultTransport;
    private readonly List<Listener> _listeners = [];
    private readonly HashSet<Task> _negotiating = [];
    private readonly Dictionary<(string, string), int> _sources = [];
    private readonly Dictionary<string, int> _connectionsBySource = new(StringComparer.Ordinal);
    private readonly Dictionary<long, Client> _clients = [];
    private readonly HashSet<SharedBinding> _shared = [];
    private readonly Channel<Client> _accepted;
    private readonly CancellationTokenSource _stop = new();
    private int _handshakes, _reservedAccepts;
    private Task? _stopping;
    internal readonly LoadBudget Budget;
    internal readonly BufferBudget Buffers;
    public long BufferedBytes => Buffers.Held;
    public NetworkConfiguration Configuration { get; }
    public HostSession? Migration => _options.Migration;
    public bool IsStopping => _stop.IsCancellationRequested;
    public IReadOnlyList<Client> Clients { get { lock (_gate) return _clients.Values.ToArray(); } }
    public event Action<Listener, Exception>? ListenerFailed;
    public event Action<PeerIdentity, Exception>? AdmissionFailed;
    public event Action<Client>? ClientConnected;
    public event Action<Client, DisconnectInfo>? ClientDisconnected;
    public event Action<RpcWarning>? Warning;
    public DebugLog.Logger Logger { get; } = new();

    public Server(NetworkConfiguration configuration, NetworkOptions? options = null, ServerOptions? limits = null)
    {
        Configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
        _options = options ?? new();
        _options.Validate();
        _limits = limits ?? new();
        if (_limits.MaxConnections <= 0 || _limits.MaxHandshakes <= 0 || _limits.MaxPerSource <= 0 ||
            _limits.MaxConnectionsPerSource <= 0 || _limits.AcceptCapacity <= 0)
            throw new ArgumentOutOfRangeException(nameof(limits));
        _limits.Limits.Validate();
        Budget = new(_limits.Limits);
        Buffers = new(_limits.Limits.BufferedBytes);
        _accepted = Channel.CreateBounded<Client>(_limits.AcceptCapacity);
    }

    public Server(INetworkService transport, NetworkConfiguration? configuration = null,
        NetworkOptions? options = null, ServerOptions? limits = null)
        : this(configuration ?? NetworkConfiguration.Empty, options, limits) => _defaultTransport = transport;

    public Listener Start(string address) => Listen(_defaultTransport ??
        throw new InvalidOperationException("Specify a transport using Listen"), address);

    public Listener Listen(INetworkService service, string address, string? name = null)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_stop.IsCancellationRequested, this);
            var transport = service.GetNewServer();
            if (transport is IBufferedListener buffering)
                buffering.ConfigureIncoming(() => new BufferBudget(_options.Limits.BufferedBytes, Buffers), EMIHandshake.ControlLimit);
            var listener = new Listener(transport, name ?? service.GetType().Name, address);
            _listeners.Add(listener);
            listener.Loop = Task.Run(() => Receive(listener));
            return listener;
        }
    }

    public async Task<Client> Accept(CancellationToken token = default)
    {
        while (true)
        {
            var client = await _accepted.Reader.ReadAsync(token).ConfigureAwait(false);
            if (client.IsConnect) return client;
        }
    }

    private async Task Receive(Listener listener)
    {
        try
        {
            while (!listener.Stop.IsCancellationRequested)
            {
                var raw = await listener.Transport.AcceptClient(listener.Stop.Token).ConfigureAwait(false);
                if (raw == null) throw new IOException("Listener ended");
                var address = raw.GetRemoteClientAddress() ?? "";
                string source = (raw as ITransportFeatures)?.SourceIdentity ?? Source(address);
                var peer = new PeerIdentity(listener.Name, address, source);
                lock (_gate)
                {
                    if (_stop.IsCancellationRequested || listener.Stop.IsCancellationRequested)
                    {
                        raw.Disconnect("Listener stopped");
                        break;
                    }
                    var key = (peer.Transport, peer.Source);
                    _sources.TryGetValue(key, out int current);
                    _connectionsBySource.TryGetValue(peer.Source, out int occupied);
                    if (occupied >= _limits.MaxConnectionsPerSource ||
                        _handshakes >= _limits.MaxHandshakes || current >= _limits.MaxPerSource ||
                        _clients.Count + _handshakes >= _limits.MaxConnections)
                    {
                        raw.Disconnect("Admission limit");
                        continue;
                    }
                    ++_handshakes;
                    _connectionsBySource[peer.Source] = occupied + 1;
                    _sources[key] = current + 1;
                    var task = Task.Run(() => Admit(raw, peer));
                    _negotiating.Add(task);
                    _ = task.ContinueWith(completed => { lock (_gate) _negotiating.Remove(completed); },
                        CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                }
            }
        }
        catch (Exception ex) when (listener.Stop.IsCancellationRequested || _stop.IsCancellationRequested)
        { _ = ex; }
        catch (Exception ex)
        {
            try { ListenerFailed?.Invoke(listener, ex); }
            finally { listener.Dispose(); }
        }
    }

    private static string Source(string address)
    {
        int split = address.LastIndexOf('#');
        if (split > 0 && IPAddress.TryParse(address[..split], out var ip)) return ip.ToString();
        return IPEndPoint.TryParse(address, out var end) ? end.Address.ToString() : address;
    }

    private async Task Admit(INetworkClient raw, PeerIdentity peer)
    {
        Client? client = null;
        bool held = true, reserved = false;
        Exception? failure = null;
        // Reserve only after both sides have negotiated. A slow Hello does not take up a
        // place in the game's queue, and a rejected guest can never run a shared handler.
        void ReserveAccept()
        {
            lock (_gate)
            {
                _stop.Token.ThrowIfCancellationRequested();
                if (_accepted.Reader.Count >= _limits.AcceptCapacity - _reservedAccepts)
                    throw new EMIHandshakeException(HandshakeRejectReason.ServerBusy, "Accept queue is full");
                ++_reservedAccepts;
                reserved = true;
            }
        }

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        timeout.CancelAfter(_options.HandshakeTimeout);
        try
        {
            if (_limits.Admit != null && !await _limits.Admit(peer, timeout.Token).AsTask()
                .WaitAsync(timeout.Token).ConfigureAwait(false))
            {
                await EMIHandshake.Reject(raw, HandshakeRejectReason.AdmissionDenied, timeout.Token).ConfigureAwait(false);
                throw new EMIHandshakeException(HandshakeRejectReason.AdmissionDenied, "Admission denied");
            }
            client = new Client(this, Configuration, _options, (raw as ITransportFeatures)?.IncomingBudget);
            await client.Negotiate(raw, peer, timeout.Token, ReserveAccept).ConfigureAwait(false);
            client.Session = CreateSession(client);
            if (client.Session != null && client.Session.Client != client)
                throw new InvalidOperationException("Session belongs to a different connection");
            lock (_gate)
            {
                _stop.Token.ThrowIfCancellationRequested();
                // A session factory may close this client synchronously. End may already
                // have called Remove before the client was added to the active table.
                if (client.DisconnectReason != null) throw new IOException("Session closed during admission");
                foreach (var binding in _shared) binding.Attach(client);
                ReleaseAdmission(peer);
                held = false;
                _clients.Add(client.Id, client);
                client.Activate();
                if (!_accepted.Writer.TryWrite(client)) throw new InvalidOperationException("Accept queue closed");
                --_reservedAccepts;
                reserved = false;
            }
            ClientConnected?.Invoke(client);
        }
        catch (Exception ex)
        {
            if (client != null) await client.CloseAsync(DisconnectCode.Overload, "Connection refused").ConfigureAwait(false);
            if (raw.IsConnect) raw.Disconnect("Admission failed");
            failure = ex;
        }
        finally
        {
            if (held || reserved)
            {
                lock (_gate)
                {
                    if (reserved) --_reservedAccepts;
                    if (held)
                    {
                        ReleaseAdmission(peer);
                        ReleaseSource(peer.Source);
                    }
                }
            }
        }
        // An observer can retry immediately without racing the old reservations.
        if (failure != null) AdmissionFailed?.Invoke(peer, failure);
    }

    private void ReleaseAdmission(PeerIdentity peer)
    {
        --_handshakes;
        var key = (peer.Transport, peer.Source);
        if (--_sources[key] == 0) _sources.Remove(key);
    }

    private void ReleaseSource(string source)
    {
        if (--_connectionsBySource[source] == 0) _connectionsBySource.Remove(source);
    }

    protected virtual IRpcSession? CreateSession(Client client) => null;
    internal void OnWarning(RpcWarning warning) => Warning?.Invoke(warning);

    internal void Remove(Client client, DisconnectInfo info)
    {
        lock (_gate)
        {
            foreach (var shared in _shared) shared.Detach(client);
            if (!_clients.Remove(client.Id)) return;
            ReleaseSource(client.Peer.Source);
        }
        ClientDisconnected?.Invoke(client, info);
    }

    public Task SetPingModeAsync(Client client, PingMode mode, CancellationToken cancellation = default)
    {
        if (client.Owner != this) throw new InvalidOperationException("Foreign connection");
        return client.UpdatePing(mode, cancellation);
    }

    public IDisposable Share(RpcImplementation implementation, long instance = 0, BindingOptions? options = null)
    {
        Configuration.Resolve(implementation.Description);
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_stop.IsCancellationRequested, this);
            if (_shared.Any(s => s.Key == (implementation.Description.Name, instance)))
                throw new InvalidOperationException("Already shared");
            var shared = new SharedBinding(this, implementation, instance, options);
            _shared.Add(shared);
            try
            {
                foreach (var client in _clients.Values) shared.Attach(client);
                return shared;
            }
            catch { shared.Dispose(); throw; }
        }
    }

    private sealed class SharedBinding(Server server, RpcImplementation implementation, long instance, BindingOptions? options)
        : IDisposable
    {
        private readonly Dictionary<Client, RpcBinding> _handles = [];
        internal (string, long) Key => (implementation.Description.Name, instance);
        internal void Attach(Client client) => _handles.Add(client, client.Bind(implementation, instance, options, true));
        internal void Detach(Client client) => _handles.Remove(client);
        public void Dispose()
        {
            RpcBinding[] handles;
            lock (server._gate)
            {
                if (!server._shared.Remove(this)) return;
                handles = _handles.Values.ToArray();
                _handles.Clear();
            }
            foreach (var binding in handles) binding.Dispose();
        }
    }

    public Task StopAsync(DisconnectCode code = DisconnectCode.ServerStopped)
    {
        lock (_gate) return _stopping ??= Shutdown(code);
    }

    private async Task Shutdown(DisconnectCode code)
    {
        _stop.Cancel();
        var clients = _clients.Values.ToArray();
        var listeners = _listeners.ToArray();
        var handshakes = _negotiating.ToArray();
        _accepted.Writer.TryComplete();
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        try
        {
            await Task.WhenAll(clients.Select(c => c.CloseAsync(code, code == DisconnectCode.HostTransfer ? "Host transfer" : "Server stopped"))).ConfigureAwait(false);
        }
        finally
        {
            foreach (var listener in listeners) listener.Dispose();
            await Task.WhenAll(listeners.Select(l => l.Loop).Concat(handshakes)).ConfigureAwait(false);
            SharedBinding[] sharedBindings;
            lock (_gate) sharedBindings = _shared.ToArray();
            foreach (var shared in sharedBindings) shared.Dispose();
            while (_accepted.Reader.TryRead(out _)) { }
        }
    }

    public void Stop() => _ = StopAsync();
    public void Dispose() => Stop();
    public ValueTask DisposeAsync() => new(StopAsync());
}

public sealed class Server<TSession>(NetworkConfiguration configuration, Func<Client, TSession> factory,
    NetworkOptions? options = null, ServerOptions? limits = null) : Server(configuration, options, limits)
    where TSession : class, IRpcSession
{
    protected override IRpcSession CreateSession(Client client) =>
        factory(client) ?? throw new InvalidOperationException("Missing session");
    public TSession Session(Client client) => client.Owner == this ? (TSession)client.Session! :
        throw new InvalidOperationException("Foreign connection");
}
