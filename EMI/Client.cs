#nullable enable
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Text;
using EMI.Handshake;
using EMI.Network;
using EMI.NGC;
using EMI.MyException;

namespace EMI;

internal enum FrameKind : byte
{
    Call = 1, Reply, Close, Ping, Pong, SetMode, ModeAck, Batch, Raw, CloseAck,
    Address = 0x40, Forwarded = 0x80
}

public sealed partial class Client : IAsyncDisposable, IDisposable
{
    private static long _nextId;
    private readonly INetworkService? _service;
    private readonly NetworkOptions _options;
    private readonly CancellationTokenSource _stop = new();
    private readonly TaskCompletionSource _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _closeAck = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private INetworkClient _channel = null!;
    private Queue<INGCArray>? _early;
    private INetworkClient _raw = null!;
    private readonly RpcRateLimiter? _limiter;
    private int _started;
    private string? _dialAddress;
    private volatile bool _active;
    private DisconnectInfo? _reason;
    private long _skipped, _otherWarnings;
    private readonly ConcurrentDictionary<(int, RpcAddress, RpcError), long> _warnings = [];
    internal readonly LoadBudget Budget;
    internal readonly BufferBudget Buffers;
    public long BufferedBytes => Buffers.Held;
    public long MaxCollectionBytes => _options.MaxCollectionBytes;
    internal Server? Owner { get; }
    public long Id { get; } = Interlocked.Increment(ref _nextId);
    public NetworkConfiguration Configuration { get; }
    public ConnectionSettings Settings { get; private set; } = null!;
    public PeerIdentity Peer { get; private set; }
    public string RemoteAddress => Peer.Address;
    public bool IsConnect => _active && Volatile.Read(ref _reason) == null && Owner?.IsStopping != true;
    public bool IsServerSide => Owner != null;
    public DisconnectInfo? DisconnectReason => Volatile.Read(ref _reason);
    public Task Completion => _closed.Task;
    public event Action<DisconnectInfo>? Disconnected;
    public event Action<RpcWarning>? Warning;
    public event Action<Exception>? LocalError;
    public event Action<ReadOnlyMemory<byte>>? PacketReceived;
    public DebugLog.Logger Logger { get; } = new();
    public CancellationToken Lifetime => _stop.Token;

    public Client(INetworkService transport, NetworkConfiguration? configuration = null, NetworkOptions? options = null)
        : this((Server?)null, configuration ?? NetworkConfiguration.Empty, options ?? new()) =>
        _service = transport ?? throw new ArgumentNullException(nameof(transport));

    internal Client(Server? owner, NetworkConfiguration configuration, NetworkOptions options, BufferBudget? earlyBudget = null)
    {
        Owner = owner;
        Configuration = configuration;
        _options = options;
        options.Validate();
        Budget = new(options.Limits);
        Buffers = earlyBudget ?? new(options.Limits.BufferedBytes, owner?.Buffers);
        _limiter = options.RateLimit == null ? null : new(options.RateLimit.Clone());
        _sendSlots = new(options.Limits.ParallelSends, options.Limits.ParallelSends);
    }

    public async Task<bool> Connect(string address, CancellationToken token = default)
    {
        if (_service == null || Interlocked.Exchange(ref _started, 1) != 0 || DisconnectReason != null)
            throw new InvalidOperationException("Create a new Client for each connection");
        _dialAddress = address;
        INetworkClient? raw = null;
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token, _stop.Token);
        timeout.CancelAfter(_options.HandshakeTimeout);
        try
        {
            raw = _service.GetNewClient();
            (raw as ITransportFeatures)?.UseBufferBudget(Buffers);
            if (raw is IReceiveSizeLimit limit) limit.MaxPacketSize = EMIHandshake.ControlLimit;
            if (!await raw.Connect(address, timeout.Token).ConfigureAwait(false))
            {
                await CloseAsync(DisconnectCode.LostConnection, "Transport refused connection").ConfigureAwait(false);
                return false;
            }
            await Negotiate(raw, new(_service.GetType().Name, raw.GetRemoteClientAddress(), (raw as ITransportFeatures)?.SourceIdentity ?? address),
                timeout.Token).ConfigureAwait(false);
            Activate();
            return true;
        }
        catch (Exception ex)
        {
            ReleaseEarly(Interlocked.Exchange(ref _early, null));
            if (raw?.IsConnect == true) raw.Disconnect("Handshake failed");
            await CloseAsync(DisconnectCode.LostConnection, "Handshake failed").ConfigureAwait(false);
            if (ex is OperationCanceledException && !token.IsCancellationRequested)
                throw new EMIHandshakeException(HandshakeRejectReason.Timeout, "Handshake timed out");
            throw;
        }
    }

    /// <summary>Retry the last outgoing dial after failure or disconnect, preserving transport,
    /// configuration and options. Install fresh subscriptions on the new client before it connects.
    /// No bindings, pending calls or events are carried over from this session.</summary>
    public async Task<Client> ReconnectAsync(Action<Client>? configure = null, CancellationToken cancellationToken = default)
    {
        if (_service == null || _dialAddress == null || DisconnectReason == null)
            throw new InvalidOperationException("Reconnect requires a closed outgoing connection");
        await Completion.WaitAsync(cancellationToken).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        var next = new Client(_service, Configuration, _options);
        try
        {
            configure?.Invoke(next);
            if (!await next.Connect(_dialAddress, cancellationToken).ConfigureAwait(false))
                throw new IOException("Transport refused reconnection");
            return next;
        }
        catch
        {
            await next.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    internal async Task Negotiate(INetworkClient raw, PeerIdentity peer, CancellationToken token, Action? beforeReady = null)
    {
        Peer = peer;
        _raw = raw;
        (raw as ITransportFeatures)?.UseBufferBudget(Buffers);
        try
        {
            (_channel, Settings, _early) = await EMIHandshake.Run(raw, Configuration, _options, Buffers,
                Owner != null, token, beforeReady).ConfigureAwait(false);
        }
        catch (EMIHandshakeException ex) when (ex.Reason == HandshakeRejectReason.ContractMismatch)
        {
            // Run has already sent the rejection. Never attach local schemas to its wire message.
            try { (Owner?.Logger ?? Logger).ContractMismatch(this); }
            catch (Exception logError) { ReportLocal(logError); }
            throw;
        }
        // A transformation layer must explicitly support these paths itself.
        // Never skip the negotiated channel to reach its underlying transport.
        if (_channel is ISessionTransport transport)
            transport.AttachSession(new PacketPool(Buffers), _stop.Token);
        if (_channel is IExclusiveSender sender)
        {
            _exclusiveSender = sender;
            _transportPrefix = sender.PrefixBytes;
            _exclusiveLimit = sender.MaxPayload;
            if (_transportPrefix < 0 || _exclusiveLimit <= 0) throw new InvalidOperationException("Invalid transport framing");
        }
        _raw.RandomDrop = RandomDropType.Nothing; // admission happens before serialization
        if (_options.Batching != null && Settings.Capabilities.HasFlag(EMICapabilities.Batch))
        {
            _batch = _options.Batching.Create(new BatchPort(this, _options.TimeProvider));
        }
    }

    internal void Activate()
    {
        if (_reason != null || !_raw.IsConnect) throw new IOException("Connection already closed");
#if EMI_PROFILE
        ProfileTransport?.Attach(this);
#endif
        _raw.Disconnected += TransportEnded;
        _active = true;
        StartClock();
        _ = Task.Run(SendLoop);
        _ = Task.Run(ReceiveLoop);
    }

    /// <summary>Request a new transport path check, for example after an interface change.</summary>
    public void RecheckPath()
    {
        if (IsConnect && _raw is ITransportFeatures path) path.RecheckPath();
    }

    /// <summary>Transport estimate in bytes per second. Zero if not connected or unavailable.</summary>
    public int SendByteSpeed => IsConnect ? _raw.SendByteSpeed : 0;
    /// <summary>Transport's current acceptance estimate for optional traffic, not a delivery receipt.</summary>
    public float DeliveredRate => IsConnect ? _raw.DeliveredRate : 0;

    public DeliveryFeedback? Feedback => IsConnect ? (_raw as ITransportFeatures)?.Feedback : null;

    public RpcLoad Load
    {
        get
        {
            var s = Budget.Snapshot();
            return new(s.Queued, s.Bytes, s.Running, s.Sending, s.Outgoing, _pending.Count,
                Interlocked.Read(ref _skipped), Feedback?.Acceptance);
        }
    }

    /// <summary>Charge a pool lease to this connection and its server until the recipient disposes it.</summary>
    public RawBuffer RentBlock(int bytes) => new(new PacketBuffer(bytes, Buffers));

    public Task SendPacketAsync(ReadOnlyMemory<byte> packet, bool reliable = true, CancellationToken token = default)
    {
        ValidateSize(checked(packet.Length + 1));
        using var data = new RpcPayload(packet.Length, 1, Buffers);
        data.Header[0] = (byte)FrameKind.Raw;
        packet.Span.CopyTo(data.Span);
        return SubmitRaw(data, reliable, token);
    }

    private static void ReleaseEarly(Queue<INGCArray>? early)
    {
        if (early != null) foreach (var packet in early) packet.Dispose();
    }

    private async Task ReceiveLoop()
    {
        var early = Interlocked.Exchange(ref _early, null);
        try
        {
            while (_active && !_stop.IsCancellationRequested)
            {
                var packet = early != null && early.TryDequeue(out var first) ? first :
                    await _channel.ReceivePacketAsync(Settings.ReceiveLimit, _stop.Token).ConfigureAwait(false);
                if (!ProcessPacket(packet)) break;
            }
            TransportEnded("Transport closed");
        }
        catch (Exception ex) when (_reason != null) { _ = ex; }
        catch (BufferLimitException ex) { await CloseAsync(DisconnectCode.Overload, ex.Message).ConfigureAwait(false); }
        catch (Exception ex) when (ex is IOException or System.Net.Sockets.SocketException ||
            ex is System.Threading.Channels.ChannelClosedException && !_raw.IsConnect)
        { TransportEnded(ex.Message); }
        catch (Exception ex)
        {
            ReportLocal(ex);
            await Close(new(DisconnectCode.ProtocolViolation, DisconnectSource.Local, "Invalid incoming frame"),
                "receive", ex).ConfigureAwait(false);
        }
        finally { ReleaseEarly(early); }
    }

    private bool ProcessPacket(INGCArray packet)
    {
        var input = new FrameLease(packet);
        try
        {
            if (packet.IsEmpty()) return false;
            var data = packet.Bytes.AsMemory(packet.Offset, packet.Length - packet.Offset);
            if (data.Length > Settings.ReceiveLimit || data.Length == 0) throw new InvalidDataException("Invalid packet size");
            RecordActivity();
            if (IsConnect || data.Span[0] == (byte)FrameKind.CloseAck)
                ReceiveFrame(ref input, data);
            return true;
        }
        finally { input.Dispose(); }
    }

    private void ReceiveFrame(ref FrameLease input, ReadOnlyMemory<byte> packet)
    {
        var kind = (FrameKind)packet.Span[0];
        switch (kind)
        {
            case FrameKind.Reply: ReceiveReply(packet.Span); break;
            case FrameKind.CloseAck:
                if (packet.Length != 1 || _reason == null) throw new InvalidDataException("Unexpected close ack");
                _closeAck.TrySetResult();
                break;
            case FrameKind.Close:
                if (packet.Length is < 2 or > 1026 || !Enum.IsDefined((DisconnectCode)packet.Span[1]))
                    throw new InvalidDataException();
                _ = Close(new((DisconnectCode)packet.Span[1], DisconnectSource.Remote,
                    new UTF8Encoding(false, true).GetString(packet.Span[2..])));
                break;
            case FrameKind.Ping:
            case FrameKind.Pong:
            case FrameKind.SetMode:
            case FrameKind.ModeAck:
                ReceiveClock(kind, packet.Span); break;
            case FrameKind.Batch: ReceiveBatch(ref input, packet); break;
            case FrameKind.Raw:
                try { PacketReceived?.Invoke(packet[1..].ToArray()); }
                catch (Exception ex) { ReportLocal(ex); }
                break;
            default: ReceiveCall(ref input, packet, false); break;
        }
    }

    private void ReceiveBatch(ref FrameLease lease, ReadOnlyMemory<byte> packet)
    {
        if ((Settings.Capabilities & EMICapabilities.Batch) == 0 || packet.Length <= 1) throw new InvalidDataException();
        lease.BeginBatch();
        for (int pos = 1; pos < packet.Length;)
        {
            if (packet.Length - pos < sizeof(int)) throw new InvalidDataException("Short batch entry");
            int count = BinaryPrimitives.ReadInt32LittleEndian(packet.Span[pos..]);
            pos += 4;
            if (count < 1 || count > packet.Length - pos) throw new InvalidDataException();
            ReceiveCall(ref lease, packet.Slice(pos, count), true);
            pos += count;
        }
    }

    internal void ReportLocal(Exception exception)
    {
        try { LocalError?.Invoke(exception); }
        catch { /* Diagnostics cannot terminate a receive or cleanup loop. */ }
    }

    private void Warn(RegisteredMethod method, RpcAddress address, RpcError code, Exception? ex = null, long? recipient = null)
    {
        var key = (method.Index, address, code);
        long count = _warnings.ContainsKey(key) || _warnings.Count < 4096
            ? _warnings.AddOrUpdate(key, 1, static (_, n) => n + 1)
            : Interlocked.Increment(ref _otherWarnings);
        var warning = new RpcWarning(Id, Peer.Transport, method.Contract, method.Method.Signature, address, code, count, ex)
        { Recipient = recipient };
        try
        {
            Warning?.Invoke(warning);
            Owner?.OnWarning(warning);
            if ((count & (count - 1)) == 0) (Owner?.Logger ?? Logger).Refused(this, warning);
        }
        catch (Exception logError) { ReportLocal(logError); }
    }

    private void TransportEnded(string reason) =>
        _ = Close(new((_raw as ITransportFeatures)?.FailureCode ?? DisconnectCode.LostConnection,
            DisconnectSource.Transport, reason), "transport");

    public Task CloseAsync(DisconnectCode code = DisconnectCode.Normal, string reason = "") =>
        Close(new(code, DisconnectSource.Local, reason));

    private Task Close(DisconnectInfo reason, string stage = "session", Exception? error = null)
    {
        if (Interlocked.CompareExchange(ref _reason, reason, null) == null)
        {
            try { (Owner?.Logger ?? Logger).Closed(this, reason, stage, error); }
            catch (Exception ex) { ReportLocal(ex); }
            _ = End(reason);
        }
        return Completion;
    }

    private async Task End(DisconnectInfo reason)
    {
        try
        {
            _sending.Writer.TryComplete();
            EndPending(reason);
            StopClock();
            RpcBinding[] bindings;
            lock (_bindingGate) bindings = _bindings.Values.ToArray();
            foreach (var binding in bindings) binding.Dispose();
            DropQueued();
            try { lock (_outbound) { _batch?.Dispose(); _batch = null; } } catch (Exception ex) { ReportLocal(ex); }
            if (_active && reason.Source != DisconnectSource.Transport && _channel.IsConnect)
            {
                try
                {
                    // Keep the receiver alive until the peer has consumed the close frame.
                    // Cancelling a pending TCP read before this point can close the socket.
                    using var timeout = new CancellationTokenSource(250);
                    if (reason.Source == DisconnectSource.Remote)
                    {
                        await _channel.Send(new EasyArray([(byte)FrameKind.CloseAck]), true, timeout.Token)
                            .WaitAsync(timeout.Token).ConfigureAwait(false);
                    }
                    else
                    {
                        int ceiling = (_raw as ITransportFeatures)?.MaxUnfragmented - Settings.Overhead ?? int.MaxValue;
                        byte[] data = new byte[Math.Clamp(ceiling, 2, Math.Min(1026, Settings.SendLimit))];
                        data[0] = (byte)FrameKind.Close;
                        data[1] = (byte)reason.Code;
                        Encoding.UTF8.GetEncoder().Convert(reason.Explanation.AsSpan(), data.AsSpan(2), true, out _, out int bytes, out _);
                        await _channel.Send(new EasyArray(data[..(2 + bytes)]), true, timeout.Token).WaitAsync(timeout.Token).ConfigureAwait(false);
                        await _closeAck.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
                    }
                }
                catch (Exception ex) { ReportLocal(ex); }
            }
            _active = false;
            var stopping = _stop.CancelAsync();
            if (_raw != null)
            {
                _raw.Disconnected -= TransportEnded;
                if (_raw.IsConnect) _raw.Disconnect(reason.Explanation);
            }
            try { await stopping.ConfigureAwait(false); } catch (Exception ex) { ReportLocal(ex); }
        }
        catch (Exception ex) { ReportLocal(ex); }
        finally
        {
            try { Owner?.Remove(this, reason); } catch (Exception ex) { ReportLocal(ex); }
            try { Disconnected?.Invoke(reason); } catch (Exception ex) { ReportLocal(ex); }
            _closed.TrySetResult();
        }
    }

    public void Disconnect(string reason = "") => _ = CloseAsync(DisconnectCode.Normal, reason);
    public void Dispose() => Disconnect();
    public ValueTask DisposeAsync() => new(CloseAsync());
}
