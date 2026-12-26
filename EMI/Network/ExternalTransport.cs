#nullable enable
using System.Threading.Channels;
using EMI.NGC;

namespace EMI.Network;

/// <summary>One message-oriented link supplied by a platform or application.</summary>
public interface IMessageLink : IDisposable
{
    string Identity { get; }
    bool Reliable { get; }
    int MaxMessage { get; }
    ValueTask SendAsync(ReadOnlyMemory<byte> packet, bool reliable, CancellationToken token);
    void Start(Action<ReadOnlyMemory<byte>> receive, Action<string> disconnected);
}

/// <summary>Connect an event-driven transport to the ordinary admission and handshake pipeline.</summary>
public sealed class ExternalTransport : INetworkService
{
    public delegate ValueTask<IMessageLink> Dial(string address, CancellationToken token);
    private readonly Dial? _connect;
    private readonly Func<string, Action<IMessageLink>, IDisposable>? _listen;
    private readonly int _queue;
    private readonly long _bytes;

    public ExternalTransport(Dial? connect, Func<string, Action<IMessageLink>, IDisposable>? listen,
        int capacity = 4096, long bufferedBytes = 128L << 20)
    {
        if (capacity <= 0 || bufferedBytes <= 0) throw new ArgumentOutOfRangeException(nameof(capacity));
        _connect = connect;
        _listen = listen;
        _queue = capacity;
        _bytes = bufferedBytes;
    }

    public INetworkClient GetNewClient() => new Connection(this);
    public INetworkServer GetNewServer() => new Endpoint(this);

    private sealed class Endpoint(ExternalTransport service) : INetworkServer, IBufferedListener
    {
        private Func<BufferBudget>? _createBudget;
        private int _handshakeLimit = 4096;
        public void ConfigureIncoming(Func<BufferBudget> createBudget, int handshakeLimit) =>
            (_createBudget, _handshakeLimit) = (createBudget, handshakeLimit);
        private readonly Channel<INetworkClient> _queue = Channel.CreateBounded<INetworkClient>(service._queue);
        private IDisposable? _listener;
        public void StartServer(string address)
        {
            if (_listener != null) throw new InvalidOperationException("Already listening");
            _listener = (service._listen ?? throw new NotSupportedException())(address, link =>
            {
                var connection = new Connection(service) { MaxPacketSize = _handshakeLimit };
                if (_createBudget != null) connection.UseBufferBudget(_createBudget());
                connection.Attach(link);
                if (!_queue.Writer.TryWrite(connection)) connection.Disconnect("Listener saturated");
            });
        }
        public void StopServer()
        {
            _queue.Writer.TryComplete();
            Interlocked.Exchange(ref _listener, null)?.Dispose();
            while (_queue.Reader.TryRead(out var pending)) pending.Disconnect("Endpoint closed");
        }
        public Task<INetworkClient> AcceptClient(CancellationToken token) => _queue.Reader.ReadAsync(token).AsTask();
    }

    private sealed class Connection(ExternalTransport service) : INetworkClient, ITransportFeatures, IReceiveSizeLimit, IExclusiveSender
    {
        private readonly Channel<INGCArray> _packets = Channel.CreateBounded<INGCArray>(service._queue);
        private IMessageLink? _link;
        private long _buffered;
        private BufferBudget? _buffers;
        public BufferBudget? IncomingBudget => _buffers;
        public void UseBufferBudget(BufferBudget budget) => _buffers = budget;
        public bool IsConnect => Volatile.Read(ref _link) != null;
        public DisconnectCode FailureCode { get; private set; } = DisconnectCode.LostConnection;
        public int SendByteSpeed => 0;
        public float DeliveredRate => 1;
        public bool Reliable => _link?.Reliable ?? false;
        public int MaxMessage => _link?.MaxMessage ?? 0;
        public string? SourceIdentity => _link?.Identity;
        public int MaxPacketSize { get; set; } = 4096;
        public RandomDropType RandomDrop { get; set; }
        public event INetworkClientDisconnected? Disconnected;
        public string GetRemoteClientAddress() => _link?.Identity ?? "";

        public async Task<bool> Connect(string address, CancellationToken token)
        {
            var link = await (service._connect ?? throw new NotSupportedException())(address, token).ConfigureAwait(false);
            Attach(link);
            return IsConnect;
        }

        internal void Attach(IMessageLink link)
        {
            _link = link;
            try { link.Start(OnPacket, Disconnect); }
            catch { Disconnect("Could not start message link"); throw; }
        }

        private void OnPacket(ReadOnlyMemory<byte> message)
        {
            if (message.Length < 1 || message.Length > MaxPacketSize || message.Length > MaxMessage)
            {
                End(DisconnectCode.ProtocolViolation, "Invalid incoming message length");
                return;
            }
            if (Interlocked.Add(ref _buffered, message.Length) > service._bytes)
            {
                End(DisconnectCode.Overload, "Incoming byte limit");
                return;
            }
            INGCArray data;
            try { data = new PacketBuffer(message.Length, _buffers); }
            catch (BufferLimitException ex) { End(DisconnectCode.Overload, ex.Message); return; }
            message.Span.CopyTo(data.Bytes);
            if (!_packets.Writer.TryWrite(data))
            {
                data.Dispose();
                End(DisconnectCode.Overload, "Incoming queue full");
            }
        }

        public Task Send(INGCArray array, bool guaranteed, CancellationToken token) =>
            SendPacket(array.Bytes.AsMemory(0, array.Length), guaranteed, token);

        public async Task SendPacket(Memory<byte> packet, bool guaranteed, CancellationToken token)
        {
            var link = _link ?? throw new IOException("Message link closed");
            if (packet.Length > link.MaxMessage || guaranteed && !link.Reliable)
                throw new IOException("Unsupported message delivery");
            await link.SendAsync(packet, guaranteed, token).ConfigureAwait(false);
        }

        public Task<INGCArray> AcceptPacket(int max_size, CancellationToken token) =>
            ReceivePacketAsync(max_size, token).AsTask();

        [System.Runtime.CompilerServices.AsyncMethodBuilder(typeof(System.Runtime.CompilerServices.PoolingAsyncValueTaskMethodBuilder<>))]
        public async ValueTask<INGCArray> ReceivePacketAsync(int max_size, CancellationToken token)
        {
            var data = await _packets.Reader.ReadAsync(token).ConfigureAwait(false);
            Interlocked.Add(ref _buffered, -data.Length);
            if (data.Length <= max_size) return data;
            data.Dispose();
            throw new InvalidDataException("External message exceeds receive limit");
        }

        public void Disconnect(string user_error) => End(DisconnectCode.LostConnection, user_error);

        private void End(DisconnectCode code, string user_error)
        {
            var link = Interlocked.Exchange(ref _link, null);
            if (link == null) return;
            FailureCode = code;
            _packets.Writer.TryComplete();
            while (_packets.Reader.TryRead(out var data)) data.Dispose();
            try { link.Dispose(); }
            finally { Disconnected?.Invoke(user_error); }
        }
    }
}
