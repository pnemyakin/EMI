using System.Buffers;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using EMI.Network;
using EMI.NGC;

namespace EMI.NetTCP;

/// <summary>Length-delimited messages. Writers share the stream for one complete segment at a time.</summary>
public sealed class NetTCPClient : INetworkClient, ITransportFeatures, IExclusiveSender, ISessionTransport
#if EMI_PROFILE
    , IProfiledTransport
#endif
{
    private const int Segment = 8192;
    private const int SizeMask = 0x3fff;
    private const int Start = 0x4000;
    private const int Continuation = 0x8000;
    private const int MaxAssemblies = 64;
    private readonly SemaphoreSlim _read = new(1, 1), _write = new(1, 1);
    private readonly Dictionary<uint, PacketBuffer> _assemblies = [];
    private readonly byte[] _header = new byte[10];
    private TcpClient? _socket;
    private NetworkStream? _stream;
    private string _remote = "";
    private BufferBudget? _budget;
    private PacketPool? _packets;
    void ISessionTransport.AttachSession(PacketPool pool, CancellationToken stopping) => _packets = pool;
    private long _pendingBytes, _assemblyBytes, _windowBytes, _windowStart;
    private int _number, _started, _speed;
    public bool IsConnect => Volatile.Read(ref _stream) != null;
    public DisconnectCode FailureCode { get; private set; } = DisconnectCode.LostConnection;
    public int SendByteSpeed => Environment.TickCount64 - Volatile.Read(ref _windowStart) < 2000 ? _speed : 0;
    public float DeliveredRate
    {
        get
        {
            const int minimumWindow = 64 * 1024;
            long pending = Volatile.Read(ref _pendingBytes);
            // Up to this queue depth the estimate is 1 at every speed.
            if (pending <= minimumWindow) return 1f;
            return Math.Clamp(2 - pending / Math.Max(minimumWindow, SendByteSpeed * .2f), .02f, 1);
        }
    }
    public RandomDropType RandomDrop { get; set; } = RandomDropType.NoGuaranteed;
    public event INetworkClientDisconnected? Disconnected;
    public string GetRemoteClientAddress() => _remote;
    void ITransportFeatures.UseBufferBudget(BufferBudget budget) => _budget = budget;
#if EMI_PROFILE
    private Client? _connection;
    void IProfiledTransport.Attach(Client connection) => _connection = connection;
#endif

    public NetTCPClient() { }

    internal NetTCPClient(TcpClient accepted)
    {
        _started = 1;
        Attach(accepted);
    }

    private void Attach(TcpClient socket)
    {
        socket.NoDelay = true;
        _remote = SocketEndpoint.FormatRemote((IPEndPoint)socket.Client.RemoteEndPoint!);
        _socket = socket;
        _windowStart = Environment.TickCount64;
        _stream = socket.GetStream();
    }

    public async Task<bool> Connect(string address, CancellationToken token)
    {
        if (Interlocked.Exchange(ref _started, 1) != 0) throw new InvalidOperationException("Already started");
        var endpoint = SocketEndpoint.ParseRemote(address);
        var socket = new TcpClient(endpoint.AddressFamily);
        try
        {
            await socket.ConnectAsync(endpoint, token).ConfigureAwait(false);
            Attach(socket);
            return true;
        }
        catch { socket.Dispose(); throw; }
    }

    public void Disconnect(string user_error) => End(user_error, DisconnectCode.LostConnection);

    private void End(string user_error, DisconnectCode code)
    {
        var stream = Interlocked.Exchange(ref _stream, null);
        if (stream == null) return;
        FailureCode = code;
        try { _socket?.Dispose(); }
        finally
        {
            _ = ReleaseAssemblies();
            Disconnected?.Invoke(user_error);
        }
    }

    private async Task ReleaseAssemblies()
    {
        await _read.WaitAsync().ConfigureAwait(false);
        try
        {
            foreach (var packet in _assemblies.Values) packet.Dispose();
            _assemblies.Clear();
            _assemblyBytes = 0;
        }
        finally { _read.Release(); }
    }

    // Called with _write held. Publish the speed before the new window start.
    private void RecordWrite(int bytes)
    {
        _windowBytes += bytes;
        long now = Environment.TickCount64;
        long elapsed = now - _windowStart;
        if (elapsed < 1000) return;
        _speed = (int)Math.Min(int.MaxValue, _windowBytes * 1000 / elapsed);
        Volatile.Write(ref _windowStart, now);
        _windowBytes = 0;
    }

    int IExclusiveSender.PrefixBytes => 2;
    int IExclusiveSender.MaxPayload => Segment;
    Task IExclusiveSender.SendPacket(Memory<byte> frame, bool reliable, CancellationToken token)
    {
        if (frame.Length is <= 2 or > Segment + 2) throw new ArgumentOutOfRangeException(nameof(frame));
        return SendCore(frame[2..], frame, reliable, token);
    }

    public Task Send(INGCArray array, bool guaranteed, CancellationToken token) =>
        SendCore(array.Bytes.AsMemory(0, array.Length), default, guaranteed, token);

    private async Task SendCore(ReadOnlyMemory<byte> array, Memory<byte> frame, bool guaranteed, CancellationToken token)
    {
        var stream = _stream ?? throw new IOException("TCP connection closed");
        if (array.IsEmpty) throw new ArgumentOutOfRangeException(nameof(array));
        if (!guaranteed && RandomDrop != RandomDropType.Nothing && Random.Shared.NextSingle() >= DeliveredRate) return;
        bool split = array.Length > Segment;
        uint id = split ? unchecked((uint)Interlocked.Increment(ref _number)) : 0;
        // One write combines header and data. A large message releases the semaphore between segments.
        using var scratch = frame.IsEmpty
            ? new PacketBuffer(Math.Min(array.Length, Segment) + (split ? 10 : 2), _budget) : null;
        if (scratch != null) frame = scratch.Bytes;
        int position = 0;
        Interlocked.Add(ref _pendingBytes, array.Length);
        try
        {
            while (position < array.Length)
            {
                int count = Math.Min(Segment, array.Length - position);
                int type = !split ? 0 : position == 0 ? Start : Continuation;
                int prefix = !split ? 2 : position == 0 ? 10 : 6;
                BinaryPrimitives.WriteUInt16LittleEndian(frame.Span, (ushort)(type | count));
                if (split) BinaryPrimitives.WriteUInt32LittleEndian(frame.Span[2..], id);
                if (type == Start) BinaryPrimitives.WriteInt32LittleEndian(frame.Span[6..], array.Length);
                if (scratch != null) array.Span.Slice(position, count).CopyTo(frame.Span[prefix..]);
                await _write.WaitAsync(token).ConfigureAwait(false);
                try
                {
                    await stream.WriteAsync(frame[..(prefix + count)], token).ConfigureAwait(false);
#if EMI_PROFILE
                    NetworkProfiler.Wire(_connection, prefix + count);
#endif
                    position += count;
                    Interlocked.Add(ref _pendingBytes, -count);
                    RecordWrite(count);
                }
                finally { _write.Release(); }
                // Loopback and buffered sockets may complete every WriteAsync synchronously.
                // Let the session submit smaller frames after the first 64 KiB, once per message.
                if (position == 64 * 1024 && position < array.Length)
                    await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
            }
        }
        catch (Exception ex)
        {
            // Only the unwritten remainder is still counted.
            Interlocked.Add(ref _pendingBytes, position - array.Length);
#if EMI_PROFILE
            NetworkProfiler.Wire(_connection, 0, error: true);
#endif
            // A cancellation during a partial write invalidates stream framing.
            End(ex.Message, guaranteed ? DisconnectCode.GuaranteeLost : DisconnectCode.LostConnection);
            throw;
        }
    }

    public Task<INGCArray> AcceptPacket(int max_size, CancellationToken token) =>
        ReceivePacketAsync(max_size, token).AsTask();

    [System.Runtime.CompilerServices.AsyncMethodBuilder(typeof(System.Runtime.CompilerServices.PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<INGCArray> ReceivePacketAsync(int max_size, CancellationToken token)
    {
        await _read.WaitAsync(token).ConfigureAwait(false);
        try
        {
            var stream = _stream ?? throw new IOException("TCP connection closed");
            while (true)
            {
                await stream.ReadExactlyAsync(_header.AsMemory(0, 2), token).ConfigureAwait(false);
                int prefix = BinaryPrimitives.ReadUInt16LittleEndian(_header);
                int count = prefix & SizeMask;
                int kind = prefix & ~SizeMask;
                if (count < 1 || count > Segment || count > max_size)
                    throw new InvalidDataException("Invalid TCP segment length");
                if (kind == 0)
                {
                    var packet = _packets?.Rent(count) ?? new PacketBuffer(count, _budget);
                    try
                    {
                        await stream.ReadExactlyAsync(packet.Bytes.AsMemory(0, count), token).ConfigureAwait(false);
                        return packet;
                    }
                    catch { packet.Dispose(); throw; }
                }

                if (kind != Start && kind != Continuation) throw new InvalidDataException("Unknown TCP segment type");
                await stream.ReadExactlyAsync(_header.AsMemory(0, kind == Start ? 8 : 4), token).ConfigureAwait(false);
                uint id = BinaryPrimitives.ReadUInt32LittleEndian(_header);
                if (kind == Start)
                {
                    int length = BinaryPrimitives.ReadInt32LittleEndian(_header.AsSpan(4));
                    if (length <= count || length > max_size || _assemblies.Count >= MaxAssemblies ||
                        _assemblies.ContainsKey(id) || _budget == null && length > Math.Max(max_size, 128L << 20) - _assemblyBytes)
                        throw new InvalidDataException("Invalid TCP reassembly request");
                    _assemblies.Add(id, new(length, _budget));
                    _assemblyBytes += length;
                }
                if (!_assemblies.TryGetValue(id, out var assembling) || count > assembling.Length - assembling.Offset ||
                    assembling.Length > max_size) throw new InvalidDataException("Invalid TCP continuation");
                await stream.ReadExactlyAsync(assembling.Bytes.AsMemory(assembling.Offset, count), token).ConfigureAwait(false);
                assembling.Offset += count;
                if (assembling.Offset != assembling.Length) continue;
                _assemblies.Remove(id);
                _assemblyBytes -= assembling.Length;
                assembling.Offset = 0;
                return assembling;
            }
        }
        catch (InvalidDataException) { throw; }
        catch (BufferLimitException) { throw; }
        catch (Exception ex)
        {
            Disconnect(ex.Message);
            throw;
        }
        finally { _read.Release(); }
    }
}
