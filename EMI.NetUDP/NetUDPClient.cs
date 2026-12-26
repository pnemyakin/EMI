using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using EMI.MyException;
using EMI.Network;
using EMI.NGC;

namespace EMI.NetUDP
{
    /// <summary>
    /// Транспорт EMI.NetUDP с выборочными подтверждениями, ограничением окна и
    /// независимыми пределами датаграммы для приёма и отправки. Гарантированные данные
    /// повторяются по обратной связи или таймеру. Порядок запуска RPC задаётся контрактом EMI.
    /// </summary>
    public partial class NetUDPClient : INetworkClient, IReceiveSizeLimit, IExclusiveSender, ISessionTransport
    {
        #region INetworkClient Properties

        public bool IsConnect { get; private set; }
        public DisconnectCode FailureCode { get; private set; } = DisconnectCode.LostConnection;
        public int SendByteSpeed
        {
            get
            {
                lock (_rateLock)
                {
                    UpdateRate();
                    return _sendByteSpeed;
                }
            }
        }
        public float DeliveredRate => Acceptance;
        public RandomDropType RandomDrop { get; set; } = RandomDropType.NoGuaranteed;
        public event INetworkClientDisconnected Disconnected;

        #endregion

        #region Network

        private UdpClient _socket;
        private IPEndPoint _remoteEndPoint;
        private readonly SocketAddress _serializedAddress;
        private readonly NetUDPServer _server;
        private bool IsServerSide => _server != null;

        #endregion

        #region Reliability State

        /// <summary>Следующий sequence для отправки</summary>
        internal ulong ConnectionNonce { get; private set; }
        internal ulong SessionToken { get; private set; }
        private uint _nextMissing;
        private long _fragmentReservation;
        private BufferBudget _buffers;
        private volatile PacketPool _packets;
        private readonly PendingPacket.Pool _pendingPackets = new();
        private CancellationToken _stopping;
        private CancellationTokenRegistration _stopReading;

        void ISessionTransport.AttachSession(PacketPool pool, CancellationToken stopping)
        {
            _packets = pool;
            _stopping = stopping;
            // An idle channel can reuse its waiter when it has no per-read
            // cancellation registration. Session shutdown releases it once.
            _stopReading = stopping.UnsafeRegister(static writer =>
                ((ChannelWriter<INGCArray>)writer).TryComplete(), _receiveQueue.Writer);
        }
        private INGCArray RentPacket(int length) => _packets?.Rent(length) ?? new PacketBuffer(length, _buffers);
        BufferBudget ITransportFeatures.IncomingBudget => _buffers;
        void ITransportFeatures.UseBufferBudget(BufferBudget budget) => _buffers = budget;
        private long _queuedBytes;
        private volatile int _receiveLimit = 64 * 1024 * 1024;
        private int _configuredLimit;
        public int MaxPacketSize
        {
            get => _configuredLimit;
            set { _configuredLimit = value; if (value > 0) _receiveLimit = value; }
        }
        public TimeSpan ConnectionTimeout { get; set; } = TimeSpan.FromMilliseconds(V2Constants.ConnectionTimeoutMs);
        private uint _sendSequence, _oldestOutstanding, _highestAcknowledged;
        private long _lastAckProgress = -1;

        /// <summary>Последний полученный sequence от удалённой стороны</summary>
        private readonly AckHistory _history = new();
        private uint _remoteSequence => _history.Newest;
        private bool _hasReceivedReliable => _history.Any;

        private readonly Dictionary<uint, PendingPacket> _pendingReliable = new Dictionary<uint, PendingPacket>();
        private readonly object _pendingLock = new object();

        /// <summary>SACK-диапазоны для ACK пакетов</summary>
        private SackRange[] _sackRanges = new SackRange[V2Constants.MaxSackRanges];


        /// <summary>Набор полученных seq для дедупликации (скользящее окно)</summary>
        private readonly HashSet<uint> _recentlyReceived = new HashSet<uint>();

        /// <summary>Fast retransmit: seq-кандидат на ретрансмит (oldest unacked)</summary>
        private uint _fastRetransmitCandidate;
        /// <summary>Fast retransmit: сколько ACK-раундов подряд этот seq остаётся oldest</summary>
        private int _fastRetransmitCount;
        /// <summary>Fast retransmit: есть ли активный кандидат</summary>
        private bool _hasFastRetransmitCandidate;
        /// <summary>Fast retransmit: cooldown timestamp — не ретрансмитировать до этого момента</summary>
        private long _fastRetransmitCooldownUntilMs;

        /// <summary>Счётчик неподтверждённых reliable пакетов для delayed ACK</summary>
        private int _unackedReliableCount;

        /// <summary>Сигнал для WaitForCwnd: отправитель просыпается когда CWND освободился</summary>
        private SemaphoreSlim _cwndSignal;

        /// <summary>Для последовательной отправки</summary>
        private SemaphoreSlim _sendSemaphore;

        #endregion

        #region Congestion Control

        private CongestionController _congestion;

        #endregion

        #region Fragmentation

        /// <summary>Следующий ID фрагментированного сообщения</summary>
        private uint _nextMessageId;

        /// <summary>Буферы сборки фрагментов</summary>
        private readonly Dictionary<uint, FragmentAssembly> _fragmentBuffers = new Dictionary<uint, FragmentAssembly>();
        private readonly object _fragmentLock = new object();

        #endregion

        #region Receive Queue

        private Channel<INGCArray> _receiveQueue;

        #endregion

        #region Rate Tracking

        private readonly object _rateLock = new object();
        private long _sendingBytesWindow;
        private int _sendByteSpeed;
        private long _lastRateCalcMs;
        private readonly Random _rnd = new Random();

        #endregion

        #region Pre-allocated Buffers

        private readonly byte[] _ackBuffer = new byte[V2Headers.AckBaseSize + V2Constants.MaxSackRanges * V2Headers.SackRangeSize + sizeof(ulong)];
        private readonly byte[] _pingBuffer = new byte[V2Headers.PingSize + sizeof(ulong)];
        // The maintenance loop and the receive loop can send concurrently.
        private readonly byte[] _pongBuffer = new byte[V2Headers.PingSize + sizeof(ulong)];
        private byte[] _datagramBuffer = new byte[V2Constants.DefaultMTU];

        /// <summary>
        /// Набор seq для NACK (переиспользуемый)
        /// </summary>
        private readonly uint[] _nackSeqBuffer = new uint[V2Constants.MaxNackSequences];
        private readonly byte[] _nackSendBuffer = new byte[V2Headers.NackBaseSize + V2Constants.MaxNackSequences * 4 + sizeof(ulong)];
        private const int MaxNacksPerCheck = 16;
        private uint? _newestAtLastNackCheck;


        /// <summary>
        /// Pre-allocated буфер для toRemove в UpdateReceivedSequence
        /// </summary>
        private readonly List<uint> _tempRemoveList = new List<uint>();

        #endregion

        #region Timing

        private long _lastReceivedMs;
        private readonly Stopwatch _sw = Stopwatch.StartNew();

        /// <summary>
        /// Флаг: нужно ли послать ACK (устанавливается при приёме reliable пакета)
        /// </summary>
        private volatile bool _ackPending;

        /// <summary>
        /// Последний момент отправки ACK
        /// </summary>
        private long _lastAckSentMs, _newestReceivedAt;

        /// <summary>
        /// Timestamp для пересчёта NACK
        /// </summary>
        private long _lastNackCheckMs;


        #endregion

        #region Constructors

        /// <summary>
        /// Клиентская инициализация (для исходящего подключения)
        /// </summary>
        public NetUDPClient()
        {
            _server = null;
        }

        /// <summary>
        /// Серверная инициализация (сервер создаёт для принятого подключения)
        /// </summary>
        internal NetUDPClient(NetUDPServer server, IPEndPoint remoteEP, SocketAddress peer,
            DatagramOptions remote, ulong nonce, ulong sessionToken)
        {
            ConnectionTimeout = server.ConnectionTimeout;
            ConnectionNonce = nonce;
            SessionToken = sessionToken;
            _server = server;
            _remoteEndPoint = remoteEP;
            _serializedAddress = peer;
            _datagrams = server.Datagrams;
            NegotiatePath(remote);
            IsConnect = true;
            InitConnection();
            StartBackgroundLoops();
        }

        #endregion

        #region Connection

        public async Task<bool> Connect(string address, CancellationToken token)
        {
            if (IsServerSide)
                throw new NotSupportedException("Cannot connect from server-side client");

            if (IsConnect)
                throw new AlreadyException("Client is already connected!");

            try
            {
                var ep = SocketEndpoint.ParseRemote(address);
                _socket = new UdpClient(ep.AddressFamily);
                _socket.Client.ReceiveBufferSize = V2Constants.SocketBufferSize;
                _socket.Client.SendBufferSize = V2Constants.SocketBufferSize;
                if (ep.AddressFamily == AddressFamily.InterNetwork) _socket.Client.DontFragment = true;
                _socket.Connect(ep);
                _remoteEndPoint = ep;

                ConnectionNonce = V2Headers.RandomToken();
                var request = new byte[V2Headers.HelloSize];
                V2Headers.WriteConnectionRequest(request, 0, V2Constants.ProtocolVersion, ConnectionNonce);
                _datagrams.Write(request);
                Task<UdpReceiveResult> receive = null;
                for (int attempt = 0; attempt < V2Constants.MaxConnectAttempts && !token.IsCancellationRequested; attempt++)
                {
                    await _socket.SendAsync(request, request.Length).ConfigureAwait(false);
                    receive ??= _socket.ReceiveAsync();
                    using var delay = CancellationTokenSource.CreateLinkedTokenSource(token);
                    var timeout = Task.Delay(V2Constants.ConnectAttemptTimeoutMs, delay.Token);
                    if (await Task.WhenAny(receive, timeout).ConfigureAwait(false) != receive) continue;
                    delay.Cancel();
                    var reply = (await receive.ConfigureAwait(false)).Buffer;
                    receive = null;
                    if (reply.Length != V2Headers.ReplySize || V2Headers.ReadConnectionAcceptToken(reply, 0) != ConnectionNonce)
                        continue;
                    ulong value = V2Headers.ReadUInt64(reply, V2Headers.ConnectionAcceptSize);
                    if (reply[0] == (byte)V2PacketType.ConnectionChallenge)
                    {
                        request[0] = (byte)V2PacketType.ConnectionConfirm;
                        V2Headers.WriteUInt64(request, V2Headers.ConnectionRequestSize, value);
                    }
                    else if (reply[0] == (byte)V2PacketType.ConnectionAccept && request[0] == (byte)V2PacketType.ConnectionConfirm)
                    {
                        SessionToken = value;
                        NegotiatePath(DatagramOptions.Read(reply, reply.Length));
                        IsConnect = true;
                        InitConnection();
                        _ = Task.Run(ClientReceiveLoop);
                        StartBackgroundLoops();
                        return true;
                    }
                }

                try { _socket?.Close(); } catch { }
                _socket = null;
                return false;
            }
            catch (Exception e)
            {
                try { _socket?.Close(); } catch { }
                _socket = null;
                Disconnected?.Invoke(e.ToString());
                return false;
            }
        }

        private void InitConnection()
        {
            _nextMissing = 0;
            ResetFeedback();
            _queuedBytes = 0;
            _fragmentReservation = 0;
            _sendSequence = 0;
            _lastAckProgress = -1;
            _nextMessageId = 0;
            _hasFastRetransmitCandidate = false;
            _fastRetransmitCount = 0;
            _fastRetransmitCooldownUntilMs = 0;
            _unackedReliableCount = 0;
            _sendingBytesWindow = 0;
            _lastRateCalcMs = _sw.ElapsedMilliseconds;
            _sendByteSpeed = 0;
            Volatile.Write(ref _lastReceivedMs, _sw.ElapsedMilliseconds);
            _ackPending = false;
            _lastAckSentMs = 0;
            _lastNackCheckMs = 0;
            _newestAtLastNackCheck = null;
            _history.Clear();
            _recentlyReceived.Clear();

            // Пере-создаём datagram буфер под текущий MTU
            if (_datagramBuffer.Length < _mtu)
                _datagramBuffer = new byte[_mtu];

            _congestion = new CongestionController();
            _sendSemaphore = new SemaphoreSlim(1, 1);
            _cwndSignal = new SemaphoreSlim(0, 1);
            _receiveQueue = Channel.CreateBounded<INGCArray>(V2Constants.ReceiveQueueCapacity);

            lock (_pendingLock)
            {
                foreach (var pending in _pendingReliable.Values) pending.Dispose();
                _pendingReliable.Clear();
            }

            lock (_fragmentLock)
            {
                foreach (var fb in _fragmentBuffers.Values)
                    fb.Dispose();
                _fragmentBuffers.Clear();
            }
        }

        private void StartBackgroundLoops()
        {
            _ = Task.Run(RetransmitAndAckLoop);
            _ = Task.Run(PingLoop);
        }

        public void Disconnect(string user_error) => Fail(DisconnectCode.LostConnection, user_error);

        internal void Fail(DisconnectCode code, string user_error)
        {
            if (!BeginDisconnect(code)) return;

            try
            {
                var packet = new byte[Math.Min(_mtu - sizeof(ulong), 1025)];
                packet[0] = (byte)V2PacketType.Disconnect;
                System.Text.Encoding.UTF8.GetEncoder().Convert(user_error.AsSpan(), packet.AsSpan(1), true,
                    out _, out int bytes, out _);
                SendRaw(packet, 1 + bytes);
            }
            catch { }

            CleanupConnection();
            Disconnected?.Invoke(user_error);
        }

        private bool BeginDisconnect(DisconnectCode code = DisconnectCode.LostConnection)
        {
            lock (this)
            {
                if (!IsConnect) return false;
                FailureCode = code;
                IsConnect = false;
                WakeMaintenance();
                return true;
            }
        }

        private void CleanupConnection()
        {
            lock (_pendingLock)
            {
                foreach (var pending in _pendingReliable.Values) pending.Dispose();
                _pendingReliable.Clear();
            }

            lock (_fragmentLock)
            {
                foreach (var fb in _fragmentBuffers.Values)
                    fb.Dispose();
                _fragmentBuffers.Clear();
            }

            lock (_pendingLock)
            {
                _history.Clear();
                foreach (var part in _parts.Values) part.Dispose();
                _parts.Clear();
                _recentlyReceived.Clear();
            }

            if (!IsServerSide)
            {
                try { _socket?.Close(); } catch { }
            }
            else
            {
                _server?.RemoveClient(this, _serializedAddress, _remoteEndPoint.Address);
            }

            _receiveQueue?.Writer.TryComplete();
            _stopReading.Unregister();
            while (_receiveQueue != null && _receiveQueue.Reader.TryRead(out var packet))
            {
                Interlocked.Add(ref _queuedBytes, -packet.Bytes.Length);
                packet.Dispose();
            }


            // Будим WaitForCwnd чтобы он мог завершиться
            if (_cwndSignal != null && _cwndSignal.CurrentCount == 0)
            {
                try { _cwndSignal.Release(); } catch { }
            }
        }

        #endregion

        #region Send

        public Task Send(INGCArray array, bool guaranteed, CancellationToken token) =>
            SendCore(array.Bytes.AsMemory(0, array.Length), guaranteed, token);

        Task IExclusiveSender.SendPacket(Memory<byte> packet, bool reliable, CancellationToken token) =>
            SendCore(packet, reliable, token);

        private Task SendCore(ReadOnlyMemory<byte> array, bool guaranteed, CancellationToken token)
        {
            if (!IsConnect || array.IsEmpty) return Task.CompletedTask;
            if (!ShouldSend(guaranteed))
            {
                Interlocked.Increment(ref _skippedFast);
                return Task.CompletedTask;
            }
            return guaranteed ? SendReliable(array, token) : SendUnreliable(array, token);
        }

        private async Task SendUnreliable(ReadOnlyMemory<byte> array, CancellationToken token)
        {
            int maxPayload = V2Constants.CalcMaxUnreliablePayload(_mtu);
            if (array.Length <= maxPayload)
            {
                await _sendSemaphore.WaitAsync(token).ConfigureAwait(false);
                try
                {
                    // The path MTU may have grown since the last send.
                    int totalLen = V2Headers.ReliableHeaderSize + array.Length;
                    if (_datagramBuffer.Length < totalLen + sizeof(ulong)) _datagramBuffer = new byte[totalLen + sizeof(ulong)];
                    byte[] buf = _datagramBuffer;
                    V2Headers.WriteReliableHeader(buf, 0, V2PacketType.UnreliableData, ++_fastSequence);
                    array.Span.CopyTo(buf.AsSpan(V2Headers.ReliableHeaderSize));
                    TrackSendBytes(totalLen);
                    SendRaw(buf, totalLen);
                }
                finally { try { _sendSemaphore.Release(); } catch { } }
            }
            else
            {
                await SendFragmented(array, false, token).ConfigureAwait(false);
            }
        }

        private bool TrackPending(PendingPacket pending)
        {
            pending.PrepareTrailer(SessionToken);
            lock (_pendingLock)
            {
                if (!IsConnect) return false;
                if (_pendingReliable.Count == 0) _oldestOutstanding = pending.Sequence;
                _pendingReliable.Add(pending.Sequence, pending.Retain());
                WakeMaintenance();
                return true;
            }
        }

        private void ForgetPending(uint sequence)
        {
            if (_pendingReliable.Remove(sequence, out var item)) item.Dispose();
        }

        private async Task SendReliable(ReadOnlyMemory<byte> array, CancellationToken token)
        {
            int maxPayload = V2Constants.CalcMaxReliablePayload(_mtu);
            if (array.Length <= maxPayload)
            {
                // Ожидаем если окно заполнено (backpressure)
                await WaitForCwnd(token).ConfigureAwait(false);

                await _sendSemaphore.WaitAsync(token).ConfigureAwait(false);
                try
                {
                    uint seq = _sendSequence++;
                    int totalLen = V2Headers.ReliableHeaderSize + array.Length;
                    using var pending = _pendingPackets.Rent(totalLen, _buffers, seq, _sw.ElapsedMilliseconds);
                    byte[] packetData = pending.Data;

                    V2Headers.WriteReliableHeader(packetData, 0, V2PacketType.ReliableData, seq);
                    array.Span.CopyTo(packetData.AsSpan(V2Headers.ReliableHeaderSize));

                    if (!TrackPending(pending)) return;

                    _congestion.OnPacketSent();
                    TrackSendBytes(totalLen);
                    SendPending(pending);
                }
                finally { try { _sendSemaphore.Release(); } catch { } }
            }
            else
            {
                await SendFragmented(array, true, token).ConfigureAwait(false);
            }
        }

        private async Task SendFragmented(ReadOnlyMemory<byte> array, bool reliable, CancellationToken token)
        {
            int maxPayload = reliable
                ? V2Constants.CalcMaxReliableFragmentPayload(_mtu)
                : V2Constants.CalcMaxUnreliableFragmentPayload(_mtu);

            int fragmentCount = 1 + (array.Length - 1) / maxPayload;
            if (fragmentCount > V2Constants.MaxFragmentCount)
                throw new ClientViolationRightsException(
                    $"Message too large for fragmentation: {array.Length} bytes, max {(long)V2Constants.MaxFragmentCount * maxPayload}");

            uint msgId;
            await _sendSemaphore.WaitAsync(token).ConfigureAwait(false);
            try { msgId = _nextMessageId++; }
            finally { _sendSemaphore.Release(); }

            // Even the congestion waits can complete synchronously for a full message.
            // Yield once after the first burst so the session can offer other channels.
            bool yieldAfterBurst = array.Length > 64 * 1024;
            if (reliable)
            {
                // Батчевая отправка reliable фрагментов: готовим пачку, отправляем за один захват семафора
                int i = 0;
                while (i < fragmentCount)
                {
                    if (token.IsCancellationRequested || !IsConnect)
                        return;

                    // Ждём пока CWND позволит отправить хотя бы один пакет
                    await WaitForCwnd(token).ConfigureAwait(false);

                    await _sendSemaphore.WaitAsync(token).ConfigureAwait(false);
                    try
                    {
                        // Let a waiting RPC or another stream acquire the writer between small bursts.
                        int burst = Math.Min(fragmentCount, i + 16);
                        while (i < burst && _congestion.CanSend)
                        {
                            if (token.IsCancellationRequested || !IsConnect)
                                return;

                            int offset = i * maxPayload;
                            int payloadLen = Math.Min(maxPayload, array.Length - offset);

                            uint seq = _sendSequence++;
                            int totalLen = V2Headers.ReliableHeaderSize + V2Headers.FragmentHeaderSize + payloadLen;
                            using var pending = _pendingPackets.Rent(totalLen, _buffers, seq, _sw.ElapsedMilliseconds);
                            byte[] packetData = pending.Data;

                            V2Headers.WriteReliableHeader(packetData, 0, V2PacketType.ReliableFragment, seq);
                            V2Headers.WriteFragmentHeader(packetData, V2Headers.ReliableHeaderSize, msgId, i, fragmentCount, (ushort)maxPayload);
                            array.Span.Slice(offset, payloadLen).CopyTo(
                                packetData.AsSpan(V2Headers.ReliableHeaderSize + V2Headers.FragmentHeaderSize));

                            if (!TrackPending(pending)) return;

                            _congestion.OnPacketSent();
                            TrackSendBytes(totalLen);
                            SendPending(pending);
                            i++;
                        }
                    }
                    finally { _sendSemaphore.Release(); }
                    if (yieldAfterBurst)
                    {
                        yieldAfterBurst = false;
                        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                    }
                }
            }
            else
            {
                int i = 0;
                while (i < fragmentCount)
                {
                    await _sendSemaphore.WaitAsync(token).ConfigureAwait(false);
                    try
                    {
                        int burst = Math.Min(fragmentCount, i + 16);
                        for (; i < burst; i++)
                        {
                            if (token.IsCancellationRequested || !IsConnect)
                                return;

                            int offset = i * maxPayload;
                            int payloadLen = Math.Min(maxPayload, array.Length - offset);
                            int totalLen = V2Headers.ReliableHeaderSize + V2Headers.FragmentHeaderSize + payloadLen;
                            if (_datagramBuffer.Length < totalLen + sizeof(ulong)) _datagramBuffer = new byte[totalLen + sizeof(ulong)];
                            byte[] fragBuf = _datagramBuffer;
                            V2Headers.WriteReliableHeader(fragBuf, 0, V2PacketType.UnreliableFragment, ++_fastSequence);
                            V2Headers.WriteFragmentHeader(fragBuf, V2Headers.ReliableHeaderSize, msgId, i, fragmentCount, (ushort)maxPayload);
                            array.Span.Slice(offset, payloadLen).CopyTo(
                                fragBuf.AsSpan(V2Headers.ReliableHeaderSize + V2Headers.FragmentHeaderSize));
                            TrackSendBytes(totalLen);
                            SendRaw(fragBuf, totalLen);
                        }
                    }
                    finally { _sendSemaphore.Release(); }
                    if (yieldAfterBurst)
                    {
                        yieldAfterBurst = false;
                        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                    }
                }
            }
        }

        /// <summary>
        /// Ожидает пока CWND позволит отправить пакет (backpressure).
        /// Использует SemaphoreSlim-сигнал от ProcessAck для мгновенного пробуждения
        /// вместо Task.Delay(1) который на Windows = 15.6мс (timer resolution).
        /// </summary>
        private async Task WaitForCwnd(CancellationToken token)
        {
            while (IsConnect && !token.IsCancellationRequested && _congestion != null && !_congestion.CanSend)
            {
                try
                {
                    await _cwndSignal.WaitAsync(50, token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) { return; }
            }
        }

        // Only the owner writes the trailer. Pending packets are immutable once
        // visible to the ACK map, even if a retry overlaps the original send.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SendPending(PendingPacket packet, bool retransmission = false) =>
            SendRaw(packet.Data, packet.Length, retransmission, packet.HasTrailer);

        // A send error can re-enter CleanupConnection and empty the ACK map
        // while a reduced path is still splitting this sequence into parts.
        private void ResendTracked(PendingPacket packet)
        {
            using var owner = packet.Retain();
            SendPending(owner, true);
        }

        private void SendRaw(byte[] data, int length, bool retransmission = false, bool prepared = false)
        {
            var kind = (V2PacketType)data[0];
            bool reliable = kind is V2PacketType.ReliableData or V2PacketType.ReliableFragment;
            int mtu = _mtu;
            if (length + 8 > mtu && reliable)
            {
                SendParts(data, length, mtu);
                return;
            }
            try
            {
                byte[] datagram = data;
                try
                {
                    if (!prepared)
                    {
                        // An exact-size reliable lease can end at a pool bucket boundary.
                        // Keep its budget unchanged and use scratch space only then.
                        if (length + sizeof(ulong) > data.Length)
                        {
                            datagram = System.Buffers.ArrayPool<byte>.Shared.Rent(length + sizeof(ulong));
                            Buffer.BlockCopy(data, 0, datagram, 0, length);
                        }
                        V2Headers.WriteUInt64(datagram, length, SessionToken);
                    }
                    if (IsServerSide) _server.SendTo(datagram, length + sizeof(ulong), _serializedAddress);
                    else _socket?.Send(datagram, length + sizeof(ulong));
#if EMI_PROFILE
                    Interlocked.Increment(ref _wirePackets);
                    NetworkProfiler.Wire(_connection, length + sizeof(ulong), retransmission);
#endif
                }
                finally
                {
                    if (datagram != data) System.Buffers.ArrayPool<byte>.Shared.Return(datagram);
                }
            }
            catch (SocketException ex)
            {
#if EMI_PROFILE
                NetworkProfiler.Wire(_connection, 0, error: true);
#endif
                LastSocketError = ex.SocketErrorCode;
                if (ex.SocketErrorCode == SocketError.MessageSize && Mode == DatagramMode.Automatic)
                {
                    if (kind != V2PacketType.SizeProbe) ReducePath("Socket message too large");
                    if (reliable && length + 8 > _mtu) SendParts(data, length, _mtu);
                    return;
                }
                if (ex.SocketErrorCode is SocketError.NoBufferSpaceAvailable or SocketError.WouldBlock or SocketError.Interrupted)
                    return; // still pending for reliable data
                Fail(reliable ? DisconnectCode.GuaranteeLost : DisconnectCode.LostConnection, ex.Message);
            }
            catch (Exception e)
            {
                Fail(reliable ? DisconnectCode.GuaranteeLost : DisconnectCode.InternalError, e.Message);
            }
        }

        private bool _ackScheduled;

        internal void FlushTail()
        {
            lock (_pendingLock)
            {
                _ackScheduled = false;
                if (IsConnect && _ackPending) SendAck();
            }
        }

        private void SendAck()
        {
            int len;
            lock (_pendingLock)
            {
                if (!_ackPending || !_history.Any) return;
                int count = _history.Snapshot(_sackRanges, out ulong bits);
                len = V2Headers.WriteAck(_ackBuffer, 0, _history.Newest, bits, _sackRanges, count,
                    (ushort)Math.Clamp(_sw.ElapsedMilliseconds - _newestReceivedAt, 0, ushort.MaxValue));
#if EMI_PROFILE
                ++_acks;
                _lastAckDelay = Stopwatch.GetElapsedTime(_newestTick).TotalMilliseconds;
#endif
                SendRaw(_ackBuffer, len);
                _lastAckSentMs = _sw.ElapsedMilliseconds;
                _ackPending = false;
                _unackedReliableCount = 0;
            }
        }

        #endregion

        #region Receive

        public Task<INGCArray> AcceptPacket(int max_size, CancellationToken token) =>
            ReceivePacketAsync(max_size, token).AsTask();

        [System.Runtime.CompilerServices.AsyncMethodBuilder(typeof(System.Runtime.CompilerServices.PoolingAsyncValueTaskMethodBuilder<>))]
        public async ValueTask<INGCArray> ReceivePacketAsync(int max_size, CancellationToken token)
        {
            try
            {
                if (MaxPacketSize <= 0) _receiveLimit = max_size;
                if (token.IsCancellationRequested) return INGCArrayUtils.EmptyArray;
                var result = await _receiveQueue.Reader.ReadAsync(token == _stopping ? default : token).ConfigureAwait(false);
                Interlocked.Add(ref _queuedBytes, -result.Bytes.Length);
                if (result.Length > max_size)
                {
                    int actual = result.Length;
                    result.Dispose();
                    throw new ClientViolationRightsException($"Packet too large: {actual} > {max_size}");
                }
                return result;
            }
            catch (ChannelClosedException)
            {
                return INGCArrayUtils.EmptyArray;
            }
            catch (OperationCanceledException)
            {
                return INGCArrayUtils.EmptyArray;
            }
        }

        private async Task ClientReceiveLoop()
        {
            // The decoder consumes the span synchronously. A queued packet always owns its copy.
            var buffer = new byte[ReceiveCeiling + 1];
            while (IsConnect)
            {
                try
                {
                    int length = await _socket.Client.ReceiveAsync(buffer.AsMemory(), SocketFlags.None).ConfigureAwait(false);
                    ProcessIncomingDatagram(buffer, length);
                }
                catch (SocketException ex) when (ex.SocketErrorCode == SocketError.MessageSize)
                {
                    // Ignore a datagram exceeding the negotiated ceiling, including on Windows.
                }
                catch (Exception ex)
                {
                    if (IsConnect) ReceiveFailed(ex);
                    break;
                }
            }
        }

        internal void ReceiveFailed(Exception error)
        {
            var code = error switch
            {
                BufferLimitException => DisconnectCode.Overload,
                SocketException or ObjectDisposedException => DisconnectCode.LostConnection,
                _ => DisconnectCode.ProtocolViolation
            };
            Fail(code, error.Message);
        }

        /// <summary>
        /// Обрабатывает входящую дейтаграмму
        /// </summary>
        internal void ProcessIncomingDatagram(byte[] data, int length)
        {
            if (!IsConnect || length <= sizeof(ulong) || length > ReceiveCeiling) return;
            length -= sizeof(ulong);
            if (V2Headers.ReadUInt64(data, length) != SessionToken) return;

            Volatile.Write(ref _lastReceivedMs, _sw.ElapsedMilliseconds);
            WakeMaintenance();

            var type = (V2PacketType)data[0];
#if EMI_PROFILE
            Interlocked.Increment(ref _receivedPackets);
            if (type is V2PacketType.ReliableFragment or V2PacketType.UnreliableFragment &&
                length >= V2Headers.ReliableHeaderSize + V2Headers.FragmentHeaderSize)
                _observedReceive = V2Headers.ReadUInt16(data, V2Headers.ReliableHeaderSize + 12) +
                    V2Headers.ReliableHeaderSize + V2Headers.FragmentHeaderSize + 8;
#endif

            switch (type)
            {
                case V2PacketType.Feedback: ReceiveFeedback(data, length); break;
                case V2PacketType.SizeProbe: AnswerProbe(data, length); break;
                case V2PacketType.ProbeAck: ConfirmProbe(data, length); break;
                case V2PacketType.ReliablePart: ReceivePart(data, length); break;
                case V2PacketType.UnreliableData:
                    FastArrived(data, length, false);
                    break;
                case V2PacketType.ReliableData:
                    HandleReliableData(data, length);
                    break;
                case V2PacketType.UnreliableFragment:
                    FastArrived(data, length, true);
                    break;
                case V2PacketType.ReliableFragment:
                    HandleReliableFragment(data, length);
                    break;
                case V2PacketType.Ack:
                    HandleAck(data, length);
                    break;
                case V2PacketType.Disconnect:
                    HandleDisconnect(data, length);
                    break;
                case V2PacketType.Ping:
                    HandlePing(data, length);
                    break;
                case V2PacketType.Pong:
                    HandlePong(data, length);
                    break;
                case V2PacketType.Nack:
                    HandleNack(data, length);
                    break;
            }
        }

        private bool Enqueue(INGCArray packet, bool releaseOnFailure = true)
        {
            int size = packet.Bytes.Length;
            if (Interlocked.Add(ref _queuedBytes, size) <= Math.Max(128L * 1024 * 1024, _receiveLimit) &&
                _receiveQueue.Writer.TryWrite(packet)) return true;
            Interlocked.Add(ref _queuedBytes, -size);
            if (releaseOnFailure) packet.Dispose();
            return false;
        }

        private bool EnqueuePayload(byte[] data, int offset, int length)
        {
            if (length <= 0 || length > _receiveLimit) throw new InvalidOperationException("Invalid UDP payload size");
            var buffer = RentPacket(length);
            Buffer.BlockCopy(data, offset, buffer.Bytes, 0, length);
            return Enqueue(buffer);
        }


        private void HandleReliableData(byte[] data, int length) => ReceiveReliable(data, length, false);
        private void HandleReliableFragment(byte[] data, int length) => ReceiveReliable(data, length, true);

        private void ReceiveReliable(byte[] data, int length, bool fragmented)
        {
            int header = V2Headers.ReliableHeaderSize;
            if (length < header) return;
            V2Headers.ReadReliableHeader(data, 0, out _, out uint seq);
            lock (_pendingLock)
            {
                long gap = SequenceDiff(seq, _nextMissing);
                // Leave packets beyond the window unacknowledged until missing data arrives.
                if (gap >= V2Constants.MaxPendingReliablePackets) return;
                if (gap >= 0 && !_recentlyReceived.Contains(seq))
                {
                    // Не приняли (очередь/сборки заполнены) — не подтверждаем, отправитель повторит позже.
                    if (fragmented) { if (!ReceiveFragment(data, length, header, true)) return; }
                    else if (length > header && !EnqueuePayload(data, header, length - header)) return;
                    _recentlyReceived.Add(seq);
                    while (_recentlyReceived.Remove(_nextMissing)) _nextMissing++;
                }
#if EMI_PROFILE
                else ++_duplicates;
                if (!_history.Any || SequenceDiff(seq, _history.Newest) > 0) _newestTick = Stopwatch.GetTimestamp();
#endif
                if (_hasReceivedReliable && SequenceDiff(seq, _remoteSequence) < -V2Constants.AckBitfieldSize)
                {
                    // Confirm a late retransmission even after its original SACK range expired.
                    int bytes = V2Headers.WriteAck(_ackBuffer, 0, seq, 0, _sackRanges, 0);
                    SendRaw(_ackBuffer, bytes);
                }
                if (!_history.Any || SequenceDiff(seq, _history.Newest) > 0) _newestReceivedAt = _sw.ElapsedMilliseconds;
                _history.Record(seq);
                _ackPending = true;
                if (++_unackedReliableCount >= V2Constants.DelayedAckThreshold ||
                    _sw.ElapsedMilliseconds - _lastAckSentMs >= V2Constants.AckFlushIntervalMs) SendAck();
                else if (!_ackScheduled)
                {
                    _ackScheduled = true;
                    AckScheduler.Schedule(this);
                }
            }
        }


        /// <returns>false — reliable-фрагмент сейчас не принят (нет места), его нельзя подтверждать.</returns>
        private bool ReceiveFragment(byte[] data, int length, int header, bool reliable)
        {
            int offset = header + V2Headers.FragmentHeaderSize;
            if (length <= offset) throw new InvalidOperationException("Invalid fragment header");
            V2Headers.ReadFragmentHeader(data, header, out uint id, out int index, out int count);
            int size = length - offset;
            int stride = V2Headers.ReadUInt16(data, header + 12);
            if (stride < V2Constants.CalcMaxReliableFragmentPayload(V2Constants.MinMTU) || size > stride || stride + offset + 8 > ReceiveCeiling)
                throw new InvalidOperationException("Invalid UDP fragment stride");
            long reservation = (long)count * stride;
            long start = (long)index * stride;
            if (count is < 1 or > V2Constants.MaxFragmentCount || index >= count || (index != count - 1 && size != stride) ||
                reservation - stride >= _receiveLimit || start + size > _receiveLimit)
                throw new InvalidOperationException("Invalid UDP fragment size");

            lock (_fragmentLock)
            {
                if (!_fragmentBuffers.TryGetValue(id, out var assembly))
                {
                    while (_fragmentBuffers.Count >= V2Constants.MaxFragmentAssemblies ||
                           reservation + _fragmentReservation > Math.Max(128L << 20, (long)_receiveLimit + stride))
                    {
                        // Unreliable-сборки с потерянным фрагментом никогда не завершатся — вытесняем старейшую.
                        // Остались только reliable-сборки. Reliable-фрагмент не подтверждаем (отправитель повторит,
                        // когда текущие сборки завершатся), unreliable просто теряем.
                        if (!EvictOldestUnreliableFragment()) return false;
                    }
                    if (!IsConnect) return false;
                    assembly = new FragmentAssembly(count, _sw.ElapsedMilliseconds, reliable, reservation, stride,
                        (int)Math.Min(reservation, _receiveLimit), _buffers);
                    _fragmentBuffers.Add(id, assembly);
                    _fragmentReservation += reservation;
                }
                if (assembly.TotalCount != count || assembly.Reliable != reliable || assembly.Reservation != reservation)
                    throw new InvalidOperationException("Inconsistent UDP fragment");
                if (!assembly.AddFragment(index, data, offset, size)) return true; // дубликат
                if (!assembly.IsComplete) return true;
                bool accepted = Enqueue(assembly.BuildMessage(), false);
                if (accepted) assembly.Transfer();
                if (!accepted)
                {
                    if (reliable)
                    {
                        // Приложение не успевает разбирать входящие (например, подвис главный поток).
                        // Откатываем последний фрагмент и не подтверждаем его — сообщение соберётся
                        // при ретрансмите, когда очередь освободится. Соединение не рвём.
                        assembly.RemoveFragment(index);
                        return false;
                    }
                }
                _fragmentBuffers.Remove(id);
                _fragmentReservation -= assembly.Reservation;
                assembly.Dispose();
                return accepted;
            }
        }

        private void HandleAck(byte[] data, int length)
        {
            if (length < V2Headers.AckBaseSize) return;

            var ranges = V2Headers.ReadAck(data.AsSpan(0, length), out uint sequence, out ulong bits, out ushort delay);
            ProcessAck(sequence, bits, ranges, delay);
        }

        private void HandleDisconnect(byte[] data, int length)
        {
            string reason = "Remote disconnect";
            if (length > 1)
            {
                try { reason = System.Text.Encoding.UTF8.GetString(data, 1, length - 1); }
                catch { }
            }

            if (BeginDisconnect())
            {
                CleanupConnection();
                Disconnected?.Invoke(reason);
            }
        }

        private void HandlePing(byte[] data, int length)
        {
            if (length < V2Headers.PingSize) return;

            V2Headers.ReadPing(data, 0, out ushort pingId, out long timestamp);
            V2Headers.WritePong(_pongBuffer, 0, pingId, timestamp);
            SendRaw(_pongBuffer, V2Headers.PingSize);
        }

        private void HandlePong(byte[] data, int length)
        {
            if (length < V2Headers.PingSize) return;

            V2Headers.ReadPing(data, 0, out _, out long echoTimestamp);
            long nowMs = _sw.ElapsedMilliseconds;
            double rttMs = nowMs - echoTimestamp;
            if (rttMs >= 0 && rttMs < 30000)
            {
                _congestion?.UpdateRtt(rttMs);
            }
        }

        private void HandleNack(byte[] data, int length)
        {
            if (length < V2Headers.NackBaseSize) return;

            V2Headers.ReadNack(data, 0, length, out uint[] sequences);

            // Повторный NACK может прийти, пока предыдущая копия ещё в пути.
            lock (_pendingLock)
            {
                long nowMs = _sw.ElapsedMilliseconds;
                double rttMs = _congestion.SmoothedRtt;
                foreach (uint seq in sequences)
                {
                    if (_pendingReliable.TryGetValue(seq, out var pending) && pending.TryRetransmitOnNack(nowMs, rttMs))
                    {
#if EMI_PROFILE
                        ++_feedbackRetries;
#endif
                        _congestion?.OnRetransmit();
                        ResendTracked(pending);
                    }
                }
            }
        }

        #endregion

        #region Reliability Layer

        /// <summary>
        /// Подтверждает пакеты из SACK-диапазонов. Короткий диапазон (не длиннее числа ожидающих пакетов)
        /// обходится по номерам, длинные проверяются одним проходом по ожидающим пакетам.
        /// Стоимость — O(сумма min(длина, ожидающие)), а не O(ожидающие × диапазоны). Вызывать под _pendingLock.
        /// </summary>
        private int AckSackRanges(SackRanges sackRanges, long nowMs)
        {
            int acked = 0;
            int pendingCount = _pendingReliable.Count;
            int bigCount = 0;
            long bigTotal = 0;
            Span<SackRange> big = stackalloc SackRange[sackRanges.Length];

            for (int r = 0; r < sackRanges.Length; r++)
            {
                var range = sackRanges[r];
                int span = (int)(range.End - range.Start); // wrap-safe длина - 1
                if (span < 0) continue;                  // некорректный диапазон
                if ((long)span + 1 <= pendingCount)
                {
                    for (uint seq = range.Start; ; seq++)
                    {
                        if (_pendingReliable.TryGetValue(seq, out var packet))
                        {
                            _congestion?.OnPacketAcked(packet.RttSample(nowMs));
                            ForgetPending(seq);
                            acked++;
                        }
                        if (seq == range.End) break;
                    }
                }
                else
                {
                    big[bigCount++] = range;
                    bigTotal += (long)span + 1;
                }
            }

            // Легитимные длинные диапазоны не пересекаются и лежат в окне отправки; если их суммарная
            // длина больше — ACK подделан или повреждён, длинные диапазоны игнорируем (защита CPU).
            if (bigCount == 0 || bigTotal > 2L * V2Constants.MaxPendingReliablePackets) return acked;

            _tempRemoveList.Clear();
            foreach (var kv in _pendingReliable)
            {
                for (int r = 0; r < bigCount; r++)
                {
                    if (kv.Key - big[r].Start <= big[r].End - big[r].Start)
                    {
                        _tempRemoveList.Add(kv.Key);
                        break;
                    }
                }
            }
            foreach (uint seq in _tempRemoveList)
            {
                var packet = _pendingReliable[seq];
                _congestion?.OnPacketAcked(packet.RttSample(nowMs));
                ForgetPending(seq);
                acked++;
            }
            return acked;
        }

        private void ProcessAck(uint ackSequence, ulong ackBits, SackRanges sackRanges, ushort delay)
        {
            long nowMs = _sw.ElapsedMilliseconds;

            lock (_pendingLock)
            {
                int ackedCount = 0;

                // Подтверждаем основной sequence
                if (_pendingReliable.TryGetValue(ackSequence, out var mainPending))
                {
                    double sample = mainPending.RttSample(nowMs);
                    if (sample >= 0)
                    {
                        Volatile.Write(ref _latestRtt, Math.Max(0, sample - Math.Min(50, (int)delay)));
                        Volatile.Write(ref _lastRtt, nowMs);
                    }
                    _congestion?.OnPacketAcked(sample);

                    ForgetPending(ackSequence);
                    ackedCount++;
                }

                // Visit only set bits, newest first. The main ACK often drained the queue.
                while (ackBits != 0 && _pendingReliable.Count != 0)
                {
                    uint seq = V2Headers.TakeAckBit(ackSequence, ref ackBits);
                    if (_pendingReliable.TryGetValue(seq, out var pending))
                    {
                        _congestion?.OnPacketAcked(pending.RttSample(nowMs));
                        ForgetPending(seq);
                        ackedCount++;
                    }
                }

                // Подтверждаем из SACK-диапазонов
                if (sackRanges.Length > 0 && _pendingReliable.Count > 0)
                    ackedCount += AckSackRanges(sackRanges, nowMs);

                _congestion.ObserveDelivery(ackedCount, nowMs);
                // Track the cumulative frontier once, instead of scanning the entire flight on each ACK.
                if (ackedCount > 0)
                {
                    if (_lastAckProgress < 0 || SequenceDiff(ackSequence, _highestAcknowledged) > 0)
                    {
                        _highestAcknowledged = ackSequence;
                        _lastAckProgress = nowMs;
                    }
                    if (_pendingReliable.Count > 0)
                        while (!_pendingReliable.ContainsKey(_oldestOutstanding)) ++_oldestOutstanding;
                }
                // A packet newer than all received acknowledgements is not a gap.
                if (ackedCount > 0 && _pendingReliable.Count > 0 && nowMs >= _fastRetransmitCooldownUntilMs &&
                    SequenceDiff(ackSequence, _oldestOutstanding) > 0)
                {
                    uint oldest = _oldestOutstanding;
                    if (_hasFastRetransmitCandidate && _fastRetransmitCandidate == oldest)
                    {
                        // Тот же seq всё ещё oldest — инкрементируем
                        _fastRetransmitCount++;
                    }
                    else
                    {
                        // Новый oldest — сбрасываем счётчик
                        _fastRetransmitCandidate = oldest;
                        _fastRetransmitCount = 1;
                        _hasFastRetransmitCandidate = true;
                    }

                    if (_fastRetransmitCount >= V2Constants.FastRetransmitDupAckThreshold
                        && _pendingReliable.TryGetValue(oldest, out var retransmit))
                    {
                        _fastRetransmitCount = 0;
                        _hasFastRetransmitCandidate = false;
                        int rto = _congestion?.Rto ?? V2Constants.InitialRtoMs;
                        _fastRetransmitCooldownUntilMs = nowMs + rto;
                        bool wasFirstAttempt = retransmit.Attempts == 0;
                        retransmit.Attempts++;
                        retransmit.SentMs = nowMs;
                        if (wasFirstAttempt)
                            _congestion?.OnPacketLost();
#if EMI_PROFILE
                        ++_feedbackRetries;
#endif
                        _congestion?.OnRetransmit();
                        ResendTracked(retransmit);
                    }
                }
                else if (_pendingReliable.Count == 0)
                {
                    _hasFastRetransmitCandidate = false;
                    _fastRetransmitCount = 0;
                }
            }

            // Сигнализируем WaitForCwnd что CWND освободился
            if (_congestion != null && _congestion.CanSend && _cwndSignal != null && _cwndSignal.CurrentCount == 0)
            {
                try { _cwndSignal.Release(); } catch { }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static long SequenceDiff(uint s1, uint s2)
        {
            long diff = (long)s1 - (long)s2;
            // С 32-bit seq переполнение маловероятно, но обрабатываем
            if (diff > int.MaxValue) diff -= (long)uint.MaxValue + 1;
            else if (diff < int.MinValue) diff += (long)uint.MaxValue + 1;
            return diff;
        }

        #endregion

        #region Background Loops

        // Set only while background maintenance is parked.
        private TaskCompletionSource _maintenance;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void WakeMaintenance() => Volatile.Read(ref _maintenance)?.TrySetResult();

        private bool CanPauseMaintenance()
        {
            if (_sw.ElapsedMilliseconds - Volatile.Read(ref _lastReceivedMs) < 80 || _ackPending ||
                Mode == DatagramMode.Automatic && (!_confirmed || _mtu < SendCeiling)) return false;
            lock (_pendingLock)
                if (_pendingReliable.Count != 0 || _parts.Count != 0 || _recentlyReceived.Count != 0) return false;
            lock (_feedbackGate)
                if (_sinceReport > 0 || _lastPressure >= 128) return false;
            lock (_fragmentLock) return _fragmentBuffers.Count == 0;
        }

        private async Task RetransmitAndAckLoop()
        {
            // One maintenance loop owns the retry list. Allocate it only on
            // the first loss and never keep packet references between ticks.
            const int burstLimit = 16;
            using var tick = new MaintenanceDelay(TimeProvider.System);
            List<PendingPacket> toRetransmit = null;
            while (IsConnect)
            {
                try
                {
                    if (CanPauseMaintenance())
                    {
                        var wake = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        Volatile.Write(ref _maintenance, wake);
                        // Recheck after publication so neither a new pending packet nor a disconnect is lost.
                        try
                        {
                            if (IsConnect && CanPauseMaintenance()) await wake.Task.ConfigureAwait(false);
                        }
                        finally { Interlocked.CompareExchange(ref _maintenance, null, wake); }
                    }
                    if (!IsConnect) break;
                    await tick.WaitAsync().ConfigureAwait(false);
                    if (!IsConnect) break;

                    long nowMs = _sw.ElapsedMilliseconds;

                    // 1. Отправляем накопленные ACK
                    CheckPath(nowMs);
                    FlushFeedback(nowMs);
                    if (_ackPending && (nowMs - _lastAckSentMs >= V2Constants.AckFlushIntervalMs))
                    {
                        SendAck();
                    }

                    // Синхронизируем InFlight с реальным pending count каждый тик.
                    // Предотвращает дрейф InFlight >> Cwnd при отсутствии ACK:
                    // без этого InFlight может навечно превышать Cwnd → CanSend=false.
                    if (_congestion != null)
                    {
                        int pendingCount;
                        lock (_pendingLock)
                        {
                            pendingCount = _pendingReliable.Count;
                        }
                        _congestion.SyncInFlight(pendingCount);
                    }

                    // 2. Ретрансмиссия по таймауту
                    bool shouldDisconnect = false;

                    lock (_pendingLock)
                    {
                        int rto = _congestion?.Rto ?? V2Constants.InitialRtoMs;
                        bool firstTimeLossThisTick = false;

                        // Лимит burst: min(Cwnd/4, 16) — предотвращает перегрузку
                        // получателя ретрансмитами. При большом Cwnd разрешаем
                        // до 16 за тик; при маленьком — пропорционально Cwnd.
                        int maxRetransmit = Math.Min(Math.Max((_congestion?.Cwnd ?? 64) / 4, 2), burstLimit);

                        foreach (var kv in _pendingReliable)
                        {
                            var pending = kv.Value;
                            long elapsed = nowMs - pending.SentMs;
                            long totalAge = nowMs - pending.FirstSentMs;

                            // Используем RTO с экспоненциальным backoff на уровне пакета
                            int effectiveRto = rto * (1 << Math.Min(pending.Attempts, 5));
                            effectiveRto = Math.Min(effectiveRto, V2Constants.MaxRtoMs);

                            // NACK может отодвигать SentMs, но не абсолютный срок доставки.
                            if (totalAge >= V2Constants.ReliablePacketLifetimeMs)
                            {
                                shouldDisconnect = true;
                                break;
                            }

                            if (elapsed >= effectiveRto)
                            {
                                // A growing serialization queue can exceed the old RTT estimate. As long as
                                // the peer acknowledges earlier packets in order, do not duplicate the tail.
                                if (pending.Attempts == 0 && _lastAckProgress >= 0 &&
                                    nowMs - _lastAckProgress < rto &&
                                    SequenceDiff(pending.Sequence, _highestAcknowledged) > 0 &&
                                    elapsed < Math.Max(500, 4L * rto)) continue;
                                // Исчерпан лимит повторных отправок по таймауту.
                                if (pending.Attempts >= V2Constants.MaxRetransmitAttempts)
                                {
                                    shouldDisconnect = true;
                                    break;
                                }

                                // Только первый таймаут пакета (Attempts 0→1)
                                // считается новой потерей для CC. Re-retransmit
                                // уже учтённых пакетов НЕ снижает Cwnd — иначе
                                // Cwnd коллапсирует до MinCwnd за секунды.
                                if (pending.Attempts == 0)
                                    firstTimeLossThisTick = true;

                                pending.Attempts++;
                                pending.SentMs = nowMs;

                                toRetransmit ??= new List<PendingPacket>(burstLimit);
                                toRetransmit.Add(pending.Retain());
#if EMI_PROFILE
                                ++_timerRetries;
#endif

                                if (toRetransmit.Count >= maxRetransmit) break;
                            }
                        }

                        // OnPacketLost — ОДИН раз за тик, ТОЛЬКО при первом таймауте.
                        // Re-retransmit не вызывает OnPacketLost: предотвращает death spiral
                        // где одни и те же 416 пакетов снижают Cwnd каждые 200мс.
                        if (firstTimeLossThisTick)
                            _congestion?.OnPacketLost();
                    }

                    if (shouldDisconnect)
                    {
                        _ = Task.Run(() => Fail(DisconnectCode.GuaranteeLost, "Reliable packet delivery timeout"));
                        return;
                    }

                    if (toRetransmit is { Count: > 0 })
                    {
                        foreach (var pending in toRetransmit)
                        {
                            if (!IsConnect) break;
                            if (pending.Attempts >= 3 && pending.Length + 8 >= _mtu &&
                                nowMs - _lastReceivedMs < V2Constants.MaxRtoMs)
                                ReducePath("Large packets unacknowledged");
                            SendPending(pending, true);
                        }
                    }

                    // 3. NACK: проверяем дыры в полученных seq — явно запрашиваем пропущенные пакеты
                    if (nowMs - _lastNackCheckMs >= V2Constants.NackDelayMs)
                    {
                        _lastNackCheckMs = nowMs;
                        SendNackForGaps();
                    }

                    // 4. Очистка устаревших фрагментов
                    lock (_pendingLock)
                    {
                        if (_parts.Count > 0)
                            foreach (var part in _parts)
                                if (nowMs - part.Value.Created > V2Constants.FragmentTimeoutMs && _parts.Remove(part.Key)) part.Value.Dispose();
                    }
                    CleanupStaleFragments(nowMs);

                }
                catch (Exception ex)
                {
                    Fail(DisconnectCode.InternalError, "UDP maintenance failed: " + ex.Message);
                    return;
                }
                finally
                {
                    if (toRetransmit is { Count: > 0 })
                    {
                        foreach (var packet in toRetransmit) packet.Dispose();
                        toRetransmit.Clear();
                    }
                }
            }
        }

        private async Task PingLoop()
        {
            ushort pingId = 0;
            while (IsConnect)
            {
                await Task.Delay(V2Constants.PingIntervalMs).ConfigureAwait(false);
                if (!IsConnect) break;

                long nowMs = _sw.ElapsedMilliseconds;

                // Проверяем таймаут
                if (_sessionKeepAlive) return;
                if (nowMs - _lastReceivedMs > ConnectionTimeout.TotalMilliseconds)
                {
                    Fail(DisconnectCode.Timeout, "Connection timeout");
                    return;
                }

                V2Headers.WritePing(_pingBuffer, 0, pingId++, nowMs);
                SendRaw(_pingBuffer, V2Headers.PingSize);
            }
        }

        // A quiet connection does not need a timer to compute a rate nobody reads.
        private void UpdateRate()
        {
            long nowMs = _sw.ElapsedMilliseconds;
            long elapsed = nowMs - _lastRateCalcMs;
            if (elapsed < 1000) return;
            _sendByteSpeed = elapsed >= 2000 ? 0 : (int)Math.Min(int.MaxValue, _sendingBytesWindow * 1000 / elapsed);
            _sendingBytesWindow = 0;
            _lastRateCalcMs = nowMs;
            _congestion?.ForceRecalcDeliveredRate();
        }

        private void CleanupStaleFragments(long nowMs)
        {
            bool reliableExpired = false;
            lock (_fragmentLock)
            {
                List<uint> toRemove = null;
                foreach (var kv in _fragmentBuffers)
                {
                    int timeout = kv.Value.Reliable ? V2Constants.FragmentTimeoutMs : V2Constants.UnreliableFragmentTimeoutMs;
                    if (nowMs - kv.Value.CreatedMs > timeout)
                    {
                        if (toRemove == null) toRemove = new List<uint>();
                        toRemove.Add(kv.Key);
                    }
                }

                if (toRemove != null)
                {
                    foreach (var key in toRemove)
                    {
                        if (_fragmentBuffers.TryGetValue(key, out var fb))
                        {
                            reliableExpired |= fb.Reliable;
                            _fragmentReservation -= fb.Reservation;
                            fb.Dispose();
                            _fragmentBuffers.Remove(key);
                        }
                    }
                }
            }
            if (reliableExpired) Fail(DisconnectCode.GuaranteeLost, "Reliable fragment assembly timed out");
        }

        /// <summary>
        /// Удаляет самую старую unreliable-сборку. Вызывать под <see cref="_fragmentLock"/>.
        /// </summary>
        /// <returns>false, если unreliable-сборок нет.</returns>
        private bool EvictOldestUnreliableFragment()
        {
            uint oldestId = 0;
            FragmentAssembly oldest = null;
            foreach (var kv in _fragmentBuffers)
            {
                if (kv.Value.Reliable) continue;
                if (oldest == null || kv.Value.CreatedMs < oldest.CreatedMs)
                {
                    oldest = kv.Value;
                    oldestId = kv.Key;
                }
            }
            if (oldest == null) return false;
            _fragmentBuffers.Remove(oldestId);
            _fragmentReservation -= oldest.Reservation;
            oldest.Dispose();
            return true;
        }

        #endregion

        #region NACK

        /// <summary>
        /// Обнаруживает дыры в принятых sequence и отправляет NACK для пропущенных пакетов.
        /// Отправляет NACK только для seq, пропущенных в 2+ последовательных проверках,
        /// чтобы отличить реальную потерю от переупорядочивания пакетов (packet reordering).
        /// </summary>
        private void SendNackForGaps()
        {
            int nackCount;
            lock (_pendingLock)
            {
                if (!_hasReceivedReliable) return;
                nackCount = CollectNackSequences(_nextMissing, _newestAtLastNackCheck, _recentlyReceived, _nackSeqBuffer);
                _newestAtLastNackCheck = _remoteSequence;
            }

            if (nackCount > 0)
            {
                int len = V2Headers.WriteNack(_nackSendBuffer, 0, _nackSeqBuffer, nackCount);
                SendRaw(_nackSendBuffer, len);
            }
        }

        // Пропуск ниже ранее полученного номера существовал и при прошлой проверке.
        // Начинаем со старейшего пропуска, даже если он уже выпал из битовой маски ACK.
        internal static int CollectNackSequences(uint firstMissing, uint? previousNewest,
            HashSet<uint> received, uint[] destination)
        {
            if (!previousNewest.HasValue) return 0;
            long span = Math.Min(SequenceDiff(previousNewest.Value, firstMissing), V2Constants.AckBitfieldSize);
            int count = 0;
            int limit = Math.Min(MaxNacksPerCheck, destination.Length);
            for (int i = 0; i < span && count < limit; i++)
            {
                uint sequence = unchecked(firstMissing + (uint)i);
                if (!received.Contains(sequence))
                    destination[count++] = sequence;
            }
            return count;
        }

        #endregion

        #region Rate Control / Drop

        private bool ShouldSend(bool guaranteed)
        {
            if (RandomDrop == RandomDropType.Nothing)
                return true;

            float rate = DeliveredRate;
            if (rate > 0.99f)
                return true;

            if (RandomDrop == RandomDropType.NoGuaranteed)
            {
                if (guaranteed)
                    return true;
                lock (_rateLock) return _rnd.NextDouble() < rate;
            }

            // RandomDropType.All
            if (guaranteed) return true;
            lock (_rateLock) return _rnd.NextDouble() < rate;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void TrackSendBytes(int size)
        {
            lock (_rateLock)
            {
                UpdateRate();
                _sendingBytesWindow += size;
            }
        }

        #endregion

        #region Address

        public string GetRemoteClientAddress()
        {
            try
            {
                return SocketEndpoint.FormatRemote(_remoteEndPoint);
            }
            catch
            {
                return "none";
            }
        }

        #endregion

        #region Helpers

        #endregion
    }

    #region Internal Types

    /// <summary>
    /// Ожидающий подтверждения надёжный пакет
    /// </summary>
    internal sealed class PendingPacket : IDisposable
    {
        // One owner for the initial write, one for the acknowledgement map and
        // one for each retry outside the map lock. Only the last release recycles.
        internal sealed class Pool
        {
            private readonly Stack<PendingPacket> _free = new();
            private readonly System.Threading.Lock _gate = new();

            internal PendingPacket Rent(int length, BufferBudget budget, uint sequence, long sentMs)
            {
                PendingPacket packet;
                lock (_gate) packet = _free.TryPop(out var free) ? free : new PendingPacket(this);
                // The retry record is the sole lease for this array.
                packet._budget = budget;
                packet.Initialize(BufferBudget.Rent(length, budget), length, sequence, sentMs);
                return packet;
            }

            internal void Return(PendingPacket packet)
            {
                lock (_gate) if (_free.Count < 128) _free.Push(packet);
            }
        }

        private readonly Pool _pool;
        private BufferBudget _budget;
        private int _references;
        private PendingPacket(Pool pool) => _pool = pool;

        public PendingPacket Retain() { Interlocked.Increment(ref _references); return this; }
        public void Dispose()
        {
            if (Interlocked.Decrement(ref _references) != 0) return;
            if (_pool == null) return;
            BufferBudget.Return(Data, _budget);
            _budget = null;
            Data = null;
            _pool.Return(this);
        }

        public byte[] Data { get; private set; }
        public int Length { get; private set; }
        public uint Sequence { get; private set; }
        internal bool HasTrailer { get; private set; }

        internal void PrepareTrailer(ulong token)
        {
            if (Data.Length - Length < sizeof(ulong)) return;
            V2Headers.WriteUInt64(Data, Length, token);
            HasTrailer = true;
        }

        /// <summary>
        /// Время первой отправки (для RTT-измерения)
        /// </summary>
        public long FirstSentMs { get; private set; }

        /// <summary>
        /// Время последней отправки (для RTO)
        /// </summary>
        public long SentMs;

        /// <summary>
        /// Число ретрансмиссий
        /// </summary>
        public int Attempts;

        private bool _retransmittedOnNack;

        public double RttSample(long nowMs) =>
            Attempts == 0 && !_retransmittedOnNack ? nowMs - FirstSentMs : -1;

        public bool TryRetransmitOnNack(long nowMs, double rttMs)
        {
            if ((Attempts > 0 || _retransmittedOnNack) && nowMs - SentMs < Math.Max(1, rttMs))
                return false;
            _retransmittedOnNack = true;
            SentMs = nowMs;
            return true;
        }

        public PendingPacket(byte[] data, int length, uint seq, long sentMs) =>
            Initialize(data, length, seq, sentMs);

        private void Initialize(byte[] data, int length, uint seq, long sentMs)
        {
            _references = 1;
            _retransmittedOnNack = false;
            HasTrailer = false;
            Data = data;
            Length = length;
            Sequence = seq;
            FirstSentMs = sentMs;
            SentMs = sentMs;
            Attempts = 0;
        }
    }

    /// <summary>
    /// Сборщик фрагментов одного сообщения (с отслеживанием доставленных фрагментов)
    /// </summary>
    internal sealed class FragmentAssembly : IDisposable
    {
        private PacketBuffer _buffer;
        private readonly bool[] _received;
        private readonly int _stride;
        private int _receivedCount, _length;
        public readonly int TotalCount;
        public readonly long CreatedMs;
        public bool IsComplete => _receivedCount == TotalCount;
        public readonly bool Reliable;
        public readonly long Reservation;

        public FragmentAssembly(int count, long createdMs, bool reliable, long reservation, int stride,
            int capacity, BufferBudget buffers)
        {
            Reliable = reliable;
            Reservation = reservation;
            TotalCount = count;
            _stride = stride;
            _received = new bool[count];
            CreatedMs = createdMs;
            _buffer = new PacketBuffer(capacity, buffers);
        }

        public bool AddFragment(int index, byte[] data, int offset, int length)
        {
            if (index >= TotalCount || _received[index]) return false;
            int start = checked(index * _stride);
            Buffer.BlockCopy(data, offset, _buffer.Bytes, start, length);
            if (index == TotalCount - 1) _length = checked(start + length);
            _received[index] = true;
            ++_receivedCount;
            return true;
        }

        public void RemoveFragment(int index)
        {
            if (index >= TotalCount || !_received[index]) return;
            _received[index] = false;
            --_receivedCount;
        }

        public INGCArray BuildMessage()
        {
            _buffer.SetLength(_length);
            return _buffer;
        }

        public void Transfer() => _buffer = null;
        public void Dispose() => _buffer?.Dispose();
    }

    #endregion
}
