using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using EMI.MyException;
using EMI.Network;

namespace EMI.NetUDP
{
    /// <summary>
    /// UDP v2 сервер — принимает подключения и маршрутизирует входящие дейтаграммы по клиентам.
    /// Единый серверный сокет для всех клиентов (multiplexing by remote endpoint).
    /// </summary>
    public class NetUDPServer : INetworkServer, IBufferedListener
    {
        private Func<BufferBudget> _createBudget;
        private int _handshakeLimit;
        void IBufferedListener.ConfigureIncoming(Func<BufferBudget> createBudget, int handshakeLimit) =>
            (_createBudget, _handshakeLimit) = (createBudget, handshakeLimit);
        private UdpClient _socket;
        private readonly byte[] _cookieKey = new byte[32];
        public TimeSpan ConnectionTimeout { get; set; } = TimeSpan.FromMilliseconds(V2Constants.ConnectionTimeoutMs);
        public int MaxClients { get; set; } = 1024;
        /// <summary>
        /// Максимум UDP-сессий с одного IP-адреса (разные порты одной машины). Без этого одна машина
        /// может занять все <see cref="MaxClients"/>. Учтите NAT. 0 = без ограничения.
        /// </summary>
        public int MaxClientsPerAddress { get; set; } = 32;
        private readonly Dictionary<IPAddress, int> _sessionsByAddress = new Dictionary<IPAddress, int>();
        private CancellationTokenSource _cts;

        /// <summary>
        /// MTU для всех клиентов этого сервера.
        /// Устанавливать до StartServer(). Задаёт ручной предел в обоих направлениях.
        /// </summary>
        public DatagramOptions Datagrams { get; set; } = new();
        public int MTU
        {
            get => Datagrams.SendLimit;
            set => Datagrams = new(DatagramMode.Manual, value, value);
        }

        /// <summary>
        /// Подключённые клиенты по адресу
        /// </summary>
        // Keys are stable, serialized peer addresses. Never store the socket's receive buffer.
        internal readonly Dictionary<SocketAddress, NetUDPClient> Clients = new();
        private readonly object _clientsLock = new object();

        /// <summary>
        /// Очередь новых подключений
        /// </summary>
        private Channel<NetUDPClient> _acceptedClients;

        public void StartServer(string address)
        {
            lock (this)
            {
                if (_socket != null)
                    throw new AlreadyException();

                Datagrams.Validate();
                var endpoint = SocketEndpoint.ParseListen(address, out bool dualMode);
                var socket = new UdpClient(endpoint.AddressFamily);
                try
                {
                    SocketEndpoint.PrepareListen(socket.Client, dualMode);
                    socket.Client.Bind(endpoint);
                    if (endpoint.AddressFamily == AddressFamily.InterNetwork) socket.Client.DontFragment = true;
                    socket.Client.ReceiveBufferSize = V2Constants.SocketBufferSize;
                    socket.Client.SendBufferSize = V2Constants.SocketBufferSize;

                    // Windows: отключаем SIO_UDP_CONNRESET — иначе ICMP "Port Unreachable"
                    // от мёртвого клиента вызывает SocketException в ReceiveAsync(),
                    // что убивает весь серверный receive loop.
                    if (System.Runtime.InteropServices.RuntimeInformation.IsOSPlatform(
                        System.Runtime.InteropServices.OSPlatform.Windows))
                    {
                        const uint IOC_IN = 0x80000000;
                        const uint IOC_VENDOR = 0x18000000;
                        const uint SIO_UDP_CONNRESET = IOC_IN | IOC_VENDOR | 12;
                        socket.Client.IOControl(unchecked((int)SIO_UDP_CONNRESET), new byte[] { 0 }, null);
                    }

                    RandomNumberGenerator.Fill(_cookieKey);
                    _acceptedClients = Channel.CreateBounded<NetUDPClient>(128);
                    _cts = new CancellationTokenSource();
                }
                catch
                {
                    socket.Dispose();
                    throw;
                }

                _socket = socket;
                _ = ReceiveLoop(_socket, _cts.Token);
            }
        }

        public void StopServer()
        {
            lock (this)
            {
                _cts?.Cancel();

                _acceptedClients?.Writer.TryComplete();
                List<NetUDPClient> clients;
                lock (_clientsLock)
                {
                    clients = new List<NetUDPClient>(Clients.Values);
                    Clients.Clear();
                    _sessionsByAddress.Clear();
                }
                foreach (var client in clients)
                {
                    try { client.Disconnect("Server stopped"); }
                    catch { }
                }

                try { _socket?.Close(); }
                catch { }
                _socket = null;
            }
        }

        public async Task<INetworkClient> AcceptClient(CancellationToken token)
        {
            try
            {
                return await _acceptedClients.Reader.ReadAsync(token).ConfigureAwait(false);
            }
            catch
            {
                return null;
            }
        }

        /// <summary>
        /// Отправить дейтаграмму через серверный сокет
        /// </summary>
        internal void SendTo(byte[] data, int length, SocketAddress endPoint)
        {
            var socket = _socket ?? throw new ObjectDisposedException(nameof(NetUDPServer));
            socket.Client.SendTo(data.AsSpan(0, length), SocketFlags.None, endPoint);
        }

        /// <summary>
        /// Удалить клиента из списка
        /// </summary>
        internal void RemoveClient(NetUDPClient client, SocketAddress peer, IPAddress ip)
        {
            lock (_clientsLock)
            {
                if (Clients.TryGetValue(peer, out var existing) && existing == client)
                {
                    Clients.Remove(peer);
                    if (_sessionsByAddress.TryGetValue(ip, out int count))
                    {
                        if (count <= 1) _sessionsByAddress.Remove(ip);
                        else _sessionsByAddress[ip] = count - 1;
                    }
                }
            }
        }

        internal bool TryGetClient(SocketAddress address, out NetUDPClient client)
        {
            lock (_clientsLock) return Clients.TryGetValue(address, out client);
        }

        private async Task ReceiveLoop(UdpClient socket, CancellationToken token)
        {
            var raw = socket.Client;
            var endpoint = (IPEndPoint)raw.LocalEndPoint;
            var address = endpoint.Serialize();
            SocketAddress previous = null;
            var buffer = new byte[ushort.MaxValue + 1];

            int length = 0;
            while (!token.IsCancellationRequested)
            {
                var next = Drain(length);
                try { length = await next.ConfigureAwait(false); }
                catch (ObjectDisposedException) { return; }
                catch (OperationCanceledException) when (token.IsCancellationRequested) { return; }
                catch (SocketException) { length = 0; }
            }

            // Keep the busy, synchronous receive loop out of the async state machine.
            // The first tier switch can otherwise stall every peer on this socket.
            [MethodImpl(MethodImplOptions.AggressiveOptimization)]
            ValueTask<int> Drain(int received)
            {
                while (true)
                {
                    if (received > 0) Route(received);
                    if (token.IsCancellationRequested) return default;
                    ValueTask<int> next;
                    try { next = raw.ReceiveFromAsync(buffer.AsMemory(), SocketFlags.None, address, token); }
                    catch (Exception ex) { return ValueTask.FromException<int>(ex); }
                    if (!next.IsCompletedSuccessfully) return next;
                    received = next.Result;
                }
            }

            void Route(int length)
            {
                var type = (V2PacketType)buffer[0];
                bool handshake = type is V2PacketType.ConnectionRequest or V2PacketType.ConnectionConfirm;
                if (handshake || !TryGetClient(address, out var client))
                {
                    if (!address.Equals(previous))
                    {
                        endpoint = (IPEndPoint)endpoint.Create(address);
                        previous = endpoint.Serialize();
                    }
                    if (handshake)
                    {
                        lock (this)
                        {
                            if (token.IsCancellationRequested) return;
                            try { HandleConnectionRequest(endpoint, previous, buffer, length); }
                            catch (SocketException) { /* Connection setup is retried by the peer. */ }
                        }
                        return;
                    }
                    // Native addresses can contain padding or flow information not present in an IPEndPoint.
                    if (address.Equals(previous) || !TryGetClient(previous, out client)) return;
                }

                try { client.ProcessIncomingDatagram(buffer, length); }
                catch (Exception ex) { client.ReceiveFailed(ex); }
            }
        }

        private void HandleConnectionRequest(IPEndPoint remoteEP, SocketAddress peer, byte[] data, int length)
        {
            if (length != V2Headers.HelloSize) return;
            V2Headers.ReadConnectionRequest(data, 0, out ushort version, out ulong nonce);
            if (version != V2Constants.ProtocolVersion) return;
            var remote = DatagramOptions.Read(data, length);
            if (remote.SendLimit is < V2Constants.MinMTU or > V2Constants.MaxMTU ||
                remote.ReceiveLimit is < V2Constants.MinMTU or > V2Constants.MaxMTU) return;
            long epoch = DateTimeOffset.UtcNow.ToUnixTimeSeconds() / 30;
            ulong cookie = Cookie(remoteEP, nonce, epoch);
            var reply = new byte[V2Headers.ReplySize];
            V2Headers.WriteConnectionAccept(reply, 0, nonce);
            Datagrams.Write(reply);
            if (data[0] == (byte)V2PacketType.ConnectionRequest)
            {
                reply[0] = (byte)V2PacketType.ConnectionChallenge;
                V2Headers.WriteUInt64(reply, V2Headers.ConnectionAcceptSize, cookie);
            }
            else
            {
                ulong proof = V2Headers.ReadUInt64(data, V2Headers.ConnectionRequestSize);
                if (proof != cookie && proof != Cookie(remoteEP, nonce, epoch - 1)) return;
                lock (_clientsLock)
                {
                    if (!Clients.TryGetValue(peer, out var client))
                    {
                        if (Clients.Count >= MaxClients) return;
                        _sessionsByAddress.TryGetValue(remoteEP.Address, out int perAddress);
                        if (MaxClientsPerAddress > 0 && perAddress >= MaxClientsPerAddress) return;
                        client = new NetUDPClient(this, remoteEP, peer, remote, nonce, V2Headers.RandomToken());
                        if (_createBudget != null)
                        {
                            client.MaxPacketSize = _handshakeLimit;
                            ((ITransportFeatures)client).UseBufferBudget(_createBudget());
                        }
                        Clients.Add(peer, client);
                        _sessionsByAddress[remoteEP.Address] = perAddress + 1;
                        if (!_acceptedClients.Writer.TryWrite(client))
                        {
                            client.Disconnect("Server busy");
                            return;
                        }
                    }
                    if (client.ConnectionNonce != nonce) return;
                    V2Headers.WriteUInt64(reply, V2Headers.ConnectionAcceptSize, client.SessionToken);
                }
            }
            SendTo(reply, reply.Length, peer);
        }

        private ulong Cookie(IPEndPoint endpoint, ulong nonce, long epoch)
        {
            var address = endpoint.Address.GetAddressBytes();
            var message = new byte[address.Length + 18];
            address.CopyTo(message, 0);
            V2Headers.WriteUInt16(message, address.Length, (ushort)endpoint.Port);
            V2Headers.WriteUInt64(message, address.Length + 2, nonce);
            V2Headers.WriteUInt64(message, address.Length + 10, (ulong)epoch);
            using var hmac = new HMACSHA256(_cookieKey);
            return V2Headers.ReadUInt64(hmac.ComputeHash(message), 0);
        }
    }
}
