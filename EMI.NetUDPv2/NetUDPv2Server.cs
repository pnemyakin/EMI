using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using EMI.MyException;
using EMI.Network;

namespace EMI.NetUDPv2
{
    /// <summary>
    /// UDP v2 сервер — принимает подключения и маршрутизирует входящие дейтаграммы по клиентам.
    /// Единый серверный сокет для всех клиентов (multiplexing by remote endpoint).
    /// </summary>
    public class NetUDPv2Server : INetworkServer
    {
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
        /// Устанавливать ДО StartServer(). Обе стороны должны использовать одинаковый MTU.
        /// </summary>
        public int MTU { get; set; } = V2Constants.DefaultMTU;

        /// <summary>
        /// Подключённые клиенты по адресу
        /// </summary>
        internal readonly Dictionary<IPEndPoint, NetUDPv2Client> Clients = new Dictionary<IPEndPoint, NetUDPv2Client>();
        private readonly object _clientsLock = new object();

        /// <summary>
        /// Очередь новых подключений
        /// </summary>
        private Channel<NetUDPv2Client> _acceptedClients;

        public void StartServer(string address)
        {
            lock (this)
            {
                if (_socket != null)
                    throw new AlreadyException();

                var endpoint = SocketEndpoint.ParseListen(address, out bool dualMode);
                var socket = new UdpClient(endpoint.AddressFamily);
                try
                {
                    if (dualMode)
                        socket.Client.DualMode = true;
                    socket.Client.Bind(endpoint);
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
                    _acceptedClients = Channel.CreateBounded<NetUDPv2Client>(128);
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
                List<NetUDPv2Client> clients;
                lock (_clientsLock)
                {
                    clients = new List<NetUDPv2Client>(Clients.Values);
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
        internal void SendTo(byte[] data, int length, IPEndPoint endPoint)
        {
            try
            {
                _socket?.Send(data, length, endPoint);
            }
            catch { }
        }

        /// <summary>
        /// Удалить клиента из списка
        /// </summary>
        internal void RemoveClient(NetUDPv2Client client, IPEndPoint endPoint)
        {
            lock (_clientsLock)
            {
                if (Clients.TryGetValue(endPoint, out var existing) && existing == client)
                {
                    Clients.Remove(endPoint);
                    if (_sessionsByAddress.TryGetValue(endPoint.Address, out int count))
                    {
                        if (count <= 1) _sessionsByAddress.Remove(endPoint.Address);
                        else _sessionsByAddress[endPoint.Address] = count - 1;
                    }
                }
            }
        }

        private async Task ReceiveLoop(UdpClient socket, CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                UdpReceiveResult result;
                try
                {
                    result = await socket.ReceiveAsync().ConfigureAwait(false);
                }
                catch (ObjectDisposedException)
                {
                    break; // сокет закрыт — выходим
                }
                catch (SocketException)
                {
                    continue; // WSAECONNRESET и прочие — пропускаем, не ломаем loop
                }
                catch
                {
                    continue;
                }

                if (result.Buffer == null || result.Buffer.Length < 1)
                    continue;

                var type = (V2PacketType)result.Buffer[0];

                if (type == V2PacketType.ConnectionRequest || type == V2PacketType.ConnectionConfirm)
                {
                    lock (this)
                    {
                        if (token.IsCancellationRequested) return;
                        HandleConnectionRequest(result.RemoteEndPoint, result.Buffer, result.Buffer.Length);
                    }
                }
                else
                {
                    NetUDPv2Client client = null;
                    lock (_clientsLock)
                    {
                        Clients.TryGetValue(result.RemoteEndPoint, out client);
                    }

                    try
                    {
                        client?.ProcessIncomingDatagram(result.Buffer, result.Buffer.Length);
                    }
                    catch (Exception) { client?.Disconnect("Invalid UDP datagram"); }
                }
            }
        }

        private void HandleConnectionRequest(IPEndPoint remoteEP, byte[] data, int length)
        {
            if (length != V2Headers.HelloSize) return;
            V2Headers.ReadConnectionRequest(data, 0, out ushort version, out ulong nonce);
            if (version != V2Constants.ProtocolVersion) return;
            long epoch = DateTimeOffset.UtcNow.ToUnixTimeSeconds() / 30;
            ulong cookie = Cookie(remoteEP, nonce, epoch);
            var reply = new byte[V2Headers.ReplySize];
            V2Headers.WriteConnectionAccept(reply, 0, nonce);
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
                    if (!Clients.TryGetValue(remoteEP, out var client))
                    {
                        if (Clients.Count >= MaxClients) return;
                        _sessionsByAddress.TryGetValue(remoteEP.Address, out int perAddress);
                        if (MaxClientsPerAddress > 0 && perAddress >= MaxClientsPerAddress) return;
                        client = new NetUDPv2Client(this, remoteEP, MTU, nonce, V2Headers.RandomToken());
                        Clients.Add(remoteEP, client);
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
            SendTo(reply, reply.Length, remoteEP);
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
