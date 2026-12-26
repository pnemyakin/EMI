using EMI.Network;
using System;

namespace EMI.NetUDP
{
    /// <summary>
    /// Сервис UDP v2 транспорта — фабрика клиентов и серверов.
    /// Использование:
    /// <code>
    /// var server = new Server(NetUDPService.Service);
    /// var client = new Client(NetUDPService.Service);
    /// </code>
    /// </summary>
    public class NetUDPService : INetworkService
    {
        /// <summary>
        /// Статический экземпляр сервиса
        /// </summary>
        public static readonly NetUDPService Service = new NetUDPService();

        /// <summary>Idle timeout for both endpoints created by this service.</summary>
        public TimeSpan ConnectionTimeout { get; set; } = TimeSpan.FromMilliseconds(V2Constants.ConnectionTimeoutMs);

        public DatagramOptions Datagrams { get; set; } = new();

        public INetworkClient GetNewClient()
        {
            var client = new NetUDPClient { ConnectionTimeout = ConnectionTimeout };
            client.Configure(Datagrams);
            return client;
        }

        public INetworkServer GetNewServer()
        {
            return new NetUDPServer { ConnectionTimeout = ConnectionTimeout, Datagrams = Datagrams };
        }
    }
}
