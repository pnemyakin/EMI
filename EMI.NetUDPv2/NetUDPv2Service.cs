using EMI.Network;
using System;

namespace EMI.NetUDPv2
{
    /// <summary>
    /// Сервис UDP v2 транспорта — фабрика клиентов и серверов.
    /// Использование:
    /// <code>
    /// var server = new Server(NetUDPv2Service.Service);
    /// var client = new Client(NetUDPv2Service.Service);
    /// </code>
    /// </summary>
    public class NetUDPv2Service : INetworkService
    {
        /// <summary>
        /// Статический экземпляр сервиса
        /// </summary>
        public static readonly NetUDPv2Service Service = new NetUDPv2Service();

        /// <summary>Idle timeout for both endpoints created by this service.</summary>
        public TimeSpan ConnectionTimeout { get; set; } = TimeSpan.FromMilliseconds(V2Constants.ConnectionTimeoutMs);

        public INetworkClient GetNewClient()
        {
            return new NetUDPv2Client { ConnectionTimeout = ConnectionTimeout };
        }

        public INetworkServer GetNewServer()
        {
            return new NetUDPv2Server { ConnectionTimeout = ConnectionTimeout };
        }
    }
}
