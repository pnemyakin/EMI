using EMI.Network;

namespace EMI.NetTCP
{
    public class NetTCPService : INetworkService
    {
        public readonly static NetTCPService Service = new NetTCPService();

        public INetworkClient GetNewClient()
        {
            return new NetTCPClient();
        }

        public INetworkServer GetNewServer()
        {
            return new NetTCPServer();
        }
    }
}
