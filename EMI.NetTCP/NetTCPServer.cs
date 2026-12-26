using EMI.Network;
using System.Threading.Tasks;
using System.Net.Sockets;
using System.Threading;
using EMI.MyException;

namespace EMI.NetTCP
{
    public class NetTCPServer : INetworkServer
    {

        private TcpListener? TcpListener;

        public async Task<INetworkClient> AcceptClient(CancellationToken token)
        {
            var listener = TcpListener ?? throw new System.InvalidOperationException("Listener is not running");
            var tcp = await listener.AcceptTcpClientAsync(token).ConfigureAwait(false);
            try { return new NetTCPClient(tcp); }
            catch { tcp.Dispose(); throw; }
        }

        public void StartServer(string address)
        {
            lock (this)
            {
                if (TcpListener != null)
                    throw new AlreadyException();
                var endpoint = SocketEndpoint.ParseListen(address, out bool dualMode);
                var listener = new TcpListener(endpoint);
                try
                {
                    SocketEndpoint.PrepareListen(listener.Server, dualMode);
                    listener.Start();
                }
                catch { listener.Stop(); throw; }
                TcpListener = listener;
            }
        }

        public void StopServer()
        {
            lock (this)
            {
                TcpListener?.Stop();
                TcpListener = null;
            }
        }
    }
}