using System.Threading.Tasks;
using System.Net.Sockets;
using System.Threading;
using EMI.MyException;

namespace EMI.Network.NetTCPV3
{
    public class NetTCPV3Server : INetworkServer
    {

        private TcpListener TcpListener;

        public async Task<INetworkClient> AcceptClient(CancellationToken token)
        {
            try
            {
                var tcp = await TcpListener.AcceptTcpClientAsync().ConfigureAwait(false);
                return new NetTCPV3Client(this, tcp);
            }
            catch
            {
                return null;
            }
        }

        public void StartServer(string address)
        {
            lock (this)
            {
                if (TcpListener != null)
                    throw new AlreadyException();
                var listener = new TcpListener(Utilities.ParseIPAddress(address));
                try { listener.Start(); }
                catch { listener.Stop(); throw; }
                TcpListener = listener;
            }
        }

        public void StopServer()
        {
            lock (this)
            {
                TcpListener.Stop();
                TcpListener = null;
            }
        }
    }
}