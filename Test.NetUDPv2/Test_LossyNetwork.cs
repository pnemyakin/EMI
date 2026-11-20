using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using EMI;
using EMI.Indicators;
using EMI.NetUDPv2;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.NetUDPv2
{
    /// <summary>
    /// Тесты в условиях реальной сети: потери и дубли датаграмм через UDP-прокси.
    /// Localhost без прокси такие ошибки не ловит.
    /// </summary>
    [TestClass]
    public class Test_LossyNetwork
    {
        private static int _port = 41700;
        private static int NextPort() => Interlocked.Add(ref _port, 2);

        /// <summary>UDP-прокси клиент ⇄ сервер с управляемыми потерями и дублями.</summary>
        private sealed class LossyProxy : IDisposable
        {
            private readonly UdpClient _front;
            private readonly UdpClient _back;
            private readonly Random _random = new Random(7);
            private volatile IPEndPoint _client;
            /// <summary>Вероятность потери датаграммы длиннее <see cref="MinLossSize"/> (в обе стороны).</summary>
            public volatile float Loss;
            /// <summary>Дублировать каждую датаграмму клиент → сервер.</summary>
            public volatile bool DuplicateToServer;
            public int MinLossSize = 200;
            public int Duplicated;

            public LossyProxy(int proxyPort, int serverPort)
            {
                _front = new UdpClient(new IPEndPoint(IPAddress.Loopback, proxyPort));
                _back = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
                _back.Connect(IPAddress.Loopback, serverPort);
                DisableConnReset(_front);
                DisableConnReset(_back);
                _ = Task.Run(ClientToServer);
                _ = Task.Run(ServerToClient);
            }

            private static void DisableConnReset(UdpClient socket)
            {
                if (OperatingSystem.IsWindows())
                    socket.Client.IOControl(unchecked((int)0x9800000C), new byte[] { 0 }, null);
            }

            private bool Drop(int length)
            {
                if (length <= MinLossSize || Loss <= 0) return false;
                lock (_random) return _random.NextDouble() < Loss;
            }

            private async Task ClientToServer()
            {
                try
                {
                    while (true)
                    {
                        var r = await _front.ReceiveAsync();
                        _client = r.RemoteEndPoint;
                        if (Drop(r.Buffer.Length)) continue;
                        await _back.SendAsync(r.Buffer, r.Buffer.Length);
                        if (DuplicateToServer)
                        {
                            Interlocked.Increment(ref Duplicated);
                            await _back.SendAsync(r.Buffer, r.Buffer.Length);
                        }
                    }
                }
                catch (ObjectDisposedException) { }
                catch (SocketException) { }
            }

            private async Task ServerToClient()
            {
                try
                {
                    while (true)
                    {
                        var r = await _back.ReceiveAsync();
                        var client = _client;
                        if (client == null || Drop(r.Buffer.Length)) continue;
                        await _front.SendAsync(r.Buffer, r.Buffer.Length, client);
                    }
                }
                catch (ObjectDisposedException) { }
                catch (SocketException) { }
            }

            public void Dispose()
            {
                _front.Dispose();
                _back.Dispose();
            }
        }

        private static async Task<(Server server, Client client, Client peer, LossyProxy proxy)> Setup(bool encryption)
        {
            int serverPort = NextPort();
            int proxyPort = serverPort + 1;
            var server = new Server(NetUDPv2Service.Service) { UseEncryption = encryption };
            server.Start($"127.0.0.1#{serverPort}");
            var proxy = new LossyProxy(proxyPort, serverPort);
            // Без случайного отбрасывания Fast при перегрузке: тесты проверяют именно потери сети.
            var client = new Client(NetUDPv2Service.Service) { UseEncryption = encryption, RandomDrop = EMI.Network.RandomDropType.Nothing };
            using var cts = new CancellationTokenSource(10000);
            var accept = server.Accept();
            Assert.IsTrue(await client.Connect($"127.0.0.1#{proxyPort}", cts.Token));
            var peer = await accept.WaitAsync(cts.Token);
            return (server, client, peer, proxy);
        }

        private static async Task WaitFor(Func<bool> condition, int timeoutMs)
        {
            var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
            while (!condition() && DateTime.UtcNow < deadline) await Task.Delay(20);
        }

        [TestMethod]
        [Timeout(60000)]
        public async Task UnreliableFragments_UnderLoss_KeepConnection()
        {
            var (server, client, peer, proxy) = await Setup(false);
            try
            {
                string reason = null;
                peer.Disconnected += r => reason = r;
                int received = 0;
                var indicator = new Indicator.Func<byte[]>("LossySnapshot");
                server.RPC.RegisterMethod<byte[]>(_ => Interlocked.Increment(ref received), indicator);

                // 15% потерь, 4 КБ (несколько фрагментов): незавершённых сборок намного больше лимита в 64.
                proxy.Loss = 0.15f;
                var payload = new byte[4000];
                for (int i = 0; i < 600; i++)
                {
                    await indicator.RCall(payload, client, RCType.Fast);
                    await Task.Delay(2);
                }
                await Task.Delay(500);

                Assert.IsTrue(peer.IsConnect, "Server side disconnected: " + reason);
                Assert.IsTrue(received > 150, $"Too few snapshots delivered: {received}");
            }
            finally
            {
                client.Disconnect();
                server.Stop();
                proxy.Dispose();
            }
        }

        [TestMethod]
        [Timeout(60000)]
        public async Task ReliableFragments_UnderLoss_AllDelivered()
        {
            var (server, client, peer, proxy) = await Setup(false);
            try
            {
                int received = 0;
                var indicator = new Indicator.Func<byte[]>("LossyReliable");
                server.RPC.RegisterMethod<byte[]>(b =>
                {
                    if (b.Length == 20000) Interlocked.Increment(ref received);
                }, indicator);

                proxy.Loss = 0.1f;
                var payload = new byte[20000];
                for (int i = 0; i < 100; i++)
                    await indicator.RCall(payload, client, RCType.Guaranteed);

                await WaitFor(() => Volatile.Read(ref received) == 100, 40000);
                Assert.AreEqual(100, Volatile.Read(ref received));
                Assert.IsTrue(peer.IsConnect);
            }
            finally
            {
                client.Disconnect();
                server.Stop();
                proxy.Dispose();
            }
        }

        [TestMethod]
        [Timeout(60000)]
        public async Task Encrypted_DuplicatedDatagrams_KeepConnectionAndDeliverOnce()
        {
            var (server, client, peer, proxy) = await Setup(true);
            try
            {
                string reason = null;
                peer.Disconnected += r => reason = r;
                int received = 0;
                var indicator = new Indicator.Func<int>("DupMove");
                server.RPC.RegisterMethod<int>(_ => Interlocked.Increment(ref received), indicator);

                proxy.DuplicateToServer = true;
                for (int i = 0; i < 50; i++)
                {
                    await indicator.RCall(i, client, RCType.Fast);
                    await indicator.RCall(i, client, RCType.Guaranteed);
                    await Task.Delay(5);
                }
                await WaitFor(() => Volatile.Read(ref received) >= 100, 10000);
                await Task.Delay(300);

                Assert.IsTrue(proxy.Duplicated > 0);
                Assert.IsTrue(peer.IsConnect, "Server side disconnected: " + reason);
                Assert.AreEqual(100, Volatile.Read(ref received), "Every call must be delivered exactly once");
            }
            finally
            {
                client.Disconnect();
                server.Stop();
                proxy.Dispose();
            }
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task Encrypted_CallAfterDisconnect_IsSilent()
        {
            var (server, client, _, proxy) = await Setup(true);
            try
            {
                var indicator = new Indicator.Func<int>("AfterDisconnect");
                client.Disconnect("bye");
                await indicator.RCall(1, client, RCType.Fast);
                await indicator.RCall(2, client, RCType.Guaranteed);
            }
            finally
            {
                server.Stop();
                proxy.Dispose();
            }
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task PerAddressSessionLimit_RejectsExtraSessions()
        {
            string address = $"127.0.0.1#{NextPort()}";
            var server = (NetUDPv2Server)NetUDPv2Service.Service.GetNewServer();
            server.MaxClientsPerAddress = 3;
            server.StartServer(address);
            var clients = new EMI.Network.INetworkClient[4];
            try
            {
                for (int i = 0; i < 3; i++)
                {
                    clients[i] = NetUDPv2Service.Service.GetNewClient();
                    using var cts = new CancellationTokenSource(5000);
                    Assert.IsTrue(await clients[i].Connect(address, cts.Token), $"Session {i} must connect");
                }

                clients[3] = NetUDPv2Service.Service.GetNewClient();
                bool extra;
                using (var cts = new CancellationTokenSource(2000))
                {
                    try { extra = await clients[3].Connect(address, cts.Token); }
                    catch (OperationCanceledException) { extra = false; }
                }
                Assert.IsFalse(extra, "Fourth session from the same address must be rejected");

                // Освободившийся слот снова доступен.
                clients[0].Disconnect("free slot");
                await Task.Delay(200);
                clients[0] = NetUDPv2Service.Service.GetNewClient();
                using (var cts = new CancellationTokenSource(5000))
                    Assert.IsTrue(await clients[0].Connect(address, cts.Token));
            }
            finally
            {
                foreach (var c in clients) try { c?.Disconnect("test"); } catch { }
                server.StopServer();
            }
        }
    }
}
