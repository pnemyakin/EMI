using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using EMI;
using EMI.NetUDP;
using EMI.Network;
using EMI.NetStream;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.NetUDP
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
            private volatile IPEndPoint? _client;
            public int CutAfter;
            public int MaxDatagram = 65507;
            public int LargeDrops, Parts, Probes, Fragments;
            public bool LoseFirstProbe;
            public int LoseSingleReliable, Dropped;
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
                        if (r.Buffer[0] == (byte)V2PacketType.ReliableData &&
                            Interlocked.Exchange(ref LoseSingleReliable, 0) != 0)
                        {
                            Interlocked.Increment(ref Dropped);
                            continue;
                        }
                        if (r.Buffer[0] == (byte)V2PacketType.ReliableFragment) ++Fragments;
                        if (r.Buffer[0] == (byte)V2PacketType.SizeProbe && ++Probes == 1 && LoseFirstProbe) continue;
                        if (r.Buffer[0] == (byte)V2PacketType.ReliablePart) ++Parts;
                        if (CutAfter > 0 && Fragments >= CutAfter && r.Buffer.Length > MaxDatagram)
                        { ++LargeDrops; continue; }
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

        private sealed class ObservedUdp(DatagramOptions limits) : INetworkService
        {
            private readonly NetUDPService _service = new() { Datagrams = limits };
            public NetUDPClient Transport = null!;
            public INetworkClient GetNewClient() => Transport = (NetUDPClient)_service.GetNewClient();
            public INetworkServer GetNewServer() => _service.GetNewServer();
        }

        [TestMethod, Timeout(12000)]
        public async Task PathCheckOnParkedConnectionWithoutGameTraffic()
        {
            using var timeout = new CancellationTokenSource(9000);
            int port = NextPort();
            var options = new NetworkOptions { PingMode = PingMode.Off };
            var service = new ObservedUdp(new());
            await using var server = new Server(NetUDPService.Service, options: options);
            server.Start($"127.0.0.1#{port}");
            using var proxy = new LossyProxy(port + 1, port);
            await using var guest = new Client(service, options: options);
            Assert.IsTrue(await guest.Connect($"127.0.0.1#{port + 1}", timeout.Token));
            await server.Accept(timeout.Token);
            await WaitFor(() => service.Transport.MTU == 1400, 3500);
            await Task.Delay(350, timeout.Token);
            int previous = Volatile.Read(ref proxy.Probes);
            guest.RecheckPath();
            await WaitFor(() => Volatile.Read(ref proxy.Probes) > previous, 1500);
            Assert.IsTrue(Volatile.Read(ref proxy.Probes) > previous);
            Assert.AreEqual(1400, service.Transport.MTU);
        }

        [DataTestMethod, Timeout(35000)]
        [DataRow(DatagramMode.Automatic, DatagramMode.Automatic)]
        [DataRow(DatagramMode.Manual, DatagramMode.Manual)]
        [DataRow(DatagramMode.Automatic, DatagramMode.Manual)]
        [DataRow(DatagramMode.Manual, DatagramMode.Automatic)]
        public async Task IndependentDatagramsForTwoPlayersAndDuplexFiles(DatagramMode mode, DatagramMode hostMode)
        {
            using var timeout = new CancellationTokenSource(28000);
            var token = timeout.Token;
            int port = NextPort();
            var options = new NetworkOptions { PingMode = PingMode.Off };
            var config = new NetworkConfigurationBuilder().AddModule(EMI.Generated.Test_NetUDPContracts.Instance)
                .AddModule(StreamContracts.Instance).Build();
            var host = new NetUDPService { Datagrams = new(hostMode, 1300, 1500) };
            await using var server = new Server(host, config, options);
            server.Start($"127.0.0.1#{port}");
            using var proxy = new LossyProxy(port + 1, port);
            var left = new ObservedUdp(new(mode, 1400, 1100));
            var right = new ObservedUdp(new(DatagramMode.Manual, 1150, 1000));
            await using var a = new Client(left, config, options);
            await using var b = new Client(right, config, options);
            Assert.IsTrue(await a.Connect($"127.0.0.1#{port + 1}", token));
            var first = await server.Accept(token);
            Assert.IsTrue(await b.Connect($"127.0.0.1#{port}", token));
            var second = await server.Accept(token);
            await WaitFor(() => left.Transport.MTU == 1400, 3500);
            Assert.AreEqual(1400, left.Transport.MTU);
            Assert.AreEqual(1100, left.Transport.ReceiveCeiling);
            Assert.AreEqual(1150, right.Transport.MTU);
            Assert.AreEqual(1000, right.Transport.ReceiveCeiling);
            if (mode == DatagramMode.Automatic)
            {
                proxy.MaxDatagram = 1050;
                proxy.CutAfter = 9;
            }

            async Task Duplex(Client guest, Client peer, int seed)
            {
                var outbound = new byte[256 * 1024 + seed];
                var inbound = new byte[224 * 1024 + seed];
                new Random(seed).NextBytes(outbound);
                new Random(seed + 1).NextBytes(inbound);
                using var send = new FilesHost(guest, 0, _ => new MemoryStream(outbound, false));
                using var receive = new FilesHost(peer, 0, _ => new MemoryStream(inbound, false));
                using var fromHost = new MemoryStream();
                using var fromGuest = new MemoryStream();
                using var local = IUdpTestRpc.Bind(guest, new UdpReceiver());
                using var remote = IUdpTestRpc.Bind(peer, new UdpReceiver());
                var uploads = FileDownloader.Download(peer, send.Address, "up", fromGuest, cancellationToken: token);
                var downloads = FileDownloader.Download(guest, receive.Address, "down", fromHost, cancellationToken: token);
                Assert.AreEqual("request", await IUdpTestRpc.Remote(guest).Echo("request", token));
                Assert.AreEqual("callback", await IUdpTestRpc.Remote(peer).Echo("callback", token));
                Assert.IsTrue(await uploads && await downloads);
                Assert.IsTrue(outbound.AsSpan().SequenceEqual(fromGuest.ToArray()));
                Assert.IsTrue(inbound.AsSpan().SequenceEqual(fromHost.ToArray()));
            }

            await Task.WhenAll(Duplex(a, first, 17), Duplex(b, second, 45));
            Assert.AreEqual(1150, right.Transport.MTU);
            Assert.AreEqual(1000, right.Transport.ReceiveCeiling);
            if (mode == DatagramMode.Automatic)
            {
                Assert.IsTrue(proxy.LargeDrops > 0 && proxy.Parts > 0);
                Assert.IsTrue(left.Transport.MTU <= 1050);
                proxy.MaxDatagram = 1400;
                a.RecheckPath();
                await WaitFor(() => left.Transport.MTU == 1400, 4000);
                Assert.AreEqual(1400, left.Transport.MTU);
            }
            else Assert.AreEqual(0, proxy.Probes);
            Assert.IsTrue(first.IsConnect && second.IsConnect);
        }

        [TestMethod, Timeout(15000)]
        public async Task IdleSenderRetransmitsEvenWhenFirstPacketIsLost()
        {
            int port = NextPort();
            using var timeout = new CancellationTokenSource(10000);
            var service = new NetUDPService { Datagrams = new(DatagramMode.Manual) };
            var server = service.GetNewServer();
            server.StartServer($"127.0.0.1#{port}");
            using var proxy = new LossyProxy(port + 1, port);
            var client = service.GetNewClient();
            try
            {
                Assert.IsTrue(await client.Connect($"127.0.0.1#{port + 1}", timeout.Token));
                var peer = await server.AcceptClient(timeout.Token);
                ((ITransportFeatures)client).UseSessionKeepAlive();
                ((ITransportFeatures)peer).UseSessionKeepAlive();
                for (byte i = 0; i < 6; ++i)
                {
                    await Task.Delay(180, timeout.Token);
                    Interlocked.Exchange(ref proxy.LoseSingleReliable, 1);
                    await client.Send(new EMI.NGC.EasyArray([i]), true, timeout.Token);
                    using var received = await peer.AcceptPacket(128, timeout.Token);
                    Assert.AreEqual(1, received.Length);
                    Assert.AreEqual(i, received.Bytes[0]);
                    Assert.AreEqual(i + 1, Volatile.Read(ref proxy.Dropped));
                }
            }
            finally
            {
                client.Disconnect("test");
                server.StopServer();
            }
        }

        [DataTestMethod, Timeout(30000)]
        [DataRow(DatagramMode.Automatic, DatagramMode.Automatic)]
        [DataRow(DatagramMode.Manual, DatagramMode.Manual)]
        [DataRow(DatagramMode.Automatic, DatagramMode.Manual)]
        [DataRow(DatagramMode.Manual, DatagramMode.Automatic)]
        public async Task NegotiatedDirectionsAndPathChange(DatagramMode clientMode, DatagramMode serverMode)
        {
            int port = NextPort();
            using var timeout = new CancellationTokenSource(25000);
            var service = new NetUDPService { Datagrams = new(serverMode, 1300, 1500) };
            var server = service.GetNewServer();
            server.StartServer($"127.0.0.1#{port}");
            using var proxy = new LossyProxy(port + 1, port) { LoseFirstProbe = true };
            var client = new NetUDPClient();
            client.Configure(new(clientMode, 1400, 1100));
            try
            {
                Assert.IsTrue(await client.Connect($"127.0.0.1#{port + 1}", timeout.Token));
                var peer = (NetUDPClient)await server.AcceptClient(timeout.Token);
                Assert.AreEqual(1400, client.SendCeiling);
                Assert.AreEqual(1100, peer.SendCeiling);
                await WaitFor(() => client.MTU == 1400, 4500);
                Assert.AreEqual(1400, client.MTU);
                Assert.AreEqual(1100, peer.MTU);
                if (clientMode == DatagramMode.Automatic)
                {
                    Assert.IsTrue(proxy.Probes > 1);
                    proxy.CutAfter = 9;
                    proxy.MaxDatagram = 1050;
                }
                else Assert.AreEqual(0, proxy.Probes);
                byte[] payload = new byte[128 * 1024];
                new Random(87).NextBytes(payload);
                var packet = new EMI.NGC.EasyArray(payload);
                await client.Send(packet, true, timeout.Token);
                using var result = await peer.AcceptPacket(payload.Length, timeout.Token);
                Assert.IsTrue(result.Length == payload.Length && payload.AsSpan().SequenceEqual(result.Bytes.AsSpan(0, result.Length)));
                if (clientMode == DatagramMode.Automatic)
                {
                    Assert.IsTrue(proxy.LargeDrops > 0 && proxy.Parts > 0);
                    Assert.IsTrue(client.MTU <= 1050);
                    proxy.MaxDatagram = 1400;
                    client.RecheckPath();
                    await WaitFor(() => client.MTU == 1400, 3500);
                    Assert.AreEqual(1400, client.MTU);
                }
                await peer.Send(packet, true, timeout.Token);
                using var reverse = await client.AcceptPacket(payload.Length, timeout.Token);
                Assert.IsTrue(reverse.Length == payload.Length && payload.AsSpan().SequenceEqual(reverse.Bytes.AsSpan(0, reverse.Length)));
                Assert.AreEqual(1100, peer.MTU);
            }
            finally
            {
                client.Disconnect("test");
                server.StopServer();
            }
        }

        [DataTestMethod, Timeout(30000)]
        [DataRow(true)]
        [DataRow(false)]
        public async Task FeedbackWithoutReliableTraffic(bool pathLoss)
        {
            int port = NextPort();
            using var timeout = new CancellationTokenSource(22000);
            var service = new NetUDPService { Datagrams = new(DatagramMode.Manual) };
            var server = service.GetNewServer();
            server.StartServer($"127.0.0.1#{port}");
            using var proxy = new LossyProxy(port + 1, port);
            var client = new NetUDPClient { RandomDrop = EMI.Network.RandomDropType.Nothing };
            client.SetMTU(1400);
            try
            {
                Assert.IsTrue(await client.Connect($"127.0.0.1#{port + (pathLoss ? 1 : 0)}", timeout.Token));
                var peer = (NetUDPClient)await server.AcceptClient(timeout.Token);
                Assert.IsNull(client.Feedback);
                proxy.Loss = pathLoss ? .35f : 0;
                var packet = new EMI.NGC.EasyArray(new byte[240]);
                int total = pathLoss ? 2048 : 10000;
                for (int i = 1; i <= total; ++i)
                {
                    await client.Send(packet, false, timeout.Token);
                    if (i % 128 == 0) await Task.Delay(1);
                }
                await WaitFor(() => client.Feedback is { Acceptance: < .95f } f &&
                    (pathLoss ? f.PathLoss > .1f : f.ReceiverDrops > 0), 4000);
                var sample = client.Feedback!.Value;
                Console.WriteLine($"pathLoss={pathLoss} count={total} sample={sample}");
                if (pathLoss)
                {
                    Assert.AreEqual(0L, sample.ReceiverDrops);
                    Assert.IsTrue(sample.PathLoss > .1f);
                }
                else
                {
                    Assert.IsTrue(sample.ReceiverDrops > 0 && sample.QueuePressure > .95f);
                    client.RandomDrop = EMI.Network.RandomDropType.NoGuaranteed;
                    for (int i = 0; i < 128; ++i) await client.Send(packet, false, timeout.Token);
                    Assert.IsTrue(client.Feedback!.Value.LocalSkips > 0);
                    proxy.Loss = 0;
                    for (int i = 0; i < V2Constants.ReceiveQueueCapacity; ++i)
                    {
                        using var data = await peer.AcceptPacket(4096, timeout.Token);
                        Assert.AreEqual(240, data.Length);
                    }
                    await WaitFor(() => client.Feedback is { QueuePressure: < .5f }, 3000);
                }
                proxy.Loss = 0;
                client.RandomDrop = EMI.Network.RandomDropType.Nothing;
                for (int i = 0; i < 512; ++i)
                {
                    await client.Send(packet, false, timeout.Token);
                    if (i % 64 == 0) await Task.Delay(2);
                }
                await WaitFor(() => client.Feedback is { Acceptance: > .95f }, 3000);
                Assert.IsTrue(client.DeliveredRate > .95f);
                await WaitFor(() => client.Feedback == null, 4000);
                Assert.IsNull(client.Feedback);
                Assert.AreEqual(1f, client.DeliveredRate);
            }
            finally
            {
                client.Disconnect("test");
                server.StopServer();
            }
        }

        private static async Task<(Server server, Client client, Client peer, LossyProxy proxy)> Setup(bool encryption)
        {
            int serverPort = NextPort();
            int proxyPort = serverPort + 1;
            var server = new Server(NetUDPService.Service, UdpReceiver.Configuration, new() { UseEncryption = encryption });
            server.Start($"127.0.0.1#{serverPort}");
            var proxy = new LossyProxy(proxyPort, serverPort);
            // Без случайного отбрасывания Fast при перегрузке: тесты проверяют именно потери сети.
            var client = new Client(NetUDPService.Service, UdpReceiver.Configuration, new() { UseEncryption = encryption });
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
                string reason = "";
                peer.Disconnected += r => reason = r.ToString();
                int received = 0;
                var remote = IUdpTestRpc.Remote(client);
                using var binding = IUdpTestRpc.Bind(peer, new UdpReceiver(_ => Interlocked.Increment(ref received)));

                // 15% потерь, 4 КБ (несколько фрагментов): незавершённых сборок намного больше лимита в 64.
                proxy.Loss = 0.15f;
                var payload = new byte[4000];
                int skipped = 0;
                for (int i = 0; i < 600; i++)
                {
                    try { await remote.Snapshot(payload); }
                    catch (RpcException error) when (error.Code == RpcError.RpcBusy) { ++skipped; }
                    await Task.Delay(2);
                }
                await Task.Delay(500);

                Assert.AreEqual((long)skipped, client.Load.FastSkipped, "OneWay must report every local rejection");
                Assert.IsTrue(skipped > 0 && received <= 600 - skipped);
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
                var remote = IUdpTestRpc.Remote(client);
                using var binding = IUdpTestRpc.Bind(peer, new UdpReceiver(length =>
                {
                    if (length == 20000) Interlocked.Increment(ref received);
                }));

                proxy.Loss = 0.1f;
                var payload = new byte[20000];
                for (int i = 0; i < 100; i++)
                    await remote.Reliable(payload);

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
                string reason = "";
                peer.Disconnected += r => reason = r.ToString();
                int received = 0;
                var remote = IUdpTestRpc.Remote(client);
                using var binding = IUdpTestRpc.Bind(peer, new UdpReceiver(_ => Interlocked.Increment(ref received)));

                proxy.DuplicateToServer = true;
                for (int i = 0; i < 50; i++)
                {
                    await remote.Move(i);
                    await remote.ReliableMove(i);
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
        public async Task Encrypted_CallAfterDisconnect_ReportsFailure()
        {
            var (server, client, _, proxy) = await Setup(true);
            try
            {
                var remote = IUdpTestRpc.Remote(client);
                client.Disconnect("bye");
                await Assert.ThrowsExceptionAsync<IOException>(async () => await remote.Move(1));
                await Assert.ThrowsExceptionAsync<IOException>(async () => await remote.ReliableMove(2));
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
            var server = (NetUDPServer)NetUDPService.Service.GetNewServer();
            server.MaxClientsPerAddress = 3;
            server.StartServer(address);
            var clients = new EMI.Network.INetworkClient[4];
            try
            {
                for (int i = 0; i < 3; i++)
                {
                    clients[i] = NetUDPService.Service.GetNewClient();
                    using var cts = new CancellationTokenSource(5000);
                    Assert.IsTrue(await clients[i].Connect(address, cts.Token), $"Session {i} must connect");
                }

                clients[3] = NetUDPService.Service.GetNewClient();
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
                clients[0] = NetUDPService.Service.GetNewClient();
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
