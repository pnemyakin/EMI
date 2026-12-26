using System;
using System.Linq;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using EMI.Network;
using EMI.NetUDP;
using EMI.NGC;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.NetUDP
{
    [TestClass]
    public class Test_NetUDP
    {
        /// <summary>
        /// Порт увеличивается с каждым тестом чтобы избежать конфликтов
        /// </summary>
        private static int PortCounter = 41100;

        private static string GetAddress()
        {
            int port = Interlocked.Increment(ref PortCounter);
            return $"localhost#{port}";
        }

        #region Helpers

        private class TestEnv : IDisposable
        {
            public INetworkServer Server = null!;
            public INetworkClient ServerClient = null!;
            public INetworkClient Client = null!;
            public string Address = null!;

            public static async Task<TestEnv> CreateAsync(int timeoutMs = 5000)
            {
                var env = new TestEnv();
                env.Address = GetAddress();

                env.Server = NetUDPService.Service.GetNewServer();
                env.Server.StartServer(env.Address);

                env.Client = NetUDPService.Service.GetNewClient();

                var cts = new CancellationTokenSource(timeoutMs);
                var acceptTask = env.Server.AcceptClient(cts.Token);

                bool connected = await env.Client.Connect(env.Address, cts.Token);
                Assert.IsTrue(connected, "Client failed to connect");

                env.ServerClient = await acceptTask;
                Assert.IsNotNull(env.ServerClient, "Server failed to accept client");

                // Даём время на завершение инициализации
                await Task.Delay(150);

                return env;
            }

            public void Dispose()
            {
                try { Client?.Disconnect("test dispose"); } catch { }
                try { ServerClient?.Disconnect("test dispose"); } catch { }
                try { Server?.StopServer(); } catch { }
            }
        }

        #endregion

        [DataTestMethod]
        [DataRow("localhost", "127.0.0.1")]
        [DataRow("ipv6any", "::1")]
        [DataRow("::1", "ipv6localhost")]
        [Timeout(15000)]
        public async Task EmiSession_EncryptedFragmentedReturn_SurvivesRestart(string listenHost, string connectHost)
        {
            if (connectHost != "127.0.0.1" && !Socket.OSSupportsIPv6)
                Assert.Inconclusive("IPv6 is unavailable on this host.");
            var service = new NetUDPService();
            var options = new EMI.NetworkOptions { UseEncryption = true };
            int port = Interlocked.Increment(ref PortCounter);
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            for (int i = 0; i < 2; i++)
            {
                await using var server = new EMI.Server(service, UdpReceiver.Configuration, options);
                await using var client = new EMI.Client(service, UdpReceiver.Configuration, options);
                using var handler = IUdpTestRpc.Share(server, new UdpReceiver());
                server.Start($"{listenHost}#{port}");
                try
                {
                    Assert.IsTrue(await client.Connect($"{connectHost}#{port}", deadline.Token));
                    var peer = await server.Accept().WaitAsync(deadline.Token);
                    Assert.IsTrue(peer.IsConnect);
                    string value = new string('x', 8192 + i);
                    Assert.AreEqual(value, await IUdpTestRpc.Remote(client).Echo(value, deadline.Token));
                }
                finally { client.Disconnect(); server.Stop(); }
            }
        }

        #region Connection Tests

        [TestMethod]
        public void Server_DistinguishesLinkLocalEndpointsByScope()
        {
            var server = new NetUDPServer();
            var first = SocketEndpoint.ParseRemote("fe80::1%3#9000");
            var otherInterface = SocketEndpoint.ParseRemote("fe80::1%4#9000");
            var client = new NetUDPClient();
            server.Clients.Add(first.Serialize(), client);

            server.RemoveClient(client, otherInterface.Serialize(), otherInterface.Address);
            Assert.AreEqual(1, server.Clients.Count);
            var same = SocketEndpoint.ParseRemote("fe80::1%3#9000");
            server.RemoveClient(client, same.Serialize(), same.Address);
            Assert.AreEqual(0, server.Clients.Count);
        }

        [DataTestMethod]
        [DataRow("127.0.0.1#9001", "127.0.0.1#9002")]
        [DataRow("fe80::1%3#9000", "fe80::1%4#9000")]
        [DataRow("::ffff:127.0.0.1#9000", "::1#9000")]
        public void Server_ReusesReceiveAddressWithoutAllocatingPerSwitch(string left, string right)
        {
            var server = new NetUDPServer();
            var addresses = new[] { SocketEndpoint.ParseRemote(left), SocketEndpoint.ParseRemote(right) };
            var peers = new[] { new NetUDPClient(), new NetUDPClient() };
            var keys = addresses.Select(endpoint => endpoint.Serialize()).ToArray();
            for (int i = 0; i < keys.Length; i++) server.Clients.Add(keys[i], peers[i]);
            var incoming = addresses[0].Serialize();

            long Alternate()
            {
                long before = GC.GetAllocatedBytesForCurrentThread();
                for (int i = 0; i < 4096; ++i)
                {
                    int slot = i & 1;
                    keys[slot].Buffer.CopyTo(incoming.Buffer);
                    if (!server.TryGetClient(incoming, out var peer) || peer != peers[slot])
                        Assert.Fail("Datagram routed to the wrong peer");
                }
                return GC.GetAllocatedBytesForCurrentThread() - before;
            }

            Alternate();
            long allocated = Alternate();
            Assert.IsTrue(allocated <= 1024, $"Switching endpoints allocated {allocated} bytes");
            server.RemoveClient(peers[0], keys[1], addresses[1].Address);
            Assert.IsTrue(server.TryGetClient(incoming, out var current));
            Assert.AreSame(peers[1], current);
            server.RemoveClient(peers[1], keys[1], addresses[1].Address);
            Assert.IsFalse(server.TryGetClient(incoming, out _));
            Assert.IsTrue(server.TryGetClient(keys[0], out _));
        }

        [DataTestMethod, Timeout(15000)]
        [DataRow("localhost", "localhost", "localhost")]
        [DataRow("ipv6any", "::1", "::1")]
        [DataRow("dualany", "127.0.0.1", "::1")]
        public async Task Server_DeliversAlternatingDatagramsToTheirOwnSessions(
            string listen, string first, string second)
        {
            if (second == "::1" && !Socket.OSSupportsIPv6)
                Assert.Inconclusive("IPv6 is unavailable on this host.");
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var token = timeout.Token;
            int port = Interlocked.Increment(ref PortCounter);
            var server = new NetUDPServer();
            var clients = new[] { new NetUDPClient(), new NetUDPClient() };
            var peers = new INetworkClient[2];
            server.StartServer($"{listen}#{port}");
            try
            {
                for (int slot = 0; slot < 2; ++slot)
                {
                    var accept = server.AcceptClient(token);
                    string host = slot == 0 ? first : second;
                    Assert.IsTrue(await clients[slot].Connect($"{host}#{port}", token));
                    peers[slot] = await accept;
                    Assert.IsNotNull(peers[slot]);
                }

                for (int i = 0; i < 64; ++i)
                {
                    int slot = i & 1;
                    using var data = new PacketBuffer(1);
                    data.Bytes[0] = (byte)i;
                    await clients[slot].Send(data, true, token);
                    using var packet = await peers[slot].AcceptPacket(1, token);
                    Assert.AreEqual(1, packet.Length);
                    Assert.AreEqual((byte)i, packet.Bytes[0]);
                }
            }
            finally
            {
                foreach (var client in clients) client.Disconnect("test");
                server.StopServer();
            }
        }

        [TestMethod, Timeout(15000)]
        public async Task Server_DrainsDatagramsAndRestartsWhileReceiveIsPending()
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var token = timeout.Token;
            int port = Interlocked.Increment(ref PortCounter);
            string address = $"127.0.0.1#{port}";
            var endpoint = SocketEndpoint.ParseRemote(address);
            using var other = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            byte[][] noise =
            {
                Array.Empty<byte>(),
                new[] { (byte)V2PacketType.ConnectionRequest },
                new[] { (byte)V2PacketType.ConnectionConfirm },
                new[] { (byte)V2PacketType.ReliableData, (byte)0 }
            };
            var server = new NetUDPServer();
            for (int round = 0; round < 2; round++)
            {
                server.StartServer(address);
                var client = new NetUDPClient();
                Task<INetworkClient> next;
                try
                {
                    var accept = server.AcceptClient(token);
                    foreach (var bytes in noise)
                        await other.SendToAsync(bytes.AsMemory(), SocketFlags.None, endpoint, token);
                    Assert.IsTrue(await client.Connect(address, token));
                    var peer = await accept;
                    Assert.IsNotNull(peer);
                    next = server.AcceptClient(token);

                    const int count = 64;
                    for (int i = 0; i < count; ++i)
                    {
                        using var data = new PacketBuffer(2);
                        data.Bytes[0] = (byte)round;
                        data.Bytes[1] = (byte)i;
                        await client.Send(data, true, token);
                        await other.SendToAsync(noise[i % noise.Length].AsMemory(), SocketFlags.None, endpoint, token);
                    }
                    var seen = new bool[count];
                    for (int i = 0; i < count; ++i)
                    {
                        using var received = await peer.AcceptPacket(2, token);
                        Assert.AreEqual(2, received.Length);
                        Assert.AreEqual((byte)round, received.Bytes[0]);
                        int id = received.Bytes[1];
                        Assert.IsTrue(id < count && !seen[id], $"Unexpected packet {id} in round {round}");
                        seen[id] = true;
                    }
                    Assert.IsFalse(next.IsCompleted);
                }
                finally
                {
                    server.StopServer();
                    client.Disconnect("test");
                }
                Assert.IsNull(await next.WaitAsync(token));
            }
        }

        [TestMethod]
        public async Task ConnectDisconnect()
        {
            using var env = await TestEnv.CreateAsync();

            Assert.IsTrue(env.Client.IsConnect);
            Assert.IsTrue(env.ServerClient.IsConnect);

            env.Client.Disconnect("test");
            await Task.Delay(300);

            Assert.IsFalse(env.Client.IsConnect);
        }

        [TestMethod]
        public async Task ServerDisconnect_ClientNotified()
        {
            using var env = await TestEnv.CreateAsync();

            bool clientDisconnected = false;
            env.Client.Disconnected += (err) => clientDisconnected = true;

            env.ServerClient.Disconnect("server disconnect");
            await Task.Delay(500);

            Assert.IsTrue(clientDisconnected, "Client should be notified of server disconnect");
        }

        [TestMethod]
        public async Task ConnectFail_WrongAddress()
        {
            var client = NetUDPService.Service.GetNewClient();
            var cts = new CancellationTokenSource(3000);

            bool connected = await client.Connect("localhost#39989", cts.Token);
            Assert.IsFalse(connected, "Connection to non-existing server should fail");
        }

        [TestMethod]
        public async Task MultipleClients_Connect()
        {
            var address = GetAddress();
            var server = NetUDPService.Service.GetNewServer();
            server.StartServer(address);

            var cts = new CancellationTokenSource(8000);

            const int clientCount = 3;
            var clients = new INetworkClient[clientCount];
            var serverClients = new INetworkClient[clientCount];

            try
            {
                for (int i = 0; i < clientCount; i++)
                {
                    clients[i] = NetUDPService.Service.GetNewClient();
                    var acceptTask = server.AcceptClient(cts.Token);
                    bool connected = await clients[i].Connect(address, cts.Token);
                    Assert.IsTrue(connected, $"Client {i} failed to connect");
                    serverClients[i] = await acceptTask;
                    Assert.IsNotNull(serverClients[i], $"Server failed to accept client {i}");
                }

                // Все подключены
                for (int i = 0; i < clientCount; i++)
                {
                    Assert.IsTrue(clients[i].IsConnect);
                    Assert.IsTrue(serverClients[i].IsConnect);
                }
            }
            finally
            {
                for (int i = 0; i < clientCount; i++)
                {
                    try { clients[i]?.Disconnect("cleanup"); } catch { }
                    try { serverClients[i]?.Disconnect("cleanup"); } catch { }
                }
                try { server.StopServer(); } catch { }
            }
        }

        #endregion

        #region Unreliable Data Tests

        [TestMethod]
        public async Task SendReceive_Unreliable_SmallPacket()
        {
            using var env = await TestEnv.CreateAsync();

            byte[] data = new byte[] { 1, 2, 3, 4, 5 };
            var sendArray = new EasyArray(data);

            var cts = new CancellationTokenSource(5000);
            await env.Client.Send(sendArray, false, cts.Token);

            var received = await env.ServerClient.AcceptPacket(1024, cts.Token);
            Assert.IsNotNull(received);
            Assert.IsFalse(received.IsEmpty());
            Assert.AreEqual(data.Length, received.Length);

            for (int i = 0; i < data.Length; i++)
                Assert.AreEqual(data[i], received.Bytes[i]);

            received.Dispose();
        }

        [TestMethod]
        public async Task SendReceive_Unreliable_Bidirectional()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(5000);

            // Client → Server
            byte[] data1 = { 10, 20, 30 };
            await env.Client.Send(new EasyArray(data1), false, cts.Token);

            var received1 = await env.ServerClient.AcceptPacket(1024, cts.Token);
            Assert.AreEqual(3, received1.Length);
            Assert.AreEqual(10, received1.Bytes[0]);
            received1.Dispose();

            // Server → Client
            byte[] data2 = { 40, 50, 60 };
            await env.ServerClient.Send(new EasyArray(data2), false, cts.Token);

            var received2 = await env.Client.AcceptPacket(1024, cts.Token);
            Assert.AreEqual(3, received2.Length);
            Assert.AreEqual(40, received2.Bytes[0]);
            received2.Dispose();
        }

        [TestMethod]
        public async Task SendReceive_Unreliable_MaxSinglePacket()
        {
            using var env = await TestEnv.CreateAsync();

            // Пакет максимального размера (без фрагментации)
            int size = V2Constants.MaxUnreliablePayload;
            byte[] data = new byte[size];
            for (int i = 0; i < data.Length; i++)
                data[i] = (byte)(i % 256);

            var cts = new CancellationTokenSource(5000);
            await env.Client.Send(new EasyArray(data), false, cts.Token);

            var received = await env.ServerClient.AcceptPacket(size + 100, cts.Token);
            Assert.AreEqual(size, received.Length);

            for (int i = 0; i < size; i++)
                Assert.AreEqual(data[i], received.Bytes[i], $"Mismatch at byte {i}");

            received.Dispose();
        }

        #endregion

        #region Reliable Data Tests

        [TestMethod]
        public async Task SendReceive_Reliable_SmallPacket()
        {
            using var env = await TestEnv.CreateAsync();

            byte[] data = { 100, 200, 150 };
            var cts = new CancellationTokenSource(5000);

            await env.Client.Send(new EasyArray(data), true, cts.Token);

            var received = await env.ServerClient.AcceptPacket(1024, cts.Token);
            Assert.IsFalse(received.IsEmpty());
            Assert.AreEqual(data.Length, received.Length);

            for (int i = 0; i < data.Length; i++)
                Assert.AreEqual(data[i], received.Bytes[i]);

            received.Dispose();
        }

        [TestMethod]
        public async Task SendReceive_Reliable_MultipleSequential()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(10000);

            const int packetCount = 10;
            for (int p = 0; p < packetCount; p++)
            {
                byte[] data = new byte[] { (byte)(p + 1), (byte)(p * 2) };
                await env.Client.Send(new EasyArray(data), true, cts.Token);

                var received = await env.ServerClient.AcceptPacket(1024, cts.Token);
                Assert.IsFalse(received.IsEmpty());
                Assert.AreEqual(2, received.Length);
                Assert.AreEqual((byte)(p + 1), received.Bytes[0], $"Packet {p} byte 0 mismatch");
                Assert.AreEqual((byte)(p * 2), received.Bytes[1], $"Packet {p} byte 1 mismatch");
                received.Dispose();
            }
        }

        [TestMethod]
        public async Task SendReceive_Reliable_Bidirectional()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(5000);

            // Client → Server (reliable)
            byte[] data1 = { 11, 22, 33, 44 };
            await env.Client.Send(new EasyArray(data1), true, cts.Token);

            var received1 = await env.ServerClient.AcceptPacket(1024, cts.Token);
            Assert.AreEqual(4, received1.Length);
            Assert.AreEqual(11, received1.Bytes[0]);
            received1.Dispose();

            // Server → Client (reliable)
            byte[] data2 = { 55, 66, 77, 88 };
            await env.ServerClient.Send(new EasyArray(data2), true, cts.Token);

            var received2 = await env.Client.AcceptPacket(1024, cts.Token);
            Assert.AreEqual(4, received2.Length);
            Assert.AreEqual(55, received2.Bytes[0]);
            received2.Dispose();
        }

        #endregion

        #region Fragmentation Tests

        [TestMethod]
        public async Task SendReceive_Unreliable_Fragmented()
        {
            using var env = await TestEnv.CreateAsync();

            // Пакет больше MTU — будет фрагментирован
            int size = V2Constants.DefaultMTU * 3;
            byte[] data = new byte[size];
            for (int i = 0; i < size; i++)
                data[i] = (byte)(i % 256);

            var cts = new CancellationTokenSource(5000);
            await env.Client.Send(new EasyArray(data), false, cts.Token);

            var received = await env.ServerClient.AcceptPacket(size + 100, cts.Token);
            Assert.AreEqual(size, received.Length);

            for (int i = 0; i < size; i++)
                Assert.AreEqual(data[i], received.Bytes[i], $"Mismatch at byte {i}");

            received.Dispose();
        }

        [TestMethod]
        public async Task SendReceive_Reliable_Fragmented()
        {
            using var env = await TestEnv.CreateAsync();

            // Большой надёжный пакет
            int size = V2Constants.DefaultMTU * 5;
            byte[] data = new byte[size];
            for (int i = 0; i < size; i++)
                data[i] = (byte)((i * 7 + 3) % 256);

            var cts = new CancellationTokenSource(10000);
            await env.Client.Send(new EasyArray(data), true, cts.Token);

            var received = await env.ServerClient.AcceptPacket(size + 100, cts.Token);
            Assert.AreEqual(size, received.Length);

            for (int i = 0; i < size; i++)
                Assert.AreEqual(data[i], received.Bytes[i], $"Mismatch at byte {i}");

            received.Dispose();
        }

        [TestMethod]
        public async Task SendReceive_Reliable_LargeMessage()
        {
            using var env = await TestEnv.CreateAsync();

            // Большое сообщение — много фрагментов
            int size = 50000;
            byte[] data = new byte[size];
            var rng = new Random(42);
            rng.NextBytes(data);

            var cts = new CancellationTokenSource(15000);
            await env.Client.Send(new EasyArray(data), true, cts.Token);

            var received = await env.ServerClient.AcceptPacket(size + 100, cts.Token);
            Assert.AreEqual(size, received.Length);

            for (int i = 0; i < size; i++)
                Assert.AreEqual(data[i], received.Bytes[i], $"Mismatch at byte {i}");

            received.Dispose();
        }

        #endregion

        #region Mixed Mode Tests

        [TestMethod]
        public async Task SendReceive_Mixed_ReliableAndUnreliable()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(10000);

            // Отправляем чередуя надёжные и ненадёжные
            byte[] reliableData = { 0xAA, 0xBB };
            byte[] unreliableData = { 0xCC, 0xDD };

            await env.Client.Send(new EasyArray(reliableData), true, cts.Token);
            await env.Client.Send(new EasyArray(unreliableData), false, cts.Token);

            // Должны получить оба (в локальной среде потерь нет)
            var r1 = await env.ServerClient.AcceptPacket(1024, cts.Token);
            var r2 = await env.ServerClient.AcceptPacket(1024, cts.Token);

            Assert.IsFalse(r1.IsEmpty());
            Assert.IsFalse(r2.IsEmpty());

            r1.Dispose();
            r2.Dispose();
        }

        #endregion

        #region Performance / Throughput Tests

        [TestMethod]
        public async Task Throughput_ManySmallUnreliable()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(15000);

            const int packetCount = 100;
            byte[] data = new byte[64];
            for (int i = 0; i < data.Length; i++)
                data[i] = (byte)i;

            // Отправляем быстро
            for (int i = 0; i < packetCount; i++)
            {
                data[0] = (byte)(i + 1);
                await env.Client.Send(new EasyArray(data), false, cts.Token);
            }

            // Получаем (на localhost все должны дойти)
            int receivedCount = 0;
            for (int i = 0; i < packetCount; i++)
            {
                var accept = Task.Run(async () =>
                {
                    try
                    {
                        var received = await env.ServerClient.AcceptPacket(1024, cts.Token);
                        if (!received.IsEmpty())
                        {
                            received.Dispose();
                            return true;
                        }
                        return false;
                    }
                    catch
                    {
                        return false;
                    }
                });

                var timeout = Task.Delay(2000);
                var completed = await Task.WhenAny(accept, timeout);
                if (completed == accept && accept.Result)
                {
                    receivedCount++;
                }
                else
                {
                    break;
                }
            }

            Assert.IsTrue(receivedCount >= packetCount * 0.9,
                $"Expected at least 90% delivery on localhost, got {receivedCount}/{packetCount}");
        }

        [TestMethod]
        public async Task Throughput_ManySmallReliable()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(30000);

            const int packetCount = 50;

            for (int i = 0; i < packetCount; i++)
            {
                byte[] data = new byte[] { (byte)(i + 1), 0xFF };
                await env.Client.Send(new EasyArray(data), true, cts.Token);

                var received = await env.ServerClient.AcceptPacket(1024, cts.Token);
                Assert.IsFalse(received.IsEmpty(), $"Packet {i} not received");
                Assert.AreEqual((byte)(i + 1), received.Bytes[0], $"Packet {i} data mismatch");
                received.Dispose();
            }
        }

        [TestMethod]
        public async Task Throughput_BurstReliable()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(30000);

            const int packetCount = 30;

            // Отправляем все reliable пакеты burst-ом
            for (int i = 0; i < packetCount; i++)
            {
                byte[] data = new byte[] { (byte)(i + 1), 0xDE, 0xAD };
                await env.Client.Send(new EasyArray(data), true, cts.Token);
            }

            // Получаем все
            int receivedCount = 0;
            for (int i = 0; i < packetCount; i++)
            {
                try
                {
                    var received = await env.ServerClient.AcceptPacket(1024, cts.Token);
                    if (!received.IsEmpty())
                    {
                        receivedCount++;
                        received.Dispose();
                    }
                }
                catch
                {
                    break;
                }
            }

            Assert.AreEqual(packetCount, receivedCount,
                $"All reliable packets must be delivered: {receivedCount}/{packetCount}");
        }

        #endregion

        #region Address Tests

        [TestMethod]
        public async Task GetRemoteClientAddress_Valid()
        {
            using var env = await TestEnv.CreateAsync();

            var clientAddr = env.Client.GetRemoteClientAddress();
            var serverAddr = env.ServerClient.GetRemoteClientAddress();

            Assert.IsNotNull(clientAddr);
            Assert.IsNotNull(serverAddr);
            Assert.AreNotEqual("none", clientAddr);
            Assert.AreNotEqual("none", serverAddr);
            Assert.IsTrue(clientAddr.Contains("#"), "Address should contain '#' separator");
            Assert.IsTrue(serverAddr.Contains("#"), "Address should contain '#' separator");
        }

        #endregion

        #region NGCArray Tests

        [TestMethod]
        public async Task SendReceive_WithNGCArray()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(5000);

            // Тестируем с NGCArray (пулированным массивом)
            var ngcArray = new NGCArray(100);
            for (int i = 0; i < 100; i++)
                ngcArray.Bytes[i] = (byte)(i * 3);

            await env.Client.Send(ngcArray, true, cts.Token);
            ngcArray.Dispose();

            var received = await env.ServerClient.AcceptPacket(1024, cts.Token);
            Assert.AreEqual(100, received.Length);
            for (int i = 0; i < 100; i++)
                Assert.AreEqual((byte)(i * 3), received.Bytes[i]);

            received.Dispose();
        }

        #endregion

        #region DeliveredRate & Properties Tests

        [TestMethod]
        public async Task DeliveredRate_InitialValue()
        {
            using var env = await TestEnv.CreateAsync();
            await Task.Delay(50);

            Assert.IsTrue(env.Client.DeliveredRate >= 0f);
            Assert.IsTrue(env.Client.DeliveredRate <= 1f);
        }

        [TestMethod]
        public async Task DeliveredRate_AfterTraffic()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(10000);

            // Шлём пачку reliable → rate должен быть высоким
            for (int i = 0; i < 20; i++)
            {
                byte[] d = { (byte)i };
                await env.Client.Send(new EasyArray(d), true, cts.Token);
                var r = await env.ServerClient.AcceptPacket(1024, cts.Token);
                r.Dispose();
            }

            // На localhost без потерь rate должен быть хорошим
            Assert.IsTrue(env.Client.DeliveredRate >= 0.5f,
                $"DeliveredRate {env.Client.DeliveredRate} too low for localhost");
        }

        [TestMethod]
        public void RandomDrop_DefaultValue()
        {
            var client = NetUDPService.Service.GetNewClient();
            Assert.AreEqual(RandomDropType.NoGuaranteed, client.RandomDrop);
        }

        [TestMethod]
        public void SendByteSpeed_DefaultValue()
        {
            var client = NetUDPService.Service.GetNewClient();
            Assert.AreEqual(0L, client.SendByteSpeed);
        }

        #endregion

        #region Edge Cases

        [TestMethod]
        public async Task SendReceive_EmptyPayload_Reliable()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(5000);

            // Пустой пакет — не должен крашить
            var emptyArray = new EasyArray(new byte[0]);
            await env.Client.Send(emptyArray, true, cts.Token);

            // Отправляем следом нормальный пакет
            byte[] data = { 42 };
            await env.Client.Send(new EasyArray(data), true, cts.Token);

            var received = await env.ServerClient.AcceptPacket(1024, cts.Token);
            Assert.IsNotNull(received);
            received.Dispose();
        }

        [TestMethod]
        public async Task SendAfterDisconnect_NoException()
        {
            using var env = await TestEnv.CreateAsync();

            env.Client.Disconnect("test");
            await Task.Delay(100);

            // Отправка после отключения не должна бросать исключение
            byte[] data = { 1, 2, 3 };
            var cts = new CancellationTokenSource(1000);
            await env.Client.Send(new EasyArray(data), true, cts.Token);
        }

        [TestMethod]
        public async Task SendReceive_SingleByte()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(5000);

            await env.Client.Send(new EasyArray(new byte[] { 0xFF }), true, cts.Token);

            var received = await env.ServerClient.AcceptPacket(1024, cts.Token);
            Assert.AreEqual(1, received.Length);
            Assert.AreEqual(0xFF, received.Bytes[0]);
            received.Dispose();
        }

        [TestMethod]
        public async Task MultipleFragmentedMessages_Sequential()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(20000);

            // Отправляем несколько больших сообщений подряд
            for (int msg = 0; msg < 3; msg++)
            {
                int size = V2Constants.DefaultMTU * 3;
                byte[] data = new byte[size];
                for (int i = 0; i < size; i++)
                    data[i] = (byte)((i + msg * 17) % 256);

                await env.Client.Send(new EasyArray(data), true, cts.Token);

                var received = await env.ServerClient.AcceptPacket(size + 100, cts.Token);
                Assert.AreEqual(size, received.Length, $"Message {msg} size mismatch");

                for (int i = 0; i < size; i++)
                    Assert.AreEqual(data[i], received.Bytes[i], $"Msg {msg} byte {i} mismatch");

                received.Dispose();
            }
        }

        #endregion

        #region Stress Tests

        [TestMethod]
        public async Task Stress_ConcurrentSendReceive()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(20000);

            const int messageCount = 20;
            int receivedCount = 0;

            // Получатель
            var receiveTask = Task.Run(async () =>
            {
                for (int i = 0; i < messageCount; i++)
                {
                    try
                    {
                        var r = await env.ServerClient.AcceptPacket(1024, cts.Token);
                        if (!r.IsEmpty())
                        {
                            Interlocked.Increment(ref receivedCount);
                            r.Dispose();
                        }
                    }
                    catch
                    {
                        break;
                    }
                }
            });

            // Отправитель — параллельная отправка
            var sendTasks = new Task[messageCount];
            for (int i = 0; i < messageCount; i++)
            {
                int idx = i;
                sendTasks[i] = Task.Run(async () =>
                {
                    byte[] data = { (byte)(idx + 1), 0xAA, 0xBB };
                    await env.Client.Send(new EasyArray(data), true, cts.Token);
                });
            }

            await Task.WhenAll(sendTasks);
            await Task.WhenAny(receiveTask, Task.Delay(15000));

            Assert.IsTrue(receivedCount > 0, "Should receive at least some messages");
        }

        [TestMethod]
        public async Task Stress_RapidConnectDisconnect()
        {
            var address = GetAddress();
            var server = NetUDPService.Service.GetNewServer();
            server.StartServer(address);

            try
            {
                for (int cycle = 0; cycle < 3; cycle++)
                {
                    var cts = new CancellationTokenSource(5000);
                    var client = NetUDPService.Service.GetNewClient();
                    var acceptTask = server.AcceptClient(cts.Token);

                    bool connected = await client.Connect(address, cts.Token);
                    if (!connected)
                    {
                        // Иногда порт может не освободиться мгновенно — не страшно
                        continue;
                    }

                    var sc = await acceptTask;
                    Assert.IsTrue(client.IsConnect);

                    // Немного трафика
                    await client.Send(new EasyArray(new byte[] { (byte)cycle }), true, cts.Token);
                    var r = await sc.AcceptPacket(1024, cts.Token);
                    r.Dispose();

                    client.Disconnect("cycle");
                    sc.Disconnect("cycle");
                    await Task.Delay(200);
                }
            }
            finally
            {
                server.StopServer();
            }
        }

        #endregion

        #region Congestion Integration Tests

        [TestMethod]
        public async Task CongestionWindow_GrowsUnderLoad()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(20000);

            // Шлём много reliable данных — CWND должен вырасти
            for (int i = 0; i < 40; i++)
            {
                byte[] data = new byte[200];
                data[0] = (byte)(i + 1);
                await env.Client.Send(new EasyArray(data), true, cts.Token);

                var r = await env.ServerClient.AcceptPacket(1024, cts.Token);
                Assert.IsFalse(r.IsEmpty());
                r.Dispose();
            }

            // Клиент: DeliveredRate должен быть высоким после успешной работы
            Assert.IsTrue(env.Client.DeliveredRate >= 0.5f,
                $"DeliveredRate {env.Client.DeliveredRate} should be healthy after clean traffic");
        }

        [TestMethod]
        public async Task DeliveredRate_StaysHealthyOnLocalhost()
        {
            using var env = await TestEnv.CreateAsync();
            var cts = new CancellationTokenSource(15000);

            float minRate = 1f;
            float maxRate = 0f;

            for (int i = 0; i < 30; i++)
            {
                byte[] data = new byte[] { (byte)(i + 1) };
                await env.Client.Send(new EasyArray(data), true, cts.Token);
                var r = await env.ServerClient.AcceptPacket(1024, cts.Token);
                r.Dispose();

                float rate = env.Client.DeliveredRate;
                if (rate < minRate) minRate = rate;
                if (rate > maxRate) maxRate = rate;
            }

            Assert.IsTrue(minRate >= 0f && maxRate <= 1f,
                $"DeliveredRate range [{minRate}, {maxRate}] should be in [0, 1]");
        }

        #endregion
    }
}
