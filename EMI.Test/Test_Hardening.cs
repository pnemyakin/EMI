using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using EMI.Generated;
using EMI.Network;
using EMI.NetTCP;

namespace EMI.Test
{
    /// <summary>
    /// Регрессионные тесты устойчивости: лимиты на адрес, неблокирующий forwarding,
    /// отмена упорядоченных вызовов, Fast-вызовы по TCP, окно AES-GCM.
    /// </summary>
    [RpcContract]
    public interface IHardening
    {
        [OneWay] Task Forward(int value);
        [OneWay, Ordered] Task OrderedBlock(byte[] value);
        [OneWay, Fast] Task FastMove(int value);
    }

    internal sealed class Receiver(Action<int> receive) : IHardening
    {
        public Task Forward(int value) { receive(value); return Task.CompletedTask; }
        public Task OrderedBlock(byte[] value) => Forward(value.Length);
        public Task FastMove(int value) => Forward(value);
    }

    [TestClass]
    public class Test_Hardening
    {
        private static int _nextPort = 37900;
        private static int GetPort() => Interlocked.Increment(ref _nextPort);

        private static async Task<(Server server, Client client, Client peer)> Connect(int port, Server? server = null)
        {
            if (server == null)
            {
                var config = new NetworkConfigurationBuilder().AddModule(EMI_TestContracts.Instance).Build();
                server = new Server(NetTCPService.Service, config);
                server.Start($"127.0.0.1#{port}");
            }
            var client = new Client(NetTCPService.Service, server.Configuration);
            using var cts = new CancellationTokenSource(10000);
            var accept = server.Accept();
            Assert.IsTrue(await client.Connect($"127.0.0.1#{port}", cts.Token));
            var peer = await accept.WaitAsync(cts.Token);
            return (server, client, peer);
        }

        [TestMethod("Молчащие соединения с одного адреса не блокируют вход с другого")]
        [Timeout(30000)]
        public async Task SilentConnectionsFromOneAddress_DoNotBlockOthers()
        {
            int port = GetPort();
            var server = new Server(NetTCPService.Service);
            server.Start($"any#{port}");
            var silent = new List<TcpClient>();
            try
            {
                // Атакующий: 200 молчащих соединений с 127.0.0.2 (больше, чем MaxPendingHandshakes).
                for (int i = 0; i < 200; i++)
                {
                    var tcp = new TcpClient(new IPEndPoint(IPAddress.Parse("127.0.0.2"), 0));
                    try { tcp.Connect(IPAddress.Loopback, port); } catch (SocketException) { }
                    silent.Add(tcp);
                }
                await Task.Delay(300);

                var legit = new Client(NetTCPService.Service);
                using var cts = new CancellationTokenSource(5000);
                var accept = server.Accept();
                Assert.IsTrue(await legit.Connect($"127.0.0.1#{port}", cts.Token), "Legit client must connect");
                var peer = await accept.WaitAsync(cts.Token);
                Assert.IsTrue(peer.IsConnect);
                legit.Disconnect();
            }
            finally
            {
                foreach (var tcp in silent) tcp.Dispose();
                server.Stop();
            }
        }

        [TestMethod("Гарантированный forwarding доставляет все сообщения")]
        [Timeout(30000)]
        public async Task GuaranteedForwarding_DeliversAll()
        {
            int port = GetPort();
            var (server, sender, senderPeer) = await Connect(port);
            var (_, receiver, receiverPeer) = await Connect(port, server);
            try
            {
                var remote = IHardeningRpc.Remote(sender);
                using var route = senderPeer.Forward(IHardeningRpc.Description(), (_, _, _) => [new(receiverPeer)]);
                var got = new ConcurrentDictionary<int, byte>();
                var all = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                using var handler = IHardeningRpc.Bind(receiver, new Receiver(i =>
                {
                    got.TryAdd(i, 0);
                    if (got.Count == 500) all.TrySetResult(true);
                }));

                for (int i = 0; i < 500; i++)
                    await remote.Forward(i);

                await all.Task.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.AreEqual(500, got.Count);
                Assert.IsTrue(senderPeer.IsConnect);
            }
            finally
            {
                sender.Disconnect();
                receiver.Disconnect();
                server.Stop();
            }
        }

        [TestMethod("Отмена упорядоченного guaranteed-вызова не рвёт соединение")]
        [Timeout(30000)]
        public async Task CancelledOrderedCalls_KeepConnection()
        {
            int port = GetPort();
            var (server, client, peer) = await Connect(port);
            try
            {
                var remote = IHardeningRpc.Remote(client);
                int received = 0;
                using var handler = IHardeningRpc.Bind(peer, new Receiver(_ => Interlocked.Increment(ref received)));
                var payload = new byte[256 * 1024];
                // Cancellation only stops the local wait. Accepted messages remain guaranteed.
                for (int i = 0; i < 100; i++)
                {
                    using var cts = new CancellationTokenSource();
                    var call = remote.OrderedBlock(payload, cts.Token);
                    cts.Cancel();
                    try { await call; }
                    catch (OperationCanceledException) { }
                }

                Assert.IsTrue(client.IsConnect, "Client must stay connected");
                Assert.IsTrue(peer.IsConnect, "Server side must stay connected");

                // Канал не остановился: последующие вызовы доходят.
                await remote.OrderedBlock(new byte[1]);
                var deadline = DateTime.UtcNow.AddSeconds(10);
                while (Volatile.Read(ref received) < 101 && DateTime.UtcNow < deadline)
                    await Task.Delay(20);
                Assert.AreEqual(101, Volatile.Read(ref received));
            }
            finally
            {
                client.Disconnect();
                server.Stop();
            }
        }

        [TestMethod("Fast-вызовы по TCP сразу после подключения не теряются")]
        [Timeout(30000)]
        public async Task FastCallsAfterConnect_AreNotDropped()
        {
            int port = GetPort();
            var (server, client, peer) = await Connect(port);
            try
            {
                var remote = IHardeningRpc.Remote(client);
                int received = 0;
                using var handler = IHardeningRpc.Bind(peer, new Receiver(_ => Interlocked.Increment(ref received)));
                for (int i = 0; i < 200; i++)
                {
                    await remote.FastMove(i);
                    await Task.Delay(2);
                }
                var deadline = DateTime.UtcNow.AddSeconds(5);
                while (Volatile.Read(ref received) < 200 && DateTime.UtcNow < deadline)
                    await Task.Delay(20);
                Assert.AreEqual(200, Volatile.Read(ref received));
            }
            finally
            {
                client.Disconnect();
                server.Stop();
            }
        }

        [TestMethod("AES-GCM: пакет старше окна повторов — ошибка, дубль внутри окна — тихий отброс")]
        public void AesGcm_ReplayWindowBoundaries()
        {
            var key = new byte[32];
            new Random(5).NextBytes(key);
            using var sender = new AesGcmMiddleware(key);
            using var receiver = new AesGcmMiddleware(key);
            var data = new EasyArray(new byte[] { 1 });

            var first = sender.ProcessOutgoing(data);
            INGCArray? last = null;
            for (int i = 0; i < (1 << 18) + 1; i++)
            {
                last?.Dispose();
                last = sender.ProcessOutgoing(data);
            }

            Assert.IsNotNull(last);
            var decoded = receiver.ProcessIncoming(last!);
            Assert.IsNotNull(decoded);
            decoded.Dispose();
            Assert.IsNull(receiver.ProcessIncoming(last), "Duplicate inside the window is dropped silently");
            Assert.ThrowsException<InvalidOperationException>(() => receiver.ProcessIncoming(first));

            first.Dispose();
            last!.Dispose();
        }
    }
}
