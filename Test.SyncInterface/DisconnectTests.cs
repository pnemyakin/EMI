using System.Collections.Concurrent;
using System.Text;
using EMI;
using EMI.DebugLog;
using EMI.NetTCP;
using EMI.NetUDP;
using EMI.Network;
using EMI.NGC;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass, DoNotParallelize]
public sealed class DisconnectTests
{
    // Inject at EMI's message boundary. The socket, framing, handshake, cancellation and
    // both receive loops are real. No packet is forged on an external network.
    private sealed class Faults(INetworkService service) : INetworkService
    {
        internal Func<byte[], byte[]?>? Filter;
        public INetworkClient GetNewClient() => new Channel(service.GetNewClient(), this);
        public INetworkServer GetNewServer() => service.GetNewServer();

        private sealed class Channel(INetworkClient inner, Faults faults) : INetworkClient, ITransportFeatures, IReceiveSizeLimit
        {
            private ITransportFeatures Transport => (ITransportFeatures)inner;
            public bool IsConnect => inner.IsConnect;
            public int SendByteSpeed => inner.SendByteSpeed;
            public float DeliveredRate => inner.DeliveredRate;
            public int MaxUnfragmented => Transport.MaxUnfragmented;
            public DisconnectCode FailureCode => Transport.FailureCode;
            public void UseSessionKeepAlive() => Transport.UseSessionKeepAlive();
            public void UseBufferBudget(BufferBudget budget) => Transport.UseBufferBudget(budget);
            public RandomDropType RandomDrop { get => inner.RandomDrop; set => inner.RandomDrop = value; }
            public int MaxPacketSize
            {
                get => (inner as IReceiveSizeLimit)?.MaxPacketSize ?? int.MaxValue;
                set { if (inner is IReceiveSizeLimit limit) limit.MaxPacketSize = value; }
            }
            public event INetworkClientDisconnected Disconnected
            {
                add => inner.Disconnected += value;
                remove => inner.Disconnected -= value;
            }
            public Task<bool> Connect(string address, CancellationToken token) => inner.Connect(address, token);
            public void Disconnect(string reason) => inner.Disconnect(reason);
            public string GetRemoteClientAddress() => inner.GetRemoteClientAddress();
            public Task<INGCArray> AcceptPacket(int size, CancellationToken token) => inner.AcceptPacket(size, token);
            public Task Send(INGCArray array, bool reliable, CancellationToken token)
            {
                if (faults.Filter is not { } filter) return inner.Send(array, reliable, token);
                byte[]? frame = filter(array.Bytes.AsSpan(0, array.Length).ToArray());
                return frame == null ? Task.CompletedTask : inner.Send(new EasyArray(frame), reliable, token);
            }
        }
    }

    [DataTestMethod, Timeout(20000)]
    [DataRow(false, "normal")]
    [DataRow(true, "normal")]
    [DataRow(false, "lost")]
    [DataRow(true, "lost")]
    [DataRow(false, "request")]
    [DataRow(true, "request")]
    [DataRow(false, "reply")]
    [DataRow(true, "reply")]
    [DataRow(false, "fixed")]
    [DataRow(true, "fixed")]
    [DataRow(false, "variable")]
    [DataRow(true, "variable")]
    [DataRow(false, "user")]
    [DataRow(true, "user")]
    public async Task FirstReasonAndExactlyOneCompletion(bool udp, string situation)
    {
        INetworkService transport = udp
            ? new NetUDPService { Datagrams = new(DatagramMode.Manual, 576, 576) }
            : NetTCPService.Service;
        var faults = new Faults(transport);
        var settings = Quiet with { GameVersion = "build-81" };
        await using var server = new Server(transport, Config, settings);
        var logs = new ConcurrentQueue<(Client? Client, LogType Kind, string Message)>();
        server.Logger.OnMessage += (c, kind, _, message) => logs.Enqueue((c, kind, message));
        const string address = "127.0.0.1#42316";
        server.Start(address);
        await using var client = new Client(faults, Config, settings);
        Assert.IsTrue(await client.Connect(address));
        var peer = await server.Accept();
        int local = 0, remote = 0;
        client.Disconnected += _ => Interlocked.Increment(ref local);
        peer.Disconnected += _ => Interlocked.Increment(ref remote);
        var game = new Movement();
        using var bind = IMovementRpc.Bind(peer, game);
        var proxy = IMovementRpc.Remote(client);
        Assert.AreEqual(12, await proxy.Health(7));
        const string explanation = "Выход игрока — до встречи 🌍";
        var expectedLocal = DisconnectCode.Normal;
        var expectedRemote = DisconnectCode.Normal;
        var localSource = DisconnectSource.Local;
        var remoteSource = DisconnectSource.Remote;
        int intercepted = 0;
        switch (situation)
        {
            case "normal":
                await client.CloseAsync(DisconnectCode.Normal, explanation);
                break;
            case "lost":
                faults.Filter = frame =>
                {
                    if (frame[0] != 3) return frame;
                    ++intercepted;
                    return null;
                };
                await client.CloseAsync(DisconnectCode.Normal, explanation);
                expectedRemote = DisconnectCode.LostConnection;
                remoteSource = DisconnectSource.Transport;
                break;
            case "request":
            case "reply":
                using (IMovementRpc.Bind(client, new Movement()))
                {
                    byte failedFrame = situation == "request" ? (byte)1 : (byte)2;
                    faults.Filter = frame =>
                    {
                        if (frame[0] != failedFrame) return frame;
                        ++intercepted;
                        throw new IOException("Injected send failure");
                    };
                    Task operation = situation == "request" ? proxy.Open() : IMovementRpc.Remote(peer).Open();
                    await Assert.ThrowsExceptionAsync<IOException>(() => operation);
                }
                expectedLocal = expectedRemote = DisconnectCode.GuaranteeLost;
                break;
            case "fixed":
            case "variable":
                faults.Filter = frame =>
                {
                    if (frame[0] != 1) return frame;
                    ++intercepted;
                    if (situation == "fixed") return frame[..^1];
                    frame[^1] = 0xff; // malformed UTF-8
                    return frame;
                };
                if (situation == "fixed") proxy.Move(4, 1, 2, 3);
                else await Assert.ThrowsExceptionAsync<IOException>(() => proxy.Echo("player"));
                expectedLocal = expectedRemote = DisconnectCode.ProtocolViolation;
                localSource = DisconnectSource.Remote;
                remoteSource = DisconnectSource.Local;
                break;
            case "user":
                game.Fail = true;
                await Rejected(proxy.Open(), RpcError.HandlerFailed);
                Assert.AreEqual(9, await proxy.Health(4));
                await client.CloseAsync(DisconnectCode.Normal, new string('Я', 700) + "✅");
                break;
        }
        await Task.WhenAll(client.Completion, peer.Completion).WaitAsync(TimeSpan.FromSeconds(4));
        await Task.WhenAll(peer.CloseAsync(DisconnectCode.InternalError), client.CloseAsync());
        Assert.AreEqual(1, local);
        Assert.AreEqual(1, remote);
        Assert.AreEqual(expectedLocal, client.DisconnectReason!.Code);
        Assert.AreEqual(localSource, client.DisconnectReason.Source);
        Assert.AreEqual(expectedRemote, peer.DisconnectReason!.Code);
        Assert.AreEqual(remoteSource, peer.DisconnectReason.Source);
        Assert.AreEqual(0, game.Calls.Count);
        Assert.AreEqual(0, client.Load.PendingReplies + peer.Load.PendingReplies);
        Assert.AreEqual(situation is "normal" or "user" ? 0 : 1, intercepted);
        if (situation == "normal") Assert.AreEqual(explanation, peer.DisconnectReason.Explanation);
        if (situation == "user")
        {
            Assert.IsTrue(peer.DisconnectReason.Explanation.All(ch => ch == 'Я'));
            Assert.IsTrue(Encoding.UTF8.GetByteCount(peer.DisconnectReason.Explanation) <= (udp ? 561 : 1024));
        }
        var entry = logs.Single(log => log.Message.Contains("source="));
        Assert.AreSame(peer, entry.Client);
        StringAssert.Contains(entry.Message, $"connection={peer.Id}");
        StringAssert.Contains(entry.Message, "version=build-81");
        StringAssert.Contains(entry.Message, "code=" + expectedRemote);
        if (situation == "fixed")
        {
            StringAssert.Contains(entry.Message, "player.Move");
            StringAssert.Contains(entry.Message, "Expected 16, received 15");
        }
        if (situation == "variable")
        {
            StringAssert.Contains(entry.Message, "decode player.Echo");
            StringAssert.Contains(entry.Message, "DecoderFallbackException");
            Assert.IsFalse(client.DisconnectReason.Explanation.Contains("Exception"));
        }
        await Until(() => client.BufferedBytes + server.BufferedBytes == 0);
    }
}
