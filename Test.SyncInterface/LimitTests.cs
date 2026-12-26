using System.Buffers;
using EMI;
using EMI.NetTCP;
using EMI.NetUDP;
using EMI.Network;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass]
public sealed class LimitTests
{
    [DataTestMethod, Timeout(15000)]
    [DataRow(true)]
    [DataRow(false)]
    public async Task OwnedInputSurvivesTimeoutAndRevocationUntilExplicitRelease(bool timeout)
    {
        await using var p = new Pair();
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game, options: new()
        {
            ExecutionTimeout = timeout ? TimeSpan.FromMilliseconds(100) : null
        });
        var rent = MemoryPool<byte>.Shared.Rent(3900);
        new Random(11).NextBytes(rent.Memory.Span[..3900]);
        using var input = new OwnedBlock(rent, 3900);
        var request = p.Proxy.Hold(input);
        await game.Entered.Task;
        if (!timeout) binding.Dispose();
        await Rejected(request, timeout ? RpcError.HandlerTimeout : RpcError.HandlerCancelled);
        binding.Dispose();
        var retained = game.Owned!;
        Assert.AreEqual(1, p.Peer.Load.Running);
        Assert.IsTrue(p.Peer.BufferedBytes >= input.Length);
        game.Release.SetResult();
        await Until(() => p.Peer.Load.Running == 0);
        for (int i = 0; i < 32; ++i)
        {
            using var scratch = p.Peer.RentBlock(input.Length);
            scratch.Span.Fill((byte)i);
            Assert.IsTrue(retained.Span.SequenceEqual(input.Span));
        }
        Assert.IsTrue(p.Peer.BufferedBytes >= input.Length);
        retained.Dispose();
        retained.Dispose();
        Assert.ThrowsException<ObjectDisposedException>(() => _ = retained.Length);
        await Until(() => p.Peer.BufferedBytes == 0 && p.Peer.Load.QueuedBytes == 0);
        Assert.IsTrue(p.Local.IsConnect && p.Peer.IsConnect);
        Assert.AreEqual(1, p.Link.Peer.Sent.Count);
    }

    [TestMethod, Timeout(15000)]
    public async Task BorrowedInputReleasesOnThrowAndCannotSeeTheTailOfAnOversizedArray()
    {
        await using var p = new Pair();
        await p.Open();
        var game = new Movement { Fail = true };
        using var binding = IMovementRpc.Bind(p.Peer, game);
        var failure = new TaskCompletionSource<RpcError>(TaskCreationOptions.RunContinuationsAsynchronously);
        p.Peer.Warning += w => failure.TrySetResult(w.Error);
        var array = new byte[65536];
        array.AsSpan().Fill(99);
        array[231] = 51;
        p.Proxy.Peek(new RpcBytes(array.AsSpan(231, 1)));
        Assert.AreEqual(RpcError.HandlerFailed, await failure.Task);
        Assert.AreEqual(51, game.Calls.Single());
        Assert.AreEqual(7, p.Link.Sent.Single().Length);
        await Until(() => p.Peer.BufferedBytes == 0 && p.Peer.Load.QueuedBytes == 0);
        Assert.AreEqual(0, p.Link.Peer.Sent.Count);
        Assert.IsTrue(p.Peer.IsConnect);
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(false, false)]
    [DataRow(true, false)]
    [DataRow(true, true)]
    public async Task AsymmetricExactLimitsAndLocalFailure(bool compression, bool encryption)
    {
        var host = Quiet with { UseCompression = compression, UseEncryption = encryption, MaxPacketAcceptSize = 4096 };
        var user = host with { MaxPacketAcceptSize = 2048 };
        await using var p = new Pair(host, user);
        await p.Open();
        int expected = (compression ? 1 : 0) + (encryption ? 40 : 0);
        Assert.AreEqual(4096 - expected, p.Local.Settings.SendLimit);
        Assert.AreEqual(2048 - expected, p.Peer.Settings.SendLimit);
        var random = new Random(24);
        foreach (var (sender, receiver, wire) in new[] { (p.Local, p.Peer, p.Link), (p.Peer, p.Local, p.Link.Peer) })
        {
            var bytes = new byte[sender.Settings.SendLimit - 1];
            random.NextBytes(bytes);
            var received = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
            receiver.PacketReceived += data => received.TrySetResult(data.ToArray());
            await sender.SendPacketAsync(bytes);
            CollectionAssert.AreEqual(bytes, await received.Task);
            Assert.AreEqual(bytes.Length + 1 + expected, wire.Sent.Single().Length);
            Assert.ThrowsException<ArgumentOutOfRangeException>(() => sender.SendPacketAsync(new byte[bytes.Length + 1]));
            Assert.AreEqual(1, wire.Sent.Count);
            Assert.IsTrue(receiver.IsConnect);
        }
        await Until(() => p.Server.BufferedBytes == 0 && p.Local.BufferedBytes == 0);
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(false)]
    [DataRow(true)]
    public async Task EarlyMessagesStayChargedWhileAwaitingAdmission(bool udp)
    {
        using var wire = new Loop();
        INetworkService service = udp ? NetUDPService.Service : wire.Service;
        string address = udp ? "127.0.0.1#42326" : "pending";
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allow = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var policy = new ServerOptions { Admit = (_, _) => { entered.SetResult(); return new(allow.Task); } };
        await using var server = new Server(service, Config, Quiet, policy);
        server.Start(address);
        await using var client = new Client(service, Config, Quiet);
        var connect = client.Connect(address);
        await entered.Task;
        await Until(() => server.BufferedBytes > 0);
        Assert.AreEqual(0, server.Clients.Count);
        allow.SetResult(true);
        Assert.IsTrue(await connect);
        var peer = await server.Accept();
        await Until(() => server.BufferedBytes == 0);
        Assert.AreEqual(0L, peer.BufferedBytes);
    }

    [TestMethod, Timeout(15000)]
    public async Task SharedMemoryAcrossTcpAndUdpRemainsChargedUntilOwnerReleases()
    {
        var options = Quiet with { MaxPacketAcceptSize = 8192 };
        var limits = new ServerOptions { Limits = new() { BufferedBytes = 20000 } };
        await using var server = new Server(Config, options, limits);
        server.Listen(NetTCPService.Service, "127.0.0.1#42311");
        server.Listen(NetUDPService.Service, "127.0.0.1#42311");
        await using var tcp = new Client(NetTCPService.Service, Config, options);
        await using var udp = new Client(NetUDPService.Service, Config, options);
        await tcp.Connect("127.0.0.1#42311");
        var a = await server.Accept();
        await udp.Connect("127.0.0.1#42311");
        var b = await server.Accept();
        var game1 = new Movement();
        var game2 = new Movement();
        using var bindA = IMovementRpc.Bind(a, game1);
        using var bindB = IMovementRpc.Bind(b, game2);
        var rent = MemoryPool<byte>.Shared.Rent(7000);
        rent.Memory.Span[..7000].Fill(0x56);
        using var block = new OwnedBlock(rent, 7000);
        var first = IMovementRpc.Remote(tcp).Hold(block);
        var second = IMovementRpc.Remote(udp).Hold(block);
        await Task.WhenAll(game1.Entered.Task, game2.Entered.Task);
        Assert.IsTrue(server.BufferedBytes is >= 14000 and <= 20000);
        Assert.AreEqual(a.BufferedBytes + b.BufferedBytes, server.BufferedBytes);
        Assert.ThrowsException<BufferLimitException>(() => b.SendPacketAsync(new byte[4095]));
        game1.Release.SetResult();
        game2.Release.SetResult();
        await Task.WhenAll(first, second);
        await tcp.CloseAsync();
        await udp.CloseAsync();
        await Until(() => server.Clients.Count == 0);
        Assert.IsTrue(server.BufferedBytes >= 14000);
        Assert.IsTrue(game1.Owned!.Span.SequenceEqual(block.Span));
        Assert.IsTrue(game2.Owned!.Span.SequenceEqual(block.Span));
        game1.Owned.Dispose();
        game1.Owned.Dispose();
        game2.Owned.Dispose();
        await Until(() => server.BufferedBytes == 0);
    }

    [TestMethod, Timeout(60000)]
    public async Task MoreThan65535FragmentsAtMinimumDatagramSize()
    {
        const int length = 36 << 20;
        var transport = new NetUDPService { Datagrams = new(DatagramMode.Manual, 576, 576) };
        var options = Quiet with { MaxPacketAcceptSize = length };
        await using var server = new Server(transport, Config, options);
        server.Start("127.0.0.1#42319");
        await using var client = new Client(transport, Config, options);
        Assert.IsTrue(await client.Connect("127.0.0.1#42319"));
        var remote = await server.Accept();
        Assert.AreEqual(length, client.Settings.SendLimit);
        var received = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var bytes = new byte[length - 1];
        new Random(223).NextBytes(bytes);
        remote.PacketReceived += packet => received.TrySetResult(packet.Span.SequenceEqual(bytes));
        await client.SendPacketAsync(bytes);
        Assert.IsTrue(await received.Task.WaitAsync(TimeSpan.FromSeconds(15)));
        await Until(() => server.BufferedBytes == 0 && client.BufferedBytes == 0);
    }

    [TestMethod, Timeout(25000)]
    public async Task InterleavedFullSizeMessagesAreIndividuallyLimited()
    {
        const int size = 192 * 1024;
        var options = Quiet with { MaxPacketAcceptSize = size };
        await using var server = new Server(NetTCPService.Service, Config, options);
        server.Start("127.0.0.1#42312");
        await using var client = new Client(NetTCPService.Service, Config, options);
        await client.Connect("127.0.0.1#42312");
        var remote = await server.Accept();
        int received = 0;
        var content = new byte[size - 1];
        new Random(0).NextBytes(content);
        remote.PacketReceived += bytes =>
        {
            if (content.AsSpan().SequenceEqual(bytes.Span)) Interlocked.Increment(ref received);
        };
        await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => client.SendPacketAsync(content)));
        await Until(() => received == 4);
        await Until(() => server.BufferedBytes == 0);
    }

    [TestMethod, Timeout(15000)]
    public async Task PumpRejectsImmediatelyOnFullOrRevocation()
    {
        var pump = new PumpDispatcher(1);
        await using var p = new Pair(Quiet with { Dispatcher = pump });
        await p.Open();
        var game = new Movement();
        var h = IMovementRpc.Bind(p.Peer, game);
        var task = p.Proxy.Shot(1);
        await Until(() => pump.PendingCount == 1);
        await Rejected(p.Proxy.Open(), RpcError.RpcBusy);
        h.Dispose();
        await Rejected(task, RpcError.HandlerNotRegistered);
        Assert.AreEqual(0, p.Peer.Load.Queued);
        await Until(() => p.Server.BufferedBytes == 0);
        pump.Pump();
        using var fresh = IMovementRpc.Bind(p.Peer, game);
        var next = IMovementRpc.Remote(p.Local, fresh.Address).Shot(2);
        await Until(() => { pump.Pump(); return next.IsCompleted; });
        await next;
        Assert.AreEqual(2, game.Calls.Single());
    }

    [TestMethod, Timeout(15000)]
    public async Task TimeoutCancellationAndLateResultsDoNotReopenPendingCalls()
    {
        await using var p = new Pair(Quiet, Quiet with { ReplyTimeout = TimeSpan.FromMilliseconds(150) });
        await p.Open();
        var game = new Movement();
        using var h = IMovementRpc.Bind(p.Peer, game);
        await Assert.ThrowsExceptionAsync<TimeoutException>(() => p.Proxy.Wait(1));
        using var stop = new CancellationTokenSource();
        var call = p.Proxy.Wait(2, stop.Token);
        await Until(() => p.Peer.Load.Running == 2);
        stop.Cancel();
        try { await call; Assert.Fail("Cancelled request completed successfully"); }
        catch (OperationCanceledException) { }
        game.Release.SetResult();
        await Until(() => game.Calls.Count == 2 && p.Link.Peer.Sent.Count == 2);
        Assert.AreEqual(0, p.Local.Load.PendingReplies);
        Assert.AreEqual(15, await p.Proxy.Health(10));
    }

    [TestMethod, Timeout(15000)]
    public async Task MalformedWithoutPartialReadsClosesOnlyThisConnection()
    {
        foreach (var frame in new byte[][] { [1], [1, 0], [8, 1, 0, 0], [8, 255, 255, 255, 127], [2, 0], [255] })
        {
            await using var p = new Pair(Quiet with { AcceptBatches = true });
            await p.Open();
            p.Link.Deliver(frame);
            await p.Peer.Completion.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.AreEqual(DisconnectCode.ProtocolViolation, p.Peer.DisconnectReason!.Code);
            Assert.AreEqual(0L, p.Peer.BufferedBytes);
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task CollectionAllocationLimitIsLocalAndCheckedBeforeEnteringUserCode()
    {
        await using var p = new Pair(Quiet with { MaxCollectionBytes = 100 }, Quiet);
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        await proxy.Upload(new byte[100]);
        await game.Entered.Task;
        game.Release.SetResult();
        await Until(() => p.Peer.Load.Running == 0);
        await proxy.Upload(new byte[101]);
        await p.Peer.Completion;
        Assert.AreEqual(100, game.Bytes!.Length);
        Assert.AreEqual(DisconnectCode.Overload, p.Peer.DisconnectReason!.Code);
        await Until(() => p.Server.BufferedBytes == 0);
    }
}
