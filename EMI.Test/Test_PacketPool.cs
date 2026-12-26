using EMI.Network;

namespace EMI.Test;

[TestClass]
public sealed class Test_PacketPool
{
    [TestMethod]
    public async Task ReusedRawArgumentsOnlyAllocateTheirIndependentLease()
    {
        await using var client = new Client(NetTCP.NetTCPService.Service);
        var call = new RpcInvocation(client);
        byte[] one = [1, 0, 0, 0, 42];
        var reader = new SmartPackager.WireReader(one);
        var stale = call.ReadRaw(ref reader);
        reader.Finish();
        Assert.AreEqual(42, (int)stale.Span[0]);
        call.Release();
        call.ResetNotification();
        Assert.IsTrue(stale.IsEmpty);
        Assert.AreEqual(0L, client.BufferedBytes);

        long Allocated(bool invocation)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 2048; ++i)
            {
                var r = new SmartPackager.WireReader(one);
                if (invocation)
                {
                    call.ReadRaw(ref r);
                    call.Release();
                    call.ResetNotification();
                }
                else RpcInvocation.ReadRawResult(client, ref r).Dispose();
            }
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }

        Allocated(false);
        Allocated(true);
        var reference = Allocated(false);
        var actual = Allocated(true);
        Assert.IsTrue(reference > 0);
        Assert.IsTrue(actual <= reference + 1024, $"Independent lease: {reference}, invocation: {actual}");

        for (int round = 0; round < 4; ++round)
        {
            // Alternating list sizes must not cause a stale copy to point into
            // a new packet. Disposing an argument early is also permitted.
            var values = new NGC.RawBuffer[round % 2 == 0 ? 9 : 1];
            for (int i = 0; i < values.Length; ++i)
            {
                var r = new SmartPackager.WireReader(one);
                values[i] = call.ReadRaw(ref r);
            }
            Assert.IsTrue(stale.IsEmpty);
            Assert.AreEqual(16L * values.Length, client.BufferedBytes);
            values[0].Dispose();
            call.Release();
            call.ResetNotification();
            Assert.IsTrue(values.All(v => v.IsEmpty));
            Assert.AreEqual(0L, client.BufferedBytes);
        }
    }

    [TestMethod]
    public void HoldersReleaseBothBudgetsAndResetLengthAndOffset()
    {
        var server = new BufferBudget(96);
        var client = new BufferBudget(1000, server);
        var pool = new PacketPool(client);
        var a = pool.Rent(17);
        a.Offset = 12;
        var b = pool.Rent(48);
        Assert.AreNotSame(a, b);
        Assert.AreNotSame(a.Bytes, b.Bytes);
        Assert.AreEqual(96L, client.Held);
        Assert.AreEqual(96L, server.Held);
        Assert.ThrowsException<BufferLimitException>(() => pool.Rent(1));
        Assert.AreEqual(96L, client.Held);
        Assert.AreEqual(96L, server.Held);
        a.Dispose();
        Assert.AreEqual(64L, client.Held);
        Assert.ThrowsException<ObjectDisposedException>(() => _ = a.Bytes);
        var next = pool.Rent(9);
        Assert.AreSame(a, next);
        Assert.AreEqual(0, next.Offset);
        Assert.AreEqual(9, next.Length);
        Assert.AreEqual(80L, server.Held);
        b.Dispose();
        next.Dispose();
        Assert.AreEqual(0L, client.Held);
        Assert.AreEqual(0L, server.Held);
    }

    [TestMethod]
    public void RoundingAFailedReservationReleasesAllCharges()
    {
        var server = new BufferBudget(31);
        var client = new BufferBudget(64, server);
        var pool = new PacketPool(client);
        Assert.ThrowsException<BufferLimitException>(() => pool.Rent(17));
        Assert.AreEqual(0L, server.Held);
        Assert.AreEqual(0L, client.Held);
        using var packet = pool.Rent(1);
        Assert.AreEqual(16L, client.Held);
        Assert.AreEqual(16L, server.Held);
    }

    [TestMethod, Timeout(15000)]
    public void BatchSharesItsHolderUntilEveryReaderReleasesIt()
    {
        var budget = new BufferBudget(1024);
        var pool = new PacketPool(budget);
        var packet = pool.Rent(21);
        packet.Bytes[0] = 50;
        var lease = new FrameLease(packet);
        lease.BeginBatch();
        var readers = new IDisposable[64];
        for (int i = 0; i < readers.Length; i++) readers[i] = lease.Take();
        lease.Dispose();
        Parallel.For(1, readers.Length, i => readers[i].Dispose());
        Assert.AreEqual(packet.Bytes.LongLength, budget.Held);
        using (var separate = pool.Rent(21))
        {
            Assert.AreNotSame(packet, separate);
            Assert.AreEqual((byte)50, packet.Bytes[0]);
        }
        readers[0].Dispose();
        Assert.AreEqual(0L, budget.Held);

        var next = pool.Rent(65);
        Assert.AreSame(packet, next);
        var again = new FrameLease(next);
        again.BeginBatch();
        var reader = again.Take();
        Assert.AreSame(readers[0], reader);
        reader.Dispose();
        Assert.AreEqual(next.Bytes.LongLength, budget.Held);
        again.Dispose();
        Assert.AreEqual(0L, budget.Held);
    }

    [TestMethod, Timeout(15000)]
    public async Task TcpKeepsDeliveredBytesAndRollsBackAPartialRead()
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = limit.Token;
        using var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
        listener.Start();
        var client = new EMI.NetTCP.NetTCPClient();
        var budget = new BufferBudget(128);
        try
        {
            var connecting = client.Connect($"127.0.0.1#{((System.Net.IPEndPoint)listener.LocalEndpoint).Port}", token);
            using var source = await listener.AcceptTcpClientAsync(token);
            Assert.IsTrue(await connecting);
            ((ISessionTransport)client).AttachSession(new PacketPool(budget), token);
            byte[] data = [3, 0, 7, 8, 9, 3, 0, 10, 11];
            await source.GetStream().WriteAsync(data, token);
            source.Client.Shutdown(System.Net.Sockets.SocketShutdown.Send);
            using var first = await client.ReceivePacketAsync(32, token);
            long held = first.Bytes.Length;
            await Assert.ThrowsExceptionAsync<EndOfStreamException>(async () =>
            {
                using var second = await client.ReceivePacketAsync(32, token);
            });
            Assert.AreEqual(held, budget.Held);
            CollectionAssert.AreEqual(new byte[] { 7, 8, 9 }, first.Bytes.AsSpan(0, first.Length).ToArray());
        }
        finally { client.Disconnect("test"); }
        Assert.AreEqual(0L, budget.Held);
    }

    [TestMethod, Timeout(15000)]
    public async Task OnlyTheSessionTokenCompletesTheUdpQueue()
    {
        var server = EMI.NetUDP.NetUDPService.Service.GetNewServer();
        var client = EMI.NetUDP.NetUDPService.Service.GetNewClient();
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var session = new CancellationTokenSource();
        var budget = new BufferBudget(65536);
        const string address = "127.0.0.1#42694";
        server.StartServer(address);
        try
        {
            var accept = server.AcceptClient(limit.Token);
            Assert.IsTrue(await client.Connect(address, limit.Token));
            var peer = await accept;
            ((ISessionTransport)peer).AttachSession(new PacketPool(budget), session.Token);
            var sending = new BufferBudget(65536);
            ((ITransportFeatures)client).UseBufferBudget(sending);
            ((ISessionTransport)client).AttachSession(new PacketPool(sending), limit.Token);
            using (var read = new CancellationTokenSource())
            {
                var oneRead = peer.ReceivePacketAsync(64, read.Token).AsTask();
                read.Cancel();
                using var empty = await oneRead.WaitAsync(limit.Token);
                Assert.IsTrue(empty.IsEmpty());
            }
            // Five header bytes leave eight or seven spare bytes in several
            // size classes. Also exercise an exact fit and a fragmented packet.
            foreach (bool reliable in new[] { true, false })
            {
                foreach (int length in new[] { 3, 4, 11, 19, 20, 27, 51, 52, 59, 4097 })
                {
                    var bytes = new byte[length];
                    new Random(length).NextBytes(bytes);
                    await client.Send(new EasyArray(bytes), reliable, limit.Token);
                    using var received = await peer.ReceivePacketAsync(8192, session.Token).AsTask().WaitAsync(limit.Token);
                    CollectionAssert.AreEqual(bytes, received.Bytes.AsSpan(0, received.Length).ToArray());
                    if (length < 60) Assert.AreEqual(received.Bytes.LongLength, budget.Held);
                }
            }
            while (sending.Held != 0) await Task.Delay(1, limit.Token);

            var waiting = peer.ReceivePacketAsync(64, session.Token).AsTask();
            Assert.IsFalse(waiting.IsCompleted);
            await session.CancelAsync();
            using var stopped = await waiting.WaitAsync(limit.Token);
            Assert.IsTrue(stopped.IsEmpty());
            Assert.AreEqual(0L, budget.Held);
        }
        finally
        {
            client.Disconnect("test");
            server.StopServer();
        }
    }
}
