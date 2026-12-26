using System.Runtime.CompilerServices;
using EMI;

namespace Test.NetTCP;

[TestClass]
public sealed class SendAccountingTests
{
    // Hold the real writer to observe an exact queue depth without depending on socket buffers.
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_write")]
    private static extern ref SemaphoreSlim Writer(NetTCPClient client);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_pendingBytes")]
    private static extern ref long Pending(NetTCPClient client);

    [DataTestMethod, Timeout(15000)]
    [DataRow(65536, false)]
    [DataRow(65537, false)]
    [DataRow(98304, true)]
    [DataRow(262144, true)]
    public async Task CancellationRemovesOnlyUnwrittenBytes(int bytes, bool afterFirstSegment)
    {
        var env = new TestService();
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(limit.Token);
        using var data = new PacketBuffer(bytes);
        data.Bytes.AsSpan(0, bytes).Clear();
        try
        {
            Assert.IsTrue(env.Connect(NetTCPService.Service, 30000));
            var sender = (NetTCPClient)env.Client1;
            var gate = Writer(sender);
            await gate.WaitAsync(limit.Token);
            var sending = sender.Send(data, true, cancel.Token);
            try
            {
                Assert.AreEqual((long)bytes, Volatile.Read(ref Pending(sender)));
                Assert.AreEqual(Math.Clamp(2f - bytes / 65536f, .02f, 1f), sender.DeliveredRate);
                if (afterFirstSegment)
                {
                    // Queue behind the first writer, ahead of the second segment.
                    var next = gate.WaitAsync(limit.Token);
                    gate.Release();
                    await next;
                    Assert.AreEqual(bytes - 8192L, Volatile.Read(ref Pending(sender)));
                }
                cancel.Cancel();
                try { await sending; Assert.Fail("Cancelled send completed successfully"); }
                catch (OperationCanceledException) when (cancel.IsCancellationRequested) { }
                Assert.IsFalse(limit.IsCancellationRequested);
                Assert.IsFalse(sender.IsConnect);
                Assert.AreEqual(DisconnectCode.GuaranteeLost, sender.FailureCode);
                Assert.AreEqual(0L, Volatile.Read(ref Pending(sender)));
                Assert.AreEqual(1f, sender.DeliveredRate);
            }
            finally
            {
                cancel.Cancel();
                gate.Release();
                try { await sending; } catch (OperationCanceledException) { }
            }
        }
        finally { env.Stop(); }
    }

    [TestMethod, Timeout(15000)]
    public async Task ConcurrentShortAndSegmentedWritesDrainTheQueue()
    {
        var env = new TestService();
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = limit.Token;
        using var small = new PacketBuffer(37);
        using var large = new PacketBuffer(128 * 1024 + 17);
        small.Bytes.AsSpan(0, small.Length).Fill(17);
        large.Bytes.AsSpan(0, large.Length).Fill(27);
        try
        {
            Assert.IsTrue(env.Connect(NetTCPService.Service, 30000));
            var sender = (NetTCPClient)env.Client1;
            var gate = Writer(sender);
            await gate.WaitAsync(token);
            var writing = Task.WhenAll(sender.Send(large, true, token), sender.Send(small, true, token));
            long queued = Volatile.Read(ref Pending(sender));
            gate.Release();
            var first = env.Client2.AcceptPacket(large.Length, token);
            var second = env.Client2.AcceptPacket(large.Length, token);
            await Task.WhenAll(writing, first, second);
            using var a = await first;
            using var b = await second;
            Assert.AreEqual((long)small.Length + large.Length, queued);
            Assert.AreEqual(0L, Volatile.Read(ref Pending(sender)));
            Assert.AreEqual(1f, sender.DeliveredRate);
            Assert.AreNotEqual(a.Length, b.Length);
            foreach (var packet in new[] { a, b })
            {
                var sent = packet.Length == small.Length ? small : large;
                Assert.IsTrue(packet.Bytes.AsSpan(0, packet.Length).SequenceEqual(sent.Bytes.AsSpan(0, sent.Length)));
            }
        }
        finally { env.Stop(); }
    }
}
