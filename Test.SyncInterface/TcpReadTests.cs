using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using EMI.NetTCP;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.SyncInterface;

[TestClass]
public sealed class TcpReadTests
{
    private static async Task Exercise(Func<NetTCPClient, TcpClient, CancellationToken, Task> test)
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var receiver = new NetTCPClient();
        var connecting = receiver.Connect($"127.0.0.1#{((IPEndPoint)listener.LocalEndpoint).Port}", limit.Token);
        using var source = await listener.AcceptTcpClientAsync(limit.Token);
        Assert.IsTrue(await connecting);
        try { await test(receiver, source, limit.Token); }
        finally { receiver.Disconnect("test"); }
    }

    private static byte[] Frame(byte[] bytes, uint? sequence = null, int? total = null)
    {
        int kind = total != null ? 0x4000 : sequence != null ? 0x8000 : 0;
        int prefix = total != null ? 10 : sequence != null ? 6 : 2;
        var frame = new byte[prefix + bytes.Length];
        BinaryPrimitives.WriteUInt16LittleEndian(frame, (ushort)(kind | bytes.Length));
        if (sequence is uint id) BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(2), id);
        if (total is int size) BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(6), size);
        bytes.CopyTo(frame, prefix);
        return frame;
    }

    [TestMethod, Timeout(15000)]
    public Task CombinedAndSplitSegmentsKeepPacketOwnershipAndOrdering() => Exercise(async (receiver, source, token) =>
    {
        var stream = source.GetStream();
        var random = new Random(992);
        byte[] Bytes(int n)
        {
            var bytes = new byte[n];
            random.NextBytes(bytes);
            return bytes;
        }

        // Adjacent headers can straddle a read, even the extended fragment headers.
        var first = Bytes(13);
        var large = Bytes(8192 + 19);
        var middle = Bytes(3);
        var tail = new[] { 1, 2, 126, 127, 128, 129, 253, 254, 255, 256, 257, 509, 510, 511, 512, 513, 8192 }
            .Select(Bytes).ToArray();
        byte[][] frames = [Frame(first), Frame(large[..8192], 82, large.Length), Frame(middle),
            Frame(large[8192..], 82), .. tail.Select(body => Frame(body))];
        var bytes = frames.SelectMany(f => f).ToArray();
        int[] chunks = [1, 2, 17, 1, 1, 2, 733, 8191, 7, 237];
        async Task Write()
        {
            int p = 0;
            foreach (int n in chunks)
            {
                await stream.WriteAsync(bytes.AsMemory(p, n), token);
                p += n;
                await Task.Yield();
            }
            await stream.WriteAsync(bytes.AsMemory(p), token);
        }
        var writing = Write();
        using var held = await receiver.ReceivePacketAsync(10000, token);
        foreach (var expected in new[] { middle, large }.Concat(tail))
        {
            using var next = await receiver.ReceivePacketAsync(10000, token);
            Assert.AreEqual(expected.Length, next.Length);
            CollectionAssert.AreEqual(expected, next.Bytes.AsSpan(0, next.Length).ToArray());
        }
        await writing;
        Assert.AreEqual(first.Length, held.Length);
        CollectionAssert.AreEqual(first, held.Bytes.AsSpan(0, held.Length).ToArray());
    });

    [TestMethod, Timeout(15000)]
    public Task AlreadyBufferedFramesRespectCancellationAndTheCurrentLimit() => Exercise(async (receiver, source, token) =>
    {
        byte[] bytes = [.. Frame([1]), .. Frame([2]), .. Frame(new byte[17])];
        await source.GetStream().WriteAsync(bytes, token);
        using var first = await receiver.ReceivePacketAsync(1024, token);
        Assert.AreEqual((byte)1, first.Bytes[0]);
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        try
        {
            using var unexpected = await receiver.ReceivePacketAsync(1024, cancelled.Token);
            Assert.Fail("Cancelled receive consumed a packet");
        }
        catch (OperationCanceledException) { }
        using var second = await receiver.AcceptPacket(1, token);
        Assert.AreEqual((byte)2, second.Bytes[0]);
        await Assert.ThrowsExceptionAsync<InvalidDataException>(async () =>
        {
            using var unexpected = await receiver.ReceivePacketAsync(16, token);
        });
    });

    [DataTestMethod, Timeout(15000)]
    [DataRow(1)]
    [DataRow(3)]
    [DataRow(9)]
    [DataRow(13)]
    public Task TruncatedHeaderOrBodyEndsTheConnection(int length) => Exercise(async (receiver, source, token) =>
    {
        var data = Frame([1, 2, 3, 4], 4, 8);
        await source.GetStream().WriteAsync(data.AsMemory(0, length), token);
        source.Client.Shutdown(SocketShutdown.Send);
        await Assert.ThrowsExceptionAsync<EndOfStreamException>(async () =>
        {
            using var unexpected = await receiver.ReceivePacketAsync(1024, token);
        });
        Assert.IsFalse(receiver.IsConnect);
    });
}
