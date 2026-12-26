using System.Buffers.Binary;
using System.Collections.Concurrent;
using EMI;
using EMI.Batching;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass]
public sealed class BatchOwnershipTests
{
    [TestMethod, Timeout(15000)]
    public async Task ReopeningBothLanesDoesNotChangeOutstandingPackets()
    {
        await using var p = new Pair(Quiet with { Batching = new RpcBatching(100), Limits = new() { ParallelSends = 1 } });
        await p.Open();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var proceed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var frames = new ConcurrentQueue<(bool Reliable, byte[] Bytes)>();
        p.Link.SendHook = async (data, reliable, token) =>
        {
            entered.TrySetResult();
            await proceed.Task.WaitAsync(token);
            frames.Enqueue((reliable, data.ToArray()));
        };

        var proxy = p.Proxy;
        try
        {
            const int count = 64;
            for (int id = 0; id < count; ++id)
            {
                proxy.Move(1000 + id, 1, 2, 3);
                proxy.Preview(2000 + id);
                p.Local.Flush();
                if (id == 0) await entered.Task.WaitAsync(TimeSpan.FromSeconds(3));
            }
            Assert.IsTrue(frames.IsEmpty);
            Assert.AreEqual(2 * count, p.Local.Load.Sending);
            Assert.AreEqual(2L * count * 100, p.Local.Load.SendBytes);
            Assert.AreEqual(0L, p.Local.Load.FastSkipped);
            proceed.TrySetResult();
            await Until(() => p.Local.Load.Sending == 0);
            Assert.AreEqual(0L, p.Local.BufferedBytes);
            Assert.AreEqual(0L, p.Local.Load.SendBytes);
            Assert.AreEqual(2 * count, frames.Count);
            for (int id = 0; id < count; ++id)
            {
                Assert.IsTrue(frames.TryDequeue(out var move));
                Assert.IsTrue(move.Reliable);
                Assert.AreEqual(23, move.Bytes.Length);
                Assert.AreEqual((byte)8, move.Bytes[0]);
                Assert.AreEqual(1000 + id, BinaryPrimitives.ReadInt32LittleEndian(move.Bytes.AsSpan(7)));
                Assert.IsTrue(frames.TryDequeue(out var fast));
                Assert.IsFalse(fast.Reliable);
                Assert.AreEqual(19, fast.Bytes.Length);
                Assert.AreEqual((byte)8, fast.Bytes[0]);
                Assert.AreEqual(1L + id, BinaryPrimitives.ReadInt64LittleEndian(fast.Bytes.AsSpan(7)));
                Assert.AreEqual(2000 + id, BinaryPrimitives.ReadInt32LittleEndian(fast.Bytes.AsSpan(15)));
            }
        }
        finally
        {
            proceed.TrySetResult();
            p.Link.SendHook = null;
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task EachOpenHonorsTheCurrentLimitAndReleasesItsOwnBytes()
    {
        await using var p = new Pair(Quiet with { Batching = new RpcBatching(128) });
        await p.Open();
        var receiver = new Movement();
        using var bind = IMovementRpc.Bind(p.Peer, receiver);
        var proxy = p.Proxy;
        int n = 0;
        foreach (int capacity in new[] { 128, 45, 80, 45, 128 })
        {
            p.Link.MaxMessage = capacity;
            proxy.Move(++n, 1, 2, 3);
            Assert.AreEqual((long)capacity, p.Local.Load.SendBytes);
            Assert.AreEqual(1, p.Local.Load.Sending);
            p.Local.Flush();
            await Until(() => p.Local.Load.Sending == 0 && receiver.Calls.Count == n);
            Assert.AreEqual(0L, p.Local.Load.SendBytes);
            Assert.AreEqual(0L, p.Local.BufferedBytes);
        }
        Assert.IsTrue(p.Link.Sent.All(x => x.Length == 23));
        CollectionAssert.AreEqual(Enumerable.Range(1, n).ToArray(), receiver.Calls.ToArray());
    }

    [TestMethod, Timeout(15000)]
    public async Task RejectedOpenKeepsTheLaneUsableAfterTheQueueDrains()
    {
        await using var p = new Pair(Quiet with { Batching = new RpcBatching(100), Limits = new() { SendQueue = 1 } });
        await p.Open();
        var game = new Movement();
        using var bind = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var proceed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        p.Link.SendHook = async (data, _, token) =>
        {
            entered.TrySetResult();
            await proceed.Task.WaitAsync(token);
            p.Link.Deliver(data.ToArray());
        };
        try
        {
            proxy.Move(1, 1, 2, 3);
            p.Local.Flush();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(3));
            var busy = Assert.ThrowsException<RpcException>(() => proxy.Move(2, 1, 2, 3));
            Assert.AreEqual(RpcError.RpcBusy, busy.Code);
            Assert.AreEqual(100L, p.Local.Load.SendBytes);
        }
        finally
        {
            p.Link.SendHook = null;
            proceed.TrySetResult();
        }
        await Until(() => p.Local.Load.Sending == 0 && game.Calls.Count == 1);
        proxy.Move(3, 1, 2, 3);
        p.Local.Flush();
        await Until(() => p.Local.Load.Sending == 0 && game.Calls.Count == 2);
        Assert.AreEqual(0L, p.Local.BufferedBytes);
        CollectionAssert.AreEqual(new[] { 1, 3 }, game.Calls.ToArray());
    }

    private sealed class CapturePort : IBatchFactory
    {
        internal Client.BatchPort Port = null!;
        public IRpcBatch Create(Client.BatchPort port)
        {
            Port = port;
            return new RpcBatching(100).Create(port);
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task PublicPacketRemainsDisposedAcrossNewOpensAndFlushes()
    {
        var capture = new CapturePort();
        await using var p = new Pair(Quiet with { AcceptBatches = true }, Quiet with { Batching = capture });
        await p.Open();
        var receiver = new Movement();
        using var bind = IMovementRpc.Bind(p.Peer, receiver);
        var proxy = p.Proxy;
        var retired = capture.Port.Open(64, true)!;
        retired.Dispose();
        proxy.Move(1, 1, 2, 3);
        p.Local.Flush();
        await Until(() => p.Local.Load.Sending == 0 && receiver.Calls.Count == 1);

        using var current = capture.Port.Open(64, true)!;
        Assert.AreNotSame(retired, current);
        current.Buffer[1] = 123;
        proxy.Move(2, 1, 2, 3);
        retired.Dispose();
        Assert.ThrowsException<ObjectDisposedException>(() => _ = retired.Buffer.Length);
        Assert.ThrowsException<ObjectDisposedException>(() => retired.Send(5, 1, BatchFlush.Manual));
        Assert.AreEqual((byte)123, current.Buffer[1]);
        Assert.AreEqual(164L, p.Local.Load.SendBytes);
        current.Dispose();
        Assert.AreEqual(100L, p.Local.Load.SendBytes);
        p.Local.Flush();
        await Until(() => p.Local.Load.Sending == 0 && receiver.Calls.Count == 2);
        Assert.AreEqual(0L, p.Local.BufferedBytes);
    }
}
