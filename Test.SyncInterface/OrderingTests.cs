using System.Collections.Concurrent;
using EMI;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[RpcContract]
public interface ICommands
{
    [Ordered(9)] Task Block(int value);
    [Ordered(10)] Task Shot(int value);
    Task Plain(int value);
}

[TestClass, DoNotParallelize]
public sealed class OrderingTests
{
    private sealed class Commands(ConcurrentQueue<int> order) : ICommands
    {
        public readonly TaskCompletionSource Started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ManualResetEventSlim? Gate;
        public Task Block(int value)
        {
            order.Enqueue(value);
            if (value == 1)
            {
                Started.TrySetResult();
                if (Gate != null && !Gate.Wait(8000)) throw new TimeoutException();
            }
            return Task.CompletedTask;
        }
        public Task Shot(int value) => Block(value);
        public Task Plain(int value) => Block(value);
    }

    private static async Task<(Task First, byte[] Frame)> Hold(Pair p, Func<Task> command)
    {
        var captured = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        p.Link.Intercept = frame => { captured.TrySetResult(frame); return true; };
        var first = command();
        var packet = await captured.Task;
        p.Link.Intercept = null;
        return (first, packet);
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(false)]
    [DataRow(true)]
    public async Task MissingBlockAndSlowHandlerAcrossDispatchers(bool shared)
    {
        await using var p = new Pair();
        await p.Open();
        var order = new ConcurrentQueue<int>();
        var pump = new PumpDispatcher();
        using var release = new ManualResetEventSlim();
        var file = new Commands(order) { Gate = release };
        var game = new Commands(order);
        using var fa = ICommandsRpc.Bind(p.Peer, file, 1, new() { Dispatcher = ThreadPoolDispatcher.Instance });
        using var ga = ICommandsRpc.Bind(p.Peer, game, 2, new() { Dispatcher = pump });
        var f = ICommandsRpc.Remote(p.Local, fa.Address);
        var g = ICommandsRpc.Remote(p.Local, ga.Address);
        var (first, frame) = await Hold(p, () => f.Block(1));
        var second = f.Block(2);
        var a = shared ? g.Block(3) : g.Shot(3);
        var b = shared ? g.Block(4) : g.Shot(4);
        await Until(() => p.Peer.Load.Queued == 3);
        try
        {
            Assert.AreEqual(shared ? 0 : 1, pump.PendingCount);
            p.Link.Deliver(frame);
            p.Link.Deliver(frame);
            await file.Started.Task;
            if (shared)
            {
                Assert.AreEqual(0, pump.Pump());
                Assert.IsFalse(a.IsCompleted || b.IsCompleted);
                CollectionAssert.AreEqual(new[] { 1 }, order.ToArray());
            }
            else
            {
                await Until(() => { pump.Pump(); return a.IsCompleted && b.IsCompleted; });
                CollectionAssert.AreEqual(new[] { 1, 3, 4 }, order.ToArray());
            }
            Assert.IsFalse(second.IsCompleted);
        }
        finally { release.Set(); }
        await Until(() => { pump.Pump(); return b.IsCompleted; });
        await Task.WhenAll(first, second, a, b);
        CollectionAssert.AreEqual(shared ? new[] { 1, 2, 3, 4 } : new[] { 1, 3, 4, 2 }, order.ToArray());
    }

    [TestMethod, Timeout(20000)]
    public async Task InlineGapRecoveryUsesOneSlotWithoutRecursiveDispatch()
    {
        const int count = 1200;
        var options = Quiet with { Limits = new() { RunningCalls = 1 } };
        await using var p = new Pair(options);
        await p.Open();
        var order = new ConcurrentQueue<int>();
        using var binding = ICommandsRpc.Bind(p.Peer, new Commands(order), options: new() { Dispatcher = InlineDispatcher.Instance });
        var proxy = ICommandsRpc.Remote(p.Local);
        var (first, frame) = await Hold(p, () => proxy.Block(1));
        var rest = Enumerable.Range(2, count - 1).Select(i => proxy.Block(i)).ToArray();
        await Until(() => p.Peer.Load.Queued == count - 1);
        Assert.IsTrue(order.IsEmpty);
        p.Link.Deliver(frame);
        await Task.WhenAll(rest.Append(first));
        CollectionAssert.AreEqual(Enumerable.Range(1, count).ToArray(), order.ToArray());
        await Until(() => p.Peer.Load.Running == 0 && p.Peer.Load.QueuedBytes == 0);
    }

    [TestMethod, Timeout(15000)]
    public async Task RevocationAndExplicitBusyBothConsumeTheirSequence()
    {
        await using var p = new Pair(Quiet with { Limits = new() { QueuedCalls = 1 } });
        await p.Open();
        var order = new ConcurrentQueue<int>();
        var pump = new PumpDispatcher();
        using var old = ICommandsRpc.Bind(p.Peer, new Commands(order), 1, new() { Dispatcher = pump });
        using var current = ICommandsRpc.Bind(p.Peer, new Commands(order), 2);
        var proxy = ICommandsRpc.Remote(p.Local, current.Address);
        var first = ICommandsRpc.Remote(p.Local, old.Address).Block(1);
        await Until(() => pump.PendingCount == 1);
        await Rejected(proxy.Block(2), RpcError.RpcBusy);
        old.Dispose();
        await Rejected(first, RpcError.HandlerNotRegistered);
        await proxy.Block(3);
        pump.Pump();
        CollectionAssert.AreEqual(new[] { 3 }, order.ToArray());
        Assert.IsTrue(p.Local.IsConnect && p.Peer.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task DefaultDeliveryDoesNotWaitForAnEarlierMessage()
    {
        await using var p = new Pair();
        await p.Open();
        var order = new ConcurrentQueue<int>();
        using var binding = ICommandsRpc.Bind(p.Peer, new Commands(order));
        var proxy = ICommandsRpc.Remote(p.Local);
        var (first, frame) = await Hold(p, () => proxy.Plain(1));
        await proxy.Plain(2);
        p.Link.Deliver(frame);
        await first;
        CollectionAssert.AreEqual(new[] { 2, 1 }, order.ToArray());
    }
}
