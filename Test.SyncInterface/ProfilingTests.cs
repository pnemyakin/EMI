#if EMI_PROFILE
using EMI;
using EMI.Batching;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass, DoNotParallelize]
public sealed class ProfilingTests
{
    [DataTestMethod, Timeout(15000)]
    [DataRow(1)]
    [DataRow(100)]
    public async Task ExactlyOneDecodePerPlayerUpdate(int count)
    {
        await using var p = new Pair();
        await p.Open();
        var players = Enumerable.Range(1, count).Select(_ => new Movement()).ToArray();
        var bindings = players.Select((player, index) => IMovementRpc.Bind(p.Local, player, index + 1)).ToArray();
        using var trace = NetworkProfiler.Start();
        IMovementRpc.Remote(p.Peer, bindings[^1].Address).Move(42, 1, 2, 3);
        await Until(() => players[^1].Calls.Count == 1 && p.Local.Load.Running == 0);
        Check(trace.Stop(), 1, 1, 1);
        Assert.AreEqual(42, players[^1].Calls.Single());
        Assert.IsTrue(players.SkipLast(1).All(p => p.Calls.IsEmpty));
        foreach (var binding in bindings) binding.Dispose();
    }

    [TestMethod, Timeout(40000)]
    public async Task OneHundredClientsLoopGroupAndForward()
    {
        using var loop = new Loop();
        await using var server = new Server(loop.Service, Config, Quiet);
        server.Start("host");
        var clients = new List<Client>();
        var peers = new List<Client>();
        var links = new List<Link>();
        var receivers = new List<Movement>();
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            for (int i = 0; i < 100; ++i)
            {
                var client = new Client(loop.Service, Config, Quiet);
                clients.Add(client);
                await client.Connect("user" + i);
                peers.Add(await server.Accept());
                links.Add(loop.Last.Peer);
                var receiver = new Movement();
                receivers.Add(receiver);
                IMovementRpc.Bind(client, receiver);
            }

            var proxy = IMovementRpc.Broadcast(peers);
            using (var trace = NetworkProfiler.Start())
            {
                foreach (var peer in peers) IMovementRpc.Remote(peer).Move(11, 1, 2, 3);
                await Until(() => receivers.All(r => r.Calls.Count == 1));
                var snapshot = trace.Stop();
                Check(snapshot, 100, 100, 100);
                Assert.AreEqual(0L, snapshot.Connections.Sum(c => c.BodyCopies));
            }
            using (var trace = NetworkProfiler.Start())
            {
                links[0].SendHook = async (data, _, token) =>
                {
                    await hold.Task.WaitAsync(token);
                    links[0].Deliver(data.ToArray());
                };
                proxy.Move(12, 1, 2, 3);
                await Until(() => receivers.Skip(1).All(r => r.Calls.Count == 2));
                Assert.AreEqual(1, receivers[0].Calls.Count);
                Assert.IsTrue(server.BufferedBytes >= 16);
                hold.TrySetResult();
                await Until(() => receivers[0].Calls.Count == 2 && server.BufferedBytes == 0);
                var snapshot = trace.Stop();
                Check(snapshot, 1, 100, 100);
                Assert.AreEqual(0L, snapshot.Connections.Sum(c => c.BodyCopies));
                Assert.AreEqual(0L, snapshot.Connections.Sum(c => c.CopiedBytes));
                Assert.AreEqual(1800L, snapshot.Connections.Sum(c => c.PayloadBytes));
                Assert.IsTrue(snapshot.Connections.All(c => c.WireBytes == null));
                Assert.AreSame(snapshot, trace.Snapshot());
            }
            using (var trace = NetworkProfiler.Start())
            {
                proxy.Aim(14); // independent sequence numbers require per-peer headers
                await Until(() => receivers.All(r => r.Calls.Count == 3) && server.BufferedBytes == 0);
                var snapshot = trace.Stop();
                Check(snapshot, 1, 100, 100, 4);
                Assert.AreEqual(100L, snapshot.Connections.Sum(c => c.BodyCopies));
                Assert.AreEqual(400L, snapshot.Connections.Sum(c => c.CopiedBytes));
            }
            await using var source = new Client(loop.Service, Config, Quiet);
            await source.Connect("source");
            var sender = await server.Accept();
            using var route = sender.Forward(IMovementRpc.Description(), (_, _, _) => peers.Select(p => new ForwardTarget(p)).ToArray());
            using (var trace = NetworkProfiler.Start())
            {
                IMovementRpc.Remote(source).Move(13, 1, 2, 3);
                await Until(() => receivers.All(r => r.Calls.Count == 4) && server.BufferedBytes == 0);
                var snapshot = trace.Stop();
                Check(snapshot, 1, 1, 100);
                Assert.AreEqual(1L, snapshot.Connections.Sum(c => c.BodyCopies));
                Assert.AreEqual(16L, snapshot.Connections.Sum(c => c.CopiedBytes));
                var forward = snapshot.Methods.Single(m => m.Key.Flow == RpcFlow.Forward);
                Assert.AreEqual(100L, forward.Recipients);
                Assert.AreEqual(0L, forward.Packs + forward.Unpacks);
                Assert.AreEqual(101L, snapshot.Connections.Sum(c => c.Frames));
            }
        }
        finally
        {
            hold.TrySetResult();
            await Task.WhenAll(clients.Select(c => c.CloseAsync()));
        }
    }

    private static void Check(ProfileSnapshot data, int packs, int recipients, int receives, long bytes = 16)
    {
        var send = data.Methods.Single(m => m.Key.Flow == RpcFlow.Send);
        var receive = data.Methods.Single(m => m.Key.Flow == RpcFlow.Receive);
        Assert.AreEqual((long)packs, send.Packs);
        Assert.AreEqual(packs * bytes, send.ArgumentBytes);
        Assert.AreEqual((long)recipients, send.Recipients);
        Assert.AreEqual((long)receives, receive.Unpacks);
        Assert.AreEqual(receives * bytes, receive.ArgumentBytes);
    }

    [TestMethod, Timeout(15000)]
    public async Task OneBroadcastCopiesToOneBatchAndOneSharedFallback()
    {
        await using var a = new Pair(Quiet with { Batching = new RpcBatching(1024) });
        await using var b = new Pair(Quiet with { Batching = new RpcBatching(7) });
        await using var c = new Pair(Quiet);
        await a.Open();
        await b.Open();
        await c.Open();
        var game = new Movement();
        using var first = IMovementRpc.Bind(a.Peer, game);
        using var second = IMovementRpc.Bind(b.Peer, game);
        using var third = IMovementRpc.Bind(c.Peer, game);
        var proxy = IMovementRpc.Broadcast([a.Local, b.Local, c.Local]);
        using var trace = NetworkProfiler.Start();
        proxy.Move(42, 1, 2, 3);
        a.Local.Flush();
        await Until(() => game.Calls.Count == 3 && a.Local.Load.Sending == 0 &&
            b.Local.Load.Sending == 0 && c.Local.Load.Sending == 0);
        var snapshot = trace.Stop();
        Check(snapshot, 1, 3, 3);
        Assert.AreEqual(1L, snapshot.Connections.Sum(c => c.BatchedCalls));
        Assert.AreEqual(2L, snapshot.Connections.Sum(c => c.BodyCopies));
        Assert.AreEqual(32L, snapshot.Connections.Sum(c => c.CopiedBytes));
    }

    [TestMethod, Timeout(15000)]
    public async Task LiveAgesBeforeTransportAndDispatcher()
    {
        await using var p = new Pair(Quiet with { Limits = new() { ParallelSends = 1 } });
        await p.Open();
        var pump = new PumpDispatcher();
        var game = new Movement();
        using var h = IMovementRpc.Bind(p.Peer, game, options: new() { Dispatcher = pump });
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        p.Link.SendHook = async (data, _, token) =>
        {
            started.TrySetResult();
            await hold.Task.WaitAsync(token);
            p.Link.Deliver(data.ToArray());
        };
        using var trace = NetworkProfiler.Start();
        try
        {
            p.Proxy.Move(1, 1, 2, 3);
            await started.Task;
            p.Proxy.Move(2, 1, 2, 3);
            await Task.Delay(20);
            var sending = trace.Snapshot().Connections.Single(c => c.ClientId == p.Local.Id);
            Assert.AreEqual(2, sending.Load.Sending);
            Assert.AreEqual(36L, sending.MaxQueuedBytes);
            Assert.IsTrue(sending.OldestOutgoing.TotalMilliseconds >= 10);
            Assert.AreEqual(1L, sending.Frames);
            hold.TrySetResult();
            await Until(() => pump.PendingCount == 2 && p.Local.Load.Sending == 0);
            await Task.Delay(20);
            var pending = trace.Snapshot().Connections;
            var receiving = pending.Single(c => c.ClientId == p.Peer.Id);
            Assert.AreEqual(2, receiving.Load.Queued);
            Assert.IsTrue(receiving.OldestIncoming.TotalMilliseconds >= 10);
            Assert.AreEqual(TimeSpan.Zero, pending.Single(c => c.ClientId == p.Local.Id).OldestOutgoing);
            pump.Pump();
            await Until(() => game.Calls.Count == 2);
            var final = trace.Stop();
            Assert.IsTrue(final.Connections.All(c => c.OldestIncoming == TimeSpan.Zero && c.OldestOutgoing == TimeSpan.Zero));
        }
        finally { hold.TrySetResult(); p.Link.SendHook = null; }
    }

    [TestMethod, Timeout(15000)]
    public async Task ReopenedBatchesAccountForEachProfilingIntervalIndependently()
    {
        await using var p = new Pair(Quiet with { Batching = new RpcBatching(100) });
        await p.Open();
        var receiver = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, receiver);
        var proxy = p.Proxy;
        int sent = 0;
        foreach (int count in new[] { 4, 17, 3 })
        {
            using var trace = NetworkProfiler.Start();
            for (int i = 0; i < count; ++i)
            {
                proxy.Move(++sent, 1, 2, 3);
                p.Local.Flush();
            }
            await Until(() => receiver.Calls.Count == sent && p.Local.Load.Sending == 0);
            var connection = trace.Stop().Connections.Single(c => c.ClientId == p.Local.Id);
            Assert.AreEqual((long)count, connection.BatchedCalls);
            Assert.AreEqual((long)count, connection.Frames);
            Assert.AreEqual((long)count, connection.Flushes[BatchFlush.Manual]);
            Assert.AreEqual((long)count, connection.BatchSizes[1]);
            Assert.AreEqual(TimeSpan.Zero, connection.OldestOutgoing);
            Assert.AreEqual(0L, p.Local.BufferedBytes);
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task BatchAgeRepliesAndReasons()
    {
        await using var p = new Pair(Quiet with { Batching = new RpcBatching(45) });
        await p.Open();
        var game = new Movement();
        using var h = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        using var trace = NetworkProfiler.Start();
        proxy.Move(1, 1, 2, 3);
        await Task.Delay(20);
        var waiting = trace.Snapshot().Connections.Single(c => c.ClientId == p.Local.Id);
        Assert.IsTrue(waiting.OldestOutgoing.TotalMilliseconds >= 10);
        Assert.AreEqual(45L, waiting.MaxQueuedBytes);
        Assert.AreEqual(0L, waiting.Frames);
        proxy.Move(2, 1, 2, 3);
        proxy.Move(3, 1, 2, 3);
        p.Local.Flush();
        await Until(() => game.Calls.Count == 3);
        Assert.AreEqual(10, await proxy.Health(5));
        var snapshot = trace.Stop();
        var connection = snapshot.Connections.Single(c => c.ClientId == p.Local.Id);
        Assert.AreEqual(3L, connection.BatchedCalls);
        Assert.AreEqual(1L, connection.BatchSizes[1]);
        Assert.AreEqual(1L, connection.BatchSizes[2]);
        Assert.AreEqual(TimeSpan.Zero, connection.OldestOutgoing);
        Assert.AreEqual(1L, connection.Flushes[BatchFlush.Manual]);
        Assert.AreEqual(1L, connection.Flushes[BatchFlush.Full]);
        Assert.IsTrue(connection.MaxQueueWait > TimeSpan.FromMilliseconds(10));
        Assert.AreEqual(1L, snapshot.Methods.Single(c => c.Key.Flow == RpcFlow.SendReply).Packs);
        Assert.AreEqual(1L, snapshot.Methods.Single(c => c.Key.Flow == RpcFlow.ReceiveReply).Unpacks);
    }
}
#endif
