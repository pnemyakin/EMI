using EMI;
using EMI.Replication;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using SmartPackager;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

public sealed partial class ReplicationTests
{
    [DataTestMethod, Timeout(15000)]
    [DataRow(Publication.Immediate)]
    [DataRow(Publication.Interval)]
    public async Task NextPublicationDoesNotWaitForAnEarlierReceipt(Publication mode)
    {
        await using var w = new FieldWorld<int>(Schema, new()
        {
            Mode = mode, Interval = TimeSpan.FromMilliseconds(10), MaxInFlightBatches = 2
        });
        var a = await w.Join();
        var held = HoldFirstReply(a.Link);
        var key = w.Host.Replicate(42, 0);
        byte[] receipt = await held;
        w.Host.Set(key, 1);
        await Until(() => a.View.TryGet(key.Id, out var item) && item.State == 1);
        w.Host.Set(key, 2);
        // Keep the first receipt missing across several ticks. The second receipt
        // has arrived but must not advance the start of the ordered window.
        await Until(() => a.Link.Sent.Count >= 2);
        await Task.Delay(60);
        Assert.AreEqual(1, w.Host.PendingCount(a.Peer));
        Assert.IsTrue(a.View.TryGet(key.Id, out var value) && value.State == 1);
        a.Link.Deliver(receipt);
        await Until(() => a.View.TryGet(key.Id, out var item) && item.State == 2);
    }

    [TestMethod, Timeout(15000)]
    public async Task ConcurrentManualFlushesShareTheConnectionLimitAndKeepTheirOwnReceipts()
    {
        await using var w = new World(Manual with { MaxInFlightBatches = 4 }, limits: new() { PendingRequests = 2 });
        await w.Join();
        var a = w.Users.Single();
        var held = HoldFirstReply(a.Link);
        var key = w.Host.Replicate(42, 0);
        var show = w.Host.FlushAsync(a.Peer);
        var receipt = await held;
        w.Host.Set(key, 1);
        var update = w.Host.FlushAsync(a.Peer);
        await Until(() => a.Replica.TryGet(key.Id, out var item) && item.State == 1);
        Assert.IsFalse(show.IsCompleted);
        Assert.IsFalse(update.IsCompleted);
        w.Host.Set(key, 2);
        using var stop = new CancellationTokenSource();
        var blocked = w.Host.FlushAsync(a.Peer, cancellation: stop.Token);
        stop.Cancel();
        await Assert.ThrowsExceptionAsync<OperationCanceledException>(async () => await blocked);
        Assert.AreEqual(1, w.Host.PendingCount(a.Peer));
        a.Link.Deliver(receipt);
        Assert.IsTrue(await show > await update);
        Assert.IsTrue(await w.Host.FlushAsync(a.Peer) > 0);
        Assert.IsTrue(a.Replica.TryGet(key.Id, out var final) && final.State == 2);
    }

    [TestMethod, Timeout(15000)]
    public async Task IndependentUpdatesSurviveLossAndReorderingWithoutAFreeRequestSlot()
    {
        var schema = ReplicaPlayer.CreateSchema("motion", Packager.Create<int>()).WithLatestUpdates();
        await using var w = new FieldWorld<ReplicaPlayer.NetworkState>(schema, new()
        {
            Mode = Publication.Interval, Interval = TimeSpan.FromMilliseconds(10),
            MaxInFlightBatches = 1, SettleDelay = TimeSpan.FromSeconds(30)
        });
        var a = await w.Join();
        var held = HoldFirstReply(a.Link);
        var player = new ReplicaPlayer { X = 1, Y = -3 };
        var key = w.Host.ReplicateModel(99, player);
        var receipt = await held;
        var wire = a.Link.Peer;
        var lost = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        wire.SendHook = (packet, reliable, _) =>
        {
            if (reliable || !lost.TrySetResult(packet.ToArray())) wire.Deliver(packet.ToArray());
            return default;
        };
        player.X = 10;
        byte[] delayed = await lost.Task;
        player.Y = 20;
        await Until(() => a.View.TryGet(key.Id, out var value) && value.State.Y == 20);
        Assert.IsTrue(a.View.TryGet(key.Id, out var fresh) && fresh.State.X == 10 && fresh.Revision == 3);
        wire.Deliver(delayed);
        a.Link.Deliver(receipt);
        // Seal now, without waiting for the 30 second timeout.
        Assert.IsTrue(await w.Host.FlushAsync(a.Peer) > 0);
        Assert.IsTrue(a.View.TryGet(key.Id, out var final) && final.State == player.CaptureState());
        Assert.AreEqual(0, w.Host.PendingCount(a.Peer));
        w.Host.Destroy(key);
        await Until(() => a.View.Count == 0);
        var next = w.Host.Replicate(77, new ReplicaPlayer { X = 70 }.CaptureState(), id: key.Id);
        await Until(() => a.View.TryGet(key.Id, out var value) && value.Key == next);
        wire.Deliver(delayed);
        await w.Host.FlushAsync(a.Peer);
        Assert.IsTrue(a.View.TryGet(key.Id, out var newer) && newer.Key == next && newer.State.X == 70);
    }

    // Keep the real publication timer, but let the test choose when a change has
    // been quiet long enough. A busy test machine cannot accidentally skip a preview.
    private sealed class QuietClock : TimeProvider
    {
        private long _time;
        public override long TimestampFrequency => 1000;
        public override long GetTimestamp() => Volatile.Read(ref _time);
        internal void Advance(long milliseconds) => Interlocked.Add(ref _time, milliseconds);
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(Publication.Immediate)]
    [DataRow(Publication.Interval)]
    public async Task DroppingEveryPreviewStillDeliversFinalStateAndRetirement(Publication mode)
    {
        var clock = new QuietClock();
        await using var w = new FieldWorld<int>(Schema.WithLatestUpdates(), new()
        {
            Mode = mode, Interval = TimeSpan.FromMilliseconds(10), SettleDelay = TimeSpan.FromMilliseconds(50),
            MaxPendingPerPeer = 1, TimeProvider = clock
        });
        var a = await w.Join();
        int dropped = 0;
        var wire = a.Link.Peer;
        wire.SendHook = (packet, reliable, _) =>
        {
            if (reliable) wire.Deliver(packet.ToArray());
            else Interlocked.Increment(ref dropped);
            return default;
        };
        var key = w.Host.Replicate(7, 0, visibility: Visibility.Selective);
        w.Host.Show(a.Peer, key);
        await Until(() => a.View.Count == 1);
        w.Host.Set(key, 1);
        await Until(() => Volatile.Read(ref dropped) == 1);
        clock.Advance(40);
        w.Host.Set(key, 2);
        await Until(() => Volatile.Read(ref dropped) == 2);
        clock.Advance(50);
        await Until(() => a.View.TryGet(key.Id, out var value) && value.State == 2);
        Assert.AreEqual(2, dropped);
        w.Host.Set(key, 3);
        await Until(() => Volatile.Read(ref dropped) == 3);
        w.Host.Hide(a.Peer, key);
        await Until(() => a.View.Count == 0);
        w.Host.Show(a.Peer, key);
        await Until(() => a.View.TryGet(key.Id, out var value) && value.State == 3);
        w.Host.Destroy(key);
        await Until(() => a.View.Count == 0);
        Assert.AreEqual(0, w.Host.PendingCount(a.Peer));
    }

    [TestMethod, Timeout(15000)]
    public async Task ReliableRemovalWaitsForLocalSendCapacityWithoutDisconnecting()
    {
        await using var w = new FieldWorld<int>(Schema.WithLatestUpdates(),
            new() { Mode = Publication.Immediate }, limits: new() { SendQueue = 1 });
        var a = await w.Join();
        var key = w.Host.Replicate(42, 0);
        await Until(() => a.View.Count == 1 && a.Peer.Load.Sending == 0);
        var wire = a.Link.Peer;
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var preview = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var errors = new System.Collections.Concurrent.ConcurrentQueue<Exception>();
        w.Host.PublicationFailed += (_, error) => errors.Enqueue(error);
        wire.SendHook = async (packet, reliable, token) =>
        {
            if (reliable) wire.Deliver(packet.ToArray());
            else
            {
                preview.TrySetResult();
                await hold.Task.WaitAsync(token);
            }
        };
        try
        {
            w.Host.Set(key, 1);
            await preview.Task;
            w.Host.Destroy(key);
            await Task.Delay(50);
            Assert.AreEqual(1, w.Host.PendingCount(a.Peer));
            Assert.AreEqual(1, a.View.Count);
            Assert.IsTrue(errors.IsEmpty && a.Peer.IsConnect);
        }
        finally { hold.TrySetResult(); }
        await Until(() => a.View.Count == 0);
        Assert.IsTrue(errors.IsEmpty && a.Peer.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task LatestIsPartOfContractAndManualFlushIsReliable()
    {
        var latest = Schema.WithLatestUpdates();
        Assert.AreNotEqual(NetworkConfiguration.Create(Schema).ContractHashes["EMI.Replication/doors"],
            NetworkConfiguration.Create(latest).ContractHashes["EMI.Replication/doors"]);
        await using var w = new FieldWorld<int>(latest);
        var a = await w.Join();
        var key = w.Host.Replicate(1, 1);
        await w.Host.FlushAsync();
        var held = HoldFirstReply(a.Link);
        w.Host.Set(key, 2);
        var sending = w.Host.FlushAsync();
        var receipt = await held;
        Assert.IsFalse(sending.IsCompleted);
        a.Link.Deliver(receipt);
        Assert.IsTrue(await sending > 0);
        Assert.IsTrue(a.View.TryGet(key.Id, out var value) && value.State == 2);
    }
}
