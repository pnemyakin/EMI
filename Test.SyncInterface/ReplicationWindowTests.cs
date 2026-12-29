using EMI;
using EMI.Replication;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

public sealed partial class ReplicationTests
{
    private static Task<byte[]> HoldFirstReply(Link link)
    {
        var held = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        link.Intercept = bytes => bytes[0] == 2 && held.TrySetResult(bytes);
        return held.Task;
    }

    [DataTestMethod, Timeout(30000)]
    [DataRow(1, 16, 256)]
    [DataRow(4, 16, 1000)]
    [DataRow(4, 2, 512)]
    public async Task ThousandDoorsProgressWithinEachSubscribersWindow(int window, int pending, int expected)
    {
        int bound = 0;
        await using var w = new World(Manual with { MaxInFlightBatches = window, RecordsPerBatch = 256 },
            bind: true, many: (_, _, _) => ++bound, limits: new() { PendingRequests = pending });
        for (int i = 1; i <= 1000; ++i) w.Host.Replicate(i, i + 1);
        await w.Join();
        await w.Join();
        Assert.AreEqual(2000, bound);
        var a = w.Users[0];
        var b = w.Users[1];
        var held = HoldFirstReply(a.Link);
        var sending = w.Host.FlushAsync();
        var first = await held;
        await Until(() => b.Replica.Count == 1000 && a.Replica.Count >= expected);
        Assert.IsFalse(sending.IsCompleted);
        Assert.AreEqual(expected, a.Replica.Count);
        Assert.AreEqual(1000 - expected, w.Host.PendingCount(a.Peer));
        Assert.AreEqual(0, w.Host.PendingCount(b.Peer));
        a.Link.Intercept = null;
        a.Link.Deliver(first);
        Assert.IsTrue(await sending > 0);
        Assert.AreEqual(1000, a.Replica.Count);
        Assert.IsTrue(a.Replica.TryGet(1000, out var item));
        Assert.AreEqual(1001, item.State);
        await IMovementRpc.Remote(a.Client, item.AddressFor(IMovementRpc.Description())).Open();
        await Until(() => w.Server.BufferedBytes == 0);
    }

    [TestMethod, Timeout(15000)]
    public async Task CancellationDrainsAdmittedRequestsAndPreservesQueue()
    {
        await using var w = new World(Manual with { MaxInFlightBatches = 2, RecordsPerBatch = 1 });
        await w.Join();
        var a = w.Users.Single();
        for (int i = 1; i <= 4; ++i) w.Host.Replicate(i, i);
        using var stop = new CancellationTokenSource();
        var held = HoldFirstReply(a.Link);
        var sending = w.Host.FlushAsync(stop.Token);
        var reply = await held;
        await Until(() => a.Replica.Count == 2);
        stop.Cancel();
        Assert.IsFalse(sending.IsCompleted);
        a.Link.Intercept = null;
        a.Link.Deliver(reply);
        await Assert.ThrowsExceptionAsync<OperationCanceledException>(() => sending);
        Assert.AreEqual(2, w.Host.PendingCount(a.Peer));
        Assert.IsTrue(await w.Host.FlushAsync() > 0);
        Assert.AreEqual(4, a.Replica.Count);
    }

    [TestMethod, Timeout(15000)]
    public async Task SeveralInterfacesHavePrivateAddressesAndRetireTogether()
    {
        await using var w = new World(bind: true, many: (peer, key, bindings) =>
            bindings.Add(IBuilderRpc.Bind(peer, (id, generation, sender) =>
                Task.FromResult(key == new EntityKey(id, generation) && sender == peer), key.Id)));
        await w.Join();
        await w.Join();
        var a = w.Users[0];
        var b = w.Users[1];
        // Occupy a different address on just one connection.
        using var extra = IBuilderRpc.Bind(a.Peer, (_, _, _) => Task.FromResult(false), 303);
        var key = w.Host.Replicate(5, 6, visibility: Visibility.Selective);
        w.Host.Show(a.Peer, key);
        w.Host.Show(b.Peer, key);
        await w.Host.FlushAsync();
        Assert.IsTrue(a.Replica.TryGet(key.Id, out var first));
        Assert.IsTrue(b.Replica.TryGet(key.Id, out var second));
        Assert.AreEqual(first.Address, first.AddressFor(IMovementRpc.Description()));
        Assert.ThrowsException<KeyNotFoundException>(() => first.AddressFor(IChatRpc.Description()));
        var address = first.AddressFor(IBuilderRpc.Description());
        var other = second.AddressFor(IBuilderRpc.Description());
        Assert.AreNotEqual(address, other);
        var builder = IBuilderRpc.Remote(a.Client, address);
        var movement = IMovementRpc.Remote(a.Client, first.Address);
        Assert.IsTrue(await builder.TryDemolish(key.Id, key.Generation));
        await movement.Open();
        w.Host.Set(key, 9);
        await w.Host.FlushAsync();
        Assert.IsTrue(a.Replica.TryGet(key.Id, out var updated));
        Assert.AreEqual(address, updated.AddressFor(IBuilderRpc.Description()));
        w.Host.Hide(a.Peer, key);
        await Rejected(movement.Open(), RpcError.HandlerNotRegistered);
        await Rejected(builder.TryDemolish(key.Id, key.Generation), RpcError.HandlerNotRegistered);
        Assert.IsTrue(await IBuilderRpc.Remote(b.Client, other).TryDemolish(key.Id, key.Generation));
        w.Host.Show(a.Peer, key);
        await w.Host.FlushAsync();
        Assert.IsTrue(a.Replica.TryGet(key.Id, out var renewed));
        Assert.AreNotEqual(address, renewed.AddressFor(IBuilderRpc.Description()));
        w.Host.Destroy(key);
        await Rejected(IBuilderRpc.Remote(b.Client, other).TryDemolish(key.Id, key.Generation), RpcError.HandlerNotRegistered);
    }

    [TestMethod, Timeout(15000)]
    public async Task BindingAnotherSubscriberPreservesChangesForTheFirst()
    {
        ReplicaHost<int, int>? host = null;
        int shown = 0;
        await using var w = new World(bind: true, many: (_, key, _) =>
        {
            if (++shown == 2) host!.Set(key, 99);
        });
        host = w.Host;
        var key = host.Replicate(42, 0);
        await w.Join();
        await host.FlushAsync();
        await w.Join();
        await host.FlushAsync();
        foreach (var user in w.Users)
        {
            Assert.IsTrue(user.Replica.TryGet(key.Id, out var item));
            Assert.AreEqual(99, item.State);
            Assert.AreEqual(2L, item.Revision);
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task ReplacingObjectDuringBindingRetiresHandlesAndPreservesTheNewGeneration()
    {
        ReplicaHost<int, int>? host = null;
        RpcBinding? stale = null;
        EntityKey replacement = default;
        await using var w = new World(many: (client, key, bindings) =>
        {
            if (stale != null) return;
            stale = IBuilderRpc.Bind(client, (_, _, _) => Task.FromResult(true), key.Id);
            bindings.Add(stale);
            host!.Destroy(key);
            replacement = host.Replicate(20, 42, key.Id);
        });
        host = w.Host;
        await w.Join();
        Assert.ThrowsException<InvalidOperationException>(() => host.Replicate(10, 0, 9));
        Assert.IsTrue(stale != null && !stale.Active);
        Assert.IsTrue(host.Contains(replacement));
        await host.FlushAsync();
        Assert.IsTrue(w.Users[0].Replica.TryGet(9, out var item));
        Assert.AreEqual(replacement, item.Key);
        Assert.AreEqual(42, item.State);
    }

    [TestMethod, Timeout(15000)]
    public async Task FailedGroupBindingRollsBackAllHandlesAndCanRetry()
    {
        bool fail = true;
        var handles = new List<RpcBinding>();
        await using var w = new World(many: (client, key, bindings) =>
        {
            var handle = IBuilderRpc.Bind(client, (_, _, _) => Task.FromResult(true), key.Id);
            handles.Add(handle);
            bindings.Add(handle);
            if (fail && handles.Count == 2) throw new InvalidOperationException("No second handler");
        });
        await w.Join();
        var a = w.Users.Single();
        for (int i = 0; i < 2; ++i)
            w.Host.AddToGroup(w.Host.Replicate(1, 2, visibility: Visibility.Selective), 5);
        Assert.ThrowsException<InvalidOperationException>(() => w.Host.Subscribe(a.Peer, 5));
        Assert.IsTrue(handles.Count == 2 && handles.All(h => !h.Active));
        Assert.AreEqual(0, w.Host.PendingCount(a.Peer));
        fail = false;
        w.Host.Subscribe(a.Peer, 5);
        await w.Host.FlushAsync();
        Assert.AreEqual(2, a.Replica.Count);
        await a.Client.CloseAsync();
        await Until(() => w.Host.Subscribers == 0 && handles.All(h => !h.Active));
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(true)]
    [DataRow(false)]
    public async Task RespectsTheTighterSenderBudgetBeforeEnqueuing(bool global)
    {
        var narrow = new RpcLimits { SendBytes = 64 };
        await using var w = new World(limits: global ? null : narrow,
            serverLimits: global ? new ServerOptions { Limits = narrow } : null);
        await w.Join();
        var a = w.Users.Single();
        a.Link.Peer.Sent.Clear();
        for (int i = 0; i < 7; ++i) w.Host.Replicate(1, i);
        var held = HoldFirstReply(a.Link);
        var sending = w.Host.FlushAsync();
        var first = await held;
        Assert.AreEqual(2, a.Replica.Count);
        Assert.AreEqual(5, w.Host.PendingCount(a.Peer));
        a.Link.Intercept = null;
        a.Link.Deliver(first);
        await sending;
        Assert.AreEqual(7, a.Replica.Count);
        Assert.AreEqual(4, a.Link.Peer.Sent.Count);
        Assert.IsTrue(a.Link.Peer.Sent.All(packet => packet.Length <= 64));
    }

    [TestMethod, Timeout(15000)]
    public async Task OutstandingPeersReleaseSharedRequestCapacityOnDisconnect()
    {
        await using var w = new World(Manual with { RecordsPerBatch = 1 },
            serverLimits: new() { Limits = new() { PendingRequests = 1 } });
        await w.Join();
        await w.Join();
        var a = w.Users[0];
        var b = w.Users[1];
        for (int i = 0; i < 3; ++i) w.Host.Replicate(1, i);
        var held = HoldFirstReply(a.Link);
        var first = w.Host.FlushAsync(a.Peer);
        await held;
        var second = w.Host.FlushAsync(b.Peer);
        Assert.IsFalse(second.IsCompleted);
        await a.Replica.DisposeAsync();
        await first;
        await second;
        Assert.AreEqual(3, b.Replica.Count);
        Assert.IsTrue(b.Client.IsConnect);
        Assert.AreEqual(1, w.Host.Subscribers);
    }

    [TestMethod, Timeout(15000)]
    public async Task CompletingPeerDoesNotWaitBehindNextUsersReceipt()
    {
        await using var w = new World(serverLimits: new() { Limits = new() { PendingRequests = 1 } });
        await w.Join();
        await w.Join();
        var a = w.Users[0];
        var b = w.Users[1];
        w.Host.Replicate(1, 2);
        var holdA = HoldFirstReply(a.Link);
        var holdB = HoldFirstReply(b.Link);
        var first = w.Host.FlushAsync(a.Peer);
        var packet = await holdA;
        var second = w.Host.FlushAsync(b.Peer);
        Assert.IsFalse(second.IsCompleted);
        a.Link.Deliver(packet);
        var waiting = await holdB;
        await first.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.IsFalse(second.IsCompleted);
        b.Link.Deliver(waiting);
        await second;
    }

    [TestMethod, Timeout(15000)]
    public async Task EarlierPauseReceiptsCannotUndoANewerReady()
    {
        await using var w = new World(Manual with { MaxInFlightBatches = 4, RecordsPerBatch = 1 });
        await w.Join(new() { StorageReady = false, MaxStagedRecords = 1 });
        var a = w.Users.Single();
        for (int i = 1; i <= 4; ++i) w.Host.Replicate(5, i);
        a.Link.Sent.Clear();
        var held = HoldFirstReply(a.Link);
        var sending = w.Host.FlushAsync();
        var first = await held;
        await Until(() => a.Link.Sent.Count == 4 && a.Replica.RefreshRequired);
        Assert.IsFalse(sending.IsCompleted);
        a.Link.Intercept = null;
        await a.Replica.SetStorageReadyAsync(true);
        a.Link.Deliver(first);
        await sending;
        Assert.IsFalse(a.Replica.RefreshRequired);
        Assert.IsTrue(await w.Host.FlushAsync() > 0);
        Assert.AreEqual(4, a.Replica.Count);
        Assert.AreEqual(0, w.Host.PendingCount(a.Peer));
        Assert.IsTrue(a.Replica.TryGet(4, out var item) && item.State == 4);
    }

    [TestMethod, Timeout(15000)]
    public async Task ReusingAnIdWithPendingReceiptsDoesNotRestoreTheOldBinding()
    {
        await using var w = new World(Manual with { MaxInFlightBatches = 4, RecordsPerBatch = 1 }, bind: true);
        await w.Join();
        var a = w.Users.Single();
        var key = w.Host.Replicate(5, 1, 200);
        for (int i = 0; i < 3; ++i) w.Host.Replicate(4, i);
        var held = HoldFirstReply(a.Link);
        var sending = w.Host.FlushAsync();
        var first = await held;
        await Until(() => a.Replica.Count == 4);
        Assert.IsTrue(a.Replica.TryGet(key.Id, out var old));
        w.Host.Destroy(key);
        var next = w.Host.Replicate(6, 3, 200);
        a.Link.Intercept = null;
        a.Link.Deliver(first);
        await sending;
        await w.Host.FlushAsync();
        Assert.AreEqual(4, a.Replica.Count);
        Assert.IsTrue(a.Replica.TryGet(key.Id, out var updated));
        Assert.AreEqual(next, updated.Key);
        Assert.AreNotEqual(old.Address, updated.Address);
        await Rejected(IMovementRpc.Remote(a.Client, old.Address).Open(), RpcError.HandlerNotRegistered);
        await IMovementRpc.Remote(a.Client, updated.Address).Open();
    }
}
