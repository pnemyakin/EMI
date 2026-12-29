using System.Buffers.Binary;
using EMI;
using EMI.Replication;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using SmartPackager;
using SmartPackager.Generated;
using static Test.SyncInterface.SessionTests;

[assembly: PackRoot(typeof(int), "Number")]

namespace Test.SyncInterface;

[RpcContract]
public interface IBuilder
{
    [ToServer] Task<bool> TryDemolish(long id, long generation, Client caller);
}

public sealed partial class ReplicaDoor
{
    [ReplicaConstructor]
    private ReplicaDoor(int kind) => Kind = kind;
    public int Kind { get; }
    [Replicated] public partial int State { get; set; }
}

[TestClass]
public sealed partial class ReplicationTests
{
    private static readonly ReplicaSchema<int, int> Schema = new("doors", Test_SyncInterfacePacks.Number, Test_SyncInterfacePacks.Number);
    private static readonly NetworkConfiguration Configuration = new NetworkConfigurationBuilder()
        .AddModule(EMI.Generated.Test_SyncInterfaceContracts.Instance).AddModule(Schema).Build();
    private static readonly PublicationOptions Manual = new() { Mode = Publication.Manual };

    private sealed class Scene : IReplicaView<int, int>
    {
        internal readonly Dictionary<long, ReplicaDoor> Loaded = [];
        internal readonly List<long> Created = [];
        internal readonly List<(long, Removal)> Released = [];
        public IDisposable? Create(Replica<int, int> replica)
        {
            var door = ReplicaDoor.CreateReplica(replica.Creation);
            door.State = replica.State;
            Loaded.Add(replica.Key.Id, door);
            Created.Add(replica.Key.Id);
            return null;
        }
        public void Update(Replica<int, int> replica) => Loaded[replica.Key.Id].State = replica.State;
        public void Release(EntityKey key, Removal reason)
        {
            Loaded.Remove(key.Id);
            Released.Add((key.Id, reason));
        }
    }

    private sealed class Engine : IReplicaSource<int, int>
    {
        public int Reads;
        public readonly ReplicaDoor Door = ReplicaDoor.CreateReplica(37);
        public void Read(long id, ref SnapshotWriter<int, int> writer)
        {
            ++Reads;
            writer.Write(Door.Kind, Door.State);
        }
    }

    private sealed class World : IAsyncDisposable
    {
        public readonly Loop Loop = new();
        public readonly Server Server;
        public readonly ReplicaHost<int, int> Host;
        public readonly Movement Handler = new();
        public readonly List<(Client Client, Client Peer, ReplicaReceiver<int,int> Replica, Scene Scene, Link Link)> Users = [];
        public World(PublicationOptions? options = null, Engine? engine = null, bool bind = false,
            Action<Client, EntityKey, ReplicaBindings>? many = null, RpcLimits? limits = null, ServerOptions? serverLimits = null)
        {
            Server = new(Loop.Service, Configuration, limits == null ? Quiet : Quiet with { Limits = limits }, serverLimits);
            Host = new(Server, Schema, engine, options ?? Manual)
            {
                BindMany = many,
                Bind = bind ? (client, entity) => IMovementRpc.Bind(client, Handler, entity.Id) : null
            };
            Server.Start("world");
        }
        public async Task Join(ReplicaOptions? options = null)
        {
            var client = new Client(Loop.Service, Configuration, Quiet);
            await client.Connect("user" + Users.Count);
            var peer = await Server.Accept();
            var view = new Scene();
            var replica = new ReplicaReceiver<int, int>(client, Schema, view, options);
            Users.Add((client, peer, replica, view, Loop.Last));
            await replica.ConnectAsync();
        }
        public async ValueTask DisposeAsync()
        {
            foreach (var user in Users)
            {
                user.Replica.Dispose();
                await user.Client.DisposeAsync();
            }
            Host.Dispose();
            await Server.DisposeAsync();
        }
    }

    private sealed class Builder(ReplicaHost<int, int> host) : IBuilder
    {
        internal Client? Permitted;
        public Task<bool> TryDemolish(long id, long generation, Client caller) =>
            Task.FromResult(caller == Permitted && host.Destroy(new(id, generation)));
    }

    [TestMethod, Timeout(15000)]
    public async Task DemolitionIsAnExplicitServerDecisionAndReleasesEverySubscriberOnce()
    {
        await using var w = new World();
        var rules = new Builder(w.Host);
        using var service = IBuilderRpc.Share(w.Server, rules);
        var key = w.Host.Replicate(2, 3);
        await w.Join();
        await w.Join();
        var a = w.Users[0];
        var b = w.Users[1];
        await w.Host.FlushAsync();
        a.Replica.Pump();
        b.Replica.Pump();
        int removed = 0;
        b.Replica.Destroyed += destroyed => { Assert.AreEqual(key, destroyed); ++removed; };
        a.Replica.SetActive(key.Id, false);
        a.Replica.Pump();
        var player = IBuilderRpc.Remote(a.Client);
        Assert.IsFalse(await player.TryDemolish(key.Id, key.Generation));
        Assert.IsTrue(w.Host.Contains(key) && b.Replica.IsActive(key.Id));
        Assert.AreEqual(0, removed);
        rules.Permitted = a.Peer;
        Assert.IsFalse(await IBuilderRpc.Remote(b.Client).TryDemolish(key.Id, key.Generation));
        Assert.IsTrue(await player.TryDemolish(key.Id, key.Generation));
        Assert.IsFalse(await player.TryDemolish(key.Id, key.Generation));
        b.Link.Peer.Sent.Clear();
        await w.Host.FlushAsync();
        b.Link.Peer.Deliver(b.Link.Peer.Sent.Single());
        await Until(() => b.Replica.Count == 0);
        b.Replica.Pump();
        Assert.AreEqual(1, removed);
        Assert.IsFalse(w.Host.Contains(key) || b.Replica.IsActive(key.Id));
        Assert.AreEqual(Removal.Destroyed, b.Scene.Released.Single().Item2);
        Assert.AreEqual(0, a.Replica.Count);
    }

    [TestMethod, Timeout(15000)]
    public async Task LateJoinAndChangeWhileSnapshotIsInFlight()
    {
        await using var w = new World();
        var key = w.Host.Replicate(12, 0);
        w.Host.Set(key, 1);
        await w.Join();
        var user = w.Users[0];
        var held = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        user.Link.Peer.Intercept = bytes => { held.TrySetResult(bytes); return true; };
        var first = w.Host.FlushAsync();
        var packet = await held.Task;
        user.Link.Peer.Intercept = null;
        w.Host.Set(key, 2);
        user.Link.Peer.Deliver(packet);
        await first;
        await w.Host.FlushAsync();
        Assert.AreEqual(1, user.Replica.Pump());
        Assert.AreEqual(12, user.Scene.Loaded[key.Id].Kind);
        Assert.AreEqual(2, user.Scene.Loaded[key.Id].State);
        Assert.AreEqual(1, user.Scene.Created.Count);
        await w.Join(new() { Passive = true });
        await w.Host.FlushAsync();
        var other = w.Users[1];
        Assert.AreEqual(0, other.Replica.Pump());
        Assert.IsTrue(other.Replica.TryGet(key.Id, out var item));
        Assert.AreEqual(2, item.State);
        other.Replica.SetActive(key.Id, true);
        other.Replica.Pump();
        Assert.AreEqual(2, other.Scene.Loaded[key.Id].State);
        other.Replica.SetActive(key.Id, false);
        other.Replica.Pump();
        Assert.AreEqual(Removal.Deactivated, other.Scene.Released.Single().Item2);
        Assert.AreEqual(0L, await w.Host.FlushAsync());
    }

    [TestMethod, Timeout(15000)]
    public async Task OverlappingGroupsReleaseRightsAndStalePacketsCannotHideResubscription()
    {
        await using var w = new World(bind: true);
        var key = w.Host.Replicate(5, 0, 100, Visibility.Selective);
        w.Host.AddToGroup(key, 3);
        w.Host.AddToGroup(key, 7);
        await w.Join();
        var user = w.Users[0];
        w.Host.Subscribe(user.Peer, 3);
        w.Host.Subscribe(user.Peer, 7);
        Assert.AreEqual(1, w.Host.PendingCount(user.Peer));
        await w.Host.FlushAsync();
        user.Replica.Pump();
        Assert.IsTrue(user.Replica.TryGet(100, out var old));
        var proxy = IMovementRpc.Remote(user.Client, old.Address);
        await proxy.Open();
        w.Host.Unsubscribe(user.Peer, 3);
        Assert.AreEqual(0L, await w.Host.FlushAsync());
        Assert.IsTrue(user.Replica.IsActive(100));
        user.Link.Peer.Sent.Clear();
        w.Host.Unsubscribe(user.Peer, 7);
        await w.Host.FlushAsync();
        var hidden = user.Link.Peer.Sent.Single();
        await Rejected(proxy.Open(), RpcError.HandlerNotRegistered);
        user.Replica.Pump();
        Assert.IsFalse(user.Replica.TryGet(100, out _));
        w.Host.Set(key, 8);
        Assert.AreEqual(0L, await w.Host.FlushAsync());
        w.Host.Subscribe(user.Peer, 7);
        await w.Host.FlushAsync();
        user.Replica.Pump();
        Assert.IsTrue(user.Replica.TryGet(100, out var fresh));
        Assert.AreNotEqual(old.Subscription, fresh.Subscription);
        Assert.AreNotEqual(old.Address, fresh.Address);
        Assert.AreEqual(8, fresh.State);
        await Rejected(proxy.Open(), RpcError.HandlerNotRegistered);
        await IMovementRpc.Remote(user.Client, fresh.Address).Open();
        // Re-send the old application record under a fresh request and sequence to exercise the receiver epoch check.
        BinaryPrimitives.WriteInt64LittleEndian(hidden.AsSpan(2), 5000);
        BinaryPrimitives.WriteInt64LittleEndian(hidden.AsSpan(10), 4);
        user.Link.Sent.Clear();
        user.Link.Peer.Deliver(hidden);
        await Until(() => user.Link.Sent.Count > 0);
        Assert.IsTrue(user.Replica.TryGet(100, out var stillVisible));
        Assert.AreEqual(fresh, stillVisible);
        Assert.AreEqual(2, w.Handler.Calls.Count);
        Assert.AreEqual(Removal.Hidden, user.Scene.Released.Single().Item2);
    }

    [TestMethod, Timeout(15000)]
    public async Task DestroyDuringLoadIdReuseAndWrongDirection()
    {
        await using var w = new World();
        var old = w.Host.Replicate(8, 3, 5);
        await w.Join();
        await w.Join();
        var a = w.Users[0];
        var b = w.Users[1];
        int removed = 0;
        b.Replica.Destroyed += _ => ++removed;
        await w.Host.FlushAsync();
        a.Replica.Pump();
        Assert.AreEqual(1, b.Replica.PendingViews);
        a.Replica.SetActive(5, false);
        a.Replica.Pump();
        Assert.IsTrue(w.Host.Contains(old));
        Assert.IsTrue(b.Replica.TryGet(5, out _));
        b.Link.Peer.Sent.Clear();
        Assert.IsTrue(w.Host.Destroy(old));
        Assert.IsFalse(w.Host.Destroy(old));
        await w.Host.FlushAsync();
        var destroyed = b.Link.Peer.Sent.Single();
        b.Link.Peer.Deliver(destroyed);
        var next = w.Host.Replicate(7, 42, 5);
        await w.Host.FlushAsync();
        b.Replica.Pump();
        Assert.AreEqual(1, removed);
        Assert.AreEqual(1, b.Scene.Created.Count);
        Assert.AreEqual(42, b.Scene.Loaded[5].State);
        Assert.AreNotEqual(old.Generation, next.Generation);
        Assert.IsFalse(w.Host.Destroy(old));
        a.Link.Deliver(destroyed);
        await a.Peer.Completion.WaitAsync(TimeSpan.FromSeconds(3));
        Assert.AreEqual(DisconnectCode.ProtocolViolation, a.Peer.DisconnectReason!.Code);
        Assert.IsTrue(w.Host.Contains(next));
        Assert.IsTrue(b.Replica.TryGet(5, out var alive));
        Assert.AreEqual(next, alive.Key);
        Assert.AreEqual(1, removed);
    }

    [DataTestMethod, DataRow(0, 2), DataRow(512 * 1024, 1), Timeout(15000)]
    public async Task ManualExternalSourceDoesNoPollingAndTargetsOnlyRequestedPairs(int cacheBytes, int readsPerBroadcast)
    {
        var engine = new Engine();
        await using var w = new World(Manual with { SharedSnapshotBytes = cacheBytes }, engine);
        var key = w.Host.Track(99999, Visibility.Everyone);
        for (int i = 1; i < 20001; ++i) w.Host.Track(i);
        await w.Join();
        await w.Join();
        Assert.AreEqual(0, engine.Reads);
        engine.Door.State = 1;
        engine.Door.State = 2;
        await w.Host.FlushAsync();
        Assert.AreEqual(readsPerBroadcast, engine.Reads);
        var a = w.Users[0];
        var b = w.Users[1];
        engine.Door.State = 3;
        await Task.Delay(50);
        Assert.AreEqual(0L, await w.Host.FlushAsync());
        Assert.AreEqual(readsPerBroadcast, engine.Reads);
        w.Host.Update(a.Peer, key);
        w.Host.Update(a.Peer, key);
        await w.Host.FlushAsync();
        Assert.AreEqual(readsPerBroadcast + 1, engine.Reads);
        Assert.IsTrue(a.Replica.TryGet(key.Id, out var first) && first.State == 3);
        Assert.IsTrue(b.Replica.TryGet(key.Id, out var second) && second.State == 2);
        w.Host.Observe(key, engine.Door);
        engine.Door.State = 4;
        engine.Door.State = 5;
        await w.Host.FlushAsync();
        Assert.AreEqual(2 * readsPerBroadcast + 1, engine.Reads);
        Assert.IsTrue(b.Replica.TryGet(key.Id, out var latest) && latest.State == 5);
        engine.Door.State = 5;
        Assert.AreEqual(0L, await w.Host.FlushAsync());
        Assert.AreEqual(2 * readsPerBroadcast + 1, engine.Reads);
    }

    [TestMethod, Timeout(15000)]
    public async Task BoundedStagingRefreshBytesPriorityAndPump()
    {
        await using var w = new World(Manual with { BatchBytes = 64, BytesPerFlush = 64, RecordsPerBatch = 2 });
        await w.Join(new() { StorageReady = false, MaxStagedRecords = 1 });
        var user = w.Users[0];
        for (int i = 1; i <= 4; ++i)
        {
            var key = w.Host.Replicate(1, i, i, Visibility.Selective);
            w.Host.Show(user.Peer, key, i);
        }
        Assert.IsTrue(await w.Host.FlushAsync() is > 0 and <= 64);
        Assert.IsTrue(user.Replica.RefreshRequired);
        Assert.AreEqual(0, user.Replica.StagedCount);
        Assert.AreEqual(0L, await w.Host.FlushAsync());
        await user.Replica.SetStorageReadyAsync(true);
        Assert.IsTrue(await w.Host.FlushAsync() is > 0 and <= 64);
        Assert.AreEqual(2, user.Replica.Count);
        Assert.AreEqual(1, user.Replica.Pump(1));
        Assert.AreEqual(4L, user.Scene.Created.Single());
        Assert.AreEqual(0, user.Replica.Pump(10, TimeSpan.Zero));
        await w.Host.FlushAsync();
        Assert.AreEqual(3, user.Replica.Pump());
        CollectionAssert.AreEqual(new long[] { 4, 3, 2, 1 }, user.Scene.Created);
        await user.Client.CloseAsync();
        await Until(() => w.Host.Subscribers == 0);
        Assert.AreEqual(0, user.Replica.StagedCount);
        user.Replica.Pump();
        Assert.AreEqual(0, user.Scene.Loaded.Count);
    }

    [TestMethod, Timeout(15000)]
    public async Task OverflowAndDestroyDuringLoadKeepOneNotificationAndNoPayload()
    {
        await using var w = new World();
        await w.Join(new() { StorageReady = false, MaxStagedRecords = 1 });
        var user = w.Users[0];
        var key = w.Host.Replicate(9, 1, 21);
        var removed = new List<EntityKey>();
        user.Replica.Destroyed += removed.Add;
        await w.Host.FlushAsync();
        Assert.AreEqual(1, user.Replica.StagedCount);
        w.Host.Destroy(key);
        await w.Host.FlushAsync();
        Assert.IsTrue(user.Replica.RefreshRequired);
        Assert.AreEqual(0, user.Replica.StagedCount);
        Assert.AreEqual(0, user.Replica.Count);
        var replacement = w.Host.Replicate(5, 2, key.Id);
        await Assert.ThrowsExceptionAsync<OperationCanceledException>(() =>
            user.Replica.SetStorageReadyAsync(true, new CancellationToken(true)));
        Assert.IsTrue(user.Replica.RefreshRequired);
        await user.Replica.SetStorageReadyAsync(true);
        Assert.IsFalse(user.Replica.RefreshRequired);
        await w.Host.FlushAsync();
        Assert.AreEqual(2, user.Replica.Pump());
        Assert.AreEqual(key, removed.Single());
        Assert.AreEqual(key.Id, user.Scene.Created.Single());
        Assert.AreEqual(5, user.Scene.Loaded[key.Id].Kind);
        Assert.IsTrue(user.Replica.TryGet(key.Id, out var item) && item.Key == replacement);
    }

    [TestMethod, Timeout(15000)]
    public async Task UnloadWhileSendingAndResubscribeWithoutClosingConnection()
    {
        await using var w = new World(bind: true);
        await w.Join();
        await w.Join();
        var user = w.Users[0];
        var other = w.Users[1];
        var key = w.Host.Replicate(2, 1);
        await w.Host.FlushAsync();
        user.Replica.Pump();
        Assert.IsTrue(user.Replica.TryGet(key.Id, out var original));
        var proxy = IMovementRpc.Remote(user.Client, original.Address);
        await proxy.Open();
        var held = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        user.Link.Peer.Intercept = bytes => { held.TrySetResult(bytes); return true; };
        w.Host.Set(key, 2);
        var sending = w.Host.FlushAsync();
        var packet = await held.Task;
        user.Link.Peer.Intercept = null;
        await user.Replica.DisposeAsync();
        await sending;
        Assert.AreEqual(1, w.Host.Subscribers);
        Assert.AreEqual(1, user.Replica.Pump());
        Assert.AreEqual(Removal.Disconnected, user.Scene.Released.Single().Item2);
        await Rejected(proxy.Open(), RpcError.HandlerNotRegistered);
        Assert.IsTrue(other.Replica.TryGet(key.Id, out var previous) && previous.State == 2);
        w.Host.Set(key, 3);
        await using var next = new ReplicaReceiver<int,int>(user.Client, Schema, user.Scene);
        await next.ConnectAsync();
        Assert.AreEqual(2, w.Host.Subscribers);
        var fresh = w.Host.FlushAsync();
        user.Link.Peer.Deliver(packet);
        await fresh;
        Assert.AreEqual(1, next.Pump());
        Assert.AreEqual(3, user.Scene.Loaded[key.Id].State);
        Assert.IsTrue(next.TryGet(key.Id, out var latest) && latest.Address != original.Address);
        Assert.IsTrue(other.Replica.TryGet(key.Id, out var untouched) && untouched.State == 3);
        await IMovementRpc.Remote(user.Client, latest.Address).Open();
        await user.Replica.DisposeAsync();
        Assert.AreEqual(2, w.Host.Subscribers);
        await next.DisposeAsync();
        Assert.AreEqual(1, w.Host.Subscribers);
        Assert.IsTrue(user.Client.IsConnect && user.Peer.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task ReplacingBothBindingsNeverReusesOldAddresses()
    {
        await using var w = new World();
        await w.Join();
        var user = w.Users[0];
        Assert.AreEqual(default, w.Host.Address(user.Peer));
        await user.Replica.DisposeAsync();
        w.Host.Dispose();
        using var host = new ReplicaHost<int,int>(w.Server, Schema, options: Manual);
        var address = host.Address(user.Peer);
        Assert.AreNotEqual(default, address);
        await using var next = new ReplicaReceiver<int,int>(user.Client, Schema, user.Scene, authority: address);
        await next.ConnectAsync();
        var key = host.Replicate(1, 42);
        await host.FlushAsync();
        Assert.IsTrue(next.TryGet(key.Id, out var item) && item.State == 42);
        Assert.IsTrue(user.Client.IsConnect);
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(Publication.Immediate)]
    [DataRow(Publication.Interval)]
    public async Task AutomaticPublication(Publication mode)
    {
        await using var w = new World(new() { Mode = mode, Interval = TimeSpan.FromMilliseconds(20) });
        await w.Join();
        var user = w.Users[0];
        var key = w.Host.Replicate(4, 1);
        w.Host.Set(key, 23);
        await Until(() => user.Replica.TryGet(key.Id, out var replica) && replica.State == 23);
        w.Host.Destroy(key);
        await Until(() => user.Replica.Count == 0);
    }
}
