using EMI;
using EMI.Replication;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using SmartPackager;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[ReplicaState]
public sealed partial class ReplicaPlayer
{
    [Replicated] public partial int X { get; set; }
    [Replicated] public partial int Health { get; set; }
    [Replicated] public partial int Y { get; set; }
    [Replicated] public partial int Armor { get; set; }
    public string? ServerOnly { get; set; }
}

[ReplicaState]
public sealed partial class ReplicaFlags
{
    [Replicated, PackRange(0, 3)] public partial int Flag { get; set; }
    [Replicated] public partial byte Mode { get; set; }
}

[ReplicaState]
public sealed partial class ReplicaInventory
{
    [Replicated] public partial int[]? First { get; set; }
    [Replicated] public partial int[]? Second { get; set; }
    [Replicated] public partial string? Label { get; set; }
    [Replicated] public partial int Score { get; set; }
}

[ReplicaState]
internal sealed partial class RemotePlayer
{
    [Replicated] public partial int Y { get; set; }
    [Replicated] public partial int Armor { get; set; }
    [Replicated] public partial int X { get; set; }
    [Replicated] public partial int Health { get; set; }
}

[ReplicaState]
internal sealed partial class ExistingPlayer
{
    [Replicated(Manual = true)] public int X, Y;
    [Replicated(Manual = true)] public int Armor { get; set; }
    [Replicated] public partial int Health { get; set; }
    public int Local;
}

[ReplicaState]
internal sealed partial class PackedPlayer
{
    [Replicated] public partial int Y { get; set; }
    [Replicated] public partial int Armor { get; set; }
    [Replicated] public partial int X { get; set; }
    [Replicated, PackRange(0, ushort.MaxValue)] public partial int Health { get; set; }
}

public sealed partial class ReplicationTests
{
    private sealed class FieldWorld<T> : IAsyncDisposable
    {
        private readonly Loop _wire = new();
        private readonly ReplicaSchema<int, T> _schema;
        private readonly List<Client> _clients = [];
        internal readonly Server Server;
        internal readonly ReplicaHost<int, T> Host;

        internal FieldWorld(ReplicaSchema<int, T> schema, PublicationOptions? options = null,
            IReplicaSource<int, T>? source = null, RpcLimits? limits = null)
        {
            _schema = schema;
            Server = new(_wire.Service, NetworkConfiguration.Create(schema),
                limits == null ? Quiet : Quiet with { Limits = limits });
            Host = schema.Host(Server, options ?? Manual, source);
            Server.Start("world");
        }

        internal async Task<(Client Local, Client Peer, ReplicaReceiver<int, T> View, Link Link)> Join(
            ReplicaOptions? options = null, NetworkOptions? network = null)
        {
            var client = new Client(_wire.Service, Server.Configuration, network ?? Quiet);
            _clients.Add(client);
            await client.Connect("user" + _clients.Count);
            var peer = await Server.Accept();
            var view = _schema.Receiver(client, options: options);
            await view.ConnectAsync();
            _wire.Last.Sent.Clear();
            _wire.Last.Peer.Sent.Clear();
            return (client, peer, view, _wire.Last);
        }

        public async ValueTask DisposeAsync()
        {
            Host.Dispose();
            foreach (var client in _clients) await client.DisposeAsync();
            await Server.DisposeAsync();
        }
    }

    private static FieldWorld<ReplicaPlayer.NetworkState> Players(PublicationOptions? options = null) =>
        new(ReplicaPlayer.CreateSchema("players", Packager.Create<int>()), options);

    [TestMethod, Timeout(15000)]
    public async Task SelectedPropertiesCoalesceAndPackOnlyWhenSmaller()
    {
        await using var w = Players();
        var a = await w.Join();
        var player = new ReplicaPlayer { X = 1, Y = -3, Health = 10, Armor = 7, ServerOnly = "private" };
        Assert.AreEqual(16, ReplicaPlayer.NetworkState.Codec.FixedSize);
        Assert.AreEqual(1UL, ReplicaPlayer.Fields.Armor);
        Assert.AreEqual(2UL, ReplicaPlayer.Fields.Health);
        var key = w.Host.ReplicateModel(99, player);
        Assert.AreEqual(40L, await w.Host.FlushAsync());
        player.ServerOnly = "still private";
        player.Health = 10;
        Assert.AreEqual(0L, await w.Host.FlushAsync());
        player.Health = 11;
        player.Health = 12;
        Assert.AreEqual(24L, await w.Host.FlushAsync());
        Assert.IsTrue(a.View.TryGet(key.Id, out var updated));
        Assert.AreEqual(99, updated.Creation);
        Assert.AreEqual(3L, updated.Revision);
        Assert.AreEqual(player.CaptureState(), updated.State);
        player.X = 100;
        player.Y = 200;
        Assert.AreEqual(28L, await w.Host.FlushAsync());
        ++player.X;
        ++player.Y;
        ++player.Health;
        ++player.Armor;
        Assert.AreEqual(34L, await w.Host.FlushAsync());
        Assert.IsTrue(a.View.TryGet(key.Id, out var all));
        Assert.AreEqual(player.CaptureState(), all.State);
        Assert.ThrowsException<ArgumentOutOfRangeException>(() => w.Host.MarkDirty(key, 0));
        Assert.ThrowsException<ArgumentOutOfRangeException>(() => w.Host.MarkDirty(key, 16));
        Assert.ThrowsException<InvalidOperationException>(() => w.Host.Set(key, default));
        Assert.IsTrue(w.Host.Destroy(key));
        ++player.Health;
        Assert.AreEqual(16L, await w.Host.FlushAsync());
        Assert.AreEqual(0, a.View.Count);
    }

    [TestMethod, Timeout(15000)]
    public async Task PerPeerBaseSurvivesLateJoinTargetedUpdatesAndOverlappingReceipts()
    {
        await using var w = Players();
        var player = new ReplicaPlayer { X = 100 };
        var key = w.Host.ReplicateModel(1, player);
        var a = await w.Join();
        await w.Host.FlushAsync();
        player.Health = 10;
        var held = HoldFirstReply(a.Link);
        var pending = w.Host.FlushAsync(a.Peer);
        var reply = await held;
        var b = await w.Join();
        player.Armor = 20;
        Assert.AreEqual(40, await w.Host.FlushAsync(b.Peer));
        player.X = 300;
        Assert.AreEqual(24, await w.Host.FlushAsync(b.Peer));
        Assert.IsFalse(pending.IsCompleted);
        a.Link.Intercept = null;
        a.Link.Deliver(reply);
        Assert.AreEqual(24, await pending);
        Assert.AreEqual(28, await w.Host.FlushAsync(a.Peer));
        Assert.IsTrue(a.View.TryGet(key.Id, out var first));
        Assert.IsTrue(b.View.TryGet(key.Id, out var second));
        Assert.AreEqual(player.CaptureState(), first.State);
        Assert.AreEqual(player.CaptureState(), second.State);
        w.Host.Update(a.Peer, key);
        Assert.AreEqual(34, await w.Host.FlushAsync(a.Peer));
        player.Y = 301;
        Assert.AreEqual(24, await w.Host.FlushAsync(a.Peer));
        Assert.AreEqual(34, await w.Host.FlushAsync(b.Peer));
        Assert.IsTrue(b.View.TryGet(key.Id, out var latest));
        Assert.AreEqual(player.CaptureState(), latest.State);
    }

    [TestMethod, Timeout(15000)]
    public async Task UnknownBaseRequestsFullRefreshWithoutPartialMerge()
    {
        await using var w = Players();
        var a = await w.Join();
        var model = new ReplicaPlayer { X = 2 };
        var key = w.Host.ReplicateModel(1, model);
        await w.Host.FlushAsync();
        model.Y = 5;
        await w.Host.FlushAsync();
        model.Health = 33;
        // The small record ends in base, mask, length and one Int32. Base 1 is valid but stale.
        a.Link.Peer.Intercept = packet => { packet[^7] = 1; return false; };
        Assert.AreEqual(24L, await w.Host.FlushAsync());
        a.Link.Peer.Intercept = null;
        Assert.IsTrue(a.View.TryGet(key.Id, out var old));
        Assert.AreEqual(0, old.State.Health);
        Assert.AreEqual(5, old.State.Y);
        Assert.AreEqual(1, w.Host.PendingCount(a.Peer));
        Assert.AreEqual(40L, await w.Host.FlushAsync());
        Assert.IsTrue(a.View.TryGet(key.Id, out var current));
        Assert.AreEqual(model.CaptureState(), current.State);
        Assert.IsTrue(a.Local.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task StagedPatchesApplyInOrderAndOverflowRestoresFullModel()
    {
        await using var w = Players();
        var a = await w.Join(new() { StorageReady = false, MaxStagedRecords = 2 });
        var player = new ReplicaPlayer { Health = 3 };
        var key = w.Host.ReplicateModel(2, player);
        await w.Host.FlushAsync();
        player.Health = 7;
        Assert.AreEqual(24L, await w.Host.FlushAsync());
        Assert.AreEqual(2, a.View.StagedCount);
        await a.View.SetStorageReadyAsync(true);
        Assert.IsTrue(a.View.TryGet(key.Id, out var current));
        Assert.AreEqual(7, current.State.Health);
        await a.View.SetStorageReadyAsync(false);
        for (int i = 0; i < 3; ++i)
        {
            ++player.Armor;
            await w.Host.FlushAsync();
        }
        Assert.IsTrue(a.View.RefreshRequired);
        player.Y = -55;
        Assert.AreEqual(0L, await w.Host.FlushAsync());
        await a.View.SetStorageReadyAsync(true);
        Assert.AreEqual(40L, await w.Host.FlushAsync());
        Assert.IsTrue(a.View.TryGet(key.Id, out var refreshed));
        Assert.AreEqual(player.CaptureState(), refreshed.State);
    }

    [TestMethod, Timeout(15000)]
    public async Task TinyChangesFallBackToFullStateAndKeepRangeValidation()
    {
        await using var w = new FieldWorld<ReplicaFlags.NetworkState>(ReplicaFlags.CreateSchema("flags", Packager.Create<int>()));
        var a = await w.Join();
        var model = new ReplicaFlags { Mode = 42 };
        var key = w.Host.ReplicateModel(1, model);
        Assert.AreEqual(2, ReplicaFlags.NetworkState.Codec.FixedSize);
        await w.Host.FlushAsync();
        model.Flag = 2;
        Assert.AreEqual(20L, await w.Host.FlushAsync());
        model.Flag = 4;
        await Assert.ThrowsExceptionAsync<InvalidDataException>(() => w.Host.FlushAsync());
        Assert.IsTrue(a.View.TryGet(key.Id, out var previous));
        Assert.AreEqual(2, previous.State.Flag);
        model.Flag = 3;
        await w.Host.FlushAsync();
        Assert.IsTrue(a.View.TryGet(key.Id, out var latest));
        Assert.AreEqual(model.CaptureState(), latest.State);
    }

    [TestMethod, Timeout(15000)]
    public async Task SharedGraphStaysAliasedAndUnchangedVariableDataIsNotSent()
    {
        await using var w = new FieldWorld<ReplicaInventory.NetworkState>(
            ReplicaInventory.CreateSchema("inventory", Packager.Create<int>()));
        var a = await w.Join();
        int[] items = [1, 2, 3];
        var model = new ReplicaInventory { First = items, Second = items, Label = new string('x', 2048) };
        var key = w.Host.ReplicateModel(9, model);
        Assert.IsTrue(await w.Host.FlushAsync() > 2048);
        model.Score = 11;
        Assert.AreEqual(24L, await w.Host.FlushAsync());
        items[2] = 5;
        w.Host.MarkDirty(key, ReplicaInventory.Fields.First);
        Assert.IsTrue(await w.Host.FlushAsync() < 64);
        Assert.IsTrue(a.View.TryGet(key.Id, out var latest));
        Assert.AreEqual(5, latest.State.First![2]);
        Assert.AreSame(latest.State.First, latest.State.Second);
        Assert.AreEqual(11, latest.State.Score);
        Assert.AreEqual(model.Label, latest.State.Label);
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(6, 0)]   // empty mask
    [DataRow(6, 16)]  // unknown field
    [DataRow(7, 2)]   // base >= revision
    [DataRow(5, 5)]   // body extends past packet
    [DataRow(11, 128)] // overlong / invalid identifier with following zero
    public async Task InvalidSecondRecordDoesNotPublishFirst(int fromEnd, int value)
    {
        await using var w = Players();
        var a = await w.Join();
        var one = new ReplicaPlayer { X = 1 };
        var two = new ReplicaPlayer { X = 2 };
        var key = w.Host.ReplicateModel(1, one);
        w.Host.ReplicateModel(2, two);
        await w.Host.FlushAsync();
        var error = new TaskCompletionSource<(Exception Error, int X)>(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Local.LocalError += ex =>
        {
            if (a.View.TryGet(key.Id, out var item)) error.TrySetResult((ex, item.State.X));
        };
        a.Link.Peer.Intercept = bytes =>
        {
            if ((bytes[0] & 63) != 1) return false;
            bytes[^fromEnd] = (byte)value;
            if (fromEnd == 11) bytes[^10] = 0;
            return false;
        };
        ++one.X;
        ++two.X;
        try { await w.Host.FlushAsync(); }
        catch (IOException) { }
        var observed = await error.Task;
        Assert.AreEqual(1, observed.X);
        Assert.IsInstanceOfType(observed.Error, typeof(InvalidDataException));
        await a.Local.Completion;
        Assert.AreEqual(DisconnectCode.ProtocolViolation, a.Local.DisconnectReason?.Code);
    }

    [TestMethod, Timeout(15000)]
    public async Task CollectionBudgetCoversEntireBatchAndARefusedBatchCanBeRetried()
    {
        await using var w = new FieldWorld<ReplicaInventory.NetworkState>(
            ReplicaInventory.CreateSchema("inventory", Packager.Create<int>()));
        var a = await w.Join(network: Quiet with { MaxCollectionBytes = 16 });
        var one = new ReplicaInventory { First = [1, 2, 3, 4], Label = null };
        var two = new ReplicaInventory { First = [5, 6, 7, 8], Label = null };
        w.Host.ReplicateModel(1, one);
        w.Host.ReplicateModel(2, two);
        await Rejected(w.Host.FlushAsync(), RpcError.RpcBusy);
        Assert.AreEqual(0, a.View.Count);
        Assert.AreEqual(2, w.Host.PendingCount(a.Peer));
        Assert.IsTrue(a.Local.IsConnect);
        Assert.IsTrue(await w.Host.FlushAsync(a.Peer, 60) is > 0 and <= 60);
        Assert.AreEqual(1, a.View.Count);
        await w.Host.FlushAsync();
        Assert.AreEqual(2, a.View.Count);
    }

    [TestMethod, Timeout(15000)]
    public async Task ExternalMaskKeepsUnmarkedValuesLocalAndSupportsIndependentFullRefresh()
    {
        await using var w = Players();
        var a = await w.Join();
        var b = await w.Join();
        var key = w.Host.Replicate(9, new ReplicaPlayer.NetworkState(Armor: 7, Health: 3, X: 4, Y: 5));
        await w.Host.FlushAsync();
        w.Host.Store![key.Id] = w.Host.Store[key.Id] with { X = 80, Y = -1 };
        w.Host.MarkDirty(key, ReplicaPlayer.Fields.X);
        Assert.AreEqual(48L, await w.Host.FlushAsync());
        Assert.IsTrue(a.View.TryGet(key.Id, out var change));
        Assert.AreEqual(80, change.State.X);
        Assert.AreEqual(5, change.State.Y);
        w.Host.Update(b.Peer, key);
        await w.Host.FlushAsync();
        Assert.IsTrue(b.View.TryGet(key.Id, out var full));
        Assert.AreEqual(-1, full.State.Y);
        Assert.IsTrue(a.View.TryGet(key.Id, out var untouched));
        Assert.AreEqual(5, untouched.State.Y);
    }

    [TestMethod]
    public void SchemaDependsOnFieldsAndTheirCodecsInsteadOfSourceOrdering()
    {
        var number = Packager.Create<int>();
        var first = NetworkConfiguration.Create(ReplicaPlayer.CreateSchema("player", number));
        var equivalent = NetworkConfiguration.Create(RemotePlayer.CreateSchema("player", number));
        var compact = NetworkConfiguration.Create(PackedPlayer.CreateSchema("player", number));
        var existing = NetworkConfiguration.Create(ExistingPlayer.CreateSchema("player", number));
        Assert.AreEqual(first.Hash, existing.Hash);
        Assert.AreEqual(first.Hash, equivalent.Hash);
        Assert.AreNotEqual(first.Hash, compact.Hash);
        Assert.AreNotEqual(first.ContractHashes["EMI.Replication/player"], compact.ContractHashes["EMI.Replication/player"]);
        Assert.AreEqual(RemotePlayer.Fields.Health, ReplicaPlayer.Fields.Health);
    }

    private sealed class PlayerStorage : IReplicaSource<int, ReplicaPlayer.NetworkState>
    {
        internal readonly ReplicaPlayer Player = new() { Armor = 7 };
        internal int Reads;
        internal Action? AfterSnapshot;
        public void Read(long id, ref SnapshotWriter<int, ReplicaPlayer.NetworkState> writer)
        {
            ++Reads;
            writer.Write(10, Player.CaptureState());
            Interlocked.Exchange(ref AfterSnapshot, null)?.Invoke();
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task ObservedExternalModelReusesTheEncodedPatchAndReleasesItsSubscription()
    {
        var storage = new PlayerStorage();
        await using var w = new FieldWorld<ReplicaPlayer.NetworkState>(
            ReplicaPlayer.CreateSchema("players", Packager.Create<int>()), source: storage);
        var a = await w.Join();
        var b = await w.Join();
        var key = w.Host.Track(99, Visibility.Everyone);
        w.Host.Observe(key, storage.Player);
        Assert.AreEqual(0, storage.Reads);
        await w.Host.FlushAsync();
        Assert.AreEqual(1, storage.Reads);
        storage.Player.Health = 10;
        storage.Player.Health = 11;
        Assert.AreEqual(48L, await w.Host.FlushAsync());
        Assert.AreEqual(2, storage.Reads);
        Assert.IsTrue(a.View.TryGet(99, out var first) && first.State.Health == 11);
        Assert.IsTrue(b.View.TryGet(99, out var second) && second.State.Health == 11);
        Assert.AreEqual(3L, first.Revision);
        w.Host.Destroy(key);
        w.Host.Track(99, Visibility.Everyone);
        await w.Host.FlushAsync();
        storage.Player.Health = 12;
        Assert.AreEqual(0L, await w.Host.FlushAsync());
        Assert.AreEqual(3, storage.Reads);
    }

    [TestMethod, Timeout(15000)]
    public async Task EditAtTheEndOfAnExternalReadSurvivesItsOwnPublication()
    {
        var storage = new PlayerStorage();
        await using var w = new FieldWorld<ReplicaPlayer.NetworkState>(
            ReplicaPlayer.CreateSchema("players", Packager.Create<int>()), source: storage);
        var a = await w.Join();
        var key = w.Host.Track(10, Visibility.Everyone);
        w.Host.Observe(key, storage.Player);
        storage.AfterSnapshot = () => storage.Player.Health = 15;
        await w.Host.FlushAsync();
        await w.Host.FlushAsync();
        Assert.IsTrue(a.View.TryGet(key.Id, out var initial));
        Assert.AreEqual(15, initial.State.Health);
        Assert.AreEqual(2L, initial.Revision);
        storage.Player.X = 3;
        storage.AfterSnapshot = () => storage.Player.Y = 20;
        await w.Host.FlushAsync();
        await w.Host.FlushAsync();
        Assert.IsTrue(a.View.TryGet(key.Id, out var item));
        Assert.AreEqual(storage.Player.CaptureState(), item.State);
        Assert.AreEqual(4L, item.Revision);
    }

    [TestMethod, Timeout(15000)]
    public async Task RevokingVisibilityInsideReadDiscardsTheUnpublishedSnapshot()
    {
        var storage = new PlayerStorage();
        await using var w = new FieldWorld<ReplicaPlayer.NetworkState>(
            ReplicaPlayer.CreateSchema("players", Packager.Create<int>()), source: storage);
        var a = await w.Join();
        var key = w.Host.Track(10);
        w.Host.Show(a.Peer, key);
        storage.AfterSnapshot = () => w.Host.Hide(a.Peer, key);
        Assert.AreEqual(0L, await w.Host.FlushAsync());
        Assert.AreEqual(0, a.View.Count);
        Assert.AreEqual(0, w.Host.PendingCount(a.Peer));
        w.Host.Show(a.Peer, key);
        await w.Host.FlushAsync();
        Assert.AreEqual(1, a.View.Count);
        storage.AfterSnapshot = () => w.Host.Destroy(key);
        w.Host.MarkDirty(key);
        await w.Host.FlushAsync();
        await w.Host.FlushAsync();
        Assert.AreEqual(0, a.View.Count);
    }

    [TestMethod, Timeout(15000)]
    public async Task GameFieldsKeepTheirLayoutAndCanMixWithAutomaticProperties()
    {
        await using var w = new FieldWorld<ExistingPlayer.NetworkState>(
            ExistingPlayer.CreateSchema("existing", Packager.Create<int>()));
        var a = await w.Join();
        var model = new ExistingPlayer { X = 4, Y = -1, Health = 3, Armor = 7, Local = 255 };
        var key = w.Host.ReplicateModel(42, model);
        Assert.AreEqual(40L, await w.Host.FlushAsync());
        model.Local = 0;
        model.X = 30;
        model.Y = 20;
        Assert.AreEqual(0L, await w.Host.FlushAsync());
        w.Host.MarkDirty(key, ExistingPlayer.Fields.X | ExistingPlayer.Fields.Y);
        Assert.AreEqual(28L, await w.Host.FlushAsync());
        Assert.IsTrue(a.View.TryGet(key.Id, out var item));
        Assert.AreEqual(model.CaptureState(), item.State);
        ++model.Health;
        model.Armor = 1;
        w.Host.MarkDirty(key, ExistingPlayer.Fields.Armor);
        Assert.AreEqual(28L, await w.Host.FlushAsync());
        Assert.IsTrue(a.View.TryGet(key.Id, out var updated));
        Assert.AreEqual(model.CaptureState(), updated.State);
    }
}
