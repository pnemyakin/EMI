using EMI;
using EMI.Handshake;
using EMI.MyException;
using EMI.Replication;
using EMI.Replication.Migration;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using SmartPackager;
using SmartPackager.Generated;
using static Test.SyncInterface.SessionTests;

[assembly: PackRoot(typeof(Test.SyncInterface.WorldState), "World")]

namespace Test.SyncInterface;

public struct WorldState
{
    public long Door;
    public long Generation;
    public int Position;
    public int Ammo;
    public byte[] House;
}

[TestClass]
public sealed class MigrationTests
{
    private static readonly Roster Players = new(8, new Participant(1, true), new(2, true), new(3, true));
    private static readonly HostSession Session = Players.Session(Guid.Parse("1180ea81-0a35-43ff-bf92-9b06d7167351"), 1);
    private static readonly ReplicaSchema<int, int> Doors = new("world-doors", Test_SyncInterfacePacks.Number, Test_SyncInterfacePacks.Number);
    private static readonly NetworkConfiguration Game = new NetworkConfigurationBuilder()
        .AddModule(EMI.Generated.Test_SyncInterfaceContracts.Instance).AddModule(Doors).AddModule(WorldArchive.Contracts).Build();

    private static WorldImage<WorldState> Image(int revision = 42, int position = 2)
    {
        byte[] house = new byte[128 * 1024];
        new Random(7).NextBytes(house);
        return WorldImage<WorldState>.Capture(Session, revision, Game, Test_SyncInterfacePacks.World,
            new WorldState { Door = 77, Generation = 8, Position = position, Ammo = 10, House = house });
    }
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(4);
    private static HostCandidate[] Candidates(WorldHead head) => [new(2, true, head), new(3, true, head)];

    [TestMethod, Timeout(20000)]
    public async Task GracefulHandoffFromPassiveWorldViaIndependentWitnessAndReconnect()
    {
        var checkpoint = Image(41, 0);
        var witness = new WitnessStore(Players, checkpoint.Head, _ => { });
        var witnessNetwork = new NetworkConfigurationBuilder().AddModule(VoteChannel.Contracts).Build();
        using var lobbyLink = new Loop();
        await using var lobby = new Server(lobbyLink.Service, witnessNetwork, Quiet);
        lobby.Start("lobby");
        await using var voter = new Client(lobbyLink.Service, witnessNetwork, Quiet);
        await voter.Connect("voter");
        var lobbyPeer = await lobby.Accept();
        using var endpoint = VoteChannel.Bind(lobbyPeer, witness.Open((previous, _) => previous.Session == Session));
        var authority = Authority.Lobby(Players, VoteChannel.Connect(voter));
        var original = new CooperativeSession<WorldState>(1, Players, authority, checkpoint);
        using var link = new Loop();
        var options = Quiet with { Migration = Session, MaxPacketAcceptSize = 4096 };
        await using var first = new Server(link.Service, Game, options);
        using var archive = WorldArchive.Publish(first, Players, () => original.Checkpoint);
        using var doors = new ReplicaHost<int,int>(first, Doors);
        var door = doors.Replicate(13, 0, 77);
        first.Start("old");
        await using var guest = new Client(link.Service, Game, Quiet with { AcceptMigration = true });
        await guest.Connect("successor");
        _ = await first.Accept();
        Assert.AreEqual(Session, guest.Settings.Migration);
        using var passive = new ReplicaReceiver<int,int>(guest, Doors, options: new() { Passive = true });
        await passive.ConnectAsync();
        doors.Set(door, 2);
        await Until(() => passive.TryGet(door.Id, out var item) && item.State == 2);
        Assert.IsFalse(passive.IsActive(door.Id));
        checkpoint = Image();
        Assert.IsTrue(await original.ConfirmAsync(checkpoint));
        var copy = await WorldArchive.FetchAsync(guest, Test_SyncInterfacePacks.World, 500000, authority, blockSize: 3001);
        Assert.AreEqual(Players.Hash, copy.Roster.Hash);
        CollectionAssert.AreEqual(checkpoint.Restore().House, copy.Image.Restore().House);
        var successor = new CooperativeSession<WorldState>(2, copy.Roster, authority, copy.Image);
        var local = new Dictionary<long, string> { [1] = "graphics high", [2] = "graphics low" };
        var accepted = new TaskCompletionSource<Server>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var newLink = new Loop();
        Server? newHost = null;
        ReplicaHost<int,int>? restored = null;
        Client? returning = null;
        int changed = 0;
        original.HostChanged += e => { Assert.AreEqual(42L, e.WorldRevision); Interlocked.Increment(ref changed); };
        successor.HostChanged += _ => Interlocked.Increment(ref changed);
        var candidates = Candidates(checkpoint.Head);
        try
        {
            var watch = successor.WatchAsync(guest, () => candidates, (plan, _) =>
            {
                Assert.IsTrue(plan.IsHost);
                Assert.AreEqual(2, plan.World.Position);
                newHost = new Server(newLink.Service, Game, Quiet with { Migration = plan.Target.Session });
                restored = new ReplicaHost<int,int>(newHost, Doors, epoch: plan.Target.Session.Epoch);
                restored.Restore(new(plan.World.Door, plan.World.Generation), 42, 13, plan.World.Position);
                newHost.Start("new");
                accepted.SetResult(newHost);
                return Task.FromResult(Reconnected.From(newHost));
            }, Limit);
            bool joined = await original.HandoffAsync(first, candidates, async (plan, token) =>
            {
                var ready = await accepted.Task.WaitAsync(token);
                returning = new Client(newLink.Service, Game, Quiet with { Migration = plan.Target.Session });
                await returning.Connect("former", token);
                _ = await ready.Accept(token);
                return Reconnected.From(returning);
            }, Limit);
            Assert.IsTrue(await watch);
            Assert.IsTrue(joined);
            Assert.AreEqual(2, changed);
            Assert.AreEqual(2L, original.Head.Session.Epoch);
            Assert.AreEqual(2L, original.Head.Session.Host);
            Assert.AreEqual(original.Head, successor.Head);
            Assert.AreEqual("graphics low", local[2]);
            Assert.AreEqual("graphics high", local[1]);
            Assert.IsTrue(restored!.Contains(new(77, 8)));
            Assert.AreEqual(2, restored.Store![77]);
            Assert.IsFalse(await successor.RecoverAsync(1, RecoveryCause.HostLost, candidates, (_, _) =>
                throw new InvalidOperationException(), Limit));
            Assert.AreEqual(2, changed);
            await using var stale = new Client(newLink.Service, Game, Quiet with { Migration = Session });
            var error = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(() => stale.Connect("stale"));
            Assert.AreEqual(HandshakeRejectReason.WrongHostSession, error.Reason);
        }
        finally
        {
            if (returning != null) await returning.DisposeAsync();
            restored?.Dispose();
            if (newHost != null) await newHost.DisposeAsync();
        }
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(false)]
    [DataRow(true)]
    public async Task RequestLostBeforeDeliveryOrAfterCommitNeverReplayed(bool applied)
    {
        using var link = new Loop();
        var start = Image();
        var authority = Authority.Lobby(Players, new WitnessStore(Players, start.Head, _ => { }).Open((_, _) => true));
        var game = new CooperativeSession<WorldState>(2, Players, authority, start);
        var options = Quiet with { Migration = Session };
        await using var host = new Server(link.Service, Game, options);
        host.Start("old");
        await using var guest = new Client(link.Service, Game, options);
        await guest.Connect("guest");
        var peer = await host.Accept();
        var movement = new Movement();
        using var actions = IMovementRpc.Bind(peer, movement);
        var wire = link.Last;
        wire.Intercept = _ => !applied;
        wire.Peer.Intercept = _ => true;
        int notification = 0, repeats = 0;
        game.HostChanged += _ => ++notification;
        var watch = game.WatchAsync(guest, () => Candidates(start.Head), (plan, _) =>
        {
            ++repeats;
            Assert.AreEqual(10, plan.World.Ammo);
            return Task.FromResult(new Reconnected(plan.Target.Session, Game.Hash));
        }, Limit);
        var shot = IMovementRpc.Remote(guest).Shot(1);
        if (applied) await Until(() => movement.Calls.Count == 1);
        else await Until(() => guest.Load.Sending == 0);
        wire.Break("lost host");
        await Assert.ThrowsExceptionAsync<IOException>(() => shot);
        Assert.IsTrue(await watch);
        Assert.AreEqual(1, notification);
        Assert.AreEqual(1, repeats);
        Assert.AreEqual(applied ? 1 : 0, movement.Calls.Count);
        Assert.AreEqual(0, guest.Load.PendingReplies);
        Assert.IsNull(CooperativeSession<WorldState>.Cause(peer));
    }

    [TestMethod, Timeout(15000)]
    public async Task PartialCorruptAndUnconfirmedSnapshotsCannotPromote()
    {
        var start = Image();
        var next = Image(43, 1);
        using var transfer = new WorldTransfer<WorldState>(Test_SyncInterfacePacks.World, next.Head, next.Length, next.Length);
        transfer.Append(0, next.Bytes[..128]);
        Assert.ThrowsException<InvalidDataException>(() => transfer.Finish());
        Assert.ThrowsException<InvalidDataException>(() => transfer.Append(1, next.Bytes[128..]));
        transfer.Append(128, new byte[next.Length - 128]);
        Assert.ThrowsException<InvalidDataException>(() => transfer.Finish());
        var authority = Authority.Lobby(Players, new WitnessStore(Players, start.Head, _ => { }).Open((_, _) => true));
        var game = new CooperativeSession<WorldState>(2, Players, authority, start);
        Assert.IsFalse(await game.ConfirmAsync(next));
        Assert.AreEqual(2, game.Restore().Position);
        Assert.AreEqual(42L, game.Head.Revision);
        int notifications = 0;
        game.HostChanged += _ => ++notifications;
        RecoveryError? failure = null;
        game.RecoveryFailed += error => failure = error;
        Assert.IsFalse(await game.RecoverAsync(1, RecoveryCause.HostLost, [new(2,true,null), new(3,false,start.Head)],
            (_, _) => throw new InvalidOperationException(), Limit));
        Assert.AreEqual(RecoveryFailure.NoCandidate, failure!.Value.Code);
        Assert.IsTrue(game.Paused);
        Assert.IsFalse(await game.RecoverAsync(1, RecoveryCause.HostLost, Candidates(start.Head),
            (_, _) => new TaskCompletionSource<Reconnected>().Task, TimeSpan.FromMilliseconds(100)));
        Assert.AreEqual(RecoveryFailure.Timeout, failure!.Value.Code);
        Assert.AreEqual(0, notifications);
        Assert.AreEqual(start.Head, game.Head);
    }

    [TestMethod, Timeout(15000)]
    public async Task MajorityIsFixedAndConflictingProposalsNeverBothCommit()
    {
        var initial = Image().Head;
        for (int repeat = 0; repeat < 100; ++repeat)
        {
            var voters = Enumerable.Range(1, 3).ToDictionary(i => (long)i, _ =>
                new WitnessStore(Players, initial, _ => { }).Open((_, _) => true));
            var a = Authority.Majority(Players, new Dictionary<long, IMigrationWitness> { [1] = voters[1], [2] = voters[2] });
            var b = Authority.Majority(Players, new Dictionary<long, IMigrationWitness> { [2] = voters[2], [3] = voters[3] });
            var minority = Authority.Majority(Players, new Dictionary<long, IMigrationWitness> { [3] = voters[3] });
            var p = Players.Select(initial, [new(2, true, initial)])!;
            var q = Players.Select(initial, [new(3, true, initial)])!;
            Assert.IsFalse(await minority.TryAdvanceAsync(initial, q));
            var result = await Task.WhenAll(Task.Run(() => a.TryAdvanceAsync(initial, p)),
                Task.Run(() => b.TryAdvanceAsync(initial, q)));
            Assert.AreEqual(1, result.Count(success => success));
            Assert.AreEqual(result[0] ? p : q, await Authority.Majority(Players, voters).ReadAsync());
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task IsolatedHostStopsAdmissionsAndRevokesQueuedCommands()
    {
        var world = Image();
        var witness = new WitnessStore(Players, world.Head, _ => { });
        var authority = Authority.Lobby(Players, witness.Open((_, _) => true));
        var host = new CooperativeSession<WorldState>(1, Players, authority, world);
        using var link = new Loop();
        var options = Quiet with { Migration = Session };
        await using var old = new Server(link.Service, Game, options);
        old.Start("old");
        await using var guest = new Client(link.Service, Game, options);
        await guest.Connect("guest");
        var peer = await old.Accept();
        var pump = new PumpDispatcher();
        var impl = new Movement();
        using var binding = IMovementRpc.Bind(peer, impl, options: new() { Dispatcher = pump });
        Assert.IsTrue(await host.VerifyHostAsync(old, Limit));
        var command = IMovementRpc.Remote(guest).Shot(1);
        await Until(() => pump.PendingCount == 1);
        var replacement = Players.Select(world.Head, Candidates(world.Head))!;
        Assert.IsTrue(await authority.TryAdvanceAsync(world.Head, replacement));
        RecoveryError? stopped = null;
        host.RecoveryFailed += e => stopped = e;
        Assert.IsFalse(await host.VerifyHostAsync(old, Limit));
        Assert.IsTrue(host.Paused && old.IsStopping);
        Assert.AreEqual(RecoveryFailure.NoQuorum, stopped!.Value.Code);
        Assert.ThrowsException<ObjectDisposedException>(() => old.Start("old"));
        await Assert.ThrowsExceptionAsync<IOException>(() => command);
        await guest.Completion;
        Assert.AreEqual(RecoveryCause.HostLost, CooperativeSession<WorldState>.Cause(guest));
        pump.Pump();
        Assert.AreEqual(0, impl.Calls.Count);
        Assert.IsFalse(await host.ConfirmAsync(Image(43)));
        Assert.AreEqual(replacement, witness.Current);
    }

    [TestMethod, Timeout(15000)]
    public async Task DelayedGuestMustFetchTheLatestConfirmedImageAndRecheckAuthority()
    {
        var start = Image();
        var full = Image(43, 7);
        var store = new WitnessStore(Players, start.Head, _ => { });
        var authority = Authority.Lobby(Players, store.Open((_, _) => true));
        var host = new CooperativeSession<WorldState>(1, Players, authority, start);
        var guest = new CooperativeSession<WorldState>(3, Players, authority, start);
        Assert.IsTrue(await host.ConfirmAsync(full));
        var offers = Candidates(full.Head);
        int notifications = 0, applied = 0;
        guest.HostChanged += _ => ++notifications;
        Task<Reconnected> Connect(RecoveryPlan<WorldState> plan, CancellationToken _)
        {
            ++applied;
            Assert.AreEqual(7, plan.World.Position);
            return Task.FromResult(new Reconnected(plan.Target.Session, Game.Hash));
        }
        Assert.IsFalse(await guest.RecoverAsync(1, RecoveryCause.HostLost, offers, Connect, Limit));
        Assert.IsFalse(await guest.RecoverAsync(1, RecoveryCause.HostLost, offers, Connect, Limit,
            fetch: (_, _) => Task.FromResult(start)));
        Assert.AreEqual(0, applied);
        Assert.AreEqual(start.Head, guest.Head);
        Assert.AreEqual(full.Head, store.Current);
        Assert.IsTrue(await guest.RecoverAsync(1, RecoveryCause.HostLost, offers, Connect, Limit,
            fetch: (_, _) => Task.FromResult(full)));
        Assert.AreEqual(1, applied);
        Assert.AreEqual(1, notifications);
        Assert.AreEqual(store.Current, guest.Head);
        Assert.AreEqual(2L, guest.Head.Session.Host);
        Assert.AreEqual(43L, guest.Head.Revision);
        Assert.IsFalse(await host.ConfirmAsync(Image(44)));
        Assert.IsTrue(host.Paused);
    }

    private sealed class LostReply(IMigrationWitness source) : IMigrationWitness
    {
        internal readonly TaskCompletionSource Saved = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ValueTask<WorldHead?> ReadAsync(CancellationToken token) => source.ReadAsync(token);
        public async ValueTask<bool> CompareExchangeAsync(WorldHead expected, WorldHead next, CancellationToken token)
        {
            if (!await source.CompareExchangeAsync(expected, next, token)) return false;
            Saved.TrySetResult();
            await Task.Delay(Timeout.Infinite, token);
            return false;
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task AmbiguousCommitLocksHostAndDoesNotBlockRecoveryDeadline()
    {
        var start = Image();
        var store = new WitnessStore(Players, start.Head, _ => { });
        var witness = new LostReply(store.Open((_, _) => true));
        var host = new CooperativeSession<WorldState>(1, Players, Authority.Lobby(Players, witness), start);
        using var cancellation = new CancellationTokenSource();
        var commit = host.ConfirmAsync(Image(43), cancellation.Token);
        await witness.Saved.Task;
        RecoveryError? failure = null;
        host.RecoveryFailed += reason => failure = reason;
        Assert.IsFalse(await host.RecoverAsync(1, RecoveryCause.HostLost, Candidates(start.Head),
            (_, _) => throw new InvalidOperationException(), TimeSpan.FromMilliseconds(50)));
        Assert.AreEqual(RecoveryFailure.Timeout, failure!.Value.Code);
        await cancellation.CancelAsync();
        try { await commit; Assert.Fail("Cancelled commit accepted"); }
        catch (OperationCanceledException) { }
        Assert.IsTrue(host.Paused);
        Assert.AreEqual(43L, store.Current.Revision);
        Assert.AreEqual(42L, host.Head.Revision);
    }

    [TestMethod, Timeout(15000)]
    public async Task SupersededEpochCannotFinishReconnection()
    {
        var start = Image();
        var store = new WitnessStore(Players, start.Head, _ => { });
        var authority = Authority.Lobby(Players, store.Open((_, _) => true));
        var game = new CooperativeSession<WorldState>(3, Players, authority, start);
        int events = 0;
        game.HostChanged += _ => ++events;
        var active = await game.RecoverAsync(1, RecoveryCause.HostLost, Candidates(start.Head), async (plan, token) =>
        {
            var next = Players.Select(plan.Target, [new(3, true, plan.Target)])!;
            Assert.IsTrue(await authority.TryAdvanceAsync(plan.Target, next, token));
            return new Reconnected(plan.Target.Session, plan.Target.ContractHash);
        }, Limit);
        Assert.IsFalse(active);
        Assert.AreEqual(0, events);
        Assert.AreEqual(3L, store.Current.Session.Epoch);
        Assert.IsTrue(game.Paused);
    }
}
