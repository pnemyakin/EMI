using EMI.Network;
using System.Buffers.Binary;

namespace EMI.Replication;

/// <summary>Authority for one type of entity. Each peer is added by its own authenticated Ready RPC.</summary>
public sealed partial class ReplicaHost<TCreate, TState> : IDisposable
{
    private struct Entity
    {
        internal long Generation, Revision;
        internal bool Everyone;
        internal HashSet<Peer>? Viewers;
        internal HashSet<long>? Groups;
        internal IDisposable? Changes;
    }

    private sealed class Group
    {
        internal readonly HashSet<long> Entities = [];
        internal readonly HashSet<Peer> Peers = [];
    }

    private sealed class View(long subscription, EntityKey entity, ReplicaBindings? bindings, int priority)
    {
        internal readonly EntityKey Entity = entity;
        internal readonly long Subscription = subscription;
        internal readonly ReplicaBindings? Bindings = bindings;
        internal long Requested, Acknowledged;
        internal ulong Dirty;
        internal int InFlight;
        internal int Priority = priority;
        internal int Groups;
        internal bool Explicit;
        internal bool Sent;
        internal Pending? Queued;
        internal LinkedListNode<View>? Settling;
        internal long LastEdit;
    }

    private readonly object _gate = new();
    private readonly BufferBudget _buffers;
    private readonly SemaphoreSlim _slots;
    private SnapshotCache? _snapshots;
    private readonly Dictionary<long, Entity> _entities = [];
    private readonly Dictionary<Client, Peer> _peers = [];
    private readonly Dictionary<long, Group> _groups = [];
    private readonly HashSet<long> _everyone = [];
    private readonly ReplicaSchema<TCreate, TState> _schema;
    private readonly IReplicaSource<TCreate, TState> _source;
    private readonly PublicationOptions _options;
    private readonly IDisposable _service;
    private readonly ITimer? _timer;
    private bool _disposed;
    private long _nextId, _nextGeneration, _nextSubscription, _order;
    public long Epoch { get; }
    public ReplicaStore<TCreate, TState>? Store { get; }
    public int Count { get { lock (_gate) return _entities.Count; } }
    public int Subscribers { get { lock (_gate) return _peers.Count; } }
    public Func<Client, EntityKey, RpcBinding>? Bind { get; init; }
    /// <summary>Bind any additional interfaces for one subscriber. Ownership transfers to the view.</summary>
    public Action<Client, EntityKey, ReplicaBindings>? BindMany { get; init; }
    public event Action<Client, Exception>? PublicationFailed;

    public ReplicaHost(Server server, ReplicaSchema<TCreate, TState> schema,
        IReplicaSource<TCreate, TState>? source = null, PublicationOptions? options = null, long epoch = 1)
    {
        if (epoch <= 0) throw new ArgumentOutOfRangeException(nameof(epoch));
        if (server.Migration is { } migration && migration.Epoch != epoch)
            throw new ArgumentException("Incorrect host epoch");
        Epoch = epoch;
        _schema = schema;
        _buffers = server.Buffers;
        _options = options ?? new();
        _options.Validate();
        int maximum = Math.Min(_options.BatchBytes, _options.BytesPerFlush);
        // Call tag, method index, address, correlation and ordered sequence.
        int slots = server.Budget.RequestWindow((int)Math.Min(int.MaxValue, 25L + server.Configuration.IndexWidth + maximum));
        _slots = new(slots, slots);
        _source = source ?? (Store = new());
        _service = server.Share(new(schema.Protocol, this,
            schema.LatestUpdates
                ? [ReplicaSchema<TCreate, TState>.InvalidDirection, HandleReady, ReplicaSchema<TCreate, TState>.InvalidDirection]
                : [ReplicaSchema<TCreate, TState>.InvalidDirection, HandleReady], static client => client.IsServerSide));
        if (_options.Mode == Publication.Interval || schema.LatestUpdates && _options.Mode == Publication.Immediate)
        {
            var period = _options.Mode == Publication.Interval ? _options.Interval : _options.SettleDelay;
            _timer = _options.TimeProvider.CreateTimer(static o => ((ReplicaHost<TCreate, TState>)o!).Tick(),
                this, period, period);
        }
    }

    /// <summary>Send this address through the game's control contract if replacing the authority mid-connection.</summary>
    public RpcAddress Address(Client client) => client.Inspect(_schema.Protocol)
        .First(b => b.Shared && b.Registered).Address;

    private ValueTask HandleReady(RpcInvocation call)
    {
        long epoch = BinaryPrimitives.ReadInt64LittleEndian(call.Body);
        byte status = call.Body[8];
        var receiver = new RpcAddress(BinaryPrimitives.ReadInt64LittleEndian(call.Body[9..]));
        if (epoch != Epoch || status > 1 || receiver.Value < 0) throw new InvalidDataException("Invalid replication epoch or state");
        call.Decoded(true);
        var client = call.Client;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _peers.TryGetValue(client, out var peer);
            if (status == 0)
            {
                if (peer?.Address == receiver) Detach(peer);
                return default;
            }
            if (peer != null && peer.Address != receiver)
            {
                if (receiver.Value < peer.Address.Value) return default;
                Detach(peer);
                peer = null;
            }
            if (peer == null)
            {
                peer = new Peer(client, _schema.Protocol, receiver, _options);
                _peers.Add(client, peer);
                peer.End = _ => Detach(peer);
                client.Disconnected += peer.End;
                if (!client.IsConnect) { Detach(peer); throw new IOException("Session ended"); }
                try { foreach (long id in _everyone) Begin(peer, id, 0); }
                catch { Detach(peer); throw; }
            }
            ++peer.ReadyVersion;
            peer.Paused = false;
            foreach (var view in peer.Views.Values) Queue(peer, view, Change.Show);
            Schedule(peer);
        }
        return default;
    }

    public EntityKey Replicate(TCreate creation, TState state, long id = 0, Visibility visibility = Visibility.Everyone)
    {
        if (Store == null) throw new InvalidOperationException("Use Track with an external store");
        lock (_gate)
        {
            id = ChooseId(id);
            Store.Add(id, creation, state);
            try { return Add(id, visibility); }
            catch
            {
                // A binding callback can retire this generation and reuse the ID.
                if (!_entities.ContainsKey(id)) Store.Remove(id);
                throw;
            }
        }
    }

    /// <summary>Publish only marked members. Capture on demand and unsubscribe on destruction.</summary>
    public EntityKey ReplicateModel(TCreate creation, IReplicaModel<TState> model, long id = 0,
        Visibility visibility = Visibility.Everyone)
    {
        ArgumentNullException.ThrowIfNull(model);
        if (Store == null || _schema.Fields == null)
            throw new InvalidOperationException("ReplicateModel requires a built-in store and a replica field codec");
        lock (_gate)
        {
            id = ChooseId(id);
            Store.Add(id, creation, default!, model);
            EntityKey key = default;
            try
            {
                key = Add(id, visibility);
                if (model is IReplicaFieldChanges<TState> changes)
                {
                    var entity = Get(key);
                    entity.Changes = WatchFields(key, changes);
                    _entities[id] = entity;
                }
                return key;
            }
            catch
            {
                if (key != default) Destroy(key);
                if (!_entities.ContainsKey(id)) Store.Remove(id);
                throw;
            }
        }
    }

    /// <summary>Register metadata only. The first read happens while preparing a visible snapshot.</summary>
    public EntityKey Track(long id, Visibility visibility = Visibility.Selective)
    {
        if (Store != null) throw new InvalidOperationException("Use Replicate with the built-in store");
        lock (_gate) return Add(ChooseId(id), visibility);
    }

    /// <summary>Install a confirmed world on a fresh successor before admitting the first subscription.</summary>
    public void Restore(EntityKey key, long revision, TCreate creation, TState state,
        Visibility visibility = Visibility.Everyone)
    {
        if (key.Id < 1 || key.Generation < 1 || revision < 1 || !Enum.IsDefined(visibility))
            throw new ArgumentException("Invalid checkpoint record");
        lock (_gate)
        {
            if (_peers.Count != 0) throw new InvalidOperationException("Restore before serving clients");
            ChooseId(key.Id);
            Store?.Add(key.Id, creation, state);
            _entities.Add(key.Id, new Entity { Generation = key.Generation, Revision = revision,
                Everyone = visibility == Visibility.Everyone });
            _nextGeneration = Math.Max(_nextGeneration, key.Generation);
            if (visibility == Visibility.Everyone) _everyone.Add(key.Id);
        }
    }

    private long ChooseId(long id)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(id);
        if (id == 0) do { id = checked(++_nextId); } while (_entities.ContainsKey(id));
        if (_entities.ContainsKey(id)) throw new InvalidOperationException("Entity already registered");
        return id;
    }

    private EntityKey Add(long id, Visibility visibility)
    {
        if (!Enum.IsDefined(visibility)) throw new ArgumentOutOfRangeException(nameof(visibility));
        var entity = new Entity { Generation = checked(++_nextGeneration), Revision = 1,
            Everyone = visibility == Visibility.Everyone };
        _entities.Add(id, entity);
        if (entity.Everyone)
        {
            _everyone.Add(id);
            try { foreach (var peer in _peers.Values) Begin(peer, id, 0); }
            catch { Destroy(new(id, entity.Generation)); throw; }
        }
        return new(id, entity.Generation);
    }

    public bool Contains(EntityKey key)
    {
        lock (_gate) return _entities.TryGetValue(key.Id, out var entity) && entity.Generation == key.Generation;
    }

    private Entity Get(EntityKey key)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!_entities.TryGetValue(key.Id, out var entity) || entity.Generation != key.Generation)
            throw new InvalidOperationException("Unknown or retired entity");
        return entity;
    }

    public void Set(EntityKey key, TState state)
    {
        if (Store == null) throw new InvalidOperationException("Update engine storage, then call MarkDirty");
        lock (_gate)
        {
            Get(key);
            Store[key.Id] = state;
            MarkDirty(key);
        }
    }

    public void Observe(EntityKey key, IReplicaChanges source)
    {
        ArgumentNullException.ThrowIfNull(source);
        lock (_gate)
        {
            var entity = Get(key);
            if (Store?.HasModel(key.Id) == true)
                throw new InvalidOperationException("Use the replicated model or call MarkDirty directly");
            entity.Changes?.Dispose();
            entity.Changes = Store == null && _schema.Fields != null && source is IReplicaFieldChanges<TState> model
                ? WatchFields(key, model) : WatchState(key, source);
            _entities[key.Id] = entity;
        }
    }

    private Subscription WatchFields(EntityKey key, IReplicaFieldChanges<TState> model)
    {
        void Changed(ulong mask)
        {
            lock (_gate) if (Contains(key)) MarkDirty(key, mask);
        }
        model.FieldsChanged += Changed;
        return new(() => model.FieldsChanged -= Changed);
    }

    private Subscription WatchState(EntityKey key, IReplicaChanges source)
    {
        void Dirty()
        {
            lock (_gate) if (Contains(key)) MarkDirty(key);
        }
        source.ReplicaChanged += Dirty;
        return new(() => source.ReplicaChanged -= Dirty);
    }

    private sealed class Subscription(Action dispose) : IDisposable { public void Dispose() => dispose(); }

    public void MarkDirty(ReadOnlySpan<EntityKey> changed)
    {
        lock (_gate) foreach (var key in changed) MarkDirty(key);
    }

    public void MarkDirty(EntityKey key) => ChangeState(key, _schema.Fields?.All ?? 0);

    /// <summary>Supply a union of generated field bits after changing engine storage.</summary>
    public void MarkDirty(EntityKey key, ulong mask) =>
        ChangeState(key, _schema.Fields?.Expand(mask) ?? throw new InvalidOperationException("Expected a replica field codec"));

    private void ChangeState(EntityKey key, ulong mask)
    {
        lock (_gate)
        {
            var entity = Get(key);
            entity.Revision = checked(entity.Revision + 1);
            _entities[key.Id] = entity;
            if (entity.Viewers != null)
                foreach (var peer in entity.Viewers)
                {
                    var view = peer.Views[key.Id];
                    // A change sent to a different audience can leave this subscriber behind.
                    view.Dirty = view.Requested == entity.Revision - 1 ? view.Dirty | mask : _schema.Fields?.All ?? 0;
                    view.Requested = entity.Revision;
                    Queue(peer, view, Change.Update);
                }
        }
    }

    public void Update(Client client, EntityKey key, int priority = 0)
    {
        lock (_gate)
        {
            var entity = Get(key);
            var peer = PeerFor(client);
            if (!peer.Views.TryGetValue(key.Id, out var view)) return;
            entity.Revision = checked(entity.Revision + 1);
            _entities[key.Id] = entity;
            view.Priority = priority;
            view.Requested = entity.Revision;
            view.Dirty = _schema.Fields?.All ?? 0;
            Queue(peer, view, Change.Update);
        }
    }

    public void Show(Client client, EntityKey key, int priority = 0)
    {
        lock (_gate)
        {
            Get(key);
            var view = Begin(PeerFor(client), key.Id, priority);
            view.Explicit = true;
        }
    }

    public void Hide(Client client, EntityKey key)
    {
        lock (_gate)
        {
            var entity = Get(key);
            var peer = PeerFor(client);
            if (!peer.Views.TryGetValue(key.Id, out var view)) return;
            view.Explicit = false;
            if (!entity.Everyone && view.Groups == 0) End(peer, view, Change.Hide);
        }
    }

    private Peer PeerFor(Client client) => _peers.TryGetValue(client, out var peer) ? peer :
        throw new InvalidOperationException("Call ConnectAsync on the replica receiver first");

    private View Begin(Peer peer, long id, int priority)
    {
        if (peer.Views.TryGetValue(id, out var view)) return view;
        var entity = _entities[id];
        var key = new EntityKey(id, entity.Generation);
        long subscription = checked(++_nextSubscription);
        ReplicaBindings? bindings = null;
        if (Bind != null || BindMany != null)
        {
            bindings = new(peer.Client);
            try
            {
                if (Bind != null) bindings.Add(Bind(peer.Client, key));
                BindMany?.Invoke(peer.Client, key, bindings);
                // User callbacks can change the revision, retire the entity, or detach
                // the viewer. Never publish or write back an obsolete Entity copy.
                entity = Get(key);
                if (_peers.GetValueOrDefault(peer.Client) != peer || peer.Views.ContainsKey(id))
                    throw new InvalidOperationException("Subscription changed during replica binding");
                bindings.Complete();
            }
            catch { bindings.Release(); throw; }
        }
        view = new(subscription, key, bindings, priority) { Requested = entity.Revision };
        peer.Views.Add(id, view);
        (entity.Viewers ??= []).Add(peer);
        _entities[id] = entity;
        Queue(peer, view, Change.Show);
        return view;
    }

    private void End(Peer peer, View view, Change reason)
    {
        peer.Views.Remove(view.Entity.Id);
        if (_entities.TryGetValue(view.Entity.Id, out var entity)) entity.Viewers?.Remove(peer);
        view.Bindings?.Release();
        Unqueue(peer, view);
        if (view.Sent) Queue(peer, view, reason);
    }

    public void AddToGroup(EntityKey key, long group)
    {
        lock (_gate)
        {
            var entity = Get(key);
            if (!_groups.TryGetValue(group, out var members)) _groups[group] = members = new();
            if (!members.Entities.Add(key.Id)) return;
            (entity.Groups ??= []).Add(group);
            _entities[key.Id] = entity;
            List<Peer>? joined = null;
            try
            {
                foreach (var peer in members.Peers)
                {
                    ++Begin(peer, key.Id, 0).Groups;
                    (joined ??= []).Add(peer);
                }
            }
            catch
            {
                if (joined != null) foreach (var peer in joined) Leave(peer, key.Id);
                members.Entities.Remove(key.Id);
                entity.Groups.Remove(group);
                Trim(group, members);
                throw;
            }
        }
    }

    public void RemoveFromGroup(EntityKey key, long group)
    {
        lock (_gate)
        {
            var entity = Get(key);
            if (entity.Groups?.Remove(group) != true) return;
            var members = _groups[group];
            members.Entities.Remove(key.Id);
            foreach (var peer in members.Peers) Leave(peer, key.Id);
            Trim(group, members);
        }
    }

    public void Subscribe(Client client, long group)
    {
        lock (_gate)
        {
            var peer = PeerFor(client);
            if (!peer.Groups.Add(group)) return;
            if (!_groups.TryGetValue(group, out var members)) _groups[group] = members = new();
            members.Peers.Add(peer);
            List<long>? joined = null;
            try
            {
                foreach (var id in members.Entities)
                {
                    ++Begin(peer, id, 0).Groups;
                    (joined ??= []).Add(id);
                }
            }
            catch
            {
                if (joined != null) foreach (var id in joined) Leave(peer, id);
                peer.Groups.Remove(group);
                members.Peers.Remove(peer);
                Trim(group, members);
                throw;
            }
        }
    }

    public void Unsubscribe(Client client, long group)
    {
        lock (_gate)
        {
            var peer = PeerFor(client);
            if (!peer.Groups.Remove(group)) return;
            var members = _groups[group];
            members.Peers.Remove(peer);
            foreach (var id in members.Entities) Leave(peer, id);
            Trim(group, members);
        }
    }

    private void Leave(Peer peer, long id)
    {
        var view = peer.Views[id];
        if (--view.Groups == 0 && !view.Explicit && !_entities[id].Everyone) End(peer, view, Change.Hide);
    }

    private void Trim(long id, Group members)
    {
        if (members.Peers.Count == 0 && members.Entities.Count == 0) _groups.Remove(id);
    }

    public bool Destroy(EntityKey key)
    {
        lock (_gate)
        {
            if (!Contains(key)) return false;
            var entity = _entities[key.Id];
            if (entity.Viewers != null)
                foreach (var peer in entity.Viewers.ToArray()) End(peer, peer.Views[key.Id], Change.Destroy);
            if (entity.Groups != null)
                foreach (var id in entity.Groups)
                {
                    var members = _groups[id];
                    members.Entities.Remove(key.Id);
                    Trim(id, members);
                }
            _everyone.Remove(key.Id);
            entity.Changes?.Dispose();
            _entities.Remove(key.Id);
            Store?.Remove(key.Id);
            return true;
        }
    }

    private void Detach(Peer peer)
    {
        lock (_gate)
        {
            var client = peer.Client;
            if (_peers.GetValueOrDefault(client) != peer) return;
            _peers.Remove(client);
            client.Disconnected -= peer.End;
            foreach (var view in peer.Views.Values)
            {
                if (_entities.TryGetValue(view.Entity.Id, out var entity)) entity.Viewers?.Remove(peer);
                view.Bindings?.Release();
            }
            foreach (long id in peer.Groups)
            {
                var group = _groups[id];
                group.Peers.Remove(peer);
                Trim(id, group);
            }
            peer.Closed = true;
            peer.Views.Clear();
            peer.Pending.Clear();
            peer.Previews.Clear();
            peer.Settling.Clear();
            peer.Stop.Cancel();
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            _timer?.Dispose();
            foreach (var peer in _peers.Values.ToArray()) Detach(peer);
            foreach (var entry in _entities.Values) entry.Changes?.Dispose();
            _entities.Clear();
            Store?.Clear();
            _snapshots?.Dispose();
            _everyone.Clear();
            _groups.Clear();
        }
        _service.Dispose();
    }
}
