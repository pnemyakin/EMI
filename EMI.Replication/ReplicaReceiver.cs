using System.Buffers.Binary;
using System.Diagnostics;
using SmartPackager;

namespace EMI.Replication;

/// <summary>Runs on the thread calling Pump, so an engine can bind its own pooled component or prefab.</summary>
public interface IReplicaView<TCreate, TState>
{
    IDisposable? Create(Replica<TCreate, TState> replica);
    void Update(Replica<TCreate, TState> replica);
    void Release(EntityKey key, Removal reason);
}

public sealed class ReplicaReceiver<TCreate, TState> : IDisposable, IAsyncDisposable
{
    private readonly record struct Record(Change Kind, Replica<TCreate, TState> Value, long BaseRevision, ulong Mask);
    private readonly record struct Retired(long Generation, long Subscription, bool Destroyed);
    private readonly record struct Release(EntityKey Key, Removal Reason, bool WasActive);
    private readonly object _gate = new();
    private readonly ReplicaSchema<TCreate, TState> _schema;
    private readonly IReplicaView<TCreate, TState>? _view;
    private readonly ReplicaOptions _options;
    private readonly Client _server;
    private readonly RpcTarget _target;
    private readonly Dictionary<long, Replica<TCreate, TState>> _state = [];
    private readonly Dictionary<long, Retired> _retired = [];
    private readonly Dictionary<long, IDisposable?> _active = [];
    private readonly HashSet<long> _passive = [];
    private readonly Dictionary<long, LinkedListNode<long>> _queued = [];
    private readonly LinkedList<long> _changes = [];
    private readonly Queue<Release> _removals = [];
    private readonly List<Record> _staged = [];
    // When staging overflows, keep only the identities already announced by the host.
    private readonly Dictionary<long, (EntityKey Key, long Subscription)> _loading = [];
    private RpcBinding? _binding;
    private Task _stopping = Task.CompletedTask;
    private bool _ready, _refresh, _disposed;
    private int _stagedBytes;
    private long _refreshVersion;
    public long Epoch { get; }
    public int Count { get { lock (_gate) return _state.Count; } }
    public int PendingViews { get { lock (_gate) return _changes.Count + _removals.Count; } }
    public int StagedCount { get { lock (_gate) return _staged.Count; } }
    public bool RefreshRequired { get { lock (_gate) return _refresh; } }
    public event Action<EntityKey>? Destroyed;

    public ReplicaReceiver(Client client, ReplicaSchema<TCreate, TState> schema,
        IReplicaView<TCreate, TState>? view = null, ReplicaOptions? options = null, long epoch = 1, RpcAddress authority = default)
    {
        if (client.IsServerSide || epoch <= 0) throw new ArgumentException("Expected a client connected to the authority");
        if (client.Settings.Migration is { } migration && migration.Epoch != epoch)
            throw new ArgumentException("Incorrect host epoch");
        (_server, _schema, Epoch, _view, _options) = (client, schema, epoch, view, options ?? new());
        _ready = _options.StorageReady;
        if (_options.MaxStagedBytes <= 0 || _options.MaxStagedRecords <= 0 || _options.MaxObjects <= 0)
            throw new ArgumentOutOfRangeException(nameof(options));
        _target = RpcTarget.Single(client, schema.Protocol, authority);
    }

    public async Task ConnectAsync(CancellationToken cancellation = default)
    {
        Task ready;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_binding != null) throw new InvalidOperationException("Already receiving");
            _binding = _server.Bind(new(_schema.Protocol, this,
                _schema.LatestUpdates
                    ? [Receive, ReplicaSchema<TCreate, TState>.InvalidDirection, Preview]
                    : [Receive, ReplicaSchema<TCreate, TState>.InvalidDirection], static c => !c.IsServerSide));
            _server.Disconnected += Disconnected;
            try { ready = ReplicaSchema<TCreate, TState>.Ready(_target, Epoch, _binding.Address, true, cancellation); }
            catch { Dispose(); throw; }
        }
        try { await ready.ConfigureAwait(false); }
        catch { Dispose(); throw; }
    }

    public bool TryGet(long id, out Replica<TCreate, TState> value)
    {
        lock (_gate) return _state.TryGetValue(id, out value);
    }

    public bool IsActive(long id) { lock (_gate) return _active.ContainsKey(id); }
    public IReadOnlyList<Replica<TCreate, TState>> Snapshot()
    {
        lock (_gate) return _state.Values.OrderBy(r => r.Key.Id).ToArray();
    }

    public Task SetStorageReadyAsync(bool ready, CancellationToken token = default)
    {
        bool refresh;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _ready = ready;
            if (!ready) return Task.CompletedTask;
            refresh = _refresh;
            foreach (var item in _staged) refresh |= !Apply(item);
            _staged.Clear();
            _stagedBytes = 0;
            _refresh = refresh;
            return refresh && _binding != null
                ? Refresh(_binding.Address, ++_refreshVersion, token) : Task.CompletedTask;
        }
    }

    private async Task Refresh(RpcAddress address, long version, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        await ReplicaSchema<TCreate, TState>.Ready(_target, Epoch, address, true, token).ConfigureAwait(false);
        lock (_gate) if (_refreshVersion == version) _refresh = false;
    }

    public void SetActive(long id, bool active)
    {
        lock (_gate)
        {
            var value = _state[id];
            if (active)
            {
                if (_passive.Remove(id)) Schedule(id);
            }
            else if (_passive.Add(id)) ReleaseView(value.Key, Removal.Deactivated);
        }
    }

    private ValueTask Receive(RpcInvocation call) => ReadBatch(call, preview: false);
    private ValueTask Preview(RpcInvocation call) => ReadBatch(call, preview: true);

    private ValueTask ReadBatch(RpcInvocation call, bool preview)
    {
        if (call.Client != _server || call.Client.IsServerSide || call.Forwarding.OriginalSender != null)
            throw new InvalidDataException("Unexpected replica source");
        int bytes = call.Body.Length;
        var reader = new WireReader(call.Body);
        long epoch = BinaryPrimitives.ReadInt64LittleEndian(reader.Take(8));
        if (epoch > 0 && epoch < Epoch)
        {
            // A delayed batch from a retired authority cannot mutate the recovered world.
            call.Decoded(true);
            if (!preview) BinaryPrimitives.WriteInt32LittleEndian(call.Reply(sizeof(int)), (int)Receipt.Accepted);
            return default;
        }
        int count = reader.Int32();
        if (epoch != Epoch || count is < 1 or > 4096 || count > reader.Remaining / RecordHeader.Minimum)
            throw new InvalidDataException("Invalid snapshot header");
        // Validate and decode the entire batch before changing storage.
        var records = new Record[count];
        long collectionBytes = call.Client.MaxCollectionBytes;
        for (int i = 0; i < count; ++i)
        {
            var header = RecordHeader.Read(ref reader, _server.Configuration, _schema.Fields?.All ?? 0,
                out int creation, out int state, out var address, out var primary, out var addresses);
            if (preview && header.Kind != Change.Update)
                throw new InvalidDataException("A preview must carry a complete state update");
            var arguments = header.Kind == Change.Show
                ? Decode(_schema.Creation, reader.Take(creation), ref collectionBytes) : default!;
            var value = header.Terminal ? default! : header.Kind == Change.Fields
                ? DecodeFields(reader.Take(state), header.Mask, ref collectionBytes)
                : Decode(_schema.State, reader.Take(state), ref collectionBytes);
            records[i] = new(header.Kind, new(header.Key, header.Subscription, header.Revision, address, arguments, value)
                { PrimaryContract = primary, Addresses = addresses }, header.BaseRevision, header.Mask);
        }
        reader.Finish();
        call.Decoded(true);
        Receipt result = Receipt.Accepted;
        lock (_gate)
        {
            if (preview)
            {
                // A datagram may precede Show or arrive after Hide. Apply only to an
                // existing subscription. Loading storage gets the reliable final state.
                if (!_disposed && _ready) foreach (var record in records) Apply(record);
                return default;
            }
            if (_disposed) result = Receipt.Paused;
            else if (!_ready)
            {
                if (_refresh || count > _options.MaxStagedRecords - _staged.Count ||
                    bytes > _options.MaxStagedBytes - _stagedBytes)
                {
                    // Preserve lifecycle events. Replace deferred values with a fresh full snapshot.
                    foreach (var record in _staged) Remember(record);
                    foreach (var record in records) Remember(record);
                    _staged.Clear();
                    _stagedBytes = 0;
                    _refresh = true;
                    ++_refreshVersion;
                    result = Receipt.Paused;
                }
                else
                {
                    _staged.AddRange(records);
                    _stagedBytes += bytes;
                }
            }
            else foreach (var record in records) if (!Apply(record)) result = Receipt.Refresh;
        }
        BinaryPrimitives.WriteInt32LittleEndian(call.Reply(sizeof(int)), (int)result);
        return default;
    }

    private static TValue Decode<TValue>(WireCodec<TValue> codec, ReadOnlySpan<byte> slice, ref long remaining)
    {
        // Each record has an independent object graph. The entire batch shares one allocation cap.
        var reader = new WireReader(slice, remaining);
        var value = codec.Read(ref reader);
        reader.Finish();
        remaining = reader.RemainingCollectionBytes;
        return value;
    }

    private TState DecodeFields(ReadOnlySpan<byte> slice, ulong mask, ref long remaining)
    {
        var fields = _schema.Fields!;
        if (fields.Expand(mask) != mask) throw new InvalidDataException("Incomplete reference group");
        var reader = new WireReader(slice, remaining);
        var value = fields.ReadFields(ref reader, mask);
        reader.Finish();
        remaining = reader.RemainingCollectionBytes;
        return value;
    }

    private void Remember(Record record)
    {
        if (record.Kind is Change.Hide or Change.Destroy) { Apply(record); return; }
        if (record.Kind != Change.Show) return;
        var next = record.Value;
        long id = next.Key.Id;
        if (_retired.TryGetValue(id, out var old) && (next.Key.Generation < old.Generation ||
            next.Key.Generation == old.Generation && (old.Destroyed || next.Subscription <= old.Subscription))) return;
        if (_loading.TryGetValue(id, out var seen) && (next.Key.Generation < seen.Key.Generation ||
            next.Key == seen.Key && next.Subscription <= seen.Subscription)) return;
        if (_loading.Count >= _options.MaxObjects && !_loading.ContainsKey(id))
            throw new InvalidDataException("Too many loading replicas");
        _loading[id] = (next.Key, next.Subscription);
    }

    private bool Apply(Record record)
    {
        var next = record.Value;
        var key = next.Key;
        long id = key.Id;
        if (_retired.TryGetValue(id, out var old) && (key.Generation < old.Generation ||
            key.Generation == old.Generation && (old.Destroyed || next.Subscription <= old.Subscription))) return true;
        bool loading = _loading.TryGetValue(id, out var announced);
        if (loading && (key.Generation < announced.Key.Generation ||
            key == announced.Key && next.Subscription < announced.Subscription)) return true;
        bool exists = _state.TryGetValue(id, out var current);
        if (exists && (key.Generation < current.Key.Generation ||
            key.Generation == current.Key.Generation && next.Subscription < current.Subscription)) return true;
        bool same = exists && key == current.Key && next.Subscription == current.Subscription;
        if (record.Kind is Change.Hide or Change.Destroy)
        {
            if (exists && !same) return true;
            if (loading && announced == (key, next.Subscription))
            {
                _loading.Remove(id);
                if (!same && record.Kind == Change.Destroy) ReleaseView(key, Removal.Destroyed);
            }
            if (same)
            {
                ReleaseView(key, record.Kind == Change.Destroy ? Removal.Destroyed : Removal.Hidden);
                _state.Remove(id);
                _passive.Remove(id);
            }
            if (_retired.Count >= _options.MaxObjects && !_retired.ContainsKey(id))
                throw new InvalidDataException("Excessive number of retired replicas");
            _retired[id] = new(key.Generation, next.Subscription, record.Kind == Change.Destroy);
            return true;
        }
        bool update = record.Kind is Change.Update or Change.Fields;
        if (update && !same) return false;
        if (loading && record.Kind == Change.Show) _loading.Remove(id);
        if (same && next.Revision <= current.Revision) return true;
        if (update)
        {
            if (record.Kind == Change.Fields)
            {
                if (current.Revision != record.BaseRevision) return false;
                next = next with { State = _schema.Fields!.Merge(current.State, next.State, record.Mask) };
            }
            next = next with { Creation = current.Creation, Address = current.Address,
                PrimaryContract = current.PrimaryContract, Addresses = current.Addresses };
        }
        if (!same)
        {
            if (exists) ReleaseView(current.Key, Removal.Hidden);
            if (!exists && _state.Count >= _options.MaxObjects) throw new InvalidDataException("Too many replicas");
            if (_options.Passive) _passive.Add(id);
            else _passive.Remove(id);
        }
        _state[id] = next;
        if (!_passive.Contains(id)) Schedule(id);
        return true;
    }

    private void Schedule(long id)
    {
        if (_view != null && !_queued.ContainsKey(id)) _queued[id] = _changes.AddLast(id);
    }

    private void ReleaseView(EntityKey key, Removal reason)
    {
        if (_queued.Remove(key.Id, out var node)) _changes.Remove(node);
        bool active = _active.Remove(key.Id, out var binding);
        // Detach rights immediately. Destruction of the engine object belongs to the game thread.
        binding?.Dispose();
        if (active || reason == Removal.Destroyed)
        {
            if (reason != Removal.Disconnected && _removals.Count >= _options.MaxObjects) throw new InvalidDataException("Engine release queue is full");
            _removals.Enqueue(new(key, reason, active));
        }
    }

    /// <summary>Apply a bounded number of engine changes. Updates coalesce while the engine is busy.</summary>
    public int Pump(int maxObjects = int.MaxValue, TimeSpan? time = null)
    {
        if (maxObjects < 0 || time < TimeSpan.Zero) throw new ArgumentOutOfRangeException();
        long start = Stopwatch.GetTimestamp();
        int applied = 0;
        while (applied < maxObjects && (time == null || Stopwatch.GetElapsedTime(start) < time))
        {
            lock (_gate)
            {
                if (_removals.TryDequeue(out var removal))
                {
                    if (removal.WasActive) _view!.Release(removal.Key, removal.Reason);
                    if (removal.Reason == Removal.Destroyed) Destroyed?.Invoke(removal.Key);
                }
                else if (_changes.First is { } first)
                {
                    long id = first.Value;
                    _changes.RemoveFirst();
                    _queued.Remove(id);
                    var current = _state[id];
                    if (_active.ContainsKey(id)) _view!.Update(current);
                    else _active[id] = _view!.Create(current);
                }
                else break;
                ++applied;
            }
        }
        return applied;
    }

    private void Disconnected(DisconnectInfo reason) => _ = Stop(false);
    public void Dispose() => _ = Stop(true);
    public ValueTask DisposeAsync() => new(Stop(true));

    private Task Stop(bool notify)
    {
        lock (_gate)
        {
            if (_disposed) return _stopping;
            _disposed = true;
            _server.Disconnected -= Disconnected;
            var binding = _binding;
            _binding = null;
            binding?.Dispose();
            _staged.Clear();
            _stagedBytes = 0;
            _queued.Clear();
            _changes.Clear();
            foreach (long id in _active.Keys.ToArray()) ReleaseView(_state[id].Key, Removal.Disconnected);
            _state.Clear();
            _retired.Clear();
            _loading.Clear();
            _refresh = false;
            _passive.Clear();
            if (notify && binding != null && _server.IsConnect)
                _stopping = Unsubscribe(binding.Address);
            return _stopping;
        }
    }

    private async Task Unsubscribe(RpcAddress address)
    {
        try
        {
            await ReplicaSchema<TCreate, TState>.Ready(_target, Epoch, address, false, default).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RpcException or IOException or TimeoutException or OperationCanceledException or ObjectDisposedException)
        {
            // The local address was already revoked. A later send to it also detaches the publisher.
        }
    }
}
