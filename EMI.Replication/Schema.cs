using System.Buffers.Binary;
using SmartPackager;

namespace EMI.Replication;

public enum Visibility { Everyone, Selective }
public enum Publication { Immediate, Interval, Manual }
public enum Removal { Hidden, Destroyed, Disconnected, Deactivated }
internal enum Change : byte { Show, Update, Hide, Destroy, Fields }
internal enum Receipt { Accepted, Refresh, Paused }

public readonly record struct EntityKey(long Id, long Generation);
public readonly record struct Replica<TCreate, TState>(EntityKey Key, long Subscription, long Revision,
    RpcAddress Address, TCreate Creation, TState State)
{
    internal string? PrimaryContract { get; init; }
    internal IReadOnlyDictionary<string, RpcAddress>? Addresses { get; init; }

    /// <summary>Address of a specific interface registered by BindMany.</summary>
    public RpcAddress AddressFor(ContractDescriptor contract)
    {
        ArgumentNullException.ThrowIfNull(contract);
        if (PrimaryContract == contract.Name) return Address;
        return Addresses != null && Addresses.TryGetValue(contract.Name, out var address)
            ? address : throw new KeyNotFoundException($"No replica binding for {contract.Name}");
    }
}

public sealed record PublicationOptions
{
    public Publication Mode { get; init; }
    public TimeSpan Interval { get; init; } = TimeSpan.FromMilliseconds(50);
    /// <summary>Quiet period before reliably publishing a final state in latest mode.</summary>
    public TimeSpan SettleDelay { get; init; } = TimeSpan.FromMilliseconds(150);
    public int BatchBytes { get; init; } = 64 * 1024;
    public int BytesPerFlush { get; init; } = 512 * 1024;
    public int RecordsPerBatch { get; init; } = 256;
    /// <summary>Maximum outstanding receipts per subscriber of this schema.</summary>
    public int MaxInFlightBatches { get; init; } = 4;
    /// <summary>Maximum shared encoded bytes for concurrent subscribers. Set to zero to disable reuse.</summary>
    public int SharedSnapshotBytes { get; init; } = 512 * 1024;
    public int MaxPendingPerPeer { get; init; } = 65536;
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    internal void Validate()
    {
        if (!Enum.IsDefined(Mode) || Interval < TimeSpan.FromMilliseconds(1) ||
            Interval.TotalMilliseconds > int.MaxValue ||
            SettleDelay < TimeSpan.FromMilliseconds(1) || SettleDelay.TotalMilliseconds > int.MaxValue ||
            BatchBytes < 64 || BytesPerFlush < 64 ||
            MaxInFlightBatches is < 1 or > 64 || SharedSnapshotBytes < 0 ||
            RecordsPerBatch is < 1 or > 4096 || MaxPendingPerPeer < 1 || TimeProvider == null)
            throw new ArgumentOutOfRangeException(nameof(PublicationOptions));
    }
}

public sealed record ReplicaOptions
{
    public bool Passive { get; init; }
    public bool StorageReady { get; init; } = true;
    public int MaxStagedRecords { get; init; } = 4096;
    public int MaxStagedBytes { get; init; } = 4 << 20;
    public int MaxObjects { get; init; } = 1 << 20;
}

/// <summary>Both codecs are generated for closed, independent values. Local adapters do not affect the hash.</summary>
public sealed class ReplicaSchema<TCreate, TState> : IContractModule
{
    internal const int BatchHeader = 12;
    internal readonly ReplicaFieldCodec<TState>? Fields;
    internal readonly WireCodec<TCreate> Creation;
    internal readonly WireCodec<TState> State;
    internal readonly ContractDescriptor Protocol;
    public IReadOnlyList<ContractDescriptor> Contracts { get; }
    public string Name { get; }

    public bool LatestUpdates { get; }

    /// <summary>Use independent, lossy full updates and a reliable final state. Register the returned schema on both ends.</summary>
    public ReplicaSchema<TCreate, TState> WithLatestUpdates() =>
        LatestUpdates ? this : new(Name, Creation, State, true);

    public ReplicaSchema(string name, WireCodec<TCreate> creation, WireCodec<TState> state)
        : this(name, creation, state, false) { }

    private ReplicaSchema(string name, WireCodec<TCreate> creation, WireCodec<TState> state, bool latest)
    {
        LatestUpdates = latest;
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (creation.Lifetime != PayloadLifetime.Independent || state.Lifetime != PayloadLifetime.Independent)
            throw new ArgumentException("Stored replica values must have independent lifetime");
        (Name, Creation, State) = (name, creation, state);
        Fields = state as ReplicaFieldCodec<TState>;
        string format = FormattableString.Invariant($"replica/3:varuint:fields={Fields?.FieldCount ?? 0}:{creation.Schema.Length}:{creation.Schema}:{state.Schema.Length}:{state.Schema}");
        var receive = new MethodDescriptor("Receive", format, "receipt:i32", RpcCompletion.Result,
            RpcDirection.ToClient, Ordered: 253);
        var ready = new MethodDescriptor("Ready", "replica/3:epoch:i64,ready:u8,receiver:i64", null,
            RpcCompletion.Acknowledged, RpcDirection.ToServer, Ordered: 253, FixedSize: 17);
        // Batches may contain disjoint sets of objects. Filter revisions per subscription,
        // never discard an entire datagram based on a channel-wide sequence number.
        Protocol = new("EMI.Replication/" + name, latest
            ? [receive, ready, new MethodDescriptor("Preview", format, null, RpcCompletion.Notification,
                RpcDirection.ToClient, Fast: true, Urgent: true)]
            : [receive, ready]);
        Contracts = Array.AsReadOnly(new[] { Protocol });
    }

    public ReplicaHost<TCreate, TState> Host(Server server, PublicationOptions? options = null,
        IReplicaSource<TCreate, TState>? source = null, long epoch = 1) => new(server, this, source, options, epoch);

    public ReplicaReceiver<TCreate, TState> Receiver(Client client, IReplicaView<TCreate, TState>? view = null,
        ReplicaOptions? options = null, long epoch = 1, RpcAddress authority = default) =>
        new(client, this, view, options, epoch, authority);

    internal static ValueTask InvalidDirection(RpcInvocation call) =>
        throw new InvalidDataException("This direction is not available");

    internal static Task<Receipt> Send(RpcTarget target, RpcPayload payload, CancellationToken token) =>
        target.RequestAsync(0, payload,
            static (Client _, scoped ref WireReader reader) => (Receipt)reader.Int32(), token);

    internal static Task Ready(RpcTarget target, long epoch, RpcAddress address, bool ready, CancellationToken token)
    {
        using var payload = target.Rent(1, 17);
        BinaryPrimitives.WriteInt64LittleEndian(payload.Span, epoch);
        payload.Span[8] = ready ? (byte)1 : (byte)0;
        BinaryPrimitives.WriteInt64LittleEndian(payload.Span[9..], address.Value);
        return target.RequestAsync(1, payload, token);
    }
}

/// <summary>Read a consistent pair from the engine and call writer.Write before releasing the storage lock.</summary>
public interface IReplicaSource<TCreate, TState>
{
    void Read(long id, ref SnapshotWriter<TCreate, TState> writer);
}

// Grow only for a record that will fit in the current batch. Both the temporary
// reservation during growth and the final outgoing payload count against the budgets.
internal sealed class SnapshotBuffer(RpcTarget target, int ordinal = 0) : IDisposable
{
    private RpcPayload? _body;
    internal int Limit;
    internal int WrittenCount;
    internal RpcPayload Body => _body ?? throw new InvalidOperationException();

    internal Span<byte> GetSpan(int length)
    {
        int wanted = checked(WrittenCount + length);
        if (wanted > Limit) throw new ArgumentOutOfRangeException(nameof(length));
        if (_body == null || wanted > _body.Length)
        {
            int reserve = (int)Math.Min(Limit, Math.Max(wanted, _body == null ? 512 : 2L * _body.Length));
            var buffer = target.Rent(ordinal, reserve);
            if (_body != null)
            {
                _body.Span[..WrittenCount].CopyTo(buffer.Span);
                _body.Dispose();
            }
            _body = buffer;
        }
        return _body.Span[WrittenCount..];
    }

    public void Dispose()
    {
        _body?.Dispose();
        _body = null;
        WrittenCount = 0;
    }
}

public ref struct SnapshotWriter<TCreate, TState>
{
    private readonly ReplicaSchema<TCreate, TState> _schema;
    private readonly SnapshotBuffer _packet;
    private readonly RecordHeader _request;
    private readonly ReplicaBindings? _bindings;
    private readonly SnapshotCache? _cache;
    public bool IncludeCreation => _request.Kind == Change.Show;
    internal int Required { get; private set; }
    internal bool Written { get; private set; }

    internal SnapshotWriter(ReplicaSchema<TCreate, TState> schema, SnapshotBuffer packet,
        RecordHeader request, ReplicaBindings? bindings, SnapshotCache? cache)
    {
        _schema = schema;
        _packet = packet;
        _request = request;
        _bindings = bindings;
        _cache = cache;
    }

    private RecordHeader Full => _request.Kind == Change.Fields
        ? _request with { Kind = Change.Update, Mask = 0, BaseRevision = 0 } : _request;

    private bool Reserve(RecordHeader header, int creation, int state, out Span<byte> body)
    {
        int start = header.Size(creation, state, _bindings);
        Required = checked(start + creation + state);
        if (Required > _packet.Limit - _packet.WrittenCount) { body = default; return false; }
        var record = _packet.GetSpan(Required)[..Required];
        header.Write(record[..start], creation, state, _bindings);
        body = record[start..];
        return true;
    }

    internal bool Reuse()
    {
        if (_cache == null || !_cache.Find(_request, out var item)) return false;
        Written = true;
        if (Reserve(item.Full ? Full : _request, item.Creation, item.Bytes.Length - item.Creation, out var body))
            item.Bytes.Span.CopyTo(body);
        return true;
    }

    public void Write(TCreate creation, TState state)
    {
        if (Written) throw new InvalidOperationException("Write exactly one snapshot");
        Written = true;
        int prefix = IncludeCreation ? _schema.Creation.Size(creation) : 0;
        var header = _request;
        int length;
        if (header.Kind == Change.Fields)
        {
            length = _schema.Fields!.SizeFields(state, header.Mask);
            int changed = checked(header.Size(0, length, null) + length);
            // Skip measuring unchanged variable-sized fields if the patch is already smaller
            // than the lower bound for a complete state.
            int minimum = _schema.State.MinimumSize;
            if (changed >= (long)Full.Size(0, minimum, null) + minimum)
            {
                int all = _schema.State.Size(state);
                if (changed >= (long)Full.Size(0, all, null) + all) (header, length) = (Full, all);
            }
        }
        else length = _schema.State.Size(state);
        if (!Reserve(header, prefix, length, out var body)) return;
        if (IncludeCreation && _schema.Creation.Pack(creation, body[..prefix]) != prefix)
            throw new InvalidOperationException("Creation changed while being packed");
        if (header.Kind == Change.Fields) _schema.Fields!.PackFields(state, body, header.Mask);
        else if (_schema.State.Pack(state, body[prefix..]) != length)
            throw new InvalidOperationException("Snapshot changed while being packed");
        _cache?.Remember(_request, body, prefix, header.Kind != Change.Fields);
    }
}

/// <summary>Default mutable source. Engine-owned stores only need to implement IReplicaSource.</summary>
public sealed class ReplicaStore<TCreate, TState> : IReplicaSource<TCreate, TState>
{
    private readonly Dictionary<long, (TCreate Creation, TState State, IReplicaModel<TState>? Model)> _entries = new();

    internal void Add(long id, TCreate creation, TState state, IReplicaModel<TState>? model = null)
    {
        lock (_entries) _entries.Add(id, (creation, state, model));
    }
    internal void Clear() { lock (_entries) _entries.Clear(); }
    internal bool HasModel(long id) { lock (_entries) return _entries[id].Model != null; }
    internal void Remove(long id) { lock (_entries) _entries.Remove(id); }

    public TState this[long id]
    {
        get
        {
            lock (_entries)
            {
                var item = _entries[id];
                return item.Model != null ? item.Model.CaptureState() : item.State;
            }
        }
        set
        {
            lock (_entries)
            {
                var item = _entries[id];
                if (item.Model != null) throw new InvalidOperationException("Change the replicated model directly");
                _entries[id] = (item.Creation, value, null);
            }
        }
    }

    public void Read(long id, ref SnapshotWriter<TCreate, TState> writer)
    {
        lock (_entries)
        {
            var entry = _entries[id];
            writer.Write(entry.Creation, entry.Model != null ? entry.Model.CaptureState() : entry.State);
        }
    }
}

[AttributeUsage(AttributeTargets.Constructor)]
public sealed class ReplicaConstructorAttribute : Attribute;
[AttributeUsage(AttributeTargets.Property | AttributeTargets.Field)]
public sealed class ReplicatedAttribute : Attribute
{
    /// <summary>Capture an existing field or readable property. Call MarkDirty after changing it.</summary>
    public bool Manual { get; set; }
}
public interface IReplicaChanges { event Action? ReplicaChanged; }
