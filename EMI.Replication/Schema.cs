using System.Buffers.Binary;
using SmartPackager;

namespace EMI.Replication;

public enum Visibility { Everyone, Selective }
public enum Publication { Immediate, Interval, Manual }
public enum Removal { Hidden, Destroyed, Disconnected, Deactivated }
internal enum Change : byte { Show, Update, Hide, Destroy }
internal enum Receipt { Accepted, Refresh, Paused }

public readonly record struct EntityKey(long Id, long Generation);
public readonly record struct Replica<TCreate, TState>(EntityKey Key, long Subscription, long Revision,
    RpcAddress Address, TCreate Creation, TState State);

public sealed record PublicationOptions
{
    public Publication Mode { get; init; }
    public TimeSpan Interval { get; init; } = TimeSpan.FromMilliseconds(50);
    public int BatchBytes { get; init; } = 64 * 1024;
    public int BytesPerFlush { get; init; } = 512 * 1024;
    public int RecordsPerBatch { get; init; } = 256;
    public int MaxPendingPerPeer { get; init; } = 65536;
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    internal void Validate()
    {
        if (!Enum.IsDefined(Mode) || Interval < TimeSpan.FromMilliseconds(1) ||
            Interval.TotalMilliseconds > int.MaxValue || BatchBytes < 64 || BytesPerFlush < 64 ||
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
    internal const int EntryHeader = 49;
    internal readonly WireCodec<TCreate> Creation;
    internal readonly WireCodec<TState> State;
    internal readonly ContractDescriptor Protocol;
    public IReadOnlyList<ContractDescriptor> Contracts { get; }
    public string Name { get; }

    public ReplicaSchema(string name, WireCodec<TCreate> creation, WireCodec<TState> state)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (creation.Lifetime != PayloadLifetime.Independent || state.Lifetime != PayloadLifetime.Independent)
            throw new ArgumentException("Stored replica values must have independent lifetime");
        (Name, Creation, State) = (name, creation, state);
        string format = FormattableString.Invariant($"replica/2:le:{creation.Schema.Length}:{creation.Schema}:{state.Schema.Length}:{state.Schema}");
        Protocol = new("EMI.Replication/" + name,
            new MethodDescriptor("Receive", format, "receipt:i32", RpcCompletion.Result, RpcDirection.ToClient, Ordered: 253),
            new MethodDescriptor("Ready", "replica/2:epoch:i64,ready:u8,receiver:i64", null, RpcCompletion.Acknowledged,
                RpcDirection.ToServer, Ordered: 253, FixedSize: 17));
        Contracts = Array.AsReadOnly(new[] { Protocol });
    }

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
internal sealed class SnapshotBuffer(RpcTarget target) : IDisposable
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
            var buffer = target.Rent(0, reserve);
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
    private readonly int _available;
    public bool IncludeCreation { get; }
    internal int Length { get; private set; }
    internal int CreationSize { get; private set; }
    internal bool Written { get; private set; }
    internal Span<byte> Record { get; private set; }

    internal SnapshotWriter(ReplicaSchema<TCreate, TState> schema, SnapshotBuffer packet,
        bool create, int available)
    {
        _schema = schema;
        _packet = packet;
        IncludeCreation = create;
        _available = available;
    }

    public void Write(TCreate creation, TState state)
    {
        if (Written) throw new InvalidOperationException("Write exactly one snapshot");
        Written = true;
        CreationSize = IncludeCreation ? _schema.Creation.Size(creation) : 0;
        int stateSize = _schema.State.Size(state);
        Length = checked(CreationSize + stateSize);
        if (Length > _available) return;
        Record = _packet.GetSpan(checked(ReplicaSchema<TCreate,TState>.EntryHeader + Length));
        var body = Record.Slice(ReplicaSchema<TCreate,TState>.EntryHeader, Length);
        if (IncludeCreation && _schema.Creation.Pack(creation, body[..CreationSize]) != CreationSize ||
            _schema.State.Pack(state, body[CreationSize..]) != stateSize)
            throw new InvalidOperationException("Snapshot changed while being packed");
    }
}

/// <summary>Default mutable source. Engine-owned stores only need to implement IReplicaSource.</summary>
public sealed class ReplicaStore<TCreate, TState> : IReplicaSource<TCreate, TState>
{
    private readonly Dictionary<long, (TCreate Creation, TState State)> _entries = new();

    internal void Add(long id, TCreate creation, TState state)
    {
        lock (_entries) _entries.Add(id, (creation, state));
    }
    internal void Remove(long id) { lock (_entries) _entries.Remove(id); }

    public TState this[long id]
    {
        get { lock (_entries) return _entries[id].State; }
        set { lock (_entries) _entries[id] = (_entries[id].Creation, value); }
    }

    public void Read(long id, ref SnapshotWriter<TCreate, TState> writer)
    {
        lock (_entries)
        {
            var entry = _entries[id];
            writer.Write(entry.Creation, entry.State);
        }
    }
}

[AttributeUsage(AttributeTargets.Constructor)]
public sealed class ReplicaConstructorAttribute : Attribute;
[AttributeUsage(AttributeTargets.Property)]
public sealed class ReplicatedAttribute : Attribute;
public interface IReplicaChanges { event Action? ReplicaChanged; }
