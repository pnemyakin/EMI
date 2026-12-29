using SmartPackager;

namespace EMI.Replication;

/// <summary>Generate a snapshot, an independent codec and field masks for the Replicated members.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class ReplicaStateAttribute : Attribute;

/// <summary>Capture marked members on demand, while publishing.</summary>
public interface IReplicaModel<out TState>
{
    TState CaptureState();
}

/// <summary>Models with generated setters can also announce which fields have changed.</summary>
public interface IReplicaFieldChanges<out TState> : IReplicaModel<TState>, IReplicaChanges
{
    event Action<ulong>? FieldsChanged;
}

/// <summary>Implemented by the generator. Field values are absolute, so applying a patch requires no arithmetic.</summary>
public abstract class ReplicaFieldCodec<TState> : WireCodec<TState>
{
    public int FieldCount { get; }
    public ulong All { get; }
    // Fields sharing a graph must travel together to preserve aliasing and cycles.
    private readonly ulong _graph;

    protected ReplicaFieldCodec(int count, ulong graph)
    {
        if (count is < 1 or > 64) throw new ArgumentOutOfRangeException(nameof(count));
        FieldCount = count;
        All = ulong.MaxValue >> (64 - count);
        if ((graph & ~All) != 0) throw new ArgumentOutOfRangeException(nameof(graph));
        _graph = graph;
    }

    internal ulong Expand(ulong mask)
    {
        if (mask == 0 || (mask & ~All) != 0) throw new ArgumentOutOfRangeException(nameof(mask));
        return (mask & _graph) != 0 ? mask | _graph : mask;
    }

    internal int SizeFields(TState value, ulong mask)
    {
        MeasureContext context = default;
        return MeasureFields(ref context, value, mask);
    }

    internal void PackFields(TState value, Span<byte> destination, ulong mask)
    {
        var writer = new WireWriter(destination);
        WriteFields(ref writer, value, mask);
        writer.AssertSize(destination.Length);
    }

    public sealed override PayloadLifetime Lifetime => PayloadLifetime.Independent;
    public sealed override int Measure(ref MeasureContext c, TState value) => MeasureFields(ref c, value, All);
    public sealed override void Write(ref WireWriter w, TState value) => WriteFields(ref w, value, All);
    public sealed override TState Read(scoped ref WireReader r) => ReadFields(ref r, All);
    protected abstract int MeasureFields(ref MeasureContext c, TState value, ulong mask);
    protected abstract void WriteFields(ref WireWriter w, TState value, ulong mask);
    protected internal abstract TState ReadFields(scoped ref WireReader r, ulong mask);
    protected internal abstract TState Merge(TState previous, TState changes, ulong mask);
}
