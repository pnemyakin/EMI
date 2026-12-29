using SmartPackager;

namespace EMI.Replication;

// Identifiers stay 64-bit. Small identifiers and lengths use canonical unsigned
// varints. Only Show carries creation parameters and the contract address table.
internal readonly record struct RecordHeader(Change Kind, EntityKey Key, long Subscription, long Revision,
    long BaseRevision = 0, ulong Mask = 0)
{
    internal const int Minimum = 4;
    internal bool Terminal => Kind is Change.Hide or Change.Destroy;

    internal int Size(int creation, int state, ReplicaBindings? bindings)
    {
        int length = 1 + WireNumbers.Size((ulong)Key.Id) + WireNumbers.Size((ulong)Key.Generation) +
            WireNumbers.Size((ulong)Subscription);
        if (Terminal) return length;
        length += WireNumbers.Size((ulong)Revision) + WireNumbers.Size((ulong)state);
        if (Kind == Change.Show) length += WireNumbers.Size((ulong)creation) + (bindings?.Bytes ?? 1);
        if (Kind == Change.Fields) length += WireNumbers.Size((ulong)BaseRevision) + WireNumbers.Size(Mask);
        return length;
    }

    internal void Write(Span<byte> destination, int creation, int state, ReplicaBindings? bindings)
    {
        var w = new WireWriter(destination);
        w.Take(1)[0] = (byte)Kind;
        WireNumbers.Write(ref w, (ulong)Key.Id);
        WireNumbers.Write(ref w, (ulong)Key.Generation);
        WireNumbers.Write(ref w, (ulong)Subscription);
        if (!Terminal)
        {
            WireNumbers.Write(ref w, (ulong)Revision);
            if (Kind == Change.Show)
            {
                if (bindings == null) w.Take(1)[0] = 0;
                else bindings.Write(ref w);
                WireNumbers.Write(ref w, (ulong)creation);
            }
            if (Kind == Change.Fields)
            {
                WireNumbers.Write(ref w, (ulong)BaseRevision);
                WireNumbers.Write(ref w, Mask);
            }
            WireNumbers.Write(ref w, (ulong)state);
        }
        w.AssertSize(destination.Length);
    }

    private static long Number(ref WireReader r, bool allowZero = false)
    {
        ulong value = WireNumbers.Read(ref r, 64);
        if (value > long.MaxValue || !allowZero && value == 0) throw new InvalidDataException("Invalid replica number");
        return (long)value;
    }

    private static int Length(ref WireReader r)
    {
        ulong length = WireNumbers.Read(ref r, 32);
        if (length > (ulong)r.Remaining) throw new InvalidDataException("Truncated replica record");
        return (int)length;
    }

    internal static RecordHeader Read(ref WireReader r, NetworkConfiguration config, ulong allowed,
        out int creation, out int state, out RpcAddress address, out string? primary,
        out IReadOnlyDictionary<string, RpcAddress>? addresses)
    {
        var kind = (Change)r.Take(1)[0];
        if (kind > Change.Fields) throw new InvalidDataException("Invalid replica operation");
        var key = new EntityKey(Number(ref r), Number(ref r));
        long subscription = Number(ref r);
        creation = state = 0;
        address = default;
        primary = null;
        addresses = null;
        if (kind is Change.Hide or Change.Destroy) return new(kind, key, subscription, 0);
        long revision = Number(ref r), previous = 0;
        ulong mask = 0;
        if (kind == Change.Show)
        {
            int count = r.Take(1)[0];
            if (count > 0)
            {
                if (count > config.MethodCount || count > r.Remaining / (config.IndexWidth + 1))
                    throw new InvalidDataException("Invalid binding count");
                // The common one-interface case needs only the canonical name already in the table.
                var map = count > 1 ? new Dictionary<string, RpcAddress>(count - 1, StringComparer.Ordinal) : null;
                for (int i = 0; i < count; ++i)
                {
                    var item = config.ReadMethod(r.Take(config.IndexWidth));
                    var endpoint = new RpcAddress(Number(ref r, true));
                    string contract = item.Registered.Contract;
                    if (item.First != item.Registered.Index) throw new InvalidDataException("Invalid replica binding");
                    if (i == 0) (primary, address) = (contract, endpoint);
                    else if (primary == contract || !map!.TryAdd(contract, endpoint))
                        throw new InvalidDataException("Duplicate replica binding");
                }
                addresses = map;
            }
            creation = Length(ref r);
        }
        if (kind == Change.Fields)
        {
            previous = Number(ref r);
            mask = WireNumbers.Read(ref r, 64);
            if (previous >= revision || mask == 0 || (mask & ~allowed) != 0)
                throw new InvalidDataException("Invalid field mask or base revision");
        }
        state = Length(ref r);
        if (creation > r.Remaining - state) throw new InvalidDataException("Truncated replica body");
        return new(kind, key, subscription, revision, previous, mask);
    }
}
