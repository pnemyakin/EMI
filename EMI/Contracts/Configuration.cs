#nullable enable
using System.Buffers.Binary;
using System.Collections.Frozen;
using System.Collections.ObjectModel;
using System.Security.Cryptography;
using System.Text;
using System.Globalization;

namespace EMI;

/// <summary>Wire data only. Local dispatcher, handler types and session types never participate.</summary>
public sealed record MethodDescriptor(string Signature, string Arguments, string? Response,
    RpcCompletion Completion, RpcDirection Direction = RpcDirection.Both, bool Fast = false,
    int Ordered = -1, int Latest = -1, bool Urgent = false, int FixedSize = -1)
{
    internal string Canonical()
    {
        if (string.IsNullOrWhiteSpace(Signature) || Arguments is null || Ordered is < -1 or > 255 ||
            Latest is < -1 or > 65535 || FixedSize < -1 || !Enum.IsDefined(Completion) ||
            !Enum.IsDefined(Direction) || Ordered >= 0 && (Fast || Latest >= 0) ||
            RequiresReply && (Fast || Latest >= 0) || (Completion == RpcCompletion.Result) != (Response != null))
            throw new InvalidOperationException($"Invalid method descriptor {Signature}");
        return FormattableString.Invariant($"{Signature.Length}:{Signature}|{Arguments.Length}:{Arguments}|{Response?.Length ?? -1}:{Response}|{(int)Completion}|{(int)Direction}|{Fast}|{Ordered}|{Latest}|{Urgent}|{FixedSize}");
    }

    public bool RequiresReply => Completion is RpcCompletion.Acknowledged or RpcCompletion.Result;
}

public sealed class ContractDescriptor
{
    public string Name { get; }
    public IReadOnlyList<MethodDescriptor> Methods { get; }
    public ContractDescriptor(string name, params MethodDescriptor[] methods)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name;
        Methods = Array.AsReadOnly(methods.ToArray());
    }
}

public interface IContractModule
{
    IReadOnlyList<ContractDescriptor> Contracts { get; }
    IReadOnlyList<string> Dependencies => Array.Empty<string>();
}

public sealed class ContractModule(params ContractDescriptor[] contracts) : IContractModule
{
    public IReadOnlyList<ContractDescriptor> Contracts { get; } = Array.AsReadOnly(contracts.ToArray());
    public IReadOnlyList<string> Dependencies { get; init; } = Array.Empty<string>();
}

public sealed class NetworkConfigurationBuilder
{
    private readonly List<ContractDescriptor> _contracts = [];
    private readonly HashSet<string> _required = new(StringComparer.Ordinal);
    private NetworkConfiguration? _built;

    public NetworkConfigurationBuilder AddModule(IContractModule module)
    {
        if (_built != null) throw new InvalidOperationException("Configuration already built");
        ArgumentNullException.ThrowIfNull(module);
        _contracts.AddRange(module.Contracts);
        _required.UnionWith(module.Dependencies);
        return this;
    }

    public NetworkConfiguration Build()
    {
        if (_built != null) return _built;
        var contracts = new SortedDictionary<string, ContractDescriptor>(StringComparer.Ordinal);
        foreach (var contract in _contracts)
        {
            if (contracts.TryGetValue(contract.Name, out var previous))
            {
                if (!previous.Methods.OrderBy(m => m.Signature, StringComparer.Ordinal).SequenceEqual(
                    contract.Methods.OrderBy(m => m.Signature, StringComparer.Ordinal)))
                    throw new InvalidOperationException($"Conflicting contract {contract.Name}");
                continue;
            }
            if (contract.Methods.Count == 0 || contract.Methods.Select(m => m.Signature)
                .Distinct(StringComparer.Ordinal).Count() != contract.Methods.Count)
                throw new InvalidOperationException($"Empty or ambiguous contract {contract.Name}");
            contracts.Add(contract.Name, contract);
        }
        foreach (string required in _required)
            if (!contracts.ContainsKey(required)) throw new InvalidOperationException($"Missing contract {required}");
        return _built = new NetworkConfiguration(contracts.Values);
    }
}

public sealed record RegisteredMethod(int Index, string Contract, MethodDescriptor Method);

public sealed class NetworkConfiguration
{
    private delegate int Decoder(ReadOnlySpan<byte> bytes);
    private delegate void Encoder(Span<byte> bytes, int value);
    private readonly Decoder _decode;
    private readonly Encoder _encode;
    // Each contract occupies one interval in the immutable method table.
    // The start is local routing metadata and never participates in the wire hash.
    internal readonly record struct IndexedMethod(RegisteredMethod Registered, int First);
    private readonly IndexedMethod[] _byIndex;
    private readonly FrozenDictionary<string, FrozenDictionary<string, RegisteredMethod>> _byName;
    private readonly Lazy<IReadOnlyDictionary<string, string>> _contractHashes;
    private readonly Lazy<string> _contractList;
    public static NetworkConfiguration Empty { get; } = new NetworkConfigurationBuilder().Build();

    /// <summary>Build a closed registry from the chosen modules before opening any connection.</summary>
    public static NetworkConfiguration Create(params IContractModule[] modules)
    {
        ArgumentNullException.ThrowIfNull(modules);
        var builder = new NetworkConfigurationBuilder();
        foreach (var module in modules) builder.AddModule(module);
        return builder.Build();
    }
    public int IndexWidth { get; }
    public int MethodCount => _byIndex.Length - 1;
    public string Hash { get; }

    /// <summary>Local SHA-256 digests in ordinal network-name order, independent of global method indices.</summary>
    public IReadOnlyDictionary<string, string> ContractHashes => _contractHashes.Value;

    /// <summary>One escaped network name and hexadecimal digest per line, separated by a tab.</summary>
    public string FormatContracts() => _contractList.Value;

    internal readonly byte[] Digest;
    internal readonly Handshake.EMICapabilities Required;
    public RegisteredMethod this[int index] => Lookup(index).Registered;

    private IndexedMethod Lookup(int index) => index > 0 && index < _byIndex.Length
        ? _byIndex[index] : throw new InvalidDataException("Unknown method index");

    internal NetworkConfiguration(IEnumerable<ContractDescriptor> contracts)
    {
        int count = contracts.Sum(c => c.Methods.Count);
        _byIndex = new IndexedMethod[checked(count + 1)];
        if (count <= byte.MaxValue)
        {
            IndexWidth = 1;
            _decode = static s => s[0];
            _encode = static (s, i) => s[0] = checked((byte)i);
        }
        else if (count <= ushort.MaxValue)
        {
            IndexWidth = 2;
            _decode = static s => BinaryPrimitives.ReadUInt16LittleEndian(s);
            _encode = static (s, i) => BinaryPrimitives.WriteUInt16LittleEndian(s, checked((ushort)i));
        }
        else
        {
            IndexWidth = 4;
            _decode = BinaryPrimitives.ReadInt32LittleEndian;
            _encode = BinaryPrimitives.WriteInt32LittleEndian;
        }
        var names = new Dictionary<string, FrozenDictionary<string, RegisteredMethod>>(StringComparer.Ordinal);
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        Append(hash, "EMI/4/SP4/LE/UTF8/refs012/index1/" + IndexWidth.ToString(CultureInfo.InvariantCulture));
        int index = 0;
        foreach (var c in contracts)
        {
            AppendContractHeader(hash, c.Name, c.Methods.Count);
            int first = index + 1;
            var map = new Dictionary<string, RegisteredMethod>(StringComparer.Ordinal);
            foreach (var m in c.Methods.OrderBy(m => m.Signature, StringComparer.Ordinal))
            {
                Append(hash, m.Canonical());
                if (m.Ordered >= 0) Required |= Handshake.EMICapabilities.OrderedRpc;
                if (m.Latest >= 0) Required |= Handshake.EMICapabilities.Latest;
                ++index;
                var registered = new RegisteredMethod(index, c.Name, m);
                _byIndex[index] = new(registered, first);
                map.Add(m.Signature, registered);
            }
            names.Add(c.Name, map.ToFrozenDictionary(StringComparer.Ordinal));
        }
        _byName = names.ToFrozenDictionary(StringComparer.Ordinal);
        Digest = hash.GetHashAndReset();
        Hash = Convert.ToHexString(Digest);
        _contractHashes = new(BuildContractHashes);
        _contractList = new(BuildContractList);
    }

    private static void Append(IncrementalHash hash, string value)
    {
        var utf8 = Encoding.UTF8.GetBytes(value);
        Span<byte> length = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(length, utf8.Length);
        hash.AppendData(length);
        hash.AppendData(utf8);
    }

    private static void AppendContractHeader(IncrementalHash hash, string name, int count)
    {
        Append(hash, name);
        Append(hash, count.ToString(CultureInfo.InvariantCulture));
    }

    private IReadOnlyDictionary<string, string> BuildContractHashes()
    {
        var result = new SortedDictionary<string, string>(StringComparer.Ordinal);
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        for (int first = 1; first < _byIndex.Length;)
        {
            var name = _byIndex[first].Registered.Contract;
            int count = _byName[name].Count;
            // Registered methods already follow the handshake's canonical order.
            // Exclude the global prefix (including index width) and all absolute indices.
            AppendContractHeader(hash, name, count);
            foreach (var entry in _byIndex.AsSpan(first, count)) Append(hash, entry.Registered.Method.Canonical());
            result.Add(name, Convert.ToHexString(hash.GetHashAndReset()));
            first += count;
        }
        return new ReadOnlyDictionary<string, string>(result);
    }

    private string BuildContractList() => string.Join("\n", ContractHashes.Select(static entry =>
        entry.Key.Replace("\\", "\\\\").Replace("\r", "\\r").Replace("\n", "\\n").Replace("\t", "\\t")
            + "\t" + entry.Value));

    public int ReadIndex(ReadOnlySpan<byte> bytes) => ReadMethod(bytes).Registered.Index;

    internal IndexedMethod ReadMethod(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length < IndexWidth) throw new InvalidDataException("Truncated method index");
        return Lookup(_decode(bytes));
    }

    public void WriteIndex(Span<byte> destination, int index) => _encode(destination, this[index].Index);

    internal RegisteredMethod[] Resolve(ContractDescriptor contract) => Resolve(contract, out _);

    internal RegisteredMethod[] Resolve(ContractDescriptor contract, out int first)
    {
        if (!_byName.TryGetValue(contract.Name, out var map) || map.Count != contract.Methods.Count)
            throw new InvalidOperationException($"Contract {contract.Name} is not configured");
        var result = new RegisteredMethod[map.Count];
        first = 0;
        Span<bool> seen = result.Length <= 256 ? stackalloc bool[result.Length] : new bool[result.Length];
        seen.Clear();
        for (int i = 0; i < result.Length; ++i)
        {
            var method = contract.Methods[i];
            if (!map.TryGetValue(method.Signature, out var registered) || registered.Method != method)
                throw new InvalidOperationException($"Unknown method {contract.Name}.{method.Signature}");
            if (i == 0) first = _byIndex[registered.Index].First;
            ref bool present = ref seen[registered.Index - first];
            if (present) throw new InvalidOperationException($"Duplicate method {contract.Name}.{method.Signature}");
            present = true;
            result[i] = registered;
        }
        return result;
    }
}
