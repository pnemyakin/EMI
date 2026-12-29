using SmartPackager;

namespace EMI.Replication;

/// <summary>Collects the RPC handles owned by one visible instance, during BindMany only.</summary>
public sealed class ReplicaBindings
{
    internal const int Maximum = 255;
    private readonly Client _client;
    private RpcBinding? _first;
    private List<RpcBinding>? _others;
    private bool _completed;
    internal int Count => _first == null ? 0 : 1 + (_others?.Count ?? 0);
    internal int Bytes { get; private set; } = 1; // count byte

    internal ReplicaBindings(Client client) => _client = client;

    /// <summary>Transfer ownership of a newly created binding. Each contract may appear once.</summary>
    public void Add(RpcBinding binding)
    {
        ArgumentNullException.ThrowIfNull(binding);
        if (_completed) throw new InvalidOperationException("Bind only while showing the replica");
        if (binding.Connection != _client || !binding.Active || binding.Shared)
            throw new ArgumentException("Expected a live binding for this connection", nameof(binding));
        if (Count >= Maximum || _first?.Contract == binding.Contract ||
            _others?.Any(item => item.Contract == binding.Contract) == true)
        {
            binding.Dispose();
            throw new InvalidOperationException("Duplicate replica interface or too many bindings");
        }
        if (_first == null) _first = binding;
        else (_others ??= []).Add(binding);
        Bytes += _client.Configuration.IndexWidth + WireNumbers.Size((ulong)binding.Address.Value);
    }

    internal void Complete() => _completed = true;

    internal void Release()
    {
        _completed = true;
        _first?.Dispose();
        if (_others != null) foreach (var binding in _others) binding.Dispose();
    }

    internal void Write(ref WireWriter writer)
    {
        writer.Take(1)[0] = (byte)Count;
        if (_first != null) WriteBinding(ref writer, _first);
        if (_others != null) foreach (var next in _others) WriteBinding(ref writer, next);
    }

    private void WriteBinding(ref WireWriter writer, RpcBinding binding)
    {
        var config = _client.Configuration;
        config.WriteIndex(writer.Take(config.IndexWidth), binding.FirstIndex);
        WireNumbers.Write(ref writer, (ulong)binding.Address.Value);
    }
}
