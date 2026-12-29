#nullable enable

namespace EMI;

public sealed class RpcImplementation
{
    public ContractDescriptor Description { get; }
    internal object Handler { get; }
    internal Delegate[] Invokers { get; }
    internal Func<Client, bool> Compatible { get; }

    public RpcImplementation(ContractDescriptor description, object handler,
        RpcInvoker[] invokers, Func<Client, bool> compatible)
        : this(description, handler, (Delegate[])invokers, compatible) { }

    // Only the synchronous form receives a stack-only view. A regular invoker
    // can keep its RpcInvocation, even if it completes synchronously.
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    public static RpcImplementation Generated(ContractDescriptor description, object handler,
        Delegate[] invokers, Func<Client, bool> compatible) => new(description, handler, invokers, compatible);

    private RpcImplementation(ContractDescriptor description, object handler,
        Delegate[] invokers, Func<Client, bool> compatible)
    {
        Description = description;
        Handler = handler ?? throw new ArgumentNullException(nameof(handler));
        Compatible = compatible;
        Invokers = invokers.ToArray();
        if (Invokers.Length != description.Methods.Count)
            throw new ArgumentException("Expected one invoker for each method");
        for (int i = 0; i < Invokers.Length; ++i)
        {
            if (Invokers[i] is RpcInvoker) continue;
            if (Invokers[i] is not RpcNotificationInvoker || description.Methods[i].Completion != RpcCompletion.Notification)
                throw new ArgumentException("Invalid invoker for " + description.Methods[i].Signature);
        }
    }
}

public sealed record BindingOptions
{
    public IRpcDispatcher? Dispatcher { get; init; }
    public TimeSpan? ExecutionTimeout { get; init; }
    public RpcConcurrencyGroup? Group { get; init; }
    public Func<MethodDescriptor, RpcConcurrencyGroup?>? SelectGroup { get; init; }
}

public sealed class RpcConcurrencyGroup
{
    private readonly SemaphoreSlim _slots;
    public RpcConcurrencyGroup(int limit) => _slots = new(limit, limit);
    internal bool Enter() => _slots.Wait(0);
    internal void Exit() => _slots.Release();
}

public sealed class RpcBinding : IDisposable
{
    private readonly Client _client;
    internal Client Connection => _client;
    private readonly CancellationTokenSource _stop = new();
    private readonly System.Threading.Lock _gate = new();
    private int _users;
    private volatile bool _closed;
    private object? _handler;
    private Delegate[]? _invokers;
    internal readonly ForwardRoute? Route;
    internal readonly BindingOptions Options;
    internal readonly int FirstIndex;
    internal readonly int MethodCount;
    public string Contract { get; }
    public long Instance { get; }
    public RpcAddress Address { get; }
    internal bool Shared { get; init; }
    public bool Active => !_closed;
    internal bool Cancelled => _stop.IsCancellationRequested;

    internal RpcBinding(Client client, ContractDescriptor descriptor, RegisteredMethod[] methods, int first,
        long instance, RpcAddress address, BindingOptions options, RpcImplementation? implementation, ForwardRoute? route)
    {
        _client = client;
        Contract = descriptor.Name;
        Instance = instance;
        Address = address;
        Route = route;
        Options = options;
        FirstIndex = first;
        MethodCount = methods.Length;
        if (implementation == null) return;
        _handler = implementation.Handler;
        _invokers = ResolveInvokers(implementation, methods, first);
    }

    private static Delegate[] ResolveInvokers(RpcImplementation implementation, RegisteredMethod[] methods, int first)
    {
        // A hand-written descriptor and a generated proxy may declare the same
        // methods in different orders. Resolve that permutation once per implementation.
        for (int i = 0; i < methods.Length; ++i)
        {
            if (methods[i].Index == first + i) continue;
            var ordered = new Delegate[methods.Length];
            for (int j = 0; j < methods.Length; ++j)
                ordered[methods[j].Index - first] = implementation.Invokers[j];
            return ordered;
        }
        return implementation.Invokers;
    }

    /// <summary>
    /// Keeps the address, options and pending queue. Calls already admitted for execution
    /// retain the old implementation. Queued calls select the implementation when they start.
    /// </summary>
    public void Replace(RpcImplementation implementation)
    {
        ArgumentNullException.ThrowIfNull(implementation);
        ObjectDisposedException.ThrowIf(_closed, this);
        if (Route != null || Shared) throw new InvalidOperationException("Only a local binding can be replaced");
        if (implementation.Description.Name != Contract) throw new InvalidOperationException("Different contract");
        if (!implementation.Compatible(_client)) throw new InvalidOperationException("Incompatible session");
        var methods = _client.Configuration.Resolve(implementation.Description, out int first);
        var invokers = ResolveInvokers(implementation, methods, first);
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            _handler = implementation.Handler;
            _invokers = invokers;
        }
    }

    internal bool Enter(RpcInvocation item, out CancellationToken token, out Delegate? invoker)
    {
        lock (_gate)
        {
            token = default;
            invoker = null;
            if (_closed) return false;
            // Capture both parts together before decoding, including for asynchronous invokers.
            item.Handler = _handler!;
            invoker = _invokers?[item.Method.Index - FirstIndex];
            ++_users;
            token = _stop.Token;
            return true;
        }
    }

    internal void Exit()
    {
        lock (_gate) if (--_users == 0 && _closed) _stop.Dispose();
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (_closed) return;
            _closed = true;
            _handler = null;
            _invokers = null;
            ++_users; // keep the source alive until cancellation callbacks finish
        }
        _client.Unbind(this);
        _ = Cancel();
    }

    private async Task Cancel()
    {
        try { await _stop.CancelAsync().ConfigureAwait(false); }
        catch (Exception ex) { _client.ReportLocal(ex); }
        finally { Exit(); }
    }
}

public readonly record struct ForwardTarget(Client Client, RpcAddress Address = default);
public delegate IReadOnlyList<ForwardTarget> ForwardRoute(Client sender, RegisteredMethod method, RpcAddress address);
public sealed record BindingInfo(RegisteredMethod Method, RpcAddress Address, bool Registered, bool Forwarded, bool Shared);

public sealed partial class Client
{
    private readonly object _bindingGate = new();
    private readonly Dictionary<(string, long), RpcBinding> _instances = [];
    private readonly Dictionary<(int, RpcAddress), RpcBinding> _bindings = [];
    private readonly HashSet<string> _defaultUsed = new(StringComparer.Ordinal);
    private long _generation;
    public IRpcSession? Session { get; internal set; }

    public bool CanSupply<T>() => this is T || Session is T;
    public T Caller<T>() => this is T client ? client : Session is T session ? session :
        throw new InvalidOperationException("Incompatible caller context");

    public RpcBinding Bind(RpcImplementation implementation, long instance = 0, BindingOptions? options = null) =>
        Bind(implementation, instance, options, false);

    internal RpcBinding Bind(RpcImplementation implementation, long instance, BindingOptions? options, bool shared)
    {
        if (!implementation.Compatible(this)) throw new InvalidOperationException("Incompatible session");
        return Install(implementation.Description, instance, options, implementation, null, shared);
    }

    public RpcBinding Forward(ContractDescriptor contract, ForwardRoute route, long instance = 0)
    {
        if (Owner == null) throw new InvalidOperationException("Only a server may install forwarding");
        ArgumentNullException.ThrowIfNull(route);
        return Install(contract, instance, null, null, route);
    }

    private RpcBinding Install(ContractDescriptor descriptor, long instance, BindingOptions? options,
        RpcImplementation? implementation, ForwardRoute? route, bool shared = false)
    {
        var methods = Configuration.Resolve(descriptor, out int first);
        if (options?.ExecutionTimeout is { } timeout && (timeout <= TimeSpan.Zero || timeout.TotalMilliseconds > int.MaxValue))
            throw new ArgumentOutOfRangeException(nameof(options));
        lock (_bindingGate)
        {
            ObjectDisposedException.ThrowIf(_reason != null, this);
            var key = (descriptor.Name, instance);
            if (_instances.ContainsKey(key)) throw new InvalidOperationException("Interface already bound");
            // The first default binding is compact. Once revoked, zero can never denote a replacement.
            var address = instance == 0 && _defaultUsed.Add(descriptor.Name) ? default : new RpcAddress(checked(++_generation));
            var binding = new RpcBinding(this, descriptor, methods, first, instance, address, options ?? new(), implementation, route)
            { Shared = shared };
            _instances.Add(key, binding);
            _bindings.Add((first, address), binding);
            return binding;
        }
    }

    internal void Unbind(RpcBinding binding)
    {
        lock (_bindingGate)
        {
            _instances.Remove((binding.Contract, binding.Instance));
            _bindings.Remove((binding.FirstIndex, binding.Address));
        }
        RevokeQueued(binding);
    }

    private RpcBinding? Find(int firstIndex, RpcAddress address)
    {
        lock (_bindingGate) return _bindings.GetValueOrDefault((firstIndex, address));
    }

    public IReadOnlyList<BindingInfo> Inspect(ContractDescriptor contract, long instance = 0)
    {
        var methods = Configuration.Resolve(contract);
        lock (_bindingGate)
        {
            _instances.TryGetValue((contract.Name, instance), out var binding);
            return methods.Select(m => new BindingInfo(m, binding?.Address ?? default, binding?.Active == true,
                binding?.Route != null, binding?.Shared == true)).ToArray();
        }
    }
}
