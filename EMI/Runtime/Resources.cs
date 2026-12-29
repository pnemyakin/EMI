#nullable enable
using System.Buffers;
using EMI.NGC;
using EMI.Network;
using SmartPackager;

namespace EMI;

/// <summary>One counter set per connection, plus a shared set across the server's listeners.</summary>
internal sealed class LoadBudget(RpcLimits limits)
{
    // Bound a pipeline of maximum-size requests without reserving any space
    // ahead of time. Normal RPC admission remains authoritative for concurrent users.
    internal int RequestWindow(int maxPacketBytes) => Math.Min(
        Math.Min(limits.PendingRequests, Math.Min(limits.SendQueue, limits.OrderWindow)),
        Math.Max(1, (int)Math.Min(int.MaxValue, SendLimit / maxPacketBytes)));

    private int _running, _sending;
    private long _outgoingBytes;
    private readonly System.Threading.Lock _gate = new();

    // Admission must test both limits against the same snapshot. A call leaves
    // the queue before the decoder (or an OwnedBlock) releases its bytes.
    // The usual limits fit count and bytes in the high and low words respectively.
    private const long OneCall = 1L << 32;
    private long _input;
    private readonly WideInput? _wide = limits.QueuedBytes > uint.MaxValue ? new() : null;

    // Keep the full Int64 allowance for unusually large queues, under _gate.
    private sealed class WideInput
    {
        internal int Calls;
        internal long Bytes;
    }

    internal bool TryQueue(int bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        if (_wide is { } wide) return TryQueueWide(wide, bytes);
        long state = Volatile.Read(ref _input);
        while ((state >> 32) < limits.QueuedCalls && bytes <= limits.QueuedBytes - unchecked((uint)state))
        {
            // Neither half can overflow after checking both immutable limits.
            long seen = Interlocked.CompareExchange(ref _input, state + OneCall + bytes, state);
            if (seen == state) return true;
            state = seen;
        }
        return false;
    }

    private bool TryQueueWide(WideInput wide, int bytes)
    {
        lock (_gate)
        {
            if (wide.Calls >= limits.QueuedCalls || bytes > limits.QueuedBytes - wide.Bytes) return false;
            ++wide.Calls;
            wide.Bytes += bytes;
            return true;
        }
    }

    internal void Dequeue()
    {
        if (_wide is { } wide) { lock (_gate) --wide.Calls; }
        else Interlocked.Add(ref _input, -OneCall);
    }

    internal void ReleaseBytes(int bytes)
    {
        if (_wide is { } wide) { lock (_gate) wide.Bytes -= bytes; }
        else if (bytes != 0) Interlocked.Add(ref _input, -bytes);
    }

    internal bool TryRun()
    {
        int running = Volatile.Read(ref _running);
        while (running < limits.RunningCalls)
        {
            int before = Interlocked.CompareExchange(ref _running, running + 1, running);
            if (before == running) return true;
            running = before;
        }
        return false;
    }

    internal void Finish() => Interlocked.Decrement(ref _running);
    private TaskCompletionSource? _space;
    private int _requests, _forwards, _replies;
    private long _replyBytes;
    internal long SendLimit => limits.SendBytes;
    // Fast is a preflight check, not a reservation. Publish a single decision
    // under the gate so readers never combine counters from different frames.
    // Admission still rechecks both limits atomically in TrySend.
    private volatile bool _sendFull;
    internal bool HasSendCapacity => !_sendFull;

    internal bool TryPending(bool forward)
    {
        lock (_gate)
        {
            if (forward) { if (_forwards >= limits.PendingForwards) return false; ++_forwards; }
            else { if (_requests >= limits.PendingRequests) return false; ++_requests; }
            return true;
        }
    }

    private TaskCompletionSource? _requestSpace;

    // Recheck after a local refusal, so a completion between refusal and
    // subscription cannot be missed. The next admission still owns the final check.
    internal Task? RequestSpace(int bytes)
    {
        lock (_gate)
        {
            if (_sending >= limits.SendQueue || bytes > limits.SendBytes - _outgoingBytes)
                return (_space ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
            if (_requests >= limits.PendingRequests)
                return (_requestSpace ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
            return null;
        }
    }

    internal void CompletePending(bool forward)
    {
        lock (_gate)
        {
            if (forward) { --_forwards; return; }
            --_requests;
            _requestSpace?.TrySetResult();
            _requestSpace = null;
        }
    }

    // Replies have an independent allowance. A saturated outgoing queue must not deadlock a nested call.
    internal bool TryReply(int bytes)
    {
        lock (_gate)
        {
            if (_replies >= limits.PendingRequests || bytes > limits.SendBytes - _replyBytes) return false;
            ++_replies;
            _replyBytes += bytes;
            return true;
        }
    }
    internal void Replied(int bytes) { lock (_gate) { --_replies; _replyBytes -= bytes; } }

    internal bool TrySend(int bytes, bool watch, out Task? wait)
    {
        wait = null;
        lock (_gate)
        {
            if (_sending >= limits.SendQueue || bytes > limits.SendBytes - _outgoingBytes)
            {
                if (watch) wait = (_space ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
                return false;
            }
            ++_sending;
            _outgoingBytes += bytes;
            if (_sending == limits.SendQueue || _outgoingBytes == limits.SendBytes) _sendFull = true;
            return true;
        }
    }

    internal void Sent(int bytes)
    {
        TaskCompletionSource? signal;
        lock (_gate)
        {
            --_sending;
            _outgoingBytes -= bytes;
            if (_sendFull) _sendFull = _outgoingBytes == limits.SendBytes;
            signal = _space;
            _space = null;
        }
        signal?.TrySetResult();
    }
    internal (int Queued, long Bytes, int Running, int Sending, long Outgoing) Snapshot()
    {
        lock (_gate)
        {
            int running = Volatile.Read(ref _running);
            if (_wide is { } wide) return (wide.Calls, wide.Bytes, running, _sending, _outgoingBytes);
            long state = Volatile.Read(ref _input);
            return ((int)(state >> 32), unchecked((uint)state), running, _sending, _outgoingBytes);
        }
    }
}

public readonly record struct RpcLoad(int Queued, long QueuedBytes, int Running, int Sending, long SendBytes,
    int PendingReplies, long FastSkipped, float? DeliveryEstimate);

/// <summary>Used by generated proxies. The original owner and every accepting queue each hold a reference.</summary>
public sealed class RpcPayload : IDisposable, INGCArray
{
    private readonly byte[] _bytes;
    private readonly BufferBudget? _budget;
    private int _references = 1;
    internal readonly int Prefix;
    internal readonly bool SharedHeader;
    public int Length { get; private set; }
    /// <summary>Finish an oversized reservation before submitting it to the send queue.</summary>
    public void Trim(int length)
    {
        if (Volatile.Read(ref _references) != 1) throw new InvalidOperationException("The payload is already shared");
        Length = (uint)length <= (uint)Length ? length : throw new ArgumentOutOfRangeException(nameof(length));
    }
    public Span<byte> Span => _bytes.AsSpan(Prefix, Length);
    internal Span<byte> Header => _bytes.AsSpan(0, Prefix);
    internal ReadOnlySpan<byte> Packet => _bytes.AsSpan(0, Prefix + Length);
    byte[] INGCArray.Bytes => _bytes;
    int INGCArray.Length => Prefix + Length;
    int INGCArray.Offset { get; set; }
    internal RpcPayload(int length, int prefix = 0, BufferBudget? budget = null, bool sharedHeader = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        Length = length;
        Prefix = prefix;
        SharedHeader = sharedHeader;
        _budget = budget;
        _bytes = BufferBudget.Rent(checked(prefix + length), budget);
    }

    internal RpcPayload Retain()
    {
        Interlocked.Increment(ref _references);
        return this;
    }
    public void Dispose()
    {
        if (Interlocked.Decrement(ref _references) == 0) BufferBudget.Return(_bytes, _budget);
    }
}

// A regular frame transfers the original packet to its only consumer.
// Only a batch needs a reference count across independently dispatched calls.
internal ref struct FrameLease(INGCArray packet)
{
    private INGCArray? _packet = packet;
    private PacketPool.SharedPacket? _batch;

    internal void BeginBatch()
    {
        _batch = PacketPool.Share(_packet!);
        _packet = null;
    }

    internal IDisposable Take()
    {
        if (_batch != null) return _batch.Retain();
        var result = _packet ?? throw new InvalidOperationException("The packet was already transferred");
        _packet = null;
        return result;
    }

    internal void Dispose()
    {
        _batch?.Dispose();
        _packet?.Dispose();
    }
}

public sealed class OwnedBlock : IDisposable
{
    private IDisposable? _owner;
    private readonly ReadOnlyMemory<byte> _bytes;
    public ReadOnlyMemory<byte> Memory => _owner != null ? _bytes : throw new ObjectDisposedException(nameof(OwnedBlock));
    public ReadOnlySpan<byte> Span => Memory.Span;
    public int Length => Memory.Length;

    public OwnedBlock(IMemoryOwner<byte> owner, int length) : this(owner, owner.Memory[..length]) { }
    internal OwnedBlock(IDisposable owner, ReadOnlyMemory<byte> bytes)
    {
        _owner = owner;
        _bytes = bytes;
    }
    public void Dispose() => Interlocked.Exchange(ref _owner, null)?.Dispose();
}

public delegate T ReplyReader<T>(Client client, scoped ref WireReader reader);
public delegate ValueTask RpcInvoker(RpcInvocation invocation);
public delegate void RpcNotificationInvoker(scoped RpcNotification notification);

/// <summary>Stack-only input for a synchronous generated notification. It cannot
/// be captured by user code or kept after the receiver returns.</summary>
public readonly ref struct RpcNotification
{
    private readonly RpcInvocation _call;
    internal RpcNotification(RpcInvocation call) => _call = call;
    public Client Client => _call.Client;
    public object Handler => _call.Handler;
    public ForwardingContext Forwarding => _call.Forwarding;
    public CancellationToken Cancellation => _call.Cancellation;
    public ReadOnlySpan<byte> Body => _call.Body;
    public RawBuffer ReadRaw(scoped ref WireReader reader) => _call.ReadRaw(ref reader);
    public OwnedBlock TakeBlock(scoped ref WireReader reader) => _call.TakeBlock(ref reader);
    public void Decoded(bool independent) => _call.Decoded(independent);
}

// A dispatcher may invoke a callback more than once or retain it after unbind.
// It only gets the client and a single-use dispatch ID, never the reusable object.
internal readonly record struct PostedInvocation(Client Client, long DispatchId)
{
    internal void Start() => _ = Client.Run(DispatchId);
    internal void Dropped() => Client.DropInvocation(DispatchId);
}

// The same object travels through admission, dispatch and invocation. Only an
// explicit OwnedBlock needs a separate owner that can outlive the invocation.
public sealed class RpcInvocation
{
    internal long DispatchId;
    internal PostedInvocation Posted => new(Client, DispatchId);
    internal ThreadPoolDispatcher.WorkItem? Worker;
    internal RegisteredMethod Method = null!;
    internal RpcBinding? Binding;
    internal RpcAddress Address;
    internal long Id, Sequence;
    internal long? Origin;
    internal int BodyBytes;
    internal Client.OrderedLane? Order;
    internal Client.LatestLane? Latest;
    internal bool Superseded => Latest is { } lane && Volatile.Read(ref lane.Highest) != Sequence;
    internal int Answered;
    internal volatile bool Revoked;
    internal bool IsDecoded;
    internal RpcPayload? Result;

    private IDisposable? _lease;
    private ReadOnlyMemory<byte> _body;
    private OwnedBlock? _transfer;
    private List<RawBuffer>? _raw;
#if EMI_PROFILE
    internal long Enqueued;
    private long _decoding;
    public void ProfilePacked(long start, int length) =>
        NetworkProfiler.Active?.Method(Method, RpcFlow.SendReply).Packed(start, length);
#endif

    public Client Client { get; }
    public object Handler { get; internal set; } = null!;
    /// <summary>Generated Latest stubs check this after decoding, immediately before invoking the handler.</summary>
    public bool IsCurrent => !Superseded && Binding!.Active && Client.IsConnect;
    public ForwardingContext Forwarding => new(Origin);
    public CancellationToken Cancellation { get; private set; }
    public ReadOnlySpan<byte> Body => HasInput ? _body.Span : throw new ObjectDisposedException(nameof(RpcInvocation));
    internal bool HasInput => _lease != null;

    internal RpcInvocation(Client client) => Client = client;

    internal void Initialize(long dispatchId, RegisteredMethod method, RpcBinding? binding, RpcAddress address,
        long id, long? origin, long sequence, IDisposable? lease, ReadOnlyMemory<byte> body)
    {
        DispatchId = dispatchId;
#if EMI_PROFILE
        Enqueued = NetworkProfiler.Timestamp();
#endif
        Method = method;
        Binding = binding;
        Address = address;
        Id = id;
        Origin = origin;
        Sequence = sequence;
        _lease = lease;
        _body = body;
        BodyBytes = body.Length;
    }

    // Only after Release and only for a notification with no reply or lane.
    internal void ResetNotification()
    {
        System.Diagnostics.Debug.Assert(Id == 0 && Order == null && Latest == null &&
            _lease == null && Result == null && !Revoked);
        Binding = null;
        Handler = null!;
        Method = null!;
        _transfer = null;
        Cancellation = default;
        IsDecoded = false;
        Answered = 0;
    }

    internal void Begin(CancellationToken token)
    {
        Cancellation = token;
#if EMI_PROFILE
        _decoding = NetworkProfiler.Timestamp();
#endif
    }

    internal void ReleaseInput()
    {
        if (_lease == null) return;
        var lease = Interlocked.Exchange(ref _lease, null);
        if (lease == null) return;
        _body = default;
        ReleaseInput(Client, lease, BodyBytes);
    }

    private static void ReleaseInput(Client client, IDisposable lease, int length)
    {
        lease.Dispose();
        client.Budget.ReleaseBytes(length);
        client.Owner?.Budget.ReleaseBytes(length);
    }

    // OwnedBlock.Dispose detaches its owner exactly once.
    private sealed class TransferredInput(Client client, IDisposable lease, int length) : IDisposable
    {
        public void Dispose() => ReleaseInput(client, lease, length);
    }

    public RawBuffer ReadRaw(scoped ref WireReader reader)
    {
        var value = ReadRawResult(Client, ref reader);
        (_raw ??= []).Add(value);
        return value;
    }

    public static RawBuffer ReadRawResult(Client client, scoped ref WireReader reader)
    {
        var span = reader.Bytes();
        var result = client.RentBlock(span.Length);
        span.CopyTo(result.Span);
        return result;
    }

    public OwnedBlock TakeBlock(scoped ref WireReader reader)
    {
        var span = reader.Bytes();
        reader.Finish();
        var data = _body.Slice(reader.Position - span.Length, span.Length);
        var lease = Interlocked.Exchange(ref _lease, null) ?? throw new InvalidDataException();
        _body = default;
        return _transfer = new OwnedBlock(new TransferredInput(Client, lease, BodyBytes), data);
    }

    public void Decoded(bool independent)
    {
#if EMI_PROFILE
        NetworkProfiler.Active?.Method(Method, RpcFlow.Receive).Decoded(_decoding, BodyBytes);
#endif
        IsDecoded = true;
        _transfer = null; // from this point the handler owns its explicit block
        if (independent) ReleaseInput();
    }

    public Span<byte> Reply(int size)
    {
        if (size > Client.Settings.SendLimit - Client.ResponseHeader) throw new ResponseSizeException();
        Result = new RpcPayload(size, Client.ResponseHeader, Client.Buffers);
        return Result.Span;
    }

    internal void Release()
    {
        _transfer?.Dispose();
        if (_raw is { Count: > 0 } buffers)
        {
            foreach (var raw in buffers) raw.Dispose();
            // The common case is a single raw argument. Reusing the empty list
            // must never keep packet leases or oversized argument lists alive.
            if (buffers.Capacity <= 4) buffers.Clear();
            else _raw = null;
        }
        ReleaseInput();
        Result?.Dispose();
    }
    internal sealed class ResponseSizeException : Exception;
}
