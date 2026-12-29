#nullable enable
using System.Buffers.Binary;
using EMI.Network;

namespace EMI;

public sealed partial class Client
{
    private readonly Dictionary<long, RpcInvocation> _waiting = [];
    private readonly Stack<RpcInvocation> _notifications = [];
    private readonly System.Threading.Lock _waitingGate = new();
    private long _nextDispatchId;
    private readonly object _orderGate = new();
    private readonly Dictionary<int, OrderedLane> _ordered = [];
    private readonly Dictionary<(string, RpcAddress, int), LatestLane> _latest = [];

    internal sealed class OrderedLane
    {
        internal long Next = 1;
        internal readonly SortedDictionary<long, RpcInvocation> Waiting = [];
        internal RpcInvocation? Current;
    }

    internal sealed class LatestLane
    {
        internal long Highest;
        internal bool Busy;
        internal RpcInvocation? Next;
    }

    private static long GetLong(ref ReadOnlySpan<byte> span)
    {
        long value = BinaryPrimitives.ReadInt64LittleEndian(span);
        if (value <= 0) throw new InvalidDataException("Invalid RPC identifier");
        span = span[8..];
        return value;
    }

    private void ReceiveCall(ref FrameLease lease, ReadOnlyMemory<byte> packet, bool batched)
    {
        var flags = (FrameKind)packet.Span[0];
        if ((flags & ~(FrameKind.Address | FrameKind.Forwarded)) != FrameKind.Call)
            throw new InvalidDataException("Unknown frame type");
        var indexed = Configuration.ReadMethod(packet.Span[1..]);
        var method = indexed.Registered;
        var m = method.Method;
        if (batched && (m.Completion != RpcCompletion.Notification || m.Urgent) ||
            m.Direction == (IsServerSide ? RpcDirection.ToClient : RpcDirection.ToServer) ||
            IsServerSide && (flags & FrameKind.Forwarded) != 0)
            throw new InvalidDataException("Invalid RPC direction or delivery");
        var span = packet.Span[(1 + Configuration.IndexWidth)..];
        RpcAddress address = (flags & FrameKind.Address) != 0 ? new(GetLong(ref span)) : default;
        long? origin = (flags & FrameKind.Forwarded) != 0 ? GetLong(ref span) : null;
        long id = m.RequiresReply ? GetLong(ref span) : 0;
        long sequence = m.Ordered >= 0 || m.Latest >= 0 ? GetLong(ref span) : 0;
        if (m.FixedSize >= 0 && span.Length != m.FixedSize)
            throw new InvalidDataException($"Invalid {method.Contract}.{m.Signature} size. Expected {m.FixedSize}, received {span.Length}");

        var binding = Find(indexed.First, address);
        var rate = _limiter?.TryConsume() ?? RateLimitResult.Accept;
        if (rate == RateLimitResult.Kick) { _ = CloseAsync(DisconnectCode.Overload, "RPC rate exceeded"); return; }
        RpcError refusal = RpcError.None;
        if (binding == null) refusal = RpcError.HandlerNotRegistered;
        else if (rate == RateLimitResult.SoftDrop || !ReserveInput(span.Length)) refusal = RpcError.RpcBusy;
        RpcInvocation item;
        if (refusal == RpcError.None)
        {
            lock (_waitingGate)
            {
                long dispatchId = checked(++_nextDispatchId);
                item = _notifications.TryPop(out var free) ? free : new RpcInvocation(this);
                item.Initialize(dispatchId, method, binding, address, id, origin, sequence, lease.Take(), packet[(packet.Length - span.Length)..]);
                _waiting.Add(dispatchId, item);
            }
#if EMI_PROFILE
            NetworkProfiler.Active?.Link(this);
#endif
            if (!IsConnect) { Discard(item); return; }
            if (!binding!.Active) Revoke(item.DispatchId);
        }
        else
        {
            item = new RpcInvocation(this);
            item.Initialize(0, method, binding, address, id, origin, sequence, null, default);
            Reject(item, refusal);
        }
        if (m.Ordered >= 0) InOrder(item, m.Ordered);
        else if (refusal == RpcError.None && !item.Revoked)
        {
            if (m.Latest >= 0) Latest(item, m.Latest);
            else Post(item);
        }
    }

    private bool ReserveInput(int length)
    {
        if (!Budget.TryQueue(length)) return false;
        if (Owner == null || Owner.Budget.TryQueue(length)) return true;
        Budget.Dequeue();
        Budget.ReleaseBytes(length);
        return false;
    }

    private RpcInvocation? Claim(long dispatchId)
    {
        RpcInvocation? item;
        lock (_waitingGate) if (!_waiting.Remove(dispatchId, out item)) return null;
        Budget.Dequeue();
        Owner?.Budget.Dequeue();
        return item;
    }

    private void Recycle(RpcInvocation item)
    {
        item.ResetNotification();
        lock (_waitingGate) if (_notifications.Count < 128) _notifications.Push(item);
    }

    private void Discard(RpcInvocation item) => Claim(item.DispatchId)?.ReleaseInput();

    // Snapshot only dispatch IDs under the lock. A handler can finish and its storage
    // can be rented by a different invocation before we get to this dispatch ID.
    private long[] SnapshotWaiting(RpcBinding? binding = null)
    {
        lock (_waitingGate)
        {
            if (binding == null) return _waiting.Keys.ToArray();
            return _waiting.Where(p => p.Value.Binding == binding).Select(p => p.Key).ToArray();
        }
    }

    private void RevokeQueued(RpcBinding binding)
    {
        foreach (long dispatchId in SnapshotWaiting(binding)) Revoke(dispatchId);
        lock (_orderGate)
        {
            for (int i = 0; i < binding.MethodCount; ++i)
            {
                int group = Configuration[binding.FirstIndex + i].Method.Latest;
                if (group >= 0) _latest.Remove((binding.Contract, binding.Address, group));
            }
        }
    }

    private void Revoke(long dispatchId)
    {
        var item = Claim(dispatchId);
        if (item == null) return;
        RpcInvocation? ready = null;
        lock (_orderGate)
        {
            item.Revoked = true;
            if (item.Order is { } lane && lane.Current == item)
            {
                lane.Current = null;
                ready = Next(lane);
            }
        }
        item.ReleaseInput();
        if (IsConnect) Reject(item, RpcError.HandlerNotRegistered);
        if (ready != null) Post(ready);
    }

    private void DropQueued()
    {
        lock (_orderGate)
        {
            _ordered.Clear();
            _latest.Clear();
        }
        foreach (long dispatchId in SnapshotWaiting()) Claim(dispatchId)?.ReleaseInput();
    }

    private void InOrder(RpcInvocation item, int channel)
    {
        RpcInvocation? ready;
        lock (_orderGate)
        {
            if (!_ordered.TryGetValue(channel, out var lane)) _ordered[channel] = lane = new();
            if (item.Sequence - lane.Next >= _options.Limits.OrderWindow)
            {
                Discard(item);
                throw new InvalidDataException("RPC reorder window exceeded");
            }
            if (item.Sequence < lane.Next || !lane.Waiting.TryAdd(item.Sequence, item))
            {
                Discard(item);
                return;
            }
            item.Order = lane;
            ready = Next(lane);
        }
        if (ready != null) Post(ready);
    }

    private static RpcInvocation? Next(OrderedLane lane)
    {
        if (lane.Current != null) return null;
        while (lane.Waiting.Remove(lane.Next, out var next))
        {
            ++lane.Next;
            if (!next.HasInput || next.Revoked) continue; // already rejected, consume its sequence number
            lane.Current = next;
            return next;
        }
        return null;
    }

    private void Latest(RpcInvocation item, int group)
    {
        var key = (item.Method.Contract, item.Address, group);
        lock (_orderGate)
        {
            if (item.Revoked) return;
            if (!_latest.TryGetValue(key, out var lane)) _latest[key] = lane = new();
            if (item.Sequence <= lane.Highest) { Discard(item); return; }
            Volatile.Write(ref lane.Highest, item.Sequence);
            item.Latest = lane;
            if (lane.Busy)
            {
                if (lane.Next != null) Discard(lane.Next);
                lane.Next = item;
                return;
            }
            lane.Busy = true;
        }
        Post(item);
    }

    private void Advance(RpcInvocation item, bool completed)
    {
        if (!IsConnect) return;
        RpcInvocation? next = null;
        if (item.Order is { } order)
        {
            lock (_orderGate) { order.Current = null; next = Next(order); }
        }
        if (completed && item.Latest is { } latest)
        {
            lock (_orderGate)
            {
                next = latest.Next;
                latest.Next = null;
                latest.Busy = next != null;
            }
        }
        if (next != null) Post(next);
    }

    [ThreadStatic] private static bool _posting;
    [ThreadStatic] private static Queue<(Client Client, RpcInvocation Item)>? _deferred;

    private void Post(RpcInvocation item)
    {
        if (item.Order == null && item.Latest == null) { Dispatch(item); return; }
        // An inline dispatcher or a synchronous refusal can release another item before Post
        // returns. Drain those items iteratively, without recursing through the reorder window.
        if (_posting)
        {
            (_deferred ??= new()).Enqueue((this, item));
            return;
        }
        _posting = true;
        try
        {
            Dispatch(item);
            while (_deferred != null && _deferred.TryDequeue(out var next)) next.Client.Dispatch(next.Item);
        }
        finally { _posting = false; }
    }

    private void Dispatch(RpcInvocation item)
    {
        if (item.Revoked) return;
        var dispatcher = item.Binding!.Options.Dispatcher ?? _options.Dispatcher;
        var posted = item.Posted;
        try { dispatcher.PostInvocation(item); }
        catch (Exception ex) { ReportLocal(ex); posted.Dropped(); }
    }

    internal void DropInvocation(long dispatchId)
    {
        var item = Claim(dispatchId);
        if (item == null) return;
        item.ReleaseInput();
        Reject(item, RpcError.RpcBusy);
        Advance(item, true);
    }

    private void Reject(RpcInvocation item, RpcError code, Exception? ex = null)
    {
        // Closing cancels all bindings. That cancellation must not race the close frame
        // with a spurious HandlerCancelled response on a disappearing route.
        if (!IsConnect || Interlocked.Exchange(ref item.Answered, 1) != 0) return;
#if EMI_PROFILE
        if (item.Method.Method.Fast && code == RpcError.RpcBusy) ProfileSkip(FastSkip.Dispatcher);
#endif
        Warn(item.Method, item.Address, code, ex);
        if (item.Id != 0) _ = Respond(item.Id, code);
        else if (code == RpcError.RpcBusy && !item.Method.Method.Fast)
            _ = CloseAsync(DisconnectCode.Overload, "Guaranteed RPC rejected by dispatcher");
    }

    private void Success(RpcInvocation item, RpcPayload? result)
    {
        if (IsConnect && item.Id != 0 && Interlocked.Exchange(ref item.Answered, 1) == 0)
            _ = Respond(item.Id, RpcError.None, result);
    }

    internal async Task Run(long dispatchId)
    {
        var item = Claim(dispatchId);
        if (item == null) return;
#if EMI_PROFILE
        long startedAt = NetworkProfiler.Timestamp();
        var profile = NetworkProfiler.Active?.Method(item.Method, RpcFlow.Receive);
        if (profile != null) Interlocked.Add(ref profile.QueueWait, NetworkProfiler.Elapsed(item.Enqueued));
#endif
        var binding = item.Binding!;
        var options = binding.Options;
        bool entered = false, running = false, global = false, grouped = false, advanced = false;
        RpcConcurrencyGroup? group = null;
        bool decoding = false, reuse = false;
        CancellationTokenSource? deadline = null;
        CancellationTokenRegistration registration = default;
        try
        {
            if (!IsConnect) return;
            if (item.Superseded) return;
            group = options.SelectGroup?.Invoke(item.Method.Method) ?? options.Group;
            if (!(running = Budget.TryRun()) || Owner != null && !(global = Owner.Budget.TryRun()) ||
                group != null && !(grouped = group.Enter()))
            { Reject(item, RpcError.RpcBusy); return; }
            if (!(entered = binding.Enter(item, out var lifetime, out var invoker)))
            { Reject(item, RpcError.HandlerNotRegistered); return; }

            if (binding.Route != null)
            {
                var forwarded = ForwardCall(item, binding.Route, lifetime);
                if (item.Order != null && !forwarded.IsCompleted)
                {
                    advanced = true;
                    Advance(item, false);
                }
                await forwarded.ConfigureAwait(false);
                return;
            }

            var token = lifetime;
            if (options.ExecutionTimeout is { } timeout)
            {
                deadline = CancellationTokenSource.CreateLinkedTokenSource(lifetime);
                deadline.CancelAfter(timeout);
                token = deadline.Token;
            }
            if (item.Id != 0)
                registration = token.Register(static state =>
                {
                    var request = (RpcInvocation)state!;
                    request.Client.Reject(request, request.Binding!.Cancelled ? RpcError.HandlerCancelled : RpcError.HandlerTimeout);
                }, item);
            item.Begin(token);
            decoding = true;
            if (invoker is RpcNotificationInvoker notify)
            {
                reuse = item.Id == 0 && item.Order == null && item.Latest == null;
                notify(new RpcNotification(item));
                if (token.IsCancellationRequested && !lifetime.IsCancellationRequested)
                    Reject(item, RpcError.HandlerTimeout);
                return;
            }
            var execution = ((RpcInvoker)invoker!)(item);
            // An asynchronous suffix may overlap. For a synchronous completion release
            // this handler's slot before dispatching the next command in the channel.
            if (item.Order != null && !execution.IsCompleted)
            {
                advanced = true;
                Advance(item, false);
            }
            await execution.ConfigureAwait(false);
            // A successful notification may retire its own binding (for example
            // NetStream.Close). No reply is owed and that is not a failed call.
            if (token.IsCancellationRequested && (item.Id != 0 || !lifetime.IsCancellationRequested))
                Reject(item, lifetime.IsCancellationRequested ? RpcError.HandlerCancelled : RpcError.HandlerTimeout);
            else if (item.Id != 0) Success(item, item.Result);
        }
        catch (Exception ex) when (decoding && !item.IsDecoded && ex is not (BufferLimitException or SmartPackager.CollectionLimitException))
        {
            ReportLocal(ex);
            _ = Close(new(DisconnectCode.ProtocolViolation, DisconnectSource.Local, "Invalid RPC arguments"),
                $"decode {item.Method.Contract}.{item.Method.Method.Signature} bytes={item.BodyBytes}", ex);
        }
        catch (Exception ex) when (ex is BufferLimitException or SmartPackager.CollectionLimitException)
        { Reject(item, RpcError.RpcBusy, ex); }
        catch (RpcInvocation.ResponseSizeException ex) { Reject(item, RpcError.ResponseTooLarge, ex); }
        catch (OperationCanceledException ex) { Reject(item, RpcError.HandlerCancelled, ex); }
        catch (Exception ex) { Reject(item, RpcError.HandlerFailed, ex); }
        finally
        {
#if EMI_PROFILE
            if (entered && profile != null) Interlocked.Add(ref profile.Execution, NetworkProfiler.Elapsed(startedAt));
#endif
            registration.Dispose();
            deadline?.Dispose();
            item.Release();
            if (entered) binding.Exit();
            if (grouped) group!.Exit();
            if (global) Owner!.Budget.Finish();
            if (running) Budget.Finish();
            if (reuse) Recycle(item);
            else if (!advanced && (item.Order != null || item.Latest != null)) Advance(item, true);
        }
    }

    private async Task ForwardCall(RpcInvocation item, ForwardRoute route, CancellationToken lifetime)
    {
        var m = item.Method.Method;
        if (!ReservePending(true))
        {
            Reject(item, RpcError.RpcBusy);
            return;
        }
        try
        {
            var destinations = route(this, item.Method, item.Address).Distinct().ToArray();
            if (item.Superseded) return;
            if (destinations.Length == 0) { Reject(item, RpcError.RouteDenied); return; }
            bool Eligible(ForwardTarget d) => d.Client != null && d.Client != this &&
                d.Client.Owner == Owner && d.Client.IsConnect && d.Address.Value >= 0;
            if (m.Direction == RpcDirection.ToServer || m.RequiresReply &&
                (destinations.Length != 1 || !Eligible(destinations[0])))
            { Reject(item, RpcError.RouteUnavailable); return; }
            // A route is a snapshot. A departed member must not suppress a group notification.
            int count = 0;
            foreach (var target in destinations)
            {
                if (Eligible(target)) destinations[count++] = target;
                else if (target.Client != this)
                    Warn(item.Method, target.Address, RpcError.RouteUnavailable, recipient: target.Client?.Id);
            }
            if (count == 0) { Reject(item, RpcError.RouteUnavailable); return; }
#if EMI_PROFILE
            if (NetworkProfiler.Active?.Method(item.Method, RpcFlow.Forward) is { } forward)
            {
                Interlocked.Increment(ref forward.Calls);
                Interlocked.Add(ref forward.Bytes, item.BodyBytes);
            }
#endif
            var first = destinations[0];
            bool shared = !m.RequiresReply;
            for (int i = 1; i < count && shared; ++i) shared = destinations[i].Address == first.Address;
            using var body = shared
                ? first.Client.RentShared(item.Method, first.Address, item.BodyBytes, Buffers, Id)
                : new RpcPayload(item.BodyBytes, budget: Buffers);
            item.Body.CopyTo(body.Span);
#if EMI_PROFILE
            NetworkProfiler.Active?.Link(this).Copy(body.Length);
#endif
            item.ReleaseInput();
            if (!m.RequiresReply)
            {
                for (int i = 0; i < count; ++i)
                {
                    var target = destinations[i];
                    try { target.Client.Notify(item.Method, target.Address, body, Id); }
                    catch (Exception ex)
                    {
                        // The first leg has already completed. Do not silently leave a replica
                        // alive across a hole in a guaranteed notification stream.
                        if (!m.Fast && target.Client.IsConnect)
                            _ = target.Client.CloseAsync(DisconnectCode.GuaranteeLost, "Guaranteed forwarding failed");
                        Warn(item.Method, target.Address, RpcError.RouteUnavailable, ex, target.Client.Id);
                    }
                }
                return;
            }
            var destination = destinations[0];
            RpcPayload? CopyResponse(Client _, scoped ref SmartPackager.WireReader reader)
            {
                if (m.Completion == RpcCompletion.Acknowledged) reader.Finish();
                var result = reader.Take(reader.Remaining);
                if (result.Length > Settings.SendLimit - ResponseHeader) return null;
                var response = new RpcPayload(result.Length, ResponseHeader, Buffers);
                result.CopyTo(response.Span);
#if EMI_PROFILE
                NetworkProfiler.Active?.Link(this).Copy(result.Length);
#endif
                return response;
            }
            using var payload = await destination.Client.Request(item.Method, destination.Address, body,
                CopyResponse, lifetime, Id).ConfigureAwait(false);
            if (payload == null) { Reject(item, RpcError.ResponseTooLarge); return; }
            Success(item, payload);
        }
        catch (BufferLimitException ex) { Reject(item, RpcError.RpcBusy, ex); }
        catch (RpcException ex) { Reject(item, ex.Code, ex); }
        catch (TimeoutException ex) { Reject(item, RpcError.HandlerTimeout, ex); }
        catch (Exception ex) { Reject(item, RpcError.RouteUnavailable, ex); }
        finally { ReleasePending(true); }
    }
}
