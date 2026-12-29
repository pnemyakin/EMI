#nullable enable
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using EMI.NGC;
using EMI.Network;
using SmartPackager;

namespace EMI;

public sealed partial class Client
{
    internal const int ResponseHeader = 10;
    private readonly Lock _outbound = new();
    private readonly Channel<Outgoing> _sending = Channel.CreateUnbounded<Outgoing>(
        new UnboundedChannelOptions { SingleReader = true, AllowSynchronousContinuations = false });
    private readonly SemaphoreSlim _sendSlots;
    private readonly Dictionary<int, long> _sequences = [];
    private LatestRevisions? _revisions;
    private readonly ConcurrentDictionary<long, IPending> _pending = [];
    private long _correlation;
    private IRpcBatch? _batch;
    internal bool HasBatch => _batch != null;
    internal const int MaxStackBody = 256;
    private IExclusiveSender? _exclusiveSender;
    private int _transportPrefix, _exclusiveLimit;

    private int Headroom(int bytes) => bytes <= _exclusiveLimit ? _transportPrefix : 0;

    private byte[] RentPacket(int bytes) => Buffers.RentPacket(checked(bytes + Headroom(bytes)), Id);

    private Task WritePacket(byte[] packet, int capacity, int used, bool reliable)
    {
        if (capacity <= _exclusiveLimit)
            return _exclusiveSender!.SendPacket(packet.AsMemory(0, _transportPrefix + used), reliable, _stop.Token);
        return _channel.Send(new PacketView(packet) { Length = used }, reliable, _stop.Token);
    }

    private readonly record struct Outgoing(RpcPayload? Data, bool Reliable, TaskCompletionSource? Sent,
        byte[]? Storage, int Bytes)
    {
        // For a shared lease only the optional per-recipient header is private.
        // For a single-owner packet the same slot contains the complete frame.
        internal byte[]? Header => Data != null ? Storage : null;
        internal byte[]? Exclusive => Data == null ? Storage : null;
        internal int Used { get; init; }

        internal static Outgoing Packet(byte[] packet, int capacity, int used, bool reliable) =>
            new(null, reliable, null, packet, capacity) { Used = used };
#if EMI_PROFILE
        internal NetworkProfiler.Ticket Ticket { get; init; }
        internal int BatchCount { get; init; }
#endif
    }

    private interface IPending
    {
        RegisteredMethod Method { get; }
        RpcAddress Address { get; }
        void Fail(Exception error);
        void Complete(ReadOnlySpan<byte> result);
    }

    private sealed class Pending<T>(Client client, RegisteredMethod method, RpcAddress address, ReplyReader<T> reader) : IPending
    {
        public RegisteredMethod Method => method;
        public RpcAddress Address => address;
        internal readonly TaskCompletionSource<T> Result = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public void Fail(Exception error) => Result.TrySetException(error);
        public void Complete(ReadOnlySpan<byte> result)
        {
#if EMI_PROFILE
            long decoding = NetworkProfiler.Timestamp();
#endif
            var r = new WireReader(result, client.MaxCollectionBytes);
            var value = reader(client, ref r);
            try { r.Finish(); }
            catch { ReleaseResult(value); throw; }
#if EMI_PROFILE
            // Publish the measurement before a caller can stop the interval from its continuation.
            NetworkProfiler.Active?.Method(method, RpcFlow.ReceiveReply).Decoded(decoding, result.Length);
#endif
            Result.TrySetResult(value);
        }
    }

    internal void ValidateSize(int size)
    {
        if (!IsConnect) throw new IOException("Session closed");
        ValidateSizeLimit(size);
    }

    private void ValidateSizeLimit(int size)
    {
        if (size < 1 || size > Settings.SendLimit) throw new ArgumentOutOfRangeException(nameof(size), "Peer message limit");
    }

    internal void CheckOutgoing(MethodDescriptor method)
    {
        if (!IsConnect) throw new IOException("Session closed");
        if (method.Direction == (IsServerSide ? RpcDirection.ToServer : RpcDirection.ToClient))
            throw new InvalidOperationException("RPC direction is not allowed");
    }

    internal bool WantsFast()
    {
        bool available = Budget.HasSendCapacity && (Owner == null || Owner.Budget.HasSendCapacity);
        if (IsConnect && available)
        {
            float rate = _raw.DeliveredRate;
            if (rate >= .99f || Random.Shared.NextSingle() < rate) return true;
        }
#if EMI_PROFILE
        ProfileSkip(available ? FastSkip.DeliveryEstimate : FastSkip.Queue);
#endif
        Interlocked.Increment(ref _skipped);
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int NotificationPrefix(MethodDescriptor m, RpcAddress address) =>
        1 + Configuration.IndexWidth + (address == default ? 0 : 8) + (m.Ordered >= 0 || m.Latest >= 0 ? 8 : 0);

    internal int Prefix(MethodDescriptor m, RpcAddress address, bool forwarded = false) =>
        NotificationPrefix(m, address) + (forwarded ? 8 : 0) + (m.RequiresReply ? 8 : 0);

    internal bool CanFit(RegisteredMethod method, RpcAddress address, int length) =>
        IsConnect && length >= 0 && length <= Settings.SendLimit - Prefix(method.Method, address);

    internal RpcPayload Rent(RegisteredMethod method, RpcAddress address, int length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        int prefix = Prefix(method.Method, address);
        ValidateSize(checked(prefix + length));
        return new RpcPayload(length, prefix, Buffers);
    }

    // A group with the same method index and address can share an entire immutable
    // envelope. Ordered and Latest counters always belong to an individual connection.
    internal RpcPayload RentShared(RegisteredMethod method, RpcAddress address, int length,
        BufferBudget? budget, long? origin = null)
    {
        var m = method.Method;
        if (m.Ordered >= 0 || m.Latest >= 0 || m.RequiresReply) return new RpcPayload(length, budget: budget);
        var packet = new RpcPayload(length, Prefix(m, address, origin != null), budget, sharedHeader: true);
        WriteHeader(packet.Header, method, address, 0, origin);
        return packet;
    }

    private static void PutLong(ref Span<byte> header, long value)
    {
        BinaryPrimitives.WriteInt64LittleEndian(header, value);
        header = header[8..];
    }

    // The remote peer owns binding lifetimes. We do not hear about each despawn.
    // Rotate a bounded table under _outbound and resume above every retired counter.
    // No receiver needs to forget an accepted value. Gaps are legal only for Latest.
    private sealed class LatestRevisions(int capacity)
    {
        private readonly Dictionary<(string, RpcAddress, int), long> _values = [];
        private long _floor, _highest;

        internal long Next(string contract, RpcAddress address, int group)
        {
            var key = (contract, address, group);
            if (!_values.TryGetValue(key, out long previous))
            {
                if (_values.Count == capacity)
                {
                    _floor = _highest;
                    _values.Clear();
                }
                previous = _floor;
            }
            long next = checked(previous + 1);
            _highest = Math.Max(_highest, next);
            _values[key] = next;
            return next;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void WriteHeader(Span<byte> header, RegisteredMethod method, RpcAddress address, long id, long? origin)
    {
        // A two-byte envelope has no address, sequence or call id. Resolution
        // has already bound the method to this client's one-byte index table.
        if (header.Length == 2)
        {
            header[0] = (byte)FrameKind.Call;
            header[1] = checked((byte)method.Index);
            return;
        }
        WriteExtendedHeader(header, method, address, id, origin);
    }

    private void WriteExtendedHeader(Span<byte> header, RegisteredMethod method, RpcAddress address, long id, long? origin)
    {
        var m = method.Method;
        header[0] = (byte)(FrameKind.Call | (address == default ? 0 : FrameKind.Address) |
            (origin == null ? 0 : FrameKind.Forwarded));
        Configuration.WriteIndex(header[1..], method.Index);
        header = header[(1 + Configuration.IndexWidth)..];
        if (address != default) PutLong(ref header, address.Value);
        if (origin != null) PutLong(ref header, origin.Value);
        if (m.RequiresReply) PutLong(ref header, id);
        if (m.Ordered >= 0)
        {
            long next = checked(_sequences.GetValueOrDefault(m.Ordered) + 1);
            _sequences[m.Ordered] = next;
            PutLong(ref header, next);
        }
        if (m.Latest >= 0)
        {
            _revisions ??= new LatestRevisions(_options.Limits.LatestCounters);
            PutLong(ref header, _revisions.Next(method.Contract, address, m.Latest));
        }
    }

    // A borrowed, stack-backed body only exists until Enqueue returns. A single
    // unbatched notification can hand the transport its array without a refcount.
    private ref struct Message(int prefix, int bytes, Span<byte> body, RpcPayload? shared, byte[]? exclusive)
    {
        internal readonly int Prefix = prefix;
        internal readonly int Bytes = bytes;
        internal readonly ReadOnlySpan<byte> Body = body;
        internal readonly RpcPayload? Shared = shared;
        internal byte[]? Exclusive = exclusive;
    }

    private Message SharedMessage(MethodDescriptor method, RpcAddress address, RpcPayload data, bool forwarded)
    {
        int prefix = Prefix(method, address, forwarded);
        int bytes = checked(prefix + data.Length);
        ValidateSize(bytes);
        return new Message(prefix, bytes, data.Span, data, null);
    }

    internal void NotifyOne<T>(RegisteredMethod method, RpcAddress address, scoped ref T writer)
        where T : struct, IRpcBody, allows ref struct
    {
        var m = method.Method;
        CheckOutgoing(m);
        if (m.Fast && !WantsFast()) return;
#if EMI_PROFILE
        long packStarted = NetworkProfiler.Timestamp();
#endif
        int length = writer.Measure();
        RpcTarget.CheckNotification(m, length);
        int prefix = NotificationPrefix(m, address);
        int bytes = checked(prefix + length);
        ValidateSize(bytes);
        // Stage short records before Begin. Getters can fail or re-enter the proxy.
        if (length <= MaxStackBody && _batch != null && !m.Urgent)
        {
            Span<byte> staged = stackalloc byte[length];
            writer.Write(staged);
#if EMI_PROFILE
            NetworkProfiler.Active?.Method(method, RpcFlow.Send).Packed(packStarted, length);
#endif
            bool accepted;
            lock (_outbound)
            {
                if (!IsConnect) throw new IOException("Session closed");
                if (TryAppend(_batch, method, address, prefix, bytes, staged, null)) return;
                accepted = SendStaged(method, address, prefix, bytes, staged);
            }
            if (!accepted) RejectNotification(method, address);
            return;
        }

        byte[] packet = RentPacket(bytes);
        Span<byte> payload = packet.AsSpan(Headroom(bytes) + prefix, length);
        var message = new Message(prefix, bytes, payload, null, packet);
        try
        {
            writer.Write(payload);
#if EMI_PROFILE
            NetworkProfiler.Active?.Method(method, RpcFlow.Send).Packed(packStarted, length);
#endif
            if (!Enqueue(method, address, ref message, 0, null, null, out _)) RejectNotification(method, address);
        }
        finally
        {
            if (message.Exclusive != null) Buffers.ReturnPacket(message.Exclusive, Id);
        }
    }

    internal void Notify(RegisteredMethod method, RpcAddress address, RpcPayload data, long? origin = null,
        bool admitted = false)
    {
        CheckOutgoing(method.Method);
        if (!admitted && method.Method.Fast && !WantsFast()) return;
        if (!Enqueue(method, address, data, 0, origin, null, out _)) RejectNotification(method, address);
    }

    // The stack body is valid only during this synchronous broadcast. If any recipient
    // needs a separate send, all such recipients retain the same owned payload.
    internal ref struct StagedNotification
    {
        private readonly RegisteredMethod _method;
        private readonly RpcAddress _address;
        private readonly ReadOnlySpan<byte> _body;
        private readonly int _prefix, _bytes;
        private readonly BufferBudget? _budget;
        private RpcPayload? _fallback;

        internal StagedNotification(Client sender, RegisteredMethod method, RpcAddress address, ReadOnlySpan<byte> body)
        {
            _method = method;
            _address = address;
            _body = body;
            _prefix = sender.NotificationPrefix(method.Method, address);
            _bytes = checked(_prefix + body.Length);
            _budget = sender.Owner?.Buffers;
        }

        internal void Send(Client client)
        {
            client.CheckOutgoing(_method.Method);
            client.ValidateSizeLimit(_bytes);
            bool accepted;
            lock (client._outbound)
            {
                if (!client.IsConnect) throw new IOException("Session closed");
                if (client._batch != null &&
                    client.TryAppend(client._batch, _method, _address, _prefix, _bytes, _body, null)) return;
                if (_fallback == null)
                {
                    _fallback = client.RentShared(_method, _address, _body.Length, _budget);
                    _body.CopyTo(_fallback.Span);
#if EMI_PROFILE
                    NetworkProfiler.Active?.Link(client).Copy(_body.Length);
#endif
                }
                var message = new Message(_prefix, _bytes, _fallback.Span, _fallback, null);
                accepted = client.EnqueueLocked(_method, _address, ref message, 0, null, null, out _, tryBatch: false);
            }
            if (!accepted) client.RejectNotification(_method, _address);
        }

        internal void Dispose() => _fallback?.Dispose();
    }

    private void RejectNotification(RegisteredMethod method, RpcAddress address)
    {
        if (method.Method.Fast)
        {
#if EMI_PROFILE
            ProfileSkip(FastSkip.Queue);
#endif
            Interlocked.Increment(ref _skipped);
            return;
        }
        throw new RpcException(RpcError.RpcBusy, method.Contract, method.Method.Signature, address);
    }

    internal async Task SendOneWay(RegisteredMethod method, RpcAddress address, RpcPayload data, CancellationToken token,
        long? origin = null)
    {
        var sent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        RpcPayload? waiting = null;
        try
        {
            while (true)
            {
                Task? wait;
                lock (_outbound)
                {
                    token.ThrowIfCancellationRequested();
                    CheckOutgoing(method.Method);
                    var message = SharedMessage(method.Method, address, data, origin != null);
                    if (EnqueueLocked(method, address, ref message, 0, origin, sent, out wait)) break;
                    if (method.Method.Fast)
                    {
                        Interlocked.Increment(ref _skipped);
#if EMI_PROFILE
                        ProfileSkip(FastSkip.Queue);
#endif
                        throw new RpcException(RpcError.RpcBusy, method.Contract, method.Method.Signature, address);
                    }
                    _batch?.Flush(BatchFlush.Pressure);
                }
                // The caller owns the initial reference up to the first suspension.
                // An accepted send already owns a separate queue reference.
                waiting ??= data.Retain();
                using var until = CancellationTokenSource.CreateLinkedTokenSource(token, _stop.Token);
                await wait!.WaitAsync(until.Token).ConfigureAwait(false);
            }
        }
        finally { waiting?.Dispose(); }
        await sent.Task.WaitAsync(token).ConfigureAwait(false);
    }

    internal async Task<T> Request<T>(RegisteredMethod method, RpcAddress address, RpcPayload data,
        ReplyReader<T> reader, CancellationToken token, long? origin = null)
    {
        token.ThrowIfCancellationRequested();
#if EMI_PROFILE
        long startedAt = NetworkProfiler.Timestamp();
#endif
        var pending = new Pending<T>(this, method, address, reader);
        long id;
        lock (_outbound)
        {
            CheckOutgoing(method.Method);
            id = checked(++_correlation);
            if (!ReservePending(false))
                throw new RpcException(RpcError.RpcBusy, method.Contract, method.Method.Signature, address) { AdmissionRefused = true };
            if (!_pending.TryAdd(id, pending))
            {
                ReleasePending(false);
                throw new InvalidOperationException("Duplicate request");
            }
        }
        try
        {
            if (!Enqueue(method, address, data, id, origin, null, out _))
                throw new RpcException(RpcError.RpcBusy, method.Contract, method.Method.Signature, address) { AdmissionRefused = true };
            return await pending.Result.Task.WaitAsync(_options.ReplyTimeout, token).ConfigureAwait(false);
        }
        catch
        {
            // If the reader won TryRemove just as the caller timed out, it owns completion.
            // Observe its fault or return the decoded pool lease even if nobody awaits it.
            if (!_pending.TryRemove(id, out _)) _ = ReleaseLateReply(pending.Result.Task);
            throw;
        }
        finally
        {
#if EMI_PROFILE
            if (NetworkProfiler.Active?.Method(method, origin.HasValue ? RpcFlow.Forward : RpcFlow.Send) is { } totals)
                Interlocked.Add(ref totals.ReplyWait, NetworkProfiler.Elapsed(startedAt));
#endif
            ReleasePending(false);
        }
    }

    private static void ReleaseResult<T>(T value)
    {
        if (value is RawBuffer raw) raw.Dispose();
        else if (value is RpcPayload forwarded) forwarded.Dispose();
    }

    private static async Task ReleaseLateReply<T>(Task<T> reply)
    {
        try { ReleaseResult(await reply.ConfigureAwait(false)); }
        catch { /* The original error was already propagated. */ }
    }

    private bool ReservePending(bool forward)
    {
        if (!Budget.TryPending(forward)) return false;
        if (Owner == null || Owner.Budget.TryPending(forward)) return true;
        Budget.CompletePending(forward);
        return false;
    }

    private void ReleasePending(bool forward)
    {
        Budget.CompletePending(forward);
        Owner?.Budget.CompletePending(forward);
    }

    private bool ReserveSend(int bytes)
    {
        ValidateSize(bytes);
        return ReserveValidated(bytes, false, out _);
    }

    private bool ReserveValidated(int bytes, bool watch, out Task? wait)
    {
        if (bytes > Budget.SendLimit || bytes > Owner?.Budget.SendLimit) throw new ArgumentOutOfRangeException(nameof(bytes));
        if (!Budget.TrySend(bytes, watch, out wait)) return false;
        if (Owner == null || Owner.Budget.TrySend(bytes, watch, out wait)) return true;
        Budget.Sent(bytes);
        return false;
    }

    private void ReleaseSend(int bytes)
    {
        Budget.Sent(bytes);
        Owner?.Budget.Sent(bytes);
    }

    private bool Enqueue(RegisteredMethod method, RpcAddress address, RpcPayload data, long id,
        long? origin, TaskCompletionSource? sent, out Task? wait)
    {
        var message = SharedMessage(method.Method, address, data, origin != null);
        return Enqueue(method, address, ref message, id, origin, sent, out wait);
    }

    private bool Enqueue(RegisteredMethod method, RpcAddress address, scoped ref Message message, long id,
        long? origin, TaskCompletionSource? sent, out Task? wait)
    {
        lock (_outbound) return EnqueueLocked(method, address, ref message, id, origin, sent, out wait);
    }

    // The accumulator can reject a staged record on pressure or a smaller route.
    // Send it alone without opening the same batch a second time.
    private bool SendStaged(RegisteredMethod method, RpcAddress address, int prefix, int bytes, scoped Span<byte> body)
    {
        var message = new Message(prefix, bytes, body, null, null);
        try { return EnqueueLocked(method, address, ref message, 0, null, null, out _, tryBatch: false); }
        finally
        {
            if (message.Exclusive != null) Buffers.ReturnPacket(message.Exclusive, Id);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryAppend(IRpcBatch batch, RegisteredMethod method, RpcAddress address, int prefix, int bytes,
        scoped ReadOnlySpan<byte> body, long? origin)
    {
        bool reliable = !method.Method.Fast;
        var entry = batch.Begin(bytes, reliable);
        if (entry.IsEmpty) return false;
        WriteHeader(entry[..prefix], method, address, 0, origin);
        body.CopyTo(entry[prefix..]);
        batch.Commit(reliable);
#if EMI_PROFILE
        var profiler = NetworkProfiler.Active;
        profiler?.Link(this).Copy(body.Length);
        if (profiler?.Method(method, origin.HasValue ? RpcFlow.Forward : RpcFlow.Send) is { } profile)
            Interlocked.Increment(ref profile.Recipients);
#endif
        return true;
    }

    private bool EnqueueLocked(RegisteredMethod method, RpcAddress address, scoped ref Message message, long id,
        long? origin, TaskCompletionSource? sent, out Task? wait, bool tryBatch = true)
    {
        wait = null;
        var m = method.Method;
        int prefix = message.Prefix;
        // The negotiated size limit is immutable. A disconnect can race serialization.
        int bytes = message.Bytes;
        if (!IsConnect) throw new IOException("Session closed");
        if (_batch != null)
        {
            if (tryBatch && !m.Urgent && m.Completion == RpcCompletion.Notification &&
                TryAppend(_batch, method, address, prefix, bytes, message.Body, origin)) return true;
            if (m.Ordered >= 0) _batch.Flush(BatchFlush.Ordered);
            if (!IsConnect) throw new IOException("Session closed");
        }
#if EMI_PROFILE
        var profile = NetworkProfiler.Active?.Method(method, origin.HasValue ? RpcFlow.Forward : RpcFlow.Send);
#endif
        if (!ReserveValidated(bytes, sent != null && !m.Fast, out wait)) return false;
        bool orderedHeaderWritten = false;
        try
        {
            Outgoing frame;
            if (message.Shared is { } data)
            {
                byte[]? header = data.Prefix == prefix ? null : new byte[prefix];
                if (!data.SharedHeader) WriteHeader(header == null ? data.Header : header, method, address, id, origin);
                frame = new(data.Retain(), !m.Fast, sent, header, bytes);
            }
            else
            {
                if (message.Exclusive == null)
                {
                    // A full or shrunken batch can reject a small record.
                    message.Exclusive = RentPacket(bytes);
                    message.Body.CopyTo(message.Exclusive.AsSpan(Headroom(bytes) + prefix));
#if EMI_PROFILE
                    NetworkProfiler.Active?.Link(this).Copy(message.Body.Length);
#endif
                }
                WriteHeader(message.Exclusive.AsSpan(Headroom(bytes), prefix), method, address, id, origin);
                frame = Outgoing.Packet(message.Exclusive, bytes, bytes, !m.Fast);
                message.Exclusive = null; // From this point Submit owns the array, even if the channel is closed.
            }
            orderedHeaderWritten = m.Ordered >= 0;
            Submit(frame);
        }
        catch
        {
            ReleaseSend(bytes);
            if (orderedHeaderWritten) _ = CloseAsync(DisconnectCode.GuaranteeLost, "Ordered send failed");
            throw;
        }
#if EMI_PROFILE
        if (profile != null) Interlocked.Increment(ref profile.Recipients);
#endif
        return true;
    }

    private void ReleasePayload(Outgoing frame)
    {
        if (frame.Exclusive != null) Buffers.ReturnPacket(frame.Exclusive, Id);
        else frame.Data!.Dispose();
    }

    private void Submit(Outgoing frame)
    {
        try
        {
#if EMI_PROFILE
            if (frame.Ticket.Owner == null && NetworkProfiler.Active is { } recording)
                frame = frame with { Ticket = recording.Link(this).Queue(this) };
#endif
            if (!_sending.Writer.TryWrite(frame)) throw new IOException("Sender stopped");
        }
        catch
        {
#if EMI_PROFILE
            frame.Ticket.Remove();
#endif
            ReleasePayload(frame);
            throw;
        }
    }

    private Task SubmitRaw(RpcPayload data, bool reliable, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int bytes = data.Packet.Length;
        if (!ReserveSend(bytes)) throw new IOException("Send queue full");
        try { Submit(new(data.Retain(), reliable, done, null, bytes)); }
        catch { ReleaseSend(bytes); throw; }
        return done.Task.WaitAsync(token);
    }

    private async Task SendLoop()
    {
        await foreach (var frame in _sending.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            await _sendSlots.WaitAsync().ConfigureAwait(false);
            _ = Transmit(frame);
        }
    }

    private async Task Transmit(Outgoing frame)
    {
        try
        {
            _stop.Token.ThrowIfCancellationRequested();
#if EMI_PROFILE
            frame.Ticket.Remove(submitted: true);
#endif
            if (frame.Exclusive is { } packet)
            {
                if (packet[Headroom(frame.Bytes)] == (byte)FrameKind.Batch && frame.Used > BatchCeiling)
                    await ResliceBatch(packet, frame.Bytes, frame.Used, frame.Reliable).ConfigureAwait(false);
                else
                {
#if EMI_PROFILE
                    NetworkProfiler.Active?.Link(this).Submit(frame.Used, frame.BatchCount);
#endif
                    await WritePacket(packet, frame.Bytes, frame.Used, frame.Reliable).ConfigureAwait(false);
                }
            }
            else
            {
                var data = frame.Data!;
                using var copy = frame.Header == null ? null : new RpcPayload(data.Length, frame.Header.Length, Buffers);
                if (copy != null)
                {
                    frame.Header!.CopyTo(copy.Header);
                    data.Span.CopyTo(copy.Span);
#if EMI_PROFILE
                    NetworkProfiler.Active?.Link(this).Copy(data.Length);
#endif
                }
#if EMI_PROFILE
                NetworkProfiler.Active?.Link(this).Submit((copy ?? data).Packet.Length, frame.BatchCount);
#endif
                await _channel.Send(copy ?? data, frame.Reliable, _stop.Token).ConfigureAwait(false);
            }
            if (!_channel.IsConnect) throw new IOException("Transport closed");
            frame.Sent?.TrySetResult();
        }
        catch (Exception ex)
        {
#if EMI_PROFILE
            frame.Ticket.Remove();
#endif
            frame.Sent?.TrySetException(ex);
            SendError(ex, frame.Reliable);
        }
        finally
        {
            ReleasePayload(frame);
            ReleaseSend(frame.Bytes);
            _sendSlots.Release();
        }
    }

    private void SendError(Exception ex, bool reliable)
    {
        if (!IsConnect) return;
        ReportLocal(ex);
        if (reliable) _ = Close(new(DisconnectCode.GuaranteeLost, DisconnectSource.Local, "Reliable send failed"), "send", ex);
        else
        {
#if EMI_PROFILE
            ProfileSkip(FastSkip.Transport);
#endif
            Interlocked.Increment(ref _skipped);
        }
    }

    private void ReceiveReply(ReadOnlySpan<byte> packet)
    {
        if (packet.Length < ResponseHeader) throw new InvalidDataException("Short reply");
        var id = BinaryPrimitives.ReadInt64LittleEndian(packet[1..]);
        var code = (RpcError)packet[9];
        if (id <= 0 || !Enum.IsDefined(code) || code != RpcError.None && packet.Length != ResponseHeader)
            throw new InvalidDataException("Invalid reply");
        if (!_pending.TryRemove(id, out var pending)) return; // caller has already stopped waiting
        if (code != RpcError.None)
            pending.Fail(new RpcException(code, pending.Method.Contract, pending.Method.Method.Signature, pending.Address));
        else
        {
            try
            {
                pending.Complete(packet[ResponseHeader..]);
            }
            catch (Exception ex) when (ex is BufferLimitException or CollectionLimitException) { pending.Fail(ex); }
            catch (Exception ex)
            {
                pending.Fail(ex);
                throw new InvalidDataException($"Invalid reply for {pending.Method.Contract}.{pending.Method.Method.Signature}, bytes={packet.Length - ResponseHeader}", ex);
            }
        }
    }

    private void EndPending(DisconnectInfo reason)
    {
        lock (_outbound)
        {
            _revisions = null;
            foreach (var entry in _pending)
                if (_pending.TryRemove(entry.Key, out var pending)) pending.Fail(new IOException(reason.ToString()));
        }
    }

    private async Task Respond(long id, RpcError error, RpcPayload? result = null)
    {
        if (!IsConnect) return;
        using var data = result?.Retain() ?? new RpcPayload(0, ResponseHeader);
        data.Header[0] = (byte)FrameKind.Reply;
        BinaryPrimitives.WriteInt64LittleEndian(data.Header[1..], id);
        data.Header[9] = (byte)error;
        int bytes = checked(data.Length + ResponseHeader);
        bool local = Budget.TryReply(bytes);
        if (!local || Owner != null && !Owner.Budget.TryReply(bytes))
        {
            if (local) Budget.Replied(bytes);
            _ = CloseAsync(DisconnectCode.Overload, "Response queue exceeded");
            return;
        }
        try { await ServiceSend(data).ConfigureAwait(false); }
        finally
        {
            Budget.Replied(bytes);
            Owner?.Budget.Replied(bytes);
        }
    }

    private async Task ServiceSend(INGCArray data)
    {
        try
        {
#if EMI_PROFILE
            NetworkProfiler.Active?.Link(this).Submit(data.Length);
#endif
            await _channel.Send(data, true, _stop.Token).ConfigureAwait(false);
            if (!_channel.IsConnect) throw new IOException("Transport closed");
        }
        catch (Exception ex) { SendError(ex, true); }
    }
}
