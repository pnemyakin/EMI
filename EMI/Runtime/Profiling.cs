#if EMI_PROFILE
#nullable enable
using System.Collections.Concurrent;
using System.Diagnostics;
using EMI.Network;

namespace EMI;

public enum RpcFlow { Send, Receive, SendReply, ReceiveReply, Forward }
public enum FastSkip { Queue, DeliveryEstimate, Transport, Dispatcher }
public readonly record struct MethodKey(string Contract, string Method, RpcFlow Flow);
public sealed record MethodProfile(MethodKey Key, long Calls, long Recipients, long Packs, long Unpacks,
    long ArgumentBytes, TimeSpan Packing, TimeSpan Unpacking, TimeSpan ReplyWait, TimeSpan QueueWait, TimeSpan Execution);
public sealed record DatagramProfile(int SendCeiling, int ReceiveCeiling, int CurrentSend, int? ObservedReceive,
    string LastChange, string? LastSocketError, long Datagrams, long ReceivedDatagrams, long Acks, long TimerRetries, long FeedbackRetries,
    long DuplicatePackets, int Pending, double? RttMs, double? LastAckDelayMs);
public sealed record ConnectionProfile(long ClientId, string Transport, RpcLoad Load, long BufferedBytes,
    long Frames, long PayloadBytes, long BodyCopies, long CopiedBytes, long? WireBytes, long? Writes, long? Retransmissions, long? SendErrors,
    TimeSpan MaxQueueWait, long MaxQueuedBytes, long BatchedCalls, IReadOnlyDictionary<BatchFlush, long> Flushes,
    IReadOnlyDictionary<FastSkip, long> Skips, ClockSnapshot Clock, DatagramProfile? Datagram,
    TimeSpan OldestIncoming, TimeSpan OldestOutgoing, IReadOnlyDictionary<int, long> BatchSizes);
public sealed record ProfileSnapshot(TimeSpan Elapsed, IReadOnlyList<MethodProfile> Methods,
    IReadOnlyList<ConnectionProfile> Connections);

/// <summary>One opt-in process-wide interval. Only present in an EMI_PROFILE build.</summary>
public sealed class NetworkProfiler : IDisposable
{
    private static NetworkProfiler? _active;
    internal static NetworkProfiler? Active => Volatile.Read(ref _active);
    private readonly long _start = Stopwatch.GetTimestamp();
    private readonly ConcurrentDictionary<MethodKey, MethodTotals> _methods = new();
    private readonly ConcurrentDictionary<Client, Traffic> _clients = new();
    private readonly object _gate = new();
    private ProfileSnapshot? _final;
    private NetworkProfiler() { }

    public static NetworkProfiler Start()
    {
        var next = new NetworkProfiler();
        return Interlocked.CompareExchange(ref _active, next, null) == null ? next :
            throw new InvalidOperationException("Profiling is already active");
    }

    public static long Timestamp() => Active == null ? 0 : Stopwatch.GetTimestamp();
    internal static long Elapsed(long start) => start == 0 ? 0 : Stopwatch.GetTimestamp() - start;
    private static TimeSpan Duration(long ticks) => TimeSpan.FromSeconds((double)ticks / Stopwatch.Frequency);

    internal sealed class MethodTotals
    {
        internal long Calls, Recipients, Packs, Unpacks, Bytes, Packing, Unpacking, ReplyWait, QueueWait, Execution;

        internal void Packed(long start, int length)
        {
            Interlocked.Increment(ref Calls);
            Interlocked.Increment(ref Packs);
            Interlocked.Add(ref Bytes, length);
            Interlocked.Add(ref Packing, Elapsed(start));
        }

        internal void Decoded(long start, int length)
        {
            Interlocked.Increment(ref Calls);
            Interlocked.Increment(ref Unpacks);
            Interlocked.Add(ref Bytes, length);
            Interlocked.Add(ref Unpacking, Elapsed(start));
        }

        internal MethodProfile Read(MethodKey key) => new(key, Calls, Recipients, Packs, Unpacks, Bytes,
            Duration(Packing), Duration(Unpacking), Duration(ReplyWait), Duration(QueueWait), Duration(Execution));
    }

    // A ticket belongs to a single recording. Late submissions from a previous interval cannot
    // remove another frame's entry even if a new recording has already started.
    internal readonly record struct Ticket(Traffic? Owner, long Id)
    {
        internal void Remove(bool submitted = false) => Owner?.Remove(Id, submitted);
    }

    internal sealed class Traffic
    {
        internal long Frames, Payload, Copies, CopiedBytes, Bytes, Writes, Retries, Errors, MaxWait, Peak, Batched;
        internal readonly ConcurrentDictionary<BatchFlush, long> Flushes = new();
        internal readonly ConcurrentDictionary<FastSkip, long> Skips = new();

        private readonly ConcurrentDictionary<int, long> _batchSizes = new();
        private readonly ConcurrentDictionary<long, long> _sending = new();
        private long _next;

        internal Ticket Queue(Client client)
        {
            long id = Interlocked.Increment(ref _next);
            _sending[id] = Stopwatch.GetTimestamp();
            Max(ref Peak, client.Budget.Snapshot().Outgoing);
            return new(this, id);
        }

        internal void Remove(long id, bool submitted)
        {
            if (_sending.TryRemove(id, out long start) && submitted) Max(ref MaxWait, Elapsed(start));
        }

        private static void Max(ref long counter, long value)
        {
            long seen;
            do
            {
                seen = Volatile.Read(ref counter);
                if (value <= seen) return;
            }
            while (Interlocked.CompareExchange(ref counter, value, seen) != seen);
        }

        // Counts the extra body copies made by EMI for routing, headers and batching.
        // Transport encoders and application-owned arrays have their own storage.
        internal void Copy(int length)
        {
            if (length == 0) return;
            Interlocked.Increment(ref Copies);
            Interlocked.Add(ref CopiedBytes, length);
        }

        internal void Submit(int payload, int records = 0)
        {
            Interlocked.Increment(ref Frames);
            Interlocked.Add(ref Payload, payload);
            if (records != 0) _batchSizes.AddOrUpdate(records, 1, static (_, n) => n + 1);
        }

        internal void Flush(int records, BatchFlush reason)
        {
            Interlocked.Add(ref Batched, records);
            Flushes.AddOrUpdate(reason, 1, static (_, n) => n + 1);
        }

        internal void Skip(FastSkip reason, int count = 1) => Skips.AddOrUpdate(reason, count, (_, n) => n + count);

        internal ConnectionProfile Read(Client client, long intervalStart)
        {
            var transport = client.ProfileTransport;
            bool available = transport != null;
            var datagram = transport?.Datagram;
            long oldest = 0;
            foreach (var pending in _sending)
                if (oldest == 0 || pending.Value < oldest) oldest = pending.Value;
            return new(client.Id, client.Peer.Transport, client.Load, client.BufferedBytes, Frames, Payload, Copies, CopiedBytes,
                available ? Bytes : null, available ? Writes : null, datagram == null ? null : Retries,
                available ? Errors : null, Duration(MaxWait), Peak, Batched, new Dictionary<BatchFlush, long>(Flushes),
                new Dictionary<FastSkip, long>(Skips), client.Clock, datagram,
                client.OldestWaiting(intervalStart), Duration(Elapsed(oldest)), new Dictionary<int, long>(_batchSizes));
        }
    }

    internal Traffic Link(Client client) => _clients.GetOrAdd(client, static _ => new Traffic());
    internal MethodTotals Method(string contract, MethodDescriptor method, RpcFlow flow) =>
        _methods.GetOrAdd(new(contract, method.Signature, flow), static _ => new MethodTotals());
    internal MethodTotals Method(RegisteredMethod method, RpcFlow flow) => Method(method.Contract, method.Method, flow);

    public ProfileSnapshot Snapshot()
    {
        lock (_gate)
        {
            return _final ?? new(Stopwatch.GetElapsedTime(_start),
                _methods.Select(m => m.Value.Read(m.Key)).OrderBy(m => m.Key.Contract, StringComparer.Ordinal)
                    .ThenBy(m => m.Key.Method, StringComparer.Ordinal).ThenBy(m => m.Key.Flow).ToArray(),
                _clients.Select(c => c.Value.Read(c.Key, _start)).OrderBy(c => c.ClientId).ToArray());
        }
    }

    public ProfileSnapshot Stop()
    {
        lock (_gate)
        {
            if (_final != null) return _final;
            Interlocked.CompareExchange(ref _active, null, this);
            _final = Snapshot();
            _clients.Clear();
            _methods.Clear();
            return _final;
        }
    }
    public void Dispose() => Stop();

    // Called after the transport has actually written a packet, including its own headers.
    public static void Wire(Client? client, int bytes, bool retry = false, bool error = false)
    {
        if (client == null || Active is not { } recording) return;
        var link = recording.Link(client);
        if (error) { Interlocked.Increment(ref link.Errors); return; }
        Interlocked.Increment(ref link.Writes);
        Interlocked.Add(ref link.Bytes, bytes);
        if (retry) Interlocked.Increment(ref link.Retries);
    }
}

public interface IProfiledTransport
{
    void Attach(Client connection);
    DatagramProfile? Datagram => null;
}

public sealed partial class Client
{
    internal IProfiledTransport? ProfileTransport => _raw as IProfiledTransport;
    internal TimeSpan OldestWaiting(long intervalStart)
    {
        long oldest = 0;
        lock (_waitingGate)
        {
            foreach (var pending in _waiting.Values)
            {
                long stamp = pending.Enqueued;
                if (stamp >= intervalStart && (oldest == 0 || stamp < oldest)) oldest = stamp;
            }
        }
        return oldest == 0 ? TimeSpan.Zero : Stopwatch.GetElapsedTime(oldest);
    }
    private void ProfileSkip(FastSkip reason) => NetworkProfiler.Active?.Link(this).Skip(reason);
}
#endif
