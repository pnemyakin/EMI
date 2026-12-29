using System.Buffers.Binary;
using System.Runtime.ExceptionServices;
using EMI.Network;

namespace EMI.Replication;

public sealed partial class ReplicaHost<TCreate, TState>
{
    private readonly record struct Pending(View View, Change Kind, int Priority, long Order, bool Preview) : IComparable<Pending>
    {
        public int CompareTo(Pending other)
        {
            int byPriority = other.Priority.CompareTo(Priority);
            return byPriority != 0 ? byPriority : Order.CompareTo(other.Order);
        }
    }

    // A view can be edited, hidden or destroyed again while this revision is in flight.
    private sealed class Flight
    {
        internal readonly List<(Pending Item, long Revision)> Records = [];
        internal Task<Receipt> Result = null!;
        internal long ReadyVersion;
    }

    private sealed class Peer
    {
        internal readonly Client Client;
        internal readonly RpcAddress Address;
        internal readonly RpcTarget Target;
        internal readonly int Prefix, PacketLimit;
        internal readonly SortedSet<Pending> Pending = [];
        internal readonly SortedSet<Pending> Previews = [];
        internal readonly LinkedList<View> Settling = new();
        internal int Queued => Pending.Count + Settling.Count;
        internal readonly Dictionary<long, View> Views = [];
        internal readonly HashSet<long> Groups = [];
        internal readonly SemaphoreSlim Writer = new(1, 1);
        // All flushes share one window. Only the writer appends a receipt to Tail.
        internal readonly SemaphoreSlim Window;
        internal Task Tail = Task.CompletedTask;
        internal readonly Stack<Flight> Spare = [];
        internal readonly CancellationTokenSource Stop = new();
        internal Action<DisconnectInfo>? End;
        internal bool Scheduled, PreviewScheduled, Closed;
        internal bool Paused = true;
        internal long ReadyVersion;

        internal Peer(Client client, ContractDescriptor schema, RpcAddress address, PublicationOptions options)
        {
            Client = client;
            Address = address;
            Target = RpcTarget.Single(client, schema, address);
            Prefix = client.Prefix(schema.Methods[0], address);
            PacketLimit = (int)Math.Min(client.Settings.SendLimit, Math.Min(client.Budget.SendLimit, client.Owner!.Budget.SendLimit));
            int maximum = (int)Math.Min(PacketLimit, (long)Math.Min(options.BatchBytes, options.BytesPerFlush) + Prefix);
            int slots = Math.Min(options.MaxInFlightBatches, client.Budget.RequestWindow(maximum));
            Window = new(slots, slots);
        }
    }

    private static void Unqueue(Peer peer, View view)
    {
        if (view.Queued is { } queued)
        {
            (queued.Preview ? peer.Previews : peer.Pending).Remove(queued);
            view.Queued = null;
        }
        if (view.Settling is { List: not null } node) peer.Settling.Remove(node);
    }

    private void Queue(Peer peer, View view, Change kind, bool final = false)
    {
        if (peer.Closed) return;
        if (kind == Change.Update && view.Queued?.Kind == Change.Show) kind = Change.Show;
        bool preview = kind == Change.Update && _schema.LatestUpdates && !final && _options.Mode != Publication.Manual;
        int priority = kind is Change.Hide or Change.Destroy ? int.MaxValue : view.Priority;
        if (view.Queued is { } queued && kind == queued.Kind && priority == queued.Priority && preview == queued.Preview)
        {
            if (preview) PostponeFinal(peer, view);
            return;
        }
        Unqueue(peer, view);
        if (peer.Queued >= _options.MaxPendingPerPeer)
        {
            peer.Closed = true;
            _ = Task.Run(() => peer.Client.CloseAsync(DisconnectCode.Overload, "Replica publication queue full"));
            return;
        }
        var item = new Pending(view, kind, priority, checked(++_order), preview);
        view.Queued = item;
        (preview ? peer.Previews : peer.Pending).Add(item);
        if (preview) PostponeFinal(peer, view);
        Schedule(peer);
    }

    // Previews is a priority index over a subset of Settling. Start the deadline at
    // the edit, even if a busy sender never gets a chance to publish its preview.
    private void PostponeFinal(Peer peer, View view)
    {
        if (view.Settling is { List: not null } node) peer.Settling.Remove(node);
        view.LastEdit = _options.TimeProvider.GetTimestamp();
        peer.Settling.AddLast(view.Settling ??= new(view));
    }

    private void Seal(Peer peer, bool all)
    {
        if (!_schema.LatestUpdates || peer.Closed) return;
        while (peer.Settling.First is { Value: var view } && !peer.Closed)
        {
            if (!all && _options.TimeProvider.GetElapsedTime(view.LastEdit) < _options.SettleDelay) break;
            Queue(peer, view, Change.Update, final: true);
        }
    }

    public int PendingCount(Client client)
    {
        lock (_gate) return PeerFor(client).Queued;
    }

    private void Schedule(Peer peer, bool interval = false)
    {
        if (peer.Closed || peer.Paused || !interval && _options.Mode != Publication.Immediate) return;
        if (!peer.Scheduled && peer.Pending.Count != 0)
        {
            peer.Scheduled = true;
            _ = Task.Run(() => Drain(peer, preview: false));
        }
        // Preview traffic must keep flowing even with the reliable window full.
        if (!peer.PreviewScheduled && peer.Previews.Count != 0)
        {
            peer.PreviewScheduled = true;
            _ = Task.Run(() => Drain(peer, preview: true));
        }
    }

    private void Tick()
    {
        lock (_gate)
        {
            if (_disposed) return;
            foreach (var peer in _peers.Values)
            {
                Seal(peer, all: false);
                Schedule(peer, true);
            }
        }
    }

    private async Task Drain(Peer peer, bool preview)
    {
        var cache = AcquireCache();
        try
        {
            if (preview)
            {
                int budget = _options.BytesPerFlush;
                while (budget > 0)
                {
                    int sent = SendPreview(peer, budget, cache);
                    if (sent == 0) break;
                    budget -= sent;
                }
                lock (_gate)
                {
                    peer.PreviewScheduled = false;
                    Schedule(peer);
                }
            }
            else await Flush(peer, _options.BytesPerFlush, peer.Stop.Token, cache, automatic: true).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (peer.Stop.IsCancellationRequested) { }
        catch (Exception ex)
        {
            try { PublicationFailed?.Invoke(peer.Client, ex); }
            catch { /* User diagnostics cannot reopen a failed stream. */ }
            await peer.Client.CloseAsync(DisconnectCode.GuaranteeLost, "Replica send failed").ConfigureAwait(false);
        }
        finally { ReleaseCache(cache); }
    }

    /// <summary>Send at most one byte budget per peer. Returns packet body bytes, excluding RPC headers.</summary>
    public async Task<long> FlushAsync(CancellationToken cancellation = default)
    {
        Peer[] peers;
        lock (_gate) peers = _peers.Values.Where(p => p.Queued != 0 && !p.Paused).ToArray();
        if (peers.Length == 0) return 0;
        if (peers.Length == 1) return await Flush(peers[0], _options.BytesPerFlush, cancellation, null).ConfigureAwait(false);
        var cache = AcquireCache();
        try
        {
            var counts = await Task.WhenAll(peers.Select(p => Flush(p, _options.BytesPerFlush, cancellation, cache))).ConfigureAwait(false);
            return counts.Sum(n => (long)n);
        }
        finally { ReleaseCache(cache); }
    }

    public Task<int> FlushAsync(Client client, int? budget = null, CancellationToken cancellation = default)
    {
        Peer peer;
        lock (_gate) peer = PeerFor(client);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(budget ?? _options.BytesPerFlush);
        return Flush(peer, budget ?? _options.BytesPerFlush, cancellation, null);
    }

    private SnapshotCache? AcquireCache()
    {
        lock (_gate)
        {
            if (_peers.Count < 2 || _options.SharedSnapshotBytes == 0) return null;
            int capacity = (int)Math.Min(_buffers.Limit / 8, _options.SharedSnapshotBytes);
            if (capacity < 128) return null;
            var cache = _snapshots ??= new(_buffers, capacity, _options.TimeProvider);
            cache.Expire();
            ++cache.Users;
            return cache;
        }
    }

    private void ReleaseCache(SnapshotCache? cache)
    {
        if (cache == null) return;
        lock (_gate)
        {
            if (--cache.Users != 0) return;
            cache.Dispose();
            if (_snapshots == cache) _snapshots = null;
        }
    }

    private async Task<int> Flush(Peer peer, int budget, CancellationToken cancellation, SnapshotCache? cache,
        bool automatic = false)
    {
        int bytes = 0;
        Exception? failure = null;
        // The common case is a single batch. Allocate a FIFO only for longer flushes.
        Task<Receipt>? first = null;
        Queue<Task<Receipt>>? rest = null;
        await peer.Writer.WaitAsync(cancellation).ConfigureAwait(false);
        try
        {
            if (!automatic) lock (_gate) Seal(peer, all: true);
            bool more = true;
            while (more && bytes < budget)
            {
                cancellation.ThrowIfCancellationRequested();
                // Observe a long flush incrementally. Never retain one task per object.
                if (first != null && (first.IsCompleted || (rest?.Count ?? 0) + 1 == _options.MaxInFlightBatches))
                {
                    var oldest = first;
                    first = rest is { Count: > 0 } ? rest.Dequeue() : null;
                    if (await oldest.ConfigureAwait(false) != Receipt.Accepted) break;
                    continue;
                }

                await Reserve(peer.Window, peer, cancellation).ConfigureAwait(false);
                bool reserved = false, started = false;
                Task? retry = null;
                try
                {
                    await Reserve(_slots, peer, cancellation).ConfigureAwait(false);
                    reserved = true;
                    cancellation.ThrowIfCancellationRequested();
                    int sent = Submit(peer, budget - bytes, cache, automatic, out more, out var flight, out retry);
                    if (sent != 0)
                    {
                        started = true;
                        var receipt = Observe(peer, flight!, peer.Tail);
                        peer.Tail = receipt;
                        if (first == null) first = receipt;
                        else (rest ??= new()).Enqueue(receipt);
                        bytes += sent;
                    }
                }
                finally
                {
                    if (!started)
                    {
                        if (reserved) _slots.Release();
                        peer.Window.Release();
                    }
                }
                if (retry != null) await retry.WaitAsync(cancellation).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (peer.Stop.IsCancellationRequested) { }
        catch (Exception ex) { failure = ex; }
        finally
        {
            // Release the publisher as soon as the last batch enters the channel.
            // A new tick can use the remaining slots while this caller waits for replies.
            peer.Writer.Release();
            if (automatic) lock (_gate)
            {
                peer.Scheduled = false;
                if (failure == null) Schedule(peer);
            }
        }
        while (first != null)
        {
            try { await first.ConfigureAwait(false); }
            catch (Exception ex) { failure ??= ex; }
            first = rest is { Count: > 0 } ? rest.Dequeue() : null;
        }
        if (failure != null) ExceptionDispatchInfo.Throw(failure);
        return bytes;
    }

    private static async ValueTask Reserve(SemaphoreSlim slots, Peer peer, CancellationToken cancellation)
    {
        if (slots.Wait(0)) return;
        using var stop = cancellation.CanBeCanceled && cancellation != peer.Stop.Token
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellation, peer.Stop.Token) : null;
        await slots.WaitAsync(stop?.Token ?? peer.Stop.Token).ConfigureAwait(false);
    }

    private async Task<Receipt> Observe(Peer peer, Flight flight, Task previous)
    {
        // A later reply cannot free a slot or move the acknowledged field base ahead
        // of a missing earlier one. Each failure belongs to its original Flush caller.
        await previous.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        Receipt result = Receipt.Refresh;
        try
        {
            result = await flight.Result.ConfigureAwait(false);
            if (result is not (Receipt.Accepted or Receipt.Refresh or Receipt.Paused))
                throw new InvalidDataException("Invalid snapshot acknowledgement");
        }
        catch (RpcException ex) when (ex.Code is RpcError.HandlerNotRegistered or RpcError.HandlerCancelled)
        {
            Detach(peer);
        }
        catch (OperationCanceledException) when (peer.Stop.IsCancellationRequested) { }
        finally
        {
            try
            {
                lock (_gate)
                {
                    if (result == Receipt.Paused && peer.ReadyVersion == flight.ReadyVersion) peer.Paused = true;
                    Finish(peer, flight, result == Receipt.Accepted);
                }
            }
            finally
            {
                _slots.Release();
                peer.Window.Release();
            }
        }
        return result;
    }

    private int SendPreview(Peer peer, int available, SnapshotCache? cache)
    {
        lock (_gate)
        {
            if (peer.Closed || peer.Paused || peer.Previews.Count == 0) return 0;
            var target = peer.Target.SelectRecipients(2);
            if (target == null)
            {
                // Skip packing on a saturated link. The independent final deadlines remain.
                for (int i = 0; i < _options.RecordsPerBatch && peer.Previews.Count != 0; ++i)
                {
                    var item = peer.Previews.Min;
                    peer.Previews.Remove(item);
                    item.View.Queued = null;
                }
                return 0;
            }
            using var buffer = new SnapshotBuffer(target, 2);
            var flight = peer.Spare.TryPop(out var spare) ? spare : new Flight();
            try
            {
                Prepare(peer, available, flight, buffer, cache, preview: true);
                if (flight.Records.Count == 0) return 0;
                target.Notify(2, buffer.Body);
                return buffer.WrittenCount;
            }
            finally
            {
                flight.Records.Clear();
                peer.Spare.Push(flight);
            }
        }
    }

    private int Submit(Peer peer, int available, SnapshotCache? cache, bool automatic,
        out bool more, out Flight? submitted, out Task? retry)
    {
        retry = null;
        submitted = null;
        more = false;
        lock (_gate)
        {
            if (peer.Closed || peer.Paused || peer.Pending.Count == 0) return 0;
            using var buffer = new SnapshotBuffer(peer.Target);
            var flight = peer.Spare.TryPop(out var spare) ? spare : new Flight();
            flight.ReadyVersion = peer.ReadyVersion;
            try
            {
                Prepare(peer, available, flight, buffer, cache);
                if (flight.Records.Count == 0)
                {
                    peer.Spare.Push(flight);
                    return 0;
                }
                // Request takes its own reference before it returns. Never keep a packet until its receipt.
                flight.Result = ReplicaSchema<TCreate, TState>.Send(peer.Target, buffer.Body, peer.Stop.Token);
                if (automatic && flight.Result.IsFaulted &&
                    flight.Result.Exception!.InnerException is RpcException { AdmissionRefused: true })
                {
                    // A preview or another contract can occupy the last send slot.
                    // Give back both permits and the payload before waiting for space.
                    int bytes = buffer.WrittenCount + peer.Prefix;
                    retry = peer.Client.Budget.RequestSpace(bytes) ?? peer.Client.Owner!.Budget.RequestSpace(bytes)
                        ?? Task.CompletedTask;
                    Finish(peer, flight, false);
                    more = true;
                    return 0;
                }
                submitted = flight;
                more = peer.Pending.Count != 0;
                return buffer.WrittenCount;
            }
            catch
            {
                Finish(peer, flight, false);
                throw;
            }
        }
    }

    private void Finish(Peer peer, Flight flight, bool applied)
    {
        foreach (var (pending, revision) in flight.Records)
        {
            var view = pending.View;
            --view.InFlight;
            if (peer.Closed) continue;
            if (applied) view.Acknowledged = revision;
            else if (pending.Kind is Change.Hide or Change.Destroy) Queue(peer, view, pending.Kind);
            else if (peer.Views.GetValueOrDefault(view.Entity.Id) == view) Queue(peer, view, Change.Show);
        }
        flight.Result = null!;
        flight.Records.Clear();
        peer.Spare.Push(flight);
    }

    private void Prepare(Peer peer, int available, Flight flight, SnapshotBuffer buffer, SnapshotCache? cache,
        bool preview = false)
    {
        var queue = preview ? peer.Previews : peer.Pending;
        const int head = ReplicaSchema<TCreate, TState>.BatchHeader;
        const int entry = RecordHeader.Minimum;
        int packetLimit = peer.PacketLimit - peer.Prefix;
        if (packetLimit < head + entry)
            throw new InvalidOperationException("The negotiated limit cannot fit even an empty replica");
        int limit = Math.Min(Math.Min(packetLimit, _options.BatchBytes), Math.Min(available, _options.BytesPerFlush));
        if (limit < head + entry) return;
        buffer.Limit = limit;
        var header = buffer.GetSpan(head);
        BinaryPrimitives.WriteInt64LittleEndian(header, Epoch);
        header[8..head].Clear();
        buffer.WrittenCount = head;
        long lastQueued = _order;
        while (queue.Count > 0 && flight.Records.Count < _options.RecordsPerBatch && limit - buffer.WrittenCount >= entry)
        {
            var next = queue.Min;
            if (next.Order > lastQueued) break;
            var view = next.View;
            var record = new RecordHeader(next.Kind, view.Entity, view.Subscription, 0);
            int length;
            if (record.Terminal)
            {
                length = record.Size(0, 0, null);
                if (length <= limit - buffer.WrittenCount) record.Write(buffer.GetSpan(length)[..length], 0, 0, null);
            }
            else
            {
                var entity = Get(view.Entity);
                record = record with { Revision = entity.Revision };
                if (!_schema.LatestUpdates && next.Kind == Change.Update && view.InFlight == 0 && view.Acknowledged > 0 &&
                    view.Requested == entity.Revision && view.Dirty != 0 && view.Dirty != _schema.Fields!.All)
                    record = record with { Kind = Change.Fields, Mask = view.Dirty, BaseRevision = view.Acknowledged };
                var writer = new SnapshotWriter<TCreate, TState>(_schema, buffer, record, view.Bindings,
                    entity.Viewers?.Count > 1 ? cache : null);
                if (!writer.Reuse())
                {
                    _source.Read(view.Entity.Id, ref writer);
                    // The source is application code. It can synchronously hide, retire
                    // or reprioritize this view while holding a coherent snapshot.
                    if (view.Queued?.Order != next.Order) continue;
                }
                if (!writer.Written) throw new InvalidOperationException("The storage adapter did not supply a snapshot");
                length = writer.Required;
            }
            if (length > limit - buffer.WrittenCount)
            {
                if (length > Math.Min(packetLimit, Math.Min(_options.BatchBytes, _options.BytesPerFlush)) - head)
                    throw new InvalidOperationException("Replica exceeds the byte limit. Split its state or increase the batch size.");
                break;
            }
            buffer.WrittenCount += length;
            view.Queued = null;
            view.Sent = true;
            queue.Remove(next);
            if (!preview) ++view.InFlight;
            flight.Records.Add((next, record.Revision));
            if (!record.Terminal && view.Requested > record.Revision)
            {
                // A notification during Read may have coalesced with the old queue item.
                // Keep its mask and send the newer revision in a subsequent batch.
                Queue(peer, view, Change.Update);
            }
            else
            {
                view.Dirty = 0;
                view.Requested = record.Revision;
            }
        }
        BinaryPrimitives.WriteInt32LittleEndian(buffer.Body.Span[8..], flight.Records.Count);
        buffer.Body.Trim(buffer.WrittenCount);
    }
}
