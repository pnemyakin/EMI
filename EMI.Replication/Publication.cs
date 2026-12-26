using System.Buffers.Binary;

namespace EMI.Replication;

public sealed partial class ReplicaHost<TCreate, TState>
{
    private readonly record struct Pending(View View, Change Kind, int Priority, long Order) : IComparable<Pending>
    {
        public int CompareTo(Pending other)
        {
            int byPriority = other.Priority.CompareTo(Priority);
            return byPriority != 0 ? byPriority : Order.CompareTo(other.Order);
        }
    }

    private sealed class Peer(Client client, ContractDescriptor schema, RpcAddress address)
    {
        internal readonly Client Client = client;
        internal readonly RpcAddress Address = address;
        internal readonly RpcTarget Target = RpcTarget.Single(client, schema, address);
        internal readonly SortedSet<Pending> Pending = [];
        internal readonly Dictionary<long, View> Views = [];
        internal readonly HashSet<long> Groups = [];
        internal readonly SemaphoreSlim Writer = new(1, 1);
        // Only the writer uses this list. Clear after each flush so no retired views are kept.
        internal readonly List<Pending> Sending = [];
        internal readonly CancellationTokenSource Stop = new();
        internal Action<DisconnectInfo>? End;
        internal bool Scheduled, Closed;
        internal bool Paused = true;
        internal long ReadyVersion;
    }

    private void Queue(Peer peer, View view, Change kind)
    {
        if (peer.Closed) return;
        if (view.Queued is { } queued)
        {
            if (kind == Change.Update && queued.Kind == Change.Show) kind = Change.Show;
            if (kind == queued.Kind && view.Priority == queued.Priority) return;
            peer.Pending.Remove(queued);
        }
        if (peer.Pending.Count >= _options.MaxPendingPerPeer)
        {
            peer.Closed = true;
            _ = Task.Run(() => peer.Client.CloseAsync(DisconnectCode.Overload, "Replica publication queue full"));
            return;
        }
        int priority = kind is Change.Hide or Change.Destroy ? int.MaxValue : view.Priority;
        var item = new Pending(view, kind, priority, checked(++_order));
        view.Queued = item;
        peer.Pending.Add(item);
        Schedule(peer);
    }

    public int PendingCount(Client client)
    {
        lock (_gate) return PeerFor(client).Pending.Count;
    }

    private void Schedule(Peer peer, bool interval = false)
    {
        if (peer.Scheduled || peer.Closed || peer.Paused || peer.Pending.Count == 0 ||
            !interval && _options.Mode != Publication.Immediate) return;
        peer.Scheduled = true;
        _ = Task.Run(() => Drain(peer));
    }

    private void Tick()
    {
        lock (_gate)
            if (!_disposed) foreach (var peer in _peers.Values) Schedule(peer, true);
    }

    private async Task Drain(Peer peer)
    {
        bool success = false;
        try
        {
            await Flush(peer, _options.BytesPerFlush, peer.Stop.Token).ConfigureAwait(false);
            success = true;
        }
        catch (OperationCanceledException) when (peer.Stop.IsCancellationRequested) { }
        catch (Exception ex)
        {
            try { PublicationFailed?.Invoke(peer.Client, ex); }
            catch { /* User diagnostics cannot reopen a failed stream. */ }
            await peer.Client.CloseAsync(DisconnectCode.GuaranteeLost, "Replica send failed").ConfigureAwait(false);
        }
        finally
        {
            lock (_gate)
            {
                peer.Scheduled = false;
                if (success) Schedule(peer);
            }
        }
    }

    /// <summary>Send at most one byte budget per peer. Returns packet body bytes, excluding RPC headers.</summary>
    public async Task<long> FlushAsync(CancellationToken cancellation = default)
    {
        Peer[] peers;
        lock (_gate) peers = _peers.Values.Where(p => p.Pending.Count != 0 && !p.Paused).ToArray();
        var counts = await Task.WhenAll(peers.Select(p => Flush(p, _options.BytesPerFlush, cancellation))).ConfigureAwait(false);
        return counts.Sum(n => (long)n);
    }

    public Task<int> FlushAsync(Client client, int? budget = null, CancellationToken cancellation = default)
    {
        Peer peer;
        lock (_gate) peer = PeerFor(client);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(budget ?? _options.BytesPerFlush);
        return Flush(peer, budget ?? _options.BytesPerFlush, cancellation);
    }

    private async Task<int> Flush(Peer peer, int budget, CancellationToken cancellation)
    {
        await peer.Writer.WaitAsync(cancellation).ConfigureAwait(false);
        try
        {
            int bytes = 0;
            while (bytes < budget)
            {
                cancellation.ThrowIfCancellationRequested();
                using var batch = new SnapshotBuffer(peer.Target);
                var sending = peer.Sending;
                sending.Clear();
                long version;
                lock (_gate)
                {
                    if (peer.Paused || peer.Closed || peer.Pending.Count == 0) break;
                    version = peer.ReadyVersion;
                    try { Prepare(peer, budget - bytes, sending, batch); }
                    catch { Restore(peer, sending); throw; }
                }
                if (sending.Count == 0) break;
                Receipt result;
                try
                {
                    // Once admitted, finish this operation. Cancellation takes effect between complete batches.
                    result = await ReplicaSchema<TCreate, TState>.Send(peer.Target, batch.Body, peer.Stop.Token)
                        .ConfigureAwait(false);
                }
                catch (RpcException ex) when (ex.Code is RpcError.HandlerNotRegistered or RpcError.HandlerCancelled)
                {
                    // A receiver can be removed while the old snapshot is in flight.
                    // Never attach that packet to a newer receiver on the same connection.
                    Detach(peer);
                    break;
                }
                catch (OperationCanceledException) when (peer.Stop.IsCancellationRequested)
                {
                    break;
                }
                catch
                {
                    lock (_gate) Restore(peer, sending);
                    throw;
                }
                bytes += batch.WrittenCount;
                if (result == Receipt.Accepted) continue;
                if (result != Receipt.Paused && result != Receipt.Refresh)
                    throw new InvalidDataException("Invalid snapshot acknowledgement");
                lock (_gate)
                {
                    if (result == Receipt.Paused && peer.ReadyVersion == version) peer.Paused = true;
                    Restore(peer, sending);
                }
                break;
            }
            return bytes;
        }
        finally { peer.Sending.Clear(); peer.Writer.Release(); }
    }

    private void Restore(Peer peer, List<Pending> sending)
    {
        if (peer.Closed) return;
        foreach (var pending in sending)
        {
            var view = pending.View;
            if (pending.Kind is Change.Hide or Change.Destroy) Queue(peer, view, pending.Kind);
            else if (peer.Views.GetValueOrDefault(view.Entity.Id) == view) Queue(peer, view, Change.Show);
        }
    }

    private void Prepare(Peer peer, int available, List<Pending> sending, SnapshotBuffer buffer)
    {
        const int head = ReplicaSchema<TCreate, TState>.BatchHeader;
        const int entry = ReplicaSchema<TCreate, TState>.EntryHeader;
        int packetLimit = peer.Client.Settings.SendLimit -
            (1 + peer.Client.Configuration.IndexWidth + 8 + 8 + (peer.Address == default ? 0 : 8));
        if (packetLimit < head + entry)
            throw new InvalidOperationException("The negotiated limit cannot fit even an empty replica");
        int limit = Math.Min(Math.Min(packetLimit, _options.BatchBytes), available);
        if (limit < head + entry) return;
        buffer.Limit = limit;
        var header = buffer.GetSpan(head);
        BinaryPrimitives.WriteInt64LittleEndian(header, Epoch);
        header[8..head].Clear();
        buffer.WrittenCount += head;
        while (peer.Pending.Count > 0 && sending.Count < _options.RecordsPerBatch && limit - buffer.WrittenCount >= entry)
        {
            var next = peer.Pending.Min;
            var view = next.View;
            var entity = view.Entity;
            long revision = 0;
            int creation = 0, length = 0;
            Span<byte> dest;
            if (next.Kind is Change.Show or Change.Update)
            {
                revision = Get(entity).Revision;
                int room = limit - buffer.WrittenCount - entry;
                var writer = new SnapshotWriter<TCreate, TState>(_schema, buffer, next.Kind == Change.Show, room);
                _source.Read(entity.Id, ref writer);
                if (!writer.Written) throw new InvalidOperationException("The storage adapter did not supply a snapshot");
                length = writer.Length;
                creation = writer.CreationSize;
                if (length > room)
                {
                    if (length > Math.Min(packetLimit, Math.Min(_options.BatchBytes, _options.BytesPerFlush)) - head - entry)
                        throw new InvalidOperationException("Replica exceeds the byte limit. Split its state or increase the batch size.");
                    break;
                }
                dest = writer.Record;
            }
            else dest = buffer.GetSpan(entry);
            dest[0] = (byte)next.Kind;
            BinaryPrimitives.WriteInt64LittleEndian(dest[1..], entity.Id);
            BinaryPrimitives.WriteInt64LittleEndian(dest[9..], entity.Generation);
            BinaryPrimitives.WriteInt64LittleEndian(dest[17..], view.Subscription);
            BinaryPrimitives.WriteInt64LittleEndian(dest[25..], revision);
            BinaryPrimitives.WriteInt64LittleEndian(dest[33..], view.Binding?.Address.Value ?? 0);
            BinaryPrimitives.WriteInt32LittleEndian(dest[41..], creation);
            BinaryPrimitives.WriteInt32LittleEndian(dest[45..], length - creation);
            buffer.WrittenCount += entry + length;
            view.Queued = null;
            view.Sent = true;
            sending.Add(next);
            peer.Pending.Remove(next);
        }
        // A variable-size value may have caused a new lease since the header was written.
        BinaryPrimitives.WriteInt32LittleEndian(buffer.Body.Span[8..], sending.Count);
        buffer.Body.Trim(buffer.WrittenCount);
    }
}
