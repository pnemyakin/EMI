#nullable enable
using System.Buffers.Binary;
using EMI.Network;
using EMI.NGC;

namespace EMI;

public enum BatchFlush : byte { Full, Overflow, Manual, Deadline, Ordered, Pressure }

public interface IBatchFactory
{
    IRpcBatch Create(Client.BatchPort port);
}

/// <summary>EMI serializes these operations with sending, disconnect and timer callbacks.</summary>
public interface IRpcBatch : IDisposable
{
    Span<byte> Begin(int frameBytes, bool reliable);
    void Commit(bool reliable);
    void Flush(BatchFlush reason);
    void Tick();
}

public sealed partial class Client
{
    private int BatchCeiling => (_raw as ITransportFeatures)?.MaxUnfragmented - Settings.Overhead ?? int.MaxValue;

    // A route may shrink while a packet waits in the accumulator, the channel or for a send slot.
    // Reuse its exclusive reservation. Moving records to the front never touches the unread suffix.
    private async Task ResliceBatch(byte[] packet, int capacity, int lengthUsed, bool reliable)
    {
        int cursor = 1;
        var batch = packet.AsMemory(Headroom(capacity), lengthUsed);
        while (cursor < batch.Length)
        {
            int cap = BatchCeiling;
            int first = cursor, count = 0, used = 1;
            while (cursor < batch.Length)
            {
                int length = BinaryPrimitives.ReadInt32LittleEndian(batch.Span[cursor..]);
                if (length < 2 || length > batch.Length - cursor - 4)
                    throw new InvalidDataException("Invalid outgoing batch entry");
                if ((long)used + 4 + length > cap)
                {
                    if (count != 0) break;
                    // A single call that no longer fits its wrapper uses normal fragmentation.
                    batch.Span.Slice(cursor + 4, length).CopyTo(batch.Span);
                    used = length;
                    cursor += 4 + length;
                    break;
                }
                cursor += 4 + length;
                used += 4 + length;
                ++count;
            }
            if (count != 0)
            {
                batch.Span[0] = (byte)FrameKind.Batch;
                if (first != 1) batch.Span.Slice(first, used - 1).CopyTo(batch.Span[1..]);
            }
#if EMI_PROFILE
            if (NetworkProfiler.Active?.Link(this) is { } traffic)
            {
                if (count == 0 || first != 1) traffic.Copy(count == 0 ? used : used - 1);
                traffic.Submit(used, count);
            }
#endif
            await WritePacket(packet, capacity, used, reliable).ConfigureAwait(false);
            if (!_channel.IsConnect) throw new IOException("Transport closed while resizing batch");
        }
    }

    private sealed class PacketView(byte[] bytes) : INGCArray
    {
        public byte[] Bytes => bytes;
        public int Length { get; set; }
        public int Offset { get; set; }
        public void Dispose() { } // The outgoing frame owns the buffer until all writes complete.
    }

    public void Flush()
    {
        lock (_outbound) _batch?.Flush(BatchFlush.Manual);
    }

    /// <summary>Only the optional batching assembly schedules timers and accumulates records.</summary>
    public sealed class BatchPort
    {
        private readonly Client _client;
        private readonly int _limit, _overhead;
        private readonly ITransportFeatures? _transport;
        internal BatchPort(Client client, TimeProvider time)
        {
            _client = client;
            Time = time;
            _limit = (int)Math.Min(client.Settings.SendLimit,
                Math.Min(client.Budget.SendLimit, client.Owner?.Budget.SendLimit ?? int.MaxValue));
            _overhead = client.Settings.Overhead;
            _transport = client._raw as ITransportFeatures;
        }
        public TimeProvider Time { get; }
        // Only the route can change while this port is in use.
        public int Limit => _transport == null ? _limit : Math.Min(_limit, _transport.MaxUnfragmented - _overhead);

        public void Tick()
        {
            lock (_client._outbound)
            {
                if (!_client.IsConnect) return;
                try { _client._batch?.Tick(); }
                catch (Exception ex) { _client.SendError(ex, true); }
            }
        }

        // Public callers can retain or dispose a previous handle. Each gets a one-shot packet.
        public BatchPacket? Open(int capacity, bool reliable) =>
            capacity >= 2 && capacity <= Limit ? Reserve(capacity, reliable, null) : null;

        // Only the built-in accumulator owns private handles that never escape the send lock.
        // Read the live route once when opening. A later change is checked before transmission.
        internal BatchPacket? OpenFor(int frameBytes, int maximum, bool reliable, BatchPacket? idle, out bool pressure)
        {
            int capacity = Math.Min(maximum, Limit);
            if (capacity < 2 || frameBytes > capacity - 5)
            {
                pressure = false;
                return null;
            }
            var packet = Reserve(capacity, reliable, idle);
            pressure = packet == null;
            return packet;
        }

        private BatchPacket? Reserve(int capacity, bool reliable, BatchPacket? idle)
        {
            if (!_client.ReserveSend(capacity)) return null;
            try
            {
                var packet = idle ?? new BatchPacket(_client, reliable);
                packet.Begin(_client, capacity, reliable);
                return packet;
            }
            catch { _client.ReleaseSend(capacity); throw; }
        }
    }

    /// <summary>One send slot and all reserved bytes follow the packet to the end of the transport write.</summary>
    public sealed class BatchPacket : IDisposable
    {
        private readonly Client _client;
        private readonly bool _reliable;
        private byte[]? _buffer;
#if EMI_PROFILE
        private NetworkProfiler.Ticket _ticket;
#endif
        public int Capacity { get; private set; }
        public Span<byte> Buffer => (_buffer ?? throw new ObjectDisposedException(nameof(BatchPacket)))
            .AsSpan(_client.Headroom(Capacity), Capacity);

        internal BatchPacket(Client client, bool reliable) => (_client, _reliable) = (client, reliable);

        internal void Begin(Client client, int capacity, bool reliable)
        {
            if (_buffer != null || _client != client || _reliable != reliable)
                throw new InvalidOperationException("Batch handle is busy or belongs to a different lane");
            Capacity = capacity;
            var buffer = client.RentPacket(capacity);
            buffer[client.Headroom(capacity)] = (byte)FrameKind.Batch;
#if EMI_PROFILE
            try { _ticket = NetworkProfiler.Active?.Link(client).Queue(client) ?? default; }
            catch { client.Buffers.ReturnPacket(buffer, client.Id); throw; }
#endif
            _buffer = buffer;
        }

        public void Send(int used, int records, BatchFlush reason)
        {
            if (used <= 1 || used > Capacity || records <= 0) throw new ArgumentOutOfRangeException(nameof(used));
            var buffer = Interlocked.Exchange(ref _buffer, null) ?? throw new ObjectDisposedException(nameof(BatchPacket));
            try
            {
                var frame = Outgoing.Packet(buffer, Capacity, used, _reliable);
#if EMI_PROFILE
                frame = frame with { Ticket = _ticket, BatchCount = records };
                _ticket = default;
                try { NetworkProfiler.Active?.Link(_client).Flush(records, reason); }
                catch
                {
                    frame.Ticket.Remove();
                    _client.Buffers.ReturnPacket(buffer, _client.Id);
                    throw;
                }
#endif
                _client.Submit(frame);
            }
            catch (Exception ex)
            {
                _client.ReleaseSend(Capacity);
                _client.SendError(ex, _reliable);
            }
        }

        public void Dispose()
        {
            var buffer = Interlocked.Exchange(ref _buffer, null);
            if (buffer == null) return;
#if EMI_PROFILE
            _ticket.Remove();
            _ticket = default;
#endif
            _client.Buffers.ReturnPacket(buffer, _client.Id);
            _client.ReleaseSend(Capacity);
        }
    }
}
