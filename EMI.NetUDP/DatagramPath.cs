using System;
using System.Buffers;
using System.Collections.Generic;
using System.Net.Sockets;
using System.Threading;
using EMI.Network;

namespace EMI.NetUDP;

public enum DatagramMode { Automatic, Manual }

public sealed record DatagramOptions(DatagramMode Mode = DatagramMode.Automatic,
    int SendLimit = V2Constants.DefaultMTU, int ReceiveLimit = V2Constants.DefaultMTU)
{
    internal void Validate()
    {
        if (!Enum.IsDefined(Mode) || SendLimit is < V2Constants.MinMTU or > V2Constants.MaxMTU ||
            ReceiveLimit is < V2Constants.MinMTU or > V2Constants.MaxMTU)
            throw new ArgumentOutOfRangeException(nameof(DatagramOptions));
    }

    internal void Write(byte[] packet)
    {
        V2Headers.WriteUInt16(packet, packet.Length - 4, checked((ushort)SendLimit));
        V2Headers.WriteUInt16(packet, packet.Length - 2, checked((ushort)ReceiveLimit));
    }

    internal static DatagramOptions Read(byte[] packet, int length) =>
        new(SendLimit: V2Headers.ReadUInt16(packet, length - 4),
            ReceiveLimit: V2Headers.ReadUInt16(packet, length - 2));
}

public partial class NetUDPClient : ITransportFeatures
#if EMI_PROFILE
    , IProfiledTransport
#endif
{
#if EMI_PROFILE
    private Client _connection;
    private int _observedReceive;
    void IProfiledTransport.Attach(Client connection) => _connection = connection;
    private long _wirePackets, _receivedPackets, _timerRetries, _feedbackRetries, _duplicates, _acks;
    private double _lastAckDelay = -1;
    private long _newestTick;
    /// <summary>Cumulative diagnostic counters for this transport connection.</summary>
    public DatagramProfile Datagram
    {
        get
        {
            lock (_pendingLock)
                return new(SendCeiling, ReceiveCeiling, MTU, _observedReceive == 0 ? null : _observedReceive,
                    LastSizeChange, LastSocketError?.ToString(), Interlocked.Read(ref _wirePackets), Interlocked.Read(ref _receivedPackets), _acks,
                    _timerRetries, _feedbackRetries, _duplicates, _pendingReliable.Count,
                    _lastRtt < 0 ? null : _latestRtt, _lastAckDelay < 0 ? null : _lastAckDelay);
        }
    }
    public int Outstanding { get { lock (_pendingLock) return _pendingReliable.Count; } }
#endif
    private DatagramOptions _datagrams = new();
    private volatile int _mtu = V2Constants.DefaultMTU;
    private volatile bool _sessionKeepAlive;
    private volatile int _probeSize;
    private uint _probeId;
    private long _probeSent, _searchAfter;
    private int _attempts, _probeUpper;
    private volatile bool _confirmed;
    private readonly object _probeLock = new();
    private long _lastRtt = -1;
    private double _latestRtt;

    /// <summary>Current outgoing UDP payload limit, including transport headers.</summary>
    public int MTU => _mtu;
    public int SendCeiling { get; private set; }
    public int ReceiveCeiling { get; private set; }
    public DatagramMode Mode => _datagrams.Mode;
    public SocketError? LastSocketError { get; private set; }
    public string LastSizeChange { get; private set; } = "Initial";
    int ITransportFeatures.MaxUnfragmented => V2Constants.CalcMaxReliablePayload(_mtu);
    int ITransportFeatures.MaxMessage => (int)Math.Min(int.MaxValue,
        (long)V2Constants.MaxFragmentCount * V2Constants.CalcMaxReliableFragmentPayload(Math.Min(SendCeiling, ReceiveCeiling)));

    void ITransportFeatures.UseSessionKeepAlive() => _sessionKeepAlive = true;
    TimeSpan? ITransportFeatures.InboundAge =>
        TimeSpan.FromMilliseconds(Math.Max(0, _sw.ElapsedMilliseconds - Volatile.Read(ref _lastReceivedMs)));
    TimeSpan? ITransportFeatures.RoundTripAge
    {
        get
        {
            long measured = Volatile.Read(ref _lastRtt);
            return measured < 0 ? null : TimeSpan.FromMilliseconds(Math.Max(0, _sw.ElapsedMilliseconds - measured));
        }
    }
    TimeSpan? ITransportFeatures.RecentRoundTrip(TimeSpan maxAge)
    {
        long measured = Volatile.Read(ref _lastRtt);
        if (measured < 0 || _sw.ElapsedMilliseconds - measured > maxAge.TotalMilliseconds) return null;
        return TimeSpan.FromMilliseconds(Volatile.Read(ref _latestRtt));
    }

    public void SetMTU(int mtu) => Configure(new(DatagramMode.Manual, mtu, mtu));

    public void Configure(DatagramOptions options)
    {
        if (IsConnect) throw new InvalidOperationException("Set datagram limits before Connect");
        options.Validate();
        _datagrams = options;
        _mtu = options.SendLimit;
    }

    private void NegotiatePath(DatagramOptions remote)
    {
        remote.Validate();
        SendCeiling = Math.Min(_datagrams.SendLimit, remote.ReceiveLimit);
        ReceiveCeiling = Math.Min(_datagrams.ReceiveLimit, remote.SendLimit);
        _mtu = Mode == DatagramMode.Manual ? SendCeiling : Math.Min(1200, SendCeiling);
        _probeUpper = SendCeiling;
        _confirmed = Mode == DatagramMode.Manual;
        _probeSize = _attempts = 0;
        _sessionKeepAlive = false;
        _searchAfter = 0;
    }

    // Only the sender changes its working size. A lost probe never changes the
    // receiving stride of messages that are already in flight.
    private void CheckPath(long now)
    {
        if (Mode == DatagramMode.Manual) return;
        byte[] probe;
        lock (_probeLock)
        {
            if (_probeSize != 0)
            {
                if (now - _probeSent < Math.Max(250, _congestion.Rto)) return;
                if (++_attempts >= 3)
                {
                    if (!_confirmed && _mtu > V2Constants.MinMTU)
                    {
                        _probeUpper = _mtu - 1;
                        _mtu = V2Constants.MinMTU;
                        LastSizeChange = "Base probe timeout";
                    }
                    else _probeUpper = _probeSize - 1;
                    _probeSize = _attempts = 0;
                    _searchAfter = now + 1000;
                    return;
                }
            }
            else
            {
                if (now < _searchAfter) return;
                if (_confirmed)
                {
                    if (_mtu >= SendCeiling) return;
                    if (_probeUpper <= _mtu)
                    {
                        _probeUpper = SendCeiling;
                        _searchAfter = now + 30000;
                        return;
                    }
                    _probeSize = _probeUpper == SendCeiling ? _probeUpper : (_mtu + _probeUpper + 1) / 2;
                }
                else _probeSize = _mtu;
                ++_probeId;
            }
            _probeSent = now;
            probe = new byte[_probeSize];
            probe[0] = (byte)V2PacketType.SizeProbe;
            V2Headers.WriteUInt32(probe, 1, _probeId);
        }
        SendRaw(probe, probe.Length - sizeof(ulong));
    }

    private void AnswerProbe(byte[] data, int length)
    {
        if (length + 8 < V2Constants.MinMTU) return;
        byte[] ack = new byte[7 + sizeof(ulong)];
        ack[0] = (byte)V2PacketType.ProbeAck;
        V2Headers.WriteUInt32(ack, 1, V2Headers.ReadUInt32(data, 1));
        V2Headers.WriteUInt16(ack, 5, checked((ushort)(length + 8)));
        SendRaw(ack, ack.Length - sizeof(ulong));
    }

    private void ConfirmProbe(byte[] data, int length)
    {
        if (length != 7 || Mode != DatagramMode.Automatic) return;
        lock (_probeLock)
        {
            if (_probeSize == 0 || V2Headers.ReadUInt32(data, 1) != _probeId ||
                V2Headers.ReadUInt16(data, 5) != _probeSize) return;
            _mtu = _probeSize;
            _confirmed = true;
            LastSizeChange = "Probe acknowledged";
            _probeSize = _attempts = 0;
            _searchAfter = _sw.ElapsedMilliseconds + 100;
        }
    }

    public void RecheckPath()
    {
        if (Mode == DatagramMode.Manual) return;
        lock (_probeLock)
        {
            _probeUpper = SendCeiling;
            _confirmed = false;
            _probeSize = _attempts = 0;
            _searchAfter = 0;
            WakeMaintenance();
        }
    }

    private void ReducePath(string reason)
    {
        if (Mode == DatagramMode.Manual) return;
        lock (_probeLock)
        {
            if (_mtu <= V2Constants.MinMTU) return;
            _probeUpper = _mtu - 1;
            _mtu = _mtu > 1200 ? 1200 : V2Constants.MinMTU;
            _probeSize = _attempts = 0;
            _confirmed = false;
            _searchAfter = _sw.ElapsedMilliseconds + 100;
            LastSizeChange = reason;
            WakeMaintenance();
        }
    }

    private const int PartHeader = 11;
    private readonly Dictionary<uint, Parts> _parts = new();

    // A reduced path may no longer fit one outstanding reliable sequence. Split
    // its original bytes and acknowledge that sequence only after full assembly.
    private void SendParts(byte[] packet, int length, int mtu)
    {
        uint sequence = V2Headers.ReadUInt32(packet, 1);
        int stride = mtu - PartHeader - sizeof(ulong);
        byte[] part = ArrayPool<byte>.Shared.Rent(mtu);
        try
        {
            part[0] = (byte)V2PacketType.ReliablePart;
            V2Headers.WriteUInt32(part, 1, sequence);
            V2Headers.WriteUInt16(part, 5, checked((ushort)length));
            V2Headers.WriteUInt16(part, 7, (ushort)stride);
            for (int position = 0; position < length; position += stride)
            {
                V2Headers.WriteUInt16(part, 9, (ushort)position);
                int bytes = Math.Min(stride, length - position);
                Buffer.BlockCopy(packet, position, part, PartHeader, bytes);
                SendRaw(part, PartHeader + bytes, true);
                if (!IsConnect) break;
            }
        }
        finally { ArrayPool<byte>.Shared.Return(part); }
    }

    private sealed class Parts(int size, int stride, long created, BufferBudget budget) : IDisposable
    {
        private readonly PacketBuffer _buffer = new(size, budget);
        internal byte[] Bytes => _buffer.Bytes;
        internal int Size => _buffer.Length;
        public void Dispose() => _buffer.Dispose();
        internal readonly bool[] Seen = new bool[(size + stride - 1) / stride];
        internal readonly int Stride = stride;
        internal readonly long Created = created;
        internal int Received;
    }

    private void ReceivePart(byte[] data, int length)
    {
        if (length <= PartHeader) throw new InvalidOperationException("Short reliable part");
        uint id = V2Headers.ReadUInt32(data, 1);
        int total = V2Headers.ReadUInt16(data, 5);
        int stride = V2Headers.ReadUInt16(data, 7);
        int position = V2Headers.ReadUInt16(data, 9);
        if (total < V2Headers.ReliableHeaderSize || total + 8 > ReceiveCeiling ||
            stride < V2Constants.MinMTU - PartHeader - 8 || position >= total || position % stride != 0 ||
            length - PartHeader != Math.Min(stride, total - position))
            throw new InvalidOperationException("Invalid reliable part");
        lock (_pendingLock)
        {
            if (!_parts.TryGetValue(id, out var parts) || parts.Stride != stride)
            {
                if (!IsConnect || _parts.Count >= 512 && parts == null) return;
                if (parts != null) { _parts.Remove(id); parts.Dispose(); }
                _parts[id] = parts = new(total, stride, _sw.ElapsedMilliseconds, _buffers);
            }
            if (parts.Size != total) throw new InvalidOperationException("Part size changed");
            int index = position / stride;
            if (parts.Seen[index]) return;
            parts.Seen[index] = true;
            Buffer.BlockCopy(data, PartHeader, parts.Bytes, position, length - PartHeader);
            if (++parts.Received != parts.Seen.Length) return;
            _parts.Remove(id);
            using var completed = parts;
            if (V2Headers.ReadUInt32(parts.Bytes, 1) != id) throw new InvalidOperationException("Invalid part sequence");
            switch ((V2PacketType)parts.Bytes[0])
            {
                case V2PacketType.ReliableData: HandleReliableData(parts.Bytes, total); break;
                case V2PacketType.ReliableFragment: HandleReliableFragment(parts.Bytes, total); break;
                default: throw new InvalidOperationException("Invalid reliable part kind");
            }
        }
    }
}
