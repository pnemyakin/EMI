#nullable enable
using System.Buffers.Binary;
using EMI.NGC;

namespace EMI;

/// <summary>Monotonic session time. The offset is an estimate, not a wall clock.</summary>
public readonly record struct ClockSnapshot(PingMode Mode, TimeSpan? RoundTrip, TimeSpan? Age,
    TimeSpan? Jitter, TimeSpan? ServerTime, bool Ready, TimeSpan SinceActivity);

public sealed partial class Client
{
    private readonly object _clockGate = new();
    private readonly SemaphoreSlim _changeMode = new(1, 1);
    private CancellationTokenSource? _polling;
    private TaskCompletionSource? _modeAck;
    private long _revision, _requested;
    private long _activity, _lastSample, _lastProbe, _reported;
    private int _samples, _cursor;
    private long[]? _probes;
    private double _rtt, _jitter, _offset, _drift;
    private long Now => _options.TimeProvider.GetElapsedTime(0, _options.TimeProvider.GetTimestamp()).Ticks;
    private void RecordActivity() => Interlocked.Exchange(ref _activity, Now);

    private long InactiveTicks(long now)
    {
        long age = Math.Max(0, now - Interlocked.Read(ref _activity));
        return (_raw as ITransportFeatures)?.InboundAge is { Ticks: >= 0 } observed
            ? Math.Min(age, observed.Ticks) : age;
    }

    public ClockSnapshot Clock
    {
        get
        {
            lock (_clockGate)
            {
                if (Settings == null) return default;
                long now = Now;
                bool sync = Settings.PingMode == PingMode.TimeSync;
                bool measured = _samples > 0 && Settings.PingMode != PingMode.Off;
                bool ready = sync && (IsServerSide || _samples >= 4);
                if (ready)
                {
                    long next = IsServerSide ? now : (long)(now + _offset + _drift * (now - _lastSample));
                    _reported = Math.Max(_reported, next);
                }
                return new(Settings.PingMode, measured ? TimeSpan.FromTicks((long)_rtt) : null,
                    measured ? TimeSpan.FromTicks(now - _lastSample) : null,
                    measured && sync ? TimeSpan.FromTicks((long)_jitter) : null,
                    ready ? TimeSpan.FromTicks(_reported) : null, ready, TimeSpan.FromTicks(InactiveTicks(now)));
            }
        }
    }

    private void StartClock()
    {
        lock (_clockGate)
        {
            RecordActivity();
            _polling?.Cancel();
            _polling?.Dispose();
            _polling = null;
            _samples = _cursor = 0;
            _probes = null;
            _lastSample = _lastProbe = 0;
            _rtt = _jitter = _offset = _drift = 0;
            if (!IsConnect || Settings.PingMode == PingMode.Off && !Settings.KeepAlive) return;
            _polling = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
            var token = _polling.Token;
            _ = Task.Run(() => Poll(token));
        }
    }

    private void StopClock()
    {
        lock (_clockGate)
        {
            _polling?.Cancel();
            _polling?.Dispose();
            _modeAck?.TrySetException(new IOException("Connection closed"));
        }
    }

    private async Task Poll(CancellationToken token)
    {
        try
        {
            while (!token.IsCancellationRequested)
            {
                TimeSpan wait;
                lock (_clockGate)
                {
                    wait = Settings.PollInterval;
                    // Only a client estimates the offset. Sub-millisecond loopback jitter
                    // should not keep either end in the initial high-frequency phase.
                    if (!IsServerSide && Settings.PingMode == PingMode.TimeSync &&
                        (_samples < 6 || _jitter > Math.Max(TimeSpan.TicksPerMillisecond * 2, _rtt / 3)))
                        wait = TimeSpan.FromMilliseconds(Math.Min(100, wait.TotalMilliseconds));
                }
                await Task.Delay(wait, _options.TimeProvider, token).ConfigureAwait(false);
                long now = Now;
                byte[] ping;
                lock (_clockGate)
                {
                    if (token.IsCancellationRequested) return;
                    long idle = InactiveTicks(now);
                    if (idle > Settings.PingTimeout.Ticks)
                    {
                        _ = CloseAsync(DisconnectCode.Timeout, "Peer inactivity timeout");
                        return;
                    }
                    if (Settings.PingMode == PingMode.Off && idle < wait.Ticks) continue;
                    if ((Settings.PingMode == PingMode.Basic || IsServerSide && Settings.PingMode == PingMode.TimeSync) &&
                        _raw is ITransportFeatures transport &&
                        transport.RecentRoundTrip(wait) is { Ticks: >= 0 } sample)
                    {
                        var measured = now - Math.Clamp(transport.RoundTripAge?.Ticks ?? 0, 0, wait.Ticks);
                        if (_samples == 0 || measured > _lastSample) Observe(measured, sample.Ticks, 0);
                        continue;
                    }
                    ping = Control(FrameKind.Ping, _revision, 17);
                    if (Settings.PingMode != PingMode.Off)
                    {
                        // A response can arrive after several new probes on a high-latency path.
                        _probes ??= new long[64];
                        _probes[_cursor++ & 63] = now;
                    }
                    BinaryPrimitives.WriteInt64LittleEndian(ping.AsSpan(9), now);
                }
                _ = ServiceSend(new EasyArray(ping));
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        catch (Exception ex) { ReportLocal(ex); _ = CloseAsync(DisconnectCode.InternalError, "Clock failure"); }
    }

    private static byte[] Control(FrameKind kind, long revision, int size)
    {
        byte[] data = new byte[size];
        data[0] = (byte)kind;
        BinaryPrimitives.WriteInt64LittleEndian(data.AsSpan(1), revision);
        return data;
    }

    internal async Task UpdatePing(PingMode mode, CancellationToken token)
    {
        if (!IsServerSide || !Enum.IsDefined(mode) || (Settings.PingSupport & (PingModes)(1 << (int)mode)) == 0)
            throw new NotSupportedException("Unsupported ping mode");
        await _changeMode.WaitAsync(token).ConfigureAwait(false);
        try
        {
            TaskCompletionSource ack;
            byte[] control;
            lock (_clockGate)
            {
                if (!IsConnect) throw new IOException("Session closed");
                if (Settings.PingMode == mode) return;
                _modeAck = ack = new(TaskCreationOptions.RunContinuationsAsynchronously);
                control = Control(FrameKind.SetMode, ++_requested, 10);
                control[9] = (byte)mode;
            }
            await ServiceSend(new EasyArray(control)).ConfigureAwait(false);
            // Once published, finish the transition even if the initiator stops waiting.
            try { await ack.Task.WaitAsync(_options.ReplyTimeout).ConfigureAwait(false); }
            catch (TimeoutException) { _ = CloseAsync(DisconnectCode.Timeout, "Ping update not confirmed"); throw; }
            lock (_clockGate)
            {
                _revision = _requested;
                Settings = Settings with { PingMode = mode };
                StartClock();
            }
        }
        finally { _changeMode.Release(); }
    }

    private void ReceiveClock(FrameKind kind, ReadOnlySpan<byte> packet)
    {
        long now = Now;
        int length = kind switch { FrameKind.SetMode => 10, FrameKind.ModeAck => 9, FrameKind.Ping => 17, _ => 33 };
        if (packet.Length != length) throw new InvalidDataException("Malformed time control");
        long rev = BinaryPrimitives.ReadInt64LittleEndian(packet[1..]);
        lock (_clockGate)
        {
            if (kind == FrameKind.ModeAck)
            {
                if (!IsServerSide || rev > _requested) throw new InvalidDataException("Unexpected mode confirmation");
                if (rev == _requested) _modeAck?.TrySetResult();
                return;
            }
            if (kind == FrameKind.SetMode)
            {
                var mode = (PingMode)packet[9];
                if (IsServerSide || !Enum.IsDefined(mode) || (Settings.PingSupport & (PingModes)(1 << (int)mode)) == 0)
                    throw new InvalidDataException("Invalid ping mode");
                if (rev > _revision)
                {
                    _revision = rev;
                    Settings = Settings with { PingMode = mode };
                    StartClock();
                }
                _ = ServiceSend(new EasyArray(Control(FrameKind.ModeAck, rev, 9)));
                return;
            }
            if (rev != _revision || Settings.PingMode == PingMode.Off && !Settings.KeepAlive) return;
            long t1 = BinaryPrimitives.ReadInt64LittleEndian(packet[9..]);
            if (kind == FrameKind.Ping)
            {
                var pong = Control(FrameKind.Pong, rev, 33);
                BinaryPrimitives.WriteInt64LittleEndian(pong.AsSpan(9), t1);
                BinaryPrimitives.WriteInt64LittleEndian(pong.AsSpan(17), now);
                BinaryPrimitives.WriteInt64LittleEndian(pong.AsSpan(25), Now);
                _ = ServiceSend(new EasyArray(pong));
                return;
            }
            if (Settings.PingMode == PingMode.Off || t1 <= _lastProbe || _probes == null || !_probes.AsSpan().Contains(t1)) return;
            long t2 = BinaryPrimitives.ReadInt64LittleEndian(packet[17..]);
            long t3 = BinaryPrimitives.ReadInt64LittleEndian(packet[25..]);
            if (t2 < 0 || t3 < t2 || t3 - t2 > now - t1) return;
            _lastProbe = t1;
            Observe(now, (now - t1) - (t3 - t2), ((double)t2 - t1 + (t3 - (double)now)) / 2);
        }
    }

    private void Observe(long now, long roundTrip, double offset)
    {
        if (_samples == 0) { _rtt = roundTrip; _offset = offset; }
        else
        {
            _jitter += (Math.Abs(roundTrip - _rtt) - _jitter) * .25;
            _rtt += (roundTrip - _rtt) * .125;
            if (_samples < 6 || roundTrip <= _rtt + 2 * _jitter)
            {
                long elapsed = now - _lastSample;
                double change = offset - _offset;
                if (elapsed > TimeSpan.TicksPerSecond)
                    _drift = Math.Clamp(.9 * _drift + .1 * change / elapsed, -.001, .001);
                _offset += change * .25;
            }
        }
        ++_samples;
        _lastSample = now;
    }
}
