#nullable enable
using System.Buffers.Binary;
using System.Text;
using EMI.MyException;
using EMI.Network;
using EMI.NGC;
using SmartPackager;
using static EMI.Handshake.EMIProtocol;
using static EMI.Handshake.EMICapabilities;

namespace EMI.Handshake;

internal static class EMIHandshake
{
    internal const int ControlLimit = 4096;
    private const EMICapabilities Automatic = Batch | Compression | Encryption | Reliable | HostMigration;
    private sealed record Hello(string Version, byte[] Hash, EMICapabilities Supported, EMICapabilities Required,
        int ReceiveLimit, int SendLimit, PingModes Pings, PingMode Mode, bool KeepAlive, int IntervalMs, int TimeoutMs, HostSession? Migration);

    private static Hello Local(INetworkClient raw, NetworkConfiguration config, NetworkOptions options)
    {
        var features = raw as ITransportFeatures;
        var supported = options.Capabilities & ~Automatic;
        if (features?.Reliable != false) supported |= Reliable;
        if (options.AcceptBatches || options.Batching != null) supported |= Batch;
        if (options.UseCompression || options.RequireCompression) supported |= Compression;
        if (options.UseEncryption || options.KeyExchange != null) supported |= Encryption;
        if (options.AcceptMigration || options.Migration != null) supported |= HostMigration;
        var required = options.Required | Reliable | (supported & Encryption);
        if (options.RequireCompression) required |= Compression;
        if (options.Migration != null) required |= HostMigration;
        required |= config.Required;
        int maximum = features?.MaxMessage ?? int.MaxValue;
        return new(options.GameVersion, config.Digest, supported, required,
            Math.Min(options.MaxPacketAcceptSize, maximum), Math.Min(options.MaxPacketSendSize, maximum),
            options.SupportedPing, options.PingMode, options.RequireKeepAlive,
            checked((int)options.PingPollingInterval.TotalMilliseconds), checked((int)options.PingTimeout.TotalMilliseconds), options.Migration);
    }

    private static ConnectionSettings Choose(Hello local, Hello remote, NetworkOptions options, bool server)
    {
        if (!local.Hash.AsSpan().SequenceEqual(remote.Hash))
            throw new EMIHandshakeException(HandshakeRejectReason.ContractMismatch, "RPC contract digest mismatch");
        string reason = "Incompatible application version";
        if (options.VersionPolicy == GameVersionPolicy.Exact && local.Version != remote.Version ||
            options.VersionPolicy == GameVersionPolicy.Custom && !options.VersionValidator!(local.Version, remote.Version, out reason))
            throw new EMIHandshakeException(HandshakeRejectReason.GameVersionRejected, reason ?? "Version rejected");
        var common = local.Supported & remote.Supported;
        if (((local.Required | remote.Required) & ~common) != 0)
            throw new EMIHandshakeException(HandshakeRejectReason.RequiredCapabilityMissing, "Missing required capability");
        var policy = server ? local : remote;
        var expected = (server ? remote : local).Migration;
        if (expected != null && expected != policy.Migration)
            throw new EMIHandshakeException(HandshakeRejectReason.WrongHostSession, "Session, host, epoch or roster mismatch");
        if (policy.Migration == null) common &= ~HostMigration;
        if (policy.Migration != null && !common.HasFlag(HostMigration))
            throw new EMIHandshakeException(HandshakeRejectReason.RequiredCapabilityMissing, "Migration unsupported");
        var modes = local.Pings & remote.Pings;
        if (!Enum.IsDefined(policy.Mode) || (modes & (PingModes)(1 << (int)policy.Mode)) == 0)
            throw new EMIHandshakeException(HandshakeRejectReason.PingUnsupported, "Unsupported ping mode");
        if (remote.IntervalMs < 1 || remote.TimeoutMs <= remote.IntervalMs ||
            remote.SendLimit < 128 || remote.ReceiveLimit < 128)
            throw new EMIHandshakeException(HandshakeRejectReason.MalformedHandshake, "Invalid peer limits");
        int overhead = ((common & Compression) != 0 ? 1 : 0) + ((common & Encryption) != 0 ? 40 : 0);
        int send = Math.Min(local.SendLimit, remote.ReceiveLimit) - overhead;
        int receive = Math.Min(local.ReceiveLimit, remote.SendLimit) - overhead;
        return new(remote.Version, common, send, receive, (common & Compression) != 0,
            (common & Encryption) != 0, modes, policy.Mode, local.KeepAlive || remote.KeepAlive,
            TimeSpan.FromMilliseconds(policy.IntervalMs), TimeSpan.FromMilliseconds(policy.TimeoutMs), overhead, policy.Migration);
    }

    private static byte[] Encode(MessageType kind, Hello? hello = null, EMIHandshakeException? rejection = null)
    {
        var data = new byte[ControlLimit];
        var w = new WireWriter(data);
        w.Int32(Magic | ProtocolVersion << 16 | (int)kind << 24);
        if (rejection != null)
        {
            w.Take(1)[0] = (byte)rejection.Reason;
            w.String(rejection.Message.Length <= 256 ? rejection.Message : "Handshake rejected");
        }
        else if (hello != null)
        {
            w.String(hello.Version);
            hello.Hash.CopyTo(w.Take(32));
            w.Int32(checked((int)hello.Supported));
            w.Int32(checked((int)hello.Required));
            w.Int32(hello.ReceiveLimit);
            w.Int32(hello.SendLimit);
            w.Take(1)[0] = (byte)hello.Pings;
            w.Take(1)[0] = (byte)hello.Mode;
            w.Take(1)[0] = hello.KeepAlive ? (byte)1 : (byte)0;
            w.Int32(hello.IntervalMs);
            w.Int32(hello.TimeoutMs);
            if (hello.Migration is { } migration)
            {
                migration.SessionId.TryWriteBytes(w.Take(16));
                BinaryPrimitives.WriteInt64LittleEndian(w.Take(8), migration.Host);
                BinaryPrimitives.WriteInt64LittleEndian(w.Take(8), migration.Epoch);
                BinaryPrimitives.WriteInt64LittleEndian(w.Take(8), migration.RosterVersion);
                w.String(migration.RosterHash);
            }
        }
        return data[..w.Position];
    }

    internal static Task Reject(INetworkClient raw, HandshakeRejectReason reason, CancellationToken token)
        => raw.Send(new EasyArray(Encode(MessageType.Reject, rejection: new(reason, reason.ToString()))), true, token);

    private static HostSession? DecodeMigration(scoped ref WireReader reader)
    {
        if (reader.Remaining == 0) return null;
        var migration = new HostSession(new Guid(reader.Take(16)), BinaryPrimitives.ReadInt64LittleEndian(reader.Take(8)),
            BinaryPrimitives.ReadInt64LittleEndian(reader.Take(8)), BinaryPrimitives.ReadInt64LittleEndian(reader.Take(8)),
            reader.String() ?? throw new InvalidDataException());
        migration.Validate();
        return migration;
    }

    private static async Task<Hello?> Receive(INetworkClient transport, MessageType expected, CancellationToken token)
    {
        using var buffer = await transport.AcceptPacket(ControlLimit, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        return Decode(buffer, expected);
    }

    private static Hello? Decode(INGCArray buffer, MessageType expected)
    {
        if (buffer.IsEmpty()) throw new IOException("Disconnected during handshake");
        var r = new WireReader(buffer.Bytes.AsSpan(buffer.Offset, buffer.Length - buffer.Offset));
        var header = r.Take(4);
        byte version = header[2];
        if (BinaryPrimitives.ReadUInt16LittleEndian(header) != Magic || version != ProtocolVersion)
            throw new EMIHandshakeException(HandshakeRejectReason.LibraryVersionMismatch, "Incompatible EMI version", version);
        var kind = (MessageType)header[3];
        if (kind == MessageType.Reject)
        {
            var reason = (HandshakeRejectReason)r.Take(1)[0];
            string text = r.String() ?? "Rejected";
            r.Finish();
            if (!Enum.IsDefined(reason)) throw new InvalidDataException("Unknown rejection");
            throw new EMIHandshakeException(reason, text);
        }
        if (kind != expected) throw new InvalidDataException("Incorrect handshake phase");
        Hello? result = null;
        if (kind is MessageType.Hello or MessageType.Offer)
            result = new(r.String() ?? throw new InvalidDataException(), r.Take(32).ToArray(),
                (EMICapabilities)r.Int32(), (EMICapabilities)r.Int32(), r.Int32(), r.Int32(),
                (PingModes)r.Take(1)[0], (PingMode)r.Take(1)[0], r.Take(1)[0] switch
                { 0 => false, 1 => true, _ => throw new InvalidDataException() }, r.Int32(), r.Int32(), DecodeMigration(ref r));
        r.Finish();
        return result;
    }

    // Reliable delivery does not imply ordering. A peer can already be sending game
    // messages when the final Ready is still in transit. Retain the original leases
    // under the usual connection limits without dispatching anything before Ready.
    private static async Task<Queue<INGCArray>?> WaitForReady(INetworkClient channel, int limit,
        RpcLimits limits, CancellationToken token)
    {
        Queue<INGCArray>? early = null;
        long bytes = 0;
        try
        {
            while (true)
            {
                var packet = await channel.AcceptPacket(limit, token).ConfigureAwait(false);
                bool keep = false;
                try
                {
                    token.ThrowIfCancellationRequested();
                    if (packet.IsEmpty()) throw new IOException("Disconnected before Ready");
                    int size = packet.Length - packet.Offset;
                    if (size < 1 || size > limit) throw new InvalidDataException("Invalid early packet size");
                    byte tag = packet.Bytes[packet.Offset];
                    if (tag == (Magic & 255))
                    {
                        if (size > ControlLimit) throw new InvalidDataException("Oversized handshake");
                        Decode(packet, MessageType.Ready);
                        return early;
                    }
                    if ((tag & 63) is < (byte)FrameKind.Call or > (byte)FrameKind.CloseAck)
                        throw new InvalidDataException("Invalid early frame");
                    if ((early?.Count ?? 0) >= limits.QueuedCalls || size > limits.QueuedBytes - bytes)
                        throw new EMIHandshakeException(HandshakeRejectReason.ServerBusy, "Too much input before Ready");
                    bytes += size;
                    (early ??= new()).Enqueue(packet);
                    keep = true;
                }
                finally { if (!keep) packet.Dispose(); }
            }
        }
        catch
        {
            if (early != null) foreach (var packet in early) packet.Dispose();
            throw;
        }
    }

    public static async Task<(INetworkClient, ConnectionSettings, Queue<INGCArray>?)> Run(
        INetworkClient raw, NetworkConfiguration config, NetworkOptions options,
        BufferBudget buffers, bool server, CancellationToken token, Action? beforeReady)
    {
        var local = Local(raw, config, options);
        var channel = raw;
        try
        {
            if (raw is IReceiveSizeLimit limit) limit.MaxPacketSize = ControlLimit;
            if (!server) await raw.Send(new EasyArray(Encode(MessageType.Hello, local)), true, token).ConfigureAwait(false);
            var remote = await Receive(raw, server ? MessageType.Hello : MessageType.Offer, token).ConfigureAwait(false);
            var chosen = Choose(local, remote!, options, server);
            if (server)
            {
                await raw.Send(new EasyArray(Encode(MessageType.Offer, local)), true, token).ConfigureAwait(false);
                await Receive(raw, MessageType.Confirm, token).ConfigureAwait(false);
            }
            else await raw.Send(new EasyArray(Encode(MessageType.Confirm)), true, token).ConfigureAwait(false);
            if (chosen.Compression || chosen.Encryption)
            {
                var exchange = options.KeyExchange?.Invoke() ?? (!chosen.Encryption ? (IKeyExchange)NoKeyExchange.Instance :
                    server ? RsaKeyExchange.CreateServer() : RsaKeyExchange.CreateClient());
                using var owner = exchange as IDisposable;
                if (exchange.ProducesKey != chosen.Encryption) throw new InvalidDataException("Encryption strategy mismatch");
                var setup = server
                    ? await MiddlewareNetworkClient.PerformServerHandshake(raw, chosen.Compression, exchange, token).ConfigureAwait(false)
                    : await MiddlewareNetworkClient.PerformClientHandshake(raw, chosen.Compression, exchange, token).ConfigureAwait(false);
                if (setup.Error != null) throw new InvalidDataException(setup.Error);
                var middleware = MiddlewareNetworkClient.FromHandshake(raw, setup.Middlewares);
                middleware.UseBudget(buffers);
                channel = middleware;
            }
            if (raw is IReceiveSizeLimit final) final.MaxPacketSize = chosen.ReceiveLimit + chosen.Overhead;
            if (raw is ITransportFeatures features) features.UseSessionKeepAlive();
            Queue<INGCArray>? early = null;
            if (server)
            {
                beforeReady?.Invoke();
                await channel.Send(new EasyArray(Encode(MessageType.Ready)), true, token).ConfigureAwait(false);
            }
            else early = await WaitForReady(channel, chosen.ReceiveLimit, options.Limits, token).ConfigureAwait(false);
            return (channel, chosen, early);
        }
        catch (Exception ex) when (ex is EMIHandshakeException or InvalidDataException or ArgumentException)
        {
            var failure = ex as EMIHandshakeException ?? new EMIHandshakeException(
                HandshakeRejectReason.MalformedHandshake, "Invalid handshake");
            try { await channel.Send(new EasyArray(Encode(MessageType.Reject, rejection: failure)), true, token).ConfigureAwait(false); }
            catch { /* The peer may have already closed. Keep the primary cause. */ }
            throw failure;
        }
    }
}
