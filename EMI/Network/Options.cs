#nullable enable
using EMI.Handshake;
using EMI.Network;

namespace EMI;

public enum PingMode : byte { Off, Basic, TimeSync }
[Flags]
public enum PingModes : byte { Off = 1, Basic = 2, TimeSync = 4, All = Off | Basic | TimeSync }

public sealed record NetworkOptions
{
    public string GameVersion { get; init; } = "";
    public GameVersionPolicy VersionPolicy { get; init; }
    public GameVersionValidator? VersionValidator { get; init; }
    public EMICapabilities Capabilities { get; init; } = EMICapabilities.OrderedRpc | EMICapabilities.Latest;
    public EMICapabilities Required { get; init; }
    public int MaxPacketAcceptSize { get; init; } = 64 << 20;
    public int MaxPacketSendSize { get; init; } = 64 << 20;
    /// <summary>Local aggregate array and list backing storage limit for one decoded RPC or reply.</summary>
    public long MaxCollectionBytes { get; init; } = SmartPackager.WireReader.DefaultCollectionBytes;
    public TimeSpan HandshakeTimeout { get; init; } = TimeSpan.FromSeconds(10);
    public TimeSpan ReplyTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public PingMode PingMode { get; init; } = PingMode.Basic;
    public PingModes SupportedPing { get; init; } = PingModes.All;
    public bool RequireKeepAlive { get; init; }
    public TimeSpan PingPollingInterval { get; init; } = TimeSpan.FromSeconds(15);
    public TimeSpan PingTimeout { get; init; } = TimeSpan.FromMinutes(1);
    public bool UseCompression { get; init; }
    public bool RequireCompression { get; init; }
    public bool UseEncryption { get; init; }
    public Func<IKeyExchange>? KeyExchange { get; init; }
    public IRpcDispatcher Dispatcher { get; init; } = ThreadPoolDispatcher.Instance;
    public RateLimitConfig? RateLimit { get; init; }
    public RpcLimits Limits { get; init; } = new();
    public IBatchFactory? Batching { get; init; }
    public bool AcceptBatches { get; init; }
    public bool AcceptMigration { get; init; }
    public HostSession? Migration { get; init; }
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    internal void Validate()
    {
        if (MaxPacketAcceptSize is < 128 or > int.MaxValue - 4096 ||
            MaxPacketSendSize is < 128 or > int.MaxValue - 4096 ||
            MaxCollectionBytes < 0 || HandshakeTimeout <= TimeSpan.Zero || ReplyTimeout <= TimeSpan.Zero ||
            PingPollingInterval < TimeSpan.FromMilliseconds(1) || PingTimeout <= PingPollingInterval ||
            !Enum.IsDefined(PingMode) || SupportedPing == 0 || !Enum.IsDefined(VersionPolicy) ||
            VersionPolicy == GameVersionPolicy.Custom && VersionValidator == null ||
            Dispatcher == null || TimeProvider == null)
            throw new ArgumentException("Invalid EMI configuration");
        Migration?.Validate();
        Limits.Validate();
    }
}

public sealed record RpcLimits
{
    public long BufferedBytes { get; init; } = 256L << 20;
    public int QueuedCalls { get; init; } = 4096;
    public long QueuedBytes { get; init; } = 128L << 20;
    public int RunningCalls { get; init; } = 256;
    public int PendingRequests { get; init; } = 2048;
    public int PendingForwards { get; init; } = 256;
    public int SendQueue { get; init; } = 4096;
    public long SendBytes { get; init; } = 128L << 20;
    public int ParallelSends { get; init; } = 8;
    public int OrderWindow { get; init; } = 4096;
    /// <summary>Maximum cached outbound Latest counters on one connection. Eviction only creates revision gaps.</summary>
    public int LatestCounters { get; init; } = 16384;

    internal void Validate()
    {
        if (BufferedBytes < 1 || QueuedCalls < 1 || QueuedBytes < 1 || RunningCalls < 1 || PendingRequests < 1 ||
            PendingForwards < 1 || SendQueue < 1 || SendBytes < 1 || ParallelSends < 1 || OrderWindow < 1 || LatestCounters < 1)
            throw new ArgumentOutOfRangeException(nameof(RpcLimits));
    }
}

public sealed record ServerOptions
{
    public int MaxHandshakes { get; init; } = 128;
    /// <summary>Concurrent handshakes per listener name and source identity.</summary>
    public int MaxPerSource { get; init; } = 16;
    /// <summary>Handshakes plus live connections from the same source across all listeners.</summary>
    public int MaxConnectionsPerSource { get; init; } = int.MaxValue;
    public int MaxConnections { get; init; } = 4096;
    public int AcceptCapacity { get; init; } = 512;
    public RpcLimits Limits { get; init; } = new() { BufferedBytes = 1L << 30, QueuedCalls = 32768, QueuedBytes = 512L << 20, RunningCalls = 4096 };
    public Func<PeerIdentity, CancellationToken, ValueTask<bool>>? Admit { get; init; }
}

/// <summary>Expected identity of a cooperative session. A null value disables host migration.</summary>
public sealed record HostSession(Guid SessionId, long Host, long Epoch, long RosterVersion, string RosterHash)
{
    internal void Validate()
    {
        if (SessionId == Guid.Empty || Host <= 0 || Epoch <= 0 || RosterVersion <= 0 ||
            RosterHash is not { Length: 64 } || !RosterHash.All(char.IsAsciiHexDigit))
            throw new ArgumentException("Invalid host session identity");
    }
}

public readonly record struct PeerIdentity(string Transport, string Address, string Source);
public sealed record ConnectionSettings(string RemoteVersion, EMICapabilities Capabilities, int SendLimit,
    int ReceiveLimit, bool Compression, bool Encryption, PingModes PingSupport,
    PingMode PingMode, bool KeepAlive, TimeSpan PollInterval, TimeSpan PingTimeout, int Overhead, HostSession? Migration = null);

/// <summary>For transports that receive messages before the server admits a connection.</summary>
public interface IBufferedListener
{
    /// <summary>Use the same budget for early messages and the eventual client, starting before AcceptClient.</summary>
    void ConfigureIncoming(Func<BufferBudget> createBudget, int handshakeLimit);
}

/// <summary>
/// Optional path for a single-owner packet. Limits are fixed for the connection.
/// The first PrefixBytes bytes are reserved for the transport. MaxPayload excludes
/// this prefix. The transport must finish using the memory when the task completes.
/// </summary>
public interface IExclusiveSender
{
    int PrefixBytes => 0;
    int MaxPayload => int.MaxValue;
    Task SendPacket(Memory<byte> packet, bool reliable, CancellationToken token);
}

/// <summary>Optional session resources, installed once on the final negotiated
/// channel. Stopping is cancelled after the close exchange. A cancellation
/// token supplied separately by a caller only ends that caller's operation.</summary>
public interface ISessionTransport
{
    void AttachSession(PacketPool pool, CancellationToken stopping);
}

/// <summary>Optional capabilities of transports with explicit physical limits or their own keepalive.</summary>
public interface ITransportFeatures
{
    string? SourceIdentity => null;
    /// <summary>First local reason reported by the transport when Disconnected fires.</summary>
    DisconnectCode FailureCode => DisconnectCode.LostConnection;
    DeliveryFeedback? Feedback => null;
    bool Reliable => true;
    int MaxMessage => int.MaxValue;
    int MaxUnfragmented => MaxMessage;
    BufferBudget? IncomingBudget => null;
    void UseBufferBudget(BufferBudget budget) { }
    void UseSessionKeepAlive() { }
    /// <summary>Revalidate the outgoing path after a network change, if supported.</summary>
    void RecheckPath() { }
    /// <summary>Time since the last packet from this peer, including in-progress messages and acknowledgements.</summary>
    TimeSpan? InboundAge => null;
    TimeSpan? RoundTripAge => null;
    TimeSpan? RecentRoundTrip(TimeSpan maxAge) => null;
}

/// <summary>Fresh observations from a peer. An absent sample or loss value is not evidence of delivery.</summary>
public readonly record struct DeliveryFeedback(TimeSpan Age, float? PathLoss, float QueuePressure,
    long ReceiverDrops, long LocalSkips, float Acceptance);
