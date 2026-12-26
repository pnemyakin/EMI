namespace EMI.Handshake;

public static class EMIProtocol
{
    public const ushort Magic = 0xE117;
    public const byte ProtocolVersion = 4;
    internal enum MessageType : byte { Hello = 1, Offer, Reject, Confirm, Ready }
}

[Flags]
public enum EMICapabilities : ulong
{
    None = 0, OrderedRpc = 1, Latest = 2, Batch = 4, Compression = 8,
    Encryption = 16, Reliable = 32, HostMigration = 64
}

public enum HandshakeRejectReason : byte
{
    Unknown, LibraryVersionMismatch, GameVersionRejected, RequiredCapabilityMissing,
    MalformedHandshake, Timeout, ContractMismatch, AdmissionDenied, PingUnsupported, ServerBusy, WrongHostSession
}
