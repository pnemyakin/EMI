#nullable enable
namespace EMI;

[AttributeUsage(AttributeTargets.Interface, AllowMultiple = true, Inherited = false)]
public sealed class RpcContractAttribute(string? name = null) : Attribute
{
    public string? Name { get; } = name;
}

/// <summary>Identifies generated RPC callback types for compile-time checks.</summary>
[System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
[AttributeUsage(AttributeTargets.Delegate)]
public sealed class RpcHandlerAttribute : Attribute;

/// <summary>Stable role for a transmitted argument. Repeated wire types default to the parameter name.</summary>
[AttributeUsage(AttributeTargets.Parameter)]
public sealed class RpcArgumentAttribute(string name) : Attribute
{
    public string Name { get; } = name;
}

[AttributeUsage(AttributeTargets.Method)]
public sealed class OneWayAttribute : Attribute;
[AttributeUsage(AttributeTargets.Method)]
public sealed class FastAttribute : Attribute;
[AttributeUsage(AttributeTargets.Method)]
public sealed class UrgentAttribute : Attribute;
[AttributeUsage(AttributeTargets.Method)]
public sealed class OrderedAttribute(byte channel = 0) : Attribute
{
    public byte Channel { get; } = channel;
}
[AttributeUsage(AttributeTargets.Method)]
public sealed class LatestAttribute(ushort group = 0) : Attribute
{
    public ushort Group { get; } = group;
}
/// <summary>Sent by a client to the server.</summary>
[AttributeUsage(AttributeTargets.Method)]
public sealed class ToServerAttribute : Attribute;
/// <summary>Sent by the server to a client.</summary>
[AttributeUsage(AttributeTargets.Method)]
public sealed class ToClientAttribute : Attribute;

[Obsolete("Use [ToServer] for EMI 8. In EMI 7.1 OnlyServer meant the sender. Use [ToClient] when porting that behavior.")]
[AttributeUsage(AttributeTargets.Method)]
public sealed class OnlyServerAttribute : Attribute;
[Obsolete("Use [ToClient] for EMI 8. In EMI 7.1 OnlyClient meant the sender. Use [ToServer] when porting that behavior.")]
[AttributeUsage(AttributeTargets.Method)]
public sealed class OnlyClientAttribute : Attribute;

public enum RpcDirection : byte { Both, ToServer, ToClient }
public enum RpcCompletion : byte { Notification, Send, Acknowledged, Result }

public interface IRpcSession
{
    Client Client { get; }
}

public readonly record struct ForwardingContext(long? OriginalSender);

public readonly ref struct RpcBytes(ReadOnlySpan<byte> span)
{
    public ReadOnlySpan<byte> Span { get; } = span;
}

public readonly record struct RpcAddress(long Value)
{
    public static RpcAddress Default => default;
}

public enum RpcError : byte
{
    None, HandlerNotRegistered, HandlerFailed, HandlerCancelled, HandlerTimeout, RpcBusy,
    RouteUnavailable, RouteDenied, ResponseTooLarge
}

public sealed class RpcException(RpcError code, string contract, string method, RpcAddress address)
    : Exception($"{contract}.{method} [{address.Value}]: {code}")
{
    // Only a request refused before enqueue is safe for the publisher to retry locally.
    internal bool AdmissionRefused { get; init; }
    public RpcError Code { get; } = code;
    public string Contract { get; } = contract;
    public string Method { get; } = method;
    public RpcAddress Address { get; } = address;
}

public enum DisconnectCode : byte
{
    Normal, ProtocolViolation, GuaranteeLost, LostConnection, Timeout, Overload, InternalError, ServerStopped, HostTransfer
}
public enum DisconnectSource : byte { Local, Remote, Transport }
public sealed record DisconnectInfo(DisconnectCode Code, DisconnectSource Source, string Explanation);
public sealed record RpcWarning(long Connection, string Transport, string Contract, string Method,
    RpcAddress Address, RpcError Error, long Count, Exception? Exception = null)
{
    /// <summary>Local id of the failed relay destination, when one was selected.</summary>
    public long? Recipient { get; init; }
}
