#nullable enable
namespace EMI;

[AttributeUsage(AttributeTargets.Interface, AllowMultiple = true, Inherited = false)]
public sealed class RpcContractAttribute(string? name = null) : Attribute
{
    public string? Name { get; } = name;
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
[AttributeUsage(AttributeTargets.Method)]
public sealed class OnlyServerAttribute : Attribute;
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
    RpcAddress Address, RpcError Error, long Count, Exception? Exception = null);
