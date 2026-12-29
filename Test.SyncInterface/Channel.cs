using EMI;
using EMI.Network;

namespace Test.SyncInterface;

/// <summary>Deterministic, message-oriented test channel with a programmable wire.</summary>
internal sealed class Link : IMessageLink
{
    private Action<ReadOnlyMemory<byte>>? _receive;
    private Action<string>? _end;
    internal Link Peer = null!;
    internal Func<byte[], bool>? Intercept;
    internal Func<ReadOnlyMemory<byte>, bool, CancellationToken, ValueTask>? SendHook;
    internal bool Capture = true;
    internal void Break(string reason) => _end!(reason);
    internal readonly System.Collections.Concurrent.ConcurrentQueue<byte[]> Sent = [];
    public string Identity { get; init; } = "player42";
    public bool Reliable { get; init; } = true;
    public int MaxMessage { get; set; } = int.MaxValue;
    public void Start(Action<ReadOnlyMemory<byte>> receive, Action<string> disconnected) =>
        (_receive, _end) = (receive, disconnected);
    public ValueTask SendAsync(ReadOnlyMemory<byte> packet, bool reliable, CancellationToken token)
    {
        if (SendHook != null) return SendHook(packet, reliable, token);
        if (!Capture && Intercept == null) { Peer._receive!(packet); return ValueTask.CompletedTask; }
        byte[] copy = packet.ToArray();
        if (Capture) Sent.Enqueue(copy);
        if (Intercept?.Invoke(copy) != true) Deliver(copy);
        return ValueTask.CompletedTask;
    }
    internal void Deliver(byte[] data) => Peer._receive!(data);
    internal Action? OnDispose;
    public void Dispose() => OnDispose?.Invoke();
}

internal sealed class Loop : IDisposable
{
    private Action<IMessageLink> _listen = null!;
    internal Link Last = null!;
    internal Action<Link>? Created;
    internal ExternalTransport Service { get; }
    internal Loop()
    {
        Service = new((id, _) =>
        {
            var link = new Link { Identity = "host" };
            link.Peer = new Link { Identity = id, Peer = link };
            Last = link;
            Created?.Invoke(link);
            _listen(link.Peer);
            return ValueTask.FromResult<IMessageLink>(link);
        }, (_, listen) => { _listen = listen; return this; });
    }
    public void Dispose() { }
}
