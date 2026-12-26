using EMI;
using EMI.NGC;
using System.Collections.Concurrent;

namespace Test.SyncInterface;

[RpcContract("player"), RpcContract("spectator")]
public interface IMovement
{
    void Move(int id, float x, float y, float z);
    [OneWay] Task Upload(byte[] data);
    Task<int> Health(int index);
    Task Open();
    Task Wait(int id, CancellationToken token);
    Task<int> Relay(int id, ForwardingContext forwarding, Client client);
    Task<string> Nested(Client caller);
    Task<string> Echo(string text);
    [Ordered(1)] void Aim(int value);
    [Urgent] void Signal(int value);
    [Ordered(1)] Task Shot(int value);
    [Ordered(2)] Task FilePart(int value);
    [Latest(1), Fast] void Preview(int value);
    [Latest(1)] void Final(int value);
    [Latest(2)] void Lock(int value);
    void Peek(scoped RpcBytes bytes);
    Task Hold(OwnedBlock block, CancellationToken token);
    Task<RawBuffer> RoundTrip(RawBuffer first, RawBuffer second);
}

[RpcContract]
public interface IDoor<TCaller> where TCaller : IRpcSession
{
    Task<int> Enter(TCaller caller);
}

public sealed record Session(Client Client, int Number) : IRpcSession;
public sealed record OtherSession(Client Client) : IRpcSession;

public sealed class Door : IDoor<Session>
{
    public readonly ConcurrentDictionary<int, TaskCompletionSource> Arrival = new();
    public async Task<int> Enter(Session caller)
    {
        await Arrival.GetOrAdd(caller.Number, _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
        return caller.Number;
    }
}

public sealed class Movement : IMovement
{
    public readonly ConcurrentQueue<int> Calls = [];
    public TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public bool Fail;
    public long? Origin;
    public Client? Immediate;
    public OwnedBlock? Owned;
    public byte[]? Bytes;

    public void Move(int id, float x, float y, float z)
    {
        if (x != 1 || y != 2 || z != 3) throw new InvalidDataException();
        Calls.Enqueue(id);
    }
    public Task Upload(byte[] data) { Bytes = data; Entered.TrySetResult(); return Release.Task; }
    public Task<int> Health(int index) => Task.FromResult(index + 5);
    public Task Open()
    {
        if (Fail) throw new InvalidOperationException();
        Calls.Enqueue(1);
        return Task.CompletedTask;
    }
    public async Task Wait(int id, CancellationToken token)
    {
        Entered.TrySetResult();
        await Release.Task.WaitAsync(token);
        Calls.Enqueue(id);
    }
    public Task<int> Relay(int id, ForwardingContext forwarding, Client client)
    {
        Origin = forwarding.OriginalSender;
        Immediate = client;
        return Task.FromResult(id);
    }
    public Task<string> Nested(Client caller) => IMovementRpc.Remote(caller).Echo("nested");
    public Task<string> Echo(string text) => Task.FromResult(text);
    public void Aim(int value) => Calls.Enqueue(value);
    public void Signal(int value) => Calls.Enqueue(value);
    public Task Shot(int value) { Calls.Enqueue(value); return Task.CompletedTask; }
    public Task FilePart(int value) { Calls.Enqueue(value); return value == 1 ? Release.Task : Task.CompletedTask; }
    public void Preview(int value) => Calls.Enqueue(value);
    public void Final(int value) => Calls.Enqueue(value);
    public void Lock(int value) => Calls.Enqueue(value);
    public void Peek(scoped RpcBytes bytes)
    {
        Calls.Enqueue(bytes.Span[0]);
        if (Fail) throw new InvalidOperationException("Borrowed input fault");
    }
    public Task Hold(OwnedBlock block, CancellationToken token)
    {
        Owned = block;
        Entered.TrySetResult();
        return Release.Task;
    }
    public Task<RawBuffer> RoundTrip(RawBuffer first, RawBuffer second)
    {
        var result = new RawBuffer(first.Length + second.Length);
        first.Span.CopyTo(result.Span);
        second.Span.CopyTo(result.Span[first.Length..]);
        return Task.FromResult(result);
    }
}
