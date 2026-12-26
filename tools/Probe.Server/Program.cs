using EMI;
using EMI.Handshake;
using EMI.MyException;
using Probe.Contracts;

var config = ProbeOptions.Build();
await using var server = new Server(ProbeOptions.Transport(args[0]), config);
ProbeOptions.LogContractMismatch(server.Logger);
using var binding = IMovementRpc.Share(server, new Movement());
#if LOBBY
using var lobby = Probe.Lobby.ILobbyRpc.Share(server, new Lobby());
#endif
bool mismatch = args.Length > 2 && args[2] == "mismatch";
var failed = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
server.AdmissionFailed += (_, error) =>
{
    if (!mismatch) Console.Error.WriteLine(error);
    failed.TrySetResult(error);
};
server.Start($"127.0.0.1#{args[1]}");
Console.WriteLine($"READY {config.Hash} {config.MethodCount}");
using var timeout = new CancellationTokenSource(60000);
if (mismatch)
{
    var error = await failed.Task.WaitAsync(timeout.Token);
    if (error is not EMIHandshakeException { Reason: HandshakeRejectReason.ContractMismatch } || server.Clients.Count != 0)
        throw new InvalidDataException("Expected rejection before activation", error);
    Console.WriteLine("REJECT ContractMismatch");
    return;
}
var peer = await server.Accept(timeout.Token);
await peer.Completion.WaitAsync(timeout.Token);
Console.WriteLine($"CLOSED {peer.DisconnectReason?.Code}");

internal sealed class Movement : IMovement
{
    private int _count;
    public void Move(int id, float x, float y, float z)
    {
        if (x != 1 || y != 2 || z != 3 || id < 0) throw new InvalidDataException();
        Interlocked.Increment(ref _count);
    }
    public Task<int> Count() => Task.FromResult(Volatile.Read(ref _count));
    public Task<Player> Echo(Player value) => Task.FromResult(value);
}

#if LOBBY
internal sealed class Lobby : Probe.Lobby.ILobby
{
    public Task<Probe.Lobby.Invite> Join(Probe.Lobby.Invite request) => Task.FromResult(request);
}
#endif
