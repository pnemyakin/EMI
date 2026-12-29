using System.Diagnostics;
using System.Globalization;
using EMI;
using EMI.Handshake;
using EMI.MyException;
using Probe.Contracts;

CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("tr-TR");
long start = Stopwatch.GetTimestamp();
var config = ProbeOptions.Build();
double init = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
await using var client = new Client(ProbeOptions.Transport(args[0]), config);
ProbeOptions.LogContractMismatch(client.Logger);
using var timeout = new CancellationTokenSource(45000);
bool mismatch = args.Length > 2 && args[2] == "mismatch";
try
{
    if (!await client.Connect($"127.0.0.1#{args[1]}", timeout.Token)) throw new IOException("Cannot connect");
    if (mismatch) throw new InvalidDataException("Expected different contracts");
}
catch (EMIHandshakeException ex) when (mismatch && ex.Reason == HandshakeRejectReason.ContractMismatch)
{
    Console.WriteLine("REJECT ContractMismatch");
    return;
}
var proxy = IMovementRpc.Remote(client);
start = Stopwatch.GetTimestamp();
proxy.Move(0, 1, 2, 3);
while (await proxy.Count(timeout.Token) < 1) timeout.Token.ThrowIfCancellationRequested();
double first = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
if (IMovementRpc.Description().Methods.Single(m => m.Signature.StartsWith("Move(", StringComparison.Ordinal)).FixedSize != 16)
    throw new InvalidDataException();
var reply = await proxy.Echo(new Player { Name = "Лёд", Slots = [10, 11], Health = 72 });
if (reply.Name != "Лёд" || reply.Slots![1] != 11 || reply.Health != 72) throw new InvalidDataException();
#if LOBBY
var invite = await Probe.Lobby.ILobbyRpc.Remote(client).Join(
    new() { Name = "Учётная запись", Profile = new() { Icon = new(97), Division = new(Probe.Lobby.Rank.Silver) } }, timeout.Token);
if (invite.Name != "Учётная запись" || invite.Profile.Icon.Code != 97 ||
    invite.Profile.Division.Rank != Probe.Lobby.Rank.Silver)
    throw new InvalidDataException("Lobby codec mismatch");
#endif
int calls = args.Length < 3 ? 1000 : int.Parse(args[2]);
start = Stopwatch.GetTimestamp();
long allocated = GC.GetTotalAllocatedBytes(true);
for (int i = 0; i < calls; i++)
{
    proxy.Move(i, 1, 2, 3);
    if (i % 512 == 511)
        while (await proxy.Count(timeout.Token) < i + 2) timeout.Token.ThrowIfCancellationRequested();
}
int received;
do { received = await proxy.Count(timeout.Token); } while (received < calls + 1);
if (received != calls + 1) throw new InvalidDataException("Duplicate");
double elapsed = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
long memory = GC.GetTotalAllocatedBytes(true) - allocated;
Console.WriteLine(FormattableString.Invariant(
    $"PASS {args[0]} {config.Hash} {calls}x16 init={init:F3}ms first+confirmation={first:F3}ms series={elapsed:F3}ms clientBytes={memory}"));
await client.CloseAsync(DisconnectCode.Normal, "Готово");
