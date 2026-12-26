using System.Diagnostics;
using System.Globalization;
using EMI;
using EMI.NetUDP;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
var mode = Enum.Parse<PingMode>(args.ElementAtOrDefault(0) ?? "Off");
int duration = int.Parse(args.ElementAtOrDefault(1) ?? "125");
int connections = int.Parse(args.ElementAtOrDefault(2) ?? "1");
int port = int.Parse(args.ElementAtOrDefault(3) ?? "47701");
var options = new NetworkOptions
{
    PingPollingInterval = TimeSpan.FromMilliseconds(250),
    PingTimeout = TimeSpan.FromSeconds(2),
    PingMode = mode
};
string address = $"127.0.0.1#{port}";
var service = new NetUDPService { Datagrams = new(DatagramMode.Manual) };
await using var server = new Server(service, NetworkConfiguration.Empty, options);
server.Start(address);
var clients = new List<Client>();
using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(duration + 60));
for (int i = 0; i < connections; ++i)
{
    var user = new Client(service, NetworkConfiguration.Empty, options);
    if (!await user.Connect(address, timeout.Token)) throw new IOException("Handshake failed");
    await server.Accept(timeout.Token);
    clients.Add(user);
}

await Task.Delay(1500, timeout.Token); // Drain the handshake and warm up TimeSync.
using var process = Process.GetCurrentProcess();
#if EMI_PROFILE
using var trace = NetworkProfiler.Start();
#endif
var cpu = process.TotalProcessorTime;
var allocated = GC.GetTotalAllocatedBytes(true);
await Task.Delay(TimeSpan.FromSeconds(duration), timeout.Token);
allocated = GC.GetTotalAllocatedBytes(true) - allocated;
cpu = process.TotalProcessorTime - cpu;
long? frames = null, writes = null, wire = null;
#if EMI_PROFILE
var traffic = trace.Stop().Connections;
frames = traffic.Sum(c => c.Frames);
writes = traffic.Sum(c => c.Writes);
wire = traffic.Sum(c => c.WireBytes);
if (mode == PingMode.Off && (wire != 0 || frames != 0 || writes != 0)) throw new InvalidDataException("Idle traffic");
#endif
var all = server.Clients.Concat(clients).ToArray();
if (all.Length != 2 * connections || all.Any(c => !c.IsConnect || c.Clock.Mode != mode ||
    c.Clock.RoundTrip.HasValue != (mode != PingMode.Off) || c.Clock.Ready != (mode == PingMode.TimeSync)))
    throw new InvalidDataException("Unexpected health or time estimate");
var received = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
server.Clients[0].PacketReceived += p => received.TrySetResult(p.Span[0]);
await clients[0].SendPacketAsync(new byte[]{ 77 }, token: timeout.Token);
if (await received.Task.WaitAsync(timeout.Token) != 77) throw new InvalidDataException("Data after pause");
Console.WriteLine($"PASS {mode} users={connections} seconds={duration} cpuMs={cpu.TotalMilliseconds:F3} allocated={allocated} frames={frames} writes={writes} wire={wire}");
await Task.WhenAll(clients.Select(c => c.CloseAsync()));
