using System.Diagnostics;
using System.Globalization;
using EMI;
using EMI.Network;
#if EMI_71
using EMI.Network.NetTCPV3;
using EMI.NetUDPv2;
using EMI.SyncInterface;
#else
using EMI.Batching;
using EMI.Generated;
using EMI.NetTCP;
using EMI.NetUDP;
#endif

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
string transport = args.ElementAtOrDefault(0) ?? "tcp";
string batching = args.ElementAtOrDefault(1) ?? "off";
int port = int.Parse(args.ElementAtOrDefault(2) ?? "42516");
int calls = int.Parse(args.ElementAtOrDefault(3) ?? "50000");
int window = int.Parse(args.ElementAtOrDefault(4) ?? "256");
if (calls < 1 || window < 1) throw new ArgumentOutOfRangeException();
const int warmup = 4096;
using var timeout = new CancellationTokenSource(90000);
using var process = Process.GetCurrentProcess();
string endpoint = $"127.0.0.1#{port}";
var receiver = new Receiver(checked(1 + warmup + calls));

long initBytes = GC.GetTotalAllocatedBytes(true);
long start = Stopwatch.GetTimestamp();
#if EMI_71
const string version = "7.1";
if (batching != "off") throw new ArgumentException("EMI 7.1 comparison uses direct sends");
INetworkService service = transport switch
{
    "tcp" => NetTCPV3Service.Service, "udp" => NetUDPv2Service.Service, _ => throw new ArgumentException()
};
var contract = new SyncInterface<IMovement>("Movement");
var server = new Server(service);
var client = new Client(service);
#else
const string version = "8.0";
INetworkService service = transport switch
{
    "tcp" => NetTCPService.Service, "udp" => NetUDPService.Service, _ => throw new ArgumentException()
};
var configuration = new NetworkConfigurationBuilder().AddModule(MoveBenchContracts.Instance).Build();
var options = new NetworkOptions
{
    Batching = batching switch
    {
        "off" => null, "manual" => new RpcBatching(), "timer" => new RpcBatching(1200, TimeSpan.FromMilliseconds(4)),
        _ => throw new ArgumentException("Expected off, manual or timer")
    }
};
await using var server = new Server(service, configuration, options);
await using var client = new Client(service, configuration, options);
#endif
server.Start(endpoint);
var accepted = server.Accept();
if (!await client.Connect(endpoint, timeout.Token)) throw new IOException("Could not connect");
var peer = await accepted.WaitAsync(timeout.Token);
#if EMI_71
contract.RegisterClass(server, receiver);
var proxy = contract.NewIndicator(client);
#else
using var binding = IMovementRpc.Bind(peer, receiver);
var proxy = IMovementRpc.Remote(client);
#endif
double initMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
initBytes = GC.GetTotalAllocatedBytes(true) - initBytes;

// One process and one monotonic clock. The endpoint signals after the last handler in a window.
// No extra polling RPCs, sleeps or synchronous acknowledgements on the wire.
async Task Run(int first, int length)
{
    for (int i = first; i < first + length;)
    {
        int end = Math.Min(first + length, i + window);
        var ready = receiver.Arm(end - i);
        for (; i < end; i++)
        {
            receiver.Sent[i] = Stopwatch.GetTimestamp();
            proxy.Move(i, 1, 2, 3);
        }
#if !EMI_71
        if (batching == "manual") client.Flush();
#endif
        await ready.WaitAsync(timeout.Token);
    }
}

long firstBytes = GC.GetTotalAllocatedBytes(true);
start = Stopwatch.GetTimestamp();
await Run(0, 1);
double firstMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
firstBytes = GC.GetTotalAllocatedBytes(true) - firstBytes;
await Run(1, warmup);
#if EMI_PROFILE && !EMI_71
using var trace = NetworkProfiler.Start();
#endif
var cpu = process.TotalProcessorTime;
long allocated = GC.GetTotalAllocatedBytes(true);
start = Stopwatch.GetTimestamp();
await Run(warmup + 1, calls);
double seriesMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
allocated = GC.GetTotalAllocatedBytes(true) - allocated;
cpu = process.TotalProcessorTime - cpu;
long? writes = null, wire = null, repeats = null;
#if EMI_PROFILE && !EMI_71
var traffic = trace.Stop().Connections.Single(c => c.ClientId == client.Id);
writes = traffic.Writes;
wire = traffic.WireBytes;
repeats = traffic.Retransmissions;
#endif
#if EMI_71
client.Disconnect("done");
server.Stop();
#else
await client.CloseAsync(DisconnectCode.Normal);
#endif
if (receiver.Invalid || receiver.Received.Any(x => x == 0)) throw new InvalidDataException("Invalid or duplicate Move");
var samples = receiver.Received.Select((t, i) => Stopwatch.GetElapsedTime(receiver.Sent[i], t).TotalMilliseconds)
    .Skip(1 + warmup).Order().ToArray();
double P(double p) => samples[(int)Math.Ceiling(samples.Length * p) - 1];
Console.WriteLine($"{version},{transport},{batching},{calls},{window},{initMs:F4},{initBytes},{firstMs:F4},{firstBytes},{seriesMs:F4},{allocated},{cpu.TotalMilliseconds:F3},{P(.5):F4},{P(.95):F4},{P(.99):F4},{writes},{wire},{repeats}");

#if !EMI_71
[RpcContract]
#endif
public interface IMovement
{
#if EMI_71
    [RCTypeOption(RCType.Guaranteed)]
#endif
    void Move(int id, float x, float y, float z);
}

public sealed class Receiver(int count) : IMovement
{
    public readonly long[] Sent = new long[count];
    public readonly long[] Received = new long[count];
    private int _remaining;
    private TaskCompletionSource _completion = null!;
    public volatile bool Invalid;

    public Task Arm(int n)
    {
        _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref _remaining, n);
        return _completion.Task;
    }

    public void Move(int id, float x, float y, float z)
    {
        var now = Stopwatch.GetTimestamp();
        if ((uint)id >= Received.Length || Interlocked.Exchange(ref Received[id], now) != 0 ||
            x != 1 || y != 2 || z != 3 || Sent[id] == 0) Invalid = true;
        if (Interlocked.Decrement(ref _remaining) == 0) _completion.SetResult();
    }
}
