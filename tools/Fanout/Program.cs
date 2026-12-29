using System.Diagnostics;
using System.Globalization;
using EMI;
using EMI.Batching;
using EMI.Generated;
using EMI.NetTCP;
using EMI.NetUDP;
using EMI.Network;
using EMI.Timing;
using SP.Benchmarks;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
if (!OperatingSystem.IsWindowsVersionAtLeast(10, 0, 17134))
    throw new PlatformNotSupportedException("Fanout needs the Windows high-resolution timer.");
#if MEASURE_CYCLES
if (args.Length != 10)
#else
if (args.Length != 9)
#endif
    throw new ArgumentException("Expected transport port mode message peers updates hz warmupTicks measuredTicks" +
        " (with MeasureCycles also specify pool or inline)");
string transport = args[0], dispatch = args[2], body = args[3];
string address = "127.0.0.1#" + int.Parse(args[1]);
bool batch = dispatch != "separate";
bool broadcast = dispatch != "each";
bool player = body == "player";
if (dispatch is not ("separate" or "group" or "each") || body is not ("move" or "player"))
    throw new ArgumentException();
int connections = int.Parse(args[4]), updates = int.Parse(args[5]), rate = int.Parse(args[6]);
int warm = int.Parse(args[7]), ticks = int.Parse(args[8]);
if (Math.Min(Math.Min(connections, updates), Math.Min(rate, Math.Min(warm, ticks))) < 1)
    throw new ArgumentOutOfRangeException();
int total = checked((warm + ticks) * updates);
int deliveries = checked(ticks * connections * updates);
INetworkService service = transport switch
{
    "tcp" => NetTCPService.Service, "udp" => NetUDPService.Service, _ => throw new ArgumentException()
};
var config = new NetworkConfigurationBuilder().AddModule(FanoutContracts.Instance).Build();
var options = new NetworkOptions
{
    Batching = batch ? new RpcBatching() : null,
#if MEASURE_CYCLES
    Dispatcher = args[9] switch
    {
        "pool" => ThreadPoolDispatcher.Instance,
        "inline" => InlineDispatcher.Instance,
        _ => throw new ArgumentException("Expected pool or inline")
    },
#endif
    PingMode = PingMode.Off
};
using var timeout = new CancellationTokenSource(90000);
using var ready = new CountdownEvent(connections);
using var all = new CountdownEvent(connections);
using var process = Process.GetCurrentProcess();
await using var server = new Server(service, config, options);
var peers = new Client[connections];
var clients = new List<Client>();
var handlers = new List<Receiver>();
var bindings = new List<RpcBinding>();
var backpack = Enumerable.Range(100, 50).ToArray();
var state = new PlayerData { Health = 100, Name = "Player_One", Inventory = backpack };
long[] starts = new long[warm + ticks], scheduled = new long[warm + ticks], submitted = new long[warm + ticks];
server.Start(address);
try
{
    for (int i = 0; i < connections; ++i)
    {
        var client = new Client(service, config, options);
        clients.Add(client);
        var accepted = server.Accept();
        if (!await client.Connect(address, timeout.Token)) throw new IOException("Connect failed");
        peers[i] = await accepted.WaitAsync(timeout.Token);
        var handler = new Receiver(player, total, warm * updates, updates, backpack, ready, all);
        handlers.Add(handler);
        bindings.Add(IStateRpc.Bind(client, handler));
    }
    var group = IStateRpc.Broadcast(peers);
    var individual = peers.Select(p => IStateRpc.Remote(p)).ToArray();
    void Submit(int tick)
    {
        int first = tick * updates;
        for (int j = 0; j < updates; ++j)
        {
            int id = first + j;
            if (player)
            {
                state.Id = id;
                state.Name = (id & 1) == 0 ? "Player_One" : "Игрок";
                state.Position = new() { X = j, Y = tick, Z = -5 };
                if (broadcast) group.State(state);
                else foreach (var target in individual) target.State(state);
            }
            else if (broadcast) group.Move(id, j, tick, -5);
            else foreach (var target in individual) target.Move(id, j, tick, -5);
        }
        if (batch) foreach (var peer in peers) peer.Flush();
    }
    void Send()
    {
        using var timer = new WindowsDeadline();
        void WaitFor(long target)
        {
            long now;
            while ((now = Stopwatch.GetTimestamp()) < target)
            {
                if (!timer.Arm(Stopwatch.GetElapsedTime(now, target))) throw new IOException("Cannot set waitable timer");
                timer.WaitOne();
            }
        }
        long Series(int first, int count, long start)
        {
            long bytes = 0;
            for (int k = 0; k < count; ++k)
            {
                int i = first + k;
                scheduled[i] = start + (long)k * Stopwatch.Frequency / rate;
                WaitFor(scheduled[i]);
                long before = GC.GetAllocatedBytesForCurrentThread();
                starts[i] = Stopwatch.GetTimestamp();
                Submit(i);
                submitted[i] = Stopwatch.GetTimestamp();
                bytes += GC.GetAllocatedBytesForCurrentThread() - before;
            }
            WaitFor(start + (long)count * Stopwatch.Frequency / rate);
            return bytes;
        }

        Series(0, warm, Stopwatch.GetTimestamp());
        if (!ready.Wait(15000)) throw new TimeoutException("Warmup incomplete");
#if MEASURE_CYCLES
        _ = WinCycles.Read();
#endif
        var cpu = process.TotalProcessorTime;
        long bytes = GC.GetTotalAllocatedBytes(true);
#if MEASURE_CYCLES
        var firstCycles = WinCycles.Read();
#endif
        long origin = Stopwatch.GetTimestamp();
        long sender = Series(warm, ticks, origin);
        if (!all.Wait(15000)) throw new TimeoutException("Traffic incomplete");
        long finish = Stopwatch.GetTimestamp();
#if MEASURE_CYCLES
        var lastCycles = WinCycles.Read();
#endif
        bytes = GC.GetTotalAllocatedBytes(true) - bytes;
        cpu = process.TotalProcessorTime - cpu;

        var times = new double[deliveries];
        var slack = new double[ticks];
        var work = new double[ticks];
        var drain = new double[ticks];
        int offset = 0, misses = 0;
        for (int i = warm; i < starts.Length; ++i)
        {
            long last = 0;
            foreach (var h in handlers)
            {
                for (int j = 0; j < updates; ++j)
                {
                    long end = h.Received[i * updates + j];
                    if (end < starts[i] || end > finish) throw new InvalidDataException("Missing delivery");
                    times[offset++] = Stopwatch.GetElapsedTime(starts[i], end).TotalMilliseconds;
                    last = Math.Max(end, last);
                }
            }
            int q = i - warm;
            slack[q] = Stopwatch.GetElapsedTime(scheduled[i], starts[i]).TotalMilliseconds;
            work[q] = Stopwatch.GetElapsedTime(starts[i], submitted[i]).TotalMilliseconds;
            drain[q] = Stopwatch.GetElapsedTime(starts[i], last).TotalMilliseconds;
            long deadline = origin + (long)(q + 1) * Stopwatch.Frequency / rate;
            if (last > deadline) ++misses;
        }
        if (offset != deliveries || handlers.Any(h => !h.Correct)) throw new InvalidDataException("Wrong data");
        double P99(double[] x)
        {
            Array.Sort(x);
            return x[(int)Math.Ceiling(x.Length * .99) - 1];
        }
        double ms = Stopwatch.GetElapsedTime(origin, finish).TotalMilliseconds;
#if MEASURE_CYCLES
        ulong processCycles = checked(lastCycles.Whole - firstCycles.Whole);
        ulong sendingCycles = checked(lastCycles.Sender - firstCycles.Sender);
        if (sendingCycles == 0 || processCycles < sendingCycles) throw new InvalidDataException("Cycle counters");
        Console.WriteLine("Connections,Updates,Hz,Warmup,Ticks,Calls,Transport,Mode,Message,SeriesMs,CpuMs,AllocatedBytes,SenderBytes,SendMeanMs,SendP99ms,P99ms,TickP99ms,LateStartP99ms,MissedTicks,ProcessCycles,SenderCycles,Dispatcher");
        Console.WriteLine($"{connections},{updates},{rate},{warm},{ticks},{deliveries},{transport},{dispatch},{body},{ms:F4},{cpu.TotalMilliseconds:F3},{bytes},{sender},{work.Average():F4},{P99(work):F4},{P99(times):F4},{P99(drain):F4},{P99(slack):F4},{misses},{processCycles},{sendingCycles},{args[9]}");
#else
        Console.WriteLine("Connections,Updates,Hz,Warmup,Ticks,Calls,Transport,Mode,Message,SeriesMs,CpuMs,AllocatedBytes,SenderBytes,SendMeanMs,SendP99ms,P99ms,TickP99ms,LateStartP99ms,MissedTicks");
        Console.WriteLine($"{connections},{updates},{rate},{warm},{ticks},{deliveries},{transport},{dispatch},{body},{ms:F4},{cpu.TotalMilliseconds:F3},{bytes},{sender},{work.Average():F4},{P99(work):F4},{P99(times):F4},{P99(drain):F4},{P99(slack):F4},{misses}");
#endif
    }

    // Keep pacing independent from the workers receiving the packets.
    await Task.Factory.StartNew(Send, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
    await Task.WhenAll(peers.Select(p => p.CloseAsync(DisconnectCode.Normal)));
    if (handlers.Any(h => !h.Correct)) throw new InvalidDataException("Late duplicate");
}
finally
{
    foreach (var b in bindings) b.Dispose();
    foreach (var c in clients) await c.DisposeAsync();
}

[RpcContract]
public interface IState
{
    void Move(int id, float x, float y, float z);
    void State(PlayerData player);
}

sealed class Receiver(bool player, int total, int warm, int updates, int[] inventory,
    CountdownEvent ready, CountdownEvent all) : IState
{
    internal readonly long[] Received = new long[total];
    private int _count;
    private volatile bool _invalid;
    internal bool Correct => !_invalid && Volatile.Read(ref _count) == total && !Received.Contains(0L);
    public void Move(int id, float x, float y, float z) => Done(id,
        !player && x == id % updates && y == id / updates && z == -5);
    public void State(PlayerData data) => Done(data.Id, player && data.Health == 100 &&
        data.Position.X == data.Id % updates && data.Position.Y == data.Id / updates && data.Position.Z == -5 &&
        data.Name == ((data.Id & 1) == 0 ? "Player_One" : "Игрок") && data.Inventory.AsSpan().SequenceEqual(inventory));

    private void Done(int id, bool valid)
    {
        long now = Stopwatch.GetTimestamp();
        if (!valid || (uint)id >= Received.Length || Interlocked.CompareExchange(ref Received[id], now, 0) != 0)
            _invalid = true;
        int n = Interlocked.Increment(ref _count);
        if (n == warm) ready.Signal();
        if (n == total) all.Signal();
    }
}
