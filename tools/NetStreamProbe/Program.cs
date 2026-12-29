using System.Buffers.Binary;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using EMI;
using EMI.NetStream;
using EMI.NetUDP;

if (args.FirstOrDefault() is "host" or "get") return await Direct.Run(args);

if (args.Length is < 7 or > 12 || args.Length >= 9 && args[8] is not ("play" or "idle"))
{
    Console.Error.WriteLine("Usage: NetStreamProbe <serverPort> <downMbit> <upMbit> <addedRttMs> <downLossPercent> <upLossPercent> <fileMiB> [queueKiB] [play|idle] [chunkKiB] [window] [uploadQueueKiB]");
    return 2;
}

var culture = CultureInfo.InvariantCulture;
int port = int.Parse(args[0], culture);
double downMbit = double.Parse(args[1], culture);
double upMbit = double.Parse(args[2], culture);
double addedRttMs = double.Parse(args[3], culture);
double downLossPercent = double.Parse(args[4], culture);
double upLossPercent = double.Parse(args[5], culture);
int fileMiB = int.Parse(args[6], culture);
int queueKiB = args.Length >= 8 ? int.Parse(args[7], culture) : 0;
int uploadQueueKiB = args.Length >= 12 ? int.Parse(args[11], culture) : queueKiB;
if (uploadQueueKiB < 0 || port is < 1 or > 65535 || fileMiB is < 1 or > 256 || queueKiB < 0 ||
    !double.IsFinite(downMbit) || downMbit <= 0 || !double.IsFinite(upMbit) || upMbit <= 0 ||
    !double.IsFinite(addedRttMs) || addedRttMs < 0 || !(downLossPercent is >= 0 and <= 100) ||
    !(upLossPercent is >= 0 and <= 100))
    throw new ArgumentOutOfRangeException(nameof(args));

var file = new byte[fileMiB * 1024 * 1024];
new Random(12345).NextBytes(file);
using var destination = new MemoryStream(file.Length);
// Allow large files to finish even when useful throughput drops below 1 Mbit/s.
var deadline = TimeSpan.FromMinutes(2) + TimeSpan.FromSeconds(file.Length * 8.0 / 500_000);
using var timeout = new CancellationTokenSource(deadline);
var serverEnd = new IPEndPoint(IPAddress.Loopback, port);
bool play = args.Length >= 9 && args[8] == "play";
int chunkSize = args.Length >= 10 ? checked(int.Parse(args[9], culture) * 1024) : StreamContracts.MaxBlock;
int window = args.Length >= 11 ? int.Parse(args[10], culture) : 2;
var builder = new NetworkConfigurationBuilder().AddModule(StreamContracts.Instance);
if (play) builder.AddModule(EMI.Generated.NetStreamProbeContracts.Instance);
var config = builder.Build();
var server = new Server(NetUDPService.Service, config);
var client = new Client(NetUDPService.Service, config);
server.Start($"127.0.0.1#{port}");
using var front = OpenSocket();
using var back = OpenSocket();
IPEndPoint? clientEnd = null;
var upload = new Link(upMbit, addedRttMs / 2, upLossPercent, uploadQueueKiB, 991);
var download = new Link(downMbit, addedRttMs / 2, downLossPercent, queueKiB, 332);
var relay = Task.WhenAll(
    upload.Forward(front, back, sender => { Volatile.Write(ref clientEnd, sender); return serverEnd; }, timeout.Token),
    download.Forward(back, front, _ => Volatile.Read(ref clientEnd)!, timeout.Token));
try
{
    var accept = server.Accept();
    int proxyPort = ((IPEndPoint)front.Client.LocalEndPoint!).Port;
    if (!await client.Connect($"127.0.0.1#{proxyPort}", timeout.Token))
        throw new IOException("Client connection failed");
    var peer = await accept.WaitAsync(timeout.Token);
    using var host = new FilesHost(peer, 0, _ => new MemoryStream(file, writable: false));
    using var handler = play ? ILatencyRpc.Bind(client, new Latency()) : null;
    var game = play ? ILatencyRpc.Remote(peer) : null;
    var starts = new List<double>();
    var replies = new List<double>();
    if (game != null) await game.Shot(timeout.Token);
    double first = 0, maxGap = 0, previous = 0;
    using var process = Process.GetCurrentProcess();
    var startCpu = process.TotalProcessorTime;
    string diagnostic = "";
#if EMI_PROFILE
    using var profile = NetworkProfiler.Start();
    var rtt = new List<double>();
#endif
    var timer = Stopwatch.StartNew();
    var transfer = FileDownloader.Download(client, RpcAddress.Default, "payload", destination, _ =>
    {
        double now = timer.Elapsed.TotalMilliseconds;
        if (previous == 0) first = now;
        else maxGap = Math.Max(maxGap, now - previous);
        previous = now;
#if EMI_PROFILE
        if (profile.Snapshot().Connections.FirstOrDefault(c => c.ClientId == peer.Id)?.Datagram?.RttMs is { } sample)
            rtt.Add(sample);
#endif
    }, chunkSize, timeout.Token, window).WaitAsync(timeout.Token);
    async Task Interleave()
    {
        while (!transfer.IsCompleted && game != null)
        {
            long start = Stopwatch.GetTimestamp();
            long entered = await game.Shot(timeout.Token);
            starts.Add(Stopwatch.GetElapsedTime(start, entered).TotalMilliseconds);
            replies.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
            await Task.WhenAny(transfer, Task.Delay(10, timeout.Token));
        }
    }
    var concurrent = Interleave();
    bool found = await transfer;
    timer.Stop();
    await concurrent;
    double cpu = (process.TotalProcessorTime - startCpu).TotalMilliseconds;
#if EMI_PROFILE
    var metrics = profile.Stop();
    var sent = metrics.Connections.Single(c => c.ClientId == peer.Id).Datagram!;
    var received = metrics.Connections.Single(c => c.ClientId == client.Id).Datagram!;
    diagnostic = FormattableString.Invariant(
        $" rto={sent.TimerRetries} feedback={sent.FeedbackRetries} duplicates={received.DuplicatePackets} acks={received.Acks} rttMeanMs={(rtt.Count == 0 ? null : (double?)rtt.Average()):F2} rttMaxMs={(rtt.Count == 0 ? null : (double?)rtt.Max()):F2}") + download.Timing;
#endif
    if (play)
    {
        static string P(List<double> data)
        {
            if (data.Count == 0) return "n/a";
            data.Sort();
            double Value(double p) => data[(int)Math.Ceiling(p * data.Count) - 1];
            return FormattableString.Invariant($"{Value(.5):F2}/{Value(.95):F2}/{Value(.99):F2}");
        }
        diagnostic += $" shots={starts.Count} startMs={P(starts)} replyMs={P(replies)}";
    }
    if (!found || destination.Length != file.Length ||
        !file.AsSpan().SequenceEqual(destination.GetBuffer().AsSpan(0, file.Length)))
        throw new IOException("Incomplete or corrupt transfer");
    Console.WriteLine(FormattableString.Invariant(
        $"MiB={fileMiB} seconds={timer.Elapsed.TotalSeconds:F3} Mbit/s={8e-6 * file.Length / timer.Elapsed.TotalSeconds:F2} downDropped={download.Dropped} upDropped={upload.Dropped} downQueueDrops={download.QueueDrops} upQueueDrops={upload.QueueDrops} repeatFragments={download.RepeatFragments} firstMs={first:F2} maxGapMs={maxGap:F2} processCpuMs={cpu:F1}{diagnostic}"));
    return 0;
}
finally
{
    timeout.Cancel();
    await client.CloseAsync();
    await server.StopAsync();
    try { await relay; } catch (OperationCanceledException) when (timeout.IsCancellationRequested) { }
}

static UdpClient OpenSocket() => new(new IPEndPoint(IPAddress.Loopback, 0))
{
    Client = { ReceiveBufferSize = 8 * 1024 * 1024, SendBufferSize = 8 * 1024 * 1024 }
};

// Receive independently from delivery so all datagrams in flight share the propagation delay.
sealed class Link(double mbit, double delayMs, double lossPercent, int queueKiB, int seed)
{
#if EMI_PROFILE
    public readonly FragmentTiming Timing = new();
#endif
    public int Dropped;
    public int RepeatFragments;
    public int QueueDrops;

    public async Task Forward(UdpClient source, UdpClient output, Func<IPEndPoint, IPEndPoint> target,
        CancellationToken token)
    {
        var queue = Channel.CreateUnbounded<(byte[] data, IPEndPoint end, long due)>(
            new UnboundedChannelOptions { SingleReader = true, SingleWriter = true });
        var deliver = Deliver();
        var seen = new HashSet<uint>();
        var random = new Random(seed);
        double queueTicks = queueKiB * 1024.0 * 8 * Stopwatch.Frequency / (mbit * 1e6);
        long freeAt = 0;
        try
        {
            while (!token.IsCancellationRequested)
            {
                var packet = await source.ReceiveAsync(token);
                var end = target(packet.RemoteEndPoint);
                long now = Stopwatch.GetTimestamp();
                if (packet.Buffer.Length >= 19 && packet.Buffer[0] == 4)
                {
                    if (!seen.Add(BinaryPrimitives.ReadUInt32LittleEndian(packet.Buffer.AsSpan(1))))
                        Interlocked.Increment(ref RepeatFragments);
#if EMI_PROFILE
                    else Timing.Record(packet.Buffer, now);
#endif
                }
                long wireTicks = (long)Math.Ceiling((packet.Buffer.Length + 28) * 8.0 * Stopwatch.Frequency / (mbit * 1e6));
                long finish = Math.Max(now, freeAt) + wireTicks;
                if (queueKiB > 0 && finish - now > queueTicks)
                {
                    Interlocked.Increment(ref QueueDrops);
                    continue;
                }
                freeAt = finish;
                if (random.NextDouble() * 100 < lossPercent)
                {
                    Interlocked.Increment(ref Dropped);
                    continue;
                }
                queue.Writer.TryWrite((packet.Buffer, end, freeAt + (long)(delayMs * Stopwatch.Frequency / 1000)));
            }
        }
        finally
        {
            queue.Writer.Complete();
            await deliver;
        }

        async Task Deliver()
        {
            await foreach (var item in queue.Reader.ReadAllAsync(token))
            {
                token.ThrowIfCancellationRequested();
                var remaining = Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), item.due);
                if (remaining.TotalMilliseconds >= 1)
                    await Task.Delay(remaining, token);
                await output.SendAsync(item.data, item.end, token);
            }
        }
    }
}

[RpcContract]
public interface ILatency
{
    [Urgent] Task<long> Shot();
}

sealed class Latency : ILatency
{
    public Task<long> Shot() => Task.FromResult(Stopwatch.GetTimestamp());
}
