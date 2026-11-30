using System.Buffers.Binary;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using EMI;
using EMI.NetStream;
using EMI.NetUDPv2;

if (args.Length is < 7 or > 8)
{
    Console.Error.WriteLine("Usage: NetStreamProbe <serverPort> <downMbit> <upMbit> <addedRttMs> <downLossPercent> <upLossPercent> <fileMiB> [queueKiB]");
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
int queueKiB = args.Length == 8 ? int.Parse(args[7], culture) : 0;
if (port is < 1 or > 65535 || fileMiB is < 1 or > 256 || queueKiB < 0 ||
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
var server = new Server(NetUDPv2Service.Service);
var client = new Client(NetUDPv2Service.Service);
server.Start($"127.0.0.1#{port}");
using var front = OpenSocket();
using var back = OpenSocket();
IPEndPoint? clientEnd = null;
var upload = new Link(upMbit, addedRttMs / 2, upLossPercent, queueKiB, 991);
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
    var timer = Stopwatch.StartNew();
    bool found = await FileDownloader.Download(client, 0, "payload", destination,
        cancellationToken: timeout.Token).WaitAsync(timeout.Token);
    timer.Stop();
    if (!found || destination.Length != file.Length ||
        !file.AsSpan().SequenceEqual(destination.GetBuffer().AsSpan(0, file.Length)))
        throw new IOException("Incomplete or corrupt transfer");
    Console.WriteLine(FormattableString.Invariant(
        $"MiB={fileMiB} seconds={timer.Elapsed.TotalSeconds:F3} Mbit/s={8e-6 * file.Length / timer.Elapsed.TotalSeconds:F2} downDropped={download.Dropped} upDropped={upload.Dropped} downQueueDrops={download.QueueDrops} upQueueDrops={upload.QueueDrops} repeatFragments={download.RepeatFragments}"));
    return 0;
}
finally
{
    timeout.Cancel();
    if (client.IsConnect) client.Disconnect();
    server.Stop();
    try { await relay; } catch (OperationCanceledException) when (timeout.IsCancellationRequested) { }
}

static UdpClient OpenSocket() => new(new IPEndPoint(IPAddress.Loopback, 0))
{
    Client = { ReceiveBufferSize = 8 * 1024 * 1024, SendBufferSize = 8 * 1024 * 1024 }
};

// Receive independently from delivery so all datagrams in flight share the propagation delay.
sealed class Link(double mbit, double delayMs, double lossPercent, int queueKiB, int seed)
{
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
                if (packet.Buffer.Length >= 13 && packet.Buffer[0] == 4 &&
                    !seen.Add(BinaryPrimitives.ReadUInt32LittleEndian(packet.Buffer.AsSpan(1))))
                    Interlocked.Increment(ref RepeatFragments);
                long now = Stopwatch.GetTimestamp();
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
