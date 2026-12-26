using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using EMI;
using EMI.Batching;
using EMI.Generated;
using EMI.NetStream;
using EMI.NetTCP;
using EMI.NetUDP;
using EMI.Network;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
if (args.FirstOrDefault() == "ownership")
{
    await Ownership.Run(args.Length > 1 ? int.Parse(args[1]) : 65472, args.Length > 2 ? int.Parse(args[2]) : 512);
    return;
}
int mib = args.Length > 0 ? int.Parse(args[0]) : 2049;
int limit = args.Length > 1 ? int.Parse(args[1]) : 65536;
string mode = args.Length > 2 ? args[2] : "off";
string protocol = args.Length > 3 ? args[3] : "local";
int window = args.Length > 4 ? int.Parse(args[4]) : 2;
int port = args.Length > 5 ? int.Parse(args[5]) : 42420;
string channels = args.Length > 6 ? args[6] : "download";
if (channels is not ("download" or "independent" or "shared"))
    throw new ArgumentException("Expected download, independent or shared");
long total = checked(((long)mib << 20) + 37);
using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(15));
var token = timeout.Token;
var local = new LocalTransport();
INetworkService service = protocol switch
{
    "tcp" => NetTCPService.Service, "udp" => NetUDPService.Service,
    "local" => local.Service, _ => throw new ArgumentException("Expected local, tcp or udp")
};
var configuration = new NetworkConfigurationBuilder().AddModule(StreamContracts.Instance)
    .AddModule(TransferBenchContracts.Instance).Build();
var options = new NetworkOptions
{
    PingMode = PingMode.Off, MaxPacketAcceptSize = limit, MaxPacketSendSize = limit,
    Limits = new() { BufferedBytes = Math.Max(16L << 20, 32L * limit) },
    Batching = mode switch
    {
        "manual" => new RpcBatching(), "timer" => new RpcBatching(1200, TimeSpan.FromMilliseconds(8)),
        "off" => null, _ => throw new ArgumentException("Expected off, manual or timer")
    }
};
await using var server = new Server(service, configuration, options);
string address = $"127.0.0.1#{port}";
server.Start(address);
await using var client = new Client(service, configuration, options);
if (!await client.Connect(address, token)) throw new IOException("Could not establish benchmark connection");
var peer = await server.Accept(token).WaitAsync(TimeSpan.FromSeconds(15), token);
var receiver = new Game();
using var registration = IGameRpc.Bind(client, receiver);
var game = IGameRpc.Remote(peer);
using var files = new FilesHost(peer, 1, _ => new PatternStream(total, true));
using var destination = new PatternStream(total, false);
Task<long> Shot(long sent) => channels == "shared" ? game.SharedShot(sent, token) : game.Shot(sent, token);
await Shot(0);
var pattern = PatternStream.Pattern;
using var writer = channels == "download" ? null : NetStreamHost.Create(client, destination);
await using var stream = writer == null ? null : await NetStreamRemote.Open(peer, writer.ID, token);
using var source = new PatternStream(total, true);
var block = writer == null ? [] : new byte[Math.Min(4 << 20, limit - 64)];
if (writer != null && window != 1) throw new ArgumentException("Positional writes use one block per iteration");
var shots = new List<double>();
var replies = new List<double>();
long peak = 0;
int moves = 0;
local.Reset();
#if EMI_PROFILE
using var trace = NetworkProfiler.Start();
#endif
using var process = Process.GetCurrentProcess();
var cpu = process.TotalProcessorTime;
var allocated = GC.GetTotalAllocatedBytes(true);
var stopwatch = Stopwatch.StartNew();
async Task Play()
{
    for (int i = 0; i < 20; ++i) game.Move(++moves, Stopwatch.GetTimestamp());
    long sent = Stopwatch.GetTimestamp();
    long start = await Shot(sent);
    shots.Add(Stopwatch.GetElapsedTime(sent, start).TotalMilliseconds);
    replies.Add(Stopwatch.GetElapsedTime(sent).TotalMilliseconds);
    if (mode == "manual") peer.Flush();
}

if (stream == null)
{
    var file = FileDownloader.Download(client, files.Address, "pattern", destination, _ =>
    {
        peak = Math.Max(peak, peer.BufferedBytes + client.BufferedBytes);
    }, cancellationToken: token, window: window);
    while (!file.IsCompleted)
    {
        await Play();
        await Task.Delay(2, token);
    }
    if (!await file) throw new IOException("Download failed");
}
else
{
    // NetStream writes and the shot travel in the same direction. Issue the shot while
    // the big request is in flight, once per block in either ordering configuration.
    while (source.Position < total)
    {
        int n = await source.ReadAsync(block, token);
        var writing = stream.WriteAsync(block.AsMemory(0, n), token);
        peak = Math.Max(peak, peer.BufferedBytes + client.BufferedBytes);
        await Play();
        await writing;
    }
}
if (destination.Position != total) throw new InvalidDataException("Short file");
stopwatch.Stop();
peer.Flush();
while (receiver.Moves.Count < moves || files.OpenStreams > 0) await Task.Delay(2, token);
if (receiver.Moves.Count != moves || shots.Count == 0) throw new InvalidDataException("Missing game commands");
var elapsedCpu = process.TotalProcessorTime - cpu;
var allocation = GC.GetTotalAllocatedBytes(true) - allocated;
long? writes = null, wire = null, batches = null, retransmissions = null;
#if EMI_PROFILE
var snapshot = trace.Stop();
var traffic = snapshot.Connections.Single(c => c.ClientId == peer.Id);
writes = traffic.Writes;
wire = traffic.WireBytes;
batches = traffic.BatchedCalls;
retransmissions = traffic.Retransmissions;
#endif
if (protocol == "local") { writes = local.Sends; wire = local.Bytes; }
Console.WriteLine($"verified={total} transport={protocol} channels={channels} mode={mode} window={window} limit={limit} seconds={stopwatch.Elapsed.TotalSeconds:F4} Mbit/s={total * 8e-6 / stopwatch.Elapsed.TotalSeconds:F2} cpuMs={elapsedCpu.TotalMilliseconds:F2} allocated={allocation} peakHeld={peak} shots={shots.Count} moves={moves} sends={writes} wire={wire} batched={batches} repeats={retransmissions}");
Console.WriteLine($"ms p50/p95/p99 shotStart={Percentiles(shots)} shotReply={Percentiles(replies)} moveStart={Percentiles(receiver.Moves)}");

static string Percentiles(IEnumerable<double> observations)
{
    double[] samples = observations.Order().ToArray();
    double Measure(double p) => samples[(int)Math.Ceiling(p * samples.Length) - 1];
    return $"{Measure(.50):F3}/{Measure(.95):F3}/{Measure(.99):F3}";
}

[RpcContract]
public interface IGame
{
    [Ordered(1), Urgent] Task<long> Shot(long timestamp);
    [Ordered(254), Urgent] Task<long> SharedShot(long timestamp);
    void Move(int id, long timestamp);
}

public sealed class Game : IGame
{
    public readonly ConcurrentQueue<double> Moves = [];
    public Task<long> Shot(long timestamp) => Task.FromResult(Stopwatch.GetTimestamp());
    public Task<long> SharedShot(long timestamp) => Shot(timestamp);
    public void Move(int id, long timestamp) => Moves.Enqueue(Stopwatch.GetElapsedTime(timestamp).TotalMilliseconds);
}

sealed class PatternStream(long length, bool source) : Stream
{
    public static readonly byte[] Pattern = MakePattern();
    private static byte[] MakePattern()
    {
        var bytes = new byte[1048583];
        new Random(11).NextBytes(bytes);
        return bytes;
    }
    public override bool CanRead => source;
    public override bool CanSeek => true;
    public override bool CanWrite => !source;
    public override long Length => length;
    public override long Position { get; set; }
    public override long Seek(long offset, SeekOrigin origin) => Position = origin switch
    {
        SeekOrigin.Begin => offset, SeekOrigin.Current => Position + offset, _ => Length + offset
    };
    public override int Read(byte[] buffer, int offset, int count) => Fill(buffer.AsSpan(offset, count));
    public override ValueTask<int> ReadAsync(Memory<byte> target, CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        return ValueTask.FromResult(Fill(target.Span));
    }
    private int Fill(Span<byte> dest)
    {
        int n = (int)Math.Min(dest.Length, Length - Position);
        for (int i = 0; i < n;)
        {
            int offset = (int)(Position % Pattern.Length), count = Math.Min(Pattern.Length - offset, n - i);
            Pattern.AsSpan(offset, count).CopyTo(dest[i..]);
            Position += count;
            i += count;
        }
        return n;
    }

    public override void Write(byte[] buffer, int offset, int count) => Check(buffer.AsSpan(offset, count));
    public override ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        Check(data.Span);
        return default;
    }
    private void Check(ReadOnlySpan<byte> data)
    {
        while (!data.IsEmpty)
        {
            int offset = (int)(Position % Pattern.Length), count = Math.Min(Pattern.Length - offset, data.Length);
            if (!data[..count].SequenceEqual(Pattern.AsSpan(offset, count)))
                throw new InvalidDataException($"Corrupt file at {Position}");
            Position += count;
            data = data[count..];
        }
    }
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Flush() { }
}

sealed class LocalTransport : IDisposable
{
    internal long Sends, Bytes;
    public void Reset() => Sends = Bytes = 0;
    internal ExternalTransport Service { get; }
    private Action<IMessageLink>? _listen;
    public LocalTransport()
    {
        Service = new((_, _) =>
        {
            var a = new Link(null);
            var b = new Link(this);
            a.Other = b;
            b.Other = a;
            _listen!(b);
            return ValueTask.FromResult<IMessageLink>(a);
        }, (_, listen) => { _listen = listen; return this; });
    }
    public void Dispose() => _listen = null;
    private sealed class Link(LocalTransport? counters) : IMessageLink
    {
        internal Link Other = null!;
        private Action<ReadOnlyMemory<byte>>? _receive;
        public string Identity => "local";
        public bool Reliable => true;
        public int MaxMessage => int.MaxValue;
        public ValueTask SendAsync(ReadOnlyMemory<byte> packet, bool reliable, CancellationToken token)
        {
            if (counters != null)
            {
                Interlocked.Increment(ref counters.Sends);
                Interlocked.Add(ref counters.Bytes, packet.Length);
            }
            Other._receive!(packet);
            return default;
        }
        public void Start(Action<ReadOnlyMemory<byte>> receive, Action<string> disconnected) => _receive = receive;
        public void Dispose() { }
    }
}
