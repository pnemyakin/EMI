using System.Diagnostics;
using System.Globalization;
using System.Text;
using EMI;
using EMI.Batching;
using EMI.Generated;
using EMI.Network;
using SP.Benchmarks;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
bool batch = args.Length == 0 || args[0] == "batch";
if (!batch && args[0] != "direct") throw new ArgumentException("Expected batch or direct");
int count = batch ? 2048 : 256;
int repetitions = batch ? 48 : 128;
var config = new NetworkConfigurationBuilder().AddModule(SendBenchContracts.Instance).Build();
var options = new NetworkOptions
{
    PingMode = PingMode.Off, Batching = batch ? new RpcBatching(1 << 19) : null,
    Limits = new() { ParallelSends = 1 }
};
using var loop = new Loop();
await using var server = new Server(loop.Service, config, options);
await using var client = new Client(loop.Service, config, options);
server.Start("inproc");
if (!await client.Connect("local")) throw new IOException("Handshake failed");
await server.Accept().WaitAsync(TimeSpan.FromSeconds(5));
var proxy = IMovementRpc.Remote(client);
var contract = IMovementRpc.Description();
var target = RpcTarget.Single(client, contract);
var player = new PlayerData
{
    Health = 100, Name = "Player_One", Inventory = Enumerable.Range(100, 50).ToArray(),
    Position = new() { X = 10, Z = -5 }
};

Console.WriteLine("Mode,Case,BodyBytes,Calls,ns,AllocatedBytes");
int ordinal = Enumerable.Range(0, contract.Methods.Count).Single(i => contract.Methods[i].Signature.StartsWith("Move("));
if (batch) Measure("Rent", 16, n =>
{
    for (int i = 0; i < n; ++i)
    {
        using var buffer = target.Rent(ordinal, 16);
        buffer.Span[0] = (byte)i;
    }
});
Measure("Move", 16, n =>
{
    for (int i = 0; i < n; ++i) proxy.Move(i, 1, 2, 3);
}, (w, id) => { w.Write(id); w.Write(1f); w.Write(2f); w.Write(3f); });
Measure("MoveFast", 16, n =>
{
    for (int i = 0; i < n; ++i) proxy.MoveFast(i, 1, 2, 3);
}, (w, id) => { w.Write(id); w.Write(1f); w.Write(2f); w.Write(3f); }, reliable: false);
Measure("Player", 240, n =>
{
    for (int i = 0; i < n; ++i)
    {
        player.Id = i;
        proxy.Player(player);
    }
}, (w, id) =>
{
    w.Write((byte)1);
    w.Write(player.Health);
    w.Write(id);
    w.Write((byte)1);
    w.Write(player.Inventory!.Length);
    foreach (int value in player.Inventory) w.Write(value);
    byte[] name = Encoding.UTF8.GetBytes(player.Name!);
    w.Write(name.Length);
    w.Write(name);
    w.Write(player.Position.X);
    w.Write(player.Position.Y);
    w.Write(player.Position.Z);
});

void Measure(string name, int body, Action<int> run, Action<BinaryWriter, int>? reference = null, bool reliable = true)
{
    byte[]? expected = null;
    if (reference != null)
    {
        int method = Enumerable.Range(1, config.MethodCount).Single(i => config[i].Method.Signature.StartsWith(name + "("));
        using var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream);
        if (batch) writer.Write((byte)8); // A priming call followed by the timed series.
        for (int i = -1; i < count; ++i)
        {
            if (batch) writer.Write(body + 2);
            writer.Write((byte)1);
            writer.Write(checked((byte)method));
            reference(writer, Math.Max(0, i));
        }
        expected = stream.ToArray();
        int length = (batch ? 1 : 0) + (count + 1) * (body + (batch ? 6 : 2));
        if (expected.Length != length) throw new InvalidDataException("Reference");
    }

    (long ticks, long bytes) Block()
    {
        if (expected != null)
        {
            loop.Expect(expected, batch, reliable);
            run(1); // Reserve the accumulator, or hold the only send slot outside timing.
            if (!batch) loop.WaitForSlot();
        }
        long initial = GC.GetAllocatedBytesForCurrentThread();
        long start = Stopwatch.GetTimestamp();
        run(count);
        long ticks = Stopwatch.GetTimestamp() - start;
        long bytes = GC.GetAllocatedBytesForCurrentThread() - initial;
        if (expected != null)
        {
            if (batch) client.Flush();
            else loop.ReleaseSlot();
            var deadline = Stopwatch.GetTimestamp() + 5 * Stopwatch.Frequency;
            while (client.Load.Sending != 0)
            {
                if (Stopwatch.GetTimestamp() > deadline) throw new TimeoutException();
                Thread.Yield();
            }
            loop.Verify();
        }
        if (!client.IsConnect || client.BufferedBytes != 0 || client.Load.FastSkipped != 0) throw new IOException("Session or lease failure");
        return (ticks, bytes);
    }

    var warmup = Stopwatch.StartNew();
    int warmed = 0;
    do
    {
        Block();
        warmed += count;
    } while (warmup.ElapsedMilliseconds < 1500 || warmed < 524288);
    var samples = new (double ns, double bytes)[9];
    for (int i = 0; i < samples.Length; ++i)
    {
        long ticks = 0, bytes = 0;
        for (int j = 0; j < repetitions; ++j)
        {
            var sample = Block();
            ticks += sample.ticks;
            bytes += sample.bytes;
        }
        samples[i] = (ticks * 1e9 / Stopwatch.Frequency / count / repetitions, (double)bytes / count / repetitions);
    }
    Array.Sort(samples);
    var median = samples[samples.Length / 2];
    Console.WriteLine($"{(batch ? "batch" : "direct")},{name},{body},{count * repetitions},{median.ns:F3},{median.bytes:F3}");
}

[RpcContract]
public interface IMovement
{
    void Move(int id, float x, float y, float z);
    [Fast] void MoveFast(int id, float x, float y, float z);
    void Player(PlayerData player);
}

// Intercept writes after an ordinary handshake. In direct mode hold the first
// write so the sender cannot drain or recycle the timed messages concurrently.
sealed class Loop : IDisposable
{
    private Action<IMessageLink>? _listen;
    private byte[]? _expected;
    private int _matched;
    private bool _reliable;
    private TaskCompletionSource? _hold;
    private readonly ManualResetEventSlim _entered = new();

    internal void Expect(byte[] bytes, bool batch, bool reliable)
    {
        _matched = 0;
        _reliable = reliable;
        _entered.Reset();
        _hold = batch ? null : new(TaskCreationOptions.RunContinuationsAsynchronously);
        _expected = bytes;
    }

    internal void WaitForSlot()
    {
        if (!_entered.Wait(5000)) throw new TimeoutException();
    }

    internal void ReleaseSlot() => _hold!.SetResult();

    private ValueTask OnWrite(ReadOnlyMemory<byte> packet, bool reliable)
    {
        var expected = _expected.AsSpan(_matched, packet.Length);
        if (reliable != _reliable || !packet.Span.SequenceEqual(expected))
            throw new InvalidDataException("Packet differs from reference");
        bool first = _matched == 0;
        _matched += packet.Length;
        if (!first || _hold == null) return default;
        _entered.Set();
        return new(_hold.Task);
    }

    internal void Verify()
    {
        if (_matched != _expected!.Length) throw new InvalidDataException("Incomplete output");
        _expected = null;
    }

    internal ExternalTransport Service { get; }

    internal Loop()
    {
        Service = new((_, _) =>
        {
            var a = new Link(this);
            var b = new Link(null) { Other = a };
            a.Other = b;
            _listen!(b);
            return ValueTask.FromResult<IMessageLink>(a);
        }, (_, listen) => { _listen = listen; return new Listener(); });
    }

    public void Dispose() => _entered.Dispose();
    private sealed class Listener : IDisposable { public void Dispose() { } }
    private sealed class Link(Loop? sender) : IMessageLink
    {
        internal Link Other = null!;
        private Action<ReadOnlyMemory<byte>>? _receive;
        public string Identity => "local";
        public bool Reliable => true;
        public int MaxMessage => int.MaxValue;
        public void Start(Action<ReadOnlyMemory<byte>> receive, Action<string> disconnected) => _receive = receive;
        public ValueTask SendAsync(ReadOnlyMemory<byte> packet, bool reliable, CancellationToken token)
        {
            if (sender?._expected != null && packet.Span[0] is 1 or 8) return sender.OnWrite(packet, reliable);
            Other._receive!(packet);
            return default;
        }
        public void Dispose() { }
    }
}
