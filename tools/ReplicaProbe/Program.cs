using System.Diagnostics;
using System.Globalization;
using EMI;
using EMI.NetTCP;
using EMI.Replication;
using SmartPackager;
using SmartPackager.Generated;

[assembly: PackRoot(typeof(int), "Number")]

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
if (args is ["--fields"])
{
    await FieldProbe.Run();
    return;
}
if (args is ["--rtt", ..])
{
    await RttProbe.Run(args);
    return;
}
int rounds = args.Length == 0 ? 300 : int.Parse(args[0]);
ArgumentOutOfRangeException.ThrowIfNegativeOrZero(rounds);
using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
var token = timeout.Token;
var schema = new ReplicaSchema<int, int>("game.house", ReplicaProbePacks.Number, ReplicaProbePacks.Number);
var config = new NetworkConfigurationBuilder().AddModule(schema).Build();
var options = new NetworkOptions { PingMode = PingMode.Off };
var service = NetTCPService.Service;
Console.WriteLine("objects,visibleEach,changed,rounds,reads,bodyBytes,setupAllocated,updateAllocated,updateMs");
foreach (int count in new[] { 1000, 100000, 1000, 100000 })
{
    await using var server = new Server(service, config, options);
    var world = new Engine(count);
    using var publisher = new ReplicaHost<int, int>(server, schema, world, new() { Mode = Publication.Manual });
    server.Start("127.0.0.1#42431");
    const int visible = 64, changed = 8;
    var keys = new EntityKey[visible];
    long setup = GC.GetTotalAllocatedBytes(true);
    for (int id = 1; id <= count; ++id)
    {
        var key = publisher.Track(id);
        if (id > count - visible) keys[count - id] = key;
    }
    setup = GC.GetTotalAllocatedBytes(true) - setup;
    await using var a = new Client(service, config, options);
    await using var b = new Client(service, config, options);
    if (!await a.Connect("127.0.0.1#42431", token)) throw new IOException("Connect failed");
    var first = await server.Accept(token);
    if (!await b.Connect("127.0.0.1#42431", token)) throw new IOException("Connect failed");
    var second = await server.Accept(token);
    using var left = new ReplicaReceiver<int, int>(a, schema, options: new() { Passive = true });
    using var right = new ReplicaReceiver<int, int>(b, schema, options: new() { Passive = true });
    await Task.WhenAll(left.ConnectAsync(token), right.ConnectAsync(token));
    foreach (var key in keys)
    {
        publisher.Show(first, key);
        publisher.Show(second, key);
    }
    await publisher.FlushAsync(token);
    if (world.Reads != visible || left.Count != visible || right.Count != visible)
        throw new InvalidDataException("Incorrect snapshot scope");
    async Task<long> Publish(int revision)
    {
        for (int i = 0; i < changed; ++i)
        {
            world.State[keys[i].Id] = revision;
            publisher.Update(first, keys[i]);
        }
        return await publisher.FlushAsync(first, cancellation: token);
    }
    for (int r = 0; r < 30; ++r) await Publish(r);
    world.Reads = 0;
    long allocated = GC.GetTotalAllocatedBytes(true);
    long start = Stopwatch.GetTimestamp();
    long bytes = 0;
    for (int r = 1; r <= rounds; ++r) bytes += await Publish(r);
    var elapsed = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
    allocated = GC.GetTotalAllocatedBytes(true) - allocated;
    if (world.Reads != rounds * changed || publisher.PendingCount(second) != 0 ||
        await publisher.FlushAsync(token) != 0) throw new InvalidDataException("Unexpected reads or publications");
    for (int i = 0; i < visible; ++i)
        if (!left.TryGet(keys[i].Id, out var updated) || updated.State != (i < changed ? rounds : 0) ||
            !right.TryGet(keys[i].Id, out var initial) || initial.State != 0)
            throw new InvalidDataException("Wrong entity or recipient");
    Console.WriteLine($"{count},{visible},{changed},{rounds},{world.Reads},{bytes},{setup},{allocated},{elapsed:F2}");
}

sealed class Engine(int count) : IReplicaSource<int, int>
{
    public readonly int[] State = new int[count + 1];
    public int Reads;
    public void Read(long id, ref SnapshotWriter<int, int> writer)
    {
        ++Reads;
        writer.Write(3, State[id]);
    }
}
