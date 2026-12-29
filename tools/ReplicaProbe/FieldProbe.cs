using EMI;
using EMI.NetTCP;
using EMI.NetUDP;
using EMI.Replication;
using SmartPackager;

// Small, reproducible end-to-end check for both JIT and NativeAOT. No timing loop.
internal static class FieldProbe
{
    internal static async Task Run()
    {
        const string address = "127.0.0.1#42432";
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = limit.Token;
        var schema = Player.CreateSchema("game.player", Packager.Create<int>());
        var config = NetworkConfiguration.Create(schema, IHealthRpc.Module, IArmorRpc.Module);
        var settings = new NetworkOptions { PingMode = PingMode.Off };
        await using var server = new Server(config, settings);
        var player = new Player { X = 5, Y = -3, Health = 10, Armor = 7 };
        using var host = new ReplicaHost<int, Player.NetworkState>(server, schema, options: new() { Mode = Publication.Manual })
        {
            BindMany = (peer, key, bindings) =>
            {
                bindings.Add(IHealthRpc.Bind(peer, () => Task.FromResult(player.Health), key.Id));
                bindings.Add(IArmorRpc.Bind(peer, () => Task.FromResult(player.Armor), key.Id));
            }
        };
        using var tcp = server.Listen(NetTCPService.Service, address, "tcp");
        using var udp = server.Listen(NetUDPService.Service, address, "udp");
        await using var a = new Client(NetTCPService.Service, config, settings);
        await using var b = new Client(NetUDPService.Service, config, settings);
        if (!await a.Connect(address, token)) throw new IOException("TCP connect failed");
        var first = await server.Accept(token);
        if (!await b.Connect(address, token)) throw new IOException("UDP connect failed");
        var second = await server.Accept(token);
        await using var left = schema.Receiver(a);
        await using var right = schema.Receiver(b);
        await Task.WhenAll(left.ConnectAsync(token), right.ConnectAsync(token));
        var key = host.ReplicateModel(42, player);
        await host.FlushAsync(token);
        if (!left.TryGet(key.Id, out var item) || item.Creation != 42 || item.State != player.CaptureState())
            throw new InvalidDataException("Incorrect initial snapshot");
        IHealth health = IHealthRpc.Remote(a, item.AddressFor(IHealthRpc.Description()));
        IArmor armor = IArmorRpc.Remote(a, item.AddressFor(IArmorRpc.Description()));
        player.Health = 9;
        player.LocalNote = "never sent";
        int changed = await host.FlushAsync(first, cancellation: token);
        if (changed != 24 || await health.Get() != 9 || await armor.Get() != 7 ||
            !right.TryGet(key.Id, out var before) || before.State.Health != 10)
            throw new InvalidDataException("Incorrect single-recipient update or RPC");
        player.Armor = 11;
        int merged = await host.FlushAsync(second, cancellation: token);
        if (merged != 28 || !right.TryGet(key.Id, out var after) || after.State != player.CaptureState())
            throw new InvalidDataException("Incorrect coalesced update");
        ++player.X;
        host.MarkDirty(key, Player.Fields.X);
        ++player.Y;
        ++player.Health;
        ++player.Armor;
        long all = await host.FlushAsync(token);
        if (all != 68 || !left.TryGet(key.Id, out var final) || final.State != player.CaptureState() ||
            !right.TryGet(key.Id, out final) || final.State != player.CaptureState())
            throw new InvalidDataException("Incorrect full update");
        host.Destroy(key);
        await host.FlushAsync(token);
        if (left.Count != 0 || right.Count != 0) throw new InvalidDataException("Stale replica");
        Console.WriteLine($"PASS TCP+UDP fields=4 interfaces=2 bodyBytes per recipient: one={changed} two={merged} full={all / 2}");
    }
}

[ReplicaState]
internal sealed partial class Player
{
    [Replicated(Manual = true)] public int X;
    [Replicated] public partial int Y { get; set; }
    [Replicated] public partial int Health { get; set; }
    [Replicated] public partial int Armor { get; set; }
    public string? LocalNote { get; set; }
}

[RpcContract("player.health")]
internal interface IHealth
{
    [ToServer] Task<int> Get();
}

[RpcContract("player.armor")]
internal interface IArmor
{
    [ToServer] Task<int> Get();
}
