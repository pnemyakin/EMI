using System.Runtime.InteropServices;
using System.Collections.Concurrent;
using System.Globalization;
using EMI;
using EMI.Generated;
using EMI.NetTCP;
using EMI.Steam;
using EMI.Steamworks;
using Probe.Contracts;
using Steamworks;

var config = new NetworkConfigurationBuilder().AddModule(Probe_ContractsContracts.Instance).Build();
using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
var token = timeout.Token;
if (args is ["lan", var address])
{
    await using var lan = new Client(NetTCPService.Service, config);
    if (!await lan.Connect(address, token)) throw new IOException("LAN connection failed");
    await CheckEcho(lan, token);
    return;
}
if (args.Length != 0)
{
    if (args is not (["host", _] or ["host", _, _] or ["join", _]))
        throw new ArgumentException("host <invitedID64> [lanListenAddress] or join <hostID64> or lan <IPv4#port>");
    var identity = ulong.Parse(args[1], CultureInfo.InvariantCulture);
    if (!SteamAPI.Init()) throw new IOException("Steam initialization failed");
    try
    {
        using var steam = new SteamTransport(new SteamworksSockets(ownCallbacks: true), id => id == identity);
        var worker = Task.Run(() => steam.RunAsync(token));
        try
        {
            if (args[0] == "host")
            {
                await using var server = new Server(steam, config);
                using var binding = IMovementRpc.Share(server, new Movement());
                server.Start("7");
                if (args.Length > 2) server.Listen(NetTCPService.Service, args[2]);
                Console.WriteLine("Listening on Steam virtual port 7");
                var clients = await Task.WhenAll(Enumerable.Range(0, args.Length > 2 ? 2 : 1)
                    .Select(_ => server.Accept(token)));
                foreach (var client in clients) Console.WriteLine(client.Peer);
                await Task.WhenAll(clients.Select(c => c.Completion)).WaitAsync(token);
            }
            else
            {
                await using var client = new Client(steam, config);
                if (!await client.Connect(args[1] + "#7", token)) throw new IOException("Connect failed");
                await CheckEcho(client, token);
            }
        }
        finally { timeout.Cancel(); await worker; }
    }
    finally { SteamAPI.Shutdown(); }
    return;
}

// Exercise the real unmanaged function pointer and AOT marshaller without calling Steam.
unsafe
{
    using var bridge = new SteamworksSockets();
    int size = Marshal.SizeOf<SteamNetConnectionStatusChangedCallback_t>();
    Span<byte> data = stackalloc byte[size];
    data.Clear();
    int info = Marshal.OffsetOf<SteamNetConnectionStatusChangedCallback_t>("m_info").ToInt32();
    int state = Marshal.OffsetOf<SteamNetConnectionInfo_t>("m_eState").ToInt32();
    var callback = (delegate* unmanaged[Cdecl]<IntPtr, void>)SteamworksSockets.StatusOption().m_val.m_functionPtr;
    fixed (byte* ptr = data)
    {
        Marshal.WriteInt32((IntPtr)ptr, 0, 77);
        Marshal.WriteInt32((IntPtr)ptr, info + state,
            (int)ESteamNetworkingConnectionState.k_ESteamNetworkingConnectionState_ClosedByPeer);
        callback((IntPtr)ptr);
    }
    SteamStatus captured = default;
    bridge.Drain(change => captured = change);
    if (captured.Connection != 77 || captured.State != SteamState.Closed) throw new InvalidDataException("Callback failed");
    Console.WriteLine($"PASS unmanaged Steam callback {size} bytes");
}

// Synthetic callbacks run without a Steam client, credentials or native libraries.
var host = new FakeApi(100);
var visitor = new FakeApi(200);
host.Other = visitor;
visitor.Other = host;
using var incoming = new SteamTransport(host, id => id == 200);
using var outgoing = new SteamTransport(visitor, _ => false);
var workers = Task.WhenAll(Task.Run(() => incoming.RunAsync(token)), Task.Run(() => outgoing.RunAsync(token)));
try
{
    var options = new NetworkOptions { PingMode = PingMode.Basic, PingPollingInterval = TimeSpan.FromMilliseconds(50),
        PingTimeout = TimeSpan.FromMilliseconds(600) };
    await using var server = new Server(incoming, config, options);
    using var binding = IMovementRpc.Share(server, new Movement());
    server.Start("7");
    server.Listen(NetTCPService.Service, "127.0.0.1#42429");
    await using var guest = new Client(outgoing, config, options);
    await using var lan = new Client(NetTCPService.Service, config, options);
    host.Incoming.Enqueue(new(19, 7, 300, SteamState.Connecting));
    if (!await guest.Connect("100#7", token) || !await lan.Connect("127.0.0.1#42429", token))
        throw new IOException("Connection refused");
    var peers = new[] { await server.Accept(token), await server.Accept(token) };
    var steamPeer = peers.Single(c => c.RemoteAddress == "steam:200");
    if (steamPeer.Settings.SendLimit != host.MaxMessage || steamPeer.Peer.Source != "steam:200" ||
        host.Rejected != 1 || host.Accepted != 1) throw new InvalidDataException("Admission failure");
    visitor.Busy = 2;
    await Task.WhenAll(CheckEcho(guest, token), CheckEcho(lan, token));
    var packet = new byte[host.MaxMessage - 1];
    new Random(12).NextBytes(packet);
    var done = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
    steamPeer.PacketReceived += data => done.TrySetResult(data.Span.SequenceEqual(packet));
    await guest.SendPacketAsync(packet, false, token);
    if (!await done.Task.WaitAsync(token) || visitor.Fast == 0) throw new InvalidDataException("Packet failure");
    Thread.Sleep(1000); // scene thread blocked for longer than PingTimeout
    if (!guest.IsConnect || !steamPeer.IsConnect || guest.Clock.RoundTrip == null)
        throw new IOException("Pump stopped during loading");
    await guest.CloseAsync();
    await steamPeer.Completion.WaitAsync(token);
    await CheckEcho(lan, token);
    Console.WriteLine($"PASS simulated P2P + TCP, accepted={host.Accepted}, refused={host.Rejected}, max={host.MaxMessage}, fast={visitor.Fast}, polls={host.Polls}");
}
finally { timeout.Cancel(); await workers; }

static async Task CheckEcho(Client client, CancellationToken token)
{
    var proxy = IMovementRpc.Remote(client);
    var response = await proxy.Echo(new Player { Name = "Лёд", Slots = [10, 11], Health = 72 }, token);
    if (response.Name != "Лёд" || response.Slots![1] != 11 || response.Health != 72) throw new InvalidDataException();
    Console.WriteLine("Echo OK " + client.RemoteAddress);
}

sealed class Movement : IMovement
{
    private int _count;
    public void Move(int id, float x, float y, float z) => Interlocked.Increment(ref _count);
    public Task<int> Count() => Task.FromResult(Volatile.Read(ref _count));
    public Task<Player> Echo(Player value) => Task.FromResult(value);
}

sealed class FakeApi(ulong id) : ISteamSocketApi
{
    public FakeApi Other = null!;
    private ulong Id => id;
    public int MaxMessage => 524288;
    public int Accepted, Rejected, Polls, Busy, Fast;
    public ConcurrentQueue<SteamStatus> Incoming { get; } = new();
    private readonly ConcurrentQueue<byte[]> _packets = new();
    public uint CreateListenSocketP2P(int port) => (uint)port;
    public uint ConnectP2P(ulong steamId, int port)
    {
        if (steamId != Other.Id) return 0;
        Other.Incoming.Enqueue(new(1, (uint)port, id, SteamState.Connecting));
        return 2;
    }
    public bool AcceptConnection(uint connection)
    {
        if (connection != 1) throw new InvalidOperationException("Accepted unknown peer");
        ++Accepted;
        Incoming.Enqueue(new(1, 7, Other.Id, SteamState.Connected));
        Other.Incoming.Enqueue(new(2, 0, id, SteamState.Connected));
        return true;
    }
    public void CloseConnection(uint connection)
    {
        if (connection == 19) { ++Rejected; return; }
        Other.Incoming.Enqueue(new(connection == 1 ? 2u : 1u, 0, id, SteamState.Closed));
    }
    public void CloseListenSocket(uint listener) { }
    public void Dispose() { }
    public SteamSend Send(uint connection, ReadOnlySpan<byte> packet, bool reliable)
    {
        if (Busy > 0) { --Busy; return SteamSend.Busy; }
        if (!reliable) ++Fast;
        Other._packets.Enqueue(packet.ToArray());
        return SteamSend.Sent;
    }
    public void Poll(Action<SteamStatus> report)
    {
        ++Polls;
        while (Incoming.TryDequeue(out var e)) report(e);
    }
    public bool Receive(uint connection, Action<ReadOnlyMemory<byte>> receive, int maximum)
    {
        while (maximum-- > 0 && _packets.TryDequeue(out var bytes)) receive(bytes);
        return true;
    }
}
