using System.Buffers.Binary;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using EMI;
using EMI.NetStream;
using EMI.NetUDP;
using EMI.Network;
using EMI.NGC;

CultureInfo.DefaultThreadCurrentCulture = CultureInfo.InvariantCulture;
using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
var token = timeout.Token;
if (args.Length == 0) throw new ArgumentException("Expected ack, raw, fast, reliable, fragments or stream");
if (args[0] == "ack")
{
    await Timing.Run("127.0.0.1#42411", token);
    return;
}

string mode = args[0];
if (mode is not ("raw" or "fast" or "reliable" or "fragments" or "stream")) throw new ArgumentException("Unknown mode");
int users = int.Parse(args[1]);
int mib = int.Parse(args[2]);
if (users < 1 || users > 16 || mib < users || mib > 1024) throw new ArgumentOutOfRangeException(nameof(args));
int port = int.Parse(args[3]);
string address = $"127.0.0.1#{port}";
bool raw = mode == "raw", files = mode == "stream", reliable = mode is "reliable" or "fragments" or "stream";
int size = mode switch { "fragments" => 65536, "stream" => (mib << 20) / users, _ => 1387 };
int count = (mib << 20) / users / size;
var service = new NetUDPService { Datagrams = new(DatagramMode.Manual, 1400, 1400) };
var config = new NetworkConfigurationBuilder().AddModule(StreamContracts.Instance).Build();
var settings = new NetworkOptions { PingMode = PingMode.Off };
var payload = new byte[size];
new Random(7).NextBytes(payload);
ThreadPool.GetMinThreads(out int worker, out int io);
ThreadPool.SetMinThreads(Math.Max(8 + users, worker), io);

static Socket SocketAt(int port)
{
    var s = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp)
    {
        SendBufferSize = V2Constants.SocketBufferSize, ReceiveBufferSize = V2Constants.SocketBufferSize
    };
    s.Bind(new IPEndPoint(IPAddress.Loopback, port));
    return s;
}

if (args.Length == 5 && args[4] == "receiver")
{
    var sockets = new List<Socket>();
    var clients = new List<NetUDPClient>();
    var guests = new List<Client>();
    for (int i = 0; i < users; ++i)
    {
        if (raw) sockets.Add(SocketAt(0));
        else if (files)
        {
            var c = new Client(service, config, settings);
            if (!await c.Connect(address, token)) throw new IOException("Session failure");
            guests.Add(c);
        }
        else
        {
            var c = (NetUDPClient)service.GetNewClient();
            if (!await c.Connect(address, token)) throw new IOException("UDP handshake failure");
            clients.Add(c);
        }
    }

    var observed = new long[users];
    var received = new int[users];
    var firstBlock = new double[users];
    var longestGap = new double[users];
    var finished = new long[users];
    var streamOutputs = files ? Enumerable.Range(0, users).Select(_ => new MemoryStream(size)).ToArray() : [];
    using var end = CancellationTokenSource.CreateLinkedTokenSource(token);
    using var cpu = new Cpu();
#if EMI_PROFILE
    using var incoming = NetworkProfiler.Start();
#endif
    Console.WriteLine("READY " + string.Join(' ', sockets.Select(s => ((IPEndPoint)s.LocalEndPoint!).Port)));
    if (await Console.In.ReadLineAsync(token) != "GO") throw new IOException("Start signal expected");
    long begin = Stopwatch.GetTimestamp();

    async Task Consume(int n)
    {
        if (files)
        {
            var output = streamOutputs[n];
            long previous = 0;
            if (!await FileDownloader.Download(guests[n], RpcAddress.Default, "content", output, _ =>
                {
                    long now = Stopwatch.GetTimestamp();
                    if (previous == 0) firstBlock[n] = Stopwatch.GetElapsedTime(begin, now).TotalMilliseconds;
                    else longestGap[n] = Math.Max(longestGap[n], Stopwatch.GetElapsedTime(previous, now).TotalMilliseconds);
                    previous = now;
                }, cancellationToken: token)) throw new InvalidDataException("Missing file");
            finished[n] = Stopwatch.GetTimestamp();
            if (!output.GetBuffer().AsSpan(0, (int)output.Length).SequenceEqual(payload))
                throw new InvalidDataException("File corruption");
            observed[n] = output.Length;
            received[n] = 1;
            return;
        }

        var wire = raw ? new byte[1401] : [];
        var seen = new bool[count];
        try
        {
            while (received[n] < count)
            {
                if (raw)
                {
                    int length = await sockets[n].ReceiveAsync(wire.AsMemory(), SocketFlags.None, end.Token);
                    if (length != 1400) throw new InvalidDataException("Datagram length");
                    Check(wire.AsSpan(13, length - 13));
                }
                else
                {
                    using var packet = await clients[n].AcceptPacket(size, end.Token);
                    end.Token.ThrowIfCancellationRequested();
                    Check(packet.Bytes.AsSpan(0, packet.Length));
                }
            }
        }
        catch (OperationCanceledException) when (!reliable && !token.IsCancellationRequested) { }

        void Check(ReadOnlySpan<byte> bytes)
        {
            if (bytes.Length != size || !bytes[4..].SequenceEqual(payload.AsSpan(4))) throw new InvalidDataException("Payload");
            int id = BinaryPrimitives.ReadInt32LittleEndian(bytes);
            if ((uint)id >= (uint)count || seen[id]) throw new InvalidDataException("Bad sequence or duplicate");
            seen[id] = true;
            observed[n] += bytes.Length;
            ++received[n];
            finished[n] = Stopwatch.GetTimestamp();
        }
    }

    var reads = Task.WhenAll(Enumerable.Range(0, users).Select(n => Task.Run(() => Consume(n))));
    if (!reliable)
    {
        if (await Console.In.ReadLineAsync(token) != "END") throw new IOException("Missing end marker");
        end.CancelAfter(300);
    }
    await reads.WaitAsync(token);
    long elapsed = finished.Max();
    if (elapsed < begin) throw new IOException("No data received");
    Console.WriteLine("RECEIVED");
    var report = await cpu.Finish();
    double seconds = Stopwatch.GetElapsedTime(begin, elapsed).TotalSeconds;
    var total = observed.Sum();
    int lost = users * count - received.Sum();
    if (reliable && lost != 0) throw new InvalidDataException("Reliable packet lost");
    long? packetsRead = raw ? received.Sum() : null;
    string details = "";
#if EMI_PROFILE
    if (!raw)
    {
        var channels = clients.Select(c => c.Datagram)
            .Concat(incoming.Stop().Connections.Select(c => c.Datagram).OfType<DatagramProfile>()).ToArray();
        packetsRead = channels.Sum(c => c.ReceivedDatagrams);
        details = $"acks={channels.Sum(c => c.Acks)} duplicates={channels.Sum(c => c.DuplicatePackets)}";
    }
#endif
    Console.WriteLine($"rx {mode} clients={users} datagrams={packetsRead?.ToString() ?? "n/a"} pps={(packetsRead / seconds)?.ToString("F0") ?? "n/a"} {details} bytes={total} seconds={seconds:F4} Mbit/s={8e-6 * total / seconds:F2} lossPct={lost * 100.0 / (users * count):F4} lost={lost} firstMs={firstBlock.Max():F2} maxGapMs={longestGap.Max():F2} {report}");
    if (await Console.In.ReadLineAsync(token) != "CLOSE") throw new IOException("Missing stop marker");
    foreach (var socket in sockets) socket.Dispose();
    foreach (var c in clients) c.Disconnect("");
    foreach (var c in guests) await c.DisposeAsync();
    return;
}

using var sender = raw ? SocketAt(port) : null;
var udp = raw || files ? null : (NetUDPServer)service.GetNewServer();
udp?.StartServer(address);
await using var server = files ? new Server(service, config, settings) : null;
server?.Start(address);
var peers = new List<NetUDPClient>();
var hosts = new List<FilesHost>();
var command = new ProcessStartInfo(Environment.ProcessPath!)
{
    UseShellExecute = false, RedirectStandardInput = true, RedirectStandardOutput = true, CreateNoWindow = true
};
if (Path.GetFileNameWithoutExtension(command.FileName).Equals("dotnet", StringComparison.OrdinalIgnoreCase))
    command.ArgumentList.Add(Environment.GetCommandLineArgs()[0]);
foreach (string value in args.Take(4)) command.ArgumentList.Add(value);
command.ArgumentList.Add("receiver");
using var child = Process.Start(command) ?? throw new IOException("Cannot start receiver");
try
{
    var ready = await child.StandardOutput.ReadLineAsync(token) ?? throw new IOException("Receiver failed");
    if (!ready.StartsWith("READY ", StringComparison.Ordinal)) throw new IOException(ready);
    var endpoints = ready.Split(' ', StringSplitOptions.RemoveEmptyEntries).Skip(1)
        .Select(p => new IPEndPoint(IPAddress.Loopback, int.Parse(p)).Serialize()).ToArray();
    for (int i = 0; !raw && i < users; ++i)
    {
        if (files) hosts.Add(new FilesHost(await server!.Accept(token), 0, _ => new MemoryStream(payload, false)));
        else
        {
            var c = (NetUDPClient)await udp!.AcceptClient(token);
            c.RandomDrop = RandomDropType.Nothing;
            peers.Add(c);
        }
    }
    async Task Send(int n)
    {
        var bytes = new byte[size + (raw ? 13 : 0)];
        payload.CopyTo(bytes, raw ? 13 : 0);
        INGCArray data = new EasyArray(bytes);
        for (int i = 0; i < count; ++i)
        {
            BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(raw ? 13 : 0), i);
            if (raw) sender!.SendTo(bytes.AsSpan(), SocketFlags.None, endpoints[n]);
            else await peers[n].Send(data, reliable, token);
        }
    }
    using var cpu = new Cpu();
#if EMI_PROFILE
    using var profile = NetworkProfiler.Start();
#endif
    long start = Stopwatch.GetTimestamp();
    await child.StandardInput.WriteLineAsync("GO");
    if (!files) await Task.WhenAll(Enumerable.Range(0, users).Select(n => Task.Run(() => Send(n))));
    double sent = Stopwatch.GetElapsedTime(start).TotalSeconds;
    if (!reliable) await child.StandardInput.WriteLineAsync("END");
    if (await child.StandardOutput.ReadLineAsync(token) != "RECEIVED") throw new IOException("Receiver stopped");
    if (files) sent = Stopwatch.GetElapsedTime(start).TotalSeconds;
    string cpuData = await cpu.Finish();
    string counters = "";
    long? packets = raw ? (long)users * count : null;
#if EMI_PROFILE
    var traces = peers.Select(p => p.Datagram)
        .Concat(profile.Stop().Connections.Select(c => c.Datagram).OfType<DatagramProfile>()).ToArray();
    if (!raw)
    {
        packets = traces.Sum(t => t.Datagrams);
        counters = $"rto={traces.Sum(t => t.TimerRetries)} feedback={traces.Sum(t => t.FeedbackRetries)}";
    }
#endif
    Console.WriteLine($"tx {mode} clients={users} seconds={sent:F4} datagrams={packets?.ToString() ?? "n/a"} pps={(packets / sent)?.ToString("F0") ?? "n/a"} {counters} {cpuData}");
    Console.WriteLine(await child.StandardOutput.ReadLineAsync(token));
    await child.StandardInput.WriteLineAsync("CLOSE");
    await child.WaitForExitAsync(token);
    if (child.ExitCode != 0) throw new IOException("Receiver failed");
}
finally
{
    foreach (var host in hosts) host.Dispose();
    udp?.StopServer();
    child.StandardInput.Close();
    if (!child.HasExited) child.Kill();
}
