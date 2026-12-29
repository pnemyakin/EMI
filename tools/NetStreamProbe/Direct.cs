using System.Buffers.Binary;
using System.Diagnostics;
using System.Globalization;
using EMI;
using EMI.NetStream;
using EMI.NetTCP;
using EMI.NetUDP;
using EMI.Network;

internal static class Direct
{
    // One session per process so that the CPU and transport counters belong to one endpoint.
    internal static async Task<int> Run(string[] args)
    {
        CultureInfo.DefaultThreadCurrentCulture = CultureInfo.InvariantCulture;
        int chunkKiB = StreamContracts.MaxBlock >> 10, window = 2;
        if (args.Length is < 4 or > 6 || args[1] is not ("tcp" or "udp") ||
            !int.TryParse(args[3], out int mib) || mib is < 1 or > 256 ||
            args.Length > 4 && (!int.TryParse(args[4], out chunkKiB) || chunkKiB < 1 || chunkKiB > StreamContracts.MaxBlock >> 10) ||
            args.Length > 5 && (!int.TryParse(args[5], out window) || window is < 1 or > 4) ||
            args[0] == "host" && args.Length != 4)
        {
            Console.Error.WriteLine("NetStreamProbe host|get tcp|udp IPv4#port MiB [chunkKiB window] (last two for get only)");
            return 2;
        }

        INetworkService transport = args[1] == "tcp" ? NetTCPService.Service : NetUDPService.Service;
        var file = new byte[mib << 20];
        new Random(12345).NextBytes(file);
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(15));
        var token = timeout.Token;
        var config = new NetworkConfigurationBuilder().AddModule(StreamContracts.Instance)
            .AddModule(EMI.Generated.NetStreamProbeContracts.Instance).Build();
        using var process = Process.GetCurrentProcess();
        var options = new NetworkOptions { ReplyTimeout = TimeSpan.FromMinutes(5) };

        if (args[0] == "host")
        {
            await using var server = new Server(transport, config, options, new() { MaxConnections = 1 });
            server.Start(args[2]);
            Console.WriteLine("READY");
            var peer = await server.Accept(token);
            using var files = new FilesHost(peer, 0,
                name => name == "payload" ? new MemoryStream(file, writable: false) : null, maximumStreams: 1);
            using var handler = ILatencyRpc.Bind(peer, new Latency());
            var ready = new byte[12];
            BinaryPrimitives.WriteInt64LittleEndian(ready, files.Address.Value);
            BinaryPrimitives.WriteInt32LittleEndian(ready.AsSpan(8), file.Length);
#if EMI_PROFILE
            using var sending = NetworkProfiler.Start();
#endif
            var start = process.TotalProcessorTime;
            await peer.SendPacketAsync(ready, true, token);
            await peer.Completion.WaitAsync(token);
            double spent = (process.TotalProcessorTime - start).TotalMilliseconds;
            string metrics = "";
#if EMI_PROFILE
            metrics = Counters(sending.Stop(), peer);
#endif
            Console.WriteLine($"role=host protocol={args[1]} cpuMs={spent:F1} closed={peer.DisconnectReason?.Code}{metrics}");
            return peer.DisconnectReason?.Code == DisconnectCode.Normal ? 0 : 1;
        }

        await using var client = new Client(transport, config, options);
        var address = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        client.PacketReceived += packet =>
        {
            if (packet.Length == 12 && BinaryPrimitives.ReadInt32LittleEndian(packet.Span[8..]) == file.Length)
                address.TrySetResult(BinaryPrimitives.ReadInt64LittleEndian(packet.Span));
            else address.TrySetException(new InvalidDataException("Use the same file size for host and get"));
        };
        if (!await client.Connect(args[2], token)) throw new IOException("Connect failed");
        using var connected = CancellationTokenSource.CreateLinkedTokenSource(token, client.Lifetime);
        long source = await address.Task.WaitAsync(connected.Token);
        var latency = ILatencyRpc.Remote(client);
        await latency.Shot(token);
        using var destination = new MemoryStream(file.Length);
        var samples = new List<double>();
        double first = 0, maxGap = 0, prior = 0;
#if EMI_PROFILE
        using var receiving = NetworkProfiler.Start();
#endif
        var startCpu = process.TotalProcessorTime;
        var timer = Stopwatch.StartNew();
        var transfer = FileDownloader.Download(client, new RpcAddress(source), "payload", destination, _ =>
        {
            double elapsed = timer.Elapsed.TotalMilliseconds;
            if (prior == 0) first = elapsed;
            else maxGap = Math.Max(maxGap, elapsed - prior);
            prior = elapsed;
        }, chunkKiB << 10, token, window);
        async Task Interleave()
        {
            while (!transfer.IsCompleted)
            {
                long sent = Stopwatch.GetTimestamp();
                await latency.Shot(token);
                // Stopwatch epochs are unrelated between machines. Measure the round trip here.
                samples.Add(Stopwatch.GetElapsedTime(sent).TotalMilliseconds);
                await Task.WhenAny(transfer, Task.Delay(10, token));
            }
        }
        var shots = Interleave();
        bool found = await transfer;
        timer.Stop();
        await shots;
        double cpu = (process.TotalProcessorTime - startCpu).TotalMilliseconds;
        string diagnostic = "";
#if EMI_PROFILE
        diagnostic = Counters(receiving.Stop(), client);
#endif
        if (!found || destination.Length != file.Length ||
            !file.AsSpan().SequenceEqual(destination.GetBuffer().AsSpan(0, file.Length)))
            throw new InvalidDataException("Incomplete or corrupt transfer");
        await client.CloseAsync();
        samples.Sort();
        double P(double p) => samples.Count == 0 ? double.NaN : samples[(int)Math.Ceiling(p * samples.Count) - 1];
        Console.WriteLine($"role=get protocol={args[1]} bytes={file.Length} chunkKiB={chunkKiB} window={window} " +
            $"seconds={timer.Elapsed.TotalSeconds:F4} Mbit/s={8e-6 * file.Length / timer.Elapsed.TotalSeconds:F2} " +
            $"firstMs={first:F2} maxGapMs={maxGap:F2} cpuMs={cpu:F1} shots={samples.Count} " +
            $"replyMs={P(.50):F3}/{P(.95):F3}/{P(.99):F3} verified=true{diagnostic}");
        return 0;
    }

#if EMI_PROFILE
    private static string Counters(ProfileSnapshot result, Client client)
    {
        var metrics = result.Connections.Single(c => c.ClientId == client.Id);
        string data = $" writes={metrics.Writes} wire={metrics.WireBytes} errors={metrics.SendErrors}";
        if (metrics.Datagram is { } udp)
            data += $" rto={udp.TimerRetries} feedback={udp.FeedbackRetries} duplicates={udp.DuplicatePackets}" +
                $" acks={udp.Acks} lastRttMs={udp.RttMs:F3} maxDatagram={udp.CurrentSend}";
        return data;
    }
#endif
}
