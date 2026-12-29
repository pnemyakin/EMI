using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using EMI;
using EMI.NetUDP;
using EMI.Replication;
using EMI.Timing;
using SmartPackager;

// --rtt 100 [--mode guaranteed|latest] [--seconds 20] [--warmup 3] [--loss 3] [--seed 7] [--window 4] [--port 42433]
internal static class RttProbe
{
    private const int Objects = 40, Hz = 30, Frames = 60;

    internal static async Task Run(string[] args)
    {
        int rtt = 100, seconds = 20, warmup = 3, seed = 7, window = 4, port = 42433;
        string mode = "guaranteed";
        int[] losses = [0, 3, 10];
        for (int i = 0; i < args.Length; i += 2)
        {
            if (args[i] == "--mode" && i + 1 < args.Length && args[i + 1] is "guaranteed" or "latest")
            {
                mode = args[i + 1];
                continue;
            }
            if (i + 1 >= args.Length || !int.TryParse(args[i + 1], out int value))
                throw new ArgumentException($"Missing or invalid value for {args[i]}");
            switch (args[i])
            {
                case "--rtt" when value is >= 1 and <= 1000: rtt = value; break;
                case "--seconds" when value is >= 1 and <= 600: seconds = value; break;
                case "--warmup" when value is >= 1 and <= 60: warmup = value; break;
                case "--loss" when value is >= 0 and <= 50: losses = [value]; break;
                case "--window" when value is >= 1 and <= 64: window = value; break;
                case "--seed" when value >= 0: seed = value; break;
                case "--port" when value is >= 1024 and <= 65535: port = value; break;
                default: throw new ArgumentException($"Invalid option {args[i]} {value}");
            }
        }

        Console.WriteLine("mode,rttMs,lossPercent,seed,window,seconds,warmup,objects,sourceHz,clientHz,updatesPerObjectHz," +
            "arrivalP50ms,arrivalP95ms,arrivalP99ms,ageP50ms,ageP95ms,ageP99ms,convergenceMs,confirmedMs," +
            "proxyRttMs,upPackets,upLost,downPackets,downLost");
        foreach (int loss in losses)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(seconds + warmup + 50));
            var token = timeout.Token;
            var schema = new ReplicaSchema<int, long>("probe.rtt", Packager.Create<int>(), Packager.Create<long>());
            if (mode == "latest") schema = schema.WithLatestUpdates();
            var config = NetworkConfiguration.Create(schema);
            var options = new NetworkOptions { PingMode = PingMode.Off };
            await using var server = new Server(NetUDPService.Service, config, options);
            using var host = schema.Host(server, new() { Mode = Publication.Interval, Interval = TimeSpan.FromMilliseconds(33),
                MaxInFlightBatches = window });
            server.Start($"127.0.0.1#{port}");
            await using var route = new Route(port, rtt, seed);
            await using var client = new Client(NetUDPService.Service, config, options);
            if (!await client.Connect($"127.0.0.1#{route.Port}", token)) throw new IOException("Connect failed");
            var peer = await server.Accept(token);
            await using var copies = schema.Receiver(client);
            await copies.ConnectAsync(token);
            var keys = new EntityKey[Objects];
            var last = new long[Objects];
            long stamp = Stopwatch.GetTimestamp();
            for (int i = 0; i < Objects; i++)
            {
                keys[i] = host.Replicate(i, stamp);
                last[i] = stamp;
            }
            bool Matches(long expected)
            {
                for (int i = 0; i < Objects; ++i)
                    if (!copies.TryGet(keys[i].Id, out var item) || item.Key != keys[i] ||
                        item.Creation != i || item.State != expected) return false;
                return true;
            }
            async Task Until(Func<bool> done)
            {
                while (!done())
                {
                    route.Check();
                    if (!peer.IsConnect || !client.IsConnect) throw new IOException("Disconnected during probe");
                    await Task.Delay(5, token);
                }
            }

            // Handshake and Show are outside the measured workload. Apply independent
            // losses in BOTH directions through warmup, sampling, convergence and Destroy.
            await Until(() => Matches(stamp));
            route.Loss = loss;
            var arrivals = new List<double>(seconds * Objects * Hz);
            var ages = new List<double>(seconds * Objects * Frames);
            int produced = 0, sampled = 0;
            void Measure()
            {
                using var timer = Timer();
                int nextWrite = 0, nextFrame = 0;
                bool measured = false;
                long start = Stopwatch.GetTimestamp();
                while (true)
                {
                    Wait(timer, TimeSpan.FromMilliseconds(2));
                    token.ThrowIfCancellationRequested();
                    route.Check();
                    long now = Stopwatch.GetTimestamp();
                    double elapsed = Stopwatch.GetElapsedTime(start, now).TotalSeconds;
                    if (elapsed >= seconds + warmup) break;
                    if (!measured && elapsed >= warmup)
                    {
                        measured = true;
                        route.Up.Reset();
                        route.Down.Reset();
                    }
                    // Absolute deadlines avoid drifting or generating catch-up bursts after a stall.
                    int write = (int)(elapsed * Hz), frame = (int)(elapsed * Frames);
                    if (write >= nextWrite)
                    {
                        stamp = now;
                        foreach (var key in keys) host.Set(key, stamp);
                        nextWrite = write + 1;
                        if (measured) ++produced;
                    }
                    bool sample = frame >= nextFrame;
                    if (sample)
                    {
                        nextFrame = frame + 1;
                        if (measured) ++sampled;
                    }
                    for (int i = 0; i < Objects; ++i)
                    {
                        if (!copies.TryGet(keys[i].Id, out var value) || value.State < last[i] || value.State > stamp)
                            throw new InvalidDataException("Missing, stale or invalid replica");
                        // Timestamp the first observation of each new state. Also sample the visible
                        // state at 60 Hz even when unchanged, so long delivery gaps count in its age.
                        bool changed = value.State != last[i];
                        last[i] = value.State;
                        if (!measured || !sample && !changed) continue;
                        double age = Stopwatch.GetElapsedTime(value.State, now).TotalMilliseconds;
                        if (changed) arrivals.Add(age);
                        if (sample) ages.Add(age);
                    }
                }
            }
            await Task.Factory.StartNew(Measure, token, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            var up = route.Up.Stats;
            var down = route.Down.Stats;
            await Until(() => Matches(stamp));
            double convergence = Stopwatch.GetElapsedTime(stamp).TotalMilliseconds;
            // Seeing the last preview does not prove that the reliable final update
            // was acknowledged. Let the normal quiet timer run before removing objects.
            await Until(() => host.PendingCount(peer) == 0 && peer.Load.PendingReplies == 0 && Matches(stamp));
            double confirmed = Stopwatch.GetElapsedTime(stamp).TotalMilliseconds;
            foreach (var key in keys) host.Destroy(key);
            await Until(() => copies.Count == 0 && peer.Load.PendingReplies == 0);
            route.Loss = 0;
            if (arrivals.Count == 0 || ages.Count == 0) throw new InvalidDataException("Empty sample");
            Console.WriteLine($"{mode},{rtt},{loss},{seed},{window},{seconds},{warmup},{Objects}," +
                $"{(double)produced / seconds:F1},{(double)sampled / seconds:F1},{(double)arrivals.Count / Objects / seconds:F2}," +
                $"{Percentiles(arrivals)},{Percentiles(ages)},{convergence:F1},{confirmed:F1}," +
                $"{up.Delay + down.Delay:F1},{up.Packets},{up.Lost},{down.Packets},{down.Lost}");
        }
    }

    private static string Percentiles(List<double> values)
    {
        values.Sort();
        double At(int percent) => values[(int)Math.Ceiling(values.Count * percent / 100.0) - 1];
        return $"{At(50):F1},{At(95):F1},{At(99):F1}";
    }

    // Process-local timer to avoid rounding delays to coarse Windows clock ticks.
    private static WindowsDeadline? Timer() =>
        OperatingSystem.IsWindowsVersionAtLeast(10, 0, 17134) ? new WindowsDeadline() : null;

    private static void Wait(WindowsDeadline? timer, TimeSpan due)
    {
        if (timer != null && timer.Arm(due)) timer.WaitOne();
        else Thread.Sleep(Math.Max(1, (int)Math.Ceiling(due.TotalMilliseconds)));
    }

    // Every UDP datagram has the same one-way delay, so a single FIFO suffices.
    private sealed class Route : IAsyncDisposable
    {
        internal sealed class Direction(int seed)
        {
            private readonly Random _random = new(seed);
            private int _packets, _lost, _sent;
            private long _ticks;
            private double _initialDelay = double.NaN;
            private double Delay => _sent == 0 ? _initialDelay : _ticks * 1000d / Stopwatch.Frequency / _sent;

            internal bool Drop(int loss)
            {
                lock (this)
                {
                    ++_packets;
                    if (loss == 0 || _random.NextDouble() * 100 >= loss) return false;
                    ++_lost;
                    return true;
                }
            }

            internal void Forwarded(long elapsed)
            {
                lock (this) { ++_sent; _ticks += elapsed; }
            }

            internal void Reset()
            {
                lock (this)
                {
                    // A stream of fast updates may have no reverse traffic in the sample.
                    // In that case use the measured handshake/warmup delay for that direction.
                    _initialDelay = Delay;
                    _packets = _lost = _sent = 0;
                    _ticks = 0;
                }
            }

            internal (int Packets, int Lost, double Delay) Stats
            {
                get { lock (this) return (_packets, _lost, Delay); }
            }
        }

        private readonly Socket _socket = new(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        private readonly CancellationTokenSource _stop = new();
        private readonly BlockingCollection<(byte[] Data, IPEndPoint Endpoint, long Start, Direction Path)> _queue = new(2048);
        private readonly Task _receiver, _sender;
        internal volatile int Loss;
        internal readonly Direction Up, Down;
        internal int Port => ((IPEndPoint)_socket.LocalEndPoint!).Port;

        internal Route(int port, int rtt, int seed)
        {
            Up = new(seed);
            Down = new(seed ^ 0x59278F);
            // Ignore ICMP port-unreachable responses to delayed packets during client teardown.
            if (OperatingSystem.IsWindows())
                _socket.IOControl(unchecked((int)0x9800000C), new byte[4], null); // SIO_UDP_CONNRESET
            _socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            _receiver = Receive(new(IPAddress.Loopback, port));
            _sender = Task.Factory.StartNew(() => Forward(rtt * Stopwatch.Frequency / 2000),
                CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        }

        private async Task Receive(IPEndPoint server)
        {
            IPEndPoint? client = null;
            var buffer = new byte[65536];
            while (true)
            {
                var packet = await _socket.ReceiveFromAsync(buffer, SocketFlags.None, server, _stop.Token);
                long received = Stopwatch.GetTimestamp();
                var src = (IPEndPoint)packet.RemoteEndPoint;
                bool outgoing = src.Equals(server);
                if (!outgoing) client ??= src;
                if (client == null || !outgoing && !src.Equals(client)) continue;
                Direction path = outgoing ? Down : Up;
                if (path.Drop(Loss)) continue;
                if (!_queue.TryAdd((buffer[..packet.ReceivedBytes], outgoing ? client : server, received, path)))
                    throw new IOException("Relay capacity exceeded");
            }
        }

        private void Forward(long delay)
        {
            using var timer = Timer();
            foreach (var packet in _queue.GetConsumingEnumerable(_stop.Token))
            {
                long deadline = packet.Start + delay;
                long now;
                while ((now = Stopwatch.GetTimestamp()) < deadline)
                    Wait(timer, Stopwatch.GetElapsedTime(now, deadline));
                _socket.SendTo(packet.Data, packet.Endpoint);
                packet.Path.Forwarded(now - packet.Start);
            }
        }

        internal void Check()
        {
            if (_receiver.IsFaulted) _receiver.GetAwaiter().GetResult();
            if (_sender.IsFaulted) _sender.GetAwaiter().GetResult();
        }

        public async ValueTask DisposeAsync()
        {
            _stop.Cancel();
            try { await Task.WhenAll(_receiver, _sender); }
            catch (OperationCanceledException) { }
            finally
            {
                _socket.Dispose();
                _queue.Dispose();
                _stop.Dispose();
            }
        }
    }
}
