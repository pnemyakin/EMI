using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using EMI;
using EMI.NetTCP;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass]
public sealed class TcpClockTests
{
    // Throttle actual TCP segments, preserving order and backpressure. Record only pongs
    // whose matching probe also crossed the proxy after the first large segment.
    private sealed class Pipe
    {
        private readonly ConcurrentDictionary<long, byte> _probes = new();
        private int _remaining;
        private long _start;
        internal volatile bool Blackhole;
        internal int Responses;
        internal TimeSpan Duration;

        public async Task Pump(NetworkStream from, NetworkStream to, Pipe opposite, CancellationToken token)
        {
            var frame = new byte[16384 + 10];
            try
            {
                while (true)
                {
                    await from.ReadExactlyAsync(frame.AsMemory(0, 2), token);
                    int prefix = BinaryPrimitives.ReadUInt16LittleEndian(frame);
                    int count = prefix & 0x3fff;
                    int kind = prefix >> 14;
                    int header = kind switch { 0 => 2, 1 => 10, 2 => 6, _ => throw new InvalidDataException() };
                    await from.ReadExactlyAsync(frame.AsMemory(2, header + count - 2), token);
                    if (Blackhole) continue;
                    if (kind == 1)
                    {
                        _start = Stopwatch.GetTimestamp();
                        Volatile.Write(ref _remaining, BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(6)));
                    }
                    if (kind != 0)
                    {
                        await Task.Delay(6, token);
                        if (Interlocked.Add(ref _remaining, -count) == 0) Duration = Stopwatch.GetElapsedTime(_start);
                    }
                    else if (count == 17 && frame[2] == 4 && Volatile.Read(ref opposite._remaining) > 0)
                        opposite._probes.TryAdd(BinaryPrimitives.ReadInt64LittleEndian(frame.AsSpan(11)), 0);
                    else if (count == 33 && frame[2] == 5 && _remaining > 0 &&
                        _probes.TryRemove(BinaryPrimitives.ReadInt64LittleEndian(frame.AsSpan(11)), out _))
                        ++Responses;

                    await to.WriteAsync(frame.AsMemory(0, header + count), token);
                }
            }
            catch (Exception ex) when (ex is IOException or OperationCanceledException or ObjectDisposedException) { }
        }
    }

    [DataTestMethod, Timeout(35000)]
    [DataRow(PingMode.Basic)]
    [DataRow(PingMode.TimeSync)]
    public async Task ProbesTravelDuringBothSlowTransfersAndDetectBlackhole(PingMode mode)
    {
        const int port = 42318;
        var options = Quiet with { PingMode = mode, PingPollingInterval = TimeSpan.FromMilliseconds(50),
            PingTimeout = TimeSpan.FromMilliseconds(900) };
        await using var server = new Server(NetTCPService.Service, Config, options);
        server.Start($"127.0.0.1#{port}");
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Server.ReceiveBufferSize = 65536;
        listener.Start();
        await using var client = new Client(NetTCPService.Service, Config, options);
        var connecting = client.Connect($"127.0.0.1#{((IPEndPoint)listener.LocalEndpoint).Port}");
        using var front = await listener.AcceptTcpClientAsync();
        using var back = new TcpClient { ReceiveBufferSize = 65536 };
        await back.ConnectAsync(IPAddress.Loopback, port);
        front.NoDelay = back.NoDelay = true;
        using var stop = new CancellationTokenSource();
        var up = new Pipe();
        var down = new Pipe();
        var pumps = Task.WhenAll(up.Pump(front.GetStream(), back.GetStream(), down, stop.Token),
            down.Pump(back.GetStream(), front.GetStream(), up, stop.Token));
        try
        {
            await connecting;
            var peer = await server.Accept();
            var data = new byte[1536 * 1024];
            new Random(200).NextBytes(data);
            foreach (var (sender, receiver, direction) in new[] { (client, peer, up), (peer, client, down) })
            {
                var done = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                void OnData(ReadOnlyMemory<byte> packet) => done.TrySetResult(packet.Span.SequenceEqual(data));
                receiver.PacketReceived += OnData;
                await sender.SendPacketAsync(data);
                var result = await Task.WhenAny(done.Task, sender.Completion, receiver.Completion);
                Console.WriteLine($"{mode}: {direction.Responses} matched replies during {direction.Duration.TotalMilliseconds} ms");
                Assert.AreSame(done.Task, result, $"{sender.DisconnectReason} {receiver.DisconnectReason}");
                Assert.IsTrue(await done.Task);
                receiver.PacketReceived -= OnData;
                Assert.IsTrue(direction.Duration > options.PingTimeout);
                Assert.IsTrue(direction.Responses > 0);
                Assert.IsNotNull(receiver.Clock.RoundTrip);
                Assert.IsTrue(client.IsConnect && peer.IsConnect);
            }

            down.Blackhole = true;
            for (int i = 0; client.IsConnect && i < 150; ++i)
            {
                try { await client.SendPacketAsync(new byte[8]); }
                catch (IOException) when (!client.IsConnect) { break; }
                await Task.Delay(15);
            }
            await client.Completion.WaitAsync(TimeSpan.FromSeconds(4));
            Assert.AreEqual(DisconnectCode.Timeout, client.DisconnectReason!.Code);
            Assert.AreEqual(DisconnectSource.Local, client.DisconnectReason.Source);
        }
        finally { stop.Cancel(); await pumps; }
    }
}
