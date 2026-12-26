using System.Diagnostics;
using EMI;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass]
public sealed class ClockTests
{
    private static readonly NetworkOptions Rapid = Quiet with
    {
        PingPollingInterval = TimeSpan.FromMilliseconds(20), PingTimeout = TimeSpan.FromMilliseconds(350)
    };

    [TestMethod, Timeout(15000)]
    public async Task IdleOffWithAndWithoutKeepAlive()
    {
        await using (var p = new Pair(Rapid))
        {
            await p.Open();
            await Task.Delay(480);
            Assert.AreEqual(0, p.Link.Sent.Count + p.Link.Peer.Sent.Count);
            Assert.IsNull(p.Local.Clock.RoundTrip);
            using var m = IMovementRpc.Bind(p.Peer, new Movement());
            await p.Proxy.Open();
        }
        await using (var p = new Pair(Rapid, Rapid with { RequireKeepAlive = true }))
        {
            await p.Open();
            Assert.IsTrue(p.Local.Settings.KeepAlive && p.Peer.Settings.KeepAlive);
            await Until(() => p.Link.Sent.Count >= 3);
            Assert.IsNull(p.Local.Clock.RoundTrip);
            p.Link.Peer.Intercept = _ => true;
            await p.Local.Completion.WaitAsync(TimeSpan.FromSeconds(4));
            Assert.AreEqual(DisconnectCode.Timeout, p.Local.DisconnectReason!.Code);
            Assert.IsNull(p.Local.Clock.RoundTrip);
        }
    }

    private sealed class SkewedTime(double seconds, double drift) : TimeProvider
    {
        private readonly long _start = Stopwatch.GetTimestamp();
        public override long GetTimestamp() => _start + (long)(seconds * Stopwatch.Frequency +
            (Stopwatch.GetTimestamp() - _start) * (1 + drift));
    }

    [TestMethod, Timeout(15000)]
    public async Task HighRttAsymmetryAndDelayedSamplesAcrossModeChanges()
    {
        var options = Rapid with { PingMode = PingMode.Basic, PingTimeout = TimeSpan.FromSeconds(2) };
        await using var p = new Pair(options, options with { TimeProvider = new SkewedTime(-47, .0003) });
        await p.Open();
        var link = p.Link;
        link.SendHook = async (data, _, token) =>
        {
            await Task.Delay(42, token);
            link.Deliver(data.ToArray());
        };
        byte[]? held = null;
        link.Peer.SendHook = async (data, _, token) =>
        {
            await Task.Delay(15, token);
            if (data.Length == 33) held = data.ToArray();
            link.Peer.Deliver(data.ToArray());
        };
        await Until(() => p.Local.Clock.RoundTrip != null);
        Assert.IsTrue(p.Local.Clock.RoundTrip > options.PingPollingInterval);
        Assert.IsNull(p.Local.Clock.ServerTime);
        await using var spectator = new Client(p.Loop.Service, Config, options with { SupportedPing = PingModes.Basic });
        await spectator.Connect("spectator");
        var other = await p.Server.Accept();
        await Assert.ThrowsExceptionAsync<NotSupportedException>(() => p.Server.SetPingModeAsync(other, PingMode.TimeSync));
        await p.Server.SetPingModeAsync(p.Peer, PingMode.TimeSync);
        await Until(() => p.Local.Clock.Ready && held != null);
        TimeSpan? previous = p.Local.Clock.ServerTime;
        double max = 0;
        for (int i = 0; i < 30; ++i)
        {
            var current = p.Local.Clock;
            Assert.IsTrue(current.ServerTime >= previous);
            Assert.IsNotNull(current.Jitter);
            max = Math.Max(max, Math.Abs((current.ServerTime!.Value - p.Peer.Clock.ServerTime!.Value).TotalMilliseconds));
            previous = current.ServerTime;
            await Task.Delay(10);
        }
        Console.WriteLine($"RTT {p.Local.Clock.RoundTrip!.Value.TotalMilliseconds:F3} ms, maximum time error {max:F3} ms");
        Assert.IsTrue(max < 95, $"time error = {max} ms");
        var old = held!;
        await p.Server.SetPingModeAsync(p.Peer, PingMode.Basic);
        link.Peer.Deliver(old);
        await Until(() => p.Local.Clock.RoundTrip != null);
        Assert.IsNull(p.Local.Clock.ServerTime);
        Assert.AreEqual(PingMode.Basic, spectator.Clock.Mode);
        await using var later = new Client(p.Loop.Service, Config, options);
        await later.Connect("new");
        Assert.AreEqual(PingMode.Basic, (await p.Server.Accept()).Clock.Mode);
    }

    [TestMethod, Timeout(15000)]
    public async Task LocalTrafficCannotKeepDeadRemoteAlive()
    {
        await using var p = new Pair(Rapid with { PingMode = PingMode.Basic });
        await p.Open();
        p.Link.Peer.Intercept = _ => true;
        for (int i = 0; i < 120 && p.Local.IsConnect; ++i)
        {
            try { await p.Local.SendPacketAsync(new byte[8]); }
            catch (IOException) when (!p.Local.IsConnect) { break; }
            await Task.Delay(10);
        }
        await p.Local.Completion.WaitAsync(TimeSpan.FromSeconds(4));
        Assert.AreEqual(DisconnectCode.Timeout, p.Local.DisconnectReason!.Code);
        Assert.AreEqual(DisconnectSource.Local, p.Local.DisconnectReason.Source);
    }
}
