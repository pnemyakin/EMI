using System.Diagnostics;
using EMI.NetUDP;
using EMI.NGC;

internal static class Timing
{
    internal static string Range(IEnumerable<double> observations)
    {
        var values = observations.Order().ToArray();
        if (values.Length == 0) return "n/a";
        double P(double p) => values[(int)Math.Ceiling(p * values.Length) - 1];
        return $"{P(.50):F3}/{P(.95):F3}/{P(.99):F3}";
    }

    public static async Task Run(string address, CancellationToken token)
    {
#if EMI_PROFILE
        long before = Stopwatch.GetTimestamp(), previous = before, step = long.MaxValue;
        const int repeats = 1000000;
        for (int i = 0; i < repeats; ++i)
        {
            long now = Stopwatch.GetTimestamp();
            if (now > previous) step = Math.Min(step, now - previous);
            previous = now;
        }
        Console.WriteLine($"frequency={Stopwatch.Frequency} clockMinNs={step * 1e9 / Stopwatch.Frequency:F2} readAndLoopNs={Stopwatch.GetElapsedTime(before).TotalNanoseconds / repeats:F2}");
        var server = new NetUDPServer { MTU = 1400 };
        var client = new NetUDPClient();
        client.SetMTU(1400);
        server.StartServer(address);
        try
        {
            if (!await client.Connect(address, token)) throw new IOException("Cannot connect");
            var peer = (NetUDPClient)await server.AcceptClient(token);
            INGCArray data = new EasyArray(new byte[64]);
            async Task<double> Burst(int count)
            {
                for (int i = 0; i < count; ++i) await client.Send(data, true, token);
                long sent = Stopwatch.GetTimestamp();
                for (int i = 0; i < count; ++i) (await peer.AcceptPacket(128, token)).Dispose();
                // Waiting with Task.Delay would add timer granularity to the round trip.
                while (client.Outstanding != 0)
                {
                    token.ThrowIfCancellationRequested();
                    Thread.Yield();
                }
                return Stopwatch.GetElapsedTime(sent).TotalMilliseconds;
            }
            await Burst(16);
            var results = new List<string>();
            for (int size = 1; size <= 16; ++size)
            {
                var delay = new double[24];
                var ack = new double[delay.Length];
                for (int i = 0; i < delay.Length; ++i)
                {
                    // Start immediately after a known ACK so idle time cannot trigger an early flush.
                    await Burst(16);
                    ack[i] = await Burst(size);
                    delay[i] = peer.Datagram.LastAckDelayMs!.Value;
                }
                results.Add($"tail={size} receiverDelayMs={Range(delay)} confirmationMs={Range(ack)}");
            }
            foreach (var result in results) Console.WriteLine(result);
            Console.WriteLine($"acks={peer.Datagram.Acks} rto={client.Datagram.TimerRetries} feedback={client.Datagram.FeedbackRetries}");
        }
        finally { client.Disconnect(""); server.StopServer(); }
#else
        await Task.CompletedTask;
        throw new InvalidOperationException("Rebuild with -p:EmiProfile=true");
#endif
    }
}
