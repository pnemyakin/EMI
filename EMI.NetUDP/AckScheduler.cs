using System;
using System.Collections.Generic;
using EMI.Timing;
using System.Threading;

namespace EMI.NetUDP;

/// <summary>One worker for all connections. Receivers still ACK full groups inline.</summary>
internal static class AckScheduler
{
    private static readonly object Gate = new();
    private static List<NetUDPClient> _waiting = [];
    private static bool _running;
    private const int Interval = 2;

    internal static void Schedule(NetUDPClient client)
    {
        lock (Gate)
        {
            _waiting.Add(client);
            if (!_running)
            {
                var worker = new Thread(Run) { IsBackground = true, Name = "EMI UDP ACK" };
                worker.UnsafeStart();
                _running = true;
            }
            else if (_waiting.Count == 1) Monitor.Pulse(Gate);
        }
    }

    private static void Run()
    {
        var ready = new List<NetUDPClient>();
        using var timer = OperatingSystem.IsWindowsVersionAtLeast(10, 0, 17134) ? new WindowsDeadline() : null;
        while (true)
        {
            lock (Gate)
            {
                // No periodic wakeups when the transport is idle. Stop the worker after a quiet period.
                if (_waiting.Count == 0) Monitor.Wait(Gate, 10000);
                if (_waiting.Count == 0) { _running = false; return; }
            }
            if (timer != null && timer.Arm(TimeSpan.FromMilliseconds(Interval))) timer.WaitOne();
            else Thread.Sleep(Interval);
            lock (Gate) (ready, _waiting) = (_waiting, ready);
            foreach (var client in ready)
            {
                try { client.FlushTail(); }
                catch (Exception ex)
                {
                    // A failing transport or application disconnect handler cannot stop the other peers.
                    try { client.Disconnect(ex.Message); } catch { }
                }
            }
            ready.Clear();
        }
    }
}
