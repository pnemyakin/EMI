using System.Diagnostics;
using System.Runtime.InteropServices;

// Per-thread values are local to this process. Per-logical-CPU counters cover the whole Windows host.
internal sealed partial class Cpu : IDisposable
{
    private readonly Process _process = Process.GetCurrentProcess();
    private readonly Dictionary<int, double> _start;
    private readonly double _cpu;
    private readonly List<IntPtr> _counters = [];
    private readonly List<double> _late = [];
    private readonly CancellationTokenSource _stop = new();
    private readonly Task _timer;
    private readonly IntPtr _query;

    [StructLayout(LayoutKind.Sequential)]
    private struct Counter { public int Status; public double Value; }

    [LibraryImport("pdh.dll", EntryPoint = "PdhOpenQueryW")]
    private static partial uint Open(IntPtr source, UIntPtr data, out IntPtr query);

    [LibraryImport("pdh.dll", EntryPoint = "PdhAddEnglishCounterW", StringMarshalling = StringMarshalling.Utf16)]
    private static partial uint Add(IntPtr query, string name, UIntPtr data, out IntPtr counter);

    [LibraryImport("pdh.dll", EntryPoint = "PdhCollectQueryData")]
    private static partial uint Sample(IntPtr query);

    [LibraryImport("pdh.dll", EntryPoint = "PdhGetFormattedCounterValue")]
    private static partial uint Read(IntPtr counter, int format, IntPtr type, out Counter value);

    [LibraryImport("pdh.dll", EntryPoint = "PdhCloseQuery")]
    private static partial uint Close(IntPtr query);

    internal Cpu()
    {
        if (OperatingSystem.IsWindows() && Open(IntPtr.Zero, UIntPtr.Zero, out _query) == 0)
        {
            for (int i = 0; i < Environment.ProcessorCount; ++i)
                if (Add(_query, $@"\Processor({i})\% Processor Time", UIntPtr.Zero, out var counter) == 0)
                    _counters.Add(counter);
            if (Sample(_query) != 0) _counters.Clear();
        }
        _start = Threads();
        _timer = Timer();
        _cpu = _process.TotalProcessorTime.TotalMilliseconds;
    }

    private Dictionary<int, double> Threads()
    {
        var times = new Dictionary<int, double>();
        _process.Refresh();
        foreach (ProcessThread t in _process.Threads)
        {
            try { times[t.Id] = t.TotalProcessorTime.TotalMilliseconds; }
            catch (Exception ex) when (ex is InvalidOperationException or System.ComponentModel.Win32Exception) { }
            finally { t.Dispose(); }
        }
        return times;
    }

    private async Task Timer()
    {
        try
        {
            while (true)
            {
                long t = Stopwatch.GetTimestamp();
                await Task.Delay(10, _stop.Token);
                _late.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds - 10);
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
    }

    internal async Task<string> Finish()
    {
        double cpu = _process.TotalProcessorTime.TotalMilliseconds - _cpu;
        _stop.Cancel();
        await _timer;
        var threads = Threads().Select(e => (e.Key, Ms: e.Value - _start.GetValueOrDefault(e.Key)))
            .Where(e => e.Ms > 0).OrderByDescending(e => e.Ms);
        var cores = new List<string>();
        if (_query != IntPtr.Zero && Sample(_query) == 0)
            foreach (var counter in _counters)
                cores.Add(Read(counter, 0x200, IntPtr.Zero, out var value) == 0 && value.Status is 0 or 1
                    ? value.Value.ToString("F0") : "?");
        return $"cpuMs={cpu:F1} threadsMs=[{string.Join(',', threads.Select(t => $"{t.Key}={t.Ms:F1}"))}] " +
            $"hostCorePct=[{string.Join(',', cores)}] wakeLateMs={Timing.Range(_late)}";
    }

    public void Dispose()
    {
        _stop.Cancel();
        _stop.Dispose();
        if (_query != IntPtr.Zero) Close(_query);
        _process.Dispose();
    }
}
