#if MEASURE_CYCLES
using System.ComponentModel;
using System.Runtime.InteropServices;

// Counter snapshots of this process and its synchronous tick thread.
// Timestamp boundaries and cycle counts have separate units.
internal static partial class WinCycles
{
    internal static (ulong Whole, ulong Sender) Read()
    {
        if (QueryProcessCycleTime(GetCurrentProcess(), out var process) == 0)
            throw new Win32Exception(Marshal.GetLastPInvokeError());
        if (QueryThreadCycleTime(GetCurrentThread(), out var thread) == 0)
            throw new Win32Exception(Marshal.GetLastPInvokeError());
        return (process, thread);
    }

    [LibraryImport("kernel32.dll")]
    private static partial nint GetCurrentProcess();

    [LibraryImport("kernel32.dll")]
    private static partial nint GetCurrentThread();

    [LibraryImport("kernel32.dll", SetLastError = true)]
    private static partial int QueryProcessCycleTime(nint process, out ulong cycles);

    [LibraryImport("kernel32.dll", SetLastError = true)]
    private static partial int QueryThreadCycleTime(nint thread, out ulong cycles);
}
#endif
