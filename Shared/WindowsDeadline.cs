using System;
using System.Runtime.InteropServices;
using System.Threading;
using Microsoft.Win32.SafeHandles;

namespace EMI.Timing;

// A process-local, relative timer. Does not change the system timer resolution.
internal sealed partial class WindowsDeadline : WaitHandle
{
    internal WindowsDeadline() => SafeWaitHandle = new SafeWaitHandle(
        CreateWaitableTimerExW(IntPtr.Zero, IntPtr.Zero, 2, 0x00100002), ownsHandle: true);

    internal bool Arm(TimeSpan delay)
    {
        long relative = -Math.Max(1L, delay.Ticks);
        return !SafeWaitHandle.IsInvalid &&
            SetWaitableTimer(SafeWaitHandle, in relative, 0, IntPtr.Zero, IntPtr.Zero, 0) != 0;
    }

    [LibraryImport("kernel32.dll")]
    private static partial IntPtr CreateWaitableTimerExW(IntPtr attributes, IntPtr name, uint flags, uint access);

    [LibraryImport("kernel32.dll")]
    private static partial int SetWaitableTimer(SafeWaitHandle handle, in long dueTime, int period,
        IntPtr routine, IntPtr state, int resume);
}
