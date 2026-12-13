using System.Diagnostics;
using System.Runtime.InteropServices;

namespace RocksDb.Managed.Cloud;

/// <summary>
/// A monotonic clock that keeps counting while the whole machine is suspended (a VM snapshot, a laptop asleep):
/// clock_gettime(CLOCK_BOOTTIME) on Linux and CLOCK_MONOTONIC on macOS, where it includes sleep. <see cref="Stopwatch"/>
/// (CLOCK_MONOTONIC on Linux) stops during suspend, so a deadline measured with it can be passed without noticing. Other
/// platforms fall back to <see cref="Stopwatch"/>. Only <see cref="GetTimestamp"/> and <see cref="TimestampFrequency"/>
/// are overridden: it measures elapsed time, nothing else.
/// </summary>
internal sealed partial class SuspendAwareClock : TimeProvider
{
    // CLOCK_BOOTTIME is 7 on Linux (every architecture); CLOCK_MONOTONIC is 6 on macOS (_CLOCK_MONOTONIC).
    private const int LinuxClockBootTime = 7;
    private const int MacClockMonotonic = 6;

    public static readonly SuspendAwareClock Instance = new();

    private readonly int _clockId = Probe();

    private SuspendAwareClock()
    {
    }

    /// <summary>struct timespec of the 64-bit and 32-bit ABIs (time_t and long are both pointer-sized there).</summary>
    [StructLayout(LayoutKind.Sequential)]
    private struct Timespec
    {
        public nint tv_sec;
        public nint tv_nsec;
    }

    [LibraryImport("libc", EntryPoint = "clock_gettime")]
    private static partial int clock_gettime(int clockId, out Timespec ts);

    /// <inheritdoc/>
    public override long TimestampFrequency => _clockId >= 0 ? 1_000_000_000L : Stopwatch.Frequency;

    /// <inheritdoc/>
    public override long GetTimestamp()
    {
        if (_clockId < 0) return Stopwatch.GetTimestamp();
        // Cannot fail once Probe succeeded with this clock id (EINVAL/EFAULT are the only errors).
        _ = clock_gettime(_clockId, out Timespec ts);
        return (long)ts.tv_sec * 1_000_000_000L + ts.tv_nsec;
    }

    private static int Probe()
    {
        int id = OperatingSystem.IsLinux() ? LinuxClockBootTime : OperatingSystem.IsMacOS() ? MacClockMonotonic : -1;
        if (id < 0) return -1;
        try
        {
            return clock_gettime(id, out _) == 0 ? id : -1;
        }
        catch (Exception e) when (e is DllNotFoundException or EntryPointNotFoundException)
        {
            return -1;
        }
    }
}
