using System.Globalization;
using System.Text;

namespace RocksDb.Managed.Cloud;

/// <summary>
/// The <c>{prefix}eNNNNNN/PENDING-DELETES</c> object: the deletes a writer still has waiting for
/// <see cref="CloudStorageOptions.FileDeletionDelay"/>, each with how long it has waited, so that the next writer can count
/// that time instead of starting the wait over. Text, one delete per line after a version line:
/// <code>
/// v1
/// 41250 db/e000012/000345.sst
/// </code>
/// The age is in milliseconds, measured on the writing process's own clock when the record was written. A reader treats
/// it as a lower bound of the age when it reads the record, so no clock is compared across machines.
/// </summary>
internal static class PendingDeletesRecord
{
    private const string Version = "v1";

    public static byte[] Encode(Dictionary<string, long> since, TimeProvider clock)
    {
        long now = clock.GetTimestamp();
        var sb = new StringBuilder(Version.Length + 1 + since.Count * 48);
        sb.Append(Version).Append('\n');
        foreach (KeyValuePair<string, long> e in since)
        {
            long ms = (long)clock.GetElapsedTime(e.Value, now).TotalMilliseconds;
            if (ms < 0) ms = 0;
            sb.Append(ms.ToString(CultureInfo.InvariantCulture)).Append(' ').Append(e.Key).Append('\n');
        }
        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    /// <summary>
    /// Returns object key -> timestamp (on the reader's clock, <paramref name="frequency"/> ticks per second) the delete has
    /// been waiting since; <paramref name="readAt"/> is a timestamp taken after the record was read. An unknown version or a
    /// malformed line is skipped (those deletes just wait the whole delay again).
    /// </summary>
    public static Dictionary<string, long>? Decode(ReadOnlySpan<byte> data, long readAt, long frequency)
    {
        string text = Encoding.UTF8.GetString(data);
        string[] lines = text.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        if (lines.Length == 0 || lines[0] != Version) return null;
        var result = new Dictionary<string, long>(lines.Length - 1, StringComparer.Ordinal);
        for (int i = 1; i < lines.Length; i++)
        {
            string line = lines[i];
            int space = line.IndexOf(' ', StringComparison.Ordinal);
            if (space <= 0 || space == line.Length - 1) continue;
            if (!long.TryParse(line.AsSpan(0, space), NumberStyles.None, CultureInfo.InvariantCulture, out long ms)) continue;
            // Bound the age so that the tick conversion cannot overflow.
            if (ms > (long)TimeSpan.FromDays(1).TotalMilliseconds) ms = (long)TimeSpan.FromDays(1).TotalMilliseconds;
            long ticks = (long)(ms / 1000.0 * frequency);
            result[line[(space + 1)..]] = readAt - ticks;
        }
        return result;
    }
}
