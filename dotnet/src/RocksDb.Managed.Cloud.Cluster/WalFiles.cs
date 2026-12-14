using Microsoft.Win32.SafeHandles;
using RocksDb.Managed.Db;

namespace RocksDb.Managed.Cloud.Cluster;

/// <summary>WAL files of a local database directory: listing, reading and positional writes of raw bytes.</summary>
internal static class WalFiles
{
    public static string PathOf(string dir, ulong log) => Path.Combine(dir, FileNames.LogFileName(log));

    /// <summary>The WAL files in <paramref name="dir"/>, oldest first.</summary>
    public static List<WalFileState> List(string dir)
    {
        var result = new List<WalFileState>();
        if (!Directory.Exists(dir)) return result;
        foreach (string path in Directory.EnumerateFiles(dir, "*.log"))
        {
            if (!FileNames.TryParseFileName(Path.GetFileName(path), out ulong n, out FileType t) || t != FileType.WalFile) continue;
            try
            {
                result.Add(new WalFileState(n, new FileInfo(path).Length));
            }
            catch (IOException)
            {
                // deleted meanwhile
            }
        }
        result.Sort(static (a, b) => a.LogNumber.CompareTo(b.LogNumber));
        return result;
    }

    public static WalPosition End(List<WalFileState> files) => files.Count == 0 ? WalPosition.Zero : new WalPosition(files[^1].LogNumber, files[^1].Size);

    public static WalPosition End(WalFileState[] files) => files.Length == 0 ? WalPosition.Zero : new WalPosition(files[^1].LogNumber, files[^1].Size);

    /// <summary>Reads up to <paramref name="buffer"/>.Length bytes at <paramref name="offset"/>; 0 when the file is gone or ends there.</summary>
    public static int Read(string dir, ulong log, long offset, Span<byte> buffer)
    {
        try
        {
            using SafeFileHandle h = File.OpenHandle(PathOf(dir, log), FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            int total = 0;
            while (total < buffer.Length)
            {
                int n = RandomAccess.Read(h, buffer[total..], offset + total);
                if (n == 0) break;
                total += n;
            }
            return total;
        }
        catch (FileNotFoundException)
        {
            return 0;
        }
    }

    /// <summary>Writes <paramref name="data"/> at <paramref name="offset"/> (creating the file); returns the file size afterwards.</summary>
    public static long Write(string dir, ulong log, long offset, ReadOnlySpan<byte> data, bool sync)
    {
        using SafeFileHandle h = File.OpenHandle(PathOf(dir, log), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.ReadWrite | FileShare.Delete);
        if (!data.IsEmpty)
        {
            RandomAccess.Write(h, data, offset);
            if (sync) RandomAccess.FlushToDisk(h);
        }
        return RandomAccess.GetLength(h);
    }

    public static long SizeOf(string dir, ulong log)
    {
        string p = PathOf(dir, log);
        return File.Exists(p) ? new FileInfo(p).Length : 0;
    }

    public static void DeleteAll(string dir)
    {
        foreach (WalFileState f in List(dir)) File.Delete(PathOf(dir, f.LogNumber));
    }

    public static void DeleteOlderThan(string dir, ulong log)
    {
        foreach (WalFileState f in List(dir))
        {
            if (f.LogNumber < log) File.Delete(PathOf(dir, f.LogNumber));
        }
    }
}
