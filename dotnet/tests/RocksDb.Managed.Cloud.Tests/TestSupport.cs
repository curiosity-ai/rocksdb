global using Microsoft.VisualStudio.TestTools.UnitTesting;
global using RocksDb.Managed;
global using RocksDb.Managed.Cloud;
using System.Text;

[assembly: Parallelize(Workers = 4, Scope = ExecutionScope.ClassLevel)]

namespace RocksDb.Managed.Cloud.Tests;

/// <summary>A temporary directory deleted on dispose.</summary>
internal sealed class TempDir : IDisposable
{
    public TempDir(string tag)
    {
        Path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "rocks-cloud-" + tag + "-" + Guid.NewGuid().ToString("N")[..10]);
        Directory.CreateDirectory(Path);
    }

    public string Path { get; }

    public string Sub(string name) => System.IO.Path.Combine(Path, name);

    public void Dispose()
    {
        try
        {
            Directory.Delete(Path, recursive: true);
        }
        catch (IOException)
        {
        }
    }
}

internal static class T
{
    public static byte[] K(int i) => Encoding.UTF8.GetBytes("key" + i.ToString("D8", System.Globalization.CultureInfo.InvariantCulture));

    public static byte[] V(int i, int round = 0) =>
        Encoding.UTF8.GetBytes("value-" + round.ToString(System.Globalization.CultureInfo.InvariantCulture) + "-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture) + new string('x', 100));

    public static void Fill(RocksDatabase db, int from, int count, int round = 0)
    {
        for (int i = from; i < from + count; i++) db.Put(K(i), V(i, round));
    }

    public static void AssertRange(RocksDatabase db, int from, int count, int round = 0)
    {
        for (int i = from; i < from + count; i++)
        {
            byte[]? v = db.Get(K(i));
            Assert.IsNotNull(v, "key " + i + " missing");
            CollectionAssert.AreEqual(V(i, round), v, "key " + i);
        }
    }

    public static DbOptions Options() => new()
    {
        CreateIfMissing = true,
    };

    public static ColumnFamilyOptions SmallBuffers() => new() { WriteBufferSize = 64 * 1024 };

    public static async Task<List<string>> KeysAsync(IObjectStore store, string prefix)
    {
        var keys = new List<string>();
        await foreach (ObjectMetadata o in store.ListAsync(prefix, CancellationToken.None)) keys.Add(o.Key);
        keys.Sort(StringComparer.Ordinal);
        return keys;
    }

    public static string UniquePrefix(string tag) => "test-" + tag + "-" + Guid.NewGuid().ToString("N")[..12] + "/";
}
