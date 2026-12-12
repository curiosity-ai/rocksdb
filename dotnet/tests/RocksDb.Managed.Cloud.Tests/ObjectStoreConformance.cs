using System.Text;

namespace RocksDb.Managed.Cloud.Tests;

/// <summary>
/// The <see cref="IObjectStore"/> contract the cloud file system relies on, checked against every implementation:
/// read-after-write, ranged reads at and past the end, conditional writes (create-only and compare-and-swap), listing by
/// prefix across pages, idempotent deletes, file transfers incl. multipart-sized files.
/// </summary>
public abstract class ObjectStoreConformance
{
    protected abstract IObjectStore? CreateStore();

    /// <summary>
    /// Null when the store enforces write preconditions; otherwise why it does not (an emulator gap), and the
    /// precondition checks report Inconclusive.
    /// </summary>
    protected virtual string? PreconditionsNotEnforcedReason => null;

    private void RequirePreconditions()
    {
        if (PreconditionsNotEnforcedReason is { } why) Assert.Inconclusive(why);
    }

    /// <summary>Size of the "large" file transfer test; providers use their multipart path above their threshold.</summary>
    protected virtual int LargeFileSize => 3 << 20;

    private IObjectStore Store()
    {
        IObjectStore? s = CreateStore();
        if (s is null) Assert.Inconclusive(GetType().Name + ": emulator endpoint not configured (see tools/cloud-emulators.sh)");
        return s!;
    }

    [TestMethod]
    public async Task PutGetMetadataAndRanges()
    {
        IObjectStore s = Store();
        string p = T.UniquePrefix("c");
        byte[] data = Encoding.ASCII.GetBytes("0123456789abcdef");
        string v1 = await s.PutAsync(p + "a", data, WriteCondition.None, CancellationToken.None);
        Assert.IsFalse(string.IsNullOrEmpty(v1));
        ObjectMetadata? m = await s.GetMetadataAsync(p + "a", CancellationToken.None);
        Assert.IsNotNull(m);
        Assert.AreEqual(16L, m.Value.Size);
        Assert.AreEqual(v1, m.Value.Version);
        (byte[] Data, string Version)? g = await s.GetAsync(p + "a", CancellationToken.None);
        CollectionAssert.AreEqual(data, g!.Value.Data);
        Assert.AreEqual(v1, g.Value.Version);

        byte[] buf = new byte[8];
        Assert.AreEqual(8, await s.ReadAsync(p + "a", 4, buf, CancellationToken.None));
        Assert.AreEqual("456789ab", Encoding.ASCII.GetString(buf));
        Assert.AreEqual(4, await s.ReadAsync(p + "a", 12, buf, CancellationToken.None), "short read at the end");
        Assert.AreEqual("cdef", Encoding.ASCII.GetString(buf, 0, 4));
        Assert.AreEqual(0, await s.ReadAsync(p + "a", 16, buf, CancellationToken.None), "read at the end");
        Assert.AreEqual(0, await s.ReadAsync(p + "a", 100, buf, CancellationToken.None), "read past the end");

        Assert.IsNull(await s.GetMetadataAsync(p + "missing", CancellationToken.None));
        Assert.IsNull(await s.GetAsync(p + "missing", CancellationToken.None));
        ObjectStoreException nf = await Assert.ThrowsExactlyAsync<ObjectStoreException>(async () =>
            await s.ReadAsync(p + "missing", 0, buf, CancellationToken.None));
        Assert.AreEqual(ObjectStoreErrorKind.NotFound, nf.Kind);
        await Cleanup(s, p);
    }

    [TestMethod]
    public async Task ConditionalWrites()
    {
        IObjectStore s = Store();
        RequirePreconditions();
        string p = T.UniquePrefix("cond");
        string v1 = await s.PutAsync(p + "x", "one"u8.ToArray(), WriteCondition.IfNotExists, CancellationToken.None);
        ObjectStoreException e = await Assert.ThrowsExactlyAsync<ObjectStoreException>(async () =>
            await s.PutAsync(p + "x", "two"u8.ToArray(), WriteCondition.IfNotExists, CancellationToken.None));
        Assert.AreEqual(ObjectStoreErrorKind.PreconditionFailed, e.Kind);

        string v2 = await s.PutAsync(p + "x", "two"u8.ToArray(), WriteCondition.IfVersionMatches(v1), CancellationToken.None);
        Assert.AreNotEqual(v1, v2);
        e = await Assert.ThrowsExactlyAsync<ObjectStoreException>(async () =>
            await s.PutAsync(p + "x", "three"u8.ToArray(), WriteCondition.IfVersionMatches(v1), CancellationToken.None));
        Assert.AreEqual(ObjectStoreErrorKind.PreconditionFailed, e.Kind, "stale version");
        CollectionAssert.AreEqual("two"u8.ToArray(), (await s.GetAsync(p + "x", CancellationToken.None))!.Value.Data);

        e = await Assert.ThrowsExactlyAsync<ObjectStoreException>(async () =>
            await s.PutAsync(p + "nothing", "z"u8.ToArray(), WriteCondition.IfVersionMatches(v2), CancellationToken.None));
        Assert.IsTrue(e.Kind is ObjectStoreErrorKind.PreconditionFailed or ObjectStoreErrorKind.NotFound, e.Kind.ToString());
        await Cleanup(s, p);
    }

    [TestMethod]
    public async Task CompareAndSwapHasOneWinner()
    {
        IObjectStore s = Store();
        RequirePreconditions();
        string p = T.UniquePrefix("cas");
        string v = await s.PutAsync(p + "root", "0"u8.ToArray(), WriteCondition.None, CancellationToken.None);
        var tasks = new Task<bool>[8];
        for (int i = 0; i < tasks.Length; i++)
        {
            byte[] body = Encoding.ASCII.GetBytes("w" + i);
            tasks[i] = Task.Run(async () =>
            {
                try
                {
                    await s.PutAsync(p + "root", body, WriteCondition.IfVersionMatches(v), CancellationToken.None);
                    return true;
                }
                catch (ObjectStoreException ex) when (ex.Kind == ObjectStoreErrorKind.PreconditionFailed)
                {
                    return false;
                }
            });
        }
        bool[] won = await Task.WhenAll(tasks);
        Assert.AreEqual(1, Array.FindAll(won, static w => w).Length);
        await Cleanup(s, p);
    }

    [TestMethod]
    public async Task ListsByPrefixAcrossPages()
    {
        IObjectStore s = Store();
        string p = T.UniquePrefix("list");
        const int n = 1010; // more than one page (1000) on S3
        await Parallel.ForAsync(0, n, new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (i, ct) =>
            await s.PutAsync(p + "k" + i.ToString("D5", System.Globalization.CultureInfo.InvariantCulture), new byte[i % 7], WriteCondition.None, ct));
        await s.PutAsync(p + "other/x", new byte[1], WriteCondition.None, CancellationToken.None);
        var seen = new HashSet<string>();
        await foreach (ObjectMetadata o in s.ListAsync(p + "k", CancellationToken.None))
        {
            Assert.IsTrue(seen.Add(o.Key));
            Assert.AreEqual((long)(int.Parse(o.Key.AsSpan(o.Key.Length - 5), System.Globalization.CultureInfo.InvariantCulture) % 7), o.Size);
        }
        Assert.AreEqual(n, seen.Count);
        await Cleanup(s, p);
    }

    [TestMethod]
    public async Task FileTransfersAndDeletes()
    {
        IObjectStore s = Store();
        string p = T.UniquePrefix("files");
        using var dir = new TempDir("xfer");
        foreach (int size in new[] { 0, 1, 1000, LargeFileSize })
        {
            byte[] data = new byte[size];
            new Random(size).NextBytes(data);
            string src = dir.Sub("src" + size);
            await File.WriteAllBytesAsync(src, data);
            string version = await s.UploadFileAsync(p + "f" + size, src, CancellationToken.None);
            Assert.IsNotNull(version);
            string dst = dir.Sub("dst" + size);
            Assert.AreEqual((long)size, await s.DownloadFileAsync(p + "f" + size, dst, CancellationToken.None));
            CollectionAssert.AreEqual(data, await File.ReadAllBytesAsync(dst), "size " + size);
            if (size > 100)
            {
                byte[] part = new byte[100];
                Assert.AreEqual(100, await s.ReadAsync(p + "f" + size, size - 150, part, CancellationToken.None));
                CollectionAssert.AreEqual(data.AsSpan(size - 150, 100).ToArray(), part);
            }
        }
        await s.DeleteAsync(p + "f1", CancellationToken.None);
        await s.DeleteAsync(p + "f1", CancellationToken.None); // idempotent
        Assert.IsNull(await s.GetMetadataAsync(p + "f1", CancellationToken.None));
        await Cleanup(s, p);
    }

    private static async Task Cleanup(IObjectStore s, string prefix)
    {
        foreach (string k in await T.KeysAsync(s, prefix)) await s.DeleteAsync(k, CancellationToken.None);
    }
}

[TestClass]
public sealed class InMemoryObjectStoreConformance : ObjectStoreConformance
{
    protected override IObjectStore CreateStore() => new InMemoryObjectStore();
}
