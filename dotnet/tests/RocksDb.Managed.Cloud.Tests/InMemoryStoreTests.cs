using System.Text;
namespace RocksDb.Managed.Cloud.Tests;

/// <summary>The end-to-end scenarios over <see cref="InMemoryObjectStore"/>.</summary>
[TestClass]
public sealed class InMemoryCloudDatabaseTests : CloudDatabaseScenarios
{
    protected override IObjectStore CreateStore() => new InMemoryObjectStore();
}

/// <summary>Failure handling and details that need a controllable store.</summary>
[TestClass]
public sealed class CloudFileSystemTests
{
    [TestMethod]
    public void CloudManifestRoundTripsAndMapsFileNumbers()
    {
        var m = new CloudManifest("db-id", [new CloudEpoch(1, 0, "a", DateTimeOffset.UnixEpoch)]);
        m = m.WithNewEpoch(10, "b", DateTimeOffset.UnixEpoch, 0, "", 0).WithNewEpoch(25, "c", DateTimeOffset.UnixEpoch, 2, "MANIFEST-000012", 345);
        CloudManifest d = CloudManifest.Decode(m.Encode());
        Assert.AreEqual("db-id", d.DbId);
        Assert.AreEqual(3, d.Epochs.Length);
        Assert.AreEqual(1UL, d.EpochOf(0));
        Assert.AreEqual(1UL, d.EpochOf(9));
        Assert.AreEqual(2UL, d.EpochOf(10));
        Assert.AreEqual(2UL, d.EpochOf(24));
        Assert.AreEqual(3UL, d.EpochOf(25));
        Assert.AreEqual(3UL, d.EpochOf(ulong.MaxValue));
        Assert.AreEqual("c", d.Current.Writer);
        Assert.IsNull(d.Epochs[0].BaseManifest); // not recorded (an epoch written by an older version)
        Assert.AreEqual("", d.Epochs[1].BaseManifest);
        Assert.AreEqual("MANIFEST-000012", d.Current.BaseManifest);
        Assert.AreEqual(2UL, d.Current.BaseEpoch);
        Assert.AreEqual(345L, d.Current.BaseManifestSize);
        RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() => CloudManifest.Decode("{\"format\":1}"u8));
        Assert.AreEqual(StatusCode.Corruption, e.Code);
    }

    [TestMethod]
    public void KeyLayout()
    {
        Assert.AreEqual("p/e000007/000123.sst", CloudFileNames.FileKey("p/", 7, "000123.sst"));
        Assert.IsTrue(CloudFileNames.TryParseKey("p/", "p/e000007/MANIFEST-000005", out ulong epoch, out string name));
        Assert.AreEqual(7UL, epoch);
        Assert.AreEqual("MANIFEST-000005", name);
        Assert.IsFalse(CloudFileNames.TryParseKey("p/", "p/CLOUDMANIFEST", out _, out _));
        Assert.IsFalse(CloudFileNames.TryParseKey("p/", "q/e000007/x", out _, out _));
        Assert.AreEqual(CloudFileKind.Immutable, CloudFileNames.Classify("000012.sst", out _));
        Assert.AreEqual(CloudFileKind.Immutable, CloudFileNames.Classify("000012.blob", out _));
        Assert.AreEqual(CloudFileKind.Immutable, CloudFileNames.Classify("OPTIONS-000012", out _));
        Assert.AreEqual(CloudFileKind.Manifest, CloudFileNames.Classify("MANIFEST-000012", out _));
        Assert.AreEqual(CloudFileKind.Local, CloudFileNames.Classify("000012.log", out _));
        Assert.AreEqual(CloudFileKind.Local, CloudFileNames.Classify("LOCK", out _));
        Assert.AreEqual(CloudFileKind.Local, CloudFileNames.Classify("LOG", out _));
        Assert.AreEqual(CloudFileKind.Local, CloudFileNames.Classify("000012.dbtmp", out _));
    }

    [TestMethod]
    public async Task AFailedUploadFailsTheFlushAndTheDatabaseRecoversOnReopen()
    {
        var store = new InMemoryObjectStore();
        var cloud = new CloudStorageOptions { Store = store, Prefix = "db/" };
        using var dir = new TempDir("fail");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(dir.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.Fill(db.Database, 0, 100);
            await db.Database.FlushAsync();
            T.Fill(db.Database, 100, 100);
            store.FailNextWrites(2); // the SST upload and its retry in the barrier
            RocksDbException e = await Assert.ThrowsExactlyAsync<RocksDbException>(async () => await db.Database.FlushAsync());
            Assert.AreEqual(StatusCode.IOError, e.Code);
        }
        // Nothing was lost: the WAL is local and the cloud MANIFEST never named the missing file.
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(dir.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 200);
            await db.Database.FlushAsync();
        }
        using var other = new TempDir("fail2");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(other.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 200);
        }
    }

    [TestMethod]
    public async Task ACurrentUploadedByAFencedWriterAfterTheNextOneLookedIsIgnored()
    {
        // Writer A (epoch 1) flushes and stops. Writer B records epoch 2 from A's MANIFEST and dies before its own first
        // CURRENT upload. A, not knowing it is fenced yet, then uploads more MANIFEST records and a CURRENT that names a
        // MANIFEST numbered inside epoch 2's range. The database is epoch 2's view: A's late uploads are never read.
        var store = new InMemoryObjectStore();
        var cloud = new CloudStorageOptions { Store = store, Prefix = "db/" };
        using var dir = new TempDir("fork");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(dir.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.Fill(db.Database, 0, 100);
            await db.Database.FlushAsync();
        }
        (byte[] Data, string Version) cm = (await store.GetAsync("db/CLOUDMANIFEST", CancellationToken.None))!.Value;
        CloudManifest map = CloudManifest.Decode(cm.Data);
        string manifest = Encoding.UTF8.GetString((await store.GetAsync("db/e000001/CURRENT", CancellationToken.None))!.Value.Data).TrimEnd('\n');
        string manifestKey = "db/e000001/" + manifest;
        byte[] manifestBytes = (await store.GetAsync(manifestKey, CancellationToken.None))!.Value.Data;
        using var scratch = new TempDir("fork-scratch");
        await File.WriteAllBytesAsync(Path.Combine(scratch.Path, manifest), manifestBytes);
        await File.WriteAllTextAsync(Path.Combine(scratch.Path, "CURRENT"), manifest + "\n");
        RocksDb.Managed.Db.RecoveredVersionState state = RocksDb.Managed.Db.ManifestReader.RecoverFromDirectory(RocksDb.Managed.Env.LocalFileSystem.Instance, scratch.Path, null, out _);
        CloudManifest withB = map.WithNewEpoch(state.NextFileNumber, "b", DateTimeOffset.UtcNow, 1, manifest, manifestBytes.Length);
        await store.PutAsync("db/CLOUDMANIFEST", withB.Encode(), WriteCondition.IfVersionMatches(cm.Version), CancellationToken.None);

        // A's late uploads: junk appended to its MANIFEST, and a CURRENT naming a MANIFEST it numbered past epoch 2's start.
        await store.PutAsync(manifestKey, (byte[])[.. manifestBytes, .. new byte[100]], WriteCondition.None, CancellationToken.None);
        string late = "MANIFEST-" + (state.NextFileNumber + 3).ToString("D6", System.Globalization.CultureInfo.InvariantCulture);
        await store.PutAsync("db/e000001/" + late, manifestBytes, WriteCondition.None, CancellationToken.None);
        await store.PutAsync("db/e000001/CURRENT", Encoding.UTF8.GetBytes(late + "\n"), WriteCondition.None, CancellationToken.None);

        using var reader = new TempDir("fork-reader");
        await using (CloudDatabase r = await CloudDatabase.OpenReaderAsync(reader.Path, reader.Path + "-secondary", cloud, T.Options(), CancellationToken.None))
        {
            T.AssertRange(r.Database, 0, 100);
        }
        using var c = new TempDir("fork-c");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(c.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 100);
            T.Fill(db.Database, 100, 100);
            await db.Database.FlushAsync();
        }
        Assert.IsFalse(store.Keys().Contains("db/e000001/" + late), "the fenced writer's MANIFEST is an orphan of the new epoch's range");
        CloudManifest final = CloudManifest.Decode((await store.GetAsync("db/CLOUDMANIFEST", CancellationToken.None))!.Value.Data);
        Assert.AreEqual(manifest, final.Current.BaseManifest);
        Assert.AreEqual(1UL, final.Current.BaseEpoch);
    }

    [TestMethod]
    public async Task TruncatedObjectsAreDetectedAndRewritten()
    {
        var store = new InMemoryObjectStore();
        var cloud = new CloudStorageOptions { Store = store, Prefix = "db/" };
        using var dir = new TempDir("trunc");
        store.TruncateNextWrites(1); // the CLOUDMANIFEST that creates the database
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(dir.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.Fill(db.Database, 0, 100);
            store.TruncateNextWrites(3); // the SST, then the MANIFEST and CURRENT of the flush
            await db.Database.FlushAsync();
            T.Fill(db.Database, 100, 100);
            await db.Database.FlushAsync();
        }
        using var other = new TempDir("trunc2");
        store.TruncateNextWrites(1); // the reopening writer's CLOUDMANIFEST
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(other.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 200);
        }
        (byte[] Data, string Version)? cm = await store.GetAsync("db/CLOUDMANIFEST", CancellationToken.None);
        Assert.AreEqual(2, CloudManifest.Decode(cm!.Value.Data).Epochs.Length);
    }

    [TestMethod]
    public async Task ATransientUploadFailureIsRetriedByTheBarrier()
    {
        var store = new InMemoryObjectStore();
        var cloud = new CloudStorageOptions { Store = store, Prefix = "" };
        using var dir = new TempDir("retry");
        await using CloudDatabase db = await CloudDatabase.OpenAsync(dir.Path, cloud, T.Options(), CancellationToken.None);
        T.Fill(db.Database, 0, 100);
        store.FailNextWrites(1);
        await db.Database.FlushAsync();
        T.AssertRange(db.Database, 0, 100);
    }

    [TestMethod]
    public async Task ABoundedCacheEvictsClosedFiles()
    {
        var store = new InMemoryObjectStore();
        using var dir = new TempDir("bounded");
        string prefix = "b/";
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(dir.Path, new CloudStorageOptions { Store = store, Prefix = prefix }, T.Options(),
                         CancellationToken.None))
        {
            for (int r = 0; r < 6; r++)
            {
                T.Fill(db.Database, r * 1000, 300);
                await db.Database.FlushAsync();
            }
        }
        long total = 0;
        foreach (string f in Directory.GetFiles(dir.Path, "*.sst")) total += new FileInfo(f).Length;
        long capacity = total / 3;
        // Fresh directory with a cache of a third of the data: files that do not fit are read remotely.
        using var dir2 = new TempDir("bounded2");
        var cloud = new CloudStorageOptions { Store = store, Prefix = prefix, LocalCacheCapacityBytes = capacity };
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(dir2.Path, cloud, T.Options(), CancellationToken.None))
        {
            for (int r = 0; r < 6; r++) T.AssertRange(db.Database, r * 1000, 300);
            Assert.IsTrue(db.FileSystem.LocalCacheBytes <= capacity, db.FileSystem.LocalCacheBytes + " > " + capacity + ": " +
                string.Join(",", Array.ConvertAll(Directory.GetFiles(dir2.Path), static f => Path.GetFileName(f) + "=" + new FileInfo(f).Length)));
            Assert.IsTrue(db.FileSystem.Statistics.RemoteOpens > 0);
        }
    }

    [TestMethod]
    public async Task AReaderNeverWritesToTheStore()
    {
        var store = new InMemoryObjectStore();
        var cloud = new CloudStorageOptions { Store = store, Prefix = "r/" };
        using var w = new TempDir("rw");
        using var r = new TempDir("rr");
        await using CloudDatabase writer = await CloudDatabase.OpenAsync(w.Path, cloud, T.Options(), CancellationToken.None);
        T.Fill(writer.Database, 0, 10);
        await writer.Database.FlushAsync();
        List<string> before = await T.KeysAsync(store, "r/");
        await using (CloudDatabase reader = await CloudDatabase.OpenReaderAsync(r.Sub("db"), r.Sub("sec"), cloud, new DbOptions(), CancellationToken.None))
        {
            T.AssertRange(reader.Database, 0, 10);
            await reader.RefreshAsync(CancellationToken.None);
        }
        CollectionAssert.AreEqual(before, await T.KeysAsync(store, "r/"));
        Assert.IsFalse(writer.FileSystem.IsFenced, "a reader does not open an epoch");
    }

    [TestMethod]
    public async Task OrphansOfAFencedWriterAreDeletedByTheNextWriter()
    {
        var store = new InMemoryObjectStore();
        var cloud = new CloudStorageOptions { Store = store, Prefix = "o/" };
        using var a = new TempDir("oa");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.Fill(db.Database, 0, 10);
            await db.Database.FlushAsync();
        }
        // An object a zombie writer of epoch 1 left behind under a number that now belongs to a newer epoch.
        await store.PutAsync("o/e000001/009999.sst", new byte[10], WriteCondition.None, CancellationToken.None);
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 10);
        }
        CollectionAssert.DoesNotContain(await T.KeysAsync(store, "o/"), "o/e000001/009999.sst");
    }

    [TestMethod]
    public async Task ConcurrentWritersCannotBothOpen()
    {
        var store = new InMemoryObjectStore();
        var cloud = new CloudStorageOptions { Store = store, Prefix = "c/" };
        using var a = new TempDir("ca");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.Fill(db.Database, 0, 10);
            await db.Database.FlushAsync();
        }
        // Many writers race to open: each open is one compare-and-swap of the CLOUDMANIFEST, so the epochs stay unique.
        var tasks = new List<Task<ulong>>();
        var dirs = new List<TempDir>();
        for (int i = 0; i < 4; i++)
        {
            var d = new TempDir("race" + i);
            dirs.Add(d);
            tasks.Add(Task.Run(async () =>
            {
                try
                {
                    await using CloudFileSystem fs = await CloudFileSystem.OpenAsync(d.Path, cloud, CloudOpenMode.Writer, CancellationToken.None);
                    return fs.Epoch;
                }
                catch (RocksDbException e) when (e.Code == StatusCode.Busy)
                {
                    return 0UL;
                }
            }));
        }
        ulong[] epochs = await Task.WhenAll(tasks);
        var won = new HashSet<ulong>();
        foreach (ulong e in epochs)
        {
            if (e != 0) Assert.IsTrue(won.Add(e), "epoch " + e + " handed out twice");
        }
        Assert.IsTrue(won.Count >= 1);
        foreach (TempDir d in dirs) d.Dispose();
    }
}
