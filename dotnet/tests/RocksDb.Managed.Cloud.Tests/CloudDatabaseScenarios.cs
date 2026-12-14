using RocksDb.Managed.Db;

namespace RocksDb.Managed.Cloud.Tests;

/// <summary>
/// End-to-end scenarios of a cloud database, run against every object store: the in-memory store always, the cloud
/// emulators when they are configured (see the derived classes).
/// </summary>
public abstract class CloudDatabaseScenarios
{
    /// <summary>The store to test; null skips the class (emulator not configured).</summary>
    protected abstract IObjectStore? CreateStore();

    private IObjectStore Store()
    {
        IObjectStore? s = CreateStore();
        if (s is null) Assert.Inconclusive(GetType().Name + ": emulator endpoint not configured (see tools/cloud-emulators.sh)");
        return s!;
    }

    private static CloudStorageOptions Cloud(IObjectStore store, string prefix, long cache = CloudStorageOptions.UnlimitedCache) =>
        new() { Store = store, Prefix = prefix, LocalCacheCapacityBytes = cache };

    private static IReadOnlyList<ColumnFamilyDescriptor> SmallCf() =>
        [new ColumnFamilyDescriptor(ColumnFamilyDescriptor.DefaultColumnFamilyName, T.SmallBuffers())];

    [TestMethod]
    public async Task FlushedDataOpensOnAnotherMachine()
    {
        IObjectStore store = Store();
        string prefix = T.UniquePrefix("move");
        using var a = new TempDir("a");
        using var b = new TempDir("b");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, Cloud(store, prefix), T.Options(), CancellationToken.None))
        {
            T.Fill(db.Database, 0, 500);
            await db.Database.FlushAsync();
            T.Fill(db.Database, 500, 10, round: 1);
            await db.Database.FlushAsync();
        }
        List<string> keys = await T.KeysAsync(store, prefix);
        Assert.IsTrue(keys.Contains(prefix + "CLOUDMANIFEST"), string.Join(",", keys));
        Assert.IsTrue(keys.Contains(prefix + "IDENTITY"));
        Assert.IsFalse(keys.Exists(static k => k.EndsWith(".log", StringComparison.Ordinal)), "WALs stay local: " + string.Join(",", keys));
        Assert.IsTrue(keys.Exists(static k => k.EndsWith(".sst", StringComparison.Ordinal)));

        // A new, empty local directory ("another machine") opens the database from the object store alone.
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(b.Path, Cloud(store, prefix), T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 500);
            T.AssertRange(db.Database, 500, 10, round: 1);
            Assert.AreEqual(2UL, db.FileSystem.Epoch, "the creator's epoch, then this writer's");
            T.Fill(db.Database, 1000, 10);
            await db.Database.FlushAsync();
        }
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, Cloud(store, prefix), T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 500);
            T.AssertRange(db.Database, 1000, 10);
        }
        await CloudMigration.DestroyAsync(Cloud(store, prefix), CancellationToken.None);
        Assert.AreEqual(0, (await T.KeysAsync(store, prefix)).Count);
    }

    [TestMethod]
    public async Task UnflushedWritesAreRecoveredFromTheLocalWal()
    {
        IObjectStore store = Store();
        string prefix = T.UniquePrefix("wal");
        using var a = new TempDir("wal");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, Cloud(store, prefix), T.Options(), CancellationToken.None))
        {
            T.Fill(db.Database, 0, 100);
            await db.Database.FlushAsync();
            T.Fill(db.Database, 100, 100); // only in the WAL
        }
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, Cloud(store, prefix), T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 200);
        }
        await CloudMigration.DestroyAsync(Cloud(store, prefix), CancellationToken.None);
    }

    [TestMethod]
    public async Task CompactionDeletesObsoleteObjects()
    {
        IObjectStore store = Store();
        string prefix = T.UniquePrefix("compact");
        using var a = new TempDir("compact");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, Cloud(store, prefix), T.Options(), SmallCf(), CancellationToken.None))
        {
            for (int round = 0; round < 4; round++)
            {
                T.Fill(db.Database, 0, 300, round);
                await db.Database.FlushAsync();
            }
            await db.Database.CompactRangeAsync();
            T.AssertRange(db.Database, 0, 300, round: 3);
            await db.WaitForUploadsAsync(CancellationToken.None);
        }
        // Every SST object left is live in the newest MANIFEST.
        using var check = new TempDir("check");
        await CloudMigration.MigrateToLocalAsync(Cloud(store, prefix), check.Path, CancellationToken.None);
        RecoveredVersionState state = ManifestReader.RecoverFromDirectory(Env.LocalFileSystem.Instance, check.Path, null, out _);
        var live = new HashSet<string>();
        foreach (ColumnFamilyVersion cf in state.ColumnFamilies.Values)
        {
            foreach ((int _, FileMetaData f) in cf.AllFiles()) live.Add(FileNames.MakeTableFileName(f.FileNumber));
        }
        foreach (string key in await T.KeysAsync(store, prefix))
        {
            if (key.EndsWith(".sst", StringComparison.Ordinal)) Assert.IsTrue(live.Contains(key[(key.LastIndexOf('/') + 1)..]), "obsolete object kept: " + key);
        }
        await CloudMigration.DestroyAsync(Cloud(store, prefix), CancellationToken.None);
    }

    [TestMethod]
    public async Task NoLocalCacheReadsWithRangeRequests()
    {
        IObjectStore store = Store();
        string prefix = T.UniquePrefix("nocache");
        using var a = new TempDir("nocache");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, Cloud(store, prefix, cache: 0), T.Options(), CancellationToken.None))
        {
            T.Fill(db.Database, 0, 400);
            await db.Database.FlushAsync();
            await db.WaitForUploadsAsync(CancellationToken.None);
        }
        Assert.AreEqual(0, Directory.GetFiles(a.Path, "*.sst").Length, "no local copies with a zero-sized cache");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, Cloud(store, prefix, cache: 0), T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 400);
            Assert.IsTrue(db.FileSystem.Statistics.RangeReads > 0);
            Assert.AreEqual(0, Directory.GetFiles(a.Path, "*.sst").Length);
        }
        await CloudMigration.DestroyAsync(Cloud(store, prefix), CancellationToken.None);
    }

    [TestMethod]
    public async Task ReaderFollowsTheWriter()
    {
        IObjectStore store = Store();
        string prefix = T.UniquePrefix("reader");
        using var w = new TempDir("w");
        using var r = new TempDir("r");
        await using CloudDatabase writer = await CloudDatabase.OpenAsync(w.Path, Cloud(store, prefix), T.Options(), CancellationToken.None);
        T.Fill(writer.Database, 0, 100);
        await writer.Database.FlushAsync();
        await using (CloudDatabase reader = await CloudDatabase.OpenReaderAsync(r.Sub("db"), r.Sub("secondary"), Cloud(store, prefix), new DbOptions(),
                         CancellationToken.None))
        {
            T.AssertRange(reader.Database, 0, 100);
            Assert.IsNull(reader.Database.Get(T.K(150)));
            T.Fill(writer.Database, 100, 100);
            await writer.Database.FlushAsync();
            Assert.IsTrue(await reader.RefreshAsync(CancellationToken.None));
            T.AssertRange(reader.Database, 0, 200);
        }
        Assert.AreEqual(CloudOpenMode.Writer, writer.FileSystem.Mode);
        await writer.DisposeAsync();
        await CloudMigration.DestroyAsync(Cloud(store, prefix), CancellationToken.None);
    }

    [TestMethod]
    public async Task ANewWriterFencesTheOldOne()
    {
        IObjectStore store = Store();
        string prefix = T.UniquePrefix("fence");
        using var a = new TempDir("fa");
        using var b = new TempDir("fb");
        CloudDatabase first = await CloudDatabase.OpenAsync(a.Path, Cloud(store, prefix), T.Options(), CancellationToken.None);
        T.Fill(first.Database, 0, 50);
        await first.Database.FlushAsync();
        await using (CloudDatabase second = await CloudDatabase.OpenAsync(b.Path, Cloud(store, prefix), T.Options(), CancellationToken.None))
        {
            T.AssertRange(second.Database, 0, 50);
            // The old writer's next flush must fail instead of reporting data durable that nobody will ever read.
            T.Fill(first.Database, 50, 50);
            RocksDbException e = await Assert.ThrowsExactlyAsync<RocksDbException>(async () => await first.Database.FlushAsync());
            Assert.AreEqual(StatusCode.IOError, e.Code);
            Assert.IsTrue(first.FileSystem.IsFenced);
            T.Fill(second.Database, 1000, 10);
            await second.Database.FlushAsync();
        }
        try
        {
            await first.DisposeAsync();
        }
        catch (RocksDbException)
        {
        }
        using var c = new TempDir("fc");
        await using (CloudDatabase third = await CloudDatabase.OpenAsync(c.Path, Cloud(store, prefix), T.Options(), CancellationToken.None))
        {
            T.AssertRange(third.Database, 0, 50);
            T.AssertRange(third.Database, 1000, 10);
            Assert.IsNull(third.Database.Get(T.K(60)), "the fenced writer's flush is not visible");
        }
        await CloudMigration.DestroyAsync(Cloud(store, prefix), CancellationToken.None);
    }

    [TestMethod]
    public async Task MigratesALocalDatabaseToTheCloudAndBack()
    {
        IObjectStore store = Store();
        string prefix = T.UniquePrefix("migrate");
        using var dir = new TempDir("mig");
        string local = dir.Sub("db");
        await using (RocksDatabase db = await RocksDatabase.OpenAsync(local, T.Options()))
        {
            T.Fill(db, 0, 300);
            await db.FlushAsync();
            T.Fill(db, 300, 50); // unflushed: stays in the local WAL across the migration
        }
        CloudMigrationResult up = await CloudMigration.MigrateToCloudAsync(local, Cloud(store, prefix), CancellationToken.None);
        Assert.IsTrue(up.Files >= 3, up.ToString());
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(local, Cloud(store, prefix), T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 350);
            T.Fill(db.Database, 1000, 20);
            await db.Database.FlushAsync();
        }
        // Back to a plain local database, in a new directory: everything the cloud holds, opened without any cloud code.
        string back = dir.Sub("back");
        CloudMigrationResult down = await CloudMigration.MigrateToLocalAsync(Cloud(store, prefix), back, CancellationToken.None);
        Assert.IsTrue(down.Files > 0, down.ToString());
        await using (RocksDatabase db = await RocksDatabase.OpenAsync(back, T.Options()))
        {
            T.AssertRange(db, 0, 350);
            T.AssertRange(db, 1000, 20);
        }
        // And in place: the cloud database's own directory becomes a regular local database again (WAL included).
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(local, Cloud(store, prefix, cache: 0), T.Options(), CancellationToken.None))
        {
            T.Fill(db.Database, 2000, 20); // WAL only
        }
        CloudMigrationResult inPlace = await CloudMigration.MigrateToLocalAsync(Cloud(store, prefix), local, CancellationToken.None);
        Assert.IsTrue(inPlace.Files > 0, "the zero cache left no local SSTs: " + inPlace);
        await CloudMigration.DestroyAsync(Cloud(store, prefix), CancellationToken.None);
        await using (RocksDatabase db = await RocksDatabase.OpenAsync(local, T.Options()))
        {
            T.AssertRange(db, 0, 350);
            T.AssertRange(db, 1000, 20);
            T.AssertRange(db, 2000, 20);
        }
    }

    [TestMethod]
    public async Task CopiesARunningDatabaseToTheCloud()
    {
        IObjectStore store = Store();
        string prefix = T.UniquePrefix("copy");
        using var dir = new TempDir("copy");
        await using (RocksDatabase db = await RocksDatabase.OpenAsync(dir.Sub("src"), T.Options()))
        {
            T.Fill(db, 0, 200);
            await db.FlushAsync();
            T.Fill(db, 200, 100); // flushed by the copy
            await CloudMigration.CopyToCloudAsync(db, Cloud(store, prefix), CancellationToken.None);
            T.Fill(db, 5000, 10); // after the copy
        }
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(dir.Sub("dst"), Cloud(store, prefix), T.Options(), CancellationToken.None))
        {
            T.AssertRange(db.Database, 0, 300);
            Assert.IsNull(db.Database.Get(T.K(5000)));
        }
        await CloudMigration.DestroyAsync(Cloud(store, prefix), CancellationToken.None);
    }

    [TestMethod]
    public async Task RefusesALocalDatabaseThatIsNotInTheCloud()
    {
        IObjectStore store = Store();
        string prefix = T.UniquePrefix("refuse");
        using var dir = new TempDir("refuse");
        await using (RocksDatabase db = await RocksDatabase.OpenAsync(dir.Path, T.Options()))
        {
            T.Fill(db, 0, 10);
        }
        RocksDbException e = await Assert.ThrowsExactlyAsync<RocksDbException>(async () =>
            await CloudDatabase.OpenAsync(dir.Path, Cloud(store, prefix), T.Options(), CancellationToken.None));
        Assert.AreEqual(StatusCode.InvalidArgument, e.Code);
        Assert.AreEqual(0, (await T.KeysAsync(store, prefix)).Count, "nothing written to the store");
    }
}
