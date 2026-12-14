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
    public void CloudManifestDropsEpochsThatCreatedNoLiveFile()
    {
        var m = new CloudManifest("db-id", [new CloudEpoch(1, 0, "a", DateTimeOffset.UnixEpoch)]);
        m = m.WithNewEpoch(10, "b", DateTimeOffset.UnixEpoch, 1, "MANIFEST-000005", 1)
            .WithNewEpoch(20, "c", DateTimeOffset.UnixEpoch, 2, "MANIFEST-000012", 1)
            .WithNewEpoch(20, "d", DateTimeOffset.UnixEpoch, 3, "MANIFEST-000012", 1) // created nothing before the next one
            .WithNewEpoch(30, "e", DateTimeOffset.UnixEpoch, 4, "MANIFEST-000021", 1);
        Assert.AreEqual(4UL, m.EpochOf(20), "equal first numbers: the newer epoch owns the range");
        Assert.AreEqual(4UL, m.EpochOf(29));

        CloudManifest trimmed = m.WithoutEpochsOwningNoneOf([5, 21, 25]);
        CollectionAssert.AreEqual(new ulong[] { 1, 4, 5 }, Epochs(trimmed));
        Assert.AreEqual(1UL, trimmed.EpochOf(5));
        Assert.AreEqual(4UL, trimmed.EpochOf(21));
        Assert.AreEqual(4UL, trimmed.EpochOf(25));
        Assert.AreEqual(5UL, trimmed.EpochOf(30));
        Assert.AreEqual("e", trimmed.Current.Writer);
        Assert.AreEqual("MANIFEST-000021", CloudManifest.Decode(trimmed.Encode()).Current.BaseManifest);

        CollectionAssert.AreEqual(new ulong[] { 5 }, Epochs(m.WithoutEpochsOwningNoneOf([])), "the newest epoch is always kept");
        Assert.AreSame(trimmed, trimmed.WithoutEpochsOwningNoneOf([0, 20, 40]), "nothing to drop");
    }

    [TestMethod]
    public void AReaderMergesTheEpochsAWriterDropped()
    {
        var full = new CloudManifest("db-id", [new CloudEpoch(1, 0, "a", DateTimeOffset.UnixEpoch)])
            .WithNewEpoch(10, "b", DateTimeOffset.UnixEpoch, 1, "MANIFEST-000005", 1)
            .WithNewEpoch(20, "c", DateTimeOffset.UnixEpoch, 2, "MANIFEST-000012", 1);
        CloudManifest newer = full.WithNewEpoch(30, "d", DateTimeOffset.UnixEpoch, 3, "MANIFEST-000025", 1).WithoutEpochsOwningNoneOf([25]);
        CollectionAssert.AreEqual(new ulong[] { 3, 4 }, Epochs(newer));

        CloudManifest merged = full.MergedWith(newer);
        CollectionAssert.AreEqual(new ulong[] { 1, 2, 3, 4 }, Epochs(merged));
        Assert.AreEqual(2UL, merged.EpochOf(15), "a file of a dropped epoch still resolves to where it is stored");
        Assert.AreEqual(4UL, merged.EpochOf(30));
        Assert.AreSame(newer, newer.MergedWith(newer));
        CloudManifest grown = newer.WithNewEpoch(40, "e", DateTimeOffset.UnixEpoch, 4, "MANIFEST-000031", 1);
        Assert.AreSame(grown, newer.MergedWith(grown), "the newer one lists everything");
    }

    private static ulong[] Epochs(CloudManifest m)
    {
        var list = new ulong[m.Epochs.Length];
        for (int i = 0; i < list.Length; i++) list[i] = m.Epochs[i].Epoch;
        return list;
    }

    [TestMethod]
    public async Task ReopeningTheWriterKeepsTheCloudManifestSmall()
    {
        // Every writer open adds an epoch. Once compaction has rewritten all of an epoch's files, the next open drops it, so
        // the CLOUDMANIFEST lists only epochs the database still has files from, and their leftovers are deleted as orphans.
        var store = new InMemoryObjectStore();
        var cloud = new CloudStorageOptions { Store = store, Prefix = "t/" };
        using var dir = new TempDir("trim");
        using var r = new TempDir("trim-reader");
        await using (CloudDatabase first = await CloudDatabase.OpenAsync(dir.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.Fill(first.Database, 0, 100);
            await first.Database.FlushAsync();
        }
        await using CloudDatabase reader = await CloudDatabase.OpenReaderAsync(r.Sub("db"), r.Sub("sec"), cloud, new DbOptions(), CancellationToken.None);
        long removed = 0;
        const int Opens = 20;
        for (int round = 1; round <= Opens; round++)
        {
            await using CloudDatabase db = await CloudDatabase.OpenAsync(dir.Path, cloud, T.Options(), CancellationToken.None);
            T.AssertRange(db.Database, 0, 100, round - 1);
            removed += db.FileSystem.Statistics.EpochsRemoved;
            Assert.IsTrue(db.FileSystem.CloudManifest.Epochs.Length <= 3, "round " + round + ": " + db.FileSystem.CloudManifest.Epochs.Length + " epochs");
            T.Fill(db.Database, 0, 100, round);
            await db.Database.FlushAsync();
            await db.Database.CompactRangeAsync();
            if (round % 5 == 0)
            {
                await reader.RefreshAsync(CancellationToken.None);
                await reader.Database.TryCatchUpWithPrimaryAsync();
                T.AssertRange(reader.Database, 0, 100, round);
            }
        }
        Assert.IsTrue(removed >= Opens - 3, "epochs dropped: " + removed);

        await using (CloudDatabase last = await CloudDatabase.OpenAsync(dir.Path, cloud, T.Options(), CancellationToken.None))
        {
            T.AssertRange(last.Database, 0, 100, Opens);
            CloudManifest map = last.FileSystem.CloudManifest;
            var listed = new HashSet<ulong>();
            foreach (CloudEpoch e in map.Epochs) listed.Add(e.Epoch);
            await last.DisposeAsync();
            foreach (string key in await T.KeysAsync(store, "t/"))
            {
                if (!CloudFileNames.TryParseKey("t/", key, out ulong epoch, out _)) continue;
                Assert.IsTrue(listed.Contains(epoch), key + " is left under an epoch the CLOUDMANIFEST no longer lists");
            }
        }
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
    public async Task AWriterOpenThatOutlivesHalfTheDeletionDelayStartsOver()
    {
        // Writer B is held while it downloads writer A's MANIFEST, long enough (on B's clock) that A could have deleted a
        // file B's starting MANIFEST names. Meanwhile A flushes more data. B must not commit an epoch on the stale view:
        // it starts over and bases its epoch on A's newer MANIFEST, so it also sees the data A flushed in between.
        var store = new InMemoryObjectStore();
        TimeSpan delay = TimeSpan.FromSeconds(60);
        using var a = new TempDir("deadline-a");
        await using CloudDatabase writerA = await CloudDatabase.OpenAsync(a.Path, new CloudStorageOptions { Store = store, Prefix = "db/", FileDeletionDelay = delay },
            T.Options(), CancellationToken.None);
        T.Fill(writerA.Database, 0, 100);
        await writerA.Database.FlushAsync();

        var clock = new ManualClock();
        var held = new HeldStore(store);
        int downloads = 0;
        held.BeforeDownload = async key =>
        {
            if (!key.Contains("/MANIFEST-", StringComparison.Ordinal) || downloads++ > 0) return;
            clock.Advance(delay / 2 + TimeSpan.FromSeconds(1));
            T.Fill(writerA.Database, 100, 100);
            await writerA.Database.FlushAsync();
        };
        using var b = new TempDir("deadline-b");
        await using (CloudDatabase writerB = await CloudDatabase.OpenAsync(b.Path,
            new CloudStorageOptions { Store = held, Prefix = "db/", FileDeletionDelay = delay, OpenClock = clock }, T.Options(), CancellationToken.None))
        {
            T.AssertRange(writerB.Database, 0, 200);
            CloudEpoch current = writerB.FileSystem.CloudManifest.Current;
            ObjectMetadata? baseObject = await store.GetMetadataAsync("db/e000001/" + current.BaseManifest, CancellationToken.None);
            Assert.AreEqual(baseObject!.Value.Size, current.BaseManifestSize, "the epoch starts from A's MANIFEST as it was after A's second flush");
            Assert.AreEqual(1L, writerB.FileSystem.Statistics.WriterOpenRestarts);
            Assert.AreEqual(2, downloads);
        }
    }

    [TestMethod]
    public async Task AWriterOpenThatKeepsMissingItsDeadlineFailsWithoutCommitting()
    {
        var store = new InMemoryObjectStore();
        TimeSpan delay = TimeSpan.FromSeconds(60);
        using var a = new TempDir("deadline-fail-a");
        await using CloudDatabase writerA = await CloudDatabase.OpenAsync(a.Path, new CloudStorageOptions { Store = store, Prefix = "db/", FileDeletionDelay = delay },
            T.Options(), CancellationToken.None);
        T.Fill(writerA.Database, 0, 100);
        await writerA.Database.FlushAsync();
        string versionBefore = (await store.GetMetadataAsync("db/CLOUDMANIFEST", CancellationToken.None))!.Value.Version;

        var clock = new ManualClock();
        var held = new HeldStore(store) { BeforeDownload = _ => { clock.Advance(delay); return Task.CompletedTask; } };
        using var b = new TempDir("deadline-fail-b");
        RocksDbException ex = await Assert.ThrowsExactlyAsync<RocksDbException>(async () =>
            await CloudDatabase.OpenAsync(b.Path, new CloudStorageOptions { Store = held, Prefix = "db/", FileDeletionDelay = delay, OpenClock = clock },
                T.Options(), CancellationToken.None));
        Assert.AreEqual(StatusCode.TimedOut, ex.Code);
        Assert.AreEqual(versionBefore, (await store.GetMetadataAsync("db/CLOUDMANIFEST", CancellationToken.None))!.Value.Version, "no epoch was committed");

        // A was never fenced off and keeps working.
        T.Fill(writerA.Database, 100, 100);
        await writerA.Database.FlushAsync();
        T.AssertRange(writerA.Database, 0, 200);
    }

    [TestMethod]
    public async Task AShortDeletionDelayDoesNotBoundWriterOpens()
    {
        var store = new InMemoryObjectStore();
        TimeSpan delay = CloudStorageOptions.MinDeletionDelayForOpenDeadline - TimeSpan.FromSeconds(1);
        using var a = new TempDir("deadline-short-a");
        await using (CloudDatabase db = await CloudDatabase.OpenAsync(a.Path, new CloudStorageOptions { Store = store, Prefix = "db/" }, T.Options(), CancellationToken.None))
        {
            T.Fill(db.Database, 0, 100);
            await db.Database.FlushAsync();
        }
        var clock = new ManualClock();
        var held = new HeldStore(store) { BeforeDownload = _ => { clock.Advance(TimeSpan.FromHours(1)); return Task.CompletedTask; } };
        using var b = new TempDir("deadline-short-b");
        await using CloudDatabase writerB = await CloudDatabase.OpenAsync(b.Path,
            new CloudStorageOptions { Store = held, Prefix = "db/", FileDeletionDelay = delay, OpenClock = clock }, T.Options(), CancellationToken.None);
        Assert.AreEqual(0L, writerB.FileSystem.Statistics.WriterOpenRestarts);
        T.AssertRange(writerB.Database, 0, 100);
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

    [TestMethod]
    public async Task TheNextWriterCountsTheTimeDeletesAlreadyWaited()
    {
        // Writer A compacts (obsolete SSTs wait for the delay) and closes after its clock says they waited longer than the
        // delay. Writer B must not start the wait over: it deletes them at once, keeping exactly the live tables.
        var store = new InMemoryObjectStore();
        TimeSpan delay = TimeSpan.FromMinutes(5);
        var clockA = new ManualClock();
        using var a = new TempDir("resume-a");
        await using (CloudDatabase writerA = await CloudDatabase.OpenAsync(a.Path,
            new CloudStorageOptions { Store = store, Prefix = "db/", FileDeletionDelay = delay, OpenClock = clockA }, T.Options(), CancellationToken.None))
        {
            await FlushRoundsAndCompactAsync(writerA.Database);
            Assert.IsTrue(await CountSstAsync(store) > writerA.Database.GetLiveFilesMetadata().Count, "the compacted inputs wait for the delay");
            clockA.Advance(delay + TimeSpan.FromSeconds(1));
        }
        string record = Encoding.UTF8.GetString((await store.GetAsync("db/e000001/" + CloudFileNames.PendingDeletesName, CancellationToken.None))!.Value.Data);
        StringAssert.StartsWith(record, "v1\n");
        StringAssert.Contains(record, ".sst");

        using var b = new TempDir("resume-b");
        await using CloudDatabase writerB = await CloudDatabase.OpenAsync(b.Path,
            new CloudStorageOptions { Store = store, Prefix = "db/", FileDeletionDelay = delay, OpenClock = new ManualClock() }, T.Options(), CancellationToken.None);
        T.AssertRange(writerB.Database, 0, 400, round: 3);
        Assert.IsTrue(writerB.FileSystem.Statistics.ResumedDeletes > 0);
        int live = writerB.Database.GetLiveFilesMetadata().Count;
        for (int i = 0; i < 200 && await CountSstAsync(store) != live; i++) await Task.Delay(25);
        Assert.AreEqual(live, await CountSstAsync(store), "only the live tables remain");
        T.AssertRange(writerB.Database, 0, 400, round: 3);
    }

    [TestMethod]
    public async Task ResumedDeletesStillWaitForTheRestOfTheDelay()
    {
        // A closes right after compacting: B takes the deletes over but they have the whole delay still to wait. Meanwhile
        // B's own record carries them, so a third writer (crash of B) would count B's wait too.
        var store = new InMemoryObjectStore();
        TimeSpan delay = TimeSpan.FromMinutes(5);
        using var a = new TempDir("resume-wait-a");
        await using (CloudDatabase writerA = await CloudDatabase.OpenAsync(a.Path,
            new CloudStorageOptions { Store = store, Prefix = "db/", FileDeletionDelay = delay, OpenClock = new ManualClock() }, T.Options(), CancellationToken.None))
        {
            await FlushRoundsAndCompactAsync(writerA.Database);
        }
        int before = await CountSstAsync(store);
        var clockB = new ManualClock();
        using var b = new TempDir("resume-wait-b");
        await using (CloudDatabase writerB = await CloudDatabase.OpenAsync(b.Path,
            new CloudStorageOptions { Store = store, Prefix = "db/", FileDeletionDelay = delay, OpenClock = clockB }, T.Options(), CancellationToken.None))
        {
            long resumed = writerB.FileSystem.Statistics.ResumedDeletes;
            Assert.IsTrue(resumed > 0);
            await Task.Delay(200);
            Assert.AreEqual(before, await CountSstAsync(store), "nothing is deleted before the delay ran out");
            clockB.Advance(TimeSpan.FromMinutes(3));
        }
        string record = Encoding.UTF8.GetString((await store.GetAsync("db/e000002/" + CloudFileNames.PendingDeletesName, CancellationToken.None))!.Value.Data);
        Dictionary<string, long> ages = PendingDeletesRecord.Decode(Encoding.UTF8.GetBytes(record), readAt: 0, frequency: 1000)!;
        Assert.IsTrue(ages.Count > 0);
        foreach (long since in ages.Values) Assert.IsTrue(-since >= (long)TimeSpan.FromMinutes(3).TotalMilliseconds, "B's record counts A's and B's wait");
    }

    [TestMethod]
    public async Task AWriterKeepsItsPendingDeletesRecordedWhileItRuns()
    {
        // Without a graceful close (a killed writer), the record written while it ran is what the next writer gets.
        var store = new InMemoryObjectStore();
        using var a = new TempDir("resume-live");
        await using CloudDatabase writerA = await CloudDatabase.OpenAsync(a.Path,
            new CloudStorageOptions { Store = store, Prefix = "db/", FileDeletionDelay = TimeSpan.FromSeconds(30) }, T.Options(), CancellationToken.None);
        await FlushRoundsAndCompactAsync(writerA.Database);
        string key = "db/e000001/" + CloudFileNames.PendingDeletesName;
        (byte[] Data, string Version)? record = null;
        for (int i = 0; i < 200 && (record is null || !Encoding.UTF8.GetString(record.Value.Data).Contains(".sst", StringComparison.Ordinal)); i++)
        {
            await Task.Delay(50);
            record = await store.GetAsync(key, CancellationToken.None);
        }
        Assert.IsNotNull(record);
        StringAssert.Contains(Encoding.UTF8.GetString(record.Value.Data), ".sst");
    }

    [TestMethod]
    public void PendingDeletesRecordRoundTripsAndSkipsWhatItCannotRead()
    {
        var clock = new ManualClock();
        var since = new Dictionary<string, long>(StringComparer.Ordinal) { ["db/e000003/000012.sst"] = clock.GetTimestamp() };
        clock.Advance(TimeSpan.FromSeconds(42));
        byte[] data = PendingDeletesRecord.Encode(since, clock);
        Assert.AreEqual("v1\n42000 db/e000003/000012.sst\n", Encoding.UTF8.GetString(data));
        Dictionary<string, long> back = PendingDeletesRecord.Decode(data, readAt: 100_000, frequency: 1000)!;
        Assert.AreEqual(58_000L, back["db/e000003/000012.sst"]);
        Assert.IsNull(PendingDeletesRecord.Decode("v9\n1 x\n"u8, 0, 1000));
        Dictionary<string, long> partial = PendingDeletesRecord.Decode("v1\nbad\n-5 y\n7 z\n"u8, 10, 1000)!;
        Assert.AreEqual(1, partial.Count);
        Assert.AreEqual(3L, partial["z"]);
    }

    private static async Task FlushRoundsAndCompactAsync(RocksDatabase db)
    {
        for (int round = 0; round < 4; round++)
        {
            T.Fill(db, 0, 400, round); // overlapping rounds: the compaction rewrites them instead of moving files
            await db.FlushAsync();
        }
        await db.CompactRangeAsync();
    }

    private static async Task<int> CountSstAsync(IObjectStore store)
    {
        int n = 0;
        foreach (string k in await T.KeysAsync(store, "db/")) if (k.EndsWith(".sst", StringComparison.Ordinal)) n++;
        return n;
    }
}

/// <summary>A <see cref="TimeProvider"/> that only moves when told to.</summary>
internal sealed class ManualClock : TimeProvider
{
    private long _ticks;
    public override long TimestampFrequency => TimeSpan.TicksPerSecond;
    public override long GetTimestamp() => Interlocked.Read(ref _ticks);
    public void Advance(TimeSpan by) => Interlocked.Add(ref _ticks, by.Ticks);
}

/// <summary>
/// Forwards to another store and runs <see cref="BeforeDownload"/> before every whole-object download and
/// <see cref="BeforeGet"/> before every small-object read.
/// </summary>
internal sealed class HeldStore(IObjectStore inner) : IObjectStore
{
    public Func<string, Task>? BeforeDownload { get; set; }
    public Func<string, Task>? BeforeGet { get; set; }

    public string Description => "held " + inner.Description;

    public ValueTask<ObjectMetadata?> GetMetadataAsync(string key, CancellationToken cancellationToken) => inner.GetMetadataAsync(key, cancellationToken);
    public async ValueTask<(byte[] Data, string Version)?> GetAsync(string key, CancellationToken cancellationToken)
    {
        if (BeforeGet is { } hook) await hook(key).ConfigureAwait(false);
        return await inner.GetAsync(key, cancellationToken).ConfigureAwait(false);
    }
    public ValueTask<int> ReadAsync(string key, long offset, Memory<byte> destination, CancellationToken cancellationToken) =>
        inner.ReadAsync(key, offset, destination, cancellationToken);
    public ValueTask<string> PutAsync(string key, ReadOnlyMemory<byte> data, WriteCondition condition, CancellationToken cancellationToken) =>
        inner.PutAsync(key, data, condition, cancellationToken);
    public ValueTask<string> UploadFileAsync(string key, string localPath, CancellationToken cancellationToken) => inner.UploadFileAsync(key, localPath, cancellationToken);
    public async ValueTask<long> DownloadFileAsync(string key, string localPath, CancellationToken cancellationToken)
    {
        if (BeforeDownload is { } hook) await hook(key).ConfigureAwait(false);
        return await inner.DownloadFileAsync(key, localPath, cancellationToken).ConfigureAwait(false);
    }
    public ValueTask DeleteAsync(string key, CancellationToken cancellationToken) => inner.DeleteAsync(key, cancellationToken);
    public IAsyncEnumerable<ObjectMetadata> ListAsync(string prefix, CancellationToken cancellationToken) => inner.ListAsync(prefix, cancellationToken);
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
