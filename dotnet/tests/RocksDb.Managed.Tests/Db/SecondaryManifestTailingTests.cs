using RocksDb.Managed.Db;
using RocksDb.Managed.Env;
using static RocksDb.Managed.Tests.Db.DbTestUtil;

namespace RocksDb.Managed.Tests.Db;

/// <summary>
/// Secondary instances tailing the primary's MANIFEST incrementally (ReactiveVersionSet / ManifestTailer,
/// db/version_set.cc, db/version_edit_handler.h; scenarios after db/db_secondary_test.cc).
/// </summary>
[TestClass]
public sealed class SecondaryManifestTailingTests
{
    private static ColumnFamilyOptions SmallCf(bool autoCompactions) => new()
    {
        WriteBufferSize = 64 * 1024,
        ArenaBlockSize = 16 * 1024,
        Level0FileNumCompactionTrigger = 3,
        DisableAutoCompactions = !autoCompactions,
    };

    private static void AssertSameContents(RocksDatabase primary, RocksDatabase secondary, int keys, string context)
    {
        for (int i = 0; i < keys; i++) Assert.AreEqual(GetString(primary, S(Key(i))!), GetString(secondary, S(Key(i))!), context + " key " + i);
        Assert.AreEqual(primary.GetLatestSequenceNumber(), secondary.GetLatestSequenceNumber(), context);
    }

    [TestMethod]
    public async Task CatchUpAppliesOnlyNewEditsAfterManyFlushesAndCompactions()
    {
        MemoryFileSystem fs = NewFs();
        await using RocksDatabase primary = await RocksDatabase.OpenAsync(DbPath, NewOptions(fs), SmallCf(autoCompactions: true));
        for (int i = 0; i < 100; i++) primary.Put(Key(i), Value(i, 0));
        await using RocksDatabase sec = await RocksDatabase.OpenAsSecondaryAsync(DbPath, "/sec-many", new DbOptions { FileSystem = fs });
        (int opens, long records) = sec.SecondaryManifestTailStats;
        Assert.AreEqual(1, opens);
        Assert.IsGreaterThan(0L, records);

        // No new edits: nothing re-read.
        await sec.TryCatchUpWithPrimaryAsync();
        Assert.AreEqual((opens, records), sec.SecondaryManifestTailStats);

        for (int round = 1; round <= 12; round++)
        {
            for (int i = 0; i < 400; i++) primary.Put(Key(i), Value(i, round));
            primary.Delete(Key(round));
            await primary.FlushAsync();
            if (round % 4 == 0) primary.WaitForCompact();
            await sec.TryCatchUpWithPrimaryAsync();
            AssertSameContents(primary, sec, 400, "round " + round);
            (int o, long r) = sec.SecondaryManifestTailStats;
            Assert.AreEqual(1, o, "the MANIFEST must not be re-opened while CURRENT is unchanged");
            Assert.IsGreaterThan(records, r, "round " + round + " applied no new edits");
            records = r;
        }
        // An idle catch-up applies nothing.
        await sec.TryCatchUpWithPrimaryAsync();
        Assert.AreEqual((1, records), sec.SecondaryManifestTailStats);
    }

    [TestMethod]
    public async Task ManifestRolloverSwitchesToTheNewManifest()
    {
        MemoryFileSystem fs = NewFs();
        DbOptions options = NewOptions(fs);
        options.MaxManifestFileSize = 512; // every few edits the primary starts a new MANIFEST
        await using RocksDatabase primary = await RocksDatabase.OpenAsync(DbPath, options, SmallCf(autoCompactions: true));
        for (int i = 0; i < 50; i++) primary.Put(Key(i), Value(i, 0));
        await using RocksDatabase sec = await RocksDatabase.OpenAsSecondaryAsync(DbPath, "/sec-roll", new DbOptions { FileSystem = fs });
        int opens = sec.SecondaryManifestTailStats.ManifestOpens;
        for (int round = 1; round <= 10; round++)
        {
            for (int i = 0; i < 300; i++) primary.Put(Key(i), Value(i, round));
            await primary.FlushAsync();
            // Catch up only every other round, so that sometimes several rollovers happened in between.
            if (round % 2 == 1) continue;
            await sec.TryCatchUpWithPrimaryAsync();
            AssertSameContents(primary, sec, 300, "round " + round);
        }
        Assert.IsGreaterThan(opens, sec.SecondaryManifestTailStats.ManifestOpens, "the primary never rolled its MANIFEST over");
    }

    /// <summary>
    /// The primary compacts away (and deletes) a file of the state the secondary just read from the MANIFEST, before the
    /// secondary verifies it: the catch-up reads on (the compaction's edit precedes the deletion) and installs the
    /// compacted state in the same call, instead of keeping its old version.
    /// </summary>
    [TestMethod]
    [Timeout(60_000, CooperativeCancellation = true)]
    public async Task CatchUpReadsOnWhenTheReplayedStateReferencesADeletedFile()
    {
        MemoryFileSystem fs = NewFs();
        await using RocksDatabase primary = await RocksDatabase.OpenAsync(DbPath, NewOptions(fs), SmallCf(autoCompactions: false));
        for (int i = 0; i < 200; i++) primary.Put(Key(i), Value(i, 0));
        await primary.FlushAsync();
        await using RocksDatabase sec = await RocksDatabase.OpenAsSecondaryAsync(DbPath, "/sec-deleted", new DbOptions { FileSystem = fs });
        for (int i = 0; i < 200; i++) primary.Put(Key(i), Value(i, 1));
        await primary.FlushAsync();
        int calls = 0;
        TestHooks.Set("DBImplSecondary::TryCatchUpWithPrimary:AfterManifestTail", () =>
        {
            if (Interlocked.Increment(ref calls) != 1) return;
            // Deletes the round-1 table file the secondary is about to verify.
            primary.CompactRange();
            primary.WaitForCompact();
        });
        try
        {
            await sec.TryCatchUpWithPrimaryAsync();
        }
        finally
        {
            TestHooks.Set("DBImplSecondary::TryCatchUpWithPrimary:AfterManifestTail", null);
        }
        Assert.AreEqual(1, calls);
        Assert.AreEqual("0", primary.GetProperty("rocksdb.num-files-at-level0"));
        AssertSameContents(primary, sec, 200, "after catch-up");
        Assert.AreEqual(primary.GetProperty("rocksdb.levelstats"), sec.GetProperty("rocksdb.levelstats"), "the compacted version is installed");
    }

    [TestMethod]
    public async Task CatchUpWhilePrimaryWritesFlushesAndCompacts()
    {
        MemoryFileSystem fs = NewFs();
        DbOptions options = NewOptions(fs);
        options.MaxManifestFileSize = 2048;
        await using RocksDatabase primary = await RocksDatabase.OpenAsync(DbPath, options, SmallCf(autoCompactions: true));
        // Keep the files of old versions so that the secondary can read between its catch-ups (upstream caveat).
        primary.DisableFileDeletions();
        const int Keys = 300;
        for (int i = 0; i < Keys; i++) primary.Put(Key(i), Value(i, 0));
        await using RocksDatabase sec = await RocksDatabase.OpenAsSecondaryAsync(DbPath, "/sec-conc", new DbOptions { FileSystem = fs });

        using var stop = new CancellationTokenSource();
        Task writer = Task.Run(async () =>
        {
            for (int round = 1; round <= 30; round++)
            {
                for (int i = 0; i < Keys; i++) await primary.PutAsync(Key(i), Value(i, round));
                if (round % 3 == 0) await primary.FlushAsync();
                if (round % 10 == 0) await primary.CompactRangeAsync(null, null);
            }
        });
        int catchUps = 0;
        while (!writer.IsCompleted)
        {
            await sec.TryCatchUpWithPrimaryAsync();
            catchUps++;
            // Every key was written before the secondary opened: it must always be visible with some round's value.
            int k = catchUps * 7 % Keys;
            string? v = GetString(sec, S(Key(k))!);
            Assert.IsNotNull(v, "key " + k + " vanished after catch-up " + catchUps);
            StringAssert.StartsWith(v, "value-" + k + "-");
        }
        await writer;
        await sec.TryCatchUpWithPrimaryAsync();
        AssertSameContents(primary, sec, Keys, "final");
        Assert.IsGreaterThan(1, catchUps);
    }

    [TestMethod]
    public void IncompleteAtomicGroupStaysBufferedAcrossCurrentState()
    {
        // ManifestReplayer.CurrentState (used by the tailer) must keep a partially read atomic group, unlike Finish.
        var replayer = new ManifestReplayer(null);
        replayer.Apply(new VersionEdit { LogNumber = 1, NextFileNumber = 10, LastSequence = 5 });
        var add = new VersionEdit { ColumnFamily = 1 };
        add.AddColumnFamily("cf1");
        add.MarkAtomicGroup(1);
        replayer.Apply(add);
        RecoveredVersionState state = replayer.CurrentState();
        Assert.IsFalse(state.ColumnFamilies.ContainsKey(1), "an incomplete atomic group must not be visible");
        var second = new VersionEdit { ColumnFamily = 1, LogNumber = 2 };
        second.MarkAtomicGroup(0);
        replayer.Apply(second);
        state = replayer.CurrentState();
        Assert.IsTrue(state.ColumnFamilies.ContainsKey(1));
        Assert.AreEqual(2UL, state.ColumnFamilies[1].LogNumber);
    }

    [TestMethod]
    public async Task SecondaryOnLocalFileSystemTailsManifest()
    {
        string root = Path.Combine(Path.GetTempPath(), "rocksdb-managed-sectail-" + Guid.NewGuid().ToString("N"));
        try
        {
            var options = new DbOptions { CreateIfMissing = true, MaxManifestFileSize = 1024 };
            await using RocksDatabase primary = await RocksDatabase.OpenAsync(root + "/db", options, SmallCf(autoCompactions: true));
            for (int i = 0; i < 100; i++) primary.Put(Key(i), Value(i, 0));
            await using RocksDatabase sec = await RocksDatabase.OpenAsSecondaryAsync(root + "/db", root + "/sec", new DbOptions());
            for (int round = 1; round <= 6; round++)
            {
                for (int i = 0; i < 300; i++) primary.Put(Key(i), Value(i, round));
                await primary.FlushAsync();
                await sec.TryCatchUpWithPrimaryAsync();
                AssertSameContents(primary, sec, 300, "round " + round);
            }
        }
        finally
        {
            try { Directory.Delete(root, recursive: true); } catch (IOException) { }
        }
    }
    /// <summary>
    /// ManifestTailer::VerifyFile: a version whose new table file is missing (or has the wrong size) is not installed;
    /// the column family keeps serving its current version (and its WALs), and the next catch-up after the file appears
    /// installs it.
    /// </summary>
    [TestMethod]
    public async Task VersionWithMissingTableFileIsNotInstalled()
    {
        MemoryFileSystem fs = NewFs();
        await using RocksDatabase primary = await RocksDatabase.OpenAsync(DbPath, NewOptions(fs), SmallCf(autoCompactions: false));
        for (int i = 0; i < 50; i++) primary.Put(Key(i), Value(i, 0));
        await primary.FlushAsync();
        await using RocksDatabase sec = await RocksDatabase.OpenAsSecondaryAsync(DbPath, "/sec-missing", new DbOptions { FileSystem = fs });
        Assert.AreEqual(1, sec.GetLiveFilesMetadata().Count);

        for (int i = 50; i < 100; i++) primary.Put(Key(i), Value(i, 1));
        await primary.FlushAsync();
        LiveFileMetadata newest = primary.GetLiveFilesMetadata().MaxBy(f => f.FileNumber)!;
        string path = newest.Directory + newest.Name;
        byte[] bytes = fs.ReadAllBytes(path);
        fs.DeleteFile(path);
        await sec.TryCatchUpWithPrimaryAsync();
        Assert.AreEqual(1, sec.GetLiveFilesMetadata().Count, "the version adding the missing file is not installed");
        Assert.AreEqual(S(Value(5, 0)), GetString(sec, S(Key(5))!));

        // A file with the wrong size is not installed either.
        using (IWritableFile w = fs.CreateWritable(path))
        {
            w.Append(bytes.AsSpan(0, bytes.Length - 1));
            w.Sync();
        }
        await sec.TryCatchUpWithPrimaryAsync();
        Assert.AreEqual(1, sec.GetLiveFilesMetadata().Count);

        // Restored: installed by the next catch-up.
        fs.DeleteFile(path);
        using (IWritableFile w = fs.CreateWritable(path))
        {
            w.Append(bytes);
            w.Sync();
        }
        for (int i = 0; i < 10; i++) primary.Put(Key(i), Value(i, 2));
        await sec.TryCatchUpWithPrimaryAsync();
        Assert.AreEqual(2, sec.GetLiveFilesMetadata().Count);
        AssertSameContents(primary, sec, 100, "after restore");
    }

    /// <summary>
    /// 3993edbf3 (db_secondary_test.cc, ManifestTailer::BuilderHoldsPointInTime): the primary restarts with a new
    /// MANIFEST, and the secondary's file system shows only its first records, before the one listing the default column
    /// family's files. The catch-up switches to the new MANIFEST but keeps the installed view (an empty replayed state is
    /// not a point in time of the primary); once the rest of the MANIFEST is visible, the next catch-up installs it.
    /// </summary>
    [TestMethod]
    public async Task SecondaryKeepsViewWhileNewManifestListsNoFilesYet()
    {
        MemoryFileSystem fs = NewFs();
        var capped = new CappedManifestFileSystem(fs);
        RocksDatabase primary = await RocksDatabase.OpenAsync(DbPath, NewOptions(fs), SmallCf(autoCompactions: false));
        try
        {
            primary.Put(B("foo"), B("v1"));
            await primary.FlushAsync();
            await using RocksDatabase sec = await RocksDatabase.OpenAsSecondaryAsync(DbPath, "/sec-partial", new DbOptions { FileSystem = capped });
            Assert.AreEqual("v1", GetString(sec, "foo"));
            int opens = sec.SecondaryManifestTailStats.ManifestOpens;

            // The primary restarts: a new MANIFEST, of which the secondary sees only the records before the file list.
            await primary.DisposeAsync();
            primary = await RocksDatabase.OpenAsync(DbPath, NewOptions(fs), SmallCf(autoCompactions: false));
            capped.CapBeforeFirstFileList(FileNames.GetCurrentManifestPath(fs, DbPath, out _));
            await sec.TryCatchUpWithPrimaryAsync();
            Assert.IsGreaterThan(opens, sec.SecondaryManifestTailStats.ManifestOpens, "the catch-up switched to the new MANIFEST");
            Assert.AreEqual("v1", GetString(sec, "foo"), "the secondary keeps its view");
            Assert.HasCount(1, sec.GetLiveFilesMetadata());

            // Still partial, while the primary writes on: nothing lost.
            primary.Put(B("bar"), B("v2"));
            await primary.FlushAsync();
            await sec.TryCatchUpWithPrimaryAsync();
            Assert.AreEqual("v1", GetString(sec, "foo"));

            // The whole MANIFEST visible: the primary's current state is installed.
            capped.Lift();
            await sec.TryCatchUpWithPrimaryAsync();
            Assert.AreEqual("v1", GetString(sec, "foo"));
            Assert.AreEqual("v2", GetString(sec, "bar"));
            Assert.HasCount(2, sec.GetLiveFilesMetadata());
        }
        finally
        {
            await primary.DisposeAsync();
        }
    }

    /// <summary>
    /// Forwards to an inner file system, except that sequential reads of one MANIFEST stop at a cap (as if the rest of the
    /// file were not visible yet) until <see cref="Lift"/>.
    /// </summary>
    private sealed class CappedManifestFileSystem(MemoryFileSystem inner) : IFileSystem
    {
        private volatile string? _cappedPath;
        private long _cap;

        /// <summary>Caps <paramref name="manifestPath"/> at the start of its first record that sets a log number.</summary>
        public void CapBeforeFirstFileList(string manifestPath)
        {
            byte[] bytes = inner.ReadAllBytes(manifestPath);
            int offset = 0;
            while (true)
            {
                Assert.IsLessThan(bytes.Length, offset + 7, "no file list record");
                int length = bytes[offset + 4] | (bytes[offset + 5] << 8);
                Assert.AreEqual((byte)1, bytes[offset + 6], "expected a full (unfragmented) record");
                VersionEdit edit = VersionEdit.DecodeFrom(bytes.AsSpan(offset + 7, length));
                if (edit.LogNumber.HasValue) break;
                offset += 7 + length;
            }
            Assert.IsGreaterThan(0, offset);
            _cap = offset;
            _cappedPath = manifestPath;
        }

        public void Lift() => _cappedPath = null;

        private ISequentialFile Wrap(string path, ISequentialFile f) => path == _cappedPath ? new Capped(this, path, f) : f;

        private sealed class Capped(CappedManifestFileSystem fs, string path, ISequentialFile inner) : ISequentialFile
        {
            private long _position;

            private int Limit(int requested) => fs._cappedPath == path ? (int)Math.Min(requested, Math.Max(0, fs._cap - _position)) : requested;

            public int Read(Span<byte> destination)
            {
                int n = inner.Read(destination[..Limit(destination.Length)]);
                _position += n;
                return n;
            }

            public async ValueTask<int> ReadAsync(Memory<byte> destination, CancellationToken cancellationToken = default)
            {
                int n = await inner.ReadAsync(destination[..Limit(destination.Length)], cancellationToken);
                _position += n;
                return n;
            }

            public void Skip(long bytes)
            {
                inner.Skip(bytes);
                _position += bytes;
            }

            public void Dispose() => inner.Dispose();
        }

        private IFileSystem Inner => inner;

        public IWritableFile CreateWritable(string path, bool truncate = true) => Inner.CreateWritable(path, truncate);
        public IWritableFile CreateWritable(string path, bool truncate, WritableFileOptions options) => Inner.CreateWritable(path, truncate, options);
        public IWritableFile ReopenWritable(string path, WritableFileOptions options) => Inner.ReopenWritable(path, options);
        public IWritableFile ReuseWritable(string path, string oldPath, WritableFileOptions options) => Inner.ReuseWritable(path, oldPath, options);
        public IRandomAccessFile OpenRandomAccess(string path) => Inner.OpenRandomAccess(path);
        public IRandomAccessFile OpenRandomAccess(string path, RandomAccessFileOptions options) => Inner.OpenRandomAccess(path, options);
        public ISequentialFile OpenSequential(string path) => Wrap(path, Inner.OpenSequential(path));
        public ISequentialFile OpenSequential(string path, SequentialFileOptions options) => Wrap(path, Inner.OpenSequential(path, options));
        public bool FileExists(string path) => Inner.FileExists(path);
        public long GetFileSize(string path) => path == _cappedPath ? Math.Min(_cap, Inner.GetFileSize(path)) : Inner.GetFileSize(path);
        public void DeleteFile(string path) => Inner.DeleteFile(path);
        public void RenameFile(string source, string target) => Inner.RenameFile(source, target);
        public void CreateDirectoryIfMissing(string path) => Inner.CreateDirectoryIfMissing(path);
        public IEnumerable<string> GetChildren(string directory) => Inner.GetChildren(directory);
        public IDisposable LockFile(string path) => Inner.LockFile(path);
        public void SyncDirectory(string path) => Inner.SyncDirectory(path);
        public bool DirectoryExists(string path) => Inner.DirectoryExists(path);
        public void DeleteDirectory(string path) => Inner.DeleteDirectory(path);
        public void LinkFile(string source, string target) => Inner.LinkFile(source, target);
        public DateTimeOffset GetFileModificationTime(string path) => Inner.GetFileModificationTime(path);
        public long GetFreeSpace(string path) => Inner.GetFreeSpace(path);
        public void WriteAt(string path, long offset, ReadOnlySpan<byte> data) => Inner.WriteAt(path, offset, data);
    }
}
