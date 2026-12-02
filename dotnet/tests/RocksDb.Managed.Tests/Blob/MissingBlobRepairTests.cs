using System.Text;
using RocksDb.Managed.Compression;
using RocksDb.Managed.Db;
using RocksDb.Managed.Db.Blob;
using RocksDb.Managed.Db.Wide;
using RocksDb.Managed.Env;
using RocksDb.Managed.Tests.Iterators;
using RocksDb.Managed.Util;
using static RocksDb.Managed.Tests.Db.DbTestUtil;
using EntryType = RocksDb.Managed.Db.EntryType;

namespace RocksDb.Managed.Tests.Blob;

/// <summary>
/// CompactRangeOptions.SkipMissingBlobFiles (upstream #15538). Ports of the MissingBlobRepair cases of
/// db/compaction/compaction_iterator_test.cc (on a vector-backed input), db/blob/db_blob_basic_test.cc
/// (RepairMissingNonOldestBlobAfterBestEffortsRecovery, MissingBlobRepairIsScopedToCompactRange,
/// RepairMissingBlobPreservesSnapshotDeletionSemantics, RepairMissingBlobWithNoLiveBlobMetadata), db_compaction_test.cc
/// (MissingBlobRepairDisablesTrivialMovesPerCall), compaction_service_test.cc (MissingBlobRepairRunsLocallyPerCall,
/// MissingBlobRepairRejectsFIFOWithoutFlushing), version_builder_test.cc (SaveBlobFilesToWithMissingOldestReference) and
/// the history-GC blob timestamp fix of the same commit (HistoryGcKeepsScalarBlobTimestamp / HistoryGcKeepsWideBlobTimestamp).
/// </summary>
[TestClass]
public sealed class MissingBlobRepairTests
{
    private const ulong LiveBlob = 10;
    private const ulong MissingBlob = 11;

    // ---- iterator level ------------------------------------------------------------------------------------------

    private static byte[] IKey(string user, ulong seq, EntryType t)
    {
        byte[] u = Encoding.UTF8.GetBytes(user);
        var k = new byte[u.Length + 8];
        DbFormat.AppendInternalKey(k, u, seq, t);
        return k;
    }

    private static byte[] BlobRef(ulong file, ulong offset = 100)
    {
        using var w = new PooledBufferWriter(32);
        BlobIndex.EncodeBlob(w, file, offset, 5, CompressionType.None);
        return w.WrittenSpan.ToArray();
    }

    /// <summary>An entity of (name, value, isBlobIndex) columns, version 2 when a column is blob-backed.</summary>
    private static byte[] Entity(params (string Name, byte[] Value, bool Blob)[] columns)
    {
        using var list = new EntityColumnList();
        foreach ((string name, byte[] value, bool blob) in columns) list.Add(B(name), value, blob);
        using var w = new PooledBufferWriter(64);
        WideColumnSerialization.Serialize(list, w);
        return w.WrittenSpan.ToArray();
    }

    /// <summary>A bottommost (unless an L2 file overlaps) L1 to L1 compaction over a version holding blob file <see cref="LiveBlob"/>.</summary>
    private static (Compaction Compaction, VersionStorageInfo Storage) MakeCompaction(bool bottommost)
    {
        var options = new ColumnFamilyOptions { NumLevels = 3, LevelCompactionDynamicLevelBytes = false, Ttl = 0 };
        var input = new FileMetaData
        {
            FileNumber = 1, FileSize = 1, Smallest = IKey("a", 100, EntryType.Value), Largest = IKey("z", 1, EntryType.Value),
            OldestBlobFileNumber = LiveBlob,
        };
        var files = new FileMetaData[3][];
        files[0] = [];
        files[1] = [input];
        files[2] = bottommost ? [] : [new FileMetaData { FileNumber = 2, FileSize = 1, Smallest = IKey("a", 1, EntryType.Value), Largest = IKey("z", 1, EntryType.Value) }];
        BlobFileMetaData[] blobs = [new BlobFileMetaData(new BlobFileAddition(LiveBlob, 10, 1000, "", []), 0, 0, [1])];
        var vs = new VersionStorageInfo(InternalKeyComparator.Bytewise, 3, options, files, blobs);
        var c = new Compaction(vs, options, [new CompactionInputFiles(1, [input])], 1, 1 << 20, 1 << 30, 0, CompressionType.None,
            new List<FileMetaData>(), CompactionReason.ManualCompaction, 0, false, true) { SkipMissingBlobFiles = true };
        return (c, vs);
    }

    private static List<string> Run(TestInternalIterator input, ulong[] snapshots, bool bottommost = true)
    {
        input.Finish();
        (Compaction c, VersionStorageInfo vs) = MakeCompaction(bottommost);
        InternalKeyComparator icmp = InternalKeyComparator.Bytewise;
        var repair = new MissingBlobRepairIterator(input, vs, 0);
        using var it = new CompactionIterator(repair, icmp, null, snapshots, DbFormat.MaxSequenceNumber, RangeDelAggregator.ForCompaction(icmp, snapshots),
            c, null, true, default)
        {
            MissingBlobRepair = repair,
        };
        var result = new List<string>();
        repair.SeekToFirst();
        for (it.SeekToFirst(); it.Valid; it.Next())
        {
            DbFormat.UnpackSequenceAndType(DbFormat.ExtractFooter(it.Key), out ulong seq, out EntryType t);
            result.Add(Encoding.UTF8.GetString(it.UserKey) + "@" + seq + ":" + Describe(t, it.Value));
        }
        return result;
    }

    private static string Describe(EntryType t, ReadOnlySpan<byte> value)
    {
        switch (t)
        {
            case EntryType.Value: return "put=" + Encoding.UTF8.GetString(value);
            case EntryType.Deletion: return "del";
            case EntryType.SingleDeletion: return "sd";
            case EntryType.BlobIndex: return "blob=" + BlobIndex.Decode(value).FileNumber;
            case EntryType.WideColumnEntity:
                var slots = new List<WideColumnSlot>();
                WideColumnSerialization.DeserializeWithBlobColumns(value, slots);
                var sb = new StringBuilder("entity[");
                foreach (WideColumnSlot s in slots)
                {
                    sb.Append(Encoding.UTF8.GetString(value.Slice(s.NameOffset, s.NameLength))).Append('=');
                    ReadOnlySpan<byte> v = value.Slice(s.ValueOffset, s.ValueLength);
                    sb.Append(s.IsBlobIndex ? "blob" + BlobIndex.Decode(v).FileNumber : Encoding.UTF8.GetString(v)).Append(';');
                }
                return sb.Append(']').ToString();
            default: return t.ToString();
        }
    }

    private static void AssertOutput(List<string> actual, params string[] expected) =>
        CollectionAssert.AreEqual(expected, actual, string.Join(" | ", actual));

    /// <summary>MissingBlobRepairPreservesHealthyScalar: references to live blob files and inlined values pass unchanged.</summary>
    [TestMethod]
    public void HealthyReferencesAndValuesPassUnchanged()
    {
        var input = new TestInternalIterator();
        input.Add(B("a"), EntryType.BlobIndex, BlobRef(LiveBlob), 5);
        input.Add(B("b"), EntryType.Value, B("vb"), 6);
        input.Add(B("c"), EntryType.BlobIndex, BlobRef(MissingBlob), 7);
        AssertOutput(Run(input, [], bottommost: false), "a@5:blob=10", "b@6:put=vb", "c@7:del");
    }

    /// <summary>
    /// MissingBlobRepairPreservesSnapshotHistory: the lost value becomes a deletion at its sequence, so it keeps hiding
    /// the older version in its snapshot stripe, and the version kept for a snapshot stays.
    /// </summary>
    [TestMethod]
    public void LostValueKeepsHidingOlderVersions()
    {
        var input = new TestInternalIterator();
        input.Add(B("k"), EntryType.BlobIndex, BlobRef(MissingBlob), 9);
        input.Add(B("k"), EntryType.Value, B("same-stripe"), 8);
        input.Add(B("k"), EntryType.Value, B("snap"), 4);
        AssertOutput(Run(input, [5], bottommost: false), "k@9:del", "k@4:put=snap");
        // Bottommost without snapshots: the deletion and everything under it is dropped.
        input = new TestInternalIterator();
        input.Add(B("k"), EntryType.BlobIndex, BlobRef(MissingBlob), 9);
        input.Add(B("k"), EntryType.Value, B("old"), 4);
        AssertOutput(Run(input, []));
    }

    /// <summary>MissingBlobRepairPreservesSurvivingWideColumns / DeletesAllLostWideColumns.</summary>
    [TestMethod]
    public void WideEntitiesKeepSurvivingColumns()
    {
        var input = new TestInternalIterator();
        input.Add(B("e1"), EntryType.WideColumnEntity, Entity(("", BlobRef(MissingBlob), true), ("c1", BlobRef(LiveBlob, 7), true), ("c2", B("x"), false)), 5);
        input.Add(B("e2"), EntryType.WideColumnEntity, Entity(("c1", BlobRef(MissingBlob), true), ("c2", B("y"), false)), 6);
        input.Add(B("e3"), EntryType.WideColumnEntity, Entity(("c1", BlobRef(MissingBlob), true), ("c2", BlobRef(MissingBlob, 9), true)), 7);
        input.Add(B("e4"), EntryType.WideColumnEntity, Entity(("c1", BlobRef(LiveBlob), true)), 8);
        AssertOutput(Run(input, [], bottommost: false),
            "e1@5:entity[c1=blob10;c2=x;]",
            "e2@6:entity[c2=y;]",
            "e3@7:del",
            "e4@8:entity[c1=blob10;]");
    }

    /// <summary>
    /// MissingBlobRepairSingleDeleteRemainsValid: a SingleDelete whose matching value was lost becomes a deletion; the
    /// contract enforcement (SingleDelete followed by Delete) is not triggered by the repaired deletion.
    /// </summary>
    [TestMethod]
    public void SingleDeletePairedWithLostValue()
    {
        var input = new TestInternalIterator();
        input.Add(B("k"), EntryType.SingleDeletion, [], 9);
        input.Add(B("k"), EntryType.BlobIndex, BlobRef(MissingBlob), 8);
        input.Add(B("m"), EntryType.Value, B("vm"), 7);
        AssertOutput(Run(input, [], bottommost: false), "k@9:del", "m@7:put=vm");
        // Bottommost: the converted deletion is obsolete and dropped with the value.
        input = new TestInternalIterator();
        input.Add(B("k"), EntryType.SingleDeletion, [], 9);
        input.Add(B("k"), EntryType.BlobIndex, BlobRef(MissingBlob), 8);
        AssertOutput(Run(input, []));
        // MissingBlobRepairSingleDeleteSnapshotStripes: also across snapshot stripes the SingleDelete becomes a
        // deletion, and the older version stays for its snapshot.
        input = new TestInternalIterator();
        input.Add(B("k"), EntryType.SingleDeletion, [], 5);
        input.Add(B("k"), EntryType.BlobIndex, BlobRef(MissingBlob), 3);
        input.Add(B("k"), EntryType.Value, B("older"), 1);
        AssertOutput(Run(input, [2, 4], bottommost: false), "k@5:del", "k@3:del", "k@1:put=older");
        // MissingBlobRepairKeepsSingleDeleteEnforcement: a real SingleDelete + Delete still violates the contract.
        input = new TestInternalIterator();
        input.Add(B("k"), EntryType.SingleDeletion, [], 5);
        input.Add(B("k"), EntryType.Deletion, [], 3);
        RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() => Run(input, [], bottommost: false));
        Assert.AreEqual(StatusCode.Corruption, e.Code);
    }

    /// <summary>MissingBlobRepairRejectsMalformedIndices.</summary>
    [TestMethod]
    public void MalformedBlobIndexFails()
    {
        foreach (byte[] bad in new[] { Array.Empty<byte>(), new byte[] { 0x7f }, new byte[] { 1, 0x80 } })
        {
            var input = new TestInternalIterator();
            input.Add(B("k"), EntryType.BlobIndex, bad, 5);
            RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() => Run(input, []));
            Assert.AreEqual(StatusCode.Corruption, e.Code);
        }
    }

    /// <summary>MissingBlobRepairSeekAndNextUseRewrittenKeys: Seek lands on a rewritten entry of the target's sequence.</summary>
    [TestMethod]
    public void SeekUsesRewrittenKeys()
    {
        var input = new TestInternalIterator();
        input.Add(B("a"), EntryType.Value, B("va"), 3);
        input.Add(B("k"), EntryType.BlobIndex, BlobRef(MissingBlob), 7);
        input.Add(B("k"), EntryType.Value, B("old"), 6);
        input.Finish();
        (_, VersionStorageInfo vs) = MakeCompaction(bottommost: true);
        using var repair = new MissingBlobRepairIterator(input, vs, 0);
        repair.Seek(IKey("k", 7, EntryType.Deletion));
        Assert.IsTrue(repair.Valid);
        CollectionAssert.AreEqual(IKey("k", 7, EntryType.Deletion), repair.Key.ToArray());
        Assert.IsTrue(repair.IsRepairDeletion);
        Assert.AreEqual(0, repair.Value.Length);
        repair.Next();
        CollectionAssert.AreEqual(IKey("k", 6, EntryType.Value), repair.Key.ToArray());
        Assert.IsFalse(repair.IsRepairDeletion);
        repair.SeekToFirst();
        CollectionAssert.AreEqual(IKey("a", 3, EntryType.Value), repair.Key.ToArray());
    }

    /// <summary>
    /// HistoryGcKeepsScalarBlobTimestamp / HistoryGcKeepsWideBlobTimestamp (the timestamp fix of the same commit): at
    /// the bottommost level below full_history_ts_low, an output referencing a blob file keeps its timestamp (the blob
    /// record stores the user key with it) and only the sequence number is zeroed; other outputs get the minimum
    /// timestamp as before.
    /// </summary>
    [TestMethod]
    public void HistoryGcKeepsExternalBlobTimestamps()
    {
        static byte[] Key(string k, ulong ts)
        {
            var u = new byte[k.Length + 8];
            Encoding.UTF8.GetBytes(k, u);
            Coding.EncodeFixed64(u.AsSpan(k.Length), ts);
            return u;
        }
        var icmp = new InternalKeyComparator(Comparator.BytewiseWithU64Ts);
        var input = new TestInternalIterator(icmp);
        input.Add(Key("a", 5), EntryType.BlobIndex, BlobRef(LiveBlob), 5);
        input.Add(Key("b", 6), EntryType.WideColumnEntity, Entity(("c", BlobRef(LiveBlob), true)), 6);
        input.Add(Key("c", 7), EntryType.Value, B("vc"), 7);
        input.Finish();
        var options = new ColumnFamilyOptions { NumLevels = 3, LevelCompactionDynamicLevelBytes = false, Ttl = 0, Comparator = Comparator.BytewiseWithU64Ts };
        var file = new FileMetaData { FileNumber = 1, FileSize = 1, Smallest = RocksDb.Managed.Tests.Table.TableTestUtil.IKey(Key("a", 9), 9, EntryType.Value), Largest = RocksDb.Managed.Tests.Table.TableTestUtil.IKey(Key("z", 0), 1, EntryType.Value) };
        var vs = new VersionStorageInfo(icmp, 3, options, [[], [file], []]);
        var c = new Compaction(vs, options, [new CompactionInputFiles(1, [file])], 1, 1 << 20, 1 << 30, 0, CompressionType.None,
            new List<FileMetaData>(), CompactionReason.ManualCompaction, 0, false, true);
        byte[] low = new byte[8];
        Coding.EncodeFixed64(low, 100);
        using var it = new CompactionIterator(input, icmp, null, [], DbFormat.MaxSequenceNumber, RangeDelAggregator.ForCompaction(icmp, []), c, null, true, default)
        {
            FullHistoryTsLow = low,
        };
        var seen = new List<string>();
        input.SeekToFirst();
        for (it.SeekToFirst(); it.Valid; it.Next())
        {
            ReadOnlySpan<byte> uk = it.UserKey;
            DbFormat.UnpackSequenceAndType(DbFormat.ExtractFooter(it.Key), out ulong seq, out _);
            seen.Add(Encoding.UTF8.GetString(uk[..^8]) + "/ts" + Coding.DecodeFixed64(uk[^8..]) + "@" + seq);
        }
        CollectionAssert.AreEqual(new[] { "a/ts5@0", "b/ts6@0", "c/ts0@0" }, seen, string.Join(" | ", seen));
    }

    /// <summary>
    /// SaveBlobFilesToWithMissingOldestReference: the oldest blob file number is taken over every retained table file,
    /// so a live blob file newer than a missing one that a table file still references is kept.
    /// </summary>
    [TestMethod]
    public void VersionKeepsBlobFilesNewerThanAMissingOldestReference()
    {
        var sst = new FileMetaData { FileNumber = 1, FileSize = 1, Smallest = IKey("a", 1, EntryType.Value), Largest = IKey("b", 1, EntryType.Value), OldestBlobFileNumber = 5 };
        BlobFileMetaData[] baseFiles = [new BlobFileMetaData(new BlobFileAddition(7, 1, 100, "", []), 0, 0, [])];
        BlobFileMetaData[] result = BlobFileMetaData.Build(baseFiles, null, [Array.Empty<FileMetaData>(), new[] { sst }]);
        Assert.AreEqual(1, result.Length);
        Assert.AreEqual(7UL, result[0].BlobFileNumber);
        // Without blob references in any table file, no blob file is valid.
        sst.OldestBlobFileNumber = FileMetaData.InvalidBlobFileNumber;
        Assert.AreEqual(0, BlobFileMetaData.Build(baseFiles, null, [Array.Empty<FileMetaData>(), new[] { sst }]).Length);
    }

    // ---- DB level ------------------------------------------------------------------------------------------------

    private static ColumnFamilyOptions RepairCf(ulong minBlobSize = 0) => new()
    {
        EnableBlobFiles = true,
        MinBlobSize = minBlobSize,
        EnableBlobGarbageCollection = false,
        DisableAutoCompactions = true,
        NumLevels = 3,
        LevelCompactionDynamicLevelBytes = false,
    };

    private static ulong[] LiveBlobFiles(RocksDatabase db)
    {
        BlobFileMetaData[] blobs = db.DefaultColumnFamily.Data.Current.Storage.BlobFiles;
        var n = new ulong[blobs.Length];
        for (int i = 0; i < blobs.Length; i++) n[i] = blobs[i].BlobFileNumber;
        return n;
    }

    private static List<ulong> TableFiles(RocksDatabase db)
    {
        var list = new List<ulong>();
        foreach (LiveFileMetadata f in db.GetLiveFilesMetadata()) list.Add(f.FileNumber);
        list.Sort();
        return list;
    }

    private static void AssertNotFound(RocksDatabase db, string key) => Assert.IsNull(db.Get(B(key)), key);

    /// <summary>
    /// RecoverMissingNonOldestBlob: a, c (and an older b kept for a snapshot) in the first blob file, b, d in the second;
    /// everything compacted into one table file, then the second blob file deleted and the DB reopened with
    /// best_efforts_recovery, which leaves the table file referencing the missing blob file. Returns the open DB.
    /// </summary>
    private static RocksDatabase RecoverMissingNonOldestBlob(MemoryFileSystem fs, ColumnFamilyOptions cf, bool preserveOlderValue, out ulong missing,
        Func<DbOptions, DbOptions>? configure = null)
    {
        DbOptions o = NewOptions(fs);
        using (RocksDatabase db = RocksDatabase.Open(DbPath, o, cf))
        {
            db.Put(B("a"), B("va"));
            db.Put(B("c"), B("vc"));
            if (preserveOlderValue) db.Put(B("b"), B("old"));
            db.Flush();
            Snapshot? snapshot = preserveOlderValue ? db.GetSnapshot() : null;
            try
            {
                db.Put(B("b"), B("vb"));
                db.Put(B("d"), B("vd"));
                db.Flush();
                ulong[] blobs = LiveBlobFiles(db);
                Assert.AreEqual(2, blobs.Length);
                missing = blobs[^1];
                db.CompactRange(new CompactRangeOptions(), null, null);
                Assert.AreEqual(1, TableFiles(db).Count);
            }
            finally
            {
                snapshot?.Dispose();
            }
        }
        fs.DeleteFile(FileNames.BlobFileName(DbPath, missing));
        DbOptions recovery = NewOptions(fs);
        recovery.BestEffortsRecovery = true;
        if (configure is not null) recovery = configure(recovery);
        RocksDatabase reopened = RocksDatabase.Open(DbPath, recovery, cf);
        ulong[] live = LiveBlobFiles(reopened);
        Assert.AreEqual(1, live.Length);
        Assert.AreNotEqual(missing, live[0]);
        Assert.AreEqual(1, TableFiles(reopened).Count);
        return reopened;
    }

    /// <summary>
    /// RepairMissingNonOldestBlobAfterBestEffortsRecovery: the repair rewrites the selected files (also at the bottommost
    /// level with BottommostLevelCompaction.Skip), reads no blob payload, keeps the healthy blob file and turns the lost
    /// values into deletions; the DB then reopens normally.
    /// </summary>
    [TestMethod]
    public void RepairMissingNonOldestBlobAfterBestEffortsRecovery()
    {
        MemoryFileSystem fs = NewFs();
        var stats = new Statistics();
        ulong missing;
        using (RocksDatabase db = RecoverMissingNonOldestBlob(fs, RepairCf(), false, out missing, o =>
               {
                   o.Statistics = stats;
                   return o;
               }))
        {
            ulong[] healthy = LiveBlobFiles(db);
            List<ulong> before = TableFiles(db);
            stats.Reset();
            db.CompactRange(new CompactRangeOptions
            {
                SkipMissingBlobFiles = true,
                BottommostLevelCompaction = BottommostLevelCompaction.Skip,
                MaxSubcompactions = 2,
                BlobGarbageCollectionPolicy = BlobGarbageCollectionPolicy.Disable,
            }, null, null);
            Assert.IsTrue(stats.GetTickerCount(Ticker.CompactReadBytes) > 0);
            Assert.AreEqual(0UL, stats.GetTickerCount(Ticker.BlobDbBlobFileBytesRead));
            foreach (ulong n in TableFiles(db)) CollectionAssert.DoesNotContain(before, n);
            CollectionAssert.AreEqual(healthy, LiveBlobFiles(db));
            Assert.AreEqual("va", GetString(db, "a"));
            Assert.AreEqual("vc", GetString(db, "c"));
            AssertNotFound(db, "b");
            AssertNotFound(db, "d");
        }
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), RepairCf()))
        {
            Assert.AreEqual("va", GetString(db, "a"));
            Assert.AreEqual("vc", GetString(db, "c"));
            AssertNotFound(db, "b");
            AssertNotFound(db, "d");
        }
    }

    /// <summary>
    /// RepairMissingBlobPreservesSnapshotDeletionSemantics: an older value of a lost key, kept for a snapshot that no
    /// longer exists, stays hidden by the repaired deletion.
    /// </summary>
    [TestMethod]
    public void RepairKeepsOlderVersionsHidden()
    {
        MemoryFileSystem fs = NewFs();
        using RocksDatabase db = RecoverMissingNonOldestBlob(fs, RepairCf(), true, out _);
        db.CompactRange(new CompactRangeOptions { SkipMissingBlobFiles = true }, null, null);
        AssertNotFound(db, "b");
        AssertNotFound(db, "d");
        Assert.AreEqual("va", GetString(db, "a"));
    }

    /// <summary>
    /// MissingBlobRepairIsScopedToCompactRange: a normal compaction of the recovered DB fails on the missing blob file;
    /// the repair applies to its own CompactRange call only.
    /// </summary>
    [TestMethod]
    public void RepairIsScopedToItsCompactRangeCall()
    {
        MemoryFileSystem fs = NewFs();
        using RocksDatabase db = RecoverMissingNonOldestBlob(fs, RepairCf(), false, out _, o =>
        {
            o.ParanoidChecks = false;
            return o;
        });
        db.Put(B("b"), B("replacement"));
        db.Flush();
        RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() => db.CompactRange(new CompactRangeOptions(), null, null));
        Assert.AreEqual(StatusCode.Corruption, e.Code, e.Message);
        db.CompactRange(new CompactRangeOptions { SkipMissingBlobFiles = true }, null, null);
        Assert.AreEqual("replacement", GetString(db, "b"));
        Assert.AreEqual("va", GetString(db, "a"));
        AssertNotFound(db, "d");
        db.CompactRange(new CompactRangeOptions(), null, null);
        Assert.AreEqual("replacement", GetString(db, "b"));
    }

    /// <summary>
    /// A wide entity whose blob-backed column is lost keeps its inline columns; an entity whose every column is lost
    /// becomes a deletion.
    /// </summary>
    [TestMethod]
    public void RepairKeepsSurvivingEntityColumns()
    {
        MemoryFileSystem fs = NewFs();
        ColumnFamilyOptions cf = RepairCf(minBlobSize: 16);
        string big = new('x', 64);
        ulong missing;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
        {
            db.Put(B("a"), B(big));
            db.Put(B("z"), B(big)); // the second flush overlaps the first: the compaction merges them into one table file
            db.Flush();
            db.PutEntity(B("e1"), [new WideColumn(B("big"), B(big)), new WideColumn(B("small"), B("s"))]);
            db.PutEntity(B("e2"), [new WideColumn(B(""), B(big))]);
            db.Flush();
            ulong[] blobs = LiveBlobFiles(db);
            Assert.AreEqual(2, blobs.Length);
            missing = blobs[^1];
            db.CompactRange(new CompactRangeOptions(), null, null);
            Assert.AreEqual(1, TableFiles(db).Count);
        }
        fs.DeleteFile(FileNames.BlobFileName(DbPath, missing));
        DbOptions recovery = NewOptions(fs);
        recovery.BestEffortsRecovery = true;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, recovery, cf))
        {
            Assert.AreEqual(1, LiveBlobFiles(db).Length);
            db.CompactRange(new CompactRangeOptions { SkipMissingBlobFiles = true }, null, null);
            Assert.AreEqual(big, GetString(db, "a"));
            WideColumns? e1 = db.GetEntity(B("e1"));
            Assert.IsNotNull(e1);
            Assert.AreEqual(1, e1.Count);
            Assert.AreEqual("small", Encoding.UTF8.GetString(e1.GetName(0)));
            Assert.AreEqual("s", Encoding.UTF8.GetString(e1.GetValue(0)));
            // The default column is gone: Get returns an empty value.
            Assert.AreEqual("", GetString(db, "e1"));
            Assert.IsNull(db.GetEntity(B("e2")));
        }
    }

    /// <summary>RepairMissingBlobWithNoLiveBlobMetadata: the only blob file is missing (the version has no blob files).</summary>
    [TestMethod]
    public void RepairWithNoLiveBlobFile()
    {
        MemoryFileSystem fs = NewFs();
        ulong blob;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), RepairCf()))
        {
            db.Put(B("a"), B("va"));
            db.Flush();
            blob = LiveBlobFiles(db)[0];
        }
        fs.DeleteFile(FileNames.BlobFileName(DbPath, blob));
        DbOptions recovery = NewOptions(fs);
        recovery.BestEffortsRecovery = true;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, recovery, RepairCf()))
        {
            Assert.AreEqual(0, LiveBlobFiles(db).Length);
            db.CompactRange(new CompactRangeOptions { SkipMissingBlobFiles = true }, null, null);
            AssertNotFound(db, "a");
            Assert.AreEqual(0, TableFiles(db).Count);
        }
    }

    /// <summary>MissingBlobRepairDisablesTrivialMovesPerCall: a repair rewrites a file a normal call would move.</summary>
    [TestMethod]
    public void RepairDisablesTrivialMoves()
    {
        MemoryFileSystem fs = NewFs();
        using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), RepairCf());
        var skipBottommost = new CompactRangeOptions { BottommostLevelCompaction = BottommostLevelCompaction.Skip };
        // A normal call moves the file down without rewriting it.
        db.Put(B("a"), B("va"));
        db.Flush();
        List<ulong> before = TableFiles(db);
        db.CompactRange(skipBottommost, null, null);
        CollectionAssert.AreEqual(before, TableFiles(db));
        // The repair rewrites it.
        db.CompactRange(new CompactRangeOptions { SkipMissingBlobFiles = true, BottommostLevelCompaction = BottommostLevelCompaction.Skip }, null, null);
        List<ulong> after = TableFiles(db);
        Assert.AreEqual(1, after.Count);
        CollectionAssert.DoesNotContain(before, after[0]);
        Assert.AreEqual("va", GetString(db, "a"));
        // The option does not stick: the next normal call moves again.
        db.Put(B("b"), B("vb"));
        db.Flush();
        List<ulong> withNew = TableFiles(db);
        db.CompactRange(skipBottommost, B("b"), B("b"));
        CollectionAssert.AreEquivalent(withNew, TableFiles(db));
        Assert.AreEqual("vb", GetString(db, "b"));
    }

    private sealed class CountingService : CompactionService
    {
        public int Scheduled;

        public override string Name => "CountingService";

        public override ValueTask<CompactionServiceScheduleResponse> ScheduleAsync(CompactionServiceJobInfo info, ReadOnlyMemory<byte> input,
            CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Scheduled);
            return base.ScheduleAsync(info, input, cancellationToken);
        }
    }

    /// <summary>MissingBlobRepairRunsLocallyPerCall: the repair bypasses the compaction service; other calls use it.</summary>
    [TestMethod]
    public void RepairBypassesTheCompactionService()
    {
        MemoryFileSystem fs = NewFs();
        var service = new CountingService();
        DbOptions o = NewOptions(fs);
        o.CompactionService = service;
        // Without blob files, so that the other calls are eligible for the service (the port runs blob compactions locally).
        ColumnFamilyOptions cf = RepairCf();
        cf.EnableBlobFiles = false;
        using RocksDatabase db = RocksDatabase.Open(DbPath, o, cf);
        db.Put(B("a"), B("va"));
        db.Flush();
        db.Put(B("a"), B("va2"));
        db.Flush();
        db.CompactRange(new CompactRangeOptions { SkipMissingBlobFiles = true }, null, null);
        Assert.AreEqual(0, service.Scheduled);
        db.Put(B("a"), B("va3"));
        db.Flush();
        db.CompactRange(new CompactRangeOptions { BottommostLevelCompaction = BottommostLevelCompaction.Force }, null, null);
        Assert.IsTrue(service.Scheduled > 0);
        Assert.AreEqual("va3", GetString(db, "a"));
    }

    /// <summary>MissingBlobRepairRejectsFIFOWithoutFlushing: FIFO fails with NotSupported before flushing.</summary>
    [TestMethod]
    public void FifoIsNotSupported()
    {
        MemoryFileSystem fs = NewFs();
        ColumnFamilyOptions cf = RepairCf();
        cf.CompactionStyle = CompactionStyle.Fifo;
        cf.NumLevels = 1;
        using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf);
        db.Put(B("a"), B("va"));
        RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() => db.CompactRange(new CompactRangeOptions { SkipMissingBlobFiles = true }, null, null));
        Assert.AreEqual(StatusCode.NotSupported, e.Code);
        StringAssert.Contains(e.Message, "FIFO compaction does not support missing blob file repair.");
        Assert.AreEqual(0, TableFiles(db).Count);
    }
}
