using System.Globalization;
using System.Text;
using RocksDb.Managed.Db;
using RocksDb.Managed.Env;
using RocksDb.Managed.Table;
using RocksDb.Managed.Table.Filters;
using static RocksDb.Managed.Tests.Db.DbTestUtil;
using static RocksDb.Managed.Tests.Table.TableTestUtil;
using CompressionType = RocksDb.Managed.Compression.CompressionType;

namespace RocksDb.Managed.Tests.Validation;

/// <summary>
/// Upstream 11.14.0 catch-up, table layer (ee13e2a64..v11.14.0): ports of the tests of
/// ea5db0c14 "Fix format_version=8 common prefix extending past a user key (#15556)" (db_etc3_test CommonKeyPrefix*),
/// 8437f701c "Fix MultiGet with empty prefix filter partitions (#15589)" (db_bloom_filter_test
/// PartitionedPrefixFilterMultiGetKeysOutOfDomain) and 75e965d2a "Validate table factory options when creating a
/// column family (#15514)" (column_family_test CreateRejectsOptionsThatOpenRejects). See docs/validation.md
/// "Upstream 11.14.0 catch-up: table layer".
/// </summary>
[TestClass]
public sealed class Upstream1114TableLayerTests
{
    // ------------------------------------------------------------------------------------------ #15556 helpers

    private const string OldWriterHook = "BlockBuilder::AddWithLastKeyImpl:CommonPrefixUserKeySize";
    private const string DataDetectHook = "Block::InitializeDataBlockCommonPrefixCheck:LastUserKeyShorter";
    private const string IndexDetectHook = "Block::InitializeIndexBlockCommonPrefixCheck:LastUserKeyShorter";

    /// <summary>"ab\x01c": a Put of "ab" after it in reverse bytewise order shares "ab\x01" (its type byte).</summary>
    private static readonly byte[] PutLonger = [(byte)'a', (byte)'b', 0x01, (byte)'c'];

    private static string Hex(ReadOnlySpan<byte> b) => Convert.ToHexString(b).ToLowerInvariant();

    /// <summary>Data and index blocks found to have a last user key shorter than their common prefix.</summary>
    private sealed class ShortLastUserKeyBlockCounts
    {
        public int Data;
        public int Index;
    }

    /// <summary>
    /// PreviouslyBuggyCommonPrefixOptions: the configuration in which RocksDB 11.10 through 11.13 could write a common
    /// prefix extending past a user key: format_version=8 (default optimize_key_common_prefix) and
    /// ReverseBytewiseComparator.
    /// </summary>
    private static ColumnFamilyOptions PreviouslyBuggyCommonPrefixOptions(ColumnFamilyOptions o)
    {
        o.Comparator = Comparator.ReverseBytewise;
        o.DisableAutoCompactions = true;
        o.TableOptions.FormatVersion = 8;
        return o;
    }

    /// <summary>
    /// Runs <paramref name="body"/> with the detection hooks counting into the returned counts and, when
    /// <paramref name="oldWriter"/>, with BlockBuilder computing the common prefix as RocksDB 11.10 through 11.13 did
    /// (SimulateOldCommonPrefixWriter), until <paramref name="body"/> calls the stop action it is given.
    /// </summary>
    private static ShortLastUserKeyBlockCounts WithCommonPrefixHooks(bool oldWriter, Action<Action> body)
    {
        var counts = new ShortLastUserKeyBlockCounts();
        TestHooks.Set(DataDetectHook, () => Interlocked.Increment(ref counts.Data));
        TestHooks.Set(IndexDetectHook, () => Interlocked.Increment(ref counts.Index));
        if (oldWriter) TestHooks.SetInt(OldWriterHook, static (ref int size) => size = int.MaxValue);
        try
        {
            body(static () => TestHooks.SetInt(OldWriterHook, null));
        }
        finally
        {
            TestHooks.SetInt(OldWriterHook, null);
            TestHooks.Set(DataDetectHook, null);
            TestHooks.Set(IndexDetectHook, null);
        }
        return counts;
    }

    private static RocksDatabase OpenDb(MemoryFileSystem fs, DbOptions options, ColumnFamilyOptions cf)
    {
        options.CreateIfMissing = true;
        options.FileSystem = fs;
        return RocksDatabase.Open(DbPath, options, cf);
    }

    private static string? Get(RocksDatabase db, byte[] key) => S(db.Get(key));

    private static string? Get(RocksDatabase db, byte[] key, Snapshot snapshot) => S(db.Get(new ReadOptions { Snapshot = snapshot }, key));

    private static void AssertSeek(Iterator it, byte[] target, byte[] expectedKey)
    {
        it.Seek(target);
        Assert.IsTrue(it.Valid, "Seek " + Hex(target));
        Assert.AreEqual(Hex(expectedKey), Hex(it.Key), "Seek " + Hex(target));
    }

    private static void AssertSeekForPrev(Iterator it, byte[] target, byte[] expectedKey)
    {
        it.SeekForPrev(target);
        Assert.IsTrue(it.Valid, "SeekForPrev " + Hex(target));
        Assert.AreEqual(Hex(expectedKey), Hex(it.Key), "SeekForPrev " + Hex(target));
    }

    // ------------------------------------------------------------------------------------------ #15556: BlockBuilder

    /// <summary>
    /// BlockBuilder::AddWithLastKeyImpl (#15556): the common prefix of a non-restart key is limited to its user key.
    /// [ab\x01c, ab] (reverse bytewise order) in one restart interval: the old computation stored "ab\x01" (the Put's
    /// type byte), the fixed one "ab". The block from the old computation is detected (data and index forms), and the
    /// managed block iterator reads both correctly.
    /// </summary>
    [TestMethod]
    [DoNotParallelize]
    public void BlockBuilderLimitsCommonPrefixToEachUserKey()
    {
        var icmp = new InternalKeyComparator(Comparator.ReverseBytewise);
        byte[][] keys = [IKey(PutLonger, 5), IKey("ab", 4), IKey("ab", 3)];

        static (byte[] Block, int Prefix) Build(byte[][] keys, bool isIndex)
        {
            using var b = new BlockBuilder(16, true, isIndex, DataBlockIndexType.BinarySearch, 0.75, useCommonPrefix: true, isUserKey: false);
            for (int i = 0; i < keys.Length; i++) b.Add(keys[i], Encoding.ASCII.GetBytes("v" + i.ToString(CultureInfo.InvariantCulture)));
            byte[] block = b.Finish().ToArray();
            using Block parsed = Block.CreateCopy(block);
            return (block, parsed.CommonPrefixLength);
        }

        (byte[] fixedData, int fixedPrefix) = Build(keys, isIndex: false);
        Assert.AreEqual(2, fixedPrefix);
        Block fixedBlock = Block.CreateCopy(fixedData);
        try
        {
            Assert.IsFalse(fixedBlock.DataBlockLastUserKeyShorterThanCommonPrefix());
        }
        finally
        {
            fixedBlock.Release();
        }

#if DEBUG
        byte[] oldData = [];
        WithCommonPrefixHooks(oldWriter: true, _ => oldData = Build(keys, isIndex: false).Block);
        Block oldBlock = Block.CreateCopy(oldData);
        try
        {
            Assert.AreEqual(3, oldBlock.CommonPrefixLength);
            Assert.IsTrue(oldBlock.DataBlockLastUserKeyShorterThanCommonPrefix());
            using var it = new BlockIter();
            it.InitializeData(oldBlock, icmp, BlockIter.DisableGlobalSequenceNumber);
            // Every entry is found by a full-key seek, and iteration returns the stored keys.
            for (int i = 0; i < keys.Length; i++)
            {
                it.Seek(keys[i]);
                Assert.IsTrue(it.Valid);
                Assert.AreEqual(Hex(keys[i]), Hex(it.Key));
                it.SeekForPrev(keys[i]);
                Assert.IsTrue(it.Valid);
                Assert.AreEqual(Hex(keys[i]), Hex(it.Key));
            }
            it.Seek(LookupKey("ab"));
            Assert.AreEqual(Hex(keys[1]), Hex(it.Key));
            int n = 0;
            for (it.SeekToFirst(); it.Valid; it.Next()) Assert.AreEqual(Hex(keys[n++]), Hex(it.Key));
            Assert.AreEqual(keys.Length, n);
        }
        finally
        {
            oldBlock.Release();
        }

        // Index form (value delta encoding, values are encoded block handles).
        byte[] oldIndex = [];
        WithCommonPrefixHooks(oldWriter: true, _ =>
        {
            using var b = new BlockBuilder(16, true, true, DataBlockIndexType.BinarySearch, 0.75, useCommonPrefix: true, isUserKey: false);
            ulong offset = 0;
            Span<byte> full = stackalloc byte[BlockHandle.MaxEncodedLength];
            // IndexValue::EncodeTo with the previous handle: the signed varint of the size difference (0).
            ReadOnlySpan<byte> delta = [0];
            for (int i = 0; i < keys.Length; i++)
            {
                var h = new BlockHandle(offset, 100);
                int fn = h.EncodeTo(full);
                b.Add(keys[i], full[..fn], delta, false);
                offset += 100 + 5;
            }
            oldIndex = b.Finish().ToArray();
        });
        Block indexBlock = Block.CreateCopy(oldIndex);
        try
        {
            Assert.AreEqual(3, indexBlock.CommonPrefixLength);
            Assert.IsTrue(indexBlock.IndexBlockLastUserKeyShorterThanCommonPrefix(icmp, keyIncludesSeq: true, valueIsFull: false,
                haveFirstKey: false, valueDeltaEscape: false));
            // Index blocks of user keys need no check.
            Assert.IsFalse(indexBlock.IndexBlockLastUserKeyShorterThanCommonPrefix(icmp, keyIncludesSeq: false, valueIsFull: false,
                haveFirstKey: false, valueDeltaEscape: false));
        }
        finally
        {
            indexBlock.Release();
        }
#endif
    }

    // ------------------------------------------------------------------------------------------ #15556: DB tests

    /// <summary>db_etc3_test CommonKeyPrefixWithShorterKeyAfterLongerKey: the fixed writer; no block is detected.</summary>
    [TestMethod]
    [DoNotParallelize]
    public void CommonKeyPrefixWithShorterKeyAfterLongerKey()
    {
        MemoryFileSystem fs = NewFs();
        ShortLastUserKeyBlockCounts counts = WithCommonPrefixHooks(oldWriter: false, _ =>
        {
            using RocksDatabase db = OpenDb(fs, new DbOptions(), PreviouslyBuggyCommonPrefixOptions(new ColumnFamilyOptions()));
            db.Put(B("xy"), B("old"));
            db.Flush();
            byte[] delLong = [(byte)'x', (byte)'y', 0x00, (byte)'c'];
            db.Put(delLong, B("long"));
            db.Delete(B("xy"));
            db.Flush();
            Assert.AreEqual("long", Get(db, delLong));
            Assert.IsNull(Get(db, B("xy")));

            db.Put(PutLonger, B("long"));
            db.Put(B("ab"), B("short"));
            db.Flush();
            Assert.AreEqual("long", Get(db, PutLonger));
            Assert.AreEqual("short", Get(db, B("ab")));

            using Iterator it = db.NewIterator();
            AssertSeek(it, B("ab"), B("ab"));
        });
        Assert.AreEqual(0, counts.Data);
        Assert.AreEqual(0, counts.Index);
    }

    /// <summary>
    /// db_etc3_test CommonKeyPrefixReadsBlocksWithShorterKey: Get, MultiGet, Seek and SeekForPrev on a data block whose
    /// stored prefix extends past a user key, before and after a compaction with two subcompactions.
    /// </summary>
    [TestMethod]
    [DoNotParallelize]
    public void CommonKeyPrefixReadsBlocksWithShorterKey()
    {
        MemoryFileSystem fs = NewFs();
        string big = new('v', 2000);
        ShortLastUserKeyBlockCounts counts = WithCommonPrefixHooks(oldWriter: true, stopOldWriter =>
        {
            ColumnFamilyOptions cf = PreviouslyBuggyCommonPrefixOptions(new ColumnFamilyOptions
            {
                Compression = CompressionType.None,
                TargetFileSizeBase = 1024,
            });
            cf.TableOptions.BlockSize = 1000;
            cf.TableOptions.BlockSizeDeviation = 0;
            using RocksDatabase db = OpenDb(fs, new DbOptions { MaxSubcompactions = 2 }, cf);
            // Data block [ab\x01c, ab] with common prefix "ab\x01".
            db.Put(B("c"), B(big));
            db.Put(PutLonger, B("x"));
            db.Put(B("ab"), B(big));
            db.Put(B("aa"), B(big));
            db.Flush();
            db.Put(B("b"), B("y"));
            db.Flush();
            stopOldWriter();

            void Verify()
            {
                Assert.AreEqual(big, Get(db, B("ab")));
                Assert.AreEqual("x", Get(db, PutLonger));
                byte[]?[] mg = db.MultiGet([B("ab"), PutLonger]);
                Assert.AreEqual(big, S(mg[0]));
                Assert.AreEqual("x", S(mg[1]));
                using Iterator it = db.NewIterator();
                // "ab\x01" equals the common prefix.
                foreach (byte[] target in new[] { B("ab"), new byte[] { (byte)'a', (byte)'b', 0 }, new byte[] { (byte)'a', (byte)'b', 1 } })
                {
                    AssertSeek(it, target, B("ab"));
                }
                AssertSeekForPrev(it, B("ab"), B("ab"));
                AssertSeekForPrev(it, [(byte)'a', (byte)'b', 1], PutLonger);
            }

            Verify();
            // With subcompactions, a compaction starts by seeking to a key.
            db.CompactRange();
            Verify();
        });
#if DEBUG
        Assert.IsTrue(counts.Data > 0, "the old writer produced a block whose last user key is shorter than its prefix");
#endif
    }

    /// <summary>
    /// db_etc3_test CommonKeyPrefixIteratesBlocksWithShorterKey: forward and reverse scans, with and without a snapshot,
    /// that seek internally (max_sequential_skip_in_iterations, direction changes) into such a block.
    /// </summary>
    [TestMethod]
    [DoNotParallelize]
    public void CommonKeyPrefixIteratesBlocksWithShorterKey()
    {
        MemoryFileSystem fs = NewFs();
        ShortLastUserKeyBlockCounts counts = WithCommonPrefixHooks(oldWriter: true, stopOldWriter =>
        {
            using RocksDatabase db = OpenDb(fs, new DbOptions(),
                PreviouslyBuggyCommonPrefixOptions(new ColumnFamilyOptions { Compression = CompressionType.None }));
            db.Put(B("c"), B("vc"));
            db.Put(B("aa"), B("va"));
            db.Flush();
            // Data block [ab\x01c, ab] with common prefix "ab\x01".
            db.Put(PutLonger, B("vl"));
            db.Put(B("ab"), B("v0"));
            db.Flush();
            stopOldWriter();
            using Snapshot snap = db.GetSnapshot();
            for (int i = 1; i <= 10; i++)
            {
                db.Put(B("ab"), B("v" + i.ToString(CultureInfo.InvariantCulture)));
                db.Flush();
            }

            string Scan(Snapshot? s, bool forward)
            {
                using Iterator it = db.NewIterator(new ReadOptions { Snapshot = s });
                var sb = new StringBuilder();
                if (forward) it.SeekToFirst();
                else it.SeekToLast();
                while (it.Valid)
                {
                    sb.Append(Hex(it.Key)).Append('=').Append(Encoding.ASCII.GetString(it.Value)).Append(' ');
                    if (forward) it.Next();
                    else it.Prev();
                }
                return sb.ToString();
            }

            // Hex keys: "c", ab\x01c, "ab", "aa".
            Assert.AreEqual("63=vc 61620163=vl 6162=v10 6161=va ", Scan(null, true));
            Assert.AreEqual("63=vc 61620163=vl 6162=v0 6161=va ", Scan(snap, true));
            Assert.AreEqual("6161=va 6162=v10 61620163=vl 63=vc ", Scan(null, false));
            Assert.AreEqual("6161=va 6162=v0 61620163=vl 63=vc ", Scan(snap, false));
            // Upstream also checks NUMBER_OF_RESEEKS_IN_ITERATION > 0; the managed DBIter reseeks after
            // max_sequential_skip_in_iterations but does not record that ticker.
        });
#if DEBUG
        Assert.IsTrue(counts.Data > 0);
#endif
    }

    /// <summary>
    /// db_etc3_test CommonKeyPrefixIndexBlockWithShorterKey: one key per data block; two versions of "ab" in adjacent
    /// data blocks make the index keys internal keys, so the old writer stores an index block prefix (16 keys per
    /// restart interval) that extends past a user key.
    /// </summary>
    [TestMethod]
    [DoNotParallelize]
    public void CommonKeyPrefixIndexBlockWithShorterKey()
    {
        MemoryFileSystem fs = NewFs();
        int indexFlagged = 0, dataFlagged = 0;
        ShortLastUserKeyBlockCounts counts = WithCommonPrefixHooks(oldWriter: true, stopOldWriter =>
        {
            ColumnFamilyOptions cf = PreviouslyBuggyCommonPrefixOptions(new ColumnFamilyOptions { Compression = CompressionType.None });
            cf.TableOptions.BlockSize = 1;
            cf.TableOptions.IndexBlockRestartInterval = 16;
            using RocksDatabase db = OpenDb(fs, new DbOptions(), cf);
            db.Put(PutLonger, B("x"));
            db.Put(B("ab"), B("v1"));
            using Snapshot snap = db.GetSnapshot();
            db.Put(B("ab"), B("v2"));
            db.Flush();
            stopOldWriter();

            void Verify()
            {
                Assert.AreEqual("v2", Get(db, B("ab")));
                Assert.AreEqual("v1", Get(db, B("ab"), snap));
                Assert.AreEqual("x", Get(db, PutLonger));
                byte[]?[] mg = db.MultiGet([B("ab"), PutLonger]);
                Assert.AreEqual("v2", S(mg[0]));
                Assert.AreEqual("x", S(mg[1]));
                foreach (Snapshot? s in new[] { null, snap })
                {
                    using Iterator it = db.NewIterator(new ReadOptions { Snapshot = s });
                    foreach (byte[] target in new[] { B("ab"), new byte[] { (byte)'a', (byte)'b', 1 } })
                    {
                        AssertSeek(it, target, B("ab"));
                        Assert.AreEqual(s is null ? "v2" : "v1", Encoding.ASCII.GetString(it.Value));
                    }
                    AssertSeekForPrev(it, [(byte)'a', (byte)'b', 1], PutLonger);
                }
            }

            Verify();
            db.CompactRange();
            Verify();
        });
        indexFlagged = counts.Index;
        dataFlagged = counts.Data;
#if DEBUG
        Assert.IsTrue(indexFlagged > 0, "the old writer produced an affected index block");
        Assert.AreEqual(0, dataFlagged);
#endif
    }

    /// <summary>Reverse bytewise order of user keys (the model's order).</summary>
    private sealed class ReverseBytewiseKeyComparer : IComparer<byte[]>
    {
        public static readonly ReverseBytewiseKeyComparer Instance = new();
        public int Compare(byte[]? x, byte[]? y) => -x.AsSpan().SequenceCompareTo(y);
    }

    /// <summary>
    /// db_etc3_test CommonKeyPrefixRandomizedReverse: random DBs whose user keys often extend each other, written with
    /// the old or the new prefix computation and varied block sizes, restart intervals, index types (including
    /// partitioned, with partitioned Bloom filters), separated KV storage, data block hash index,
    /// block_protection_bytes_per_key, cache_index_and_filter_blocks, prepopulate_block_cache (new writer only) and
    /// snapshots, sometimes with an ingested file that gets a global sequence number, checked against a model before
    /// and after compaction. With the new writer no block is detected as affected.
    /// </summary>
    [TestMethod]
    [DoNotParallelize]
    public void CommonKeyPrefixRandomizedReverse()
    {
        int baseSeed = Environment.TickCount;
        int flaggedByOldWriter = 0;
        // Upstream runs 60 rounds; fewer keep the managed suite fast, with old and new writers alternating.
        const int Rounds = 24;
        for (int round = 0; round < Rounds; round++)
        {
            int seed = baseSeed + round;
            string trace = "seed=" + seed.ToString(CultureInfo.InvariantCulture);
            var rnd = new Random(seed);
            bool oldWriter = round % 2 == 0;
            ShortLastUserKeyBlockCounts counts = WithCommonPrefixHooks(oldWriter, _ => RunRandomizedReverseRound(rnd, oldWriter, trace));
            if (oldWriter) flaggedByOldWriter += counts.Data + counts.Index;
            else Assert.AreEqual(0, counts.Data + counts.Index, trace + ": blocks from the current writer never need the check");
        }
#if DEBUG
        Assert.IsTrue(flaggedByOldWriter > 0, "some blocks from the old writer needed the check (base seed " + baseSeed.ToString(CultureInfo.InvariantCulture) + ")");
#endif
    }

    private static void RunRandomizedReverseRound(Random rnd, bool oldWriter, string trace)
    {
        MemoryFileSystem fs = NewFs();
        fs.CreateDirectoryIfMissing("/ext");
        var cf = new ColumnFamilyOptions { Compression = CompressionType.None };
        byte[] protection = [0, 1, 2, 4, 8];
        cf.BlockProtectionBytesPerKey = protection[rnd.Next(5)];
        BlockBasedTableOptions t = cf.TableOptions;
        // Small blocks make it more likely that the old writer's prefix extends past a user key.
        t.BlockSize = (ulong)(64 + rnd.Next(rnd.Next(2) == 0 ? 64 : 512));
        t.BlockSizeDeviation = 0;
        int[] restartIntervals = [1, 2, 4, 16];
        t.BlockRestartInterval = restartIntervals[rnd.Next(4)];
        t.IndexBlockRestartInterval = restartIntervals[rnd.Next(4)];
        t.FilterPolicy = new BloomFilterPolicy(10);
        switch (rnd.Next(4))
        {
            case 0:
                break;
            case 1:
                t.IndexType = IndexType.BinarySearchWithFirstKey;
                break;
            default:
                t.IndexType = IndexType.TwoLevelIndexSearch;
                t.MetadataBlockSize = (ulong)(64 + rnd.Next(64));
                t.PartitionFilters = true;
                t.DecouplePartitionedFilters = rnd.Next(2) == 0;
                break;
        }
        t.CacheIndexAndFilterBlocks = rnd.Next(2) == 0;
        if (!oldWriter && rnd.Next(2) == 0)
        {
            t.PrepopulateBlockCache = rnd.Next(2) == 0 ? PrepopulateBlockCache.FlushOnly : PrepopulateBlockCache.FlushAndCompaction;
        }
        t.SeparateKeyValueInDataBlock = rnd.Next(3) == 0;
        if (rnd.Next(3) == 0) t.DataBlockIndexType = DataBlockIndexType.BinaryAndHash;
        PreviouslyBuggyCommonPrefixOptions(cf);
        trace += " old=" + oldWriter + " index=" + t.IndexType + " restart=" + t.BlockRestartInterval.ToString(CultureInfo.InvariantCulture) + "/"
            + t.IndexBlockRestartInterval.ToString(CultureInfo.InvariantCulture) + " block=" + t.BlockSize.ToString(CultureInfo.InvariantCulture);

        byte[] RandKey(bool allowNoPrefix)
        {
            ReadOnlySpan<byte> alphabet = [0x00, 0x01, 0x02, (byte)'a', (byte)'b'];
            var k = new List<byte>();
            if (!allowNoPrefix || rnd.Next(4) != 0) k.AddRange("pp"u8);
            int len = rnd.Next(6);
            for (int i = 0; i < len; i++) k.Add(alphabet[rnd.Next(5)]);
            return k.ToArray();
        }

        var model = new SortedDictionary<byte[], string>(ReverseBytewiseKeyComparer.Instance);
        var keys = new List<byte[]>();
        var snapshots = new List<Snapshot>();
        using RocksDatabase db = OpenDb(fs, new DbOptions { MaxSubcompactions = (uint)(1 + rnd.Next(3)) }, cf);
        try
        {
            int numFiles = 1 + rnd.Next(3);
            for (int f = 0; f < numFiles; f++)
            {
                int n = 20 + rnd.Next(300);
                for (int i = 0; i < n; i++)
                {
                    byte[] k = RandKey(allowNoPrefix: false);
                    keys.Add(k);
                    if (rnd.Next(5) == 0)
                    {
                        db.Delete(k);
                        model.Remove(k);
                    }
                    else
                    {
                        string v = "v" + rnd.Next().ToString(CultureInfo.InvariantCulture);
                        db.Put(k, B(v));
                        model[k] = v;
                    }
                    // Snapshots keep older versions, which can make index keys internal keys.
                    if (rnd.Next(20) == 0) snapshots.Add(db.GetSnapshot());
                }
                db.Flush();
            }
            // Sometimes also ingest a file whose keys overlap the DB, so it is assigned a global sequence number.
            if (rnd.Next(2) == 0)
            {
                var fileKvs = new SortedDictionary<byte[], string>(ReverseBytewiseKeyComparer.Instance);
                int n = 10 + rnd.Next(100);
                for (int i = 0; i < n; i++) fileKvs[RandKey(allowNoPrefix: false)] = "i" + rnd.Next().ToString(CultureInfo.InvariantCulture);
                using (var w = new SstFileWriter(cf, fs))
                {
                    w.Open("/ext/ingest.sst");
                    foreach (KeyValuePair<byte[], string> kv in fileKvs)
                    {
                        w.Put(kv.Key, B(kv.Value));
                        keys.Add(kv.Key);
                        model[kv.Key] = kv.Value;
                    }
                    w.Finish();
                }
                db.IngestExternalFiles(["/ext/ingest.sst"], new IngestExternalFileOptions { AllowGlobalSeqNo = true });
            }

            var ordered = new List<KeyValuePair<byte[], string>>(model);
            void Verify(string phase)
            {
                string where = trace + " " + phase;
                foreach (byte[] k in keys)
                {
                    string? expected = model.TryGetValue(k, out string? v) ? v : null;
                    Assert.AreEqual(expected, Get(db, k), where + " key=" + Hex(k));
                }
                byte[]?[] mg = db.MultiGet(keys);
                for (int i = 0; i < keys.Count; i++)
                {
                    Assert.AreEqual(model.TryGetValue(keys[i], out string? v) ? v : null, S(mg[i]), where + " MultiGet key=" + Hex(keys[i]));
                }
                using Iterator it = db.NewIterator();
                int idx = 0;
                for (it.SeekToFirst(); it.Valid; it.Next(), idx++)
                {
                    Assert.IsTrue(idx < ordered.Count, where);
                    Assert.AreEqual(Hex(ordered[idx].Key), Hex(it.Key), where);
                }
                Assert.AreEqual(ordered.Count, idx, where);
                idx = ordered.Count - 1;
                for (it.SeekToLast(); it.Valid; it.Prev(), idx--)
                {
                    Assert.IsTrue(idx >= 0, where);
                    Assert.AreEqual(Hex(ordered[idx].Key), Hex(it.Key), where);
                }
                Assert.AreEqual(-1, idx, where);
                for (int p = 0; p < 400; p++)
                {
                    byte[] target = RandKey(allowNoPrefix: true);
                    // lower_bound: the first key >= target in the comparator's order.
                    int lb = 0;
                    while (lb < ordered.Count && ReverseBytewiseKeyComparer.Instance.Compare(ordered[lb].Key, target) < 0) lb++;
                    it.Seek(target);
                    if (lb == ordered.Count)
                    {
                        Assert.IsFalse(it.Valid, where + " Seek " + Hex(target));
                    }
                    else
                    {
                        Assert.IsTrue(it.Valid, where + " Seek " + Hex(target));
                        Assert.AreEqual(Hex(ordered[lb].Key), Hex(it.Key), where + " Seek " + Hex(target));
                    }
                    // upper_bound - 1: the last key <= target.
                    int ub = 0;
                    while (ub < ordered.Count && ReverseBytewiseKeyComparer.Instance.Compare(ordered[ub].Key, target) <= 0) ub++;
                    it.SeekForPrev(target);
                    if (ub == 0)
                    {
                        Assert.IsFalse(it.Valid, where + " SeekForPrev " + Hex(target));
                    }
                    else
                    {
                        Assert.IsTrue(it.Valid, where + " SeekForPrev " + Hex(target));
                        Assert.AreEqual(Hex(ordered[ub - 1].Key), Hex(it.Key), where + " SeekForPrev " + Hex(target));
                    }
                }
            }

            Verify("before compaction");
            db.CompactRange();
            Verify("after compaction");
        }
        finally
        {
            foreach (Snapshot s in snapshots) s.Dispose();
        }
    }

    // ------------------------------------------------------------------------------------------ #15589

    /// <summary>
    /// db_bloom_filter_test PartitionedPrefixFilterMultiGetKeysOutOfDomain (#15589): with partitioned prefix filters
    /// (whole_key_filtering = false) cut together with index partitions, a filter partition covering only keys outside
    /// the prefix extractor's domain is empty; MultiGet must not rule out those keys. The managed MultiGet checks
    /// InDomain before it consults the partition (as Get does), so it was not affected; this pins the behaviour.
    /// </summary>
    [TestMethod]
    [DataRow(false)]
    [DataRow(true)]
    public void PartitionedPrefixFilterMultiGetKeysOutOfDomain(bool decouple)
    {
        MemoryFileSystem fs = NewFs();
        var cf = new ColumnFamilyOptions { PrefixExtractor = SliceTransform.CreateFixedPrefix(4) };
        cf.TableOptions.FilterPolicy = new BloomFilterPolicy(10);
        cf.TableOptions.WholeKeyFiltering = false;
        cf.TableOptions.PartitionFilters = true;
        cf.TableOptions.DecouplePartitionedFilters = decouple;
        cf.TableOptions.IndexType = IndexType.TwoLevelIndexSearch;
        cf.TableOptions.MetadataBlockSize = 1;
        cf.TableOptions.BlockSize = 1;
        using RocksDatabase db = OpenDb(fs, new DbOptions(), cf);
        var keys = new List<byte[]>();
        var expected = new List<string?>();
        for (char c = 'a'; c <= 'j'; c++)
        {
            string k = c.ToString();
            keys.Add(B(k));
            expected.Add("v_" + k);
            db.Put(B(k), B("v_" + k));
        }
        db.Put(B("kkkk1"), B("v_kkkk1"));
        db.Flush();
        keys.Add(B("aaaa"));
        expected.Add(null);
        keys.Add(B("kkkk1"));
        expected.Add("v_kkkk1");

        for (int i = 0; i < keys.Count; i++) Assert.AreEqual(expected[i], Get(db, keys[i]), "Get " + S(keys[i]));
        byte[]?[] mg = db.MultiGet(keys);
        for (int i = 0; i < keys.Count; i++) Assert.AreEqual(expected[i], S(mg[i]), "MultiGet " + S(keys[i]));
        using var batch = new MultiGetBatch();
        foreach (byte[] k in keys) batch.Add(k);
        db.MultiGet(batch);
        for (int i = 0; i < keys.Count; i++)
        {
            Assert.AreEqual(expected[i] is null ? MultiGetStatus.NotFound : MultiGetStatus.Found, batch.GetStatus(i), "batch " + S(keys[i]));
            if (expected[i] is not null) Assert.AreEqual(expected[i], Encoding.ASCII.GetString(batch.GetValue(i)));
        }
    }

    // ------------------------------------------------------------------------------------------ #15514

    /// <summary>
    /// column_family_test CreateRejectsOptionsThatOpenRejects (#15514): CreateColumnFamily runs the table factory checks
    /// of DB::Open, so a block-based hash index without a prefix extractor is rejected at creation (InvalidArgument)
    /// instead of persisting a column family that makes the next open fail.
    /// </summary>
    [TestMethod]
    public void CreateColumnFamilyRejectsOptionsThatOpenRejects()
    {
        MemoryFileSystem fs = NewFs();
        var hashIndex = new ColumnFamilyOptions();
        hashIndex.TableOptions.IndexType = IndexType.HashSearch;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs)))
        {
            var ex = Assert.ThrowsExactly<RocksDbException>(() => db.CreateColumnFamily("hash_index", hashIndex));
            Assert.AreEqual(StatusCode.InvalidArgument, ex.Code);
            StringAssert.Contains(ex.Message, "Hash index is specified for block-based table, but prefix_extractor is not given");
            // The same options are accepted with a prefix extractor.
            hashIndex.PrefixExtractor = SliceTransform.CreateFixedPrefix(2);
            db.CreateColumnFamily("hash_index_ok", hashIndex);
        }
        // The rejected column family was not persisted: the DB reopens with exactly the accepted ones.
        using (RocksDatabase reopened = RocksDatabase.Open(DbPath, NewOptions(fs),
            [new ColumnFamilyDescriptor("default", new ColumnFamilyOptions()), new ColumnFamilyDescriptor("hash_index_ok", hashIndex)]))
        {
            Assert.IsNotNull(reopened.GetColumnFamily("hash_index_ok"));
        }
        // DB::Open rejects the same options (the check CreateColumnFamily now shares).
        var hashIndexNoPrefix = new ColumnFamilyOptions();
        hashIndexNoPrefix.TableOptions.IndexType = IndexType.HashSearch;
        var openEx = Assert.ThrowsExactly<RocksDbException>(() => RocksDatabase.Open(DbPath, NewOptions(fs),
            [new ColumnFamilyDescriptor("default", new ColumnFamilyOptions()), new ColumnFamilyDescriptor("hash_index_ok", hashIndexNoPrefix)]));
        Assert.AreEqual(StatusCode.InvalidArgument, openEx.Code);
    }
}
