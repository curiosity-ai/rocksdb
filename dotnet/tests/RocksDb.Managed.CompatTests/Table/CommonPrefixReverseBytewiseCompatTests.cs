using System.Globalization;
using System.Text;
using RocksDb.Managed.CompatTests.Infrastructure;
using RocksDb.Managed.Db;

namespace RocksDb.Managed.CompatTests.Table;

/// <summary>
/// Upstream #15556 (ea5db0c14, RocksDB 11.14): RocksDB 11.10 through 11.13 could write format_version=8 data and index
/// blocks whose stored common prefix extends past a user key when the comparator is ReverseBytewiseComparator. The
/// native package (11.12) is such a writer, so these tests let it write the problematic layouts and check that the
/// managed reader, which always compares reconstructed full keys within such blocks, reads them correctly (Get,
/// MultiGet, Seek, SeekForPrev, scans), before and after a managed compaction that rewrites them with the fixed
/// writer. In DEBUG builds the managed detection hooks confirm that native wrote affected blocks.
/// </summary>
[TestClass]
[DoNotParallelize]
public sealed class CommonPrefixReverseBytewiseCompatTests
{
    private const string DataDetectHook = "Block::InitializeDataBlockCommonPrefixCheck:LastUserKeyShorter";
    private const string IndexDetectHook = "Block::InitializeIndexBlockCommonPrefixCheck:LastUserKeyShorter";

    private static readonly byte[] PutLonger = [(byte)'a', (byte)'b', 0x01, (byte)'c'];

    private static byte[] B(string s) => Encoding.ASCII.GetBytes(s);

    private static string Hex(ReadOnlySpan<byte> b) => Convert.ToHexString(b).ToLowerInvariant();

    /// <summary>
    /// Native DB options from an options string, so that the comparator is the built-in ReverseBytewiseComparator
    /// (a C# comparator with that name would not enable the common prefix) and format_version = 8.
    /// </summary>
    private static RocksDbSharp.DbOptions NativeOptions(string tableOptions)
    {
        var baseOptions = new RocksDbSharp.DbOptions();
        var o = new RocksDbSharp.DbOptions();
        IntPtr text = System.Runtime.InteropServices.Marshal.StringToCoTaskMemUTF8(
            "create_if_missing=true;comparator=rocksdb.ReverseBytewiseComparator;compression=kNoCompression;disable_auto_compactions=true;" +
            "block_based_table_factory={format_version=8;" + tableOptions + "}");
        try
        {
            RocksDbSharp.Native.Instance.rocksdb_get_options_from_string(baseOptions.Handle, text, o.Handle);
        }
        finally
        {
            System.Runtime.InteropServices.Marshal.FreeCoTaskMem(text);
        }
        GC.KeepAlive(baseOptions);
        return o;
    }

    private static ColumnFamilyOptions ManagedOptions() => new() { Comparator = Comparator.ReverseBytewise };

    private static (int Data, int Index) CountDetections(Action body)
    {
        int data = 0, index = 0;
        TestHooks.Set(DataDetectHook, () => Interlocked.Increment(ref data));
        TestHooks.Set(IndexDetectHook, () => Interlocked.Increment(ref index));
        try
        {
            body();
        }
        finally
        {
            TestHooks.Set(DataDetectHook, null);
            TestHooks.Set(IndexDetectHook, null);
        }
        return (data, index);
    }

    /// <summary>db_etc3_test CommonKeyPrefixReadsBlocksWithShorterKey's layout, written by native 11.12.</summary>
    [TestMethod]
    public void ManagedReadsNativeDataBlockWithPrefixPastUserKey()
    {
        using var dir = new TempDir("cpfx-data");
        string big = new('v', 2000);
        using (var db = RocksDbSharp.RocksDb.Open(NativeOptions("block_size=1000;block_size_deviation=0"), dir.Path))
        {
            // Data block [ab\x01c, ab] with common prefix "ab\x01".
            db.Put(B("c"), B(big));
            db.Put(PutLonger, B("x"));
            db.Put(B("ab"), B(big));
            db.Put(B("aa"), B(big));
            db.Flush(new RocksDbSharp.FlushOptions().SetWaitForFlush(true));
            db.Put(B("b"), B("y"));
            db.Flush(new RocksDbSharp.FlushOptions().SetWaitForFlush(true));
        }
        (int data, _) = CountDetections(() =>
        {
            using RocksDatabase db = RocksDatabase.Open(dir.Path, new DbOptions { MaxSubcompactions = 2 }, ManagedOptions());
            void Verify()
            {
                Assert.AreEqual(big, Encoding.ASCII.GetString(db.Get(B("ab"))!));
                Assert.AreEqual("x", Encoding.ASCII.GetString(db.Get(PutLonger)!));
                byte[]?[] mg = db.MultiGet([B("ab"), PutLonger]);
                Assert.AreEqual(big, Encoding.ASCII.GetString(mg[0]!));
                Assert.AreEqual("x", Encoding.ASCII.GetString(mg[1]!));
                using Iterator it = db.NewIterator();
                foreach (byte[] target in new[] { B("ab"), new byte[] { (byte)'a', (byte)'b', 0 }, new byte[] { (byte)'a', (byte)'b', 1 } })
                {
                    it.Seek(target);
                    Assert.IsTrue(it.Valid);
                    Assert.AreEqual("6162", Hex(it.Key), "Seek " + Hex(target));
                }
                it.SeekForPrev(B("ab"));
                Assert.AreEqual("6162", Hex(it.Key));
                it.SeekForPrev([(byte)'a', (byte)'b', 1]);
                Assert.AreEqual(Hex(PutLonger), Hex(it.Key));
                var scan = new StringBuilder();
                for (it.SeekToFirst(); it.Valid; it.Next()) scan.Append(Hex(it.Key)).Append(' ');
                Assert.AreEqual("63 62 61620163 6162 6161 ", scan.ToString());
            }
            Verify();
            db.CompactRange();
            Verify();
        });
#if DEBUG
        Assert.IsTrue(data > 0, "native 11.12 wrote a data block whose common prefix extends past a user key");
#endif
    }

    /// <summary>db_etc3_test CommonKeyPrefixIndexBlockWithShorterKey's layout (index block of internal keys), written by native 11.12.</summary>
    [TestMethod]
    public void ManagedReadsNativeIndexBlockWithPrefixPastUserKey()
    {
        using var dir = new TempDir("cpfx-index");
        using (var db = RocksDbSharp.RocksDb.Open(NativeOptions("block_size=1;index_block_restart_interval=16"), dir.Path))
        {
            db.Put(PutLonger, B("x"));
            db.Put(B("ab"), B("v1"));
            // A snapshot keeps v1 through the flush, so "ab" has two versions in adjacent data blocks.
            using (RocksDbSharp.Snapshot snap = db.CreateSnapshot())
            {
                db.Put(B("ab"), B("v2"));
                db.Flush(new RocksDbSharp.FlushOptions().SetWaitForFlush(true));
            }
        }
        (int data, int index) = CountDetections(() =>
        {
            using RocksDatabase db = RocksDatabase.Open(dir.Path, new DbOptions(), ManagedOptions());
            Assert.AreEqual("v2", Encoding.ASCII.GetString(db.Get(B("ab"))!));
            Assert.AreEqual("x", Encoding.ASCII.GetString(db.Get(PutLonger)!));
            byte[]?[] mg = db.MultiGet([B("ab"), PutLonger]);
            Assert.AreEqual("v2", Encoding.ASCII.GetString(mg[0]!));
            Assert.AreEqual("x", Encoding.ASCII.GetString(mg[1]!));
            // Both versions are in the file: the internal iterator sees v2 then v1.
            using Iterator it = db.NewIterator();
            foreach (byte[] target in new[] { B("ab"), new byte[] { (byte)'a', (byte)'b', 1 } })
            {
                it.Seek(target);
                Assert.IsTrue(it.Valid);
                Assert.AreEqual("6162", Hex(it.Key));
                Assert.AreEqual("v2", Encoding.ASCII.GetString(it.Value));
            }
            it.SeekForPrev([(byte)'a', (byte)'b', 1]);
            Assert.AreEqual(Hex(PutLonger), Hex(it.Key));
        });
#if DEBUG
        Assert.IsTrue(index > 0, "native 11.12 wrote an index block whose common prefix extends past a user key");
        Assert.AreEqual(0, data);
#endif
    }

    private sealed class ReverseBytewiseKeyComparer : IComparer<byte[]>
    {
        public static readonly ReverseBytewiseKeyComparer Instance = new();
        public int Compare(byte[]? x, byte[]? y) => -x.AsSpan().SequenceCompareTo(y);
    }

    /// <summary>
    /// A reduced CommonKeyPrefixRandomizedReverse: native 11.12 writes random DBs whose user keys often extend each
    /// other (small blocks, varied restart intervals and index types); the managed port reads them against a model,
    /// then compacts them and reads again.
    /// </summary>
    [TestMethod]
    public void ManagedReadsRandomNativeReverseBytewiseFv8Dbs()
    {
        int baseSeed = Environment.TickCount;
        for (int round = 0; round < 6; round++)
        {
            int seed = baseSeed + round;
            var rnd = new Random(seed);
            int[] restart = [1, 2, 4, 16];
            string indexType = (round % 3) switch { 0 => "kBinarySearch", 1 => "kBinarySearchWithFirstKey", _ => "kTwoLevelIndexSearch" };
            string tableOptions = "block_size=" + (64 + rnd.Next(256)).ToString(CultureInfo.InvariantCulture) + ";block_size_deviation=0;block_restart_interval="
                + restart[rnd.Next(4)].ToString(CultureInfo.InvariantCulture) + ";index_block_restart_interval=" + restart[rnd.Next(4)].ToString(CultureInfo.InvariantCulture)
                + ";index_type=" + indexType + ";metadata_block_size=" + (64 + rnd.Next(64)).ToString(CultureInfo.InvariantCulture)
                + ";filter_policy=bloomfilter:10:false" + (indexType == "kTwoLevelIndexSearch" ? ";partition_filters=true" : "");
            string trace = "seed=" + seed.ToString(CultureInfo.InvariantCulture) + " " + tableOptions;
            using var dir = new TempDir("cpfx-rand");
            var model = new SortedDictionary<byte[], string>(ReverseBytewiseKeyComparer.Instance);
            var keys = new List<byte[]>();
            byte[] RandKey(bool allowNoPrefix)
            {
                ReadOnlySpan<byte> alphabet = [0x00, 0x01, 0x02, (byte)'a', (byte)'b'];
                var k = new List<byte>();
                if (!allowNoPrefix || rnd.Next(4) != 0) k.AddRange("pp"u8);
                int len = rnd.Next(6);
                for (int i = 0; i < len; i++) k.Add(alphabet[rnd.Next(5)]);
                return k.ToArray();
            }
            using (var db = RocksDbSharp.RocksDb.Open(NativeOptions(tableOptions), dir.Path))
            {
                var snaps = new List<RocksDbSharp.Snapshot>();
                int files = 1 + rnd.Next(3);
                for (int f = 0; f < files; f++)
                {
                    int n = 20 + rnd.Next(300);
                    for (int i = 0; i < n; i++)
                    {
                        byte[] k = RandKey(false);
                        keys.Add(k);
                        if (rnd.Next(5) == 0)
                        {
                            db.Remove(k);
                            model.Remove(k);
                        }
                        else
                        {
                            string v = "v" + rnd.Next().ToString(CultureInfo.InvariantCulture);
                            db.Put(k, B(v));
                            model[k] = v;
                        }
                        if (rnd.Next(20) == 0) snaps.Add(db.CreateSnapshot());
                    }
                    db.Flush(new RocksDbSharp.FlushOptions().SetWaitForFlush(true));
                }
                foreach (RocksDbSharp.Snapshot s in snaps) s.Dispose();
            }
            var ordered = new List<KeyValuePair<byte[], string>>(model);
            CountDetections(() =>
            {
                using RocksDatabase db = RocksDatabase.Open(dir.Path, new DbOptions(), ManagedOptions());
                void Verify(string phase)
                {
                    string where = trace + " " + phase;
                    foreach (byte[] k in keys)
                    {
                        byte[]? v = db.Get(k);
                        Assert.AreEqual(model.TryGetValue(k, out string? e) ? e : null, v is null ? null : Encoding.ASCII.GetString(v), where + " key=" + Hex(k));
                    }
                    using Iterator it = db.NewIterator();
                    int idx = 0;
                    for (it.SeekToFirst(); it.Valid; it.Next(), idx++) Assert.AreEqual(Hex(ordered[idx].Key), Hex(it.Key), where);
                    Assert.AreEqual(ordered.Count, idx, where);
                    for (int p = 0; p < 200; p++)
                    {
                        byte[] target = RandKey(true);
                        int lb = 0;
                        while (lb < ordered.Count && ReverseBytewiseKeyComparer.Instance.Compare(ordered[lb].Key, target) < 0) lb++;
                        it.Seek(target);
                        Assert.AreEqual(lb < ordered.Count, it.Valid, where + " Seek " + Hex(target));
                        if (it.Valid) Assert.AreEqual(Hex(ordered[lb].Key), Hex(it.Key), where + " Seek " + Hex(target));
                        int ub = 0;
                        while (ub < ordered.Count && ReverseBytewiseKeyComparer.Instance.Compare(ordered[ub].Key, target) <= 0) ub++;
                        it.SeekForPrev(target);
                        Assert.AreEqual(ub > 0, it.Valid, where + " SeekForPrev " + Hex(target));
                        if (it.Valid) Assert.AreEqual(Hex(ordered[ub - 1].Key), Hex(it.Key), where + " SeekForPrev " + Hex(target));
                    }
                }
                Verify("native files");
                db.CompactRange();
                Verify("after managed compaction");
            });
        }
    }
}
