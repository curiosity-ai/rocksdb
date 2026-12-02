using System.Text;
using RocksDb.Managed.Db;
using RocksDb.Managed.Env;
using RocksDb.Managed.Logging;
using RocksDb.Managed.Table;
using RocksDb.Managed.Tools;
using static RocksDb.Managed.Tests.Db.DbTestUtil;
using EntryType = RocksDb.Managed.Db.EntryType;

namespace RocksDb.Managed.Tests.Db;

/// <summary>
/// Accurate SST file times plus DB ownership metadata for SST files (upstream 9d3733d9d, RocksDB 11.14): the MANIFEST
/// fields db_ownership_start_time / data_file_provenance (version_edit_test.cc), file creation times of SstFileWriter
/// files, WAL recovery flushes and repair (db_table_properties_test.cc FileCreationTimeAlwaysSet), ingestion and import
/// keeping the times carried by the file and reject_too_old_file (external_sst_file_test.cc ExternalSSTFileTimeTest,
/// import_column_family_test.cc), and the ownership metadata of flushes, compactions, moves, temperature copies and
/// repair (db_etc3_test.cc DBOwnershipTest).
/// </summary>
[TestClass]
public sealed class FileTimesAndOwnershipTests
{
    private const ulong Big = 1UL << 50;

    /// <summary>A clock that always reads the given unix time (the mock clocks of the upstream tests).</summary>
    private sealed class FixedClock(long unixSeconds) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.FromUnixTimeSeconds(unixSeconds);
    }

    private static long Now() => DateTimeOffset.UtcNow.ToUnixTimeSeconds();

    private static FileMetaData TestFile(ulong number) => new()
    {
        FileNumber = number,
        FileSize = 100,
        Smallest = VersionEditTests.IKey("foo", Big + 500, EntryType.Value),
        Largest = VersionEditTests.IKey("zoo", Big + 600, EntryType.Deletion),
        SmallestSeqno = Big + 500,
        LargestSeqno = Big + 600,
        EpochNumber = number,
    };

    private static uint Flags(DataFileProvenance p) => p.Encode() & ~DataFileProvenance.OriginMask;

    // ---- version_edit_test.cc ---------------------------------------------------------------------------------

    [TestMethod]
    public void DbOwnershipEncodeDecode()
    {
        // Includes a reserved bit, which must be preserved
        const uint Info = (uint)DataFileOrigin.Ingestion | DataFileProvenance.MovedBetweenLevelsFlag | (1u << 20);
        var edit = new VersionEdit();
        edit.AddFile(3, TestFile(300));
        edit.AddFile(3, TestFile(301));
        edit.NewFiles[0].Meta.DbOwnershipStartTime = 1234567;
        edit.NewFiles[0].Meta.DataFileProvenance = Info;
        byte[] encoded = edit.Encode(0);
        VersionEdit parsed = VersionEdit.DecodeFrom(encoded);
        CollectionAssert.AreEqual(encoded, parsed.Encode(0));
        Assert.HasCount(2, parsed.NewFiles);
        Assert.AreEqual(1234567UL, parsed.NewFiles[0].Meta.DbOwnershipStartTime);
        Assert.AreEqual(Info, parsed.NewFiles[0].Meta.DataFileProvenance);
        Assert.AreEqual(FileMetaData.UnknownDbOwnershipStartTime, parsed.NewFiles[1].Meta.DbOwnershipStartTime);
        Assert.AreEqual(0u, parsed.NewFiles[1].Meta.DataFileProvenance);

        // Fields are only written when known: tag, length, and one-byte value (EncodeToNewFile4 writes them last,
        // just before kTerminate).
        foreach (bool setInfo in new[] { false, true })
        {
            var unknownEdit = new VersionEdit();
            unknownEdit.AddFile(3, TestFile(302));
            byte[] unknownEncoded = unknownEdit.Encode(0);
            if (setInfo) unknownEdit.NewFiles[0].Meta.DataFileProvenance = 1;
            else unknownEdit.NewFiles[0].Meta.DbOwnershipStartTime = 1;
            byte[] knownEncoded = unknownEdit.Encode(0);
            byte[] expectedField = setInfo ? [19, 1, 1] : [18, 1, 1];
            AssertInsertedBeforeTerminate(unknownEncoded, knownEncoded, expectedField);
        }

        // Multi-byte values: length-prefixed varint64 / varint32 payloads, tag 18 before tag 19.
        var big = new VersionEdit();
        big.AddFile(1, TestFile(303));
        byte[] bigUnknown = big.Encode(0);
        big.NewFiles[0].Meta.DbOwnershipStartTime = 1_700_000_000;
        big.NewFiles[0].Meta.DataFileProvenance = 0x100103;
        AssertInsertedBeforeTerminate(bigUnknown, big.Encode(0), [18, 5, 0x80, 0xe2, 0xcf, 0xaa, 0x06, 19, 3, 0x83, 0x82, 0x40]);

        // Older versions safely ignore the fields
        uint ownershipTag = (uint)NewFileCustomTag.DbOwnershipStartTime;
        uint provenanceTag = (uint)NewFileCustomTag.DataFileProvenance;
        Assert.AreEqual(18u, ownershipTag);
        Assert.AreEqual(19u, provenanceTag);
        Assert.AreEqual(0u, ownershipTag & (uint)NewFileCustomTag.CustomTagNonSafeIgnoreMask);
        Assert.AreEqual(0u, provenanceTag & (uint)NewFileCustomTag.CustomTagNonSafeIgnoreMask);
        Assert.AreEqual("ingestion+moved+raw:0x100103", DataFileProvenance.ToDebugString(Info));
    }

    /// <summary>
    /// <paramref name="with"/> is <paramref name="without"/> with <paramref name="field"/> inserted right before the
    /// file record's kTerminate (EncodeToNewFile4 writes the fields last).
    /// </summary>
    private static void AssertInsertedBeforeTerminate(byte[] without, byte[] with, byte[] field)
    {
        Assert.AreEqual(without.Length + field.Length, with.Length);
        int i = 0;
        while (without[i] == with[i]) i++;
        Assert.AreEqual((byte)NewFileCustomTag.Terminate, without[i]);
        CollectionAssert.AreEqual(field, with.AsSpan(i, field.Length).ToArray());
        CollectionAssert.AreEqual(without.AsSpan(i).ToArray(), with.AsSpan(i + field.Length).ToArray());
    }

    [TestMethod]
    public void DataFileProvenanceEncoding()
    {
        // The encoding is persisted, so must not change
        (DataFileOrigin Origin, uint Value)[] origins =
            [(DataFileOrigin.Unknown, 0), (DataFileOrigin.Flush, 1), (DataFileOrigin.Compaction, 2), (DataFileOrigin.Ingestion, 3), (DataFileOrigin.Import, 4)];
        foreach ((DataFileOrigin origin, uint originValue) in origins)
        {
            for (uint flags = 0; flags < 16; ++flags)
            {
                var info = new DataFileProvenance
                {
                    Origin = origin,
                    MovedBetweenLevels = (flags & 1) != 0,
                    TemperatureChangedByCopy = (flags & 2) != 0,
                    TemperatureUpdatedFromFileSystem = (flags & 4) != 0,
                    RecordedByRepair = (flags & 8) != 0,
                };
                uint encoded = info.Encode();
                Assert.AreEqual(originValue | (flags << 8), encoded, origin + " " + flags);
                Assert.AreEqual(info, DataFileProvenance.Decode(encoded));
                // Reserved bits are ignored
                Assert.AreEqual(info, DataFileProvenance.Decode(encoded | 0xfffff000u));
            }
        }
        // Unrecognized origins decode as unknown, without affecting flags
        DataFileProvenance decoded = DataFileProvenance.Decode(0x7f | DataFileProvenance.RecordedByRepairFlag);
        Assert.AreEqual(DataFileOrigin.Unknown, decoded.Origin);
        Assert.IsTrue(decoded.RecordedByRepair);
        Assert.IsFalse(decoded.MovedBetweenLevels);
        Assert.AreEqual("unknown_origin+temperature_copied+temperature_updated+repaired+raw:0xe7f", DataFileProvenance.ToDebugString(0xe7f));
        Assert.AreEqual("flush+raw:0x1", DataFileProvenance.ToDebugString(1));
    }

    [TestMethod]
    public void AddExistingFile()
    {
        FileMetaData f = TestFile(300);
        f.MarkedForCompaction = true;
        f.Temperature = Temperature.Warm;
        f.OldestBlobFileNumber = 7;
        f.OldestAncestorTime = 1000;
        f.FileCreationTime = 2000;
        f.FileChecksum = Encoding.UTF8.GetBytes("checksum");
        f.FileChecksumFuncName = "checksum_func";
        f.UniqueId = new UniqueId64x2(11, 12);
        f.CompensatedRangeDeletionSize = 10;
        f.TailSize = 20;
        f.FileOpenMetadata = Encoding.UTF8.GetBytes("open_metadata");
        f.DbOwnershipStartTime = 2500;
        f.DataFileProvenance = (uint)DataFileOrigin.Ingestion | DataFileProvenance.TemperatureChangedByCopyFlag | (1u << 20);
        f.BeingCompacted = true;

        var edit = new VersionEdit();
        edit.AddExistingFile(4, f, DataFileProvenance.MovedBetweenLevelsFlag);
        Assert.HasCount(1, edit.NewFiles);
        Assert.AreEqual(4, edit.NewFiles[0].Level);
        FileMetaData added = edit.NewFiles[0].Meta;

        // Persisted metadata is preserved; all of it is covered by comparing the encoded MANIFEST record, once the added
        // flag is accounted for
        var expectedEdit = new VersionEdit();
        FileMetaData expected = f.Clone();
        expected.DataFileProvenance |= DataFileProvenance.MovedBetweenLevelsFlag;
        expectedEdit.AddFile(4, expected);
        CollectionAssert.AreEqual(expectedEdit.Encode(0), edit.Encode(0));
        Assert.AreEqual(2500UL, added.DbOwnershipStartTime);
        Assert.AreEqual(f.DataFileProvenance | DataFileProvenance.MovedBetweenLevelsFlag, added.DataFileProvenance);
        // The source is unchanged; in-memory-only state starts fresh
        Assert.AreEqual((uint)DataFileOrigin.Ingestion | DataFileProvenance.TemperatureChangedByCopyFlag | (1u << 20), f.DataFileProvenance);
        Assert.IsFalse(added.BeingCompacted);
    }

    [TestMethod]
    public void TryGetDbOwnershipStartTime()
    {
        var f = new FileMetaData { FileCreationTime = 2000 };
        // Falls back on the file creation time when unknown
        Assert.AreEqual(2000UL, f.TryGetDbOwnershipStartTime());
        f.DbOwnershipStartTime = 2500;
        Assert.AreEqual(2500UL, f.TryGetDbOwnershipStartTime());
    }

    [TestMethod]
    public void ManifestDumpShowsOwnershipFields()
    {
        MemoryFileSystem fs = NewFs();
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs)))
        {
            db.Put(B("a"), B("1"));
            db.Flush();
        }
        string Dump(params string[] args)
        {
            var o = new StringWriter { NewLine = "\n" };
            var e = new StringWriter { NewLine = "\n" };
            Assert.AreEqual(0, ToolMain.Run(["ldb", "--db=" + DbPath, "manifest_dump", .. args], fs, o, e), e.ToString());
            return o.ToString();
        }
        string verbose = Dump("--verbose");
        StringAssert.Contains(verbose, " data_file_provenance:flush+raw:0x1 file_checksum:");
        StringAssert.Matches(verbose, new System.Text.RegularExpressions.Regex(" epoch_number:1 db_ownership_start_time:[1-9][0-9]* data_file_provenance:"));
        string json = Dump("--json");
        StringAssert.Contains(json, "{\"EditNumber\": 0, ");
        StringAssert.Contains(json, "\"DataFileProvenance\": \"flush+raw:0x1\", \"FileChecksum\": \"\"");
        StringAssert.Contains(json, "\"DbOwnershipStartTime\": ");
        StringAssert.Contains(json, "\"UserDefinedTimestampsPersisted\": 1");
        foreach (string line in json.Split('\n'))
        {
            if (!line.StartsWith('{')) continue;
            using System.Text.Json.JsonDocument doc = System.Text.Json.JsonDocument.Parse(line); // valid JSON
            Assert.AreEqual(System.Text.Json.JsonValueKind.Object, doc.RootElement.ValueKind);
        }
    }

    // ---- event_logger_test.cc (9bfe67777) ---------------------------------------------------------------------

    [TestMethod]
    public void JsonWriterEscapesStrings()
    {
        var jw = new JsonWriter();
        jw.Add("key \"q\"").Add("a\\b\nc\td\x01");
        jw.EndObject();
        Assert.AreEqual("{\"key \\\"q\\\"\": \"a\\\\b\\nc\\td\\u0001\"}", jw.ToString());
        Assert.AreEqual("\"\\b\\f\\r\\u001f x\"", JsonWriter.AppendEscaped(new StringBuilder(), "\b\f\r\x1f x").ToString());
        // The EVENT_LOG_v1 helpers escape the same way.
        Assert.AreEqual("\"cf \\\"x\\\"\\n\"", new StringBuilder().AppendJsonString("cf \"x\"\n").ToString());
    }

    [TestMethod]
    public void JsonWriterWritesNonFiniteNumbersAsNull()
    {
        var jw = new JsonWriter();
        jw.Add("nan").Add(double.NaN).Add("inf").Add(double.PositiveInfinity).Add("finite").Add(1.5);
        jw.EndObject();
        Assert.AreEqual("{\"nan\": null, \"inf\": null, \"finite\": 1.5}", jw.ToString());
        Assert.AreEqual("null", EventLogJson.FormatDouble(double.NegativeInfinity));
        Assert.AreEqual("1e-07", EventLogJson.FormatDouble(1e-7));
        Assert.AreEqual("0.333333", EventLogJson.FormatDouble(1.0 / 3));
    }

    // ---- file creation times (db_table_properties_test.cc FileCreationTimeAlwaysSet) ----------------------------

    private static string WriteSst(IFileSystem fs, string path, int from, int to, long? clockSeconds)
    {
        using var w = new SstFileWriter(new ColumnFamilyOptions(), fs);
        if (clockSeconds is long c) w.Clock = new FixedClock(c);
        w.Open(path);
        for (int i = from; i < to; i++) w.Put(Key(i), B("v" + i));
        w.Finish();
        return path;
    }

    private static TableProperties ReadProperties(IFileSystem fs, string path)
    {
        using BlockBasedTableReader reader = BlockBasedTableReader.Open(fs.OpenRandomAccess(path), new TableReaderOptions());
        return reader.Properties;
    }

    private static MemoryFileSystem NewFsWithExt()
    {
        MemoryFileSystem fs = NewFs();
        fs.CreateDirectoryIfMissing("/ext");
        return fs;
    }

    private static string SstPath(LiveFileMetadata f) => f.Directory.TrimEnd('/') + f.Name;

    [TestMethod]
    public void FileCreationTimeAlwaysSet()
    {
        MemoryFileSystem fs = NewFsWithExt();
        long before = Now();
        // SstFileWriter: the builder records the time it finished the file.
        string ext = WriteSst(fs, "/ext/a.sst", 0, 10, clockSeconds: null);
        ulong writerTime = ReadProperties(fs, ext).FileCreationTime;
        Assert.IsTrue(writerTime >= (ulong)before && writerTime <= (ulong)Now(), writerTime.ToString());
        DbOptions o = NewOptions(fs);
        o.CreateMissingColumnFamilies = true;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, o))
        {
            db.IngestExternalFiles([ext], new IngestExternalFileOptions());
            LiveFileMetadata f = db.GetLiveFilesMetadata().Single();
            Assert.AreEqual(writerTime, f.FileCreationTime, "ingestion keeps the file's creation time");
            db.Put(B("wal"), B("only")); // left in the WAL: flushed by the next open's recovery
        }
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs)))
        {
            LiveFileMetadata recovered = db.GetLiveFilesMetadata().Single(m => m.SmallestKey.AsSpan().SequenceEqual(B("wal")));
            Assert.AreNotEqual(0UL, recovered.FileCreationTime, "WAL recovery flush records a creation time");
            Assert.AreEqual(DataFileOrigin.Flush, recovered.DataFileProvenance.Origin);
            Assert.AreEqual(recovered.FileCreationTime, recovered.DbOwnershipStartTime);
            ulong prop = ReadProperties(fs, SstPath(recovered)).FileCreationTime;
            Assert.IsTrue(prop >= recovered.FileCreationTime, "the property is read when the builder finishes");
        }
        // RepairDB restores the creation time from the table properties.
        foreach (string f in fs.GetChildren(DbPath))
        {
            if (f.StartsWith("MANIFEST-", StringComparison.Ordinal) || f == "CURRENT") fs.DeleteFile(DbPath + "/" + f);
        }
        RocksDatabase.Repair(DbPath, new DbOptions { FileSystem = fs });
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs)))
        {
            foreach (LiveFileMetadata f in db.GetLiveFilesMetadata())
            {
                Assert.AreEqual(ReadProperties(fs, SstPath(f)).FileCreationTime, f.FileCreationTime, f.Name);
                Assert.AreNotEqual(0UL, f.FileCreationTime);
                // Ownership of tables that existed before the repair is unknown.
                Assert.AreEqual(new DataFileProvenance { RecordedByRepair = true }, f.DataFileProvenance);
                Assert.AreEqual(0UL, f.DbOwnershipStartTime);
            }
        }
    }

    [TestMethod]
    public void CreationTimeIsWhenFileIsFinished()
    {
        MemoryFileSystem fs = NewFsWithExt();
        var clock = new MutableClock(1_000_000);
        using var w = new SstFileWriter(new ColumnFamilyOptions(), fs) { Clock = clock };
        w.Open("/ext/a.sst");
        w.Put(B("a"), B("1"));
        clock.Seconds = 1_000_500;
        w.Finish();
        Assert.AreEqual(1_000_500UL, ReadProperties(fs, "/ext/a.sst").FileCreationTime);
    }

    private sealed class MutableClock(long seconds) : TimeProvider
    {
        public long Seconds = seconds;
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.FromUnixTimeSeconds(Seconds);
    }

    // ---- ingestion (external_sst_file_test.cc ExternalSSTFileTimeTest) -----------------------------------------

    [TestMethod]
    public void IngestionKeepsRecordedTimes()
    {
        MemoryFileSystem fs = NewFsWithExt();
        long now = Now();
        string recorded = WriteSst(fs, "/ext/recorded.sst", 0, 10, now - 5000);
        string unknown = WriteSst(fs, "/ext/unknown.sst", 10, 20, 0); // a clock at 0: no creation time recorded
        string future = WriteSst(fs, "/ext/future.sst", 20, 30, now + 100_000);
        Assert.AreEqual(0UL, ReadProperties(fs, unknown).FileCreationTime);
        using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs));
        long before = Now();
        db.IngestExternalFiles([recorded, unknown, future], new IngestExternalFileOptions());
        long after = Now();
        LiveFileMetadata Starting(int k) => db.GetLiveFilesMetadata().Single(m => m.SmallestKey.AsSpan().SequenceEqual(Key(k)));

        LiveFileMetadata r = Starting(0);
        Assert.AreEqual((ulong)(now - 5000), r.FileCreationTime);
        // No oldest ancestor time carried (SstFileWriter): the creation time, an upper bound on when the data was written.
        Assert.AreEqual(r.FileCreationTime, r.OldestAncestorTime);
        foreach (LiveFileMetadata f in new[] { Starting(10), Starting(20) })
        {
            // Unknown or later than now (an unreliable clock): the ingestion time.
            Assert.IsTrue(f.FileCreationTime >= (ulong)before && f.FileCreationTime <= (ulong)after, f.FileCreationTime.ToString());
            Assert.AreEqual(f.FileCreationTime, f.OldestAncestorTime);
        }
        foreach (LiveFileMetadata f in db.GetLiveFilesMetadata())
        {
            // RecordsDbOwnership: ingested, owned since it was linked or copied into the DB.
            Assert.AreEqual(new DataFileProvenance { Origin = DataFileOrigin.Ingestion }, f.DataFileProvenance);
            Assert.IsTrue(f.DbOwnershipStartTime >= (ulong)before && f.DbOwnershipStartTime <= (ulong)after);
        }
    }

    [TestMethod]
    public void IngestionKeepsDbGeneratedFileTimes()
    {
        MemoryFileSystem fs = NewFsWithExt();
        LiveFileMetadata source;
        using (RocksDatabase src = RocksDatabase.Open("/src", new DbOptions { CreateIfMissing = true, FileSystem = fs }))
        {
            for (int i = 0; i < 10; i++) src.Put(Key(i), B("v"));
            src.Flush();
            source = src.GetLiveFilesMetadata().Single();
        }
        using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs));
        db.IngestExternalFiles([SstPath(source)], new IngestExternalFileOptions
        {
            AllowDbGeneratedFiles = true, SnapshotConsistency = false, AllowBlockingFlush = false, LinkFiles = true,
        });
        LiveFileMetadata f = db.GetLiveFilesMetadata().Single();
        TableProperties props = ReadProperties(fs, SstPath(source));
        Assert.AreEqual(props.FileCreationTime, f.FileCreationTime);
        Assert.AreEqual(props.CreationTime, f.OldestAncestorTime);
        Assert.AreEqual(DataFileOrigin.Ingestion, f.DataFileProvenance.Origin);
    }

    private static ColumnFamilyOptions StyleOptions(CompactionStyle style, ulong maxAge) => style == CompactionStyle.Fifo
        ? new ColumnFamilyOptions { CompactionStyle = style, Ttl = maxAge, DisableAutoCompactions = true }
        : new ColumnFamilyOptions { CompactionStyle = style, PeriodicCompactionSeconds = maxAge, DisableAutoCompactions = true };

    [TestMethod]
    [DataRow(CompactionStyle.Level)]
    [DataRow(CompactionStyle.Universal)]
    [DataRow(CompactionStyle.Fifo)]
    public void RejectTooOldFile(CompactionStyle style)
    {
        MemoryFileSystem fs = NewFsWithExt();
        long now = Now();
        string tooOld = WriteSst(fs, "/ext/old.sst", 0, 10, now - 2000);
        string fine = WriteSst(fs, "/ext/fine.sst", 10, 20, now - 500);
        string unknown = WriteSst(fs, "/ext/unknown.sst", 20, 30, 0);
        using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), StyleOptions(style, 1000));
        var reject = new IngestExternalFileOptions { RejectTooOldFile = true };
        RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() => db.IngestExternalFiles([fine, tooOld], reject));
        Assert.AreEqual(StatusCode.InvalidArgument, e.Code);
        StringAssert.Contains(e.Message, "is too old: file_creation_time is ");
        StringAssert.Contains(e.Message, style == CompactionStyle.Fifo ? "exceeding ttl=1000 (reject_too_old_file)" : "exceeding periodic_compaction_seconds=1000");
        // The DB is unchanged: nothing ingested, nothing linked or copied into it.
        Assert.IsEmpty(db.GetLiveFilesMetadata());
        Assert.IsFalse(fs.GetChildren(DbPath).Any(n => n.EndsWith(".sst", StringComparison.Ordinal)));
        // A file just under the limit and one with an unknown creation time are accepted.
        db.IngestExternalFiles([fine, unknown], reject);
        Assert.HasCount(2, db.GetLiveFilesMetadata());
        // With the option off, the too-old file is accepted.
        db.IngestExternalFiles([tooOld], new IngestExternalFileOptions());
        Assert.HasCount(3, db.GetLiveFilesMetadata());
    }

    [TestMethod]
    public void RejectFifoFileWithOldNewestKey()
    {
        // CheckExternalFileNotTooOld: for FIFO, the newest key time property (else the oldest ancestor time property)
        // is judged rather than the creation time; leveled compaction judges the creation time.
        ulong now = 1_000_000;
        var props = new TableProperties { NewestKeyTime = now - 2000, CreationTime = now - 3000 };
        var fifo = new ColumnFamilyOptions { CompactionStyle = CompactionStyle.Fifo, Ttl = 1000 };
        RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() => ExternalFileTimes.CheckNotTooOld("/x.sst", now - 10, props, now, fifo, null));
        Assert.AreEqual(StatusCode.InvalidArgument, e.Code);
        StringAssert.Contains(e.Message, "External file /x.sst is too old: newest_key_time is 2000 seconds ago, exceeding ttl=1000 (reject_too_old_file)");
        e = Assert.ThrowsExactly<RocksDbException>(() =>
            ExternalFileTimes.CheckNotTooOld("/x.sst", now - 10, new TableProperties { CreationTime = now - 3000 }, now, fifo, null));
        StringAssert.Contains(e.Message, "oldest_ancestor_time is 3000 seconds ago");
        ExternalFileTimes.CheckNotTooOld("/x.sst", now - 10, props, now, new ColumnFamilyOptions { CompactionStyle = CompactionStyle.Level, PeriodicCompactionSeconds = 1000 }, null);
        // Disabled limits, unknown or future times: nothing is rejected.
        ExternalFileTimes.CheckNotTooOld("/x.sst", now - 10, props, now, new ColumnFamilyOptions { CompactionStyle = CompactionStyle.Fifo, Ttl = 0 }, null);
        ExternalFileTimes.CheckNotTooOld("/x.sst", 0, new TableProperties(), now, new ColumnFamilyOptions { PeriodicCompactionSeconds = 1 }, null);
        ExternalFileTimes.CheckNotTooOld("/x.sst", now + 10, new TableProperties(), now, new ColumnFamilyOptions { PeriodicCompactionSeconds = 1 }, null);
        ExternalFileTimes.CheckNotTooOld("/x.sst", 1, new TableProperties(), now, new ColumnFamilyOptions { CompactionStyle = CompactionStyle.None, PeriodicCompactionSeconds = 1 }, null);
    }

    [TestMethod]
    public void ResolveExternalFileTimes()
    {
        const ulong Now = 1_000_000;
        ExternalFileTimes.Resolve("/x", 0, 0, Now, null, out ulong c, out ulong a);
        Assert.AreEqual((Now, Now), (c, a));
        ExternalFileTimes.Resolve("/x", 900, 0, Now, null, out c, out a);
        Assert.AreEqual((900UL, 900UL), (c, a));
        ExternalFileTimes.Resolve("/x", 900, 800, Now, null, out c, out a);
        Assert.AreEqual((900UL, 800UL), (c, a));
        ExternalFileTimes.Resolve("/x", Now + 1, Now + 2, Now, null, out c, out a);
        Assert.AreEqual((Now, Now), (c, a));
        // An unknown current time keeps the carried times.
        ExternalFileTimes.Resolve("/x", Now + 1, 0, 0, null, out c, out a);
        Assert.AreEqual((Now + 1, Now + 1), (c, a));
    }

    [TestMethod]
    public void FifoTtlDeletesIngestedFile()
    {
        MemoryFileSystem fs = NewFsWithExt();
        long now = Now();
        // An SstFileWriter file has neither the newest key time nor the oldest ancestor time property: FIFO TTL
        // compaction judges it by its creation time.
        string old = WriteSst(fs, "/ext/old.sst", 0, 10, now - 5000);
        var cfo = new ColumnFamilyOptions { CompactionStyle = CompactionStyle.Fifo, Ttl = 1000 };
        using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cfo);
        db.IngestExternalFiles([old], new IngestExternalFileOptions());
        db.Put(Key(100), B("new"));
        db.Flush();
        db.WaitForCompact();
        List<LiveFileMetadata> live = db.GetLiveFilesMetadata();
        Assert.HasCount(1, live);
        Assert.AreEqual(DataFileOrigin.Flush, live[0].DataFileProvenance.Origin);
        Assert.IsNull(db.Get(Key(1)));
        Assert.AreEqual("new", GetString(db, S(Key(100))!));
    }

    // ---- import (import_column_family_test.cc) -----------------------------------------------------------------

    private static ExportImportFilesMetadata ExportOneFile(MemoryFileSystem fs)
    {
        using RocksDatabase src = RocksDatabase.Open("/src", new DbOptions { CreateIfMissing = true, FileSystem = fs });
        ColumnFamily cf = src.CreateColumnFamily("toexport", new ColumnFamilyOptions());
        for (int i = 0; i < 10; i++) cf.Put(Key(i), B("v" + i));
        cf.Flush();
        return cf.ExportColumnFamily("/export");
    }

    private static ExportImportFilesMetadata WithTimes(ExportImportFilesMetadata meta, ulong creation, ulong oldestAncestor) =>
        new(meta.DbComparatorName, [.. meta.Files.Select(f => f with { FileCreationTime = creation, OldestAncestorTime = oldestAncestor })]);

    [TestMethod]
    public void ImportKeepsExportedFileTimes()
    {
        MemoryFileSystem fs = NewFs();
        ExportImportFilesMetadata meta = ExportOneFile(fs);
        LiveFileMetadata exported = meta.Files.Single();
        // ExportColumnFamily fills in the time and ownership fields.
        Assert.AreNotEqual(0UL, exported.FileCreationTime);
        Assert.AreNotEqual(0UL, exported.OldestAncestorTime);
        Assert.AreNotEqual(0UL, exported.DbOwnershipStartTime);
        Assert.AreEqual(new DataFileProvenance { Origin = DataFileOrigin.Flush }, exported.DataFileProvenance);

        long now = Now();
        using RocksDatabase dst = RocksDatabase.Open(DbPath, NewOptions(fs));
        long before = Now();
        ColumnFamily imported = dst.CreateColumnFamilyWithImport("a", new ColumnFamilyOptions(), new ImportColumnFamilyOptions(),
            WithTimes(meta, (ulong)(now - 7000), (ulong)(now - 8000)));
        LiveFileMetadata f = dst.GetLiveFilesMetadata().Single(m => m.ColumnFamilyName == "a");
        Assert.AreEqual((ulong)(now - 7000), f.FileCreationTime);
        Assert.AreEqual((ulong)(now - 8000), f.OldestAncestorTime);
        // The export metadata's ownership fields describe the source DB: the import records its own.
        Assert.AreEqual(new DataFileProvenance { Origin = DataFileOrigin.Import }, f.DataFileProvenance);
        Assert.IsTrue(f.DbOwnershipStartTime >= (ulong)before && f.DbOwnershipStartTime <= (ulong)Now());
        Assert.AreEqual("v3", GetString(imported, S(Key(3))!));

        // No times in the metadata: the file's table properties.
        dst.CreateColumnFamilyWithImport("b", new ColumnFamilyOptions(), new ImportColumnFamilyOptions(), WithTimes(meta, 0, 0));
        LiveFileMetadata g = dst.GetLiveFilesMetadata().Single(m => m.ColumnFamilyName == "b");
        TableProperties props = ReadProperties(fs, SstPath(exported));
        Assert.AreEqual(props.FileCreationTime, g.FileCreationTime);
        Assert.AreEqual(props.CreationTime, g.OldestAncestorTime);
    }

    [TestMethod]
    public void ImportRejectsTooOldFile()
    {
        MemoryFileSystem fs = NewFs();
        ExportImportFilesMetadata meta = ExportOneFile(fs);
        long now = Now();
        using RocksDatabase dst = RocksDatabase.Open(DbPath, NewOptions(fs));
        var cfo = new ColumnFamilyOptions { PeriodicCompactionSeconds = 1000 };
        RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() =>
            dst.CreateColumnFamilyWithImport("a", cfo, new ImportColumnFamilyOptions { RejectTooOldFile = true }, WithTimes(meta, (ulong)(now - 2000), 0)));
        Assert.AreEqual(StatusCode.InvalidArgument, e.Code);
        StringAssert.Contains(e.Message, "(reject_too_old_file)");
        Assert.IsFalse(dst.TryGetColumnFamily("a", out _));
        // The metadata has no creation time: judged by the file's own (recent) property, so accepted.
        dst.CreateColumnFamilyWithImport("a", cfo, new ImportColumnFamilyOptions { RejectTooOldFile = true }, WithTimes(meta, 0, 0));
        // Option off: accepted.
        dst.CreateColumnFamilyWithImport("b", cfo, new ImportColumnFamilyOptions(), WithTimes(meta, (ulong)(now - 2000), 0));
    }

    // ---- DB ownership (db_etc3_test.cc DBOwnershipTest) --------------------------------------------------------

    [TestMethod]
    public void FlushAndCompactionOutputsRecordOwnership()
    {
        MemoryFileSystem fs = NewFs();
        long before = Now();
        using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), new ColumnFamilyOptions { DisableAutoCompactions = true });
        for (int round = 0; round < 2; round++)
        {
            for (int i = 0; i < 10; i++) db.Put(Key(i), Value(i, round));
            db.Flush();
        }
        foreach (LiveFileMetadata f in db.GetLiveFilesMetadata())
        {
            Assert.AreEqual(new DataFileProvenance { Origin = DataFileOrigin.Flush }, f.DataFileProvenance);
            Assert.AreEqual(f.FileCreationTime, f.DbOwnershipStartTime);
            Assert.IsTrue(f.DbOwnershipStartTime >= (ulong)before);
        }
        db.CompactRange();
        LiveFileMetadata c = db.GetLiveFilesMetadata().Single();
        Assert.AreEqual(new DataFileProvenance { Origin = DataFileOrigin.Compaction }, c.DataFileProvenance);
        Assert.AreEqual(c.FileCreationTime, c.DbOwnershipStartTime);
        Assert.IsTrue(c.DbOwnershipStartTime >= (ulong)before);
    }

    [TestMethod]
    public void MovesPreserveOwnership()
    {
        MemoryFileSystem fs = NewFs();
        var cfo = new ColumnFamilyOptions { DisableAutoCompactions = true };
        LiveFileMetadata flushed;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cfo))
        {
            for (int i = 0; i < 10; i++) db.Put(Key(i), B("v"));
            db.Flush();
            flushed = db.GetLiveFilesMetadata().Single();
            Assert.AreEqual(DataFileOrigin.Flush, flushed.DataFileProvenance.Origin);
            Assert.IsFalse(flushed.DataFileProvenance.MovedBetweenLevels);

            // PromoteL0
            db.PromoteL0(2);
            LiveFileMetadata promoted = db.GetLiveFilesMetadata().Single();
            Assert.AreEqual(2, promoted.Level);
            AssertMoved(flushed, promoted);

            // CompactRange with change_level (ReFitLevel)
            db.CompactRange(new CompactRangeOptions { ChangeLevel = true, TargetLevel = 5, BottommostLevelCompaction = BottommostLevelCompaction.Skip }, null, null);
            LiveFileMetadata refit = db.GetLiveFilesMetadata().Single();
            Assert.AreEqual(5, refit.Level);
            AssertMoved(flushed, refit);
        }
        // Reopen (MANIFEST replay), and again after a MANIFEST rewrite (snapshot).
        for (int reopen = 0; reopen < 2; reopen++)
        {
            DbOptions o = NewOptions(fs);
            if (reopen == 1) o.MaxManifestFileSize = 1;
            using RocksDatabase db = RocksDatabase.Open(DbPath, o, cfo);
            if (reopen == 1)
            {
                db.Put(B("other"), B("x")); // a new MANIFEST is written on the next edit
                db.Flush();
            }
            AssertMoved(flushed, db.GetLiveFilesMetadata().Single(m => m.FileNumber == flushed.FileNumber));
        }

        static void AssertMoved(LiveFileMetadata original, LiveFileMetadata moved)
        {
            Assert.AreEqual(original.FileNumber, moved.FileNumber);
            Assert.AreEqual(original.DbOwnershipStartTime, moved.DbOwnershipStartTime);
            Assert.AreEqual(original.FileCreationTime, moved.FileCreationTime);
            Assert.AreEqual(new DataFileProvenance { Origin = DataFileOrigin.Flush, MovedBetweenLevels = true }, moved.DataFileProvenance);
        }
    }

    [TestMethod]
    public void TrivialMoveSetsMovedFlag()
    {
        MemoryFileSystem fs = NewFs();
        using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), new ColumnFamilyOptions
        {
            DisableAutoCompactions = true,
            Level0FileNumCompactionTrigger = 1,
        });
        for (int i = 0; i < 10; i++) db.Put(Key(i), B("v"));
        db.Flush();
        LiveFileMetadata flushed = db.GetLiveFilesMetadata().Single();
        db.SetOptions(new Dictionary<string, string> { ["disable_auto_compactions"] = "false" });
        db.WaitForCompact();
        LiveFileMetadata moved = db.GetLiveFilesMetadata().Single();
        Assert.AreEqual(flushed.FileNumber, moved.FileNumber, "expected a trivial move");
        Assert.AreNotEqual(0, moved.Level);
        Assert.AreEqual(flushed.DbOwnershipStartTime, moved.DbOwnershipStartTime);
        Assert.AreEqual(new DataFileProvenance { Origin = DataFileOrigin.Flush, MovedBetweenLevels = true }, moved.DataFileProvenance);
    }

    [TestMethod]
    public void FifoTemperatureChangeCopy()
    {
        MemoryFileSystem fs = NewFs();
        var cfo = new ColumnFamilyOptions { CompactionStyle = CompactionStyle.Fifo, NumLevels = 1, DisableAutoCompactions = true };
        cfo.CompactionOptionsFifo.FileTemperatureAgeThresholds = [new FileTemperatureAge(Temperature.Cold, 0)];
        cfo.CompactionOptionsFifo.AllowTrivialCopyWhenChangeTemperature = true;
        using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cfo);
        for (int i = 0; i < 50; i++) db.Put(Key(i), Value(i, 0));
        db.Flush();
        LiveFileMetadata before = db.GetLiveFilesMetadata()[0];
        db.SetOptions(new Dictionary<string, string> { ["disable_auto_compactions"] = "false" });
        db.Put(Key(100), B("x"));
        db.Flush();
        db.WaitForCompact();
        LiveFileMetadata copy = db.GetLiveFilesMetadata().Single(f => f.SmallestKey.AsSpan().SequenceEqual(before.SmallestKey) && f.Temperature == Temperature.Cold);
        Assert.AreNotEqual(before.FileNumber, copy.FileNumber);
        // Same contents, so the same creation time; a new file for this DB to hold.
        Assert.AreEqual(before.FileCreationTime, copy.FileCreationTime);
        Assert.IsTrue(copy.DbOwnershipStartTime >= before.DbOwnershipStartTime);
        Assert.AreEqual(new DataFileProvenance { Origin = DataFileOrigin.Flush, TemperatureChangedByCopy = true }, copy.DataFileProvenance);
    }

    [TestMethod]
    public void RepairRecordsProvenance()
    {
        MemoryFileSystem fs = NewFs();
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs)))
        {
            db.Put(B("a"), B("1"));
            db.Flush();
            db.Put(B("b"), B("2")); // only in the WAL: repair builds a table from it
        }
        foreach (string f in fs.GetChildren(DbPath))
        {
            if (f.StartsWith("MANIFEST-", StringComparison.Ordinal) || f == "CURRENT") fs.DeleteFile(DbPath + "/" + f);
        }
        RocksDatabase.Repair(DbPath, new DbOptions { FileSystem = fs });
        using RocksDatabase repaired = RocksDatabase.Open(DbPath, NewOptions(fs));
        List<LiveFileMetadata> live = repaired.GetLiveFilesMetadata();
        LiveFileMetadata existing = live.Single(m => m.SmallestKey.AsSpan().SequenceEqual(B("a")));
        Assert.AreEqual(new DataFileProvenance { RecordedByRepair = true }, existing.DataFileProvenance);
        Assert.AreEqual(0UL, existing.DbOwnershipStartTime);
        LiveFileMetadata fromWal = live.Single(m => m.SmallestKey.AsSpan().SequenceEqual(B("b")));
        Assert.AreEqual(new DataFileProvenance { Origin = DataFileOrigin.Flush, RecordedByRepair = true }, fromWal.DataFileProvenance);
        Assert.AreNotEqual(0UL, fromWal.FileCreationTime);
        Assert.AreEqual(fromWal.FileCreationTime, fromWal.DbOwnershipStartTime);
        Assert.AreEqual(0x801u, Flags(fromWal.DataFileProvenance) | (uint)fromWal.DataFileProvenance.Origin);
    }
}
