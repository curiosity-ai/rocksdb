using System.Text;
using System.Text.RegularExpressions;
using RocksDb.Managed.CompatTests.Infrastructure;
using RocksDb.Managed.Db;
using RocksDb.Managed.Env;

namespace RocksDb.Managed.CompatTests.Manifest;

/// <summary>
/// The MANIFEST NewFile4 fields of RocksDB 11.14 (9d3733d9d): db_ownership_start_time (custom tag 18) and
/// data_file_provenance (tag 19). Both are safe-to-ignore tags, so older native versions open a managed-written
/// MANIFEST that carries them.
/// </summary>
[TestClass]
public sealed partial class FileOwnershipCompatTests
{
    private static byte[] Key(int i) => Encoding.UTF8.GetBytes("k" + i.ToString("D5", System.Globalization.CultureInfo.InvariantCulture));

    [GeneratedRegex(@"rocksdb_version=(\d+)\.(\d+)\.")]
    private static partial Regex VersionLine();

    /// <summary>The native library's version, from the OPTIONS file it wrote in <paramref name="dbPath"/>.</summary>
    private static Version NativeVersion(string dbPath)
    {
        string options = Directory.GetFiles(dbPath, "OPTIONS-*").Max(StringComparer.Ordinal)!;
        Match m = VersionLine().Match(File.ReadAllText(options));
        Assert.IsTrue(m.Success);
        return new Version(int.Parse(m.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture),
            int.Parse(m.Groups[2].Value, System.Globalization.CultureInfo.InvariantCulture));
    }

    private static Dictionary<ulong, FileMetaData> ManifestFiles(string dbPath)
    {
        string manifest = FileNames.GetCurrentManifestPath(LocalFileSystem.Instance, dbPath, out _);
        var files = new Dictionary<ulong, FileMetaData>();
        using ManifestLogReader reader = ManifestLogReader.Open(LocalFileSystem.Instance, manifest);
        while (reader.TryReadRecord(out ReadOnlySpan<byte> record))
        {
            VersionEdit edit = VersionEdit.DecodeFrom(record);
            foreach (NewFileEntry nf in edit.NewFiles) files[nf.Meta.FileNumber] = nf.Meta;
        }
        return files;
    }

    [TestMethod]
    public void NativeOpensManagedManifestWithOwnershipFields()
    {
        using var dir = new TempDir("ownership");
        string db = Path.Combine(dir.Path, "db");
        string ext = Path.Combine(dir.Path, "ext.sst");
        using (var w = new SstFileWriter(new ColumnFamilyOptions(), LocalFileSystem.Instance))
        {
            w.Open(ext);
            for (int i = 1000; i < 1100; i++) w.Put(Key(i), "ingested"u8);
            w.Finish();
        }
        using (RocksDatabase managed = RocksDatabase.Open(db, new DbOptions { CreateIfMissing = true }))
        {
            for (int i = 0; i < 100; i++) managed.Put(Key(i), "flushed"u8);
            managed.Flush();
            managed.PromoteL0(1); // moved_between_levels
            managed.IngestExternalFiles([ext], new IngestExternalFileOptions());
        }
        // The managed MANIFEST carries both fields for every file.
        Dictionary<ulong, FileMetaData> written = ManifestFiles(db);
        Assert.HasCount(2, written);
        var origins = new List<DataFileOrigin>();
        foreach (FileMetaData f in written.Values)
        {
            Assert.AreNotEqual(0UL, f.DbOwnershipStartTime);
            origins.Add(DataFileProvenance.Decode(f.DataFileProvenance).Origin);
        }
        CollectionAssert.AreEquivalent(new[] { DataFileOrigin.Flush, DataFileOrigin.Ingestion }, origins);

        // Native opens it (an 11.12 library skips the unknown safe-to-ignore tags), reads both files, and writes on.
        Version native;
        using (var ndb = RocksDbSharp.RocksDb.Open(new RocksDbSharp.DbOptions(), db))
        {
            for (int i = 0; i < 100; i += 7) CollectionAssert.AreEqual("flushed"u8.ToArray(), ndb.Get(Key(i)));
            for (int i = 1000; i < 1100; i += 7) CollectionAssert.AreEqual("ingested"u8.ToArray(), ndb.Get(Key(i)));
            ndb.Put(Key(5000), "native"u8.ToArray());
            ndb.Flush(new RocksDbSharp.FlushOptions());
            native = NativeVersion(db);
        }

        // Native rewrote the MANIFEST on open. Versions before 11.14 do not know the fields and drop them; 11.14 and
        // later carry them over.
        Dictionary<ulong, FileMetaData> rewritten = ManifestFiles(db);
        foreach ((ulong number, FileMetaData before) in written)
        {
            FileMetaData after = rewritten[number];
            if (native >= new Version(11, 14))
            {
                Assert.AreEqual(before.DbOwnershipStartTime, after.DbOwnershipStartTime);
                Assert.AreEqual(before.DataFileProvenance, after.DataFileProvenance);
            }
            else
            {
                Assert.AreEqual(FileMetaData.UnknownDbOwnershipStartTime, after.DbOwnershipStartTime);
                Assert.AreEqual(0u, after.DataFileProvenance);
            }
            Assert.AreEqual(before.FileCreationTime, after.FileCreationTime);
        }

        // And the managed port opens the native-rewritten DB.
        using RocksDatabase reopened = RocksDatabase.Open(db, new DbOptions());
        Assert.AreEqual("native", Encoding.UTF8.GetString(reopened.Get(Key(5000))!));
        Assert.AreEqual("ingested", Encoding.UTF8.GetString(reopened.Get(Key(1050))!));
        Assert.HasCount(3, reopened.GetLiveFilesMetadata());
    }
}
