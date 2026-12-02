using System.Globalization;
using RocksDb.Managed.Env;
using RocksDb.Managed.Logging;
using RocksDb.Managed.Table;

namespace RocksDb.Managed.Db;

/// <summary>
/// Port of the Repairer of db/repair.cc (DB::RepairDB): rebuilds the MANIFEST of a DB whose MANIFEST or CURRENT is
/// lost or corrupt, from the table files and WALs found in the DB directories.
/// <list type="number">
/// <item>FindFiles: every MANIFEST, WAL and table file of db_paths (and wal_dir); the next file number is past all of them.</item>
/// <item>Old MANIFESTs are moved to <c>lost/</c>; a new empty MANIFEST-000001 + CURRENT is written (NewDB).</item>
/// <item>ExtractMetaData / ScanTable: each table is opened and scanned for its key range, sequence numbers, column family
/// (from its properties) and unique id; unreadable tables are moved to <c>lost/</c>.</item>
/// <item>AddTables: per column family, an edit adds its tables to level 0 (epoch numbers recovered from the seqnos,
/// RecoverEpochNumbers) with the largest sequence number as last sequence.</item>
/// <item>ConvertLogFilesToTables: the WALs are replayed into the repaired DB and flushed to level-0 tables.</item>
/// </list>
/// Deviation (structure, same result): upstream converts each WAL into tables with a hand-built memtable before
/// writing the MANIFEST edits; this port writes a MANIFEST of the existing tables, converts the WALs one at a time by
/// opening the repaired DB on a copy of the WAL (recovery with <see cref="WalRecoveryMode.SkipAnyCorruptedRecords"/> +
/// flush, automatic compactions off) and rebuilds the MANIFEST after each, so that, as upstream, every WAL becomes
/// its own tables and ALL tables of a column family are ordered by sequence number (a WAL can be older than tables:
/// one kept alive by another column family, not purged before a crash, or recycled). The WALs end up in <c>lost/</c>
/// like upstream. Records of column families that have no table file are dropped in both (upstream: the batch fails
/// on the unknown column family; here the column family is unknown to recovery).
/// </summary>
internal sealed class Repairer
{
    private readonly string _dbname;
    private readonly DbOptions _options;
    private readonly IFileSystem _fs;
    private readonly IReadOnlyList<ColumnFamilyDescriptor> _columnFamilies;
    private readonly ColumnFamilyOptions _defaultCfOptions;
    private readonly ColumnFamilyOptions? _unknownCfOptions;
    private readonly List<string> _manifests = new();
    private readonly List<(ulong Number, uint PathId)> _tableFds = new();
    private readonly List<ulong> _logs = new();
    private readonly List<TableInfo> _tables = new();
    private ulong _nextFileNumber = 1;
    private readonly List<string> _paths = new();
    // The column families of the repaired DB (the VersionSet's ColumnFamilySet of the C++ Repairer): the default one
    // and each one added by ScanTable (Repairer::AddColumnFamily), also when the table that named it is then archived.
    private readonly SortedDictionary<uint, string> _cfNames = new() { [0] = ColumnFamilyDescriptor.DefaultColumnFamilyName };

    private sealed class TableInfo
    {
        public required FileMetaData Meta;
        public uint ColumnFamilyId;
        public string ColumnFamilyName = "";
    }

    public Repairer(string dbname, DbOptions options, IReadOnlyList<ColumnFamilyDescriptor> columnFamilies, ColumnFamilyOptions? unknownCfOptions)
    {
        _dbname = dbname.TrimEnd('/');
        _options = options;
        _fs = options.FileSystem;
        _columnFamilies = columnFamilies;
        ColumnFamilyOptions? def = null;
        foreach (ColumnFamilyDescriptor d in columnFamilies)
        {
            if (d.Name == ColumnFamilyDescriptor.DefaultColumnFamilyName) def = d.Options;
        }
        _defaultCfOptions = def ?? new ColumnFamilyOptions();
        _unknownCfOptions = unknownCfOptions;
    }

    /// <summary>Number of table files in the repaired MANIFEST and their total size (the "Repaired rocksdb" log line).</summary>
    public int RecoveredFiles => _tables.Count;
    public ulong RecoveredBytes
    {
        get
        {
            ulong b = 0;
            foreach (TableInfo t in _tables) b += t.Meta.FileSize;
            return b;
        }
    }

    private ColumnFamilyOptions? GetColumnFamilyOptions(string name)
    {
        foreach (ColumnFamilyDescriptor d in _columnFamilies)
        {
            if (d.Name == name) return d.Options;
        }
        return _unknownCfOptions;
    }

    private string WalDir => string.IsNullOrEmpty(_options.WalDir) ? _dbname : _options.WalDir.TrimEnd('/');

    /// <summary>Repairer::Run.</summary>
    public void Run()
    {
        var wals = new List<ulong>();
        using (_fs.LockFile(FileNames.LockFileName(_dbname)))
        {
            FindFiles();
            foreach (string m in _manifests) ArchiveFile(_dbname + "/" + m);
            // Need to scan existing SST files first so the column families are created before we process WAL files.
            ExtractMetaData(tablesBuiltFromWals: false);
            // ConvertLogToTable archives each WAL; here they are moved aside first and replayed one at a time from a copy.
            wals.AddRange(_logs);
            wals.Sort();
            foreach (ulong n in wals) ArchiveFile(FileNames.LogFileName(WalDir, n));
            WriteManifest();
        }
        foreach (ulong n in wals)
        {
            ConvertLogToTable(n);
            using (_fs.LockFile(FileNames.LockFileName(_dbname)))
            {
                // The conversion wrote tables (and a MANIFEST that orders them as the newest data): scan the new tables
                // and write the MANIFEST again with every table ordered by sequence number.
                FindFiles();
                foreach (string m in _manifests) DeleteQuietly(_dbname + "/" + m);
                ExtractMetaData(tablesBuiltFromWals: true);
                WriteManifest();
            }
        }
    }

    /// <summary>
    /// Repairer::FindFiles. Called again after each WAL conversion: tables already scanned are not scanned again, and
    /// the next file number moves past the files the conversion created.
    /// </summary>
    private void FindFiles()
    {
        if (_paths.Count == 0)
        {
            if (_options.DbPaths.Count == 0) _paths.Add(_dbname);
            foreach ((string p, _) in _options.DbPaths) _paths.Add(p.TrimEnd('/'));
        }
        _manifests.Clear();
        _logs.Clear();
        _tableFds.Clear();
        var searchPaths = new List<string>(_paths);
        string walDir = WalDir;
        if (walDir != _dbname) searchPaths.Add(walDir);
        bool foundFile = false;
        for (int pathId = 0; pathId < searchPaths.Count; pathId++)
        {
            List<string> names = [.. _fs.GetChildren(searchPaths[pathId])];
            if (names.Count > 0) foundFile = true;
            foreach (string name in names)
            {
                if (!FileNames.TryParseFileName(name, out ulong number, out FileType type)) continue;
                if (type == FileType.DescriptorFile)
                {
                    if (pathId == 0) _manifests.Add(name);
                    continue;
                }
                if (number + 1 > _nextFileNumber) _nextFileNumber = number + 1;
                if (type == FileType.WalFile) _logs.Add(number);
                else if (type == FileType.TableFile && pathId < _paths.Count && !IsScanned(number, (uint)pathId)) _tableFds.Add((number, (uint)pathId));
            }
        }
        if (!foundFile) throw RocksDbException.Corruption(_dbname + ": repair found no files");
        _tableFds.Sort();
    }

    private bool IsScanned(ulong number, uint pathId)
    {
        foreach (TableInfo t in _tables)
        {
            if (t.Meta.FileNumber == number && t.Meta.PathId == pathId) return true;
        }
        return false;
    }

    /// <summary>
    /// Repairer::ExtractMetaData. <paramref name="tablesBuiltFromWals"/>: whether the tables to scan are tables this
    /// repair built from WAL files, rather than tables that existed before the repair.
    /// </summary>
    private void ExtractMetaData(bool tablesBuiltFromWals)
    {
        foreach ((ulong number, uint pathId) in _tableFds)
        {
            string fname = FileNames.TableFileName(_paths, number, pathId);
            try
            {
                TableInfo t = ScanTable(fname, number, pathId);
                // The MANIFEST being rebuilt held the ownership start time and origin of tables that existed before the
                // repair, so those are unknown.
                t.Meta.DataFileProvenance = DataFileProvenance.RecordedByRepairFlag;
                if (tablesBuiltFromWals)
                {
                    t.Meta.DataFileProvenance |= DataFileProvenance.ForOrigin(DataFileOrigin.Flush);
                    t.Meta.DbOwnershipStartTime = t.Meta.FileCreationTime;
                }
                _tables.Add(t);
            }
            catch (Exception e) when (e is RocksDbException or IOException)
            {
                _options.InfoLog?.Log(InfoLogLevel.Warn, "Table #" + number.ToString(CultureInfo.InvariantCulture) + ": ignoring " + e.Message);
                ArchiveFile(fname);
            }
        }
        // Metadata for these files has been extracted already.
        _tableFds.Clear();
    }

    private void DeleteQuietly(string fname)
    {
        try { _fs.DeleteFile(fname); }
        catch (Exception e) when (e is RocksDbException or IOException) { }
    }

    /// <summary>Repairer::ScanTable.</summary>
    private TableInfo ScanTable(string fname, ulong number, uint pathId)
    {
        ulong fileSize = (ulong)_fs.GetFileSize(fname);
        IRandomAccessFile file = _fs.OpenRandomAccess(fname);
        BlockBasedTableReader reader;
        try
        {
            ColumnFamilyOptions probe = _defaultCfOptions;
            TableReaderOptions ro = TableFactory.CreateReaderOptions(probe, TableFactory.CreateFormatOptions(probe.TableOptions)) with
            {
                FileNumber = number,
            };
            reader = BlockBasedTableReader.Open(file, ro);
        }
        catch
        {
            file.Dispose();
            throw;
        }
        using (reader)
        {
            TableProperties props = reader.Properties;
            var meta = new FileMetaData { FileNumber = number, PathId = pathId, FileSize = fileSize };
            if (props.DbId.Length > 0 && props.DbSessionId.Length > 0)
            {
                Cache.OffsetableCacheKey.GetSstInternalUniqueId(props.DbId, props.DbSessionId, props.OriginalFileNumber, out ulong id0, out ulong id1);
                meta.UniqueId = new UniqueId64x2(id0, id1);
            }
            var t = new TableInfo { Meta = meta, ColumnFamilyId = (uint)props.ColumnFamilyId, ColumnFamilyName = props.ColumnFamilyName };
            // "column family unknown (probably due to legacy format); adding to default column family id 0." The name
            // stays the recorded one, as upstream: a table without a column family name (legacy, or written by
            // SstFileWriter without a column family) then fails the name check below and is archived.
            if (props.ColumnFamilyId == TableProperties.UnknownColumnFamily) t.ColumnFamilyId = 0;
            if (!_cfNames.TryGetValue(t.ColumnFamilyId, out string? cfName))
            {
                // Repairer::AddColumnFamily: the column family exists from here on, whatever happens to this table.
                if (GetColumnFamilyOptions(t.ColumnFamilyName) is null)
                {
                    throw RocksDbException.Corruption("Encountered unknown column family with name=" + t.ColumnFamilyName + ", id="
                        + t.ColumnFamilyId.ToString(CultureInfo.InvariantCulture));
                }
                cfName = t.ColumnFamilyName;
                _cfNames.Add(t.ColumnFamilyId, cfName);
            }
            meta.OldestAncestorTime = props.CreationTime;
            meta.FileCreationTime = props.FileCreationTime;
            meta.UserDefinedTimestampsPersisted = props.UserDefinedTimestampsPersisted != 0;
            meta.TailSize = FileMetaData.CalculateTailSize(fileSize, props);
            if (cfName != t.ColumnFamilyName) throw RocksDbException.Corruption(_dbname + ": inconsistent column family name");

            // cfd->internal_comparator(): the boundaries are ordered by the comparator of the table's column family,
            // not by the one of the default column family the table was opened with.
            InternalKeyComparator icmp = reader.InternalComparator;
            if ((GetColumnFamilyOptions(cfName) ?? _defaultCfOptions).Comparator is { } cfComparator && !ReferenceEquals(cfComparator, icmp.UserComparator))
            {
                icmp = new InternalKeyComparator(cfComparator);
            }
            using (BlockBasedTableIterator it = reader.NewIterator(TableReadFlags.DontFillCache))
            {
                for (it.SeekToFirst(); it.Valid; it.Next())
                {
                    ReadOnlySpan<byte> key = it.Key;
                    if (!DbFormat.TryParseInternalKey(key, out ParsedInternalKey parsed)) continue; // unparsable key
                    UpdateBoundaries(meta, icmp, key, parsed.Sequence);
                    // FileMetaData::UpdateBoundaries: the oldest blob file the table refers to (Corruption archives the table).
                    if (parsed.Type == EntryType.BlobIndex) FlushJob.UpdateOldestBlobFileNumber(meta, it.Value);
                }
            }
            if (reader.NewRangeTombstoneIterator() is { } rit)
            {
                try
                {
                    for (rit.SeekToFirst(); rit.Valid; rit.Next())
                    {
                        // UpdateBoundariesForRange: the start key and the end key with the range deletion sentinel.
                        ReadOnlySpan<byte> start = rit.Key;
                        if (!DbFormat.TryParseInternalKey(start, out ParsedInternalKey p)) continue;
                        UpdateBoundaries(meta, icmp, start, p.Sequence);
                        byte[] end = new byte[rit.Value.Length + 8];
                        rit.Value.CopyTo(end);
                        Util.Coding.EncodeFixed64(end.AsSpan(rit.Value.Length), DbFormat.PackSequenceAndType(DbFormat.MaxSequenceNumber, EntryType.RangeDeletion));
                        UpdateBoundaries(meta, icmp, end, p.Sequence);
                    }
                }
                finally
                {
                    rit.Dispose();
                }
            }
            return t;
        }
    }

    private static void UpdateBoundaries(FileMetaData meta, InternalKeyComparator icmp, ReadOnlySpan<byte> key, ulong seq)
    {
        if (meta.Smallest.Length == 0 || icmp.Compare(key, meta.Smallest) < 0) meta.Smallest = key.ToArray();
        if (meta.Largest.Length == 0 || icmp.Compare(key, meta.Largest) > 0) meta.Largest = key.ToArray();
        meta.SmallestSeqno = Math.Min(meta.SmallestSeqno, seq);
        meta.LargestSeqno = Math.Max(meta.LargestSeqno, seq);
    }

    /// <summary>DBImpl::NewDB + Repairer::AddColumnFamily + Repairer::AddTables, written to a new MANIFEST-000001.</summary>
    private void WriteManifest()
    {
        // Column families: default first, then by id.
        SortedDictionary<uint, string> cfs = _cfNames;
        ulong maxSequence = 0;
        foreach (TableInfo t in _tables)
        {
            maxSequence = Math.Max(maxSequence, t.Meta.LargestSeqno);
        }
        const ulong manifestNumber = 1;
        if (_nextFileNumber <= manifestNumber) _nextFileNumber = manifestNumber + 1;
        string manifest = FileNames.DescriptorFileName(_dbname, manifestNumber);
        using (ManifestLogWriter log = ManifestLogWriter.Create(_fs, manifest))
        {
            var writer = new ManifestWriter(log);
            var newDb = new VersionEdit
            {
                LogNumber = 0,
                NextFileNumber = _nextFileNumber,
                LastSequence = 0,
                ComparatorName = _defaultCfOptions.ComparatorName,
                PersistUserDefinedTimestamps = _defaultCfOptions.PersistUserDefinedTimestamps,
            };
            if (_options.WriteDbIdToManifest) newDb.DbId = FileNames.GenerateUniqueId();
            writer.AddEdit(newDb, 0, sync: false);
            uint maxCf = 0;
            foreach ((uint id, string name) in cfs)
            {
                maxCf = Math.Max(maxCf, id);
                ColumnFamilyOptions o = GetColumnFamilyOptions(name) ?? _defaultCfOptions;
                if (id != 0)
                {
                    var add = new VersionEdit
                    {
                        ComparatorName = o.ComparatorName,
                        PersistUserDefinedTimestamps = o.PersistUserDefinedTimestamps,
                        LogNumber = 0,
                        ColumnFamily = id,
                        MaxColumnFamily = maxCf,
                    };
                    add.AddColumnFamily(name);
                    writer.AddEdit(add, 0, sync: false);
                }
                List<TableInfo> files = _tables.FindAll(t => t.ColumnFamilyId == id);
                if (files.Count == 0) continue;
                // RecoverEpochNumbers on level 0 sorted newest first (NewestFirstBySeqNo): the oldest file gets epoch 1.
                files.Sort(static (a, b) =>
                {
                    int c = a.Meta.LargestSeqno.CompareTo(b.Meta.LargestSeqno);
                    if (c == 0) c = a.Meta.SmallestSeqno.CompareTo(b.Meta.SmallestSeqno);
                    return c != 0 ? c : a.Meta.FileNumber.CompareTo(b.Meta.FileNumber);
                });
                var edit = new VersionEdit
                {
                    ComparatorName = o.ComparatorName,
                    PersistUserDefinedTimestamps = o.PersistUserDefinedTimestamps,
                    LogNumber = 0,
                    NextFileNumber = _nextFileNumber,
                    ColumnFamily = id,
                };
                // VersionStorageInfo::RecoverEpochNumbers: with allow_ingest_behind the first epoch number is reserved
                // (kReservedEpochNumberForFileIngestedBehind).
                ulong epoch = _options.AllowIngestBehind || o.CfAllowIngestBehind ? 2UL : 1UL;
                foreach (TableInfo t in files)
                {
                    t.Meta.EpochNumber = epoch++;
                    edit.AddFile(0, t.Meta);
                }
                edit.LastSequence = maxSequence;
                writer.AddEdit(edit, 0, sync: false);
            }
            log.Sync();
        }
        FileNames.SetCurrentFile(_fs, _dbname, manifestNumber, syncDirectory: true);
    }

    /// <summary>
    /// Repairer::ConvertLogToTable: replays WAL #<paramref name="number"/> (archived in lost/ by <see cref="Run"/>) into
    /// the repaired DB from a copy and flushes it to level-0 tables. A failure is logged and the WAL skipped, as upstream
    /// ("Log #N: ignoring conversion error"). Automatic compactions stay off: until the MANIFEST is rebuilt the new
    /// tables are ordered as the newest data, which they may not be.
    /// </summary>
    private void ConvertLogToTable(ulong number)
    {
        string walDir = WalDir;
        string logName = FileNames.LogFileName(walDir, number);
        string archived = walDir + "/lost/" + logName[(logName.LastIndexOf('/') + 1)..];
        try
        {
            if (!_fs.FileExists(archived)) return; // could not be archived: left out
            CopyFile(archived, logName);
            DbOptions o = _options.Clone();
            o.CreateIfMissing = false;
            o.WalRecoveryMode = WalRecoveryMode.SkipAnyCorruptedRecords;
            o.AvoidFlushDuringRecovery = false;
            var descriptors = new List<ColumnFamilyDescriptor>();
            foreach (string name in RocksDatabase.ListColumnFamilies(_dbname, _fs))
            {
                ColumnFamilyOptions cfOptions = (GetColumnFamilyOptions(name) ?? _defaultCfOptions).Clone();
                cfOptions.DisableAutoCompactions = true;
                descriptors.Add(new ColumnFamilyDescriptor(name, cfOptions));
            }
            using (RocksDatabase db = RocksDatabase.Open(_dbname, o, descriptors))
            {
                foreach (ColumnFamily cf in db.ColumnFamilies) cf.Flush();
            }
        }
        catch (Exception e) when (e is RocksDbException or IOException)
        {
            _options.InfoLog?.Log(InfoLogLevel.Warn, "Log #" + number.ToString(CultureInfo.InvariantCulture) + ": ignoring conversion error: " + e.Message);
        }
        // The copy is obsolete once flushed (the open deletes it); never replay it with a later WAL.
        if (_fs.FileExists(logName)) DeleteQuietly(logName);
    }

    private void CopyFile(string source, string target)
    {
        using ISequentialFile src = _fs.OpenSequential(source);
        using IWritableFile dst = _fs.CreateWritable(target, truncate: true);
        byte[] buffer = new byte[64 * 1024];
        int n;
        while ((n = src.Read(buffer)) > 0) dst.Append(buffer.AsSpan(0, n));
        dst.Sync();
    }

    /// <summary>Repairer::ArchiveFile: moves <paramref name="fname"/> into a "lost" directory next to it.</summary>
    private void ArchiveFile(string fname)
    {
        int slash = fname.LastIndexOf('/');
        string dir = (slash < 0 ? "" : fname[..slash]) + "/lost";
        try
        {
            _fs.CreateDirectoryIfMissing(dir);
            _fs.RenameFile(fname, dir + "/" + (slash < 0 ? fname : fname[(slash + 1)..]));
        }
        catch (Exception e) when (e is RocksDbException or IOException)
        {
            // Ignored, as upstream (only logged).
            _options.InfoLog?.Log(InfoLogLevel.Info, "Archiving " + fname + ": " + e.Message);
        }
    }
}
