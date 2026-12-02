namespace RocksDb.Managed;

/// <summary>
/// One ingestion request with per-file extras (rocksdb::IngestExternalFileArg, include/rocksdb/options.h): the files,
/// their options, optional checksums and the storage temperature hint. Used with
/// <see cref="RocksDatabase.IngestExternalFiles(ColumnFamily, IngestExternalFileArg)"/>.
/// </summary>
public sealed class IngestExternalFileArg
{
    /// <summary>external_files: SST files to ingest.</summary>
    public IReadOnlyList<string> ExternalFiles { get; init; } = [];
    public IngestExternalFileOptions Options { get; init; } = new();
    /// <summary>
    /// files_checksums: the whole-file checksum of each file (as the DB's <see cref="DbOptions.FileChecksumGenFactory"/>
    /// computes it), in the order of <see cref="ExternalFiles"/>; empty for none. Ignored without a checksum factory.
    /// </summary>
    public IReadOnlyList<byte[]> FilesChecksums { get; init; } = [];
    /// <summary>files_checksum_func_names: the checksum function name of each entry of <see cref="FilesChecksums"/>.</summary>
    public IReadOnlyList<string> FilesChecksumFuncNames { get; init; } = [];
    /// <summary>
    /// file_temperature: a hint as to the storage temperature of the files. Linked (moved) files are recorded with it in
    /// the MANIFEST; copies get the column family's last_level_temperature (ingest_behind / fail_if_not_bottommost_level)
    /// or default_write_temperature.
    /// </summary>
    public Temperature FileTemperature { get; init; } = Temperature.Unknown;

    /// <summary>
    /// EXPERIMENTAL atomic_replace_range: when set, the existing keys of the column family in this range are cleared
    /// atomically as part of the ingestion; the ingested files are logically applied on top of the cleared range.
    /// <list type="bullet">
    /// <item><see cref="IngestReplaceRange.EntireColumnFamily"/> (both bounds null) clears the whole column family;
    /// setting just one bound is not supported (NotSupported).</item>
    /// <item>With bounds, every ingested file must be contained in the half-open range [start, limit) (InvalidArgument
    /// otherwise), and the memtable overlap check (and possible blocking flush) applies to the range, not just to the
    /// file ranges.</item>
    /// <item>Requires <see cref="IngestExternalFileOptions.SnapshotConsistency"/> = false (NotSupported otherwise); not
    /// compatible with <see cref="IngestExternalFileOptions.IngestBehind"/> (InvalidArgument) nor FIFO compaction
    /// (NotSupported).</item>
    /// <item>Table files entirely inside the range are dropped (like DeleteFilesInRange). A file that only partially
    /// overlaps the range is kept, and with universal compaction (and AllowGlobalSeqNo = true, AllowDbGeneratedFiles =
    /// false, no user-defined timestamps) a generated file holding one range tombstone over the range is ingested below
    /// the new files; that consumes one extra sequence number and is rejected (TryAgain) with
    /// <see cref="IngestExternalFileOptions.FailIfNotBottommostLevel"/>. Other configurations fail on a partial overlap
    /// (InvalidArgument).</item>
    /// <item>Fails with InvalidArgument when a running compaction overlaps the range (any running compaction for
    /// <see cref="IngestReplaceRange.EntireColumnFamily"/>): retry after it finishes.</item>
    /// </list>
    /// </summary>
    public IngestReplaceRange? AtomicReplaceRange { get; init; }
}

/// <summary>
/// The key range cleared by an ingestion with <see cref="IngestExternalFileArg.AtomicReplaceRange"/> (rocksdb::RangeOpt
/// in IngestExternalFileArg::atomic_replace_range): start inclusive, limit exclusive, user keys without timestamps.
/// </summary>
public sealed class IngestReplaceRange
{
    /// <summary>A range with optional bounds. Both null = the whole column family; only one null is not supported.</summary>
    public IngestReplaceRange(byte[]? start, byte[]? limit)
    {
        Start = start;
        Limit = limit;
    }

    /// <summary>The whole column family (RangeOpt with both bounds unset).</summary>
    public static IngestReplaceRange EntireColumnFamily { get; } = new(null, null);

    /// <summary>Inclusive start user key, or null.</summary>
    public byte[]? Start { get; }

    /// <summary>Exclusive limit user key, or null.</summary>
    public byte[]? Limit { get; }
}

/// <summary>
/// Options for <see cref="RocksDatabase.IngestExternalFilesAsync(IReadOnlyList{string}, IngestExternalFileOptions, CancellationToken)"/>.
/// Port of rocksdb::IngestExternalFileOptions (include/rocksdb/options.h) with upstream defaults. Not persisted.
/// </summary>
public sealed class IngestExternalFileOptions
{
    /// <summary>Hard link the files into the DB instead of copying them (the originals are unlinked on success).</summary>
    public bool MoveFiles { get; set; }
    /// <summary>With <see cref="MoveFiles"/>, copy when hard linking is not possible (default true).</summary>
    public bool FailedMoveFallBackToCopy { get; set; } = true;
    /// <summary>
    /// Snapshots taken before the ingestion must not see the ingested keys (default true): with live snapshots the
    /// files get a new global sequence number.
    /// </summary>
    public bool SnapshotConsistency { get; set; } = true;
    /// <summary>Allow assigning a global sequence number to the files (default true); fail instead when false.</summary>
    public bool AllowGlobalSeqNo { get; set; } = true;
    /// <summary>Flush the memtable when it overlaps the ingested range (default true); fail instead when false.</summary>
    public bool AllowBlockingFlush { get; set; } = true;
    /// <summary>Same as <see cref="MoveFiles"/> except that the input files are not unlinked (link_files).</summary>
    public bool LinkFiles { get; set; }
    /// <summary>
    /// Ingest the files into the last level with sequence number 0, below all existing data, so existing keys win
    /// (ingest_behind; back-filling historical data). Requires a column family created with
    /// <see cref="ColumnFamilyOptions.CfAllowIngestBehind"/> (or the deprecated <see cref="DbOptions.AllowIngestBehind"/>)
    /// before any write; not supported with user-defined timestamps or overlapping input files.
    /// </summary>
    public bool IngestBehind { get; set; }
    /// <summary>
    /// Legacy write_global_seqno (default false): also write the assigned global sequence number into the ingested
    /// file's properties block, as RocksDB versions before 5.16 require; otherwise the sequence number is recorded in
    /// the MANIFEST only. The value is overwritten in place without updating the block checksum, exactly like the
    /// removed upstream implementation (native RocksDB 11.12+ dropped the option but still reads such files). Skipped
    /// silently on file systems without random writes.
    /// </summary>
    public bool WriteGlobalSeqno { get; set; }
    /// <summary>
    /// verify_file_checksum (default true): with <see cref="DbOptions.FileChecksumGenFactory"/> set, the checksums
    /// provided in <see cref="IngestExternalFileArg.FilesChecksums"/> are verified against checksums generated from the
    /// files (Corruption on mismatch). When false and checksums are provided for every file, they are stored in the
    /// MANIFEST without reading the files (only the function name is checked against the factory).
    /// </summary>
    public bool VerifyFileChecksum { get; set; } = true;
    /// <summary>Read every entry of the files (verifying block checksums) before ingesting them.</summary>
    public bool VerifyChecksumsBeforeIngest { get; set; }
    /// <summary>Fail if the files cannot be placed in the bottommost level.</summary>
    public bool FailIfNotBottommostLevel { get; set; }
    /// <summary>
    /// EXPERIMENTAL allow_db_generated_files: ingest SST files written by a live DB (e.g. a checkpoint) instead of
    /// <see cref="SstFileWriter"/>. Their column family id is not checked, their original sequence numbers are kept
    /// (the DB's last sequence is raised to the largest one) and they must not overlap any data of the column family
    /// (InvalidArgument otherwise). Use with <see cref="SnapshotConsistency"/> = false and
    /// <see cref="AllowBlockingFlush"/> = false; <see cref="LinkFiles"/> when the source DB is still running.
    /// </summary>
    public bool AllowDbGeneratedFiles { get; set; }
    /// <summary>
    /// reject_too_old_file: fail the ingestion with InvalidArgument (no file is ingested, nothing is linked or copied) if
    /// any file is already too old for the column family to keep without recompaction or deletion, e.g. data that
    /// should already have gone through a compaction filter. A file is too old if
    /// <list type="bullet">
    /// <item>for leveled or universal compaction, the age of its contents, from the creation time recorded in the file
    /// ("rocksdb.file.creation.time"), exceeds the effective periodic_compaction_seconds (including the RocksDB-picked
    /// default and, for universal compaction, the effect of ttl), or</item>
    /// <item>for FIFO compaction, the age of its newest data, as FIFO TTL compaction estimates it (the newest key time
    /// recorded in the file, else its oldest ancestor time, else its creation time), exceeds ttl.</item>
    /// </list>
    /// Nothing is rejected when the applicable limit is 0 (disabled), and a file without the recorded time (e.g. from an
    /// older SstFileWriter) is not rejected. Leveled ttl is not considered: it only moves data out of the levels above
    /// the last level. Default false. Ingested files keep the creation and oldest ancestor times they carry (capped at
    /// the current time), so without this option old data can become due for periodic compaction or TTL soon after
    /// ingestion.
    /// </summary>
    public bool RejectTooOldFile { get; set; }
}
