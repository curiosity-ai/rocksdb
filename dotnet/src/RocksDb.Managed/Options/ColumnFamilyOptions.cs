using RocksDb.Managed.Compression;
using RocksDb.Managed.Options;

namespace RocksDb.Managed;

/// <summary>
/// Per column family options. Port of rocksdb::ColumnFamilyOptions + AdvancedColumnFamilyOptions
/// (include/rocksdb/options.h, advanced_options.h) with upstream defaults; OPTIONS-file names and string forms follow
/// options/cf_options.cc. Pluggable components (merge operator, compaction filter, prefix extractor, ...) are typed
/// objects; OPTIONS files reference them by name.
/// </summary>
public sealed class ColumnFamilyOptions : PersistedOptions<ColumnFamilyOptions>
{
    // ---- pluggable components ----------------------------------------------------------------
    // The objects are the API; their names are what OPTIONS files and table properties record. Built-in objects
    // named in a parsed OPTIONS file are recreated (like upstream's ObjectRegistry); other ids are preserved verbatim
    // and exposed as the *Name properties (see CustomizableOption).
    private CustomizableOption<MergeOperator> _mergeOperator;
    private CustomizableOption<CompactionFilter> _compactionFilter;
    private CustomizableOption<CompactionFilterFactory> _compactionFilterFactory;
    private CustomizableOption<SliceTransform> _prefixExtractor;
    private CustomizableOption<SliceTransform> _memtableInsertWithHintPrefixExtractor;
    private CustomizableOption<SstPartitionerFactory> _sstPartitionerFactory;

    private CustomizableOption<Comparator> _comparator;

    /// <summary>
    /// The user key comparator (rocksdb::ColumnFamilyOptions::comparator; default <see cref="Managed.Comparator.Bytewise"/>).
    /// A custom comparator must define a total order, be thread-safe, and keep its <see cref="Managed.Comparator.Name"/>
    /// and ordering stable for the life of the data: the name is recorded in the MANIFEST, OPTIONS files and table
    /// properties, and opening an existing column family with a comparator of a different name fails with
    /// InvalidArgument. Built-in comparators named in a parsed OPTIONS file are recreated; another (custom) name leaves
    /// this null and is preserved as <see cref="ComparatorName"/> (a DB cannot be opened with such options until the
    /// comparator object is supplied).
    /// </summary>
    public Comparator? Comparator
    {
        get => _comparator.Value ?? (_comparator.UnresolvedText is null ? Managed.Comparator.Bytewise : null);
        set => _comparator.Set(value);
    }

    /// <summary>Persisted name of the comparator (comparator option / MANIFEST): <see cref="Comparator"/>'s name or an unresolved id.</summary>
    public string ComparatorName => _comparator.Name(ComparatorId) ?? BytewiseComparator.ClassName;

    /// <summary>
    /// The merge operator (thread-safe; used by reads, flush and compaction). Built-ins: upstream's
    /// utilities/merge_operators (see <see cref="Managed.MergeOperator.CreateBuiltin"/>) and
    /// <see cref="Utilities.AggMerge.AggMergeOperator"/>. Persisted as its <see cref="Managed.MergeOperator.Name"/> (the
    /// string append operators as "{id=Name;delimiter=X;}", like native); when an OPTIONS file names a built-in operator
    /// it is recreated here.
    /// </summary>
    public MergeOperator? MergeOperator
    {
        get => _mergeOperator.Value;
        set => _mergeOperator.Set(value);
    }

    /// <summary>
    /// Name recorded for the merge operator: <see cref="MergeOperator"/>'s name, or the id of a merge operator named in
    /// a parsed OPTIONS file that has no managed implementation (such a column family cannot merge). Null when none.
    /// </summary>
    public string? MergeOperatorName => _mergeOperator.Name(MergeOperatorId);

    /// <summary>
    /// The compaction filter used by the DB (shared by all compactions, so it must be thread-safe). Persisted by
    /// <see cref="Managed.CompactionFilter.Name"/> (compaction_filter).
    /// </summary>
    public CompactionFilter? CompactionFilter
    {
        get => _compactionFilter.Value;
        set => _compactionFilter.Set(value);
    }

    /// <summary>Name recorded for the compaction filter (the object's, or an unresolved id from an OPTIONS file).</summary>
    public string? CompactionFilterName => _compactionFilter.Name(CompactionFilterId);

    /// <summary>
    /// Creates a compaction filter per compaction. Persisted by name (compaction_filter_factory). Ignored when
    /// <see cref="CompactionFilter"/> is set.
    /// </summary>
    public CompactionFilterFactory? CompactionFilterFactory
    {
        get => _compactionFilterFactory.Value;
        set => _compactionFilterFactory.Set(value);
    }

    /// <summary>Name recorded for the compaction filter factory (the object's, or an unresolved id from an OPTIONS file).</summary>
    public string? CompactionFilterFactoryName => _compactionFilterFactory.Name(CompactionFilterFactoryId);

    /// <summary>
    /// prefix_extractor: enables prefix Bloom filters in tables and prefix seek (see <see cref="SliceTransform"/>);
    /// null = none. Persisted by id (e.g. <c>rocksdb.FixedPrefix.4</c>); built-in transforms named in an OPTIONS file
    /// are recreated, other ids are preserved verbatim but leave this null.
    /// </summary>
    public SliceTransform? PrefixExtractor
    {
        get => _prefixExtractor.Value;
        set => _prefixExtractor.Set(value);
    }

    /// <summary>
    /// memtable_insert_with_hint_prefix_extractor: serial memtable inserts of keys with the same prefix (of the user key)
    /// start their skiplist search from the position of the previous insert with that prefix (InsertWithHint).
    /// </summary>
    public SliceTransform? MemtableInsertWithHintPrefixExtractor
    {
        get => _memtableInsertWithHintPrefixExtractor.Value;
        set => _memtableInsertWithHintPrefixExtractor.Set(value);
    }

    /// <summary>
    /// table_properties_collector_factories: a <see cref="TablePropertiesCollector"/> of each factory runs on every table
    /// file written for this column family (flush, compaction, <see cref="SstFileWriter"/>); their properties are stored
    /// in the file and the factory names in "rocksdb.property.collectors". A collector reporting
    /// <see cref="TablePropertiesCollector.NeedCompact"/> marks the file for compaction. Not persisted in OPTIONS files
    /// (like upstream). Empty by default.
    /// </summary>
    public List<TablePropertiesCollectorFactory> TablePropertiesCollectorFactories { get; set; } = new();

    /// <summary>
    /// sst_partitioner_factory: decides additional cut points of compaction output files (for example
    /// <see cref="SstPartitionerFixedPrefixFactory"/>). Default null. The OPTIONS file records it by id (with its
    /// options); an id the managed port does not know is preserved as <see cref="SstPartitionerFactoryName"/> and has no
    /// effect.
    /// </summary>
    public SstPartitionerFactory? SstPartitionerFactory
    {
        get => _sstPartitionerFactory.Value;
        set => _sstPartitionerFactory.Set(value);
    }

    /// <summary>The persisted sst_partitioner_factory id (also for ids that could not be resolved), or null.</summary>
    public string? SstPartitionerFactoryName => _sstPartitionerFactory.Name(SstPartitionerFactoryId);

    /// <summary>
    /// target_file_size_is_upper_bound: compaction includes the estimated table tail (index, filter, meta blocks) when
    /// deciding to cut an output file, so outputs come close to the target file size without exceeding it. Default false.
    /// </summary>
    public bool TargetFileSizeIsUpperBound { get; set; }

    /// <summary>memtable_factory (the managed port implements the skip list only).</summary>
    public MemTableFactoryType MemtableFactory { get; set; } = MemTableFactoryType.SkipList;

    /// <summary>
    /// table_factory: the SST format new files are written in and existing files are read with (a file of another
    /// format fails to open with Corruption "Bad table magic number", like upstream), or
    /// <see cref="TableFactoryType.AdaptiveTable"/> to read every format by its magic number and write
    /// <see cref="AdaptiveTableWriteFactory"/>.
    /// </summary>
    public TableFactoryType TableFactory { get; set; } = TableFactoryType.BlockBasedTable;

    /// <summary>
    /// The format an <see cref="TableFactoryType.AdaptiveTable"/> factory writes (table_factory_to_write of
    /// NewAdaptiveTableFactory, default block-based), using <see cref="TableOptions"/> / <see cref="PlainTableOptions"/> /
    /// <see cref="CuckooTableOptions"/>. Not persisted (upstream's AdaptiveTableFactory has no OPTIONS-file options).
    /// </summary>
    public TableFactoryType AdaptiveTableWriteFactory { get; set; } = TableFactoryType.BlockBasedTable;

    /// <summary>Options of the block-based table factory (the [TableOptions/BlockBasedTable "cf"] section).</summary>
    public BlockBasedTableOptions TableOptions { get; set; } = new();
    /// <summary>Options of the plain table factory (the [TableOptions/PlainTable "cf"] section).</summary>
    public PlainTableOptions PlainTableOptions { get; set; } = new();
    /// <summary>Options of the cuckoo table factory (the [TableOptions/CuckooTable "cf"] section).</summary>
    public CuckooTableOptions CuckooTableOptions { get; set; } = new();
    /// <summary>Raw options of the table factory section of an unknown table factory, preserved for round trips.</summary>
    public Dictionary<string, string>? OtherTableFactoryOptions { get; set; }

    // ---- memtable ----------------------------------------------------------------------------
    public ulong WriteBufferSize { get; set; } = 64UL << 20;
    public int MaxWriteBufferNumber { get; set; } = 2;
    public int MinWriteBufferNumberToMerge { get; set; } = 1;
    public long MaxWriteBufferSizeToMaintain { get; set; }
    /// <summary>
    /// arena_block_size. 0 (the default, as in include/rocksdb/advanced_options.h) derives it from
    /// <see cref="WriteBufferSize"/> like SanitizeCfOptions: min(1 MiB, write_buffer_size / 8), 4 KiB aligned.
    /// </summary>
    public ulong ArenaBlockSize { get; set; }
    /// <summary>
    /// inplace_update_support: a Put of a key whose newest memtable entry is a value of at least the new size overwrites
    /// that entry in place (keeping its sequence number) instead of adding a new one, under one of
    /// <see cref="InplaceUpdateNumLocks"/> striped locks. Readers of older snapshots may then see the new value (as
    /// upstream); incompatible with concurrent memtable writes. Default false.
    /// </summary>
    public bool InplaceUpdateSupport { get; set; }
    public ulong InplaceUpdateNumLocks { get; set; } = 10000;
    /// <summary>
    /// inplace_callback: with <see cref="InplaceUpdateSupport"/>, Puts are combined with the existing value through this
    /// callback (see <see cref="InplaceUpdateCallback"/>). Not persisted. Default null.
    /// </summary>
    public InplaceUpdateCallback? InplaceCallback { get; set; }
    /// <summary>
    /// memtable_prefix_bloom_size_ratio: when &gt; 0 (sanitized to at most 0.25) and a <see cref="PrefixExtractor"/> or
    /// <see cref="MemtableWholeKeyFiltering"/> is set, each memtable keeps a Bloom filter of write_buffer_size * ratio bytes
    /// over key prefixes (and whole keys) that lets Get/MultiGet and prefix seeks skip the memtable.
    /// </summary>
    public double MemtablePrefixBloomSizeRatio { get; set; }
    /// <summary>memtable_whole_key_filtering: also add whole keys to the memtable bloom (used by Get instead of the prefix).</summary>
    public bool MemtableWholeKeyFiltering { get; set; }
    public ulong MemtableHugePageSize { get; set; }
    public uint BloomLocality { get; set; }
    /// <summary>
    /// max_successive_merges: the maximum number of successive merge operands of a key in the memtable. When a merge is
    /// written and the key already has this many merge operands at its head in the memtable, the write reads the key's
    /// current value (at the write's sequence number, so earlier merges of the same batch count), applies the merge and
    /// stores the result as a value instead of the operand; reads then stop at that value. The read only uses the
    /// memtables and the block cache unless <see cref="StrictMaxSuccessiveMerges"/> is set, so the limit can be exceeded
    /// when the value would need a table file read; if the read or the merge fails the operand is stored as usual. Not
    /// applied while the WAL is replayed at open. 0 (default) disables it. Mutable (SetOptions): a memtable keeps the value
    /// it was created with, so a change applies from the next memtable. Incompatible with
    /// <see cref="DbOptions.UnorderedWrite"/>. Port of MemTableInserter::MergeCF (db/write_batch.cc).
    /// </summary>
    public ulong MaxSuccessiveMerges { get; set; }
    public uint MemtableProtectionBytesPerKey { get; set; }
    public double ExperimentalMempurgeThreshold { get; set; }

    /// <summary>
    /// strict_max_successive_merges: with <see cref="MaxSuccessiveMerges"/>, merge at write time even when the base value
    /// must be read from table files (this can block the write path on file reads); otherwise only memtables and the block
    /// cache are read. Default false. Mutable (applies from the next memtable).
    /// </summary>
    public bool StrictMaxSuccessiveMerges { get; set; }

    /// <summary>
    /// memtable_max_range_deletions: the mutable memtable is marked for flush once it holds this many range deletions
    /// (MemTable::ShouldFlushNow). 0 (default) disables the limit. Applies to memtables created after a SetOptions.
    /// </summary>
    public uint MemtableMaxRangeDeletions { get; set; }

    /// <summary>
    /// paranoid_memory_checks: validate the key order of skiplist memtables during reads and scans. Typed and persisted
    /// only (listed under "Not ported yet"). Default false. Mutable.
    /// </summary>
    public bool ParanoidMemoryChecks { get; set; }

    /// <summary>
    /// memtable_verify_per_key_checksum_on_seek: verify the per-key checksum (memtable_protection_bytes_per_key) of
    /// memtable entries visited by seeks. Typed and persisted only (listed under "Not ported yet"); the misspelled
    /// name memtable_veirfy_per_key_checksum_on_seek is accepted when parsing, like upstream. Default false. Mutable.
    /// </summary>
    public bool MemtableVerifyPerKeyChecksumOnSeek { get; set; }

    /// <summary>
    /// memtable_op_scan_flush_trigger: an iterator that skips at least this many invisible (hidden) memtable entries
    /// between two user-visible entries marks the memtable for flush. Typed and persisted only (listed under "Not
    /// ported yet"); sanitized to 0 for read-only DBs like upstream. 0 (default) disables it. Mutable.
    /// </summary>
    public uint MemtableOpScanFlushTrigger { get; set; }

    /// <summary>
    /// memtable_avg_op_scan_flush_trigger: like <see cref="MemtableOpScanFlushTrigger"/> but on the average number of
    /// hidden entries per visible entry since the last seek. Typed and persisted only. Default 0. Mutable.
    /// </summary>
    public uint MemtableAvgOpScanFlushTrigger { get; set; }

    /// <summary>
    /// memtable_batch_lookup_optimization: MultiGet reuses the skiplist search path between sorted keys. Typed and
    /// persisted only (a performance hint; results are the same). Default false. Immutable.
    /// </summary>
    public bool MemtableBatchLookupOptimization { get; set; }

    /// <summary>
    /// uncache_aggressiveness: how much effort is spent erasing the block cache entries of table files that became
    /// obsolete. A cache-efficiency hint with no effect on results; the managed port leaves such entries to be evicted
    /// normally (as with the default 0). Default 0. Mutable.
    /// </summary>
    public uint UncacheAggressiveness { get; set; }

    /// <summary>
    /// min_tombstones_for_range_conversion: flushes and compactions convert runs of at least this many consecutive point
    /// tombstones into a range tombstone. Typed and persisted only (listed under "Not ported yet"). Default 0
    /// (disabled). Mutable.
    /// </summary>
    public uint MinTombstonesForRangeConversion { get; set; }

    /// <summary>
    /// verify_output_flags: what to verify on compaction outputs and when (VerifyOutputFlags,
    /// include/rocksdb/advanced_options.h). Default <see cref="Managed.VerifyOutputFlags.None"/>. Mutable.
    /// </summary>
    public VerifyOutputFlags VerifyOutputFlags { get; set; }

    /// <summary>
    /// compression_manager: the name of a custom CompressionManager (null = built-in compression). The managed port has
    /// no compression manager plugins: the name is persisted and written back, and only null is supported when a DB is
    /// opened (NotSupported otherwise). Mutable.
    /// </summary>
    public string? CompressionManagerName { get; set; }

    // ---- compression -------------------------------------------------------------------------
    /// <summary>Default kLZ4Compression (GetDefaultCompressionType: LZ4 when supported).</summary>
    public CompressionType Compression { get; set; } = CompressionType.LZ4;
    public CompressionType BottommostCompression { get; set; } = CompressionType.DisableCompressionOption;
    public CompressionOptions CompressionOpts { get; set; } = new();
    public CompressionOptions BottommostCompressionOpts { get; set; } = new();
    /// <summary>Per-level compression; empty means use <see cref="Compression"/> everywhere.</summary>
    public List<CompressionType> CompressionPerLevel { get; set; } = new();
    public ulong SampleForCompression { get; set; }

    /// <summary>
    /// read_triggered_compaction_threshold (EXPERIMENTAL): a file whose sampled reads that found a tombstone, a merge
    /// operand or nothing (collapsible-entry reads), per byte of file size, exceed this ratio is compacted to the next
    /// level (leveled and universal; FIFO ignores it). Must be &gt;= 0 and finite; 0 (default) disables it. A starting
    /// point upstream recommends is 0.01. Files are re-evaluated when a new version is installed and by the periodic
    /// compaction trigger (<see cref="DbOptions.MaxCompactionTriggerWakeupSeconds"/>), so a DB that only serves reads
    /// picks them up within that period. Dynamically changeable through SetOptions.
    /// </summary>
    public double ReadTriggeredCompactionThreshold { get; set; }

    // ---- LSM shape / compaction --------------------------------------------------------------
    public int NumLevels { get; set; } = 7;
    public int Level0FileNumCompactionTrigger { get; set; } = 4;
    public int Level0SlowdownWritesTrigger { get; set; } = 20;
    public int Level0StopWritesTrigger { get; set; } = 36;
    public ulong TargetFileSizeBase { get; set; } = 64UL * 1048576;
    public int TargetFileSizeMultiplier { get; set; } = 1;
    public ulong MaxBytesForLevelBase { get; set; } = 256UL * 1048576;
    public double MaxBytesForLevelMultiplier { get; set; } = 10;
    public List<int> MaxBytesForLevelMultiplierAdditional { get; set; } = new() { 1, 1, 1, 1, 1, 1, 1 };
    public bool LevelCompactionDynamicLevelBytes { get; set; } = true;
    /// <summary>
    /// max_compaction_bytes. Upstream's default is 0, which SanitizeCfOptions (db/column_family.cc) turns into
    /// target_file_size_base * 25 (and leaves at 0 for FIFO with use_kv_ratio_compaction, where 0 means "derive the
    /// target from the capacity"). Until it is set, this property reads as that derived value, so it follows
    /// <see cref="TargetFileSizeBase"/>.
    /// </summary>
    public ulong MaxCompactionBytes
    {
        get => _maxCompactionBytes
               ?? (CompactionStyle == CompactionStyle.Fifo && CompactionOptionsFifo.UseKvRatioCompaction ? 0 : unchecked(TargetFileSizeBase * 25));
        set => _maxCompactionBytes = value;
    }

    private ulong? _maxCompactionBytes;
    public ulong SoftPendingCompactionBytesLimit { get; set; } = 64UL * 1073741824;
    public ulong HardPendingCompactionBytesLimit { get; set; } = 256UL * 1073741824;
    public bool DisableAutoCompactions { get; set; }
    public CompactionStyle CompactionStyle { get; set; } = CompactionStyle.Level;
    public CompactionPri CompactionPri { get; set; } = CompactionPri.MinOverlappingRatio;
    /// <summary>FIFO compaction options (not persisted by the managed port yet).</summary>
    public CompactionOptionsFifo CompactionOptionsFifo { get; set; } = new();
    /// <summary>Universal compaction options (not persisted by the managed port yet).</summary>
    public CompactionOptionsUniversal CompactionOptionsUniversal { get; set; } = new();
    public ulong MaxSequentialSkipInIterations { get; set; } = 8;
    public bool OptimizeFiltersForHits { get; set; }
    public bool ParanoidFileChecks { get; set; }
    public bool ForceConsistencyChecks { get; set; } = true;
    public bool ReportBgIoStats { get; set; }
    /// <summary>Seconds; default 30 days (0xfffffffffffffffe "auto" resolves to this for leveled compaction).</summary>
    public ulong Ttl { get; set; } = 30UL * 24 * 60 * 60;
    /// <summary>
    /// Seconds; default 0xfffffffffffffffe ("auto"): resolved when the column family is opened to 30 days for universal
    /// compaction and for leveled compaction with a compaction filter, else 0 (disabled), as upstream SanitizeCfOptions.
    /// With universal compaction <see cref="Ttl"/> and this option mean the same thing; the stricter one is used.
    /// </summary>
    public ulong PeriodicCompactionSeconds { get; set; } = DefaultPeriodicCompactionSeconds;

    /// <summary>
    /// bottommost_file_compaction_delay: once a released snapshot no longer protects data in a bottommost file, the file
    /// is compacted (reason BottommostFiles) to drop that data and zero its sequence numbers; this delays such compactions
    /// until the file is at least this many seconds old. 0 (default) = no delay. Mutable through SetOptions.
    /// </summary>
    public uint BottommostFileCompactionDelay { get; set; }

    /// <summary>kDefaultPeriodicCompSecs (db/column_family.cc).</summary>
    internal const ulong DefaultPeriodicCompactionSeconds = 0xfffffffffffffffe;
    /// <summary>
    /// preclude_last_level_data_seconds (EXPERIMENTAL): data written within this many seconds is kept out of the last
    /// level. Compactions to the last level of leveled or universal compaction place each entry by its estimated write
    /// time (per-key placement): newer entries go to the level above (the proximal level). Write times come from the
    /// DB's sequence-number-to-time mapping, which is recorded while the option is set and persisted in each table
    /// (<c>rocksdb.seqno.time.map</c>); a DB created with the option gets 100 pre-allocated sequence numbers mapped back
    /// over the window. Implies <see cref="PreserveInternalTimeSeconds"/> for that duration. 0 (default) disables it.
    /// Dynamically changeable through SetOptions.
    /// </summary>
    public ulong PrecludeLastLevelDataSeconds { get; set; }

    /// <summary>
    /// preserve_internal_time_seconds (EXPERIMENTAL): keep the write-time information (sequence numbers and the
    /// sequence-number-to-time mapping) of data written within this many seconds; such data is not given sequence
    /// number 0 by bottommost compactions. 0 (default) disables it. Dynamically changeable through SetOptions.
    /// </summary>
    public ulong PreserveInternalTimeSeconds { get; set; }
    public Temperature LastLevelTemperature { get; set; } = Temperature.Unknown;
    public Temperature DefaultTemperature { get; set; } = Temperature.Unknown;
    public Temperature DefaultWriteTemperature { get; set; } = Temperature.Unknown;
    public uint BlockProtectionBytesPerKey { get; set; }
    public bool PersistUserDefinedTimestamps { get; set; } = true;
    public bool CfAllowIngestBehind { get; set; }

    /// <summary>
    /// disallow_memtable_writes (advanced_options.h): ordinary writes to this column family fail with InvalidArgument
    /// "This column family has disallow_memtable_writes=true"; it can only be populated through ingestion and import.
    /// Not supported on the default column family (DB open fails with InvalidArgument). Not mutable with SetOptions; it
    /// can be changed between opens, but an open fails with InvalidArgument when the WAL holds writes to a column family
    /// that now sets it. Default false.
    /// </summary>
    public bool DisallowMemtableWrites { get; set; }

    /// <summary>
    /// The deprecated DBOptions::allow_ingest_behind, copied in by the DB's option sanitization (not persisted in the
    /// column family section of the OPTIONS file).
    /// </summary>
    internal bool DbAllowIngestBehind { get; set; }

    /// <summary>
    /// The DB's daily_offpeak_time_utc window (VersionSet::offpeak_time_option), shared by all column families of a DB and
    /// set when the column family is opened; not persisted. Null outside a DB.
    /// </summary>
    internal OffpeakTimeOption? DbOffpeakTime { get; set; }

    /// <summary>
    /// cf_allow_ingest_behind || DBOptions::allow_ingest_behind (ColumnFamilyData::AllowIngestBehind): the last level is
    /// reserved for files ingested with <see cref="IngestExternalFileOptions.IngestBehind"/>.
    /// </summary>
    internal bool AllowIngestBehind => CfAllowIngestBehind || DbAllowIngestBehind;

    // ---- blob files --------------------------------------------------------------------------
    public bool EnableBlobFiles { get; set; }
    public ulong MinBlobSize { get; set; }
    public ulong BlobFileSize { get; set; } = 1UL << 28;
    public CompressionType BlobCompressionType { get; set; } = CompressionType.None;
    /// <summary>
    /// blob_compression_opts: compression options for blob files (struct like <see cref="CompressionOpts"/>). Typed and
    /// persisted; blob files are compressed with the codec's default settings (listed under "Not ported yet"). Mutable.
    /// </summary>
    public CompressionOptions BlobCompressionOpts { get; set; } = new();
    public bool EnableBlobGarbageCollection { get; set; }
    public double BlobGarbageCollectionAgeCutoff { get; set; } = 0.25;
    public double BlobGarbageCollectionForceThreshold { get; set; } = 1.0;
    public ulong BlobCompactionReadaheadSize { get; set; }
    public int BlobFileStartingLevel { get; set; }
    public PrepopulateBlobCache PrepopulateBlobCache { get; set; } = PrepopulateBlobCache.Disable;
    /// <summary>
    /// Cache for uncompressed blob values (blob_cache; null = no blob cache). It may be the block cache. Not persisted in
    /// OPTIONS files (like upstream's kDontSerialize).
    /// </summary>
    public Cache.BlockCache? BlobCache { get; set; }

    /// <summary>
    /// enable_blob_direct_write: values (and wide-column entity columns) of at least <see cref="MinBlobSize"/> bytes are
    /// written to blob files on the write path, before the WAL, and the WAL / memtable get blob references; the blob
    /// files are registered in the MANIFEST by the flush of the memtable that references them. Requires
    /// <see cref="EnableBlobFiles"/> (silently disabled otherwise) and <see cref="DbOptions.AllowConcurrentMemtableWrite"/>
    /// = false; not supported with pipelined / unordered writes, two write queues or user-defined timestamps. Writes of
    /// transactions and batches with merge operands are not separated. Closing the DB flushes to register the blob files
    /// (like upstream v1, blob files of a crashed DB that were not registered by a flush are not recovered: the WAL
    /// references them but they are not part of any version).
    /// <para>
    /// An <see cref="DbOptions.SstFileManager"/> max allowed space is a soft limit for direct-write blob files: their
    /// bytes are already on disk when a file is sealed, so the seal and the write or flush that triggered it succeed, the
    /// file is kept, and the flush that registers it then stops writes with a SpaceLimit background error. A
    /// direct-write blob file is counted only once a flush registers it, so usage can exceed the limit by up to about
    /// <see cref="BlobFileSize"/> * <see cref="BlobDirectWritePartitions"/> for each memtable not flushed yet. Blob files
    /// written by flush or compaction instead fail that job and are deleted. If sealing a direct-write blob file fails
    /// (an I/O error on its footer), the file is kept and every later flush of the memtables referencing it fails with
    /// that error.
    /// </para>
    /// <para>
    /// Compatibility: an OPTIONS file with this option and DBs holding blob references written this way need RocksDB 11.x
    /// with blob direct write (librocksdb 11.12 has it; older releases reject the option). Default false. Immutable.
    /// </para>
    /// </summary>
    public bool EnableBlobDirectWrite { get; set; }

    /// <summary>blob_direct_write_partitions: number of blob files written concurrently by blob direct write (0 = 1). Default 1. Immutable.</summary>
    public uint BlobDirectWritePartitions { get; set; } = 1;

    /// <summary>
    /// blob_direct_write_partition_strategy: chooses the partition of each direct-written blob (null = round robin). Not
    /// persisted in OPTIONS files (an application callback, like upstream's kDontSerialize).
    /// </summary>
    public BlobDirectWritePartitionStrategy? BlobDirectWritePartitionStrategy { get; set; }

    /// <summary>
    /// blob_file_writable_file_max_buffer_size: write buffer size of blob file writers (0 = the DB's
    /// writable_file_max_buffer_size). Mutable.
    /// </summary>
    public ulong BlobFileWritableFileMaxBufferSize { get; set; }

    private static readonly OptionTable<ColumnFamilyOptions> s_table = new OptionTable<ColumnFamilyOptions>()
        .Add("comparator", static o => o._comparator.Serialize(ComparatorId) ?? BytewiseComparator.ClassName,
            static (o, v) =>
            {
                // AsCustomRawPtr<const Comparator> without kAllowNull (options/cf_options.cc): an empty value leaves no
                // comparator, and OptionTypeInfo::Prepare / Validate (options/options_helper.cc) then fail with "Missing
                // configurable object: comparator" (InvalidArgument from the OPTIONS loader).
                if (v.Length == 0) ThrowHelper.InvalidArgument("Missing configurable object: comparator");
                o._comparator.Parse(v, static n => Managed.Comparator.TryGetBuiltin(n, out Comparator? c) ? c : null, ComparatorId);
            })
        .Add("merge_operator", static o => o._mergeOperator.Serialize(MergeOperatorOptionsId) ?? "nullptr",
            static (o, v) => o._mergeOperator.Parse(v, Managed.MergeOperator.CreateBuiltin, MergeOperatorOptionsId))
        .Add("compaction_filter", static o => o._compactionFilter.Serialize(CompactionFilterId) ?? "nullptr",
            static (o, v) => o._compactionFilter.Parse(v, static _ => null, CompactionFilterId))
        .Add("compaction_filter_factory", static o => o._compactionFilterFactory.Serialize(CompactionFilterFactoryId) ?? "nullptr",
            static (o, v) => o._compactionFilterFactory.Parse(v, static _ => null, CompactionFilterFactoryId))
        .Add("prefix_extractor", static o => o._prefixExtractor.Serialize(SliceTransformId) ?? "nullptr",
            static (o, v) => o._prefixExtractor.Parse(v, SliceTransform.CreateFromString, SliceTransformId))
        .Add("memtable_insert_with_hint_prefix_extractor", static o => o._memtableInsertWithHintPrefixExtractor.Serialize(SliceTransformId) ?? "nullptr",
            static (o, v) => o._memtableInsertWithHintPrefixExtractor.Parse(v, SliceTransform.CreateFromString, SliceTransformId))
        .Add("sst_partitioner_factory", static o => o._sstPartitionerFactory.Serialize(SstPartitionerFactoryOptionString) ?? "nullptr",
            static (o, v) => o._sstPartitionerFactory.Parse(v, Managed.SstPartitionerFactory.CreateFromString, SstPartitionerFactoryOptionString))
        .EnumId("memtable_factory", OptionEnumMaps.MemTableFactory, static o => o.MemtableFactory, static (o, v) => o.MemtableFactory = v)
        .EnumId("table_factory", OptionEnumMaps.TableFactory, static o => o.TableFactory, static (o, v) => o.TableFactory = v)
        .UInt64("write_buffer_size", static o => o.WriteBufferSize, static (o, v) => o.WriteBufferSize = v)
        .Int32("max_write_buffer_number", static o => o.MaxWriteBufferNumber, static (o, v) => o.MaxWriteBufferNumber = v)
        .Int32("min_write_buffer_number_to_merge", static o => o.MinWriteBufferNumberToMerge, static (o, v) => o.MinWriteBufferNumberToMerge = v)
        .Int64("max_write_buffer_size_to_maintain", static o => o.MaxWriteBufferSizeToMaintain, static (o, v) => o.MaxWriteBufferSizeToMaintain = v)
        .UInt64("arena_block_size", static o => o.ArenaBlockSize, static (o, v) => o.ArenaBlockSize = v)
        .Bool("inplace_update_support", static o => o.InplaceUpdateSupport, static (o, v) => o.InplaceUpdateSupport = v)
        .UInt64("inplace_update_num_locks", static o => o.InplaceUpdateNumLocks, static (o, v) => o.InplaceUpdateNumLocks = v)
        .Double("memtable_prefix_bloom_size_ratio", static o => o.MemtablePrefixBloomSizeRatio, static (o, v) => o.MemtablePrefixBloomSizeRatio = v)
        .Bool("memtable_whole_key_filtering", static o => o.MemtableWholeKeyFiltering, static (o, v) => o.MemtableWholeKeyFiltering = v)
        .UInt64("memtable_huge_page_size", static o => o.MemtableHugePageSize, static (o, v) => o.MemtableHugePageSize = v)
        .UInt32("bloom_locality", static o => o.BloomLocality, static (o, v) => o.BloomLocality = v)
        .UInt64("max_successive_merges", static o => o.MaxSuccessiveMerges, static (o, v) => o.MaxSuccessiveMerges = v)
        .UInt32("memtable_protection_bytes_per_key", static o => o.MemtableProtectionBytesPerKey, static (o, v) => o.MemtableProtectionBytesPerKey = v)
        .Double("experimental_mempurge_threshold", static o => o.ExperimentalMempurgeThreshold, static (o, v) => o.ExperimentalMempurgeThreshold = v)
        .Enum("compression", OptionEnumMaps.Compression, static o => o.Compression, static (o, v) => o.Compression = v)
        .Enum("bottommost_compression", OptionEnumMaps.Compression, static o => o.BottommostCompression, static (o, v) => o.BottommostCompression = v)
        .Struct("compression_opts", static o => o.CompressionOpts, static (o, v) => o.CompressionOpts = v,
            static (c, v) => CompressionOptions.ParseLegacy(c, v, "compression_opts"))
        .Struct("bottommost_compression_opts", static o => o.BottommostCompressionOpts, static (o, v) => o.BottommostCompressionOpts = v,
            static (c, v) => CompressionOptions.ParseLegacy(c, v, "bottommost_compression_opts"))
        // blob_compression_opts: OptionTypeInfo::Struct with a parse function that takes the legacy ':' form when the value
        // has no '=' (options/cf_options.cc), so an empty value is "unable to parse the specified CF option".
        .Struct("blob_compression_opts", static o => o.BlobCompressionOpts, static (o, v) => o.BlobCompressionOpts = v,
            static (c, v) => CompressionOptions.ParseLegacy(c, v, "blob_compression_opts"))
        .Add("compression_manager", static o => o.CompressionManagerName ?? "nullptr",
            static (o, v) => { string id = OptionStrings.UnwrapId(v); o.CompressionManagerName = id.Length == 0 || id == "nullptr" ? null : id; })
        .Add("compression_per_level", static o => FormatCompressionList(o.CompressionPerLevel),
            static (o, v) => o.CompressionPerLevel = ParseCompressionList(v))
        .UInt64("sample_for_compression", static o => o.SampleForCompression, static (o, v) => o.SampleForCompression = v)
        .Double("read_triggered_compaction_threshold", static o => o.ReadTriggeredCompactionThreshold,
            static (o, v) => o.ReadTriggeredCompactionThreshold = v)
        .Int32("num_levels", static o => o.NumLevels, static (o, v) => o.NumLevels = v)
        .Int32("level0_file_num_compaction_trigger", static o => o.Level0FileNumCompactionTrigger, static (o, v) => o.Level0FileNumCompactionTrigger = v)
        .Int32("level0_slowdown_writes_trigger", static o => o.Level0SlowdownWritesTrigger, static (o, v) => o.Level0SlowdownWritesTrigger = v)
        .Int32("level0_stop_writes_trigger", static o => o.Level0StopWritesTrigger, static (o, v) => o.Level0StopWritesTrigger = v)
        .UInt64("target_file_size_base", static o => o.TargetFileSizeBase, static (o, v) => o.TargetFileSizeBase = v)
        .Int32("target_file_size_multiplier", static o => o.TargetFileSizeMultiplier, static (o, v) => o.TargetFileSizeMultiplier = v)
        .Bool("target_file_size_is_upper_bound", static o => o.TargetFileSizeIsUpperBound, static (o, v) => o.TargetFileSizeIsUpperBound = v)
        .UInt64("max_bytes_for_level_base", static o => o.MaxBytesForLevelBase, static (o, v) => o.MaxBytesForLevelBase = v)
        .Double("max_bytes_for_level_multiplier", static o => o.MaxBytesForLevelMultiplier, static (o, v) => o.MaxBytesForLevelMultiplier = v)
        .Add("max_bytes_for_level_multiplier_additional", static o => OptionStrings.FormatIntArray(o.MaxBytesForLevelMultiplierAdditional),
            static (o, v) => o.MaxBytesForLevelMultiplierAdditional = OptionStrings.ParseIntArray("max_bytes_for_level_multiplier_additional", v))
        .Bool("level_compaction_dynamic_level_bytes", static o => o.LevelCompactionDynamicLevelBytes, static (o, v) => o.LevelCompactionDynamicLevelBytes = v)
        .UInt64("max_compaction_bytes", static o => o.MaxCompactionBytes, static (o, v) => o.MaxCompactionBytes = v)
        .UInt64("soft_pending_compaction_bytes_limit", static o => o.SoftPendingCompactionBytesLimit, static (o, v) => o.SoftPendingCompactionBytesLimit = v)
        .UInt64("hard_pending_compaction_bytes_limit", static o => o.HardPendingCompactionBytesLimit, static (o, v) => o.HardPendingCompactionBytesLimit = v)
        .Bool("disable_auto_compactions", static o => o.DisableAutoCompactions, static (o, v) => o.DisableAutoCompactions = v)
        .Enum("compaction_style", OptionEnumMaps.CompactionStyle, static o => o.CompactionStyle, static (o, v) => o.CompactionStyle = v)
        .Enum("compaction_pri", OptionEnumMaps.CompactionPri, static o => o.CompactionPri, static (o, v) => o.CompactionPri = v)
        .Struct("compaction_options_fifo", static o => o.CompactionOptionsFifo, static (o, v) => o.CompactionOptionsFifo = v,
            static (c, v) => CompactionOptionsFifo.ParseLegacy(c, v))
        .Struct("compaction_options_universal", static o => o.CompactionOptionsUniversal, static (o, v) => o.CompactionOptionsUniversal = v, null)
        .UInt64("max_sequential_skip_in_iterations", static o => o.MaxSequentialSkipInIterations, static (o, v) => o.MaxSequentialSkipInIterations = v)
        .Bool("optimize_filters_for_hits", static o => o.OptimizeFiltersForHits, static (o, v) => o.OptimizeFiltersForHits = v)
        .Bool("paranoid_file_checks", static o => o.ParanoidFileChecks, static (o, v) => o.ParanoidFileChecks = v)
        .Bool("force_consistency_checks", static o => o.ForceConsistencyChecks, static (o, v) => o.ForceConsistencyChecks = v)
        .Bool("report_bg_io_stats", static o => o.ReportBgIoStats, static (o, v) => o.ReportBgIoStats = v)
        .UInt64("ttl", static o => o.Ttl, static (o, v) => o.Ttl = v)
        .UInt64("periodic_compaction_seconds", static o => o.PeriodicCompactionSeconds, static (o, v) => o.PeriodicCompactionSeconds = v)
        .UInt32("bottommost_file_compaction_delay", static o => o.BottommostFileCompactionDelay, static (o, v) => o.BottommostFileCompactionDelay = v)
        .UInt64("preclude_last_level_data_seconds", static o => o.PrecludeLastLevelDataSeconds, static (o, v) => o.PrecludeLastLevelDataSeconds = v)
        .UInt64("preserve_internal_time_seconds", static o => o.PreserveInternalTimeSeconds, static (o, v) => o.PreserveInternalTimeSeconds = v)
        .Enum("last_level_temperature", OptionEnumMaps.Temperature, static o => o.LastLevelTemperature, static (o, v) => o.LastLevelTemperature = v)
        .Enum("default_temperature", OptionEnumMaps.Temperature, static o => o.DefaultTemperature, static (o, v) => o.DefaultTemperature = v)
        .Enum("default_write_temperature", OptionEnumMaps.Temperature, static o => o.DefaultWriteTemperature, static (o, v) => o.DefaultWriteTemperature = v)
        .UInt8("block_protection_bytes_per_key", static o => o.BlockProtectionBytesPerKey, static (o, v) => o.BlockProtectionBytesPerKey = v)
        .Bool("persist_user_defined_timestamps", static o => o.PersistUserDefinedTimestamps, static (o, v) => o.PersistUserDefinedTimestamps = v)
        .Bool("cf_allow_ingest_behind", static o => o.CfAllowIngestBehind, static (o, v) => o.CfAllowIngestBehind = v)
        .Bool("disallow_memtable_writes", static o => o.DisallowMemtableWrites, static (o, v) => o.DisallowMemtableWrites = v)
        .Bool("enable_blob_files", static o => o.EnableBlobFiles, static (o, v) => o.EnableBlobFiles = v)
        .UInt64("min_blob_size", static o => o.MinBlobSize, static (o, v) => o.MinBlobSize = v)
        .UInt64("blob_file_size", static o => o.BlobFileSize, static (o, v) => o.BlobFileSize = v)
        .Enum("blob_compression_type", OptionEnumMaps.Compression, static o => o.BlobCompressionType, static (o, v) => o.BlobCompressionType = v)
        .Bool("enable_blob_garbage_collection", static o => o.EnableBlobGarbageCollection, static (o, v) => o.EnableBlobGarbageCollection = v)
        .Double("blob_garbage_collection_age_cutoff", static o => o.BlobGarbageCollectionAgeCutoff, static (o, v) => o.BlobGarbageCollectionAgeCutoff = v)
        .Double("blob_garbage_collection_force_threshold", static o => o.BlobGarbageCollectionForceThreshold,
            static (o, v) => o.BlobGarbageCollectionForceThreshold = v)
        .UInt64("blob_compaction_readahead_size", static o => o.BlobCompactionReadaheadSize, static (o, v) => o.BlobCompactionReadaheadSize = v)
        .Int32("blob_file_starting_level", static o => o.BlobFileStartingLevel, static (o, v) => o.BlobFileStartingLevel = v)
        .Enum("prepopulate_blob_cache", OptionEnumMaps.PrepopulateBlobCache, static o => o.PrepopulateBlobCache, static (o, v) => o.PrepopulateBlobCache = v)
        .UInt64("blob_file_writable_file_max_buffer_size", static o => o.BlobFileWritableFileMaxBufferSize,
            static (o, v) => o.BlobFileWritableFileMaxBufferSize = v)
        .Bool("enable_blob_direct_write", static o => o.EnableBlobDirectWrite, static (o, v) => o.EnableBlobDirectWrite = v)
        .UInt32("blob_direct_write_partitions", static o => o.BlobDirectWritePartitions, static (o, v) => o.BlobDirectWritePartitions = v)
        // Options of RocksDB 11.x (options/cf_options.cc) that native 11.12 writes.
        .Bool("strict_max_successive_merges", static o => o.StrictMaxSuccessiveMerges, static (o, v) => o.StrictMaxSuccessiveMerges = v)
        .UInt32("memtable_max_range_deletions", static o => o.MemtableMaxRangeDeletions, static (o, v) => o.MemtableMaxRangeDeletions = v)
        .Bool("paranoid_memory_checks", static o => o.ParanoidMemoryChecks, static (o, v) => o.ParanoidMemoryChecks = v)
        .Bool("memtable_verify_per_key_checksum_on_seek", static o => o.MemtableVerifyPerKeyChecksumOnSeek,
            static (o, v) => o.MemtableVerifyPerKeyChecksumOnSeek = v)
        .UInt32("memtable_op_scan_flush_trigger", static o => o.MemtableOpScanFlushTrigger, static (o, v) => o.MemtableOpScanFlushTrigger = v)
        .UInt32("memtable_avg_op_scan_flush_trigger", static o => o.MemtableAvgOpScanFlushTrigger, static (o, v) => o.MemtableAvgOpScanFlushTrigger = v)
        .Bool("memtable_batch_lookup_optimization", static o => o.MemtableBatchLookupOptimization,
            static (o, v) => o.MemtableBatchLookupOptimization = v)
        .UInt32("uncache_aggressiveness", static o => o.UncacheAggressiveness, static (o, v) => o.UncacheAggressiveness = v)
        .UInt32("min_tombstones_for_range_conversion", static o => o.MinTombstonesForRangeConversion,
            static (o, v) => o.MinTombstonesForRangeConversion = v)
        .UInt32("verify_output_flags", static o => (uint)o.VerifyOutputFlags, static (o, v) => o.VerifyOutputFlags = (VerifyOutputFlags)v)
        // The old misspelled name, still parsed (never written) by upstream.
        .Alias("memtable_veirfy_per_key_checksum_on_seek", "memtable_verify_per_key_checksum_on_seek")
        // OptionVerificationType::kDeprecated entries of cf_mutable/immutable_options_type_info: accepted and ignored.
        .Deprecated("filter_deletes", "check_flush_compaction_key_order", "verify_checksums_in_compaction", "hard_rate_limit",
            "soft_rate_limit", "ignore_max_compaction_bytes_for_input", "expanded_compaction_factor", "max_grandparent_overlap_factor",
            "source_compaction_factor", "memtable_prefix_bloom_huge_page_tlb_size", "memtable_prefix_bloom_bits",
            "memtable_prefix_bloom_probes", "min_partial_merge_operands", "snap_refresh_nanos", "bottommost_temperature",
            "compaction_measure_io_stats", "purge_redundant_kvs_while_flush", "level_compaction_dynamic_file_size",
            "max_mem_compaction_level", "max_write_buffer_number_to_maintain", "rate_limit_delay_max_milliseconds");

    private static string MergeOperatorId(MergeOperator m) => m.Name;
    private static string MergeOperatorOptionsId(MergeOperator m) => m.OptionsId;
    private static string ComparatorId(Comparator c) => c.Name;
    private static string CompactionFilterId(CompactionFilter f) => f.Name;
    private static string CompactionFilterFactoryId(CompactionFilterFactory f) => f.Name;
    private static string SliceTransformId(SliceTransform t) => t.AsString();
    private static string SstPartitionerFactoryId(SstPartitionerFactory f) => f.Name;
    private static string SstPartitionerFactoryOptionString(SstPartitionerFactory f) => f.ToOptionString();

    internal override OptionTable<ColumnFamilyOptions> OptionTable => s_table;

    /// <summary>Deep copy (table options and compression options included).</summary>
    public ColumnFamilyOptions Clone()
    {
        var c = new ColumnFamilyOptions();
        c.CopyFrom(this);
        // CopyFrom goes through the OPTIONS-file text, which rounds doubles to 6 decimals: copy them exactly.
        c.MemtablePrefixBloomSizeRatio = MemtablePrefixBloomSizeRatio;
        c.ExperimentalMempurgeThreshold = ExperimentalMempurgeThreshold;
        c.ReadTriggeredCompactionThreshold = ReadTriggeredCompactionThreshold;
        c.MaxBytesForLevelMultiplier = MaxBytesForLevelMultiplier;
        c.BlobGarbageCollectionAgeCutoff = BlobGarbageCollectionAgeCutoff;
        c.BlobGarbageCollectionForceThreshold = BlobGarbageCollectionForceThreshold;
        c._comparator = _comparator;
        c._mergeOperator = _mergeOperator;
        c._prefixExtractor = _prefixExtractor;
        c._memtableInsertWithHintPrefixExtractor = _memtableInsertWithHintPrefixExtractor;
        c._sstPartitionerFactory = _sstPartitionerFactory;
        c._compactionFilter = _compactionFilter;
        c._compactionFilterFactory = _compactionFilterFactory;
        c.DbAllowIngestBehind = DbAllowIngestBehind;
        c.DbOffpeakTime = DbOffpeakTime;
        c.CompactionOptionsFifo = CompactionOptionsFifo.Clone();
        c.CompactionOptionsUniversal = CompactionOptionsUniversal.Clone();
        c.TableOptions = TableOptions.Clone();
        c.PlainTableOptions = PlainTableOptions.Clone();
        c.CuckooTableOptions = CuckooTableOptions.Clone();
        c.AdaptiveTableWriteFactory = AdaptiveTableWriteFactory;
        c.InplaceCallback = InplaceCallback;
        c.TablePropertiesCollectorFactories = new List<TablePropertiesCollectorFactory>(TablePropertiesCollectorFactories);
        c.BlobCache = BlobCache;
        c.BlobDirectWritePartitionStrategy = BlobDirectWritePartitionStrategy;
        c.OtherTableFactoryOptions = OtherTableFactoryOptions is null ? null : new Dictionary<string, string>(OtherTableFactoryOptions, StringComparer.Ordinal);
        return c;
    }

    private static string FormatCompressionList(List<CompressionType> list)
    {
        var parts = new string[list.Count];
        for (int i = 0; i < list.Count; i++) parts[i] = OptionEnumMaps.Compression.ToName(list[i]);
        return string.Join(':', parts);
    }

    private static List<CompressionType> ParseCompressionList(string v)
    {
        var list = new List<CompressionType>();
        if (v.Length == 0) return list;
        foreach (string p in v.Split(':')) list.Add(OptionEnumMaps.Compression.Parse("compression_per_level", p.Trim()));
        return list;
    }
}
