using System.Globalization;
using System.Runtime.CompilerServices;
using RocksDb.Managed.Cache;
using RocksDb.Managed.Db.Iterators;
using RocksDb.Managed.Env;
using RocksDb.Managed.Table;
using RocksDb.Managed.Util;

namespace RocksDb.Managed.Db;

/// <summary>Result statistics of one compaction (subset of CompactionJobStats / InternalStats::CompactionStats).</summary>
internal sealed class CompactionJobStats
{
    public int NumInputFiles;
    public int NumOutputFiles;
    public ulong BytesRead;
    public ulong BytesWritten;
    public long NumInputRecords;
    public long NumOutputRecords;
    public long NumOutputRangeDeletions;
    /// <summary>Output files written to the proximal level (per-key placement).</summary>
    public int NumProximalOutputFiles;
    public CompactionIterationStats IterStats;
    public TimeSpan Elapsed;
    /// <summary>
    /// CPU time of the compaction threads (CompactionJobStats::cpu_micros: SystemClock::CPUMicros around each
    /// subcompaction); 0 where the platform has no per-thread CPU clock or the subcompaction changed threads.
    /// </summary>
    public ulong CpuMicros;
}

/// <summary>
/// Runs a picked compaction: merges the input files through a <see cref="CompactionIterator"/>, writes the outputs
/// (cut by CompactionOutputs::ShouldStopBefore: max output size, optionally including the estimated tail, grandparent
/// boundaries, TTL cuts, the SST partitioner and the round-robin split key; with range tombstones assigned to the overlapping
/// outputs and file boundaries extended for them) and returns the outputs' <see cref="FileMetaData"/>. Port of
/// CompactionJob::ProcessKeyValueCompaction / FinishCompactionOutputFile (db/compaction/compaction_job.cc),
/// CompactionOutputs::ShouldStopBefore / AddRangeDels / UpdateGrandparentBoundaryInfo
/// (db/compaction/compaction_outputs.cc). One subcompaction (no parallel key-range split).
/// <para>
/// I/O: input blocks are read synchronously through the table cache; outputs are written through
/// <see cref="BlockBasedTableBuilder"/> (staged output is appended synchronously; finish and fsync are awaited unless
/// <c>synchronous</c>). Per key the loop is allocation-free; the output files' key copies use pooled buffers.
/// </para>
/// </summary>
internal sealed class CompactionJob
{
    private readonly DbImpl _db;
    private readonly ColumnFamilyData _cfd;
    private readonly Compaction _c;
    private readonly ulong[] _snapshots;
    private readonly ulong _earliestSnapshot;
    private readonly Func<ulong> _newFileNumber;
    private readonly CancellationToken _cancellation;
    private readonly InternalKeyComparator _icmp;
    private readonly NoFillTableCache _noFillCache;

    // Range tombstones to write (fragmented over all inputs, truncated to input file boundaries at user-key level).
    private FragmentedRangeTombstoneList? _outputTombstones;
    private byte[]? _fullHistoryTsLow;

    // The outputs to the output level and, with per-key placement, to the proximal level (CompactionOutputs of
    // SubcompactionState); _out is the group the current key goes to (current_outputs_).
    private readonly OutputGroup _lastLevelOutputs;
    private readonly OutputGroup? _proximalOutputs;
    private OutputGroup _out;

    // CompactionJob::PrepareTimes: the seqno-to-time mapping of the inputs, the seqno up to which write times need not be
    // preserved, and the seqno above which entries go to the proximal level.
    private SeqnoToTimeMapping? _seqnoToTimeMapping;
    private ulong _preserveSeqnoAfter;
    private ulong _proximalAfterSeqno = DbFormat.MaxSequenceNumber;

    private readonly bool _targetFileSizeIsUpperBound;
    private readonly bool _enableOutputHash;
    // verify_output_flags (with paranoid_file_checks folded in) as of the job's start: SetOptions edits the column
    // family's options object in place, and flags read again at the end could ask for a hash comparison of outputs
    // that were written without a hash (a spurious Corruption, which stops the DB). Upstream's job holds the
    // MutableCFOptions copy taken when the compaction was picked.
    private readonly VerifyOutputFlags _verifyOutputFlags;

    /// <summary>The DB's snapshot checker (WritePrepared / WriteUnprepared), or null.</summary>
    internal SnapshotChecker? SnapshotChecker { get; init; }

    /// <summary>The snapshot taken for this job when there is a snapshot checker (job_snapshot).</summary>
    internal ulong JobSnapshot { get; init; }

    /// <summary>
    /// JobContext::earliest_write_conflict_snapshot: the oldest write-conflict-boundary (transaction) snapshot
    /// (kMaxSequenceNumber if none), loaded with the snapshot list (DBImpl::LoadSnapshots).
    /// </summary>
    internal ulong EarliestWriteConflictSnapshot { get; init; } = DbFormat.MaxSequenceNumber;

    /// <summary>
    /// preserve_time_min_seqno_floor_ of a remote worker's job (CompactionServiceInput::preserve_time_min_seqno_floor):
    /// sequence numbers below it may be zeroed even when the input files' own seqno-to-time mappings say otherwise.
    /// 0 = none. A local bottommost-file compaction takes it from its input version instead (PrepareTimes).
    /// </summary>
    internal ulong PreserveTimeMinSeqnoFloor { get; init; }

    public CompactionJob(DbImpl db, ColumnFamilyData cfd, Compaction compaction, ulong[] snapshots, Func<ulong> newFileNumber,
        CancellationToken cancellation)
        : this(db, cfd, compaction, snapshots, newFileNumber, cancellation, null, null, 0)
    {
    }

    /// <summary>
    /// The compaction of only [<paramref name="start"/>, <paramref name="end"/>) (user keys, null = unbounded): a remote
    /// worker running one subcompaction of the primary (CompactionServiceInput begin / end).
    /// </summary>
    internal static CompactionJob ForRange(DbImpl db, ColumnFamilyData cfd, Compaction compaction, ulong[] snapshots, Func<ulong> newFileNumber,
        CancellationToken cancellation, byte[]? start, byte[]? end, string outputDirectory, ulong preserveTimeMinSeqnoFloor,
        RemoteMergeOrderCheck remoteMergeOrder) =>
        new(db, cfd, compaction, snapshots, newFileNumber, cancellation, start, end, 0)
        {
            OutputDirectory = outputDirectory,
            PreserveTimeMinSeqnoFloor = preserveTimeMinSeqnoFloor,
            RemoteMergeOrder = remoteMergeOrder,
        };

    /// <summary>
    /// Directory the output tables are written to instead of the DB paths (CompactionServiceCompactionJob::output_path_
    /// of a remote worker). Null for local compactions.
    /// </summary>
    internal string? OutputDirectory { get; init; }

    /// <summary>
    /// The merge order a remote worker job was asked for and its acknowledgment (CompactionServiceCompactionJob::
    /// ValidateCompactionFilterMergeOrder, #15517). Null for local compactions. Shared with the subcompactions.
    /// </summary>
    internal RemoteMergeOrderCheck? RemoteMergeOrder { get; init; }

    /// <summary>A subcompaction of [<paramref name="start"/>, <paramref name="end"/>) (user keys, null = unbounded).</summary>
    private CompactionJob(DbImpl db, ColumnFamilyData cfd, Compaction compaction, ulong[] snapshots, Func<ulong> newFileNumber,
        CancellationToken cancellation, byte[]? start, byte[]? end, int subJobId)
    {
        _db = db;
        _cfd = cfd;
        _c = compaction;
        _snapshots = snapshots;
        _earliestSnapshot = snapshots.Length == 0 ? DbFormat.MaxSequenceNumber : snapshots[0];
        _newFileNumber = newFileNumber;
        _cancellation = cancellation;
        _icmp = cfd.Icmp;
        // Input reads: fill_cache = false, charged to the rate limiter at GetRateLimiterPriority().
        _noFillCache = new NoFillTableCache(cfd.TableCache, (int)Math.Min(db.Options.CompactionReadaheadSize, 256UL << 20),
            TableReadFlags.DontFillCache.WithRateLimiterPriority(db.CompactionRateLimiterPriority()));
        _subStart = start;
        _subEnd = end;
        SubJobId = subJobId;
        _lastLevelOutputs = new OutputGroup(compaction, isProximalLevel: false, start, end);
        _proximalOutputs = compaction.SupportsPerKeyPlacement ? new OutputGroup(compaction, isProximalLevel: true, start, end) : null;
        _out = _lastLevelOutputs;
        _targetFileSizeIsUpperBound = compaction.Options.TargetFileSizeIsUpperBound;
        // CompactionJob::ProcessKeyValueCompaction: enable the output hash if paranoid_file_checks is on or if
        // verify_output_flags includes kVerifyIteration, so that VerifyOutputFiles() can compare it.
        _verifyOutputFlags = EffectiveVerifyOutputFlags(compaction.Options);
        _enableOutputHash = (_verifyOutputFlags & VerifyOutputFlags.Iteration) != 0;
        _preserveSeqnoAfter = _earliestSnapshot;
    }

    // The key range of this subcompaction (SubcompactionState::start / end, user keys; null = unbounded).
    private readonly byte[]? _subStart;
    private readonly byte[]? _subEnd;

    /// <summary>SubcompactionState::sub_job_id (0 for the first or only subcompaction).</summary>
    internal int SubJobId { get; }

    /// <summary>
    /// The bytes the job's threads read from table files (IOSTATS(bytes_read) of the compaction threads, the source of
    /// COMPACT_READ_BYTES); shared with the subcompactions.
    /// </summary>
    internal Monitoring.JobIoCounter IoCounter { get; init; } = new();

    /// <summary>CompactionJob::job_id_ (the job id of the table file creation events of outputs that are not kept).</summary>
    internal int JobId { get; init; }

    /// <summary>
    /// Called once with (proximal_after_seqno_, preserve_seqno_after_) when CompactionJob::Prepare has computed them,
    /// before any input is processed (CompactionJob::LogCompaction reads them for the compaction_started event).
    /// </summary>
    internal Action<ulong, ulong>? OnTimesPrepared { get; init; }

    private bool _timesPrepared;

    /// <summary>
    /// The output files of one output level (CompactionOutputs, db/compaction/compaction_outputs.{h,cc}): the open file
    /// and builder, the grandparent / TTL / partitioner / split-key state of ShouldStopBefore, the range-del level
    /// pointers and the finished outputs.
    /// </summary>
    private sealed class OutputGroup
    {
        public OutputGroup(Compaction compaction, bool isProximalLevel, byte[]? subStart, byte[]? subEnd)
        {
            IsProximalLevel = isProximalLevel;
            Level = isProximalLevel ? compaction.ProximalLevel : compaction.OutputLevel;
            RangeDelLevelPtrs = new int[compaction.NumberLevels];
            // CompactionOutputs::CompactionOutputs: no partitioner and no TTL cuts for outputs to level 0.
            if (compaction.OutputLevel != 0)
            {
                Partitioner = compaction.CreateSstPartitioner();
                if (Partitioner is not null) LastKeyForPartitioner = new PooledBufferWriter(64);
                FilesToCutForTtl = FillFilesToCutForTtl(compaction);
            }
            // SetOutputSlitKey: we may only split the output when the cursor is in the subcompaction's range.
            if (compaction.OutputSplitKey is { } split)
            {
                Comparator ucmp = compaction.InputStorage.Icmp.UserComparator;
                ReadOnlySpan<byte> splitUser = DbFormat.ExtractUserKey(split);
                if ((subEnd is null || ucmp.Compare(splitUser, subEnd) < 0) && (subStart is null || ucmp.Compare(splitUser, subStart) > 0))
                {
                    OutputSplitKey = split;
                }
            }
        }

        public readonly bool IsProximalLevel;
        /// <summary>The level the files are added to.</summary>
        public readonly int Level;
        public readonly List<FileMetaData> Outputs = new();

        // Current output.
        public IWritableFile? File;
        public TableBuilder? Builder;
        public FileMetaData? Meta;
        public string? Path;
        public readonly PooledBufferWriter LargestKey = new(64);
        public bool HasPointKey;
        // OutputValidator::paranoid_hash_ of the open output and the hashes of the finished outputs (parallel to Outputs).
        public ulong OutputHash;
        public readonly List<ulong> OutputHashes = new();
        public ulong SmallestPreferredSeqno = DbFormat.MaxSequenceNumber;

        // Grandparent tracking.
        public int GrandparentIndex;
        public bool BeingGrandparentGap = true;
        public ulong GrandparentOverlappedBytes;
        public int GrandparentBoundarySwitchedNum;
        public bool SeenKey;

        public bool FirstOutput = true;

        // SST partitioner (CompactionOutputs::partitioner_): the prefix fast path (ShouldPartitionByPrefix) or the
        // per-key ShouldPartition fallback with the previous output key.
        public readonly SstPartitioner? Partitioner;
        public byte[] PartitionerPrefix = [];
        public int PartitionerPrefixLength;
        public bool PartitionerPrefixValid;
        public readonly PooledBufferWriter? LastKeyForPartitioner;

        // TTL-based cuts (CompactionOutputs::FillFilesToCutForTtl / UpdateFilesToCutForTTLStates).
        public readonly List<FileMetaData>? FilesToCutForTtl;
        public int CurFilesToCutForTtl = -1;
        public int NextFilesToCutForTtl;

        // Round-robin split key (CompactionOutputs::local_output_split_key_ / is_split_).
        public readonly byte[]? OutputSplitKey;
        public bool IsSplit;

        // Level pointers of KeyRangeNotExistsBeyondOutputLevel in AddRangeDels.
        public readonly int[] RangeDelLevelPtrs;

        /// <summary>Releases the open output (on failure) and the pooled buffers.</summary>
        public void Release()
        {
            LargestKey.Dispose();
            LastKeyForPartitioner?.Dispose();
            if (Builder is not null)
            {
                Builder.Abandon();
                Builder.Dispose();
                Builder = null;
            }
            if (File is not null)
            {
                File.Dispose();
                File = null;
            }
        }
    }

    /// <summary>
    /// Port of CompactionOutputs::FillFilesToCutForTtl: with leveled kMinOverlappingRatio compaction and a TTL, the
    /// non-small output-level inputs older than ttl / 2 are listed so that the outputs are cut at their boundaries (the
    /// new data of a mostly-old range then lands in separate files that TTL compaction can pick without the old data).
    /// Null when there is nothing to cut.
    /// </summary>
    internal static List<FileMetaData>? FillFilesToCutForTtl(Compaction c)
    {
        ColumnFamilyOptions o = c.Options;
        if (o.CompactionStyle != CompactionStyle.Level || o.CompactionPri != CompactionPri.MinOverlappingRatio || o.Ttl == 0
            || c.NumInputLevels < 2 || c.BottommostLevel)
        {
            return null;
        }
        // We define new file with the oldest ancestor time to be younger than 1/4 TTL, and an old one to be older than
        // 1/2 TTL time.
        ulong currentTime = (ulong)DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        if (currentTime < o.Ttl) return null;
        ulong oldAgeThres = currentTime - o.Ttl / 2;
        List<FileMetaData>? result = null;
        foreach (FileMetaData file in c.Inputs(c.NumInputLevels - 1).Files)
        {
            // We put old files if they are not too small to prevent a flood of small files.
            if (file.OldestAncestorTime < oldAgeThres && file.FileSize > o.TargetFileSizeBase / 2)
            {
                (result ??= new List<FileMetaData>()).Add(file);
            }
        }
        return result;
    }

    /// <summary>
    /// Table cache view whose iterators don't insert data blocks into the block cache (compaction input reads use
    /// fill_cache = false, like CompactionJob's ReadOptions): avoids polluting the cache and lets the iterator reuse
    /// its block buffers.
    /// <para>
    /// Input files are read sequentially with <see cref="DbOptions.CompactionReadaheadSize"/> bytes of readahead
    /// (upstream: compaction_readahead_size, BlockPrefetcher): an OS prefetch (readahead(2)) where the file supports
    /// it, else a synchronous one-buffer <see cref="Env.AsyncPrefetchBuffer"/> read on the compaction's own thread
    /// (FilePrefetchBuffer without async_io), so the input is read in large reads instead of one pread per block.
    /// 0 disables readahead.
    /// </para>
    /// </summary>
    private sealed class NoFillTableCache(TableCache inner, int readaheadSize, TableReadFlags flags) : ITableCache
    {
        public ValueTask<TableReaderLease> GetReaderAsync(FileMetaData file, CancellationToken cancellationToken = default) =>
            inner.GetReaderAsync(file, cancellationToken);

        public TableReaderLease GetReader(FileMetaData file) => inner.GetReader(file);

        public InternalIterator NewIterator(FileMetaData file)
        {
            InternalIterator it = TableInternalIterator.Create(inner.GetReader(file), flags, null, null);
            if (it is TableInternalIterator t) t.EnableReadahead(readaheadSize);
            return it;
        }

        public InternalIterator NewIterator(FileMetaData file, InternalIterator? reuse)
        {
            InternalIterator it = TableCache.Recycle(reuse, inner.GetReader(file), flags);
            if (it is TableInternalIterator t) t.EnableReadahead(readaheadSize);
            return it;
        }

        public void Evict(ulong fileNumber) => inner.Evict(fileNumber);
    }

    /// <summary>The output files of the output level.</summary>
    public List<FileMetaData> Outputs => _lastLevelOutputs.Outputs;

    /// <summary>OutputValidator::GetHash of each of <see cref="Outputs"/> (0 when the output hash is not enabled).</summary>
    internal List<ulong> OutputHashes => _lastLevelOutputs.OutputHashes;

    /// <summary>With per-key placement: the output files of the proximal level (<see cref="Compaction.ProximalLevel"/>).</summary>
    public List<FileMetaData> ProximalOutputs => _proximalOutputs?.Outputs ?? s_noOutputs;

    private static readonly List<FileMetaData> s_noOutputs = new();

    /// <summary>The output files of both levels (output level first).</summary>
    public IEnumerable<FileMetaData> AllOutputs
    {
        get
        {
            foreach (FileMetaData f in Outputs) yield return f;
            foreach (FileMetaData f in ProximalOutputs) yield return f;
        }
    }

    /// <summary>The seqno above which entries were placed on the proximal level (proximal_after_seqno_).</summary>
    internal ulong ProximalAfterSeqno => _proximalAfterSeqno;
    public CompactionJobStats Stats { get; } = new();

    /// <summary>File numbers of outputs created so far (also failed ones, for cleanup).</summary>
    public List<ulong> CreatedFileNumbers { get; } = new();

    // Blob files (integrated BlobDB): output builder, GC/extraction and the garbage meter over the input.
    private Blob.CompactionBlobProcessor? _blob;
    private Blob.BlobGarbageMeter? _blobGarbageMeter;

    /// <summary>The blob file builder of this (sub)compaction (null when the output level gets no blob files).</summary>
    private Blob.BlobFileBuilder? BlobBuilder { get; set; }

    /// <summary>The blob file builders of the job and its subcompactions. Released by the DB.</summary>
    public IEnumerable<Blob.BlobFileBuilder> BlobBuilders
    {
        get
        {
            if (BlobBuilder is not null) yield return BlobBuilder;
            if (_subcompactions is null) yield break;
            foreach (CompactionJob sub in _subcompactions)
            {
                if (sub.BlobBuilder is not null) yield return sub.BlobBuilder;
            }
        }
    }

    // The subcompactions (SubcompactionState) when the input was split by GenSubcompactionBoundaries, else null.
    private List<CompactionJob>? _subcompactions;

    /// <summary>Number of subcompactions the job ran (1 without a split).</summary>
    public int NumSubcompactions => _subcompactions?.Count ?? 1;

    /// <summary>
    /// Reserves up to n extra background compaction slots for round-robin subcompactions beyond max_subcompactions
    /// (CompactionJob::AcquireSubcompactionResources); returns the number reserved. Null = none available.
    /// </summary>
    internal Func<int, int>? AcquireSubcompactionResources { get; init; }

    /// <summary>Returns reserved slots (CompactionJob::ShrinkSubcompactionResources).</summary>
    internal Action<int>? ReleaseSubcompactionResources { get; init; }

    private int _extraSubcompactionThreadsReserved;

    /// <summary>Compaction::max_subcompactions(): the compaction's override, else DbOptions.MaxSubcompactions.</summary>
    private uint MaxSubcompactions => _c.MaxSubcompactions != 0 ? _c.MaxSubcompactions : _db.Options.MaxSubcompactions;

    /// <summary>CompactionJob::GetSubcompactionsLimit.</summary>
    private ulong GetSubcompactionsLimit() => (ulong)_extraSubcompactionThreadsReserved + Math.Max(1UL, MaxSubcompactions);

    /// <summary>
    /// Port of Compaction::ShouldFormSubcompactions: leveled kRoundRobin compactions to L1+ always may (their count can
    /// exceed max_subcompactions); otherwise max_subcompactions &gt; 1 and, leveled, an L0 or manual compaction to L1+,
    /// or universal with more than one level outputting to L1+. With user-defined timestamps the boundaries carry the
    /// maximum timestamp (InitializeReadOptionsAndBoundaries), so all versions of a user key stay in one subcompaction.
    /// </summary>
    internal static bool ShouldFormSubcompactions(Compaction c, uint maxSubcompactions)
    {
        CompactionStyle style = c.Options.CompactionStyle;
        if (c.Options.CompactionPri == CompactionPri.RoundRobin && style == CompactionStyle.Level) return c.OutputLevel > 0;
        if (maxSubcompactions <= 1) return false;
        if (style == CompactionStyle.Level) return (c.StartLevel == 0 || c.IsManual) && c.OutputLevel > 0;
        if (style == CompactionStyle.Universal) return c.NumberLevels > 1 && c.OutputLevel > 0;
        return false;
    }

    /// <summary>
    /// Port of CompactionJob::GenSubcompactionBoundaries: up to ~128 anchors per input file (from its index,
    /// ApproximateKeyAnchors) are merged in key order, and boundaries are placed every total_size / N bytes (at least
    /// the output level's target file size), N = the subcompaction limit (for leveled kRoundRobin: the number of
    /// start-level input files, reserving extra threads beyond max_subcompactions when available). Returns the
    /// boundary user keys (empty = one subcompaction).
    /// </summary>
    private List<byte[]> GenSubcompactionBoundaries()
    {
        var boundaries = new List<byte[]>();
        bool roundRobin = _c.Options.CompactionPri == CompactionPri.RoundRobin && _c.Options.CompactionStyle == CompactionStyle.Level;
        if (MaxSubcompactions <= 1 && !roundRobin) return boundaries;
        Comparator ucmp = _cfd.UserComparator;
        int baseLevel = _c.InputStorage.BaseLevel;
        ulong totalSize = 0;
        var anchors = new List<(byte[] UserKey, ulong RangeSize)>();
        int startLevel = _c.StartLevel, outLevel = _c.OutputLevel;
        for (int which = 0; which < _c.NumInputLevels; which++)
        {
            int level = _c.Level(which);
            if (level < startLevel || level > outLevel) continue;
            foreach (FileMetaData f in _c.Inputs(which).Files)
            {
                List<(byte[] UserKey, ulong RangeSize)>? mine = null;
                try
                {
                    using TableReaderLease lease = _cfd.TableCache.GetReader(f);
                    mine = lease.Reader.ApproximateKeyAnchors();
                }
                catch (Exception e) when (e is RocksDbException or IOException)
                {
                    mine = null;
                }
                if (mine is null || mine.Count == 0) mine = [(DbFormat.ExtractUserKey(f.Largest).ToArray(), f.FileSize)];
                foreach ((byte[] _, ulong size) in mine) totalSize += size;
                anchors.AddRange(mine);
            }
        }
        // Total sort all the anchor points across all files, then remove duplicated entries (std::sort + std::unique:
        // the first of equal keys after the sort is kept; a stable sort keeps the file order among them).
        var sorted = anchors.ToArray();
        var order = new int[sorted.Length];
        for (int i = 0; i < order.Length; i++) order[i] = i;
        Array.Sort(order, (a, b) =>
        {
            int r = ucmp.CompareWithoutTimestamp(sorted[a].UserKey, sorted[b].UserKey);
            return r != 0 ? r : a.CompareTo(b);
        });
        var unique = new List<(byte[] UserKey, ulong RangeSize)>(order.Length);
        foreach (int i in order)
        {
            if (unique.Count > 0 && ucmp.CompareWithoutTimestamp(unique[^1].UserKey, sorted[i].UserKey) == 0) continue;
            unique.Add(sorted[i]);
        }

        // Get the number of planned subcompactions, may reserve threads for round-robin.
        ulong numPlanned;
        if (roundRobin)
        {
            // For round-robin compaction priority, we need to employ more subcompactions (may exceed the
            // max_subcompaction limit), executed using reserved threads.
            numPlanned = (ulong)_c.Inputs(0).Count;
            ulong limit = GetSubcompactionsLimit();
            if (limit < numPlanned)
            {
                if (AcquireSubcompactionResources is { } acquire) _extraSubcompactionThreadsReserved = acquire((int)(numPlanned - limit));
                numPlanned = Math.Min(numPlanned, GetSubcompactionsLimit());
            }
            else
            {
                numPlanned = limit;
            }
        }
        else
        {
            numPlanned = GetSubcompactionsLimit();
        }
        if (numPlanned == 1) return boundaries;

        // Group the ranges into subcompactions
        ulong targetRangeSize = Math.Max(totalSize / numPlanned, CompactionPicker.MaxFileSizeForLevel(_c.Options, outLevel, baseLevel));
        if (targetRangeSize >= totalSize)
        {
            ShrinkSubcompactionResources(_extraSubcompactionThreadsReserved);
            return boundaries;
        }
        ulong nextThreshold = targetRangeSize;
        ulong cumulativeSize = 0;
        ulong numActual = 1;
        foreach ((byte[] userKey, ulong rangeSize) in unique)
        {
            cumulativeSize += rangeSize;
            if (cumulativeSize > nextThreshold)
            {
                nextThreshold += targetRangeSize;
                numActual++;
                boundaries.Add(userKey);
            }
            if (numActual == numPlanned) break;
        }
        // Shrink extra subcompactions resources when extra resources are acquired
        ShrinkSubcompactionResources((int)Math.Min(numPlanned - numActual, (ulong)_extraSubcompactionThreadsReserved));
        return boundaries;
    }

    private void ShrinkSubcompactionResources(int n)
    {
        if (n <= 0) return;
        ReleaseSubcompactionResources?.Invoke(n);
        _extraSubcompactionThreadsReserved -= n;
    }

    /// <summary>
    /// Runs the compaction (CompactionJob::Prepare + Run): with subcompaction boundaries the input key range is split and
    /// the subcompactions run in parallel (the first on the calling thread, like upstream), their outputs and stats
    /// merged in key order. With <paramref name="synchronous"/> all I/O is blocking and the returned task is complete.
    /// On failure the created output files are deleted by the caller (<see cref="CreatedFileNumbers"/>).
    /// </summary>
    public async ValueTask RunAsync(bool synchronous)
    {
        if (OnTimesPrepared is { } onTimesPrepared)
        {
            PrepareTimes();
            _timesPrepared = true;
            onTimesPrepared(_proximalAfterSeqno, _preserveSeqnoAfter);
        }
        List<byte[]> boundaries = SubJobId == 0 && _subStart is null && _subEnd is null && ShouldFormSubcompactions(_c, MaxSubcompactions)
            ? GenSubcompactionBoundaries()
            : [];
        if (boundaries.Count == 0)
        {
            await RunSubcompactionAsync(synchronous).ConfigureAwait(false);
            return;
        }
        long start = System.Diagnostics.Stopwatch.GetTimestamp();
        _subcompactions = new List<CompactionJob>(boundaries.Count + 1);
        for (int i = 0; i <= boundaries.Count; i++)
        {
            _subcompactions.Add(new CompactionJob(_db, _cfd, _c, _snapshots, _newFileNumber, _cancellation,
                i != 0 ? boundaries[i - 1] : null, i != boundaries.Count ? boundaries[i] : null, i)
            {
                SnapshotChecker = SnapshotChecker,
                JobSnapshot = JobSnapshot,
                EarliestWriteConflictSnapshot = EarliestWriteConflictSnapshot,
                PreserveTimeMinSeqnoFloor = PreserveTimeMinSeqnoFloor,
                OutputDirectory = OutputDirectory,
                RemoteMergeOrder = RemoteMergeOrder,
                JobId = JobId,
                IoCounter = IoCounter,
            });
        }
        _db.Stats?.RecordInHistogram(Histogram.NumSubcompactionsScheduled, (ulong)_subcompactions.Count);
        try
        {
            // Launch a thread for each of subcompactions 1...num_threads-1 (on the LOW pool, which starts a thread when none
            // is idle, so they never wait for one); subcompaction 0 runs on this thread.
            var others = new Task[_subcompactions.Count - 1];
            for (int i = 1; i < _subcompactions.Count; i++)
            {
                others[i - 1] = BackgroundThreadPool.Low.Run(static s =>
                    {
                        var sub = (CompactionJob)s!;
                        // The subcompaction thread's reads count for the job (IOSTATS of each compaction thread).
                        Monitoring.JobIoCounter? previous = Monitoring.JobIoCounter.Enter(sub.IoCounter);
                        try
                        {
                            sub.RunSubcompactionAsync(synchronous: true).AsTask().GetAwaiter().GetResult();
                        }
                        finally
                        {
                            Monitoring.JobIoCounter.Exit(previous);
                        }
                    },
                    _subcompactions[i]);
            }
            Exception? first = null;
            try
            {
                await _subcompactions[0].RunSubcompactionAsync(synchronous).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                first = e;
            }
            // Wait for all other threads (if there are any) to finish execution.
            foreach (Task t in others)
            {
                try
                {
                    if (synchronous) t.GetAwaiter().GetResult();
                    else await t.ConfigureAwait(false);
                }
                catch (Exception e)
                {
                    first ??= e;
                }
            }
            if (first is not null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(first).Throw();
        }
        finally
        {
            AggregateSubcompactions();
            // ReleaseSubcompactionResources
            ShrinkSubcompactionResources(_extraSubcompactionThreadsReserved);
            Stats.Elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(start);
        }
    }

    /// <summary>
    /// CompactionJob::AggregateCompactionStats + the outputs of all subcompactions in key order (InstallCompactionResults
    /// iterates sub_compact_states in order); blob garbage of the same blob file is summed.
    /// </summary>
    private void AggregateSubcompactions()
    {
        Stats.NumInputFiles = _c.TotalInputFiles;
        Stats.BytesRead = _c.TotalInputBytes;
        var garbage = new Dictionary<ulong, (ulong Count, ulong Bytes)>();
        var garbageOrder = new List<ulong>();
        foreach (CompactionJob sub in _subcompactions!)
        {
            CreatedFileNumbers.AddRange(sub.CreatedFileNumbers);
            _lastLevelOutputs.Outputs.AddRange(sub.Outputs);
            if (_proximalOutputs is not null) _proximalOutputs.Outputs.AddRange(sub.ProximalOutputs);
            BlobFileAdditions.AddRange(sub.BlobFileAdditions);
            foreach (BlobFileGarbage g in sub.BlobFileGarbages)
            {
                if (!garbage.TryGetValue(g.BlobFileNumber, out var e)) garbageOrder.Add(g.BlobFileNumber);
                garbage[g.BlobFileNumber] = (e.Count + g.GarbageBlobCount, e.Bytes + g.GarbageBlobBytes);
            }
            CompactionJobStats s = sub.Stats;
            Stats.NumOutputFiles += s.NumOutputFiles;
            Stats.BytesWritten += s.BytesWritten;
            Stats.CpuMicros += s.CpuMicros;
            Stats.NumInputRecords += s.NumInputRecords;
            Stats.NumOutputRecords += s.NumOutputRecords;
            Stats.NumOutputRangeDeletions += s.NumOutputRangeDeletions;
            Stats.NumProximalOutputFiles += s.NumProximalOutputFiles;
            Stats.IterStats.Add(s.IterStats);
        }
        foreach (ulong n in garbageOrder) BlobFileGarbages.Add(new BlobFileGarbage(n, garbage[n].Count, garbage[n].Bytes));
    }

    /// <summary>
    /// InstallCompactionResults: the blob garbage of the subcompaction. A repair omits the flows of blob files absent from
    /// the input version (the version edit could not apply garbage to them).
    /// </summary>
    private void AddBlobGarbage(Blob.BlobGarbageMeter meter)
    {
        if (!_c.SkipMissingBlobFiles)
        {
            meter.AddGarbageTo(BlobFileGarbages);
            return;
        }
        var all = new List<BlobFileGarbage>();
        meter.AddGarbageTo(all);
        int skipped = 0;
        foreach (BlobFileGarbage g in all)
        {
            if (_c.InputStorage.GetBlobFileMetaData(g.BlobFileNumber) is null) skipped++;
            else BlobFileGarbages.Add(g);
        }
        if (skipped != 0)
        {
            _db.LogInfo("[" + _cfd.Name + "] [JOB " + JobId.ToString(CultureInfo.InvariantCulture) + "] Repair omitted "
                        + skipped.ToString(CultureInfo.InvariantCulture) + " garbage flows for blob files absent from the input Version");
        }
    }

    /// <summary>Blob files written by the compaction (for the version edit).</summary>
    public List<BlobFileAddition> BlobFileAdditions { get; } = new();

    /// <summary>Additional garbage in preexisting blob files (for the version edit).</summary>
    public List<BlobFileGarbage> BlobFileGarbages { get; } = new();

    // ---------------------------------------------------------------------------------------------------------
    // input

    /// <summary>Builds the merged input iterator and the compaction range-del aggregator (MakeInputIterator).</summary>
    private InternalIterator MakeInputIterator(RangeDelAggregator rangeDel, RangeTombstoneFragmenter rawTombstones, byte[]? trimTs)
    {
        var children = new List<InternalIterator>();
        TableCache tc = _cfd.TableCache;
        try
        {
            for (int which = 0; which < _c.NumInputLevels; which++)
            {
                CompactionInputFiles input = _c.Inputs(which);
                if (input.IsEmpty) continue;
                if (input.Level == 0)
                {
                    foreach (FileMetaData f in input.Files) children.Add(_noFillCache.NewIterator(f));
                }
                else
                {
                    children.Add(new LevelIterator(_noFillCache, _icmp, input.Files, null));
                }
                foreach (FileMetaData f in input.Files)
                {
                    FragmentedRangeTombstoneList? list = tc.GetRangeTombstones(f);
                    if (list is null) continue;
                    rangeDel.AddTombstones(list, f.Smallest, f.Largest);
                    CollectTruncated(list, f, rawTombstones, trimTs);
                }
            }
        }
        catch
        {
            foreach (InternalIterator it in children) it.Dispose();
            throw;
        }
        return children.Count == 1 ? children[0] : new MergingIterator(_icmp, children.ToArray());
    }

    /// <summary>
    /// Adds the tombstones of an input file clipped to the file's user-key range (spans: the fragmenter copies the keys
    /// into its pooled buffer). With <paramref name="trimTs"/> (OpenAndTrimHistory) tombstones newer than it are skipped.
    /// </summary>
    private void CollectTruncated(FragmentedRangeTombstoneList list, FileMetaData f, RangeTombstoneFragmenter into, byte[]? trimTs)
    {
        ReadOnlySpan<byte> lo = DbFormat.ExtractUserKey(f.Smallest);
        ReadOnlySpan<byte> hi = DbFormat.ExtractUserKey(f.Largest);
        for (int i = 0; i < list.Count; i++)
        {
            ReadOnlySpan<byte> s = list.GetStart(i), e = list.GetEnd(i);
            if (f.Smallest.Length > 0 && _icmp.CompareUserKey(s, lo) < 0) s = lo;
            if (f.Largest.Length > 0 && _icmp.CompareUserKey(e, hi) > 0) e = hi;
            if (_icmp.CompareUserKey(s, e) >= 0) continue;
            ReadOnlySpan<ulong> seqs = list.GetSequences(i);
            for (int k = 0; k < seqs.Length; k++)
            {
                if (list.TimestampSize == 0)
                {
                    into.Add(s, e, seqs[k]);
                    continue;
                }
                // With timestamps the clipped keys may carry another timestamp: pass the tombstone's explicitly.
                ReadOnlySpan<byte> ts = list.GetTimestamp(i, k);
                if (trimTs is not null && _cfd.UserComparator.CompareTimestamp(ts, trimTs) > 0) continue;
                into.Add(s, e, seqs[k], ts);
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // run

    /// <summary>
    /// Runs one subcompaction (CompactionJob::ProcessKeyValueCompaction) over its key range (the whole input without
    /// subcompactions), with its listener notifications: OnSubcompactionBegin once the compaction filter is set up
    /// (<see cref="RunSubcompactionCoreAsync"/>), OnSubcompactionCompleted when it ends, successfully or not
    /// (ProcessLocalKeyValueCompaction: NotifyOnSubcompactionBegin / NotifyOnSubcompactionCompleted).
    /// </summary>
    private async ValueTask RunSubcompactionAsync(bool synchronous)
    {
        Exception? failure = null;
        try
        {
            await RunSubcompactionCoreAsync(synchronous).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            failure = e;
            throw;
        }
        finally
        {
            // SubcompactionState::notify_on_subcompaction_completion: only after OnSubcompactionBegin.
            if (_notifyOnSubcompactionCompleted)
            {
                _notifyOnSubcompactionCompleted = false;
                _db.NotifyOnSubcompactionCompleted(_cfd, _c, this, failure);
            }
        }
    }

    private bool _notifyOnSubcompactionCompleted;

    /// <summary>
    /// The merge-order part of CompactionJob::SetupAndValidateCompactionFilter (#15517): the order of the configured filter,
    /// or of the CF's factory and the filter it created. No filter means the default order. Merge-before-filter is not
    /// supported with a snapshot checker or user-defined timestamps.
    /// </summary>
    private CompactionFilterMergeOrder SetupCompactionFilterMergeOrder(CompactionFilter? filter)
    {
        CompactionFilterFactory? factory = _c.Options.CompactionFilter is null ? _c.Options.CompactionFilterFactory : null;
        CompactionFilterMergeOrder order = CompactionFilterMergeOrders.Get(filter, factory, TableFileCreationReason.Compaction);
        if (filter is null) return CompactionFilterMergeOrder.FilterBeforeMerge;
        if (order == CompactionFilterMergeOrder.MergeBeforeFilter && (SnapshotChecker is not null || _cfd.TimestampSize != 0))
        {
            ThrowHelper.NotSupported(CompactionFilterMergeOrders.UnsupportedConfigurationMessage);
        }
        return order;
    }

    private async ValueTask RunSubcompactionCoreAsync(bool synchronous)
    {
        // BlockCacheLookupContext{kCompaction} of the compaction input reads (scoped to this async method).
        if (_db.BlockCacheTracer.IsEnabled) Tracing.BlockCacheTracer.SetCaller(Tracing.TableReaderCaller.Compaction, 0, default, false);
        long start = System.Diagnostics.Stopwatch.GetTimestamp();
        // ProcessKeyValueCompaction: start_cpu_micros = db_options_.clock->CPUMicros(). A thread CPU clock: only read back
        // on the thread that started (always the case for a synchronous run).
        int cpuThread = Environment.CurrentManagedThreadId;
        ulong startCpuMicros = Env.ThreadCpuClock.CpuMicros();
        // CompactionJob::SetupAndValidateCompactionFilter (compaction_job.cc): before any input is opened.
        CompactionFilter? filter = _c.CreateCompactionFilter(_cfd.Id, _cfd.TableCache, _db);
        CompactionFilterMergeOrder mergeOrder = SetupCompactionFilterMergeOrder(filter);
        if (filter is not null && !filter.IgnoreSnapshots) ThrowHelper.NotSupported(CompactionFilter.IgnoreSnapshotsFalseMessage);
        RemoteMergeOrder?.Validate(filter, mergeOrder);
        // ProcessLocalKeyValueCompaction: NotifyOnSubcompactionBegin(sub_compact) right after the filter is validated
        // (skipped while shutting down and for a canceled manual compaction).
        _notifyOnSubcompactionCompleted = _db.NotifyOnSubcompactionBegin(_cfd, _c, this, _cancellation.IsCancellationRequested);
        bool isPart = _subStart is not null || _subEnd is not null;
        Stats.NumInputFiles = isPart ? 0 : _c.TotalInputFiles;
        Stats.BytesRead = isPart ? 0 : _c.TotalInputBytes;
        // full_history_ts_low of the column family at the time the job runs (CompactionJob: cfd->GetFullHistoryTsLow()).
        byte[]? fullHistoryTsLow = _cfd.TimestampSize != 0 ? _cfd.FullHistoryTsLow : null;
        _fullHistoryTsLow = fullHistoryTsLow;
        // With user-defined timestamps only tombstones at or below full_history_ts_low delete keys.
        // OpenAndTrimHistory: tombstones newer than trim_ts don't delete anything either (and are not written out).
        byte[]? trimTs = _cfd.TimestampSize != 0 ? _c.TrimTs : null;
        byte[]? tsUpperBound = fullHistoryTsLow;
        if (trimTs is not null && (tsUpperBound is null || _cfd.UserComparator.CompareTimestamp(trimTs, tsUpperBound) < 0)) tsUpperBound = trimTs;
        RangeDelAggregator rangeDel = RangeDelAggregator.ForCompaction(_icmp, _snapshots, tsUpperBound);
        // The input tombstones clipped to their files, re-fragmented for the outputs (tombstones newer than trim_ts are
        // not written out).
        RangeTombstoneFragmenter raw = RangeTombstoneFragmenter.Rent(_cfd.UserComparator, endIncludesTimestamp: true);
        InternalIterator input;
        try
        {
            input = MakeInputIterator(rangeDel, raw, trimTs);
            if (raw.Count > 0)
            {
                FragmentedRangeTombstoneList frag;
                try
                {
                    frag = raw.Finish();
                }
                catch
                {
                    input.Dispose();
                    throw;
                }
                _outputTombstones = frag.IsEmpty ? null : frag;
            }
        }
        finally
        {
            RangeTombstoneFragmenter.Return(raw);
        }
        if (trimTs is not null) input = new HistoryTrimmingIterator(input, _cfd.UserComparator, trimTs);
        if (isPart)
        {
            // The subcompaction's slice of the input: [start@kMaxSequenceNumber, end@kMaxSequenceNumber).
            input = new ClippingIterator(input,
                _subStart is null ? null : BoundaryKey(_subStart, DbFormat.ValueTypeForSeek),
                _subEnd is null ? null : BoundaryKey(_subEnd, DbFormat.ValueTypeForSeek), _icmp);
        }
        // CompactionJob::ProcessKeyValueCompaction: a BlobCountingIterator measures the blob inflow when the input
        // references blob files (DoesInputReferenceBlobFiles), or may reference missing ones (repair).
        if (_c.DoesInputReferenceBlobFiles() || _c.SkipMissingBlobFiles)
        {
            _blobGarbageMeter = new Blob.BlobGarbageMeter();
            input = new Blob.BlobCountingIterator(input, _blobGarbageMeter);
        }
        // CreateInputIterator: skip_missing_blob_files repairs references to blob files absent from the input version
        // on top of the counted input, so the lost blobs leave the outflow.
        Blob.MissingBlobRepairIterator? missingBlobRepair = null;
        if (_c.SkipMissingBlobFiles)
        {
            missingBlobRepair = new Blob.MissingBlobRepairIterator(input, _c.InputStorage, _cfd.TimestampSize);
            input = missingBlobRepair;
        }
        BlobBuilder = _db.CreateBlobFileBuilder(_cfd, _c.OutputLevel, BlobFileCreationReason.Compaction, JobId);
        bool enableGc = _c.EnableBlobGarbageCollection;
        if (BlobBuilder is not null || enableGc || _c.InputStorage.BlobFiles.Length > 0)
        {
            _blob = new Blob.CompactionBlobProcessor(BlobBuilder, _cfd.BlobSource, _c.InputStorage, enableGc, _c.BlobGarbageCollectionAgeCutoff);
        }
        MergeOperator? mergeOperator = _cfd.MergeOperator;
        ulong latestSnapshot = _snapshots.Length == 0 ? 0 : _snapshots[^1];
        MergeHelper? merge = mergeOperator is null ? null : new MergeHelper(_icmp, mergeOperator, filter, latestSnapshot, _c.StartLevel)
        {
            MergeOrder = mergeOrder,
        };
        ulong earliestWriteConflict = EarliestWriteConflictSnapshot;
        if (merge is not null)
        {
            merge.FullHistoryTsLow = fullHistoryTsLow;
            merge.SnapshotChecker = SnapshotChecker;
        }
        PrepareTimes();
        var iter = new CompactionIterator(input, _icmp, merge, _snapshots, earliestWriteConflict, rangeDel, _c, filter,
            _db.Options.EnforceSingleDelContracts, _cancellation)
        {
            FullHistoryTsLow = fullHistoryTsLow,
            BlobProcessor = _blob,
            SnapshotChecker = SnapshotChecker,
            JobSnapshot = JobSnapshot,
            PreserveSeqnoAfter = _preserveSeqnoAfter,
            MissingBlobRepair = missingBlobRepair,
        };
        if (merge is not null) merge.BlobProcessor = _blob;
        try
        {
            input.SeekToFirst();
            for (iter.SeekToFirst(); iter.Valid; iter.Next())
            {
                // Per-key placement: entries newer than proximal_after_seqno_ go to the proximal level
                // (SubcompactionState::AddToOutput switches current_outputs_).
                if (_proximalOutputs is not null) _out = iter.Sequence > _proximalAfterSeqno ? _proximalOutputs : _lastLevelOutputs;
                // (The iterator is not moved across the await, so iter.Key stays valid.)
                if (ShouldStopBefore(iter.Key) && _out.Builder is not null)
                {
                    await FinishOutputAsync(iter.Key, synchronous).ConfigureAwait(false);
                    // reset grandparent information
                    _out.GrandparentBoundarySwitchedNum = 0;
                    _out.GrandparentOverlappedBytes = GetCurrentKeyGrandparentOverlappedBytes(iter.Key);
                }
                AddToOutput(iter);
            }
            // The iterator's counters plus the range tombstone counters of the outputs finished during the loop
            // (FinishCompactionOutputFile -> RecordDroppedKeys(range_del_out_stats) per output file).
            CompactionIterationStats rangeDelOutStats = Stats.IterStats;
            Stats.IterStats = iter.Stats;
            Stats.IterStats.NumRangeDelDropObsolete += rangeDelOutStats.NumRangeDelDropObsolete;
            Stats.IterStats.NumRecordDropObsolete += rangeDelOutStats.NumRecordDropObsolete;
            Stats.NumInputRecords = iter.Stats.NumInputRecords;
            // SubcompactionState::CloseCompactionFiles: the output level's outputs, then the proximal level's.
            for (int g = 0; g < 2; g++)
            {
                OutputGroup? group = g == 0 ? _lastLevelOutputs : _proximalOutputs;
                if (group is null) continue;
                _out = group;
                if (_out.Builder is null && _outputTombstones is not null && !(_c.BottommostLevel && AllTombstonesDroppable()))
                {
                    // Only range tombstones: they still need an output file.
                    OpenOutput();
                }
                else if (_out.Builder is null && _outputTombstones is not null && _out.FirstOutput)
                {
                    // CompactionOutputs::CloseOutput opens a file for a subcompaction with range tombstones only, and
                    // AddRangeDels counts the ones it drops; no file is needed here, but the drops are counted. Upstream
                    // then finds the file empty and reports its creation as "(nil)", Aborted("Empty SST file not kept").
                    CountDroppedRangeDelsWithoutOutput();
                    _db.NotifyOnEmptyTableFile(_cfd, JobId, 0, TableFileCreationReason.Compaction); // compaction_job.cc:2428-2445: a default FileDescriptor
                }
                if (_out.Builder is not null) await FinishOutputAsync(ReadOnlySpan<byte>.Empty, synchronous).ConfigureAwait(false);
            }
            if (BlobBuilder is not null)
            {
                BlobBuilder.Finish();
                BlobFileAdditions.AddRange(BlobBuilder.Additions);
                // bytes_written_blob is part of the compaction's write volume (write amplification).
                foreach (BlobFileAddition a in BlobBuilder.Additions)
                {
                    Stats.BytesWritten += a.TotalBlobBytes + Blob.BlobLogFormat.HeaderSize + Blob.BlobLogFormat.FooterSize;
                }
            }
            if (_blobGarbageMeter is not null) AddBlobGarbage(_blobGarbageMeter);
            VerifyOutputFiles(_lastLevelOutputs);
            if (_proximalOutputs is not null) VerifyOutputFiles(_proximalOutputs);
        }
        catch (Exception e)
        {
            // SubcompactionState::CloseCompactionFiles -> FinishCompactionOutputFile(input_status): the output that was
            // open when the input failed is reported (EVENT_LOG and OnTableFileCreated) with that status.
            NotifyOutputNotKept(_lastLevelOutputs, e);
            if (_proximalOutputs is not null) NotifyOutputNotKept(_proximalOutputs, e);
            throw;
        }
        finally
        {
            iter.Dispose();
            merge?.Dispose();
            _blob?.Dispose();
            BlobBuilder?.Abandon();
            input.Dispose();
            _lastLevelOutputs.Release();
            _proximalOutputs?.Release();
            Stats.Elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(start);
            if (Environment.CurrentManagedThreadId == cpuThread)
            {
                // FinalizeSubcompactionJobStats / UpdateSubcompactionJobStatsIncrementally: cpu_micros of the
                // subcompaction and COMPACTION_CPU_TOTAL_TIME.
                ulong cpuNow = Env.ThreadCpuClock.CpuMicros();
                if (cpuNow > startCpuMicros)
                {
                    Stats.CpuMicros = cpuNow - startCpuMicros;
                    _db.Stats?.RecordTick(Ticker.CompactionCpuTotalTime, Stats.CpuMicros);
                }
            }
        }
    }

    /// <summary>
    /// Port of CompactionJob::VerifyOutputFiles (compaction_job.cc) for the outputs of this subcompaction, see
    /// <see cref="VerifyOutputFile"/>. The compaction worker verifies nothing (CompactionServiceCompactionJob::Run has
    /// no VerifyOutputFiles): the primary opens and verifies the worker's outputs once they are in the DB, with the
    /// key/value hash the worker reports (paranoid_hash).
    /// </summary>
    private void VerifyOutputFiles(OutputGroup group)
    {
        if (OutputDirectory is not null) return;
        if (group.Outputs.Count > 0) TestHooks.Invoke("CompactionJob::VerifyOutputFiles:Start");
        VerifyOutputFlags flags = _verifyOutputFlags;
        bool shouldVerify = (flags & VerifyOutputFlags.EnableForLocalCompaction) != 0;
        for (int i = 0; i < group.Outputs.Count; i++)
        {
            FileMetaData output = group.Outputs[i];
            // The level the file is about to be installed on (the reader's per-level read statistics).
            if (output.LevelHint < 0) output.LevelHint = ReferenceEquals(group, _proximalOutputs) ? _c.ProximalLevel : _c.OutputLevel;
            VerifyOutputFile(_db, _cfd, output, group.OutputHashes[i], shouldVerify ? flags : VerifyOutputFlags.None);
        }
    }

    /// <summary>verify_output_flags with paranoid_file_checks folded in ("For backward compatibility").</summary>
    internal static VerifyOutputFlags EffectiveVerifyOutputFlags(ColumnFamilyOptions o)
    {
        VerifyOutputFlags flags = o.VerifyOutputFlags;
        if (o.ParanoidFileChecks) flags |= VerifyOutputFlags.Iteration | VerifyOutputFlags.EnableForLocalCompaction | VerifyOutputFlags.EnableForRemoteCompaction;
        return flags;
    }

    /// <summary>
    /// The per-file body of CompactionJob::VerifyOutputFiles (verify_table). "Verify that the table is usable": the
    /// output is opened through the table cache on the compaction thread whatever the flags, so an output that does not
    /// open fails the compaction and the open's reads (footer, metaindex, properties, index) count in the job's
    /// IOSTATS(bytes_read), i.e. COMPACT_READ_BYTES. With <paramref name="flags"/> (None when verification is not
    /// enabled for this kind of compaction) the file is read back: kVerifyIteration compares the key/value hash with
    /// <paramref name="expectedHash"/> (computed while writing; the worker's paranoid_hash for a remote compaction) and
    /// re-checks the key order, kVerifyBlockChecksum reads every data block with checksum verification (the meta blocks
    /// were verified when the reader opened the file), kVerifyFileChecksum recomputes the file checksum. Mismatches
    /// are Corruption. Cold path: once per output file.
    /// </summary>
    internal static void VerifyOutputFile(DbImpl db, ColumnFamilyData cfd, FileMetaData meta, ulong expectedHash, VerifyOutputFlags flags)
    {
        bool verifyIteration = (flags & VerifyOutputFlags.Iteration) != 0;
        bool verifyBlockChecksum = (flags & VerifyOutputFlags.BlockChecksum) != 0;
        bool verifyFileChecksum = (flags & VerifyOutputFlags.FileChecksum) != 0 && db.Options.FileChecksumGenFactory is not null;
        using (TableReaderLease lease = cfd.TableCache.GetReader(meta))
        {
            // verify_table always creates the iterator (table_cache->NewIterator), read back or not: with the index in
            // the block cache unpinned that is one index lookup.
            using InternalIterator it = lease.Reader.NewInternalIterator(TableReadFlags.DontFillCache, null, null);
            if (verifyIteration || verifyBlockChecksum)
            {
                ulong hash = 0;
                var prev = new PooledBufferWriter(64);
                try
                {
                    for (it.SeekToFirst(); it.Valid; it.Next())
                    {
                        ReadOnlySpan<byte> k = it.Key;
                        // OutputValidator::Add
                        if (k.Length < DbFormat.InternalKeyFooterSize) ThrowHelper.Corruption("Compaction tries to write a key without internal bytes.");
                        if (prev.WrittenCount > 0 && cfd.Icmp.Compare(k, prev.WrittenSpan) < 0) ThrowOutOfOrder();
                        prev.Clear();
                        prev.Write(k);
                        if (verifyIteration) hash = Hash.NPHash64(it.Value, Hash.NPHash64(k, hash));
                    }
                }
                finally
                {
                    prev.Dispose();
                }
                if (verifyIteration && hash != expectedHash)
                {
                    ThrowHelper.Corruption("Key-value checksum of compaction output doesn't match what was computed when written");
                }
            }
        }
        if (verifyFileChecksum && meta.FileChecksumFuncName != FileMetaData.UnknownFileChecksumFuncName)
        {
            string path = FileNames.TableFileName(db.DbPaths, meta.FileNumber, meta.PathId);
            (byte[] checksum, _) = FileChecksumHelper.GenerateOneFileChecksum(db.FileSystem, path, db.Options.FileChecksumGenFactory!,
                meta.FileChecksumFuncName, null);
            if (!checksum.AsSpan().SequenceEqual(meta.FileChecksum))
            {
                ThrowHelper.Corruption("File checksum mismatch for compaction output file " + path);
            }
        }
    }

    /// <summary>
    /// Port of CompactionJob::PrepareTimes (single subcompaction): with preserve_internal_time_seconds /
    /// preclude_last_level_data_seconds the seqno-to-time mappings of the inputs (table property rocksdb.seqno.time.map)
    /// are merged and give the cutoffs: sequence numbers above <see cref="_preserveSeqnoAfter"/> keep their value at the
    /// bottommost level, and entries above <see cref="_proximalAfterSeqno"/> (also any visible to a snapshot when
    /// precluding) are placed on the proximal level.
    /// </summary>
    private void PrepareTimes()
    {
        if (_timesPrepared) return; // already done for the compaction_started event (OnTimesPrepared)
        ulong preserveTimeMinSeqno = DbFormat.MaxSequenceNumber;
        ulong precludeLastLevelMinSeqno = DbFormat.MaxSequenceNumber;
        ColumnFamilyOptions o = _c.Options;
        ulong preserveTimeDuration = new MinAndMaxPreserveSeconds(o).MaxPreserveSeconds;
        if (preserveTimeDuration > 0)
        {
            var mapping = new SeqnoToTimeMapping();
            // Setup seqno_to_time_mapping_ with relevant time range.
            mapping.SetMaxTimeSpan(preserveTimeDuration);
            for (int which = 0; which < _c.NumInputLevels; which++)
            {
                foreach (FileMetaData f in _c.Inputs(which).Files)
                {
                    try
                    {
                        using TableReaderLease lease = _cfd.TableCache.GetReader(f);
                        string? error = mapping.DecodeFrom(lease.Reader.Properties.SequenceNumberTimeMapping);
                        if (error is not null) _db.LogWarn("Problem reading or processing seqno-to-time mapping: Corruption: " + error);
                    }
                    catch (RocksDbException e)
                    {
                        _db.LogWarn("Problem reading or processing seqno-to-time mapping: " + e.Message);
                    }
                }
            }
            ulong now = (ulong)DateTimeOffset.UtcNow.ToUnixTimeSeconds();
            mapping.Enforce(now);
            mapping.GetCurrentTieringCutoffSeqnos(now, o.PreserveInternalTimeSeconds, o.PrecludeLastLevelDataSeconds,
                ref preserveTimeMinSeqno, ref precludeLastLevelMinSeqno);
            // For accuracy of the GetProximalSeqnoBeforeTime queries above, we only limit the capacity after them.
            mapping.SetCapacity(SeqnoToTimeMapping.MaxSeqnoToTimeEntries);
            _seqnoToTimeMapping = mapping;
        }
        if (preserveTimeDuration > 0 && TestPrecludeLastLevelMinSeqno is { } forced) precludeLastLevelMinSeqno = forced(precludeLastLevelMinSeqno);
        // Restore the invariant preserve_time_min_seqno <= preclude_last_level_min_seqno (test override).
        preserveTimeMinSeqno = Math.Min(precludeLastLevelMinSeqno, preserveTimeMinSeqno);
        // CompactionJob::Prepare: a bottommost-file compaction exists only because the marker
        // (ComputeBottommostFilesMarkedForCompaction) decided the file's largest seqno could be zeroed. The marker reads
        // the DB-wide mapping, the value above only the input files' persisted mappings (sparse or empty for a file
        // written before preserve / preclude was enabled): honor the version's boundary so the marked file makes progress
        // instead of being re-marked forever. A remote worker gets the boundary from the primary.
        ulong floor = PreserveTimeMinSeqnoFloor;
        if (_c.Reason == CompactionReason.BottommostFiles) floor = _c.InputStorage.PreserveTimeMinSeqno;
        preserveTimeMinSeqno = Math.Max(preserveTimeMinSeqno, floor);
        // Preserve sequence numbers for preserved write times and snapshots, though the specific sequence number of the
        // earliest snapshot can be zeroed.
        _preserveSeqnoAfter = Math.Min(Math.Max(preserveTimeMinSeqno, 1UL) - 1, _earliestSnapshot);
        // If using preclude feature, also preclude snapshots from last level, just because they are heuristically more
        // likely to be accessed than non-snapshot data.
        if (precludeLastLevelMinSeqno < DbFormat.MaxSequenceNumber && _earliestSnapshot < precludeLastLevelMinSeqno)
        {
            precludeLastLevelMinSeqno = _earliestSnapshot;
        }
        // Combine what we would like to preclude from last level with what we can safely support without moving data
        // back up the LSM tree (entries already in the last level outside the proximal output range stay there).
        _proximalAfterSeqno = _c.SupportsPerKeyPlacement
            ? Math.Max(precludeLastLevelMinSeqno, _c.KeepInLastLevelThroughSeqno)
            : DbFormat.MaxSequenceNumber;
    }

    /// <summary>Test hook (sync point CompactionJob::PrepareTimes():preclude_last_level_min_seqno): overrides the cutoff.</summary>
    internal static Func<ulong, ulong>? TestPrecludeLastLevelMinSeqno;

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private void AddToOutput(CompactionIterator iter)
    {
        ReadOnlySpan<byte> key = iter.Key;
        if (_out.Builder is null)
        {
            OpenOutput();
            if (_out.Partitioner is not null) PrepareNewOutputForFirstKey(DbFormat.ExtractUserKey(key));
        }
        ReadOnlySpan<byte> value = iter.Value;
        // OutputValidator::CanAdd (db/output_validator.cc): one comparison with the previous key of this output file,
        // which the output keeps as its largest key anyway.
        if (key.Length < DbFormat.InternalKeyFooterSize) ThrowHelper.Corruption("Compaction tries to write a key without internal bytes.");
        if (_out.HasPointKey && _icmp.Compare(key, _out.LargestKey.WrittenSpan) < 0) ThrowOutOfOrder();
        _out.Builder!.Add(key, value);
        if (_enableOutputHash)
        {
            // OutputValidator::AddValidated: a rolling 64-bit hash of the keys and values.
            _out.OutputHash = Hash.NPHash64(value, Hash.NPHash64(key, _out.OutputHash));
        }
        if (_out.Partitioner is not null && !_out.PartitionerPrefixValid)
        {
            _out.LastKeyForPartitioner!.Clear();
            _out.LastKeyForPartitioner.Write(DbFormat.ExtractUserKey(key));
        }
        Stats.NumOutputRecords++;
        UpdateBoundaries(key, iter.Sequence);
        if (iter.Type == EntryType.ValuePreferredSeqno && value.Length >= 8)
        {
            // CompactionOutputs::AddToOutput: the mapping written with the output must cover the preferred seqnos.
            _out.SmallestPreferredSeqno = Math.Min(_out.SmallestPreferredSeqno, Coding.DecodeFixed64(value[^8..]));
        }
        if (iter.Type == EntryType.BlobIndex)
        {
            FlushJob.UpdateOldestBlobFileNumber(_out.Meta!, value);
            _blobGarbageMeter?.ProcessOutFlow(key, value);
        }
        else if (iter.Type == EntryType.WideColumnEntity)
        {
            // FileMetaData::UpdateBoundaries / BlobGarbageMeter::ProcessEntityBlobReferences: blob-backed entity columns.
            FlushJob.UpdateOldestBlobFileNumberForEntity(_out.Meta!, value);
            _blobGarbageMeter?.ProcessOutFlow(key, value);
        }
    }

    private bool AllTombstonesDroppable()
    {
        FragmentedRangeTombstoneList t = _outputTombstones!;
        for (int i = 0; i < t.Count; i++)
        {
            ReadOnlySpan<ulong> seqs = t.GetSequences(i);
            for (int k = 0; k < seqs.Length; k++)
            {
                if (!TombstoneConsiderDrop(t, i, k)) return false;
            }
        }
        return true;
    }

    /// <summary>
    /// The statistics of AddRangeDels for an output group that gets no file because every tombstone is dropped at the
    /// bottommost level (<see cref="AllTombstonesDroppable"/>): each tombstone AddRangeDels would visit for the
    /// subcompaction's only (never opened) output counts in num_range_del_drop_obsolete and num_record_drop_obsolete.
    /// </summary>
    private void CountDroppedRangeDelsWithoutOutput()
    {
        FragmentedRangeTombstoneList t = _outputTombstones!;
        int tsSize = t.TimestampSize;
        byte[]? lowerBound = _subStart is null ? null : BoundaryKey(_subStart, EntryType.RangeDeletion);
        byte[]? upperBound = _subEnd is null ? null : BoundaryKey(_subEnd, EntryType.RangeDeletion);
        if (lowerBound is not null && upperBound is not null && _icmp.Compare(lowerBound, upperBound) > 0) return;
        for (int i = 0; i < t.Count; i++)
        {
            ReadOnlySpan<byte> fStart = t.GetStart(i);
            if (lowerBound is not null && _icmp.Compare(lowerBound, t.GetEnd(i), DbFormat.MaxSequenceNumber, EntryType.RangeDeletion) >= 0) continue;
            ulong prevKeptStripe = ulong.MaxValue;
            ReadOnlySpan<ulong> seqs = t.GetSequences(i);
            for (int k = 0; k < seqs.Length; k++)
            {
                ulong seq = seqs[k];
                if (tsSize == 0)
                {
                    ulong stripe = StripeOf(seq);
                    if (stripe == prevKeptStripe) continue;
                    prevKeptStripe = stripe;
                }
                if (_proximalOutputs is not null)
                {
                    ulong split = _proximalAfterSeqno < DbFormat.MaxSequenceNumber ? _proximalAfterSeqno + 1 : _proximalAfterSeqno;
                    if (_out.IsProximalLevel ? seq < split : seq >= split) continue;
                }
                if (tsSize == 0 && upperBound is not null && _icmp.Compare(upperBound, fStart, seq, EntryType.RangeDeletion) < 0) return;
                Stats.IterStats.NumRangeDelDropObsolete++;
                Stats.IterStats.NumRecordDropObsolete++;
            }
        }
    }

    /// <summary>
    /// consider_drop of AddRangeDels: the tombstone is visible to no snapshot and, with user-defined timestamps, its
    /// timestamp is below full_history_ts_low.
    /// </summary>
    private bool TombstoneConsiderDrop(FragmentedRangeTombstoneList t, int i, int k)
    {
        if (t.GetSequences(i)[k] > _earliestSnapshot) return false;
        if (t.TimestampSize == 0) return true;
        return _fullHistoryTsLow is not null && _cfd.UserComparator.CompareTimestamp(t.GetTimestamp(i, k), _fullHistoryTsLow) < 0;
    }

    // The subcompaction bounds as internal keys for MinInputFileOldestAncestorTime (empty = unbounded), built once.
    private byte[]? _subStartKey;
    private byte[]? _subEndKey;

    private void OpenOutput()
    {
        ulong fileNumber = _newFileNumber();
        CreatedFileNumbers.Add(fileNumber);
        _out.Path = OutputDirectory is { } outDir ? FileNames.MakeTableFileName(outDir, fileNumber) : FileNames.TableFileName(_db.DbPaths, fileNumber, _c.OutputPathId);
        ulong now = (ulong)DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        // CompactionJob::OpenCompactionOutputFile: the oldest ancestor time of the input files overlapping this
        // subcompaction (bounds SetMinPossibleForUserKey(start / end)), else the current time.
        _subStartKey ??= _subStart is null ? [] : BoundaryKey(_subStart, DbFormat.ValueTypeForSeek);
        _subEndKey ??= _subEnd is null ? [] : BoundaryKey(_subEnd, DbFormat.ValueTypeForSeek);
        ulong oldestAncestor = _c.MinInputFileOldestAncestorTime(_subStartKey, _subEndKey, _cfd.TableCache);
        if (oldestAncestor == ulong.MaxValue) oldestAncestor = now;
        ulong newestKeyTime = _c.MaxInputFileNewestKeyTime();
        VersionStorageInfo vs = _c.InputStorage;
        bool bottommostCompression = _c.OutputLevel >= vs.NumNonEmptyLevels - 1;
        TableBuilderOptions tbo = TableFactory.CreateBuilderOptions(_cfd.Options,
            new TableFileLevel(_c.OutputLevel, Math.Max(1, vs.BaseLevel), IsFlush: false, IsBottommost: bottommostCompression)) with
        {
            ColumnFamilyId = _cfd.Id,
            Statistics = _db.Stats,
            IsBottommost = _c.BottommostLevel,
            ColumnFamilyName = _cfd.Name,
            FileNumber = fileNumber,
            DbId = _db.Identity.DbId,
            DbSessionId = _db.Identity.SessionId,
            DbHostId = _db.Identity.HostId,
            CreationTime = oldestAncestor,
            TargetFileSize = _c.MaxOutputFileSize,
            NewestKeyTime = newestKeyTime,
            // proximal_after_seqno_ /*last_level_inclusive_max_seqno_threshold*/ (CompactionJob::OpenCompactionOutputFile).
            LastLevelInclusiveMaxSeqnoThreshold = _proximalAfterSeqno,
        };
        if (!_c.EnableCompression)
        {
            // GetCompressionType / GetCompressionOptions with enable_compression = false.
            tbo = tbo with { CompressionType = Compression.CompressionType.None, CompressionOptions = _cfd.Options.CompressionOpts };
        }
        else if (tbo.CompressionType != _c.OutputCompression)
        {
            // The builder uses Compaction::output_compression(): the picker's choice (CompactFiles'
            // CompactionOptions::compression, FIFO's plain `compression`), not the level's default.
            tbo = tbo with { CompressionType = _c.OutputCompression };
        }
        _out.Meta = new FileMetaData
        {
            FileNumber = fileNumber,
            PathId = _c.OutputPathId,
            EpochNumber = _c.MinInputFileEpochNumber(),
            OldestAncestorTime = oldestAncestor,
            NewestKeyTime = newestKeyTime,
            FileCreationTime = now,
            // OpenCompactionOutputFile: the DB starts holding the output when it is created, not when the compaction
            // finishes.
            DbOwnershipStartTime = now,
            DataFileProvenance = DataFileProvenance.ForOrigin(DataFileOrigin.Compaction),
            Temperature = _c.GetOutputTemperature(_out.IsProximalLevel),
            // user_defined_timestamps_persisted (persist_user_defined_timestamps): the outputs strip timestamps too.
            UserDefinedTimestampsPersisted = !_cfd.TimestampsInMemtableOnly,
        };
        // Compaction outputs (of every subcompaction and of the proximal level) are charged to the DB's rate limiter at IO_LOW.
        WritableFileOptions fileOptions = _db.TableFileWriteOptions(IoPriority.Low);
        // OpenCompactionOutputFile: writable_file->SetPreallocationBlockSize(compaction->OutputFilePreallocationSize()).
        if (_db.Options.AllowFallocate)
        {
            fileOptions = fileOptions.WithPreallocationBlockSize((long)Math.Min(_c.OutputFilePreallocationSize(), long.MaxValue));
        }
        // OpenCompactionOutputFile: "Fire events." NotifyTableFileCreationStarted before the file is created.
        _db.NotifyOnTableFileCreationStarted(_cfd, JobId, _out.Path, TableFileCreationReason.Compaction);
        try
        {
            _out.File = FileChecksumHelper.CreateWritable(_db.FileSystem, _out.Path, fileOptions);
        }
        catch (Exception e) when (e is IOException or RocksDbException)
        {
            // CompactionJob::OpenCompactionOutputFile: "fails at NewWritableFile": the creation event of the file that
            // could not be created (an empty FileDescriptor: file number 0) with the failure.
            _db.NotifyOnTableFileNotKept(_cfd, JobId, _out.Path, 0, TableFileCreationReason.Compaction, e);
            throw;
        }
        _out.Builder = TableBuilder.Create(_out.File, _cfd.Format, tbo);
        _out.HasPointKey = false;
        _out.LargestKey.Clear();
        _out.OutputHash = 0;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowOutOfOrder() => ThrowHelper.Corruption("Compaction sees out-of-order keys.");

    /// <summary>
    /// Port of CompactionOutputs::PrepareNewOutputForFirstKey: a new output file starts a fresh partition window; cache
    /// the partitioner's prefix for this file's first key when it can express its next boundary as one.
    /// </summary>
    private void PrepareNewOutputForFirstKey(ReadOnlySpan<byte> userKey)
    {
        int len = _out.Partitioner!.ShouldPartitionByPrefix(userKey);
        _out.PartitionerPrefixValid = len >= 0;
        if (_out.PartitionerPrefixValid)
        {
            if (len > userKey.Length) throw new InvalidOperationException("SstPartitioner.ShouldPartitionByPrefix returned a length beyond the key");
            if (_out.PartitionerPrefix.Length < len) _out.PartitionerPrefix = new byte[Math.Max(len, 16)];
            userKey[..len].CopyTo(_out.PartitionerPrefix);
            _out.PartitionerPrefixLength = len;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private void UpdateBoundaries(ReadOnlySpan<byte> key, ulong seq)
    {
        FileMetaData meta = _out.Meta!;
        if (!_out.HasPointKey)
        {
            if (meta.Smallest.Length == 0 || _icmp.Compare(key, meta.Smallest) < 0) meta.Smallest = key.ToArray();
            _out.HasPointKey = true;
        }
        _out.LargestKey.Clear();
        _out.LargestKey.Write(key);
        if (seq < meta.SmallestSeqno) meta.SmallestSeqno = seq;
        if (seq > meta.LargestSeqno) meta.LargestSeqno = seq;
    }

    /// <summary>
    /// Port of FinishCompactionOutputFile: adds the range tombstones overlapping this output, finishes and syncs the
    /// file and records its metadata. <paramref name="nextTableMinKey"/> is the first key of the next output (empty
    /// for the last output).
    /// </summary>
    /// <summary>The creation event of the output of <paramref name="group"/> that is still open when the job fails.</summary>
    private void NotifyOutputNotKept(OutputGroup group, Exception failure)
    {
        if (group.Builder is null || group.Path is null) return;
        _db.NotifyOnTableFileCreated(_cfd, JobId, group.Path, 0, TableFileCreationReason.Compaction, failure, null);
    }

    private ValueTask FinishOutputAsync(ReadOnlySpan<byte> nextTableMinKey, bool synchronous)
    {
        // Copy the (once per output file) cut key so it can cross the await.
        byte[] copy = nextTableMinKey.ToArray();
        return FinishOutputCoreAsync(copy, synchronous);
    }

    private async ValueTask FinishOutputCoreAsync(ReadOnlyMemory<byte> nextTableMinKey, bool synchronous)
    {
        FileMetaData meta = _out.Meta!;
        if (_out.HasPointKey) meta.Largest = _out.LargestKey.WrittenSpan.ToArray();
        if (_outputTombstones is not null) AddRangeDels(nextTableMinKey.Span);
        TableBuilder builder = _out.Builder!;
        IWritableFile file = _out.File!;
        _out.Builder = null;
        _out.File = null;
        bool keep = false;
        string outputPath = _out.Path!;
        try
        {
            if (builder.IsEmpty && meta.Smallest.Length == 0)
            {
                builder.Abandon();
            }
            else
            {
                // CompactionOutputs::Finish -> SetSeqnoTimeTableProperties: the part of the inputs' seqno-to-time mapping
                // relevant to this output.
                if (_seqnoToTimeMapping is not null)
                {
                    builder.Properties.SequenceNumberTimeMapping = FlushJob.RelevantSeqnoToTimeMapping(_seqnoToTimeMapping,
                        Math.Min(_out.SmallestPreferredSeqno, meta.SmallestSeqno), meta.LargestSeqno, 0);
                }
                if (synchronous) builder.Finish();
                else await builder.FinishAsync(_cancellation).ConfigureAwait(false);
                if (synchronous) file.Sync();
                else await file.SyncAsync(_cancellation).ConfigureAwait(false);
                meta.FileSize = builder.FileSize;
                meta.TailSize = builder.FileSize - builder.Properties.TailStartOffset;
                // CompactionJob::FinishCompactionOutputFile: outfile->GetFileChecksum() / GetFileChecksumFuncName().
                (meta.FileChecksum, meta.FileChecksumFuncName) = FileChecksumHelper.GetChecksum(file);
                // ExtractTimestampFromTableProperties (db/builder.cc).
                meta.MinTimestamp = builder.TimestampMin;
                meta.MaxTimestamp = builder.TimestampMax;
                // CompactionOutputs::Finish: meta->marked_for_compaction = builder_->NeedCompact().
                meta.MarkedForCompaction = builder.NeedCompact;
                // Entry stats as the version would load them from the table properties (no table read needed).
                meta.SetEntryStats(builder.Properties);
                // CompactionJob::FinishCompactionOutputFile: with accurate smallest and largest key, we can get a
                // slightly more accurate oldest ancestor time (more accurate in the MANIFEST than in the table property).
                if (meta.Smallest.Length > DbFormat.InternalKeyFooterSize && meta.Largest.Length > DbFormat.InternalKeyFooterSize)
                {
                    ulong refined = _c.MinInputFileOldestAncestorTime(meta.Smallest, meta.Largest, _cfd.TableCache);
                    if (refined != ulong.MaxValue) meta.OldestAncestorTime = refined;
                }
                Stats.NumOutputRangeDeletions += (long)builder.Properties.NumRangeDeletions;
                keep = true;
            }
        }
        catch (Exception e)
        {
            // FinishCompactionOutputFile: LogAndNotifyTableFileCreationFinished with the failure.
            _db.NotifyOnTableFileCreated(_cfd, JobId, outputPath, 0, TableFileCreationReason.Compaction, e, null);
            throw;
        }
        finally
        {
            builder.Dispose();
            if (synchronous) file.Dispose();
            else await file.DisposeAsync().ConfigureAwait(false);
            if (!keep)
            {
                try { _db.FileSystem.DeleteFile(_out.Path!); }
                catch (IOException) { }
                catch (RocksDbException) { }
            }
        }
        _out.FirstOutput = false;
        if (!keep)
        {
            // FinishCompactionOutputFile: "If there is nothing to output, no necessary to generate a sst file"; the
            // creation event names "(nil)" with Status::Aborted("Empty SST file not kept").
            _db.NotifyOnEmptyTableFile(_cfd, JobId, 0, TableFileCreationReason.Compaction); // compaction_job.cc:2428-2445: a default FileDescriptor
            return;
        }
        if (_out.IsProximalLevel) Stats.NumProximalOutputFiles++;
        DbIdentity id = _db.Identity;
        if (id.DbId.Length > 0 && id.SessionId.Length > 0)
        {
            OffsetableCacheKey.GetSstInternalUniqueId(id.DbId, id.SessionId, meta.FileNumber, out ulong id0, out ulong id1);
            meta.UniqueId = new UniqueId64x2(id0, id1);
        }
        _out.Outputs.Add(meta);
        _out.OutputHashes.Add(_out.OutputHash);
        Stats.NumOutputFiles++;
        Stats.BytesWritten += meta.FileSize;
        // FinishCompactionOutputFile: LogAndNotifyTableFileCreationFinished with the builder's table properties
        // (outputs.UpdateTableProperties()), once the file is closed and before the subcompaction completes.
        _db.NotifyOnTableFileCreated(_cfd, JobId, outputPath, meta.FileSize, TableFileCreationReason.Compaction, null, builder.Properties);
        // FinishCompactionOutputFile: "Report new file to SstFileManagerImpl" and, once the tracked files reach the limit,
        // fail the compaction with SpaceLimit("Max allowed space was reached") - before anything is installed, so the
        // outputs are discarded and the inputs stay (the limit used to be checked only after the install).
        if (OutputDirectory is null && meta.PathId == 0 && _db.Options.SstFileManager is { } sfm)
        {
            sfm.OnAddFile(outputPath, meta.FileSize);
            if (sfm.IsMaxAllowedSpaceReached) throw RocksDbException.SpaceLimit("Max allowed space was reached");
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // range tombstones (CompactionOutputs::AddRangeDels)

    /// <summary>
    /// A subcompaction boundary as an internal key: boundary@kMaxSequenceNumber,<paramref name="type"/>, with the
    /// timestamp of a user-defined-timestamp boundary replaced by the maximum timestamp (UpdateInternalKey with
    /// boundaries.ts_slice in InitializeReadOptionsAndBoundaries): it sorts before every version of the user key.
    /// </summary>
    private byte[] BoundaryKey(byte[] userKey, EntryType type)
    {
        byte[] k = MakeInternalKey(userKey, DbFormat.MaxSequenceNumber, type);
        int ts = _cfd.TimestampSize;
        if (ts != 0 && userKey.Length >= ts) k.AsSpan(userKey.Length - ts, ts).Fill(0xff);
        return k;
    }

    private static byte[] MakeInternalKey(ReadOnlySpan<byte> userKey, ulong seq, EntryType type)
    {
        var k = new byte[userKey.Length + DbFormat.InternalKeyFooterSize];
        DbFormat.AppendInternalKey(k, userKey, seq, type);
        return k;
    }

    private void AddRangeDels(ReadOnlySpan<byte> nextTableMinKey)
    {
        FragmentedRangeTombstoneList tombstones = _outputTombstones!;
        FileMetaData meta = _out.Meta!;
        TableBuilder builder = _out.Builder!;
        bool bottommost = _c.BottommostLevel;

        // Lower bound: none for the first output; otherwise the previous output's upper bound or this file's smallest.
        // The first file of a subcompaction starting at a boundary: a range tombstone spanning the boundary must be
        // covered on both sides, so the earlier subcompaction's last file extends to boundary@kMaxSequenceNumber and
        // this one starts at the boundary user key with any version.
        byte[]? lowerBound = _out.FirstOutput
            ? (_subStart is null ? null : BoundaryKey(_subStart, EntryType.RangeDeletion))
            : meta.Smallest.Length == 0 ? null : meta.Smallest;
        byte[]? upperBound;
        if (nextTableMinKey.Length == 0)
        {
            // Last file of the subcompaction.
            upperBound = _subEnd is null ? null : BoundaryKey(_subEnd, EntryType.RangeDeletion);
        }
        else
        {
            // There is another file coming whose coverage will begin at next_table_min_key. The current file needs to
            // extend range tombstone coverage through its own keys and through user keys preceding next_table_min_key's.
            ReadOnlySpan<byte> nextUser = DbFormat.ExtractUserKey(nextTableMinKey);
            if (meta.Largest.Length > 0 && _cfd.UserComparator.EqualWithoutTimestamp(DbFormat.ExtractUserKey(meta.Largest), nextUser)) upperBound = meta.Largest;
            else
            {
                // SetMaxSeqAndTs: next user key with the maximum timestamp, kMaxSequenceNumber, kTypeRangeDeletion.
                upperBound = MakeInternalKey(nextUser, DbFormat.MaxSequenceNumber, EntryType.RangeDeletion);
                int ts = _cfd.TimestampSize;
                if (ts != 0) upperBound.AsSpan(nextUser.Length - ts, ts).Fill(0xff);
            }
        }
        if (lowerBound is not null && upperBound is not null && _icmp.Compare(lowerBound, upperBound) > 0) return;
        int tsSize = tombstones.TimestampSize;
        ReadOnlySpan<byte> lowerUser = lowerBound is null ? default : DbFormat.ExtractUserKey(lowerBound);

        // Keys are encoded into scratch buffers; the file boundaries are tracked there too and copied into meta once at
        // the end (only when a tombstone extends them).
        PooledBufferWriter startUserBuf = ObjectPools.RentWriter();
        var tStartBuf = new PooledBufferWriter(64);
        var endBuf = new PooledBufferWriter(64);
        var fragKey = new PooledBufferWriter(64);
        var fragEnd = new PooledBufferWriter(tsSize != 0 ? 64 : 0);
        var smallest = new PooledBufferWriter(64);
        var largest = new PooledBufferWriter(64);
        try
        {
            smallest.Write(meta.Smallest);
            largest.Write(meta.Largest);
            bool smallestChanged = false, largestChanged = false;
            for (int i = 0; i < tombstones.Count; i++)
            {
                ReadOnlySpan<byte> fStart = tombstones.GetStart(i);
                ReadOnlySpan<byte> fEnd = tombstones.GetEnd(i);
                // tombstone_end = end_user_key@kMaxSequenceNumber,kTypeRangeDeletion
                if (lowerBound is not null && _icmp.Compare(lowerBound, fEnd, DbFormat.MaxSequenceNumber, EntryType.RangeDeletion) >= 0) continue;
                endBuf.Clear();
                FlushJob.AppendInternalKey(endBuf, fEnd, default, DbFormat.MaxSequenceNumber);
                ReadOnlySpan<byte> tEnd = upperBound is not null && _icmp.Compare(upperBound, endBuf.WrittenSpan) < 0 ? upperBound : endBuf.WrittenSpan;
                ulong prevKeptStripe = ulong.MaxValue;
                bool stop = false;
                bool compensated = false;
                ReadOnlySpan<ulong> seqs = tombstones.GetSequences(i);
                for (int k = 0; k < seqs.Length; k++)
                {
                    ulong seq = seqs[k];
                    // Only the newest tombstone of each snapshot stripe matters (CompactionRangeDelAggregator). With
                    // user-defined timestamps every tombstone is kept (FragmentTombstones drops none for compaction).
                    if (tsSize == 0)
                    {
                        ulong stripe = StripeOf(seq);
                        if (stripe == prevKeptStripe) continue;
                        prevKeptStripe = stripe;
                    }
                    // Filter out by seqno for per-key placement (keep_seqno_range): range tombstones are split at the next
                    // seqno after proximal_after_seqno_, like the point entries.
                    if (_proximalOutputs is not null)
                    {
                        ulong split = _proximalAfterSeqno < DbFormat.MaxSequenceNumber ? _proximalAfterSeqno + 1 : _proximalAfterSeqno;
                        if (_out.IsProximalLevel ? seq < split : seq >= split) continue;
                    }
                    ReadOnlySpan<byte> ts = tsSize == 0 ? default : tombstones.GetTimestamp(i, k);

                    // TruncatedRangeDelMergingIter::Valid (AfterEndKey): a tombstone starting after the upper bound does not
                    // belong to this output, so it is not counted as dropped for it either.
                    if (tsSize == 0 && upperBound is not null && _icmp.Compare(upperBound, fStart, seq, EntryType.RangeDeletion) < 0)
                    {
                        stop = true;
                        break;
                    }
                    bool considerDrop = TombstoneConsiderDrop(tombstones, i, k);
                    if (considerDrop && bottommost)
                    {
                        Stats.IterStats.NumRangeDelDropObsolete++;
                        Stats.IterStats.NumRecordDropObsolete++;
                        continue;
                    }
                    // tombstone_start (user key raised to the lower bound's) / truncated to [lower, upper]. With timestamps
                    // the start key carries the tombstone's timestamp, also when raised (the timestamp goes with the seqno).
                    ReadOnlySpan<byte> startUser = fStart;
                    if (tsSize != 0)
                    {
                        startUserBuf.Clear();
                        startUserBuf.Write(fStart[..^tsSize]);
                        startUserBuf.Write(ts);
                        startUser = startUserBuf.WrittenSpan;
                    }
                    if (lowerBound is not null && _cfd.UserComparator.CompareWithoutTimestamp(startUser, lowerUser) < 0)
                    {
                        startUser = lowerUser;
                        if (tsSize != 0)
                        {
                            startUserBuf.Clear();
                            startUserBuf.Write(lowerUser[..^tsSize]);
                            startUserBuf.Write(ts);
                            startUser = startUserBuf.WrittenSpan;
                        }
                    }
                    if (upperBound is not null && _icmp.Compare(upperBound, startUser, seq, EntryType.RangeDeletion) < 0)
                    {
                        stop = true;
                        break;
                    }
                    tStartBuf.Clear();
                    FlushJob.AppendInternalKey(tStartBuf, startUser, default, seq);
                    ReadOnlySpan<byte> tStart = tStartBuf.WrittenSpan;
                    if (lowerBound is not null && _icmp.Compare(tStart, lowerBound) < 0) tStart = lowerBound;
                    if (considerDrop && _c.KeyRangeNotExistsBeyondOutputLevel(DbFormat.ExtractUserKey(tStart), DbFormat.ExtractUserKey(tEnd), _out.RangeDelLevelPtrs))
                    {
                        Stats.IterStats.NumRangeDelDropObsolete++;
                        Stats.IterStats.NumRecordDropObsolete++;
                        continue;
                    }
                    // The file stores the untruncated fragment; its boundaries do the truncation on read.
                    fragKey.Clear();
                    if (tsSize == 0)
                    {
                        FlushJob.AppendInternalKey(fragKey, fStart, default, seq);
                        builder.Add(fragKey.WrittenSpan, fEnd);
                    }
                    else
                    {
                        FlushJob.AppendInternalKey(fragKey, fStart[..^tsSize], ts, seq);
                        fragEnd.Clear();
                        fragEnd.Write(fEnd[..^tsSize]);
                        fragEnd.Write(ts);
                        builder.Add(fragKey.WrittenSpan, fragEnd.WrittenSpan);
                    }
                    // The first tombstone written for each start user key compensates the file by the approximate size of
                    // the data it covers below the output level (error margin 0.1), unless the truncated range is empty.
                    if (!bottommost && (!compensated || (tsSize == 0 && fStart.Length == 0)))
                    {
                        compensated = true;
                        if (_cfd.UserComparator.CompareWithoutTimestamp(DbFormat.ExtractUserKey(tStart), DbFormat.ExtractUserKey(tEnd)) < 0)
                        {
                            meta.CompensatedRangeDeletionSize += DbImpl.ApproximateSize(_cfd, _c.InputStorage, tStart, tEnd, _c.OutputLevel + 1, 0.1);
                        }
                    }
                    // FileMetaData::UpdateBoundariesForRange
                    if (smallest.WrittenCount == 0 || _icmp.Compare(tStart, smallest.WrittenSpan) < 0)
                    {
                        smallest.Clear();
                        smallest.Write(tStart);
                        smallestChanged = true;
                    }
                    if (largest.WrittenCount == 0 || _icmp.Compare(largest.WrittenSpan, tEnd) < 0)
                    {
                        largest.Clear();
                        largest.Write(tEnd);
                        largestChanged = true;
                    }
                    if (seq < meta.SmallestSeqno) meta.SmallestSeqno = seq;
                    if (seq > meta.LargestSeqno) meta.LargestSeqno = seq;
                }
                if (stop) break;
            }
            if (smallestChanged) meta.Smallest = smallest.WrittenSpan.ToArray();
            if (largestChanged) meta.Largest = largest.WrittenSpan.ToArray();
        }
        finally
        {
            ObjectPools.ReturnWriter(startUserBuf);
            tStartBuf.Dispose();
            endBuf.Dispose();
            fragKey.Dispose();
            fragEnd.Dispose();
            smallest.Dispose();
            largest.Dispose();
        }
    }

    private ulong StripeOf(ulong seq)
    {
        ulong[] s = _snapshots;
        int lo = 0, hi = s.Length;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (s[mid] < seq) lo = mid + 1;
            else hi = mid;
        }
        return (ulong)lo;
    }

    // ---------------------------------------------------------------------------------------------------------
    // file cutting (CompactionOutputs::ShouldStopBefore)

    /// <summary>Port of UpdateGrandparentBoundaryInfo.</summary>
    private int UpdateGrandparentBoundaryInfo(ReadOnlySpan<byte> internalKey)
    {
        int switched = 0;
        List<FileMetaData> grandparents = _c.Grandparents;
        if (grandparents.Count == 0) return 0;
        // Move the grandparent_index_ to the file containing the current user_key. If there are multiple files
        // containing the same user_key, make sure the index points to the last file containing the key.
        while (_out.GrandparentIndex < grandparents.Count)
        {
            if (_out.BeingGrandparentGap)
            {
                if (VersionStorageInfo.SstableKeyCompare(_icmp, internalKey, grandparents[_out.GrandparentIndex].Smallest) < 0) break;
                if (_out.SeenKey)
                {
                    switched++;
                    _out.GrandparentOverlappedBytes += grandparents[_out.GrandparentIndex].FileSize;
                    _out.GrandparentBoundarySwitchedNum++;
                }
                _out.BeingGrandparentGap = false;
            }
            else
            {
                int cmp = VersionStorageInfo.SstableKeyCompare(_icmp, internalKey, grandparents[_out.GrandparentIndex].Largest);
                if (cmp < 0 || (cmp == 0 && (_out.GrandparentIndex == grandparents.Count - 1
                                             || VersionStorageInfo.SstableKeyCompare(_icmp, internalKey, grandparents[_out.GrandparentIndex + 1].Smallest) < 0)))
                {
                    break;
                }
                if (_out.SeenKey)
                {
                    switched++;
                    _out.GrandparentBoundarySwitchedNum++;
                }
                _out.BeingGrandparentGap = true;
                _out.GrandparentIndex++;
            }
        }
        // If the first key is in the middle of a grandparent file, adding it to the overlap.
        if (!_out.SeenKey && !_out.BeingGrandparentGap) _out.GrandparentOverlappedBytes = GetCurrentKeyGrandparentOverlappedBytes(internalKey);
        _out.SeenKey = true;
        return switched;
    }

    /// <summary>Port of GetCurrentKeyGrandparentOverlappedBytes.</summary>
    private ulong GetCurrentKeyGrandparentOverlappedBytes(ReadOnlySpan<byte> internalKey)
    {
        if (_out.BeingGrandparentGap) return 0;
        List<FileMetaData> grandparents = _c.Grandparents;
        if (_out.GrandparentIndex >= grandparents.Count) return 0;
        ulong overlapped = grandparents[_out.GrandparentIndex].FileSize;
        // go backwards to find all overlapped files, one key can overlap multiple files.
        for (int i = _out.GrandparentIndex - 1; i >= 0 && VersionStorageInfo.SstableKeyCompare(_icmp, internalKey, grandparents[i].Largest) == 0; i--)
        {
            overlapped += grandparents[i].FileSize;
        }
        return overlapped;
    }

    /// <summary>Port of CompactionOutputs::UpdateFilesToCutForTTLStates: true at the boundaries of old output-level files.</summary>
    private bool UpdateFilesToCutForTtlStates(ReadOnlySpan<byte> internalKey)
    {
        List<FileMetaData> files = _out.FilesToCutForTtl!;
        if (_out.CurFilesToCutForTtl != -1)
        {
            // Previous key is inside the range of a file
            if (_icmp.Compare(internalKey, files[_out.CurFilesToCutForTtl].Largest) > 0)
            {
                _out.NextFilesToCutForTtl = _out.CurFilesToCutForTtl + 1;
                _out.CurFilesToCutForTtl = -1;
                return true;
            }
        }
        else
        {
            // Look for the key position
            while (_out.NextFilesToCutForTtl < files.Count)
            {
                if (_icmp.Compare(internalKey, files[_out.NextFilesToCutForTtl].Smallest) >= 0)
                {
                    if (_icmp.Compare(internalKey, files[_out.NextFilesToCutForTtl].Largest) <= 0)
                    {
                        // With in the current file
                        _out.CurFilesToCutForTtl = _out.NextFilesToCutForTtl;
                        return true;
                    }
                    // Beyond the current file
                    _out.NextFilesToCutForTtl++;
                }
                else
                {
                    // Still fall into the gap
                    break;
                }
            }
        }
        return false;
    }

    /// <summary>
    /// Port of CompactionOutputs::ShouldStopBefore: TTL cuts, SST partitioner (prefix fast path or ShouldPartition),
    /// max output file size (with the estimated tail under target_file_size_is_upper_bound), round-robin split key,
    /// and the grandparent rules (max_compaction_bytes, skippable grandparent files, pre-cut at grandparent boundaries).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private bool ShouldStopBefore(ReadOnlySpan<byte> internalKey)
    {
        ulong previousOverlappedBytes = _out.GrandparentOverlappedBytes;
        int numGrandparentBoundariesCrossed = 0;
        bool shouldStopForTtl = false;
        // Always update grandparent information like overlapped file number, size etc., and TTL states.
        if (_c.OutputLevel > 0)
        {
            numGrandparentBoundariesCrossed = UpdateGrandparentBoundaryInfo(internalKey);
            if (_out.FilesToCutForTtl is not null) shouldStopForTtl = UpdateFilesToCutForTtlStates(internalKey);
        }
        if (_out.Builder is null) return false;
        if (shouldStopForTtl) return true;
        if (_out.Partitioner is not null && ShouldPartition(internalKey)) return true;
        // files output to Level 0 won't be split
        if (_c.OutputLevel == 0) return false;
        // EstimatedFileSize (CompactionOutputs::UpdateFileSize): includes data blocks still in the parallel compression ring.
        ulong currentOutputFileSize = _out.Builder.EstimatedFileSize;
        // reach the max file size
        ulong estimatedFileSize = currentOutputFileSize;
        if (_targetFileSizeIsUpperBound) estimatedFileSize += _out.Builder.EstimatedTailSize();
        if (estimatedFileSize >= _c.MaxOutputFileSize) return true;
        // Check if it needs to split for RoundRobin. A null split key means we do not need to split.
        if (_out.OutputSplitKey is not null && !_out.IsSplit && _icmp.Compare(internalKey, _out.OutputSplitKey) >= 0)
        {
            // Split occurs when the next key is larger than/equal to the cursor.
            _out.IsSplit = true;
            return true;
        }
        // only check if the current key is going to cross the grandparents file boundary (either the file beginning or ending).
        if (numGrandparentBoundariesCrossed > 0)
        {
            // Cut the file before the current key if the size of the current output file + its overlapped grandparent
            // files is bigger than max_compaction_bytes.
            if (_out.GrandparentOverlappedBytes + currentOutputFileSize > _c.MaxCompactionBytes) return true;
            // Cut the file if including the key is going to add a skippable file on the grandparent level AND its size is
            // reasonably big (1/8 of target file size).
            int numSkippableBoundariesCrossed = _out.BeingGrandparentGap ? 2 : 3;
            if (_c.Options.CompactionStyle == CompactionStyle.Level && numGrandparentBoundariesCrossed >= numSkippableBoundariesCrossed
                && _out.GrandparentOverlappedBytes - previousOverlappedBytes > _c.TargetOutputFileSize / 8)
            {
                return true;
            }
            // Pre-cut the output file if it's reaching a certain size AND it's at the boundary of a grandparent file.
            if (_c.Options.CompactionStyle == CompactionStyle.Level
                && currentOutputFileSize >= (_c.TargetOutputFileSize + 99) / 100 * (ulong)(50 + Math.Min(_out.GrandparentBoundarySwitchedNum * 5, 40)))
            {
                return true;
            }
        }
        return false;
    }

    /// <summary>The partitioner part of ShouldStopBefore (kept out of the per-key method's body).</summary>
    private bool ShouldPartition(ReadOnlySpan<byte> internalKey)
    {
        ReadOnlySpan<byte> userKey = DbFormat.ExtractUserKey(internalKey);
        if (_out.PartitionerPrefixValid)
        {
            // Fast path: a partition is requested at the first key that no longer shares the established prefix. An
            // empty prefix means no further partitions (every key "starts with" it).
            return !userKey.StartsWith(_out.PartitionerPrefix.AsSpan(0, _out.PartitionerPrefixLength));
        }
        // Slow path: per-key callback.
        return _out.Partitioner!.ShouldPartition(_out.LastKeyForPartitioner!.WrittenSpan, userKey, _out.Builder!.FileSize) == PartitionerResult.Required;
    }
}

/// <summary>
/// The worker side of the remote merge-order handshake (CompactionServiceCompactionJob::ValidateCompactionFilterMergeOrder,
/// #15517): compares the order the worker's filter actually uses with the primary's request before any input is
/// processed, and records the acknowledgment (or the decline) for the result.
/// </summary>
internal sealed class RemoteMergeOrderCheck(bool requestedMergeBeforeFilter)
{
    /// <summary>CompactionServiceInput::merge_before_filter.</summary>
    public bool RequestedMergeBeforeFilter { get; } = requestedMergeBeforeFilter;

    /// <summary>CompactionServiceResult::merge_before_filter_version.</summary>
    public ulong AppliedVersion { get; private set; }

    /// <summary>CompactionServiceResult::merge_order_mismatch.</summary>
    public bool Mismatch { get; private set; }

    /// <summary>Throws NotSupported (and records the mismatch) when the worker's order differs from the request.</summary>
    public void Validate(CompactionFilter? filter, CompactionFilterMergeOrder order)
    {
        // Without an active filter, both orders produce the same output.
        bool actual = filter is null ? RequestedMergeBeforeFilter : order == CompactionFilterMergeOrder.MergeBeforeFilter;
        if (actual != RequestedMergeBeforeFilter)
        {
            Mismatch = true;
            ThrowHelper.NotSupported("Remote compaction filter order does not match the primary request");
        }
        AppliedVersion = actual ? CompactionServiceResult.MergeBeforeFilterVersionCurrent : 0;
    }
}
