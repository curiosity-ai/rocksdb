using System.Globalization;
using System.Text;
using RocksDb.Managed.Util;

namespace RocksDb.Managed.Db;

/// <summary>
/// Compaction scheduling, manual compaction and write stalls. Port of the compaction parts of
/// db/db_impl/db_impl_compaction_flush.cc (MaybeScheduleFlushOrCompaction, SchedulePendingCompaction,
/// BackgroundCompaction, CompactRange / CompactRangeInternal / RunManualCompaction, ReFitLevel, GetBGJobLimits),
/// DBImpl::DelayWrite (db/db_impl/db_impl_write.cc) and ColumnFamilyData::RecalculateWriteStallConditions.
/// <para>
/// <b>Threads</b>: each automatic compaction runs on its own long-running thread (upstream's LOW priority thread
/// pool) and uses blocking I/O; the number of concurrent automatic compactions is bounded by GetBGJobLimits.
/// Manual compactions run on the caller (sync API) or on a long-running thread awaited by the caller (async API).
/// All bookkeeping below is guarded by the DB mutex.
/// </para>
/// </summary>
internal sealed partial class DbImpl
{
    private readonly Queue<ColumnFamilyData> _compactionQueue = new();      // guarded by mutex
    private readonly HashSet<ColumnFamilyData> _stallTokenHolders = new();   // guarded by mutex
    private WriteController? _writeControllerField;
    private int _bgCompactionScheduled;   // automatic compactions running (guarded by mutex)
    // bg_bottom_compaction_scheduled_: compactions forwarded to the bottom-priority pool, queued or running (mutex).
    private int _bgBottomCompactionScheduled;
    private int _bgBottomCompactionRunning;  // bottom-priority threads busy (mutex)
    private readonly Queue<BottomPriorityCompaction> _bottomPriorityQueue = new(); // mutex
    private int _manualCompactionsRunning; // guarded by mutex
    private int _exclusiveManualCompactions; // guarded by mutex
    private int _ingestionsRunning;       // guarded by mutex (num_running_ingest_file_)
    private bool _compactionsEnabled;     // set once open completed (guarded by mutex)
    private readonly CancellationTokenSource _bgCancellation = new();

    /// <summary>Pause of a background compaction thread after a failure (1 s upstream); tests shorten it.</summary>
    internal static TimeSpan CompactionErrorRetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    // Cumulative statistics (Interlocked).
    private long _statCompactions;
    private long _statTrivialMoves;
    private long _statCompactionBytesRead;
    private long _statCompactionBytesWritten;
    private long _statFlushBytesWritten;
    private long _statCompactionMicros;

    private WriteController WriteControllerInstance => _writeControllerField ??= new WriteController(Options.DelayedWriteRate);

    /// <summary>
    /// Port of CompactionJob::GetRateLimiterPriority: compaction reads are charged at IO_LOW, or IO_USER while writes are
    /// delayed or stopped (so compactions that unblock writers are not throttled behind other background I/O).
    /// </summary>
    internal Env.IoPriority CompactionRateLimiterPriority()
    {
        WriteController wc = WriteControllerInstance;
        return wc.NeedsDelay || wc.IsStopped ? Env.IoPriority.User : Env.IoPriority.Low;
    }

    /// <summary>Number of compactions currently running (auto + manual).</summary>
    internal int NumRunningCompactions
    {
        get
        {
            lock (_mutex) return _bgCompactionScheduled + _bgBottomCompactionScheduled + _manualCompactionsRunning;
        }
    }

    /// <summary>Total bytes written by compactions so far.</summary>
    internal long CompactionBytesWritten => Interlocked.Read(ref _statCompactionBytesWritten);

    /// <summary>Total bytes written by flushes so far.</summary>
    internal long FlushBytesWritten => Interlocked.Read(ref _statFlushBytesWritten);

    internal void RecordFlushBytes(ulong bytes) => Interlocked.Add(ref _statFlushBytesWritten, (long)bytes);

    // ---------------------------------------------------------------------------------------------------------
    // hooks

    /// <summary>
    /// Called after a new super version was installed for <paramref name="cfd"/> (InstallSuperVersionAndScheduleWork):
    /// recalculates its write stall condition if <paramref name="versionOrMemTablesChanged"/> and schedules compactions.
    /// REQUIRES: mutex.
    /// </summary>
    private void OnSuperVersionInstalled(ColumnFamilyData cfd, bool versionOrMemTablesChanged)
    {
        if (cfd.Current is { } current)
        {
            MaybeUpdatePreserveTimeMinSeqno(cfd, current.Storage);
            // Update bottommost_files_mark_threshold_ (InstallSuperVersionAndScheduleWork).
            if (!current.Storage.AllowIngestBehind)
            {
                _bottommostFilesMarkThreshold = Math.Min(_bottommostFilesMarkThreshold, current.Storage.BottommostFilesMarkThreshold);
            }
            // standalone_range_deletion_files_mark_threshold_ (UpdateSnapshotCompactionThresholds).
            _standaloneRangeDeletionFilesMarkThreshold = Math.Min(_standaloneRangeDeletionFilesMarkThreshold,
                current.Storage.StandaloneRangeTombstoneFilesMarkThreshold);
        }
        if (versionOrMemTablesChanged) RecalculateWriteStall(cfd);
        if (_compactionsEnabled)
        {
            SchedulePendingCompaction(cfd);
            MaybeScheduleCompaction();
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // bottommost files marked for compaction (snapshot release)

    /// <summary>
    /// bottommost_files_mark_threshold_: the minimum over the column families of the largest seqno of bottommost files
    /// still protected by a snapshot; a snapshot release that raises the oldest snapshot past it re-marks files.
    /// Guarded by the mutex.
    /// </summary>
    private ulong _bottommostFilesMarkThreshold = DbFormat.MaxSequenceNumber;

    /// <summary>
    /// standalone_range_deletion_files_mark_threshold_: the minimum over the column families of the smallest seqno of a
    /// standalone range tombstone file marked for compaction. The universal picker defers such a file while an older
    /// snapshot exists; a snapshot release that brings the oldest snapshot to it schedules the compaction again.
    /// Guarded by the mutex.
    /// </summary>
    private ulong _standaloneRangeDeletionFilesMarkThreshold = DbFormat.MaxSequenceNumber;

    /// <summary>
    /// The compaction part of DBImpl::ReleaseSnapshot. With the oldest snapshot (or the last sequence when none is left)
    /// past the bottommost mark threshold, every column family's current version re-marks its bottommost files
    /// (VersionStorageInfo::UpdateOldestSnapshot) and those with marked files are scheduled; the threshold is recomputed
    /// over the others. With the oldest snapshot at or past the standalone range deletion threshold, the column families
    /// whose deferred standalone range tombstone files the oldest snapshot now sees are scheduled again
    /// (ReconcileOldestSnapshotForColumnFamily), and that threshold is recomputed over all of them: a file stays marked
    /// until it is compacted, so a later release schedules another attempt. REQUIRES: mutex.
    /// </summary>
    internal void OnSnapshotReleased()
    {
        if (_readOnly) return;
        bool scheduled = MaybeScheduleStandaloneRangeDeletionCompactions(_snapshots.OldestSequence(Versions.LastSequence));
        OnSnapshotReleasedBottommost(scheduled);
    }

    /// <summary>
    /// The standalone range tombstone part of DBImpl::ReleaseSnapshot (see <see cref="OnSnapshotReleased"/>). Returns
    /// whether a column family was scheduled. REQUIRES: mutex.
    /// </summary>
    private bool MaybeScheduleStandaloneRangeDeletionCompactions(ulong oldestSnapshot)
    {
        if (oldestSnapshot < _standaloneRangeDeletionFilesMarkThreshold) return false;
        bool scheduled = false;
        ulong newThreshold = DbFormat.MaxSequenceNumber;
        foreach (ColumnFamilyData cfd in Versions.ColumnFamilies)
        {
            if (cfd.Dropped || cfd.Current is null) continue;
            ulong threshold = cfd.Current.Storage.StandaloneRangeTombstoneFilesMarkThreshold;
            if (oldestSnapshot >= threshold)
            {
                if (_compactionsEnabled) SchedulePendingCompaction(cfd);
                scheduled = true;
            }
            newThreshold = Math.Min(newThreshold, threshold);
        }
        _standaloneRangeDeletionFilesMarkThreshold = newThreshold;
        return scheduled;
    }

    /// <summary>The bottommost-file part of DBImpl::ReleaseSnapshot (see <see cref="OnSnapshotReleased"/>). REQUIRES: mutex.</summary>
    private void OnSnapshotReleasedBottommost(bool scheduled)
    {
        ulong oldestSnapshot = _snapshots.OldestSequence(Versions.LastSequence);
        // Managed safeguard (upstream relies on the transaction layer's snapshots): with a snapshot checker, entries
        // that may still be uncommitted cannot be zeroed, so the oldest snapshot used for marking stays below them.
        if (CurrentSnapshotChecker is { } checker) oldestSnapshot = checker.BoundOldestSnapshotForBottommostMarking(oldestSnapshot);
        // Avoid to go through every column family by checking a global threshold first.
        if (oldestSnapshot <= _bottommostFilesMarkThreshold)
        {
            if (scheduled && _compactionsEnabled) MaybeScheduleCompaction();
            return;
        }
        ulong newThreshold = DbFormat.MaxSequenceNumber;
        foreach (ColumnFamilyData cfd in Versions.ColumnFamilies)
        {
            if (cfd.Dropped || cfd.Current is null) continue;
            VersionStorageInfo vs = cfd.Current.Storage;
            if (vs.AllowIngestBehind) continue;
            vs.UpdateOldestSnapshot(oldestSnapshot);
            if (vs.BottommostFilesMarkedForCompaction.Count > 0)
            {
                if (_compactionsEnabled) SchedulePendingCompaction(cfd);
                scheduled = true;
            }
            else
            {
                // Calculate a new threshold, skipping those CFs where compactions are scheduled.
                newThreshold = Math.Min(newThreshold, vs.BottommostFilesMarkThreshold);
            }
        }
        _bottommostFilesMarkThreshold = newThreshold;
        if (scheduled && _compactionsEnabled) MaybeScheduleCompaction();
    }

    /// <summary>
    /// Port of DBImpl::MaybeUpdatePreserveTimeMinSeqno: the seqno from which the preserve_internal_time_seconds /
    /// preclude_last_level_data_seconds window starts (sequence numbers at or above it must keep their value, so
    /// bottommost files reaching into it are not marked). Re-marks the bottommost files when it changed. REQUIRES:
    /// mutex.
    /// </summary>
    private void MaybeUpdatePreserveTimeMinSeqno(ColumnFamilyData cfd, VersionStorageInfo vs)
    {
        var preserveInfo = new MinAndMaxPreserveSeconds(cfd.Options);
        ulong preserveTimeMinSeqno = DbFormat.MaxSequenceNumber;
        if (preserveInfo.IsEnabled)
        {
            ulong unused = DbFormat.MaxSequenceNumber;
            _seqnoToTimeMapping.GetCurrentTieringCutoffSeqnos((ulong)DateTimeOffset.UtcNow.ToUnixTimeSeconds(), cfd.Options.PreserveInternalTimeSeconds,
                cfd.Options.PrecludeLastLevelDataSeconds, ref preserveTimeMinSeqno, ref unused);
        }
        if (vs.SetPreserveTimeMinSeqno(preserveTimeMinSeqno)) vs.RecomputeBottommostFilesMarkedForCompaction();
    }

    /// <summary>Starts automatic compactions once the DB is open (end of DB::Open). </summary>
    private void EnableBackgroundCompactions()
    {
        lock (_mutex)
        {
            ErrorHandler.EnableAutoRecovery();
            _compactionsEnabled = true;
            foreach (ColumnFamilyData cfd in Versions.ColumnFamilies)
            {
                SchedulePendingCompaction(cfd);
            }
            MaybeScheduleFlush(); // flushes queued while the DB was opening
            MaybeScheduleCompaction();
        }
        RescheduleCompactionTrigger();
    }

    // ---------------------------------------------------------------------------------------------------------
    // periodic compaction trigger (PeriodicTaskType::kTriggerCompaction)

    private Timer? _compactionTriggerTimer;
    private ulong _compactionTriggerPeriod;

    /// <summary>
    /// Port of GetMinTimeBasedCompactionInterval (db/db_impl/db_impl.cc): the smallest time-based compaction interval of
    /// a column family (periodic_compaction_seconds, ttl, the first FIFO temperature age, bottommost_file_compaction_delay),
    /// 0 if none.
    /// </summary>
    internal static ulong GetMinTimeBasedCompactionInterval(ColumnFamilyOptions o)
    {
        ulong minInterval = ulong.MaxValue;
        if (o.PeriodicCompactionSeconds > 0) minInterval = Math.Min(minInterval, o.PeriodicCompactionSeconds);
        if (o.Ttl > 0) minInterval = Math.Min(minInterval, o.Ttl);
        List<FileTemperatureAge> fifoThresholds = o.CompactionOptionsFifo.FileTemperatureAgeThresholds;
        // Thresholds are in increasing order by age, so first is smallest
        if (fifoThresholds.Count > 0 && fifoThresholds[0].Age > 0) minInterval = Math.Min(minInterval, fifoThresholds[0].Age);
        // NOTE: 0 does not exactly mean "disabled" in this case but it does mean there's no time component to the
        // relevant compaction picking.
        if (o.BottommostFileCompactionDelay > 0) minInterval = Math.Min(minInterval, o.BottommostFileCompactionDelay);
        // Sentinel values like UINT64_MAX - 1 (ttl, periodic_compaction_seconds) are like disabling.
        return minInterval > ulong.MaxValue / 2 ? 0 : minInterval;
    }

    /// <summary>Port of DBImpl::ComputeTriggerCompactionPeriod.</summary>
    internal ulong ComputeTriggerCompactionPeriod()
    {
        // Start with the configured maximum, then reduce based on other options.
        ulong periodSec = Options.MaxCompactionTriggerWakeupSeconds;
        // Consider DB-level options that have the DB waking up periodically anyway.
        if (Options.StatsDumpPeriodSec > 0) periodSec = Math.Min(periodSec, Options.StatsDumpPeriodSec);
        if (Options.StatsPersistPeriodSec > 0) periodSec = Math.Min(periodSec, Options.StatsPersistPeriodSec);
        // Consider per-CF settings that can trigger compaction based on time.
        ulong compactionTriggerSec = ulong.MaxValue;
        foreach (ColumnFamilyData cfd in GetColumnFamilies())
        {
            if (cfd.Dropped) continue;
            ulong cfMin = GetMinTimeBasedCompactionInterval(cfd.Options);
            if (cfMin > 0) compactionTriggerSec = Math.Min(compactionTriggerSec, cfMin);
        }
        // We might not align with those timings perfectly, so we tolerate only some proportional delay, up to
        // 1/kTriggerDivisor ~= 20%.
        const ulong TriggerDivisor = 5;
        periodSec = Math.Min(periodSec, compactionTriggerSec / TriggerDivisor);
        // But must be > 0
        return Math.Max(periodSec, 1UL);
    }

    /// <summary>
    /// (Re)arms the periodic compaction trigger with <see cref="ComputeTriggerCompactionPeriod"/> (DBImpl::
    /// StartPeriodicTaskScheduler / the period updates of SetOptions, SetDBOptions and column family changes).
    /// </summary>
    private void RescheduleCompactionTrigger()
    {
        if (_readOnly) return;
        ulong period = ComputeTriggerCompactionPeriod();
        lock (_mutex)
        {
            if (_shuttingDown || !_compactionsEnabled) return;
            if (_compactionTriggerTimer is not null && period == _compactionTriggerPeriod) return;
            _compactionTriggerPeriod = period;
            // Timer periods are limited to 0xfffffffe ms.
            TimeSpan due = TimeSpan.FromMilliseconds(Math.Min((double)period * 1000, 0xfffffffe));
            if (_compactionTriggerTimer is null)
            {
                _compactionTriggerTimer = new Timer(static s => ((DbImpl)s!).TriggerPeriodicCompaction(), this, due, due);
            }
            else
            {
                _compactionTriggerTimer.Change(due, due);
            }
        }
    }

    private void StopCompactionTrigger()
    {
        Timer? t;
        lock (_mutex)
        {
            t = _compactionTriggerTimer;
            _compactionTriggerTimer = null;
        }
        t?.Dispose();
    }

    /// <summary>
    /// Port of DBImpl::TriggerPeriodicCompaction: re-evaluates the compaction score (expired TTL files, periodic
    /// compaction, FIFO temperature, read-triggered files) of every column family with a time-based or read-triggered
    /// compaction setting that is not already queued, and schedules the compactions that are now needed.
    /// </summary>
    internal void TriggerPeriodicCompaction()
    {
        if (IsDisposed) return;
        TestHooks.Invoke("DBImpl::TriggerPeriodicCompaction:StartRunning");
        lock (_mutex)
        {
            if (_shuttingDown) return;
            foreach (ColumnFamilyData cfd in Versions.ColumnFamilies)
            {
                if (cfd.Dropped || cfd.CompactionState.QueuedForCompaction || cfd.Current is null) continue;
                if (GetMinTimeBasedCompactionInterval(cfd.Options) > 0 || cfd.Options.ReadTriggeredCompactionThreshold > 0.0)
                {
                    cfd.Current.Storage.ComputeCompactionScore();
                    SchedulePendingCompaction(cfd);
                }
            }
            MaybeScheduleCompaction();
            SignalBackgroundWork();
        }
    }

    /// <summary>Asks running compactions to stop (shutdown).</summary>
    private void CancelBackgroundCompactions()
    {
        StopCompactionTrigger();
        StopRecordSeqnoTimeWorker();
        try
        {
            _bgCancellation.Cancel();
        }
        catch (AggregateException)
        {
            // Callbacks are not registered; nothing to report.
        }
        // CancelAllBackgroundWork: remote jobs being waited for are canceled too.
        Options.CompactionService?.CancelAwaitingJobs();
        lock (_mutex) SignalBackgroundWork();
    }

    // ---------------------------------------------------------------------------------------------------------
    // write stalls

    /// <summary>Port of ColumnFamilyData::RecalculateWriteStallConditions for one CF. REQUIRES: mutex.</summary>
    private void RecalculateWriteStall(ColumnFamilyData cfd)
    {
        WriteController wc = WriteControllerInstance;
        ColumnFamilyCompactionState state = cfd.CompactionState;
        WriteStallCondition previous = state.Stall.Condition;
        if (cfd.Dropped || cfd.Current is null)
        {
            state.Stall.Release(wc);
            _stallTokenHolders.Remove(cfd);
        }
        else
        {
            state.Stall.Recalculate(wc, cfd.NumNotFlushed, cfd.Current.Storage, cfd.Options);
            cfd.Stats.AddWriteStall(state.Stall.Cause, state.Stall.Condition, state.Picker.IsLevel0CompactionInProgress);
            _stallTokenHolders.Add(cfd);
            MaybeEnqueueStallNotification(cfd, previous, state.Stall.Condition);
        }
        _maybeStalled = wc.IsStopped || wc.NeedsDelay;
    }

    /// <summary>
    /// True if writes are stopped or delayed (WriteController::IsStopped || NeedsDelay). Releases the tokens of dropped
    /// column families first. REQUIRES: mutex.
    /// </summary>
    private bool IsWriteStoppedOrDelayed()
    {
        WriteController wc = WriteControllerInstance;
        if (_stallTokenHolders.Count > 0)
        {
            List<ColumnFamilyData>? dropped = null;
            foreach (ColumnFamilyData c in _stallTokenHolders)
            {
                if (c.Dropped) (dropped ??= new()).Add(c);
            }
            if (dropped is not null)
            {
                foreach (ColumnFamilyData c in dropped)
                {
                    c.CompactionState.Stall.Release(wc);
                    _stallTokenHolders.Remove(c);
                }
            }
        }
        return wc.IsStopped || wc.NeedsDelay;
    }

    /// <summary>
    /// Port of DBImpl::DelayWrite: sleeps according to the delayed write rate, then waits while writes are stopped.
    /// Async writers await (no thread is blocked); synchronous writers block.
    /// </summary>
    private async ValueTask DelayWriteAsync(bool noSlowdown, bool synchronous, CancellationToken cancellationToken, bool countGroupBytes)
    {
        WriteController wc = WriteControllerInstance;
        // The write queue whose leader is stalling: the main queue, or the WAL-only queue (two_write_queues).
        WriteThread stallThread = countGroupBytes || _nonmemWriteThread is null ? _writeThread : _nonmemWriteThread;
        ulong delayMicros = 0;
        lock (_mutex)
        {
            if (IsDbStopped && ErrorHandler.BgError is { } e) ThrowBackgroundError(e);
            if (!wc.IsStopped && wc.NeedsDelay)
            {
                // The main queue delays by its group's size; the WAL-only queue with num_bytes = 0 (WriteImplWALOnly).
                ulong bytes = 0;
                if (countGroupBytes)
                {
                    for (int i = 0; i < _group.Count; i++) bytes += (ulong)(_group[i].Batch?.DataSize ?? 0);
                }
                delayMicros = wc.GetDelay(bytes);
            }
        }
        if (delayMicros > 0)
        {
            if (noSlowdown) throw new RocksDbException(StatusCode.Incomplete, "Incomplete: Write stall");
            // We will delay the write until we have slept for `delay` microseconds or we don't need a delay anymore
            // (checked every ~1 ms: kDelayInterval, the WriteController's minimum delay).
            long stallEnd = System.Diagnostics.Stopwatch.GetTimestamp() + (long)(delayMicros * (System.Diagnostics.Stopwatch.Frequency / 1e6));
            // Notify write_thread about the stall so it can setup a barrier and fail any pending writers with no_slowdown
            stallThread.BeginWriteStall();
            try
            {
                while (wc.NeedsDelay && System.Diagnostics.Stopwatch.GetTimestamp() < stallEnd)
                {
                    if (synchronous) SleepForDelay(cancellationToken);
                    else await Task.Delay(1, cancellationToken).ConfigureAwait(false);
                }
            }
            finally
            {
                stallThread.EndWriteStall();
            }
        }
        while (true)
        {
            Task wait;
            lock (_mutex)
            {
                if (IsDbStopped && ErrorHandler.BgError is { } e) ThrowBackgroundError(e);
                if (!wc.IsStopped) return;
                if (_shuttingDown) throw new RocksDbException(StatusCode.ShutdownInProgress, "Shutdown in progress");
                // Close waits for the write queue this leader holds: the write fails like one that queued behind the close.
                if (_closing) ThrowDisposed();
                // "Don't wait if there's a background error that is not pending recovery since recovery might never be
                // attempted": writes still stopped then fail with Incomplete(bg_error.ToString()) (a soft error, e.g. a
                // compaction out of space whose recovery a listener vetoed; errors that stop the DB are thrown above).
                if (ErrorHandler.BgError is { } bg && !ErrorHandler.IsRecoveryInProgress)
                    throw new RocksDbException(StatusCode.Incomplete, "Incomplete: " + bg.Message);
                wait = _bgSignal.Task;
            }
            if (noSlowdown) throw new RocksDbException(StatusCode.Incomplete, "Incomplete: Write stall");
            // Notify write_thread about the stall so it can setup a barrier and fail any pending writers with no_slowdown
            stallThread.BeginWriteStall();
            try
            {
                TestHooks.Invoke("DBImpl::DelayWrite:Wait");
                if (synchronous) wait.Wait(cancellationToken);
                else await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                stallThread.EndWriteStall();
            }
        }
    }

    /// <summary>
    /// One kDelayInterval step of a synchronous DelayWrite. Observes <paramref name="cancellationToken"/> like the
    /// asynchronous step (Task.Delay): an asynchronous write that leads synchronously (<see cref="LeadsSynchronously"/>)
    /// can still be canceled while it is delayed. Synchronous writes pass none.
    /// </summary>
    private static void SleepForDelay(CancellationToken cancellationToken)
    {
        if (!cancellationToken.CanBeCanceled)
        {
            Thread.Sleep(1);
            return;
        }
        cancellationToken.WaitHandle.WaitOne(1);
        cancellationToken.ThrowIfCancellationRequested();
    }

    // ---------------------------------------------------------------------------------------------------------
    // scheduling

    /// <summary>Port of GetBGJobLimits (compaction part) with the compaction-speedup rule of MaybeScheduleFlushOrCompaction.</summary>
    private int BgCompactionLimit()
    {
        int maxFlushes = Options.MaxBackgroundFlushes;
        int maxCompactions = Options.MaxBackgroundCompactions;
        if (maxFlushes == -1 && maxCompactions == -1)
        {
            // for our first stab implementing max_background_jobs, simply allocate a quarter of the threads to flushes.
            maxFlushes = Math.Max(1, Options.MaxBackgroundJobs / 4);
            maxCompactions = Math.Max(1, Options.MaxBackgroundJobs - maxFlushes);
        }
        maxCompactions = Math.Max(1, maxCompactions);
        if (!WriteControllerInstance.NeedSpeedupCompaction) maxCompactions = 1;
        return maxCompactions;
    }

    /// <summary>
    /// DBImpl::Open / SetDBOptions: Env::IncBackgroundThreadsIfNeeded for the flush (HIGH), compaction (LOW) and
    /// bottom-priority (BOTTOM) limits of this DB (GetBGJobLimits without the speedup rule).
    /// </summary>
    private void IncreaseBackgroundThreadsIfNeeded()
    {
        int maxFlushes = Options.MaxBackgroundFlushes;
        int maxCompactions = Options.MaxBackgroundCompactions;
        if (maxFlushes == -1 && maxCompactions == -1)
        {
            maxFlushes = Math.Max(1, Options.MaxBackgroundJobs / 4);
            maxCompactions = Math.Max(1, Options.MaxBackgroundJobs - maxFlushes);
        }
        BackgroundThreadPool.High.IncreaseThreadsIfNeeded(Math.Max(1, maxFlushes));
        BackgroundThreadPool.Low.IncreaseThreadsIfNeeded(Math.Max(1, maxCompactions));
        if (Options.BottomPriorityBackgroundThreads > 0) BackgroundThreadPool.Bottom.IncreaseThreadsIfNeeded(Options.BottomPriorityBackgroundThreads);
    }

    /// <summary>Port of SchedulePendingCompaction (EnqueuePendingCompaction). REQUIRES: mutex.</summary>
    private void SchedulePendingCompaction(ColumnFamilyData cfd)
    {
        ColumnFamilyCompactionState s = cfd.CompactionState;
        if (s.QueuedForCompaction || cfd.Dropped || cfd.Options.DisableAutoCompactions) return;
        if (!s.Picker.NeedsCompaction(cfd.Current.Storage)) return;
        s.QueuedForCompaction = true;
        _compactionQueue.Enqueue(cfd);
    }

    /// <summary>
    /// Port of MaybeScheduleFlushOrCompaction (compaction part) + the picking part of BackgroundCompaction: picks
    /// compactions for queued column families while below the limit and starts them. REQUIRES: mutex.
    /// </summary>
    private void MaybeScheduleCompaction()
    {
        if (!_compactionsEnabled || _shuttingDown || IsBgWorkStopped || _bgCancellation.IsCancellationRequested) return;
        if (_exclusiveManualCompactions > 0) return; // an exclusive manual compaction is pending or running
        if (_ingestionsRunning > 0) return; // wait for IngestExternalFile() calls to finish before picking compactions
        int limit = BgCompactionLimit();
        int attempts = _compactionQueue.Count;
        while (_bgCompactionScheduled < limit && attempts-- > 0 && _compactionQueue.TryDequeue(out ColumnFamilyData? cfd))
        {
            cfd.CompactionState.QueuedForCompaction = false;
            if (cfd.Dropped || cfd.Options.DisableAutoCompactions) continue;
            ulong[] snapshots = SnapshotsForCompaction();
            Compaction? c = cfd.CompactionState.Picker.PickCompaction(cfd.Current.Storage, snapshots, CurrentSnapshotChecker, requireMaxOutputLevel: false);
            if (c is null) continue;
            if (!EnoughRoomForCompaction(cfd, c))
            {
                // BackgroundCompaction: the files were released, so the score takes them into account again and the
                // column family goes back into the queue (picked again at the next scheduling round; upstream retries
                // after BackgroundCallCompaction's one-second pause).
                cfd.Current.Storage.ComputeCompactionScore();
                SchedulePendingCompaction(cfd);
                continue;
            }
            if (ShouldForwardToBottomPriorityPool(cfd, c))
            {
                ForwardToBottomPriorityPool(cfd, c, snapshots);
                SchedulePendingCompaction(cfd);
                continue;
            }
            c.InputVersion = cfd.Current;
            cfd.Current.Ref();
            _bgCompactionScheduled++;
            _backgroundJobs++;
            // There may be more work for this column family (another level, another key range).
            SchedulePendingCompaction(cfd);
            var job = new CompactionRun(this, cfd, c, snapshots, CompactionThread.Low);
            BackgroundThreadPool.Low.Schedule(job);
        }
    }

    /// <summary>
    /// Port of Version::OverlapWithLevelIterator + OverlapWithIterator (db/version_set.cc): does <paramref name="level"/>
    /// hold a key (or a range tombstone) in the user key range [<paramref name="smallestUserKey"/>,
    /// <paramref name="largestUserKey"/>]? L0: every file whose range overlaps is searched; sorted levels: the first key
    /// at or after the start decides, like a LevelIterator seek (empty files are skipped). Tombstones of the visited
    /// files are checked afterwards (RangeDelAggregator::IsRangeOverlapped). Returns false when a file cannot be read,
    /// so the caller falls back to file metadata.
    /// </summary>
    private static bool TryOverlapWithLevelIterator(ColumnFamilyData cfd, VersionStorageInfo vs, byte[] smallestUserKey, byte[] largestUserKey,
        int level, out bool overlap)
    {
        overlap = false;
        Comparator ucmp = cfd.UserComparator;
        var rangeDel = new RangeDelAggregator(cfd.Icmp, DbFormat.MaxSequenceNumber);
        var rangeStart = new byte[smallestUserKey.Length + DbFormat.InternalKeyFooterSize];
        DbFormat.AppendInternalKey(rangeStart, smallestUserKey, DbFormat.MaxSequenceNumber, DbFormat.ValueTypeForSeek);
        try
        {
            ReadOnlySpan<FileMetaData> files = vs.LevelFiles(level);
            int first = level == 0 ? 0 : vs.FindFile(level, rangeStart);
            for (int i = first; i < files.Length; i++)
            {
                FileMetaData f = files[i];
                // AfterFile / BeforeFile
                if (ucmp.CompareWithoutTimestamp(smallestUserKey, DbFormat.ExtractUserKey(f.Largest)) > 0
                    || ucmp.CompareWithoutTimestamp(largestUserKey, DbFormat.ExtractUserKey(f.Smallest)) < 0)
                {
                    if (level == 0) continue;
                    break; // sorted level: this and the following files start after the range
                }
                if (cfd.TableCache.GetRangeTombstones(f) is { } tombstones) rangeDel.AddTombstones(tombstones);
                using Iterators.InternalIterator it = cfd.TableCache.NewIterator(f);
                it.Seek(rangeStart);
                if (!it.Valid) continue; // empty past the start: the level iterator moves to the next file
                overlap = ucmp.CompareWithoutTimestamp(DbFormat.ExtractUserKey(it.Key), largestUserKey) <= 0;
                if (overlap || level != 0) break;
            }
        }
        catch (Exception e) when (e is RocksDbException or IOException)
        {
            return false;
        }
        if (!overlap && rangeDel.IsRangeOverlapped(smallestUserKey, largestUserKey, endExclusive: false)) overlap = true;
        return true;
    }

    /// <summary>The snapshot list with the job snapshot (taken last, so not smaller than any) added.</summary>
    private static ulong[] WithJobSnapshot(ulong[] snapshots, ulong jobSnapshot)
    {
        if (snapshots.Length > 0 && snapshots[^1] >= jobSnapshot) return snapshots;
        var a = new ulong[snapshots.Length + 1];
        snapshots.CopyTo(a, 0);
        a[^1] = jobSnapshot;
        return a;
    }

    /// <summary>
    /// The oldest live write-conflict-boundary snapshot (kMaxSequenceNumber if none), as SnapshotList::GetAll reports
    /// it in oldest_write_conflict_snapshot. REQUIRES: mutex.
    /// </summary>
    private ulong OldestWriteConflictSnapshot()
    {
        return _snapshots.OldestWriteConflictSequence();
    }

    /// <summary>Live snapshot sequence numbers, ascending. REQUIRES: mutex.</summary>
    private ulong[] SnapshotsForCompaction()
    {
        if (_snapshots.Count == 0) return [];
        var list = new List<ulong>();
        _snapshots.GetAll(list, ulong.MaxValue);
        return list.ToArray();
    }

    /// <summary>The thread (pool) a compaction runs on: its accounting and error handling differ.</summary>
    private enum CompactionThread : byte
    {
        /// <summary>Automatic compaction on the regular (Env::Priority::LOW) pool.</summary>
        Low,
        /// <summary>Automatic compaction on the bottom-priority pool (Env::Priority::BOTTOM).</summary>
        Bottom,
        /// <summary>Manual compaction (CompactRange / CompactFiles): on the caller's thread (sync) or a LOW pool thread (async).</summary>
        Manual,
    }

    // ---------------------------------------------------------------------------------------------------------
    // bottom-priority pool (DBImpl::BackgroundCompaction forwarding, reduce_file_locking)

    /// <summary>A compaction forwarded to the bottom-priority pool (CompactionArg with a PrepickedCompaction).</summary>
    private sealed class BottomPriorityCompaction(ColumnFamilyData cfd, Compaction compaction, ulong[] snapshots, bool needRepick)
    {
        public ColumnFamilyData Cfd { get; } = cfd;
        /// <summary>The compaction to run, or with <see cref="NeedRepick"/> the intended compaction holding its files.</summary>
        public Compaction Compaction { get; } = compaction;
        public ulong[] Snapshots { get; } = snapshots;
        public bool NeedRepick { get; } = needRepick;
    }

    /// <summary>
    /// The forwarding condition of DBImpl::BackgroundCompaction: an automatic compaction that is neither a FIFO deletion
    /// nor a trivial move and outputs to the non-zero max output level goes to the bottom-priority pool when it has
    /// threads. REQUIRES: mutex.
    /// </summary>
    private bool ShouldForwardToBottomPriorityPool(ColumnFamilyData cfd, Compaction c) =>
        Options.BottomPriorityBackgroundThreads > 0 && !c.IsDeletionCompaction && !c.IsTrivialMove()
        && Compaction.OutputToNonZeroMaxOutputLevel(c.OutputLevel,
            cfd.Current.Storage.MaxOutputLevel(cfd.Options.AllowIngestBehind));

    /// <summary>
    /// Forwards <paramref name="c"/> to the bottom-priority pool (DBImpl::BackgroundCompaction). If
    /// compaction_options_universal.reduce_file_locking is true, only a limited set of input files is locked by an
    /// intended compaction, and the files are repicked when a bottom-priority thread gets to execute it. REQUIRES: mutex.
    /// </summary>
    private void ForwardToBottomPriorityPool(ColumnFamilyData cfd, Compaction c, ulong[] snapshots)
    {
        TestHooks.Invoke("DBImpl::BackgroundCompaction:ForwardToBottomPriPool");
        bool needRepick = cfd.Options.CompactionOptionsUniversal.ReduceFileLocking;
        Compaction forwarded;
        if (needRepick)
        {
            // The picked compaction is replaced by an intent and repicked on the bottom thread, which reserves room for
            // what it picks: the reservation made for this one (keyed by it) would never be released.
            ReleaseCompactionRoom(c);
            forwarded = CreateIntendedCompactionForwardedToBottomPriorityPool(cfd, c);
        }
        else
        {
            forwarded = c;
            c.InputVersion = cfd.Current;
            cfd.Current.Ref();
        }
        _bottomPriorityQueue.Enqueue(new BottomPriorityCompaction(cfd, forwarded, snapshots, needRepick));
        _bgBottomCompactionScheduled++;
        _backgroundJobs++;
        MaybeStartBottomPriorityCompactions();
    }

    /// <summary>
    /// Port of DBImpl::CreateIntendedCompactionForwardedToBottomPriorityPool: releases <paramref name="c"/> and registers
    /// a compaction of only its last input level's files (the oldest of them when that level is L0, else the whole
    /// sorted run), which keeps those files reserved for the bottom thread. REQUIRES: mutex.
    /// </summary>
    private static Compaction CreateIntendedCompactionForwardedToBottomPriorityPool(ColumnFamilyData cfd, Compaction c)
    {
        VersionStorageInfo vstorage = c.InputStorage;
        CompactionInputFiles? maxInputLevelFiles = null;
        for (int i = c.NumInputLevels; i >= 1; --i)
        {
            if (c.Inputs(i - 1).Count > 0)
            {
                maxInputLevelFiles = c.Inputs(i - 1);
                break;
            }
        }
        var inputs = new CompactionInputFiles(maxInputLevelFiles!.Level);
        // The last input file (L0) or the last input sorted run.
        if (inputs.Level == 0) inputs.Files.Add(maxInputLevelFiles.Files[^1]);
        else inputs.Files.AddRange(maxInputLevelFiles.Files);
        CompactionPicker picker = cfd.CompactionState.Picker;
        picker.ReleaseCompactionFiles(c, succeeded: true);
        var intended = new Compaction(vstorage, c.Options, [inputs], c.OutputLevel, c.TargetOutputFileSize, c.MaxCompactionBytes, c.OutputPathId,
            c.OutputCompression, c.Grandparents, c.Reason, c.Score, l0FilesMightOverlap: true, isManual: false);
        picker.RegisterCompaction(intended);
        vstorage.ComputeCompactionScore();
        return intended;
    }

    /// <summary>Starts queued bottom-priority compactions while the pool has idle threads. REQUIRES: mutex.</summary>
    private void MaybeStartBottomPriorityCompactions()
    {
        while (_bgBottomCompactionRunning < Options.BottomPriorityBackgroundThreads && _bottomPriorityQueue.TryDequeue(out BottomPriorityCompaction? task))
        {
            _bgBottomCompactionRunning++;
            BackgroundThreadPool.Bottom.Schedule(new BottomPriorityRun(this, task));
        }
    }

    private sealed class BottomPriorityRun(DbImpl db, BottomPriorityCompaction task) : IThreadPoolWorkItem
    {
        public void Execute()
        {
            try
            {
                db.RunBottomPriorityCompaction(task);
            }
            catch (Exception)
            {
                // Recorded as background error (or ignored for shutdown / dropped column families) by RunCompaction.
            }
        }
    }

    /// <summary>
    /// A bottom-priority thread executing a forwarded compaction (BackgroundCallCompaction with a prepicked compaction):
    /// with need_repick the intended compaction is released (ResetBottomPriCompactionIntent) and a compaction to the
    /// max output level is picked afresh (require_max_output_level).
    /// </summary>
    private void RunBottomPriorityCompaction(BottomPriorityCompaction task)
    {
        TestHooks.Invoke("DBImpl::BGWorkBottomCompaction");
        ColumnFamilyData cfd = task.Cfd;
        Compaction? c = task.Compaction;
        ulong[] snapshots = task.Snapshots;
        lock (_mutex)
        {
            if (task.NeedRepick)
            {
                // ResetBottomPriCompactionIntent
                CompactionPicker picker = cfd.CompactionState.Picker;
                try
                {
                    picker.ReleaseCompactionFiles(c, succeeded: true);
                    c = null;
                    if (!cfd.Dropped && cfd.Current is not null)
                    {
                        cfd.Current.Storage.ComputeCompactionScore();
                        if (!cfd.Options.DisableAutoCompactions && !_shuttingDown && !IsBgWorkStopped && !_bgCancellation.IsCancellationRequested
                            && _exclusiveManualCompactions == 0)
                        {
                            TestHooks.Invoke("DBImpl::BackgroundCompaction():BeforePickCompaction");
                            snapshots = SnapshotsForCompaction();
                            c = picker.PickCompaction(cfd.Current.Storage, snapshots, CurrentSnapshotChecker, requireMaxOutputLevel: true);
                            // BackgroundCompaction's repick goes through EnoughRoomForCompaction like any pick.
                            if (c is not null && !EnoughRoomForCompaction(cfd, c))
                            {
                                c = null;
                                cfd.Current.Storage.ComputeCompactionScore();
                            }
                            if (c is not null)
                            {
                                c.InputVersion = cfd.Current;
                                cfd.Current.Ref();
                            }
                        }
                    }
                    TestHooks.Invoke("DBImpl::BackgroundCompaction():AfterPickCompactionBottomPri");
                }
                catch
                {
                    // The job must not stay accounted as running (the close waits for it).
                    FinishBottomPriorityCompaction(cfd);
                    throw;
                }
                if (c is null)
                {
                    FinishBottomPriorityCompaction(cfd);
                    return;
                }
            }
        }
        SyncValueTask.GetResult(RunCompactionAsync(cfd, c, snapshots, CompactionThread.Bottom, synchronous: true));
    }

    /// <summary>Accounts a finished bottom-priority job and schedules more work. REQUIRES: mutex.</summary>
    private void FinishBottomPriorityCompaction(ColumnFamilyData cfd)
    {
        _bgBottomCompactionScheduled--;
        _bgBottomCompactionRunning--;
        _backgroundJobs--;
        if (!cfd.Dropped && cfd.Current is not null)
        {
            SchedulePendingCompaction(cfd);
        }
        MaybeStartBottomPriorityCompactions();
        MaybeScheduleCompaction();
        SignalBackgroundWork();
    }

    /// <summary>One compaction execution (BackgroundCompaction after picking).</summary>
    private sealed class CompactionRun : IThreadPoolWorkItem
    {
        private readonly DbImpl _db;
        private readonly ColumnFamilyData _cfd;
        private readonly Compaction _c;
        private readonly ulong[] _snapshots;
        private readonly CompactionThread _thread;

        public CompactionRun(DbImpl db, ColumnFamilyData cfd, Compaction c, ulong[] snapshots, CompactionThread thread)
        {
            _db = db;
            _cfd = cfd;
            _c = c;
            _snapshots = snapshots;
            _thread = thread;
        }

        public void Execute()
        {
            try
            {
                SyncValueTask.GetResult(_db.RunCompactionAsync(_cfd, _c, _snapshots, _thread, synchronous: true));
            }
            catch (Exception)
            {
                // Recorded as background error (or ignored for shutdown / dropped column families) by RunCompaction.
            }
        }
    }

    /// <summary>
    /// Runs a registered compaction to completion: trivial move (MANIFEST-only), FIFO deletion or a full
    /// <see cref="CompactionJob"/>; installs the result and releases the inputs. Errors other than shutdown / dropped
    /// column family become the background error. Rethrows the failure for manual callers.
    /// <para>
    /// Threads: automatic compactions and synchronous manual ones run with <paramref name="synchronous"/> true on the
    /// calling thread (a LOW / BOTTOM pool thread, or the caller of CompactRange / CompactFiles). The asynchronous manual
    /// path (CompactRangeAsync / CompactFilesAsync) starts it with <paramref name="synchronous"/> false on a LOW pool
    /// thread (<see cref="BackgroundThreadPool.RunAsync"/>): the only waits that then do not hold a thread are those for
    /// the <see cref="CompactionService"/>, after which the job continues on a LOW pool thread, so the local compaction,
    /// the MANIFEST write and the file deletions always run on a compaction thread, as upstream's.
    /// </para>
    /// </summary>
    private async ValueTask RunCompactionAsync(ColumnFamilyData cfd, Compaction c, ulong[] snapshots, CompactionThread thread, bool synchronous)
    {
        bool isManual = thread == CompactionThread.Manual;
        bool ok = false;
        CompactionJob? job = null;
        RemoteCompactionOutcome? remote = null;
        List<ulong>? copiedFiles = null;
        Exception? failure = null;
        long compactionStart = 0;
        // Set once the edit is handed to the MANIFEST writer: a failure after that may have left the record in the
        // MANIFEST that CURRENT names, so the new files must stay (upstream quarantines them, ErrorHandler::
        // AddFilesToQuarantine); they are removed by the full scan of a later open if the edit did not survive.
        bool editSubmitted = false;
        int jobId = 0;
        CancellationTokenSource? manualCancellation = null;
        try
        {
            // Manual compactions are also canceled by DisableManualCompaction (manual_compaction_canceled_).
            if (isManual) manualCancellation = NewManualCompactionCancellation();
            CancellationToken ct = manualCancellation?.Token ?? _bgCancellation.Token;
            TestHooks.Invoke("DBImpl::RunCompaction:Start");
            jobId = NewJobId();
            OnCompactionStarted(cfd, c, jobId);
            NotifyOnCompactionBegin(cfd, c, jobId);
            compactionStart = System.Diagnostics.Stopwatch.GetTimestamp();
            ct.ThrowIfCancellationRequested();
            var edit = new VersionEdit { ColumnFamily = cfd.Id };
            if (c.IsDeletionCompaction)
            {
                c.AddInputDeletions(edit);
            }
            else if (c.IsTrivialCopyCompaction)
            {
                // BackgroundCompaction: is_trivial_copy_compaction (FIFO kChangeTemperature with
                // allow_trivial_copy_when_change_temperature): byte copies of the inputs with the new temperature.
                copiedFiles = new List<ulong>();
                CopyTrivialCompactionFiles(cfd, c, edit, copiedFiles, jobId, ct);
            }
            else if (c.IsTrivialMove())
            {
                // Move the files to the next level without rewriting them (BackgroundCompaction trivial move branch).
                // A trivially moved round-robin size compaction advances the compact cursor too (kLevelMaxLevelSize
                // only; db_impl_compaction_flush.cc BackgroundCompaction).
                if (c.Reason == CompactionReason.LevelMaxLevelSize && cfd.Options.CompactionPri == CompactionPri.RoundRobin && c.StartLevel > 0)
                {
                    lock (_mutex) edit.CompactCursors.Add(new CompactCursor(c.StartLevel, c.InputStorage.GetNextCompactCursor(c.StartLevel, c.Inputs(0).Count)));
                }
                for (int l = 0; l < c.NumInputLevels; l++)
                {
                    if (c.Level(l) == c.OutputLevel) continue;
                    foreach (FileMetaData f in c.Inputs(l).Files)
                    {
                        edit.DeleteFile(c.Level(l), f.FileNumber);
                        edit.AddExistingFile(c.OutputLevel, f, DataFileProvenance.MovedBetweenLevelsFlag);
                    }
                }
                Interlocked.Increment(ref _statTrivialMoves);
            }
            else
            {
                // A user SST partitioner that threw while IsTrivialMove consulted it fails the job (see
                // Compaction.PartitionerFailure).
                if (c.PartitionerFailure is { } partitionerFailure)
                {
                    System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(partitionerFailure).Throw();
                }
                // InitSnapshotContext: with a snapshot checker the inputs may contain values not visible to a snapshot
                // taken after the job starts; take one so that it appears in the snapshot list.
                SnapshotChecker? checker = CurrentSnapshotChecker;
                Snapshot? jobSnapshot = null;
                ulong[] jobSnapshots = snapshots;
                // LoadSnapshots(&snapshot_seqs, &earliest_write_conflict_snapshot): the oldest transaction snapshot. A
                // write-conflict-boundary snapshot taken after the snapshot list was loaded is newer than every input
                // entry, so reading it here instead of with the list keeps every pair the conflict check can need.
                ulong earliestWriteConflict;
                lock (_mutex) earliestWriteConflict = OldestWriteConflictSnapshot();
                if (checker is not null)
                {
                    // GetSnapshotContext: the snapshot list is taken with the job snapshot, not when the compaction was
                    // picked. With a checker a snapshot taken in between may not see data committed before the job
                    // snapshot, so it must be in the list or the compaction drops the versions it reads.
                    lock (_mutex)
                    {
                        jobSnapshot = GetSnapshotImpl();
                        jobSnapshots = WithJobSnapshot(SnapshotsForCompaction(), jobSnapshot.SequenceNumber);
                    }
                }
                bool bottom = thread == CompactionThread.Bottom;
                // ProcessKeyValueCompactionWithCompactionService (no snapshot checker support in remote compaction).
                bool startedEventLogged = !c.SupportsPerKeyPlacement; // else deferred by OnCompactionStarted
                // A missing blob file repair runs locally: remote workers rebuild their input version from the MANIFEST
                // and do not receive the repair policy (upstream #15538).
                if (Options.CompactionService is { } service && checker is null && !c.SkipMissingBlobFiles)
                {
                    if (!startedEventLogged)
                    {
                        // No local job computes the placement cutoffs for a compaction handed to the service.
                        LogCompactionStartedEvent(cfd, c, jobId, null, null);
                        startedEventLogged = true;
                    }
                    remote = await TryRunRemoteCompactionAsync(service, cfd, c, jobSnapshots, jobId, bottom, synchronous, ct).ConfigureAwait(false);
                }
                if (remote is not null)
                {
                    VerifyRemoteCompactionOutputs(cfd, c, remote);
                    jobSnapshot?.Dispose();
                    c.AddInputDeletions(edit);
                    foreach (FileMetaData f in remote.Outputs) edit.AddFile(c.OutputLevel, f);
                    AddCompactCursorEdit(cfd, c, edit);
                    if (remote.Outputs.Count > 0) FileSystem.SyncDirectory(DbPaths[(int)Math.Min(c.OutputPathId, (uint)(DbPaths.Count - 1))]);
                }
                else
                {
                try
                {
                    job = new CompactionJob(this, cfd, c, jobSnapshots, NewPendingOutputFileNumber, ct)
                    {
                        SnapshotChecker = checker,
                        JobSnapshot = jobSnapshot?.SequenceNumber ?? 0,
                        EarliestWriteConflictSnapshot = earliestWriteConflict,
                        JobId = jobId,
                        // CompactionJob::LogCompaction: proximal_after_seqno / preserve_seqno_after of the started event.
                        OnTimesPrepared = startedEventLogged ? null : (proximalAfter, preserveAfter) => LogCompactionStartedEvent(cfd, c, jobId, proximalAfter, preserveAfter),
                        AcquireSubcompactionResources = n => AcquireSubcompactionResources(n, bottom),
                        ReleaseSubcompactionResources = n => ReleaseSubcompactionResources(n, bottom),
                    };
                    int activity = Monitoring.FileReadActivity.Enter(Histogram.FileReadCompactionMicros);
                    Monitoring.JobIoCounter? previousCounter = Monitoring.JobIoCounter.Enter(job.IoCounter);
                    try
                    {
                        SyncValueTask.GetResult(job.RunAsync(synchronous: true));
                    }
                    finally
                    {
                        Monitoring.JobIoCounter.Exit(previousCounter);
                        Monitoring.FileReadActivity.Exit(activity);
                    }
                }
                finally
                {
                    jobSnapshot?.Dispose();
                }
                c.AddInputDeletions(edit);
                foreach (FileMetaData f in job.Outputs) edit.AddFile(c.OutputLevel, f);
                // Per-key placement: entries too new for the last level were written to the proximal level.
                foreach (FileMetaData f in job.ProximalOutputs) edit.AddFile(c.ProximalLevel, f);
                edit.BlobFileAdditions.AddRange(job.BlobFileAdditions);
                edit.BlobFileGarbages.AddRange(job.BlobFileGarbages);
                AddCompactCursorEdit(cfd, c, edit);
                // CompactionJob::SyncOutputDirectories: the output directory, then the blob directory (cf_paths.front())
                // when new blob files were written and it is a different directory.
                int outputPath = (int)Math.Min(c.OutputPathId, (uint)(DbPaths.Count - 1));
                if (job.Outputs.Count + job.ProximalOutputs.Count > 0) FileSystem.SyncDirectory(DbPaths[outputPath]);
                if (job.BlobFileAdditions.Count > 0 && (outputPath != 0 || job.Outputs.Count + job.ProximalOutputs.Count == 0)) FileSystem.SyncDirectory(DbPaths[0]);
                }
            }
            lock (_mutex)
            {
                if (cfd.Dropped) ThrowDropped(cfd);
            }
            ct.ThrowIfCancellationRequested();
            TestHooks.Invoke("DBImpl::RunCompaction:BeforeLogAndApply");
            // From here on a failure may still have made the edit durable: leave the blob files to the obsolete-file scan.
            if (job is not null)
            {
                foreach (Blob.BlobFileBuilder blobOut in job.BlobBuilders) blobOut.Committed = true;
            }
            // The super version (and with it the write stall) is installed in the critical section that installs the
            // version (InstallSuperVersionAndScheduleWork right after LogAndApply, under the same mutex hold).
            // BackgroundCompaction: NotifyOnCompactionPreCommit before LogAndApply / CompactionJob::Install (every path:
            // FIFO deletion, trivial copy, trivial move, compaction job).
            NotifyOnCompactionPreCommit(cfd, c, job, jobId, null);
            editSubmitted = true;
            SyncValueTask.GetResult(Versions.LogAndApplyAsync(cfd, edit, synchronous: true, () => InstallSuperVersion(cfd), CancellationToken.None));
            TestHooks.Invoke("DBImpl::RunCompaction:AfterLogAndApply");
            var installed = new List<FileMetaData>(edit.NewFiles.Count);
            foreach (NewFileEntry nf in edit.NewFiles) installed.Add(nf.Meta);
            c.InstalledFiles = installed;
            if (job is not null && job.Outputs.Count > 0) MaybeReportMaxAllowedSpaceReached(BackgroundErrorReason.Compaction);
            ok = true;
            Interlocked.Increment(ref _statCompactions);
            if (remote is not null)
            {
                Interlocked.Add(ref _statCompactionBytesRead, (long)remote.BytesRead);
                Interlocked.Add(ref _statCompactionBytesWritten, (long)remote.BytesWritten);
            }
            if (job is not null)
            {
                Interlocked.Add(ref _statCompactionBytesRead, (long)job.Stats.BytesRead);
                Interlocked.Add(ref _statCompactionBytesWritten, (long)job.Stats.BytesWritten);
                Interlocked.Add(ref _statCompactionMicros, (long)job.Stats.Elapsed.TotalMicroseconds);
            }
            OnCompactionCompleted(cfd, c, job, jobId, compactionStart);
        }
        catch (OperationCanceledException e) when (isManual && !_bgCancellation.IsCancellationRequested)
        {
            failure = ManualCompactionPausedException(e);
        }
        catch (OperationCanceledException e)
        {
            failure = new RocksDbException(StatusCode.ShutdownInProgress, "Shutdown in progress: compaction aborted", StatusSubCode.None, e);
        }
        catch (RocksDbException e) when (e.Code is StatusCode.ColumnFamilyDropped or StatusCode.ShutdownInProgress || cfd.Dropped)
        {
            failure = e;
        }
        catch (ObjectDisposedException e) when (cfd.Dropped || _bgCancellation.IsCancellationRequested)
        {
            failure = new RocksDbException(StatusCode.ShutdownInProgress, "Shutdown in progress: compaction aborted", StatusSubCode.None, e);
        }
        catch (Exception e)
        {
            failure = e;
            // BackgroundCompaction: "err_reason = versions_->io_status().ok() ? kCompaction : kManifestWrite".
            SetBackgroundError(e, editSubmitted && Versions.IoStatus is not null ? BackgroundErrorReason.ManifestWrite : BackgroundErrorReason.Compaction,
                walRelated: false);
            if (!isManual)
            {
                // BackgroundCallCompaction: wait a little bit before retrying in case this is an environmental problem
                // (a retryable error is not recorded and the compaction is picked again).
                _bgCancellation.Token.WaitHandle.WaitOne(CompactionErrorRetryDelay);
            }
        }
        finally
        {
            try
            {
                manualCancellation?.Dispose();
                if (jobId != 0)
                {
                    // CompactFilesImpl: BuildCompactionJobInfo for the caller's compaction_job_info.
                    if (c.BuildJobInfo) c.JobInfo = NewCompactionJobInfo(cfd, c, job, jobId, ok ? null : failure ?? new RocksDbException(StatusCode.Incomplete, "Incomplete"));
                    try
                    {
                        // BackgroundCompaction's safety net before ReleaseCompactionFiles: OnCompactionPreCommit with the
                        // failure when the paths above did not raise it (idempotent).
                        if (!ok) NotifyOnCompactionPreCommit(cfd, c, job, jobId, failure ?? new RocksDbException(StatusCode.Incomplete, "Incomplete"));
                        NotifyOnCompactionCompleted(cfd, c, job, jobId, ok ? null : failure ?? new RocksDbException(StatusCode.Incomplete, "Incomplete"));
                    }
                    catch (Exception e) when (e is IOException or RocksDbException or ObjectDisposedException)
                    {
                    }
                }
                lock (_mutex)
                {
                    if (job is not null)
                    {
                        foreach (ulong n in job.CreatedFileNumbers) _pendingOutputs.Remove(n);
                    }
                    if (remote is not null)
                    {
                        foreach (ulong n in remote.CreatedFileNumbers) _pendingOutputs.Remove(n);
                    }
                    if (copiedFiles is not null)
                    {
                        foreach (ulong n in copiedFiles) _pendingOutputs.Remove(n);
                    }
                    cfd.CompactionState.Picker.ReleaseCompactionFiles(c, ok);
                    ReleaseCompactionRoom(c);
                    if (c.InputVersion is not null) Versions.UnrefVersion(c.InputVersion);
                    if (!cfd.Dropped && cfd.Current is not null)
                    {
                        cfd.Current.Storage.ComputeCompactionScore();
                    }
                }
                // LogAndApply can also fail before writing anything (dropped column family, a refused edit): only a MANIFEST
                // I/O error (VersionSet::io_status_) leaves the record's fate unknown.
                bool deleteOutputs = !ok && !(editSubmitted && Versions.IoStatus is not null);
                if (deleteOutputs && job is not null)
                {
                    foreach (ulong n in job.CreatedFileNumbers)
                    {
                        string path = FileNames.TableFileName(DbPaths, n, c.OutputPathId);
                        TryDeleteFile(path);
                        // The job reported its finished outputs to the SstFileManager (CompactionJob.FinishOutput).
                        Options.SstFileManager?.OnDeleteFile(path);
                    }
                }
                if (deleteOutputs && remote is not null)
                {
                    foreach (ulong n in remote.CreatedFileNumbers) TryDeleteFile(FileNames.TableFileName(DbPaths, n, c.OutputPathId));
                }
                if (deleteOutputs && copiedFiles is not null)
                {
                    foreach (ulong n in copiedFiles) TryDeleteFile(FileNames.TableFileName(DbPaths, n, c.OutputPathId));
                }
                if (job is not null)
                {
                    foreach (Blob.BlobFileBuilder blobBuilder in job.BlobBuilders)
                    {
                        // Unregisters the pending blob outputs; a job that failed before its MANIFEST write deletes its blob files.
                        ReleaseBlobOutputs(blobBuilder);
                        blobBuilder.Dispose();
                    }
                }
                try
                {
                    // Before the job is accounted as finished, so shutdown does not race with file deletion.
                    PurgeObsoleteFiles();
                }
                catch (Exception e) when (e is IOException or RocksDbException)
                {
                    // Deleting obsolete files is best effort.
                }
            }
            finally
            {
                // Always accounted, whatever the cleanup above threw (upstream has no exceptions here): a job that is
                // never accounted as finished makes the close and WaitForCompact wait forever.
                lock (_mutex)
                {
                    if (thread == CompactionThread.Bottom)
                    {
                        FinishBottomPriorityCompaction(cfd);
                    }
                    else
                    {
                        if (isManual) _manualCompactionsRunning--;
                        else _bgCompactionScheduled--;
                        _backgroundJobs--;
                        if (!cfd.Dropped) SchedulePendingCompaction(cfd);
                        MaybeStartBottomPriorityCompactions();
                        MaybeScheduleCompaction();
                        SignalBackgroundWork();
                    }
                }
            }
        }
        if (failure is not null && isManual)
        {
            if (failure is RocksDbException r) throw r.Rethrowable();
            throw RocksDbException.FromException(failure);
        }
    }

    /// <summary>
    /// Port of CompactionJob::AcquireSubcompactionResources: reserves up to <paramref name="n"/> extra compaction slots
    /// (counted in bg_compaction_scheduled_ / bg_bottom_compaction_scheduled_) for round-robin subcompactions, bounded
    /// by the free slots under the compaction limit (GetBGJobLimits). Returns the number reserved.
    /// </summary>
    private int AcquireSubcompactionResources(int n, bool bottom)
    {
        lock (_mutex)
        {
            int available = Math.Max(BgCompactionLimit() - _bgCompactionScheduled - _bgBottomCompactionScheduled, 0);
            int reserved = Math.Min(n, available);
            if (bottom) _bgBottomCompactionScheduled += reserved;
            else _bgCompactionScheduled += reserved;
            return reserved;
        }
    }

    /// <summary>Port of CompactionJob::ShrinkSubcompactionResources.</summary>
    private void ReleaseSubcompactionResources(int n, bool bottom)
    {
        lock (_mutex)
        {
            if (bottom) _bgBottomCompactionScheduled -= n;
            else _bgCompactionScheduled -= n;
            MaybeScheduleCompaction();
            SignalBackgroundWork();
        }
    }

    /// <summary>
    /// The compact-cursor part of CompactionJob::InstallCompactionResults: a leveled kRoundRobin compaction picked by
    /// size (or round-robin TTL) from L1+ records the cursor of its start level -- the smallest key of the file after
    /// its inputs in the input version's compaction-priority order -- in the version edit (persisted in the MANIFEST).
    /// Trivial moves don't run a compaction job and leave the cursor unchanged, as upstream.
    /// </summary>
    /// <summary>
    /// Port of DBImpl::CopyTrivialCompactionFiles (db_impl_compaction_flush.cc): copies each input file byte for byte
    /// (trivial_copy_buffer_size reads, IO_LOW, synced) to a new file number with the compaction's output temperature,
    /// and replaces the input by the copy at the same level in <paramref name="edit"/>. The copy keeps the input's
    /// metadata (boundaries, seqnos, unique id, oldest ancestor time, file creation time, ...) with a new DB ownership
    /// start time and the "temperature copied" provenance flag, the compaction's
    /// epoch number and its own file checksum. <paramref name="created"/> receives the new file numbers (pending
    /// outputs). Each copy is reported like a compaction output (NotifyTableFileCreationStarted, then
    /// LogAndNotifyTableFileCreationFinished with the input's table properties, or with the failure).
    /// </summary>
    private void CopyTrivialCompactionFiles(ColumnFamilyData cfd, Compaction c, VersionEdit edit, List<ulong> created, int jobId, CancellationToken ct)
    {
        int bufferSize = (int)Math.Clamp(c.Options.CompactionOptionsFifo.TrivialCopyBufferSize, 1UL, 64UL << 20);
        byte[] buffer = RocksArrayPool<byte>.Shared.Rent(bufferSize);
        try
        {
            Temperature temperature = c.GetOutputTemperature(isProximalLevel: false);
            foreach (FileMetaData input in c.Inputs(0).Files)
            {
                ct.ThrowIfCancellationRequested();
                ulong number = NewPendingOutputFileNumber();
                created.Add(number);
                string inPath = FileNames.TableFileName(DbPaths, input.FileNumber, input.PathId);
                string outPath = FileNames.TableFileName(DbPaths, number, c.OutputPathId);
                byte[] checksum;
                string checksumFunc;
                NotifyOnTableFileCreationStarted(cfd, jobId, outPath, TableFileCreationReason.Compaction);
                try
                {
                    using (Env.ISequentialFile src = FileSystem.OpenSequential(inPath))
                    using (Env.IWritableFile dst = FileChecksumHelper.CreateWritable(FileSystem, outPath, TableFileWriteOptions(Env.IoPriority.Low)))
                    {
                        int n;
                        while ((n = src.Read(buffer.AsSpan(0, bufferSize))) > 0) dst.Append(buffer.AsSpan(0, n));
                        dst.Sync();
                        (checksum, checksumFunc) = FileChecksumHelper.GetChecksum(dst);
                    }
                }
                catch (Exception e) when (e is IOException or RocksDbException)
                {
                    // unfinished_out_fname: the creation event of the copy that failed, with an empty FileDescriptor.
                    NotifyOnTableFileNotKept(cfd, jobId, outPath, 0, TableFileCreationReason.Compaction, e);
                    throw;
                }
                FileMetaData copy = input.Clone();
                copy.FileNumber = number;
                copy.PathId = c.OutputPathId;
                copy.MarkedForCompaction = false;
                copy.Temperature = temperature;
                // CopyTrivialCompactionFiles: the copy is a new file for this DB to hold, but has the same contents (and
                // file_creation_time) as the input.
                copy.DbOwnershipStartTime = (ulong)DateTimeOffset.UtcNow.ToUnixTimeSeconds();
                copy.DataFileProvenance = input.DataFileProvenance | DataFileProvenance.TemperatureChangedByCopyFlag;
                copy.EpochNumber = c.MinInputFileEpochNumber();
                copy.FileChecksum = checksum;
                copy.FileChecksumFuncName = checksumFunc;
                edit.DeleteFile(c.StartLevel, input.FileNumber);
                edit.AddFile(c.StartLevel, copy);
                if (HasListeners)
                {
                    NotifyOnTableFileCreated(cfd, jobId, outPath, copy.FileSize, TableFileCreationReason.Compaction, null, TryGetTableProperties(cfd, input));
                }
            }
            FileSystem.SyncDirectory(DbPaths[(int)Math.Min(c.OutputPathId, (uint)(DbPaths.Count - 1))]);
        }
        finally
        {
            RocksArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private void AddCompactCursorEdit(ColumnFamilyData cfd, Compaction c, VersionEdit edit)
    {
        if ((c.Reason is CompactionReason.LevelMaxLevelSize or CompactionReason.RoundRobinTtl) && cfd.Options.CompactionPri == CompactionPri.RoundRobin
            && c.StartLevel > 0)
        {
            lock (_mutex) edit.CompactCursors.Add(new CompactCursor(c.StartLevel, c.InputStorage.GetNextCompactCursor(c.StartLevel, c.Inputs(0).Count)));
        }
    }

    /// <summary>Ingestion started: no new compaction is picked until it finishes (num_running_ingest_file_).</summary>
    private void BeginIngestion()
    {
        lock (_mutex) _ingestionsRunning++;
    }

    private void EndIngestion()
    {
        lock (_mutex)
        {
            _ingestionsRunning--;
            MaybeScheduleCompaction();
            SignalBackgroundWork();
        }
    }

    /// <summary>True if a running compaction of <paramref name="cfd"/> writes to <paramref name="level"/> within the user key range.</summary>
    internal bool RangeOverlapsRunningCompaction(ColumnFamilyData cfd, ReadOnlySpan<byte> smallestUserKey, ReadOnlySpan<byte> largestUserKey, int level,
        bool rangeLimitExclusive)
    {
        lock (_mutex) return cfd.CompactionState.Picker.RangeOverlapWithCompaction(smallestUserKey, largestUserKey, level, rangeLimitExclusive);
    }

    internal ulong NewPendingOutputFileNumber()
    {
        ulong n = Versions.NewFileNumber();
        lock (_mutex) _pendingOutputs.Add(n);
        return n;
    }

    // ---------------------------------------------------------------------------------------------------------
    // manual compaction

    /// <summary>
    /// Port of DBImpl::CompactRange / CompactRangeInternal: flushes the memtable, then compacts every level that
    /// overlaps [<paramref name="begin"/>, <paramref name="end"/>] (null = unbounded) down to the last level
    /// (leveled), all files together (universal) or runs the FIFO picker; finally optionally moves the result to
    /// <see cref="CompactRangeOptions.TargetLevel"/> (change_level).
    /// </summary>
    public async ValueTask CompactRangeAsync(ColumnFamilyData cfd, byte[]? begin, byte[]? end, CompactRangeOptions options, bool synchronous,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        ThrowIfDisposed();
        if (_readOnly) ThrowReadOnly();
        if (options.TargetPathId >= DbPaths.Count) ThrowHelper.InvalidArgument("Invalid target path ID");
        CompactionStyle style = cfd.Options.CompactionStyle;
        if (options.ChangeLevel && style == CompactionStyle.Fifo) ThrowHelper.NotSupported("FIFO compaction does not support change_level.");
        if (style == CompactionStyle.None) ThrowHelper.NotSupported("Compaction style None does not support CompactRange");
        if (options.SkipMissingBlobFiles && style == CompactionStyle.Fifo)
        {
            ThrowHelper.NotSupported("FIFO compaction does not support missing blob file repair.");
        }
        ThrowIfManualCompactionPaused();

        // CompactRangeInternal: update full_history_ts_low if it's set.
        if (options.FullHistoryTsLow is { Length: > 0 } tsLow)
        {
            if (begin is not null || end is not null) ThrowHelper.InvalidArgument("Cannot specify compaction range with full_history_ts_low");
            await IncreaseFullHistoryTsLowAsync(cfd, tsLow.ToArray(), synchronous, cancellationToken).ConfigureAwait(false);
        }

        // DBImpl::CompactRange: with user-defined timestamps the bounds are user keys without a timestamp;
        // MaybeAddTimestampsToRange(exclusive_end = false) gives the begin key the maximum timestamp and the end key the
        // minimum one, so every version of both keys is inside the range.
        if (cfd.TimestampSize != 0)
        {
            if (begin is not null) begin = AddTimestamp(cfd, begin, max: true);
            if (end is not null) end = AddTimestamp(cfd, end, max: false);
        }

        // Flush first, unless there is nothing in memory (flushing takes write-leadership, which a writer waiting on a
        // write stop holds; skipping the no-op flush lets a manual compaction resolve the stop).
        bool flushNeeded;
        lock (_mutex) flushNeeded = !cfd.Mem.IsEmpty || cfd.Imm.Count > 0;
        if (flushNeeded && begin is not null && end is not null && cfd.TimestampSize == 0)
        {
            // CompactRangeInternal: with both bounds, flush only if the memtables overlap the range
            // (ColumnFamilyData::RangesOverlapWithMemtables, inclusive limit). Column families with user-defined
            // timestamps always flush here.
            SuperVersion sv = GetReferencedSuperVersion(cfd);
            try
            {
                flushNeeded = RangeOverlapsWithMemtables(cfd, sv, begin, end);
            }
            finally
            {
                ReturnSuperVersion(sv);
            }
        }
        if (flushNeeded) await FlushColumnFamilyAsync(cfd, wait: true, FlushReason.ManualCompaction, synchronous, cancellationToken).ConfigureAwait(false);

        bool exclusive = options.ExclusiveManualCompaction;
        TestHooks.Invoke("DBImpl::CompactRange:AfterFlush");
        if (exclusive) await BeginExclusiveManualAsync(synchronous, cancellationToken).ConfigureAwait(false);
        try
        {
            int finalOutputLevel = -1;
            if (style == CompactionStyle.Universal && cfd.NumLevels > 1)
            {
                // Always compact all files together.
                finalOutputLevel = cfd.NumLevels - 1;
                if (cfd.Options.AllowIngestBehind) finalOutputLevel--;
                await RunManualCompactionAsync(cfd, CompactionPicker.CompactAllLevels, finalOutputLevel, options, null, null, false, ulong.MaxValue,
                    synchronous, cancellationToken).ConfigureAwait(false);
            }
            else if (style == CompactionStyle.Fifo)
            {
                finalOutputLevel = 0;
                await RunManualCompactionAsync(cfd, 0, 0, options, begin, end, false, ulong.MaxValue, synchronous, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                int firstOverlappedLevel = -1;
                SuperVersion sv = GetReferencedSuperVersion(cfd);
                try
                {
                    VersionStorageInfo vs = sv.Current.Storage;
                    // Might need to query the partitioner
                    SstPartitioner? partitioner = null;
                    if (cfd.Options.SstPartitionerFactory is { } partitionerFactory && begin is not null && end is not null)
                    {
                        // Small lies about compaction range (output level unknown).
                        partitioner = partitionerFactory.CreatePartitioner(new SstPartitionerContext(IsFullCompaction: false, IsManualCompaction: true,
                            OutputLevel: -1, begin, end));
                    }
                    for (int level = 0; level < vs.NumNonEmptyLevels; level++)
                    {
                        bool overlap = true;
                        // Whether to look at specific keys within files for overlap with the compaction range, other
                        // than the largest and smallest keys of the files known in the version metadata.
                        bool checkOverlapWithinFile = false;
                        if (begin is not null && end is not null)
                        {
                            // Typically checking overlap within files in this case (WART upstream: not in one-sided
                            // bound cases). With user-defined timestamps the managed port keeps the file-level check.
                            checkOverlapWithinFile = cfd.TimestampSize == 0;
                            // Especially if the partitioner is new, the manual compaction might be used to enforce the
                            // partitioning: checking overlap within files could miss files that straddle a partition
                            // boundary inside the range (file "001".."111", range ["011", "101"], boundary "100"), so
                            // file-level overlap is used whenever the range contains a boundary. Hypothetical trivial
                            // move query: `begin` and `end` are both INCLUSIVE bounds here.
                            if (partitioner is not null && !partitioner.CanDoTrivialMove(begin, end)) checkOverlapWithinFile = false;
                        }
                        if (checkOverlapWithinFile && !TryOverlapWithLevelIterator(cfd, vs, begin!, end!, level, out overlap))
                        {
                            checkOverlapWithinFile = false;
                        }
                        if (!checkOverlapWithinFile) overlap = vs.OverlapInLevel(level, begin, begin is not null, end, end is not null);
                        if (overlap)
                        {
                            firstOverlappedLevel = level;
                            break;
                        }
                    }
                }
                finally
                {
                    ReturnSuperVersion(sv);
                }
                if (firstOverlappedLevel != -1)
                {
                    if (style == CompactionStyle.Universal)
                    {
                        await RunManualCompactionAsync(cfd, firstOverlappedLevel, firstOverlappedLevel, options, begin, end, true, ulong.MaxValue,
                            synchronous, cancellationToken).ConfigureAwait(false);
                        finalOutputLevel = firstOverlappedLevel;
                    }
                    else
                    {
                        ulong nextFileNumber = Versions.CurrentNextFileNumber;
                        // Start compaction from `first_overlapped_level`, one level down at a time, until output level >=
                        // max_overlapped_level.
                        int level = firstOverlappedLevel;
                        finalOutputLevel = level;
                        bool dynamic = cfd.Options.LevelCompactionDynamicLevelBytes;
                        while (true)
                        {
                            // Always allow L0 -> L1 compaction
                            if (level > 0)
                            {
                                if (dynamic)
                                {
                                    if (finalOutputLevel + 1 == cfd.NumLevels) break;
                                }
                                else
                                {
                                    int nonEmpty;
                                    lock (_mutex) nonEmpty = cfd.Current.Storage.NumNonEmptyLevels;
                                    if (finalOutputLevel + 1 >= nonEmpty) break;
                                }
                            }
                            int outputLevel = level + 1;
                            if (dynamic && level == 0) outputLevel = CompactionPicker.CompactToBaseLevel;
                            int baseLevel = await RunManualCompactionAsync(cfd, level, outputLevel, options, begin, end, false, ulong.MaxValue,
                                synchronous, cancellationToken).ConfigureAwait(false);
                            if (outputLevel == CompactionPicker.CompactToBaseLevel)
                            {
                                if (baseLevel <= 0)
                                {
                                    lock (_mutex) baseLevel = Math.Max(1, cfd.Current.Storage.BaseLevel);
                                }
                                level = baseLevel;
                            }
                            else
                            {
                                ++level;
                            }
                            finalOutputLevel = level;
                        }
                        // bottommost level intra-level compaction
                        bool hasFilter = cfd.Options.CompactionFilter is not null || cfd.Options.CompactionFilterFactory is not null;
                        if (options.SkipMissingBlobFiles
                            || (options.BottommostLevelCompaction == BottommostLevelCompaction.IfHaveCompactionFilter && hasFilter)
                            || options.BottommostLevelCompaction is BottommostLevelCompaction.ForceOptimized or BottommostLevelCompaction.Force)
                        {
                            // Use `next_file_number` as `max_file_num_to_ignore` to avoid rewriting newly compacted files
                            // during repair, kForceOptimized, or kIfHaveCompactionFilter with compaction filter set.
                            ulong ignore = options.BottommostLevelCompaction == BottommostLevelCompaction.Force ? ulong.MaxValue : nextFileNumber;
                            await RunManualCompactionAsync(cfd, finalOutputLevel, finalOutputLevel, options, begin, end, true, ignore,
                                synchronous, cancellationToken).ConfigureAwait(false);
                        }
                    }
                }
            }
            if (options.ChangeLevel && finalOutputLevel >= 0)
            {
                await ReFitLevelAsync(cfd, finalOutputLevel, options.TargetLevel, exclusive, synchronous, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (exclusive) EndExclusiveManual();
        }
    }

    /// <summary>
    /// Port of ColumnFamilyData::RangesOverlapWithMemtables for one user key range [<paramref name="start"/>,
    /// <paramref name="limit"/>] (limit inclusive, no user-defined timestamps): true if a memtable of
    /// <paramref name="sv"/> holds a key in the range or a range tombstone intersecting it.
    /// </summary>
    private static bool RangeOverlapsWithMemtables(ColumnFamilyData cfd, SuperVersion sv, byte[] start, byte[] limit)
    {
        Comparator ucmp = cfd.UserComparator;
        byte[] seek = MakeInternalKey(start, DbFormat.MaxSequenceNumber, DbFormat.ValueTypeForSeek);
        if (Overlaps(sv.Mem)) return true;
        foreach (MemTable m in sv.Imm)
        {
            if (Overlaps(m)) return true;
        }
        return false;

        bool Overlaps(MemTable mem)
        {
            if (mem.IsEmpty) return false;
            MemTableIterator it = mem.NewIterator();
            it.Seek(seek);
            if (it.Valid && ucmp.Compare(DbFormat.ExtractUserKey(it.Key), limit) <= 0) return true;
            if (mem.NumRangeDeletes == 0) return false;
            // RangeDelAggregator::IsRangeOverlapped: a tombstone [ts, te) with ts <= limit and start < te.
            FragmentedRangeTombstoneList list = mem.GetFragmentedRangeTombstones();
            for (int i = 0; i < list.Count; i++)
            {
                if (ucmp.Compare(list.GetStart(i), limit) > 0) break; // fragments are ordered by start key
                if (ucmp.Compare(start, list.GetEnd(i)) < 0) return true;
            }
            return false;
        }
    }

    /// <summary>Blocks automatic compaction scheduling and waits for running automatic compactions (exclusive_manual_compaction).</summary>
    private async ValueTask BeginExclusiveManualAsync(bool synchronous, CancellationToken cancellationToken)
    {
        lock (_mutex) _exclusiveManualCompactions++;
        try
        {
            while (true)
            {
                Task wait;
                lock (_mutex)
                {
                    if (_bgCompactionScheduled + _bgBottomCompactionScheduled == 0) return;
                    wait = _bgSignal.Task;
                }
                if (synchronous) wait.Wait(cancellationToken);
                else await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch
        {
            EndExclusiveManual();
            throw;
        }
    }

    private void EndExclusiveManual()
    {
        lock (_mutex)
        {
            _exclusiveManualCompactions--;
            MaybeScheduleCompaction();
            SignalBackgroundWork();
        }
    }

    private static byte[] MakeInternalKey(ReadOnlySpan<byte> userKey, ulong seq, EntryType type)
    {
        var k = new byte[userKey.Length + DbFormat.InternalKeyFooterSize];
        DbFormat.AppendInternalKey(k, userKey, seq, type);
        return k;
    }

    /// <summary>
    /// Port of DBImpl::RunManualCompaction: repeatedly picks (PickCompactionForCompactRange) and runs compactions of
    /// [begin, end] from <paramref name="inputLevel"/> to <paramref name="outputLevel"/> until the range is covered,
    /// waiting for conflicting compactions. Returns the base level used when <paramref name="outputLevel"/> is
    /// <see cref="CompactionPicker.CompactToBaseLevel"/> (else -1).
    /// </summary>
    private async ValueTask<int> RunManualCompactionAsync(ColumnFamilyData cfd, int inputLevel, int outputLevel, CompactRangeOptions options,
        byte[]? begin, byte[]? end, bool disallowTrivialMove, ulong maxFileNumToIgnore, bool synchronous, CancellationToken cancellationToken)
    {
        byte[]? beginKey = begin is null ? null : MakeInternalKey(begin, DbFormat.MaxSequenceNumber, DbFormat.ValueTypeForSeek);
        byte[]? endKey = end is null ? null : MakeInternalKey(end, 0, 0);
        int baseLevel = -1;
        while (true)
        {
            Compaction? c = null;
            byte[]? compactionEnd = null;
            ulong[] snapshots = [];
            while (true)
            {
                Task wait;
                lock (_mutex)
                {
                    if (_shuttingDown || _bgCancellation.IsCancellationRequested || IsDisposed)
                        throw new RocksDbException(StatusCode.ShutdownInProgress, "Shutdown in progress");
                    if (IsBgWorkStopped && ErrorHandler.BgError is { } e) ThrowBackgroundError(e);
                    if (cfd.Dropped) ThrowDropped(cfd);
                    // DisableManualCompaction(): fail with Incomplete(kManualCompactionPaused) instead of starting.
                    if (_manualCompactionPaused > 0) throw ManualCompactionPausedException(null);
                    bool conflict = _ingestionsRunning > 0;
                    if (!conflict)
                    {
                        c = cfd.CompactionState.Picker.PickCompactionForCompactRange(cfd.Current.Storage, inputLevel, outputLevel,
                            options.MaxSubcompactions, beginKey, endKey, out compactionEnd, out conflict, maxFileNumToIgnore,
                            disallowTrivialMove || options.TrimTs is not null || options.SkipMissingBlobFiles, options.TargetPathId);
                    }
                    if (!conflict)
                    {
                        // BackgroundCompaction, manual branch: "First check if we have enough room to do the compaction";
                        // without room the files are released and the manual compaction ends with CompactionTooLarge.
                        // (The reservation is released by the job, like for automatic compactions.)
                        if (c is not null && !EnoughRoomForCompaction(cfd, c))
                        {
                            throw new RocksDbException(StatusCode.CompactionTooLarge, "Compaction too large");
                        }
                        if (c is not null)
                        {
                            c.BlobGarbageCollectionPolicy = options.BlobGarbageCollectionPolicy;
                            c.TrimTs = options.TrimTs;
                            c.SkipMissingBlobFiles = options.SkipMissingBlobFiles;
                            c.MaxSubcompactions = options.MaxSubcompactions;
                            c.BlobGarbageCollectionAgeCutoffOverride = options.BlobGarbageCollectionAgeCutoff;
                            c.InputVersion = cfd.Current;
                            cfd.Current.Ref();
                            snapshots = SnapshotsForCompaction();
                            _manualCompactionsRunning++;
                            _backgroundJobs++;
                        }
                        break;
                    }
                    if (_shuttingDown) throw new RocksDbException(StatusCode.ShutdownInProgress, "Shutdown in progress");
                    wait = _bgSignal.Task;
                }
                if (synchronous) wait.Wait(cancellationToken);
                else await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            if (c is null) return baseLevel;
            if (outputLevel == CompactionPicker.CompactToBaseLevel) baseLevel = c.OutputLevel;
            if (synchronous)
            {
                SyncValueTask.GetResult(RunCompactionAsync(cfd, c, snapshots, CompactionThread.Manual, synchronous: true));
            }
            else
            {
                await new ManualRun(this, cfd, c, snapshots).StartAsync().ConfigureAwait(false);
            }
            if (compactionEnd is null) return baseLevel;
            beginKey = compactionEnd;
        }
    }

    private sealed class ManualRun(DbImpl db, ColumnFamilyData cfd, Compaction c, ulong[] snapshots)
    {
        public ValueTask RunAsync() => db.RunCompactionAsync(cfd, c, snapshots, CompactionThread.Manual, synchronous: false);

        /// <summary>
        /// Runs the compaction on the LOW pool. The compaction is registered (input files, counters) before this is
        /// called and only the job releases that, so when no pool thread can be started it runs from the calling flow.
        /// </summary>
        public Task StartAsync()
        {
            try
            {
                return BackgroundThreadPool.Low.RunAsync(static s => ((ManualRun)s!).RunAsync(), this);
            }
            catch (Exception e) when (e is OutOfMemoryException or ThreadStartException or InvalidOperationException)
            {
                return RunAsync().AsTask();
            }
        }
    }

    /// <summary>
    /// Port of DBImpl::CompactFiles / CompactFilesImpl: compacts the given table files (by number; the picker adds the
    /// files a valid compaction also needs) into <paramref name="outputLevel"/> as one manual compaction, or moves them
    /// there with <see cref="CompactFilesOptions.AllowTrivialMove"/>. Fails with InvalidArgument for bad inputs and
    /// Aborted when a needed file is being compacted. Returns the full paths of the files added to the output level.
    /// </summary>
    public async ValueTask<List<string>> CompactFilesAsync(ColumnFamilyData cfd, CompactFilesOptions options, IEnumerable<ulong> inputFileNumbers,
        int outputLevel, bool synchronous, CancellationToken cancellationToken) =>
        (await CompactFilesWithJobInfoAsync(cfd, options, inputFileNumbers, outputLevel, synchronous, cancellationToken).ConfigureAwait(false)).OutputFiles;

    /// <summary>
    /// <see cref="CompactFilesAsync"/> also returning the job's CompactionJobInfo (the compaction_job_info output of
    /// DB::CompactFiles, BuildCompactionJobInfo). With an SstFileManager, the compaction is refused with
    /// CompactionTooLarge (COMPACTION_CANCELLED) when there is not enough room for it (EnoughRoomForCompaction).
    /// </summary>
    public async ValueTask<(List<string> OutputFiles, CompactionJobInfo? JobInfo)> CompactFilesWithJobInfoAsync(ColumnFamilyData cfd,
        CompactFilesOptions options, IEnumerable<ulong> inputFileNumbers, int outputLevel, bool synchronous, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(inputFileNumbers);
        ThrowIfDisposed();
        if (_readOnly) ThrowReadOnly();
        cancellationToken.ThrowIfCancellationRequested();
        var inputSet = new HashSet<ulong>(inputFileNumbers);
        Compaction c;
        ulong[] snapshots;
        lock (_mutex)
        {
            if (_shuttingDown || _bgCancellation.IsCancellationRequested) throw new RocksDbException(StatusCode.ShutdownInProgress, "Shutdown in progress");
            if (cfd.Dropped) ThrowDropped(cfd);
            if (_manualCompactionPaused > 0) throw ManualCompactionPausedException(null);
            int outputPathId = options.OutputPathId;
            if (outputPathId < 0)
            {
                if (DbPaths.Count == 1) outputPathId = 0;
                else ThrowHelper.NotSupported("Automatic output path selection is not yet supported in CompactFiles()");
            }
            else if (outputPathId >= DbPaths.Count)
            {
                ThrowHelper.InvalidArgument("Invalid output path ID");
            }
            if ((Options.AllowIngestBehind || cfd.Options.CfAllowIngestBehind) && outputLevel >= cfd.NumLevels - 1)
            {
                ThrowHelper.InvalidArgument("Exceed the maximum output level defined by the current compaction algorithm with ingest_behind --- " +
                                            (cfd.NumLevels - 1).ToString(CultureInfo.InvariantCulture));
            }
            CompactionPicker picker = cfd.CompactionState.Picker;
            VersionStorageInfo vstorage = cfd.Current.Storage;
            List<CompactionInputFiles> inputs = picker.SanitizeAndConvertCompactionInputFiles(inputSet, outputLevel, vstorage, cfd.Name);
            foreach (CompactionInputFiles input in inputs)
            {
                if (CompactionPicker.AreFilesInCompaction(input.Files))
                {
                    throw new RocksDbException(StatusCode.Aborted, "Operation aborted: Some of the necessary compaction input files are already being compacted");
                }
            }
            // First check if we have enough room to do the compaction (EnoughRoomForCompaction with the input files).
            ulong reservedRoom = 0;
            if (Options.SstFileManager is { } sfm)
            {
                foreach (CompactionInputFiles input in inputs)
                {
                    foreach (FileMetaData f in input.Files) reservedRoom += f.FileSize;
                }
                if (!sfm.EnoughRoomForCompaction(reservedRoom, DbPaths[0], ErrorHandler.BgError))
                {
                    Stats?.RecordTick(Ticker.CompactionCancelled);
                    LogWarn("[" + cfd.Name + "] Cancelled compaction because not enough room");
                    throw new RocksDbException(StatusCode.CompactionTooLarge, "Compaction too large");
                }
            }
            try
            {
                c = picker.PickCompactionForCompactFiles(vstorage, inputs, outputLevel, (uint)outputPathId, options.OutputFileSizeLimit, options.Compression,
                    options.OutputTemperatureOverride, options.MaxSubcompactions,
                    // CompactFilesImpl: no trivial move with a compaction_service (it expects every compaction to go through CompactionJob).
                    options.AllowTrivialMove && Options.CompactionService is null);
            }
            catch
            {
                if (Options.SstFileManager is { } reserved) reserved.OnCompactionCompletion(reservedRoom);
                throw;
            }
            // Released by the job (SstFileManagerImpl::OnCompactionCompletion).
            if (Options.SstFileManager is not null) _sfmReservedCompactions[c] = reservedRoom;
            c.BuildJobInfo = true;
            c.InputVersion = cfd.Current;
            cfd.Current.Ref();
            snapshots = SnapshotsForCompaction();
            _manualCompactionsRunning++;
            _backgroundJobs++;
        }
        if (synchronous)
        {
            SyncValueTask.GetResult(RunCompactionAsync(cfd, c, snapshots, CompactionThread.Manual, synchronous: true));
        }
        else
        {
            // Not cancellable once registered: the compaction must run (or fail) to release its input files.
            await new ManualRun(this, cfd, c, snapshots).StartAsync().ConfigureAwait(false);
        }
        var names = new List<string>();
        if (c.InstalledFiles is { } files)
        {
            foreach (FileMetaData f in files) names.Add(FileNames.TableFileName(DbPaths, f.FileNumber, f.PathId));
        }
        return (names, c.JobInfo);
    }

    /// <summary>Port of DBImpl::FindMinimumEmptyLevelFitting. REQUIRES: mutex.</summary>
    private static int FindMinimumEmptyLevelFitting(VersionStorageInfo vs, int level)
    {
        int minimumLevel = level;
        for (int i = level - 1; i > 0; --i)
        {
            // stop if level i is not empty
            if (vs.NumLevelFiles(i) > 0) break;
            // stop if level i is too small (cannot fit the level files)
            if (vs.MaxBytesForLevel(i) < vs.NumLevelBytes(level)) break;
            minimumLevel = i;
        }
        return minimumLevel;
    }

    /// <summary>
    /// Port of DBImpl::ReFitLevel: moves all files of <paramref name="level"/> to <paramref name="targetLevel"/> (-1 =
    /// the minimum empty level that fits) with a MANIFEST-only edit, after waiting for running compactions.
    /// </summary>
    private async ValueTask ReFitLevelAsync(ColumnFamilyData cfd, int level, int targetLevel, bool alreadyExclusive, bool synchronous,
        CancellationToken cancellationToken)
    {
        if (targetLevel >= cfd.NumLevels) ThrowHelper.InvalidArgument("Target level exceeds number of levels");
        // DBImpl::CompactRange: DisableManualCompaction + PauseBackgroundWork around ReFitLevel, so that no other
        // manual or automatic compaction runs on the files while they move (concurrent manual compactions fail with
        // Incomplete(kManualCompactionPaused)). Flushes are not paused: they only add level-0 files with newer epoch
        // numbers, and the refit range is registered below like upstream's RegisterCompaction.
        await DisableManualCompactionAsync(synchronous, cancellationToken).ConfigureAwait(false);
        try
        {
            if (!alreadyExclusive) await BeginExclusiveManualAsync(synchronous, cancellationToken).ConfigureAwait(false);
            try
            {
                await ReFitLevelPausedAsync(cfd, level, targetLevel, synchronous, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                if (!alreadyExclusive) EndExclusiveManual();
            }
        }
        finally
        {
            EnableManualCompaction();
        }
    }

    private bool _refittingLevel; // refitting_level_. Guarded by mutex.

    /// <summary>
    /// DBImpl::ReFitLevel with background work paused: waits for running compactions, validates the move, registers a
    /// kRefitLevel compaction over the files (marks them being compacted, so no compaction picked while LogAndApply has
    /// released the mutex takes them) and applies the MANIFEST-only edit.
    /// </summary>
    private async ValueTask ReFitLevelPausedAsync(ColumnFamilyData cfd, int level, int targetLevel, bool synchronous, CancellationToken cancellationToken)
    {
        Compaction? c = null;
        var edit = new VersionEdit { ColumnFamily = cfd.Id };
        while (true)
        {
            Task wait;
            lock (_mutex)
            {
                // PauseBackgroundWork: wait until no other compaction runs (the files must not be in a compaction).
                if (_bgCompactionScheduled + _bgBottomCompactionScheduled == 0 && _manualCompactionsRunning == 0)
                {
                    c = PrepareReFitLevel(cfd, level, targetLevel, edit);
                    if (c is null) return;
                    break;
                }
                wait = _bgSignal.Task;
            }
            if (synchronous) wait.Wait(cancellationToken);
            else await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        TestHooks.Invoke("DBImpl::ReFitLevel:PostRegisterCompaction");
        try
        {
            await Versions.LogAndApplyAsync(cfd, edit, synchronous, () => InstallSuperVersion(cfd), CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            lock (_mutex)
            {
                c.MarkFilesBeingCompacted(false);
                cfd.CompactionState.Picker.UnregisterCompaction(c);
                _refittingLevel = false;
                MaybeScheduleCompaction();
            }
        }
    }

    /// <summary>
    /// The checks of DBImpl::ReFitLevel and its RegisterCompaction: fills <paramref name="edit"/> and returns the
    /// registered compaction, or null when there is nothing to move. Throws NotSupported / Aborted like upstream.
    /// REQUIRES: mutex.
    /// </summary>
    private Compaction? PrepareReFitLevel(ColumnFamilyData cfd, int level, int targetLevel, VersionEdit edit)
    {
        VersionStorageInfo vs = cfd.Current.Storage;
        if (vs.NumLevelFiles(level) == 0) return null;
        // only allow one thread refitting
        if (_refittingLevel) ThrowHelper.NotSupported("another thread is refitting");
        int toLevel = targetLevel < 0 ? FindMinimumEmptyLevelFitting(vs, level) : targetLevel;
        if (toLevel == level) return null;
        CompactionPicker picker = cfd.CompactionState.Picker;
        var input = new CompactionInputFiles(level, new List<FileMetaData>(vs.LevelFiles(level).ToArray()));
        picker.GetRange(input, out byte[] smallest, out byte[] largest);
        ReadOnlySpan<byte> smallestUser = DbFormat.ExtractUserKey(smallest);
        ReadOnlySpan<byte> largestUser = DbFormat.ExtractUserKey(largest);
        int from, to;
        if (toLevel > level)
        {
            if (level == 0) ThrowHelper.NotSupported("Cannot change from level 0 to other levels.");
            from = level + 1;
            to = toLevel;
        }
        else
        {
            if (toLevel == 0 && input.Count > 1)
            {
                throw new RocksDbException(StatusCode.Aborted,
                    "Moving more than 1 file from non-L0 to L0 is not allowed as it does not bring any benefit to read nor write throughput.");
            }
            from = toLevel;
            to = level - 1;
        }
        // Check levels are empty for a trivial move
        for (int l = from; l <= to; l++)
        {
            if (vs.NumLevelFiles(l) > 0) ThrowHelper.NotSupported("Levels between source and target are not empty for a move.");
            if (picker.RangeOverlapWithCompaction(smallestUser, largestUser, l, rangeLimitExclusive: false))
            {
                ThrowHelper.NotSupported("Levels between source and target will have some ongoing compaction's output.");
            }
        }
        foreach (FileMetaData f in input.Files)
        {
            // The files must not be in a compaction (upstream guarantees it with PauseBackgroundWork).
            if (f.BeingCompacted) ThrowHelper.NotSupported("Files of the refit level are being compacted.");
            edit.DeleteFile(level, f.FileNumber);
            edit.AddExistingFile(toLevel, f, DataFileProvenance.MovedBetweenLevelsFlag);
        }
        ColumnFamilyOptions o = cfd.Options;
        var c = new Compaction(vs, o, [input], toLevel, CompactionPicker.MaxFileSizeForLevel(o, toLevel, vs.BaseLevel), long.MaxValue, 0,
            o.Compression, new List<FileMetaData>(), CompactionReason.RefitLevel, -1, l0FilesMightOverlap: false, isManual: false);
        picker.RegisterCompaction(c);
        _refittingLevel = true;
        return c;
    }

    /// <summary>Waits until no compaction is running or pending (test/diagnostic helper, like TEST_WaitForCompact).</summary>
    internal async ValueTask WaitForCompactAsync(bool synchronous, CancellationToken cancellationToken)
    {
        while (true)
        {
            Task wait;
            lock (_mutex)
            {
                // DBImpl::WaitForCompact (default options): ShutdownInProgress once shutdown began; a background error
                // of any severity (also a soft one, also while jobs still run) ends the wait and is returned.
                if (_shuttingDown) throw new RocksDbException(StatusCode.ShutdownInProgress, "Shutdown in progress");
                if (ErrorHandler.BgError is { } e) ThrowBackgroundError(e);
                bool pending = false;
                if (_compactionsEnabled)
                {
                    foreach (ColumnFamilyData cfd in Versions.ColumnFamilies)
                    {
                        if (!cfd.Options.DisableAutoCompactions && cfd.CompactionState.Picker.NeedsCompaction(cfd.Current.Storage)) pending = true;
                    }
                }
                if (_bgCompactionScheduled + _bgBottomCompactionScheduled == 0 && _manualCompactionsRunning == 0 && _runningFlushes == 0 && _flushQueue.Count == 0 && !AtomicFlushPending && !pending) return;
                if (pending) MaybeScheduleCompaction();
                if (_bgCompactionScheduled + _bgBottomCompactionScheduled == 0 && _manualCompactionsRunning == 0 && _runningFlushes == 0 && _flushQueue.Count == 0 && !AtomicFlushPending)
                {
                    // Pending work that cannot be scheduled (e.g. picker found nothing to do).
                    return;
                }
                wait = _bgSignal.Task;
            }
            if (synchronous) wait.Wait(cancellationToken);
            else await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // properties

    /// <summary>Compaction-related DB properties (db/internal_stats.cc handlers). Returns false if unknown.</summary>
    private bool TryGetCompactionProperty(ColumnFamilyData cfd, SuperVersion sv, string property, out string? value)
    {
        switch (property)
        {
            case DbProperties.LevelStats:
                lock (_mutex) value = sv.Current.Storage.LevelStats();
                return true;
            case DbProperties.Stats:
            case DbProperties.CfStats:
                value = CompactionStatsString(sv);
                return true;
        }
        value = null;
        return false;
    }

    /// <summary>A subset of the "rocksdb.stats" text: level summary plus the cumulative compaction line.</summary>
    private string CompactionStatsString(SuperVersion sv)
    {
        var sb = new StringBuilder();
        lock (_mutex) sb.Append(sv.Current.Storage.LevelStats());
        double flushGb = Interlocked.Read(ref _statFlushBytesWritten) / 1073741824.0;
        double writeGb = (Interlocked.Read(ref _statCompactionBytesWritten) + Interlocked.Read(ref _statFlushBytesWritten)) / 1073741824.0;
        double readGb = Interlocked.Read(ref _statCompactionBytesRead) / 1073741824.0;
        double seconds = Interlocked.Read(ref _statCompactionMicros) / 1e6;
        sb.Append(string.Format(CultureInfo.InvariantCulture, "Flush(GB): cumulative {0:F3}, interval {0:F3}\n", flushGb));
        sb.Append(string.Format(CultureInfo.InvariantCulture,
            "Cumulative compaction: {0:F2} GB write, {1:F2} MB/s write, {2:F2} GB read, {3:F2} MB/s read, {4:F1} seconds\n",
            writeGb, seconds > 0 ? writeGb * 1024 / seconds : 0, readGb, seconds > 0 ? readGb * 1024 / seconds : 0, seconds));
        sb.Append(string.Format(CultureInfo.InvariantCulture, "Compactions: {0} (trivial moves {1}); compaction bytes written {2}, read {3}; flush bytes written {4}\n",
            Interlocked.Read(ref _statCompactions), Interlocked.Read(ref _statTrivialMoves), Interlocked.Read(ref _statCompactionBytesWritten),
            Interlocked.Read(ref _statCompactionBytesRead), Interlocked.Read(ref _statFlushBytesWritten)));
        return sb.ToString();
    }
}
