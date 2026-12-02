using RocksDb.Managed.Env;
using RocksDb.Managed.Monitoring;
using RocksDb.Managed.Table;

namespace RocksDb.Managed.Db;

/// <summary>
/// Remote compaction. The primary side is a port of CompactionJob::ProcessKeyValueCompactionWithCompactionService
/// (db/compaction/compaction_service_job.cc): the job is serialized, handed to <see cref="CompactionService"/>, and the
/// worker's output files are renamed into the DB under new file numbers and installed like a local compaction's. The
/// worker side ports DB::OpenAndCompact and DBImplSecondary::CompactWithoutInstallation (db/db_impl/db_impl_secondary.cc):
/// the DB is opened as a secondary (no WAL replay) in the job's output directory, the compaction is rebuilt from the
/// input file numbers and run, and its result serialized.
/// <para>
/// Managed deviations: one remote job per compaction (upstream schedules each subcompaction separately); compactions
/// that read or write blob files, use per-key placement, have a snapshot checker (WritePrepared / WriteUnprepared) or a
/// trim timestamp run locally (upstream: blob files are supported by 11.14 workers, the others have the same TODOs or no
/// remote support); the managed worker declines (Incomplete) jobs involving blob files.
/// </para>
/// </summary>
internal sealed partial class DbImpl
{
    /// <summary>Outputs of a remote compaction moved into the DB (the equivalent of the local CompactionJob outputs).</summary>
    internal sealed class RemoteCompactionOutcome
    {
        public readonly List<FileMetaData> Outputs = new();
        public readonly List<FileMetaData> ProximalOutputs = new();
        /// <summary>The worker's key/value hash of each of <see cref="Outputs"/> (CompactionServiceOutputFile::paranoid_hash).</summary>
        public readonly List<ulong> OutputHashes = new();
        public readonly List<ulong> CreatedFileNumbers = new();
        public ulong BytesRead;
        public ulong BytesWritten;
        public string ScheduledJobId = "";
    }

    /// <summary>
    /// ProcessKeyValueCompactionWithCompactionService for the whole compaction. Returns null when the compaction must
    /// run locally (kUseLocal or unsupported); throws for kFailure / kAborted.
    /// <para>
    /// With <paramref name="synchronous"/> the calling compaction thread blocks in the service's calls (upstream's
    /// model), with the caller's <see cref="SynchronizationContext"/> suppressed for the duration of each call; else the
    /// calls are awaited and the method continues on a pool thread of the compaction's priority
    /// (<see cref="BackgroundThreadPool.SwitchTo"/>), so the caller's work after it still runs on a compaction thread.
    /// </para>
    /// </summary>
    private async ValueTask<RemoteCompactionOutcome?> TryRunRemoteCompactionAsync(CompactionService service, ColumnFamilyData cfd, Compaction c,
        ulong[] snapshots, int jobId, bool bottom, bool synchronous, CancellationToken ct)
    {
        if (c.DoesInputReferenceBlobFiles() || cfd.Options.EnableBlobFiles || c.SupportsPerKeyPlacement || c.TrimTs is not null) return null;
        // DBImpl::CaptureOptionsFileNumber / ReleaseOptionsFileNumber around CompactionJob::Run (BackgroundCompaction,
        // CompactFilesImpl, db/db_impl/db_impl_compaction_flush.cc): the OPTIONS file the worker is told to read must
        // survive the OPTIONS files written while the job runs.
        ulong optionsFileNumber = CaptureOptionsFileNumber(ct);
        try
        {
            return await RunRemoteCompactionAsync(service, cfd, c, snapshots, jobId, bottom, optionsFileNumber, synchronous, ct).ConfigureAwait(false);
        }
        finally
        {
            lock (_mutex) _minOptionsFileNumbers.Remove(optionsFileNumber);
        }
    }

    /// <summary>
    /// OPTIONS file numbers named in the inputs of running remote compactions (min_options_file_numbers_). Guarded by
    /// the mutex.
    /// </summary>
    private readonly List<ulong> _minOptionsFileNumbers = new();

    /// <summary>
    /// DBImpl::CaptureOptionsFileNumber: registers the newest OPTIONS file, under the lock that serializes OPTIONS file
    /// writes (so it cannot be deleted between being chosen and being registered).
    /// </summary>
    private ulong CaptureOptionsFileNumber(CancellationToken ct)
    {
        _optionsFileLock.Wait(ct);
        try
        {
            ulong number = LatestOptionsFileNumber();
            lock (_mutex) _minOptionsFileNumbers.Add(number);
            return number;
        }
        finally
        {
            _optionsFileLock.Release();
        }
    }

    /// <summary>
    /// DBImpl::MinOptionsFileNumberToKeep + PurgeObsoleteFiles ("optsfile_num2 = std::min(optsfile_num2,
    /// state.min_options_file_number)", db/db_impl/db_impl_files.cc): OPTIONS files below the returned number are
    /// obsolete, given the second newest one.
    /// </summary>
    private ulong MinOptionsFileNumberToKeep(ulong secondNewest)
    {
        lock (_mutex)
        {
            foreach (ulong n in _minOptionsFileNumbers) secondNewest = Math.Min(secondNewest, n);
        }
        return secondNewest;
    }

    private async ValueTask<RemoteCompactionOutcome?> RunRemoteCompactionAsync(CompactionService service, ColumnFamilyData cfd, Compaction c,
        ulong[] snapshots, int jobId, bool bottom, ulong optionsFileNumber, bool synchronous, CancellationToken ct)
    {
        BackgroundThreadPool pool = bottom ? BackgroundThreadPool.Bottom : BackgroundThreadPool.Low;
        // CompactionJob::ShouldUseLocalCompaction (#15517): the filter order the job requires (InvalidArgument for a
        // filter/factory mismatch fails the compaction). A merge-before-filter job runs locally unless the service
        // supports the order.
        ColumnFamilyOptions cfOptions = c.Options;
        CompactionFilterFactory? factory = cfOptions.CompactionFilter is null
            && cfOptions.CompactionFilterFactory is { } f0 && f0.ShouldFilterTableFileCreation(TableFileCreationReason.Compaction)
            ? f0 : null;
        bool mergeBeforeFilter = CompactionFilterMergeOrders.Get(cfOptions.CompactionFilter, factory, TableFileCreationReason.Compaction)
            == CompactionFilterMergeOrder.MergeBeforeFilter;
        if (mergeBeforeFilter && !service.SupportsMergeBeforeFilter)
        {
            LogInfo("[" + cfd.Name + "] [JOB " + jobId + "] Merge-before-filter compaction runs locally: the compaction service does not support it");
            return null;
        }
        var input = new CompactionServiceInput
        {
            MergeBeforeFilter = mergeBeforeFilter,
            CfName = cfd.Name,
            OutputLevel = c.OutputLevel,
            DbId = Identity.DbId,
            OptionsFileNumber = optionsFileNumber,
            PreserveInternalTimeSeconds = cfd.Options.PreserveInternalTimeSeconds,
            PrecludeLastLevelDataSeconds = cfd.Options.PrecludeLastLevelDataSeconds,
            // CompactionJob::Prepare: preserve_time_min_seqno_floor_ of a bottommost-file compaction (else 0). The worker
            // knows neither the reason nor the DB-wide seqno-to-time mapping.
            PreserveTimeMinSeqnoFloor = c.Reason == CompactionReason.BottommostFiles ? c.InputStorage.PreserveTimeMinSeqno : 0,
            // compaction->GetProximalLevel() / GetProximalOutputRangeType() / GetKeepInLastLevelThroughSeqno(): only
            // compactions without per-key placement are scheduled (kInvalidLevel, kNotSupported, kMaxSequenceNumber), so
            // a worker that would place keys differently declines (a proximal_level of 0 means "no decision sent").
            ProximalLevel = c.ProximalLevel,
            ProximalOutputRangeType = 0,
            KeepInLastLevelThroughSeqno = DbFormat.MaxSequenceNumber,
        };
        // Under the mutex (CompactionJob::Prepare reads both under the DB mutex): a MANIFEST roll in between tears the pair.
        lock (_mutex) (input.MinManifestFileNumber, input.MinManifestFileSize) = Versions.InstalledManifest;
        for (int l = 0; l < c.NumInputLevels; l++)
        {
            foreach (FileMetaData f in c.Inputs(l).Files) input.InputFiles.Add(FileNames.MakeTableFileName(f.FileNumber));
        }
        var sorted = new List<ulong>(snapshots);
        sorted.Sort();
        for (int i = 0; i < sorted.Count; i++)
        {
            if (i == 0 || sorted[i] != sorted[i - 1]) input.Snapshots.Add(sorted[i]);
        }
        byte[] binary = CompactionServiceFormat.Write(input);
        var info = new CompactionServiceJobInfo(DbName, Identity.DbId, Identity.SessionId, cfd.Id, cfd.Name, (ulong)jobId,
            bottom ? CompactionThreadPriority.Bottom : CompactionThreadPriority.Low, c.Reason, c.IsFullCompaction, c.IsManual, c.BottommostLevel,
            c.StartLevel, c.OutputLevel)
        {
            MergeBeforeFilter = mergeBeforeFilter,
        };
        LogInfo("[" + cfd.Name + "] [JOB " + jobId + "] Starting remote compaction (output level: " + c.OutputLevel + "): "
            + string.Join(", ", input.InputFiles));
        CompactionServiceScheduleResponse response = await CallServiceAsync(static s => s.Service.ScheduleAsync(s.Info, s.Binary, s.Ct),
            (Service: service, Info: info, Binary: binary, Ct: ct), pool, synchronous).ConfigureAwait(false);
        switch (response.Status)
        {
            case CompactionServiceJobStatus.Success:
                break;
            case CompactionServiceJobStatus.Aborted:
                throw new RocksDbException(StatusCode.Aborted, "Operation aborted: Scheduling a remote compaction job was aborted");
            case CompactionServiceJobStatus.UseLocal:
                LogInfo("[" + cfd.Name + "] [JOB " + jobId + "] Remote compaction fallback to local by API (Schedule)");
                return null;
            default:
                throw new RocksDbException(StatusCode.Incomplete, "Incomplete: CompactionService failed to schedule a remote compaction job.");
        }
        CompactionServiceWaitResult waited;
        Interlocked.Increment(ref _numRunningRemoteCompactions);
        try
        {
            waited = await CallServiceAsync(static s => s.Service.WaitAsync(s.JobId, s.Ct), (Service: service, JobId: response.ScheduledJobId, Ct: ct), pool,
                synchronous).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref _numRunningRemoteCompactions);
        }
        string jobTag = "[" + cfd.Name + "] [JOB " + jobId + "] ";
        if (waited.Status == CompactionServiceJobStatus.UseLocal)
        {
            LogInfo(jobTag + "Remote compaction fallback to local by API (Wait)");
            return null;
        }
        if (waited.Status == CompactionServiceJobStatus.Aborted)
        {
            throw new RocksDbException(StatusCode.Aborted, "Operation aborted: Waiting a remote compaction job was aborted");
        }
        CompactionServiceResult? result = null;
        RocksDbException? parseError = null;
        try
        {
            if (waited.Result is not null) result = CompactionServiceFormat.ReadResult(waited.Result);
        }
        catch (RocksDbException e)
        {
            parseError = e;
        }
        if (result is { MergeOrderMismatch: true }
            && waited.Status is CompactionServiceJobStatus.Success or CompactionServiceJobStatus.Failure)
        {
            // The worker declined the filter order before processing any input. A decline that carries anything else is
            // not one a worker produces.
            if (result.StatusCode != StatusCode.NotSupported || result.OutputFiles.Count != 0 || result.BlobFileAdditions.Count != 0
                || result.BlobFileGarbages.Count != 0 || result.Stats.NumInputRecords != 0 || result.MergeBeforeFilterVersion != 0)
            {
                service.OnInstallation(response.ScheduledJobId, CompactionServiceJobStatus.Failure);
                throw RocksDbException.Corruption("Invalid remote compaction filter order decline");
            }
            LogWarn(jobTag + "Worker declined compaction filter order; falling back to local compaction");
            service.OnInstallation(response.ScheduledJobId, CompactionServiceJobStatus.UseLocal);
            return null;
        }
        if (waited.Status != CompactionServiceJobStatus.Success)
        {
            LogWarn(jobTag + "Remote compaction failed.");
            if (result is not null && !result.Ok) throw result.ToException();
            throw new RocksDbException(StatusCode.Incomplete, result is not null
                ? "Incomplete: CompactionService failed to run the compaction job (even though the internal status is okay)."
                : "Incomplete: CompactionService failed to run the compaction job (and no valid result is returned).");
        }
        if (result is null)
        {
            // Wait() returned kSuccess but the result can't be read: nothing was imported, decline so the service may retry
            // or compact locally.
            LogWarn(jobTag + "Declining malformed remote compaction result (" + (parseError?.Message ?? "no result") + ")");
            service.OnInstallation(response.ScheduledJobId, CompactionServiceJobStatus.UseLocal);
            return null;
        }
        // Upstream's order: the proximal-level backstop, then the worker's status (kFailure), then the BlobDB checks.
        foreach (CompactionServiceOutputFile f in result.OutputFiles)
        {
            if (f.IsProximalLevelOutput)
            {
                LogWarn(jobTag + "Remote compaction returned proximal-level output, but this compaction has no proximal level; falling back to local compaction");
                service.OnInstallation(response.ScheduledJobId, CompactionServiceJobStatus.UseLocal);
                return null;
            }
        }
        if (!result.Ok)
        {
            LogWarn(jobTag + "Remote compaction returned a non-OK result: " + result.StatusMessage);
            service.OnInstallation(response.ScheduledJobId, CompactionServiceJobStatus.Failure);
            throw result.ToException();
        }
        // The worker acknowledges the order it actually applied; a missing or wrong acknowledgment (an older worker that
        // ignored merge_before_filter) falls back to local compaction before any output is imported.
        ulong expectedMergeVersion = mergeBeforeFilter ? CompactionServiceResult.MergeBeforeFilterVersionCurrent : 0;
        if (result.MergeBeforeFilterVersion != expectedMergeVersion)
        {
            LogWarn(jobTag + "Declining remote compaction filter order acknowledgment; falling back to local compaction");
            service.OnInstallation(response.ScheduledJobId, CompactionServiceJobStatus.UseLocal);
            return null;
        }
        bool blobResult = result.BlobFileAdditions.Count > 0 || result.BlobFileGarbages.Count > 0;
        foreach (CompactionServiceOutputFile f in result.OutputFiles) blobResult |= f.OldestBlobFileNumber != FileMetaData.InvalidBlobFileNumber;
        if (blobResult)
        {
            LogWarn(jobTag + "Cannot install remote BlobDB compaction result; falling back to local compaction");
            service.OnInstallation(response.ScheduledJobId, CompactionServiceJobStatus.UseLocal);
            return null;
        }
        LogInfo(jobTag + "Received remote compaction result, output path: " + result.OutputPath);
        var outcome = new RemoteCompactionOutcome { BytesRead = result.BytesRead, BytesWritten = result.BytesWritten, ScheduledJobId = response.ScheduledJobId };
        try
        {
            foreach (CompactionServiceOutputFile f in result.OutputFiles)
            {
                ulong fileNum = NewPendingOutputFileNumber();
                outcome.CreatedFileNumbers.Add(fileNum);
                string src = result.OutputPath + "/" + f.FileName;
                string tgt = FileNames.TableFileName(DbPaths, fileNum, c.OutputPathId);
                FileSystem.RenameFile(src, tgt);
                ulong fileSize = f.FileSize != 0 ? f.FileSize : (ulong)FileSystem.GetFileSize(tgt);
                TableProperties props = f.TableProperties;
                var meta = new FileMetaData
                {
                    FileNumber = fileNum,
                    PathId = c.OutputPathId,
                    FileSize = fileSize,
                    SmallestSeqno = f.SmallestSeqno,
                    LargestSeqno = f.LargestSeqno,
                    Smallest = f.SmallestInternalKey,
                    Largest = f.LargestInternalKey,
                    OldestBlobFileNumber = f.OldestBlobFileNumber,
                    OldestAncestorTime = f.OldestAncestorTime,
                    FileCreationTime = f.FileCreationTime,
                    // ProcessKeyValueCompactionWithCompactionService: the remote worker wrote the file on this DB's
                    // behalf; treat it like a local compaction output (by the worker's clock, as its file_creation_time).
                    DbOwnershipStartTime = f.FileCreationTime,
                    DataFileProvenance = DataFileProvenance.ForOrigin(DataFileOrigin.Compaction),
                    EpochNumber = f.EpochNumber,
                    FileChecksum = f.FileChecksum,
                    FileChecksumFuncName = f.FileChecksumFuncName,
                    MarkedForCompaction = f.MarkedForCompaction,
                    UniqueId = f.UniqueId,
                    Temperature = f.FileTemperature,
                    // FileMetaData::CalculateTailSize.
                    TailSize = FileMetaData.CalculateTailSize(fileSize, props),
                    UserDefinedTimestampsPersisted = props.UserDefinedTimestampsPersisted != 0,
                };
                if (props.NumEntries > 0) meta.SetEntryStats(props);
                outcome.Outputs.Add(meta);
                outcome.OutputHashes.Add(f.ParanoidHash);
            }
        }
        catch (Exception e) when (e is IOException or RocksDbException)
        {
            foreach (ulong n in outcome.CreatedFileNumbers) TryDeleteFile(FileNames.TableFileName(DbPaths, n, c.OutputPathId));
            lock (_mutex)
            {
                foreach (ulong n in outcome.CreatedFileNumbers) _pendingOutputs.Remove(n);
            }
            service.OnInstallation(response.ScheduledJobId, CompactionServiceJobStatus.Failure);
            throw;
        }
        Stats?.RecordTick(Ticker.RemoteCompactReadBytes, result.BytesRead);
        Stats?.RecordTick(Ticker.RemoteCompactWriteBytes, result.BytesWritten);
        try
        {
            service.OnInstallation(response.ScheduledJobId, CompactionServiceJobStatus.Success);
        }
        catch
        {
            // A user OnInstallation that throws (upstream's returns void) fails the job before its outputs are installed:
            // the imported files are not handed to the caller, so they are removed here instead of staying pending
            // outputs until the next open.
            foreach (ulong n in outcome.CreatedFileNumbers) TryDeleteFile(FileNames.TableFileName(DbPaths, n, c.OutputPathId));
            lock (_mutex)
            {
                foreach (ulong n in outcome.CreatedFileNumbers) _pendingOutputs.Remove(n);
            }
            throw;
        }
        return outcome;
    }

    /// <summary>
    /// CompactionJob::VerifyOutputFiles on the primary for a compaction the service ran (the subcompaction's
    /// is_remote_compaction): every imported output is opened through the table cache, and with
    /// kEnableForRemoteCompaction it is verified against the worker's hash / its block and file checksums.
    /// </summary>
    private void VerifyRemoteCompactionOutputs(ColumnFamilyData cfd, Compaction c, RemoteCompactionOutcome remote)
    {
        VerifyOutputFlags flags = CompactionJob.EffectiveVerifyOutputFlags(c.Options);
        if ((flags & VerifyOutputFlags.EnableForRemoteCompaction) == 0) flags = VerifyOutputFlags.None;
        for (int i = 0; i < remote.Outputs.Count; i++)
        {
            FileMetaData output = remote.Outputs[i];
            if (output.LevelHint < 0) output.LevelHint = c.OutputLevel;
            CompactionJob.VerifyOutputFile(this, cfd, output, remote.OutputHashes[i], flags);
        }
    }

    private int _numRunningRemoteCompactions; // rocksdb.num-running-remote-compactions (waiting in CompactionService::Wait)

    /// <summary>Compactions currently waiting for their remote worker.</summary>
    internal int NumRunningRemoteCompactions => Volatile.Read(ref _numRunningRemoteCompactions);

    /// <summary>
    /// Calls the user's <see cref="CompactionService"/>. Synchronously (a compaction thread, or the caller of a sync
    /// CompactRange / CompactFiles): blocks until the returned task completes, with <see cref="SynchronizationContext"/>
    /// set to null for the duration of the call, so continuations inside the service that do not use
    /// ConfigureAwait(false) cannot capture the caller's context (blocking a UI / single-threaded context while its own
    /// continuation waits for it would deadlock). Asynchronously: awaits the task without holding a thread and, if it
    /// did not complete synchronously, continues on <paramref name="pool"/>, also when it throws.
    /// </summary>
    private static ValueTask<T> CallServiceAsync<TState, T>(Func<TState, ValueTask<T>> call, TState state, BackgroundThreadPool pool, bool synchronous)
    {
        if (!synchronous) return AwaitServiceAsync(call, state, pool);
        SynchronizationContext? saved = SynchronizationContext.Current;
        if (saved is not null) SynchronizationContext.SetSynchronizationContext(null);
        try
        {
            ValueTask<T> t = call(state);
            return new ValueTask<T>(t.IsCompleted ? t.GetAwaiter().GetResult() : t.AsTask().GetAwaiter().GetResult());
        }
        finally
        {
            if (saved is not null) SynchronizationContext.SetSynchronizationContext(saved);
        }
    }

    private static async ValueTask<T> AwaitServiceAsync<TState, T>(Func<TState, ValueTask<T>> call, TState state, BackgroundThreadPool pool)
    {
        ValueTask<T> t = call(state);
        if (t.IsCompleted) return t.GetAwaiter().GetResult();
        try
        {
            return await t.ConfigureAwait(false);
        }
        finally
        {
            // Back onto a compaction thread: the rest of the compaction (local fallback, installation) blocks.
            await pool.SwitchTo();
        }
    }

    // ---- worker ----------------------------------------------------------------------------------------

    /// <summary>
    /// RemoteCompactionJobDir (file/filename.cc): the job's output directory is relative to the DB directory unless it
    /// already starts with it.
    /// </summary>
    internal static string RemoteCompactionJobDir(string dbname, string jobDirName)
    {
        string prefix = dbname.EndsWith('/') ? dbname : dbname + "/";
        return jobDirName.StartsWith(prefix, StringComparison.Ordinal) ? jobDirName : prefix + jobDirName;
    }

    /// <summary>DB::OpenAndCompact: runs the serialized job against the DB at <paramref name="name"/> and returns the serialized result.</summary>
    public static async ValueTask<byte[]> OpenAndCompactAsync(OpenAndCompactOptions options, string name, string outputDirectory, ReadOnlyMemory<byte> input,
        CompactionServiceOptionsOverride overrideOptions, bool synchronous, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentException.ThrowIfNullOrEmpty(outputDirectory);
        ArgumentNullException.ThrowIfNull(overrideOptions);
        if (options.Canceled.IsCancellationRequested) throw ManualCompactionPausedException(null);
        CompactionServiceInput ci = CompactionServiceFormat.ReadInput(input.Span);
        string dbname = name.Length > 1 ? name.TrimEnd('/') : name;
        IFileSystem fs = overrideOptions.FileSystem ?? LocalFileSystem.Instance;
        OptionsFile file = OptionsFile.Load(fs, FileNames.OptionsFileName(dbname, ci.OptionsFileNumber), preserveUnknownOptions: true);
        DbOptions dbOptions = file.DbOptions.Clone();
        dbOptions.FileSystem = fs;
        dbOptions.FileChecksumGenFactory = overrideOptions.FileChecksumGenFactory;
        dbOptions.Statistics = overrideOptions.Statistics;
        dbOptions.InfoLog = overrideOptions.InfoLog;
        dbOptions.Listeners.Clear();
        if (overrideOptions.Listeners is { } listeners) dbOptions.Listeners.AddRange(listeners);
        dbOptions.CompactionService = null;
        ApplyOptionsMap(dbOptions, overrideOptions.OptionsMap);
        string outputPath = RemoteCompactionJobDir(dbname, outputDirectory);

        var columnFamilies = new List<ColumnFamilyDescriptor>();
        bool found = false;
        foreach (ColumnFamilyDescriptor cf in file.ColumnFamilies)
        {
            if (cf.Name == ci.CfName)
            {
                ColumnFamilyOptions o = cf.Options.Clone();
                ApplyOptionsMap(o, overrideOptions.OptionsMap);
                o.Comparator = overrideOptions.Comparator;
                o.MergeOperator = overrideOptions.MergeOperator;
                o.CompactionFilter = overrideOptions.CompactionFilter;
                o.CompactionFilterFactory = overrideOptions.CompactionFilterFactory;
                o.PrefixExtractor = overrideOptions.PrefixExtractor;
                o.SstPartitionerFactory = overrideOptions.SstPartitionerFactory;
                o.TablePropertiesCollectorFactories = overrideOptions.TablePropertiesCollectorFactories is { } f ? new List<TablePropertiesCollectorFactory>(f) : new();
                columnFamilies.Add(new ColumnFamilyDescriptor(cf.Name, o));
                found = true;
            }
            else if (cf.Name == ColumnFamilyDescriptor.DefaultColumnFamilyName)
            {
                columnFamilies.Add(cf);
            }
        }
        if (!found) ThrowHelper.InvalidArgument("Cannot find column family " + ci.CfName + " in the OPTIONS file");

        DbImpl? db = null;
        for (uint retry = 0; ; retry++)
        {
            try
            {
                db = await OpenReadOnlyAsync(dbname, dbOptions, columnFamilies, errorIfWalFileExists: false, outputPath, recoverWal: false, synchronous, ct)
                    .ConfigureAwait(false);
                break;
            }
            catch (RocksDbException e) when (e.Code is StatusCode.TryAgain or StatusCode.NotFound
                                             || e.SubCode == StatusSubCode.PathNotFound)
            {
                // The primary may have replaced CURRENT / the MANIFEST concurrently.
                if (retry >= options.MaxSecondaryOpenRetries) throw;
            }
        }
        try
        {
            // Manifest floor check: an older MANIFEST, or the same one recovered short of the size the primary scheduled
            // from (truncated / torn tail), is below the floor.
            if (ci.MinManifestFileNumber != 0 && db._manifestTailer is { } tailer
                && (tailer.ManifestNumber < ci.MinManifestFileNumber
                    || (tailer.ManifestNumber == ci.MinManifestFileNumber && (ulong)tailer.Reader.LastRecordEnd < ci.MinManifestFileSize)))
            {
                throw new RocksDbException(StatusCode.Incomplete,
                    "Incomplete: Remote compaction worker recovered an older MANIFEST view than the primary scheduled from");
            }
            CompactionServiceResult result = await db.CompactWithoutInstallationAsync(options, db.GetColumnFamilyData(ci.CfName), ci, outputPath, synchronous)
                .ConfigureAwait(false);
            byte[] serialized = CompactionServiceFormat.Write(result);
            if (!result.Ok) throw new OpenAndCompactException(result.ToException(), serialized);
            return serialized;
        }
        finally
        {
            await db.CloseAsync(synchronous).ConfigureAwait(false);
        }
    }

    private static void ApplyOptionsMap<T>(PersistedOptions<T> target, IReadOnlyDictionary<string, string>? map) where T : PersistedOptions<T>
    {
        if (map is null) return;
        foreach (KeyValuePair<string, string> kv in map)
        {
            // GetDBOptionsFromMap / GetColumnFamilyOptionsFromMap with ignore_unknown_options: names of the other kind are skipped.
            if (target.OptionTable.TryGet(kv.Key, out _)) target.SetOption(kv.Key, kv.Value, preserveUnknown: false);
        }
    }

    /// <summary>DBImplSecondary::CompactWithoutInstallation: rebuilds the compaction from the input file numbers and runs it into <paramref name="outputPath"/>.</summary>
    private async ValueTask<CompactionServiceResult> CompactWithoutInstallationAsync(OpenAndCompactOptions options, ColumnFamilyData cfd,
        CompactionServiceInput ci, string outputPath, bool synchronous)
    {
        var result = new CompactionServiceResult { OutputLevel = ci.OutputLevel, OutputPath = outputPath };
        if (options.Canceled.IsCancellationRequested) return Failed(result, ManualCompactionPausedException(null));
        if (ci.InputBlobFiles.Count > 0 || ci.BlobFileNumberStart != 0 || cfd.Options.EnableBlobFiles)
        {
            return Failed(result, new RocksDbException(StatusCode.Incomplete, "Incomplete: the managed remote compaction worker does not support BlobDB"));
        }
        var inputSet = new HashSet<ulong>();
        foreach (string name in ci.InputFiles)
        {
            if (!FileNames.TryParseFileName(name.AsSpan().TrimStart('/'), out ulong number, out FileType type) || type != FileType.TableFile)
            {
                return Failed(result, RocksDbException.InvalidArgument("Invalid input file name " + name));
            }
            inputSet.Add(number);
        }
        Compaction? c = null;
        CompactionJob? job = null;
        var mergeOrder = new RemoteMergeOrderCheck(ci.MergeBeforeFilter);
        bool ok = false;
        long start = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            lock (_mutex)
            {
                VersionStorageInfo vstorage = cfd.Current.Storage;
                List<CompactionInputFiles> inputs = GetCompactionInputsFromFileNumbers(inputSet, vstorage);
                ulong outputFileSizeLimit = CompactionPicker.MaxFileSizeForLevel(cfd.Options, ci.OutputLevel, vstorage.BaseLevel);
                c = cfd.CompactionState.Picker.PickCompactionForCompactFiles(vstorage, inputs, ci.OutputLevel, 0, outputFileSizeLimit, null,
                    Temperature.Unknown, 1, allowTrivialMove: false);
                c.InputVersion = cfd.Current;
                cfd.Current.Ref();
                // The worker re-derives per-key placement; the primary only schedules compactions without it (or an
                // older primary sends no decision: proximal_level 0).
                if (ci.ProximalLevel != 0
                    && (c.ProximalLevel != ci.ProximalLevel || c.ProximalOutputRangeType != ci.ProximalOutputRangeType
                        || c.KeepInLastLevelThroughSeqno != ci.KeepInLastLevelThroughSeqno))
                {
                    throw new RocksDbException(StatusCode.Incomplete,
                        "Incomplete: Remote compaction worker's per-key placement differs from the primary's");
                }
            }
            // Use the primary's db_id for the outputs' unique ids; the session id stays the worker's own.
            if (ci.DbId.Length > 0) Identity = Identity with { DbId = ci.DbId };
            CancellationToken ct = options.Canceled;
            job = CompactionJob.ForRange(this, cfd, c, ci.Snapshots.ToArray(), Versions.NewFileNumber, ct,
                ci.HasBegin ? ci.Begin : null, ci.HasEnd ? ci.End : null, outputPath, ci.PreserveTimeMinSeqnoFloor, mergeOrder);
            await job.RunAsync(synchronous).ConfigureAwait(false);
            FileSystem.SyncDirectory(outputPath);
            FillResult(result, cfd, c, job, System.Diagnostics.Stopwatch.GetElapsedTime(start));
            ok = true;
            return result;
        }
        catch (OperationCanceledException e)
        {
            return Failed(result, ManualCompactionPausedException(e));
        }
        catch (RocksDbException e)
        {
            return Failed(result, e);
        }
        finally
        {
            // ValidateCompactionFilterMergeOrder writes the order acknowledgment (or the decline) into the result.
            result.MergeBeforeFilterVersion = mergeOrder.Mismatch ? 0 : mergeOrder.AppliedVersion;
            result.MergeOrderMismatch = mergeOrder.Mismatch;
            if (c is not null)
            {
                lock (_mutex)
                {
                    cfd.CompactionState.Picker.ReleaseCompactionFiles(c, ok);
                    if (c.InputVersion is not null) Versions.UnrefVersion(c.InputVersion);
                }
            }
        }
    }

    private static CompactionServiceResult Failed(CompactionServiceResult r, RocksDbException e)
    {
        r.StatusCode = e.Code;
        r.StatusSubCode = e.SubCode;
        r.StatusSeverity = (byte)e.Severity;
        r.StatusMessage = e.Message;
        return r;
    }

    /// <summary>CompactionPicker::GetCompactionInputsFromFileNumbers: the given files per level, first to last non-empty level, without expansion.</summary>
    private static List<CompactionInputFiles> GetCompactionInputsFromFileNumbers(HashSet<ulong> inputSet, VersionStorageInfo vstorage)
    {
        if (inputSet.Count == 0) ThrowHelper.InvalidArgument("Compaction must include at least one file.");
        var remaining = new HashSet<ulong>(inputSet);
        var matched = new List<FileMetaData>[vstorage.NumLevels];
        int first = -1, last = -1;
        for (int level = 0; level < vstorage.NumLevels; ++level)
        {
            matched[level] = new List<FileMetaData>();
            foreach (FileMetaData f in vstorage.LevelFiles(level))
            {
                if (!remaining.Remove(f.FileNumber)) continue;
                matched[level].Add(f);
                last = level;
                if (first == -1) first = level;
            }
        }
        if (remaining.Count > 0)
        {
            ThrowHelper.InvalidArgument("Cannot find matched SST files for the following file numbers: " + string.Join(" ", remaining));
        }
        var inputs = new List<CompactionInputFiles>();
        for (int level = first; level <= last; ++level) inputs.Add(new CompactionInputFiles(level, matched[level]));
        return inputs;
    }

    /// <summary>The result of a finished worker compaction (CompactionServiceCompactionJob::Run filling compaction_result_).</summary>
    private void FillResult(CompactionServiceResult r, ColumnFamilyData cfd, Compaction c, CompactionJob job, TimeSpan elapsed)
    {
        CompactionJobStats s = job.Stats;
        ulong micros = (ulong)elapsed.TotalMicroseconds;
        for (int i = 0; i < job.Outputs.Count; i++)
        {
            FileMetaData f = job.Outputs[i];
            string path = FileNames.MakeTableFileName(r.OutputPath, f.FileNumber);
            TableProperties props;
            using (BlockBasedTableReader reader = BlockBasedTableReader.Open(FileSystem.OpenRandomAccess(path), cfd.ReaderOptions with { BlockCache = NoBlockCache.Instance }))
            {
                props = reader.Properties;
            }
            r.OutputFiles.Add(new CompactionServiceOutputFile
            {
                FileName = FileNames.MakeTableFileName(f.FileNumber),
                FileSize = f.FileSize,
                SmallestSeqno = f.SmallestSeqno,
                LargestSeqno = f.LargestSeqno,
                SmallestInternalKey = f.Smallest,
                LargestInternalKey = f.Largest,
                OldestBlobFileNumber = f.OldestBlobFileNumber,
                OldestAncestorTime = f.OldestAncestorTime,
                FileCreationTime = f.FileCreationTime,
                EpochNumber = f.EpochNumber,
                FileChecksum = f.FileChecksum,
                FileChecksumFuncName = f.FileChecksumFuncName,
                ParanoidHash = job.OutputHashes[i], // output_file.validator.GetHash()
                MarkedForCompaction = f.MarkedForCompaction,
                UniqueId = f.UniqueId,
                TableProperties = props,
                FileTemperature = f.Temperature,
            });
        }
        r.BytesRead = s.BytesRead;
        r.BytesWritten = s.BytesWritten;
        // Like CompactionServiceCompactionJob::Run, the input-side statistics are left to the primary, which derives them
        // from the input files' table properties (VerifyInputRecordCount adds the worker's output-level stats to them).
        r.Stats = new RemoteCompactionJobStats
        {
            ElapsedMicros = micros,
            CpuMicros = Env.ThreadCpuClock.IsSupported ? s.CpuMicros : micros, // the CPU time of the job threads (the elapsed time without a thread CPU clock)
            HasAccurateNumInputRecords = true,
            NumInputRecords = (ulong)s.NumInputRecords,
            NumOutputRecords = (ulong)s.NumOutputRecords,
            NumOutputFiles = (ulong)s.NumOutputFiles,
            IsFullCompaction = c.IsFullCompaction,
            IsManualCompaction = c.IsManual,
            IsRemoteCompaction = true,
            TotalOutputBytes = s.BytesWritten,
            NumRecordsReplaced = (ulong)Math.Max(0, s.NumInputRecords - s.NumOutputRecords),
        };
        var levelStats = new RemoteCompactionLevelStats
        {
            Micros = micros,
            CpuMicros = Env.ThreadCpuClock.IsSupported ? s.CpuMicros : micros, // the CPU time of the job threads (the elapsed time without a thread CPU clock)
            BytesWritten = s.BytesWritten,
            NumOutputFiles = s.NumOutputFiles,
            NumOutputRecords = (ulong)s.NumOutputRecords,
            Count = 1,
        };
        int reason = (int)c.Reason;
        if (reason >= 0 && reason < levelStats.Counts.Length) levelStats.Counts[reason] = 1;
        r.OutputLevelStats = levelStats;
        r.ProximalLevelStats = new RemoteCompactionLevelStats { Micros = micros, CpuMicros = micros, Count = 1 };
        r.ProximalLevelStats.Counts[Math.Clamp(reason, 0, r.ProximalLevelStats.Counts.Length - 1)] = 1;
    }
}
