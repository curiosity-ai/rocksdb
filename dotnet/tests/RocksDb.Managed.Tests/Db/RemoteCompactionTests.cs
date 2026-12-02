using System.Text;
using RocksDb.Managed.Db;
using RocksDb.Managed.Env;
using RocksDb.Managed.Table;
using static RocksDb.Managed.Tests.Db.DbTestUtil;

namespace RocksDb.Managed.Tests.Db;

/// <summary>
/// Remote compaction (db/compaction/compaction_service_test.cc): the CompactionServiceInput / Result wire format, and a
/// primary whose "remote" worker runs <see cref="RocksDatabase.OpenAndCompact(OpenAndCompactOptions, string, string, ReadOnlySpan{byte}, CompactionServiceOptionsOverride)"/>
/// in-process on the same file system.
/// </summary>
[TestClass]
public sealed class RemoteCompactionTests
{
    // ---- format -----------------------------------------------------------------------------------------

    /// <summary>An input written by native RocksDB 11.12 (CompactRange of three L0 files into L6).</summary>
    private const string NativeInput =
        "min_manifest_file_size=473;options_file_number=7;has_end=false;has_begin=false;min_manifest_file_number=5;" +
        "db_id=63386566303262622D323330382D346133622D613261312D623737633634623831383763;output_level=6;end=;" +
        "input_files=3030303031332E737374:3030303031312E737374:3030303030392E737374;begin=;snapshots=;cf_name=64656661756C74;";

    private static byte[] WithVersion(string s)
    {
        byte[] b = new byte[4 + s.Length];
        b[0] = 1;
        Encoding.UTF8.GetBytes(s, b.AsSpan(4));
        return b;
    }

    [TestMethod]
    public void ReadsNativeInput()
    {
        CompactionServiceInput i = CompactionServiceFormat.ReadInput(WithVersion(NativeInput));
        Assert.AreEqual("default", i.CfName);
        Assert.AreEqual(6, i.OutputLevel);
        CollectionAssert.AreEqual(new[] { "000013.sst", "000011.sst", "000009.sst" }, i.InputFiles);
        Assert.AreEqual(0, i.Snapshots.Count);
        Assert.AreEqual("c8ef02bb-2308-4a3b-a2a1-b77c64b8187c", i.DbId);
        Assert.AreEqual(7UL, i.OptionsFileNumber);
        Assert.AreEqual(5UL, i.MinManifestFileNumber);
        Assert.AreEqual(473UL, i.MinManifestFileSize);
        Assert.IsFalse(i.HasBegin);
        Assert.AreEqual(0, i.ProximalLevel);
    }

    [TestMethod]
    public void InputAndResultRoundTrip()
    {
        var input = new CompactionServiceInput
        {
            CfName = "cf;with=special:chars",
            Snapshots = [3, 9, 100],
            InputFiles = ["000001.sst", "000007.sst"],
            OutputLevel = 3,
            DbId = "id",
            HasBegin = true,
            Begin = [0, 1, 2, 0xff],
            OptionsFileNumber = 12,
            ProximalLevel = -1,
        };
        CompactionServiceInput back = CompactionServiceFormat.ReadInput(CompactionServiceFormat.Write(input));
        Assert.AreEqual(input.CfName, back.CfName);
        CollectionAssert.AreEqual(input.Snapshots, back.Snapshots);
        CollectionAssert.AreEqual(input.InputFiles, back.InputFiles);
        Assert.AreEqual(3, back.OutputLevel);
        Assert.IsTrue(back.HasBegin);
        CollectionAssert.AreEqual(input.Begin, back.Begin);
        Assert.IsFalse(back.HasEnd);
        Assert.AreEqual(-1, back.ProximalLevel);

        var props = new TableProperties { NumEntries = 7, TailStartOffset = 100, DbId = "x", ColumnFamilyName = "c" };
        props.UserCollectedProperties["rocksdb.block.based.table.index.type"] = [0, 0, 0, 0];
        var result = new CompactionServiceResult
        {
            OutputLevel = 3,
            OutputPath = "/db/job",
            BytesRead = 10,
            BytesWritten = 20,
            OutputFiles =
            {
                new CompactionServiceOutputFile { FileName = "000020.sst", FileSize = 1234, SmallestSeqno = 1, LargestSeqno = 9, SmallestInternalKey = [1, 2],
                    LargestInternalKey = [3, 4], UniqueId = new UniqueId64x2(5, 6), TableProperties = props, FileTemperature = Temperature.Warm },
                new CompactionServiceOutputFile { FileName = "000021.sst", FileSize = 99, MarkedForCompaction = true },
            },
        };
        result.OutputLevelStats.Counts[9] = 1;
        CompactionServiceResult r = CompactionServiceFormat.ReadResult(CompactionServiceFormat.Write(result));
        Assert.IsTrue(r.Ok);
        Assert.AreEqual("/db/job", r.OutputPath);
        Assert.AreEqual(2, r.OutputFiles.Count);
        CompactionServiceOutputFile f = r.OutputFiles[0];
        Assert.AreEqual("000020.sst", f.FileName);
        Assert.AreEqual(1234UL, f.FileSize);
        Assert.AreEqual(new UniqueId64x2(5, 6), f.UniqueId);
        Assert.AreEqual(Temperature.Warm, f.FileTemperature);
        Assert.AreEqual(7UL, f.TableProperties.NumEntries);
        Assert.AreEqual(100UL, f.TableProperties.TailStartOffset);
        CollectionAssert.AreEqual(new byte[] { 0, 0, 0, 0 }, f.TableProperties.UserCollectedProperties["rocksdb.block.based.table.index.type"]);
        Assert.IsTrue(r.OutputFiles[1].MarkedForCompaction);
        Assert.AreEqual(1, r.OutputLevelStats.Counts[9]);

        var failed = new CompactionServiceResult { StatusCode = StatusCode.Incomplete, StatusSubCode = StatusSubCode.ManualCompactionPaused, StatusMessage = "paused" };
        CompactionServiceResult fr = CompactionServiceFormat.ReadResult(CompactionServiceFormat.Write(failed));
        Assert.AreEqual(StatusCode.Incomplete, fr.StatusCode);
        Assert.AreEqual(StatusSubCode.ManualCompactionPaused, fr.StatusSubCode);
        Assert.AreEqual("paused", fr.StatusMessage);
    }

    /// <summary>
    /// ReplaceResultEntry of compaction_job_test.cc: replaces the first scalar "name=value;" entry after
    /// <paramref name="scope"/> of a serialized result (removes it when <paramref name="replacement"/> is empty).
    /// </summary>
    private static string ReplaceResultEntry(string serialized, string scope, string name, string replacement)
    {
        int scopePos = serialized.IndexOf(scope, StringComparison.Ordinal);
        Assert.IsTrue(scopePos >= 0, scope);
        // Match the whole name, so that "code" does not match "subcode".
        int pos = int.MaxValue;
        foreach (char delimiter in "{;")
        {
            int p = serialized.IndexOf(delimiter + name + "=", scopePos, StringComparison.Ordinal);
            if (p >= 0) pos = Math.Min(pos, p);
        }
        Assert.AreNotEqual(int.MaxValue, pos, name);
        int end = serialized.IndexOf(';', pos + 1);
        return serialized[..(pos + 1)] + replacement + serialized[(end + 1)..];
    }

    private static byte[] ToBytes(string serializedWithoutVersion) => WithVersion(serializedWithoutVersion);

    /// <summary>
    /// Port of CompactionJobTest.ResultSerializationMissingOrInvalidFields (#15562): a missing status field takes its
    /// Status::OK() value, a missing output-file flag reads as false, and an out-of-range status value or a malformed
    /// field fails the parse with InvalidArgument (the primary then declines the result).
    /// </summary>
    [TestMethod]
    public void ResultSerializationMissingOrInvalidFields()
    {
        var result = new CompactionServiceResult
        {
            StatusCode = StatusCode.IOError,
            StatusSubCode = StatusSubCode.NoSpace,
            StatusSeverity = (byte)ErrorSeverity.HardError,
            StatusMessage = "disk full",
            OutputFiles = { new CompactionServiceOutputFile { FileName = "000123.sst", MarkedForCompaction = true, IsProximalLevelOutput = true } },
        };
        byte[] bytes = CompactionServiceFormat.Write(result);
        string serialized = System.Text.Encoding.UTF8.GetString(bytes.AsSpan(4));
        CompactionServiceResult parsed = CompactionServiceFormat.ReadResult(bytes);
        Assert.AreEqual(StatusCode.IOError, parsed.StatusCode);
        Assert.AreEqual(StatusSubCode.NoSpace, parsed.StatusSubCode);
        Assert.AreEqual((byte)ErrorSeverity.HardError, parsed.StatusSeverity);
        Assert.AreEqual("disk full", parsed.StatusMessage);
        Assert.IsTrue(parsed.OutputFiles[0].MarkedForCompaction);
        Assert.IsTrue(parsed.OutputFiles[0].IsProximalLevelOutput);

        // A missing status field takes its value in Status::OK(), and the other fields keep their written values.
        (string Field, StatusCode Code, StatusSubCode SubCode, ErrorSeverity Severity, string Message)[] missing =
        [
            ("code", StatusCode.Ok, StatusSubCode.NoSpace, ErrorSeverity.HardError, "disk full"),
            ("subcode", StatusCode.IOError, StatusSubCode.None, ErrorSeverity.HardError, "disk full"),
            ("severity", StatusCode.IOError, StatusSubCode.NoSpace, ErrorSeverity.NoError, "disk full"),
            ("message", StatusCode.IOError, StatusSubCode.NoSpace, ErrorSeverity.HardError, ""),
        ];
        foreach ((string field, StatusCode code, StatusSubCode subCode, ErrorSeverity severity, string message) in missing)
        {
            CompactionServiceResult r = CompactionServiceFormat.ReadResult(ToBytes(ReplaceResultEntry(serialized, "status={", field, "")));
            Assert.AreEqual(code, r.StatusCode, field);
            Assert.AreEqual(subCode, r.StatusSubCode, field);
            Assert.AreEqual((byte)severity, r.StatusSeverity, field);
            Assert.AreEqual(message, r.StatusMessage, field);
        }

        // A malformed or out-of-range status field fails the parse.
        (string Field, string Entry)[] invalid =
        [
            ("message", "message=Z;"),
            ("code", "code=16;"),       // Status::kMaxCode
            ("subcode", "subcode=20;"), // Status::kMaxSubCode
            ("severity", "severity=5;"), // Status::kMaxSeverity
        ];
        foreach ((string field, string entry) in invalid)
        {
            byte[] damaged = ToBytes(ReplaceResultEntry(serialized, "status={", field, entry));
            Assert.AreEqual(StatusCode.InvalidArgument,
                Assert.ThrowsExactly<RocksDbException>(() => CompactionServiceFormat.ReadResult(damaged)).Code, entry);
        }

        // A missing output-file flag reads as false.
        foreach (string flag in new[] { "marked_for_compaction", "is_proximal_level_output" })
        {
            CompactionServiceResult r = CompactionServiceFormat.ReadResult(ToBytes(ReplaceResultEntry(serialized, "output_files={", flag, "")));
            Assert.AreEqual(1, r.OutputFiles.Count, flag);
            Assert.AreEqual(flag != "marked_for_compaction", r.OutputFiles[0].MarkedForCompaction, flag);
            Assert.AreEqual(flag != "is_proximal_level_output", r.OutputFiles[0].IsProximalLevelOutput, flag);
        }
    }

    [TestMethod]
    public void RejectsBadInput()
    {
        Assert.AreEqual(StatusCode.InvalidArgument, Assert.ThrowsExactly<RocksDbException>(() => CompactionServiceFormat.ReadInput([1, 0, 0, 0])).Code);
        byte[] v2 = WithVersion(NativeInput);
        v2[0] = 2;
        Assert.AreEqual(StatusCode.NotSupported, Assert.ThrowsExactly<RocksDbException>(() => CompactionServiceFormat.ReadInput(v2)).Code);
        Assert.AreEqual(StatusCode.InvalidArgument,
            Assert.ThrowsExactly<RocksDbException>(() => CompactionServiceFormat.ReadInput(WithVersion("snapshots=5:3;"))).Code);
        // Unknown fields are ignored.
        Assert.AreEqual("default", CompactionServiceFormat.ReadInput(WithVersion(NativeInput + "some_future_field={a=b;c=d};")).CfName);
    }

    // ---- end to end ---------------------------------------------------------------------------------------

    /// <summary>A compaction service whose worker runs OpenAndCompact in-process, like the upstream test's MyTestCompactionService.</summary>
    private sealed class InProcessService(string dbPath, IFileSystem fs, MergeOperator? merge) : CompactionService
    {
        private readonly Dictionary<string, byte[]> _jobs = new();
        private int _next;
        public CompactionServiceJobStatus ScheduleStatus = CompactionServiceJobStatus.Success;
        public CompactionServiceJobStatus? ForcedWaitStatus;
        public bool CorruptResult;
        public readonly List<CompactionServiceJobInfo> Infos = new();
        public readonly List<(string, CompactionServiceJobStatus)> Installed = new();
        public int Completed;
        /// <summary>When set, WaitAsync awaits it before running the job (a worker that answers later).</summary>
        public TaskCompletionSource? WaitGate;
        /// <summary>Completed when WaitAsync is entered.</summary>
        public readonly TaskCompletionSource WaitEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        /// <summary>When set, WaitAsync first awaits an incomplete task without ConfigureAwait(false).</summary>
        public bool YieldWithCapturedContext;
        public string? ScheduleThread;
        public string? InstallThread;

        public override string Name => "InProcess";

        public override ValueTask<CompactionServiceScheduleResponse> ScheduleAsync(CompactionServiceJobInfo info, ReadOnlyMemory<byte> input,
            CancellationToken cancellationToken)
        {
            ScheduleThread = Thread.CurrentThread.Name;
            lock (_jobs)
            {
                Infos.Add(info);
                string id = "job-" + (++_next).ToString(System.Globalization.CultureInfo.InvariantCulture);
                _jobs[id] = input.ToArray();
                return ValueTask.FromResult(new CompactionServiceScheduleResponse(id, ScheduleStatus));
            }
        }

        public override async ValueTask<CompactionServiceWaitResult> WaitAsync(string scheduledJobId, CancellationToken cancellationToken)
        {
            byte[] input;
            lock (_jobs) input = _jobs[scheduledJobId];
            WaitEntered.TrySetResult();
            if (WaitGate is { } gate) await gate.Task.ConfigureAwait(false);
            if (YieldWithCapturedContext) await Task.Delay(1); // deliberately without ConfigureAwait(false)
            if (ForcedWaitStatus is { } forced) return new CompactionServiceWaitResult(forced, null);
            try
            {
                byte[] result = await RocksDatabase.OpenAndCompactAsync(new OpenAndCompactOptions(), dbPath, scheduledJobId, input,
                    new CompactionServiceOptionsOverride { FileSystem = fs, MergeOperator = merge }, cancellationToken);
                Interlocked.Increment(ref Completed);
                if (CorruptResult) result = [1, 0, 0, 0, (byte)'x'];
                return new CompactionServiceWaitResult(CompactionServiceJobStatus.Success, result);
            }
            catch (OpenAndCompactException e)
            {
                return new CompactionServiceWaitResult(CompactionServiceJobStatus.Failure, e.Result);
            }
        }

        public override void OnInstallation(string scheduledJobId, CompactionServiceJobStatus status)
        {
            InstallThread = Thread.CurrentThread.Name;
            lock (Installed) Installed.Add((scheduledJobId, status));
        }
    }

    private static (RocksDatabase Db, InProcessService Service) Open(MemoryFileSystem fs, bool autoCompactions)
    {
        var merge = new StringAppendMergeOperator();
        var svc = new InProcessService(DbPath, fs, merge);
        DbOptions o = NewOptions(fs);
        o.CompactionService = svc;
        var cfo = new ColumnFamilyOptions { MergeOperator = merge, DisableAutoCompactions = !autoCompactions, Level0FileNumCompactionTrigger = 4 };
        return (RocksDatabase.Open(DbPath, o, cfo), svc);
    }

    private static void FillFiles(RocksDatabase db, int files, int keys)
    {
        for (int f = 0; f < files; f++)
        {
            for (int i = 0; i < keys; i++) db.Put(Key(i), Value(i, f));
            db.Merge(B("m"), B("op" + f));
            db.Delete(Key(f));
            db.Flush();
        }
    }

    [TestMethod]
    public void ManualCompactionRunsRemotely()
    {
        MemoryFileSystem fs = NewFs();
        (RocksDatabase db, InProcessService svc) = Open(fs, autoCompactions: false);
        using (db)
        {
            FillFiles(db, 3, 50);
            using Snapshot snap = db.GetSnapshot();
            db.Put(Key(10), B("after-snapshot"));
            db.Flush();
            db.CompactRange();
            Assert.AreEqual(1, svc.Completed);
            Assert.AreEqual(1, svc.Infos.Count);
            Assert.IsTrue(svc.Infos[0].IsManualCompaction);
            Assert.AreEqual(db.DbSessionId, svc.Infos[0].DbSessionId);
            Assert.AreEqual(CompactionServiceJobStatus.Success, svc.Installed[0].Item2);
            foreach (LiveFileMetadata f in db.GetLiveFilesMetadata())
            {
                Assert.AreEqual(6, f.Level);
                // 11.14 (9d3733d9d): installed remote outputs are compaction outputs owned since the worker created them.
                Assert.AreEqual(new DataFileProvenance { Origin = DataFileOrigin.Compaction }, f.DataFileProvenance);
                Assert.AreNotEqual(0UL, f.FileCreationTime);
                Assert.AreEqual(f.FileCreationTime, f.DbOwnershipStartTime);
            }
            Assert.AreEqual("op0,op1,op2", GetString(db, "m"));
            Assert.IsNull(GetString(db, S(Key(2))!));
            Assert.AreEqual("after-snapshot", GetString(db, S(Key(10))!));
            // The snapshot still sees the older version (the worker honored the snapshot list).
            Assert.AreEqual(S(Value(10, 2)), GetString(db, S(Key(10))!, snap));
            // The worker's output directory is empty now (files renamed into the DB).
            foreach (string child in fs.GetChildren(DbPath + "/job-1")) Assert.IsFalse(child.EndsWith(".sst", StringComparison.Ordinal), child);
        }
        using RocksDatabase re = RocksDatabase.Open(DbPath, NewOptions(fs), new ColumnFamilyOptions { MergeOperator = new StringAppendMergeOperator() });
        Assert.AreEqual("op0,op1,op2", GetString(re, "m"));
        Assert.AreEqual(S(Value(20, 2)), GetString(re, S(Key(20))!));
    }

    [TestMethod]
    public async Task CompactRangeAsyncAwaitsTheService()
    {
        MemoryFileSystem fs = NewFs();
        (RocksDatabase db, InProcessService svc) = Open(fs, autoCompactions: false);
        using (db)
        {
            FillFiles(db, 3, 50);
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            svc.WaitGate = gate;
            ValueTask compaction = db.CompactRangeAsync();
            await svc.WaitEntered.Task.WaitAsync(TimeSpan.FromSeconds(30));
            // The worker has not answered: the call is pending, holding no thread (the LOW thread that called the
            // service returned to its pool).
            Assert.IsFalse(compaction.IsCompleted);
            Assert.AreEqual(0, svc.Completed);
            Assert.IsTrue(svc.ScheduleThread?.StartsWith("rocksdb:low", StringComparison.Ordinal) == true, svc.ScheduleThread);
            gate.SetResult();
            await compaction.AsTask().WaitAsync(TimeSpan.FromSeconds(30));
            Assert.AreEqual(1, svc.Completed);
            Assert.AreEqual(CompactionServiceJobStatus.Success, svc.Installed[0].Item2);
            // The installation continued on a compaction thread, not on the thread that completed the worker's task.
            Assert.IsTrue(svc.InstallThread?.StartsWith("rocksdb:low", StringComparison.Ordinal) == true, svc.InstallThread);
            foreach (LiveFileMetadata f in db.GetLiveFilesMetadata()) Assert.AreEqual(6, f.Level);
            Assert.AreEqual("op0,op1,op2", GetString(db, "m"));
            Assert.AreEqual(S(Value(20, 2)), GetString(db, S(Key(20))!));
        }
    }

    [TestMethod]
    public async Task CompactRangeAsyncFallsBackToLocalAfterAnAsyncWait()
    {
        MemoryFileSystem fs = NewFs();
        (RocksDatabase db, InProcessService svc) = Open(fs, autoCompactions: false);
        using (db)
        {
            FillFiles(db, 2, 20);
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            svc.WaitGate = gate;
            svc.ForcedWaitStatus = CompactionServiceJobStatus.UseLocal;
            ValueTask compaction = db.CompactRangeAsync();
            await svc.WaitEntered.Task.WaitAsync(TimeSpan.FromSeconds(30));
            Assert.IsFalse(compaction.IsCompleted);
            gate.SetResult();
            await compaction.AsTask().WaitAsync(TimeSpan.FromSeconds(30));
            Assert.AreEqual(0, svc.Completed);
            foreach (LiveFileMetadata f in db.GetLiveFilesMetadata()) Assert.AreEqual(6, f.Level);
            Assert.AreEqual(S(Value(5, 1)), GetString(db, S(Key(5))!));
        }
    }

    [TestMethod]
    public void SyncCompactRangeOnASingleThreadedContextDoesNotDeadlock()
    {
        MemoryFileSystem fs = NewFs();
        (RocksDatabase db, InProcessService svc) = Open(fs, autoCompactions: false);
        using (db)
        {
            FillFiles(db, 3, 50);
            svc.YieldWithCapturedContext = true;
            var context = new QueueingSynchronizationContext();
            Exception? failure = null;
            var caller = new Thread(() =>
            {
                SynchronizationContext.SetSynchronizationContext(context);
                try
                {
                    // The service's continuation would be posted to this context, which nobody pumps while the call blocks.
                    db.CompactRange();
                }
                catch (Exception e)
                {
                    failure = e;
                }
            }) { IsBackground = true, Name = "single-threaded-context" };
            caller.Start();
            bool finished = caller.Join(TimeSpan.FromSeconds(30));
            if (!finished)
            {
                // Unblock the deadlocked call so the DB can close, then fail.
                context.RunPosted();
                caller.Join(TimeSpan.FromSeconds(30));
            }
            Assert.IsTrue(finished, "CompactRange deadlocked on the caller's SynchronizationContext");
            Assert.IsNull(failure, failure?.ToString());
            Assert.AreEqual(0, context.PostedCount);
            Assert.AreEqual(1, svc.Completed);
            Assert.AreEqual("op0,op1,op2", GetString(db, "m"));
        }
    }

    /// <summary>A single-threaded context (UI / legacy ASP.NET style) that runs posted callbacks only when pumped.</summary>
    private sealed class QueueingSynchronizationContext : SynchronizationContext
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<(SendOrPostCallback, object?)> _posted = new();
        private int _postedCount;

        public int PostedCount => Volatile.Read(ref _postedCount);

        public override void Post(SendOrPostCallback d, object? state)
        {
            Interlocked.Increment(ref _postedCount);
            _posted.Enqueue((d, state));
        }

        public override void Send(SendOrPostCallback d, object? state) => throw new NotSupportedException();

        public void RunPosted()
        {
            while (_posted.TryDequeue(out (SendOrPostCallback Callback, object? State) item)) item.Callback(item.State);
        }
    }

    [TestMethod]
    public void AutomaticCompactionsRunRemotely()
    {
        MemoryFileSystem fs = NewFs();
        (RocksDatabase db, InProcessService svc) = Open(fs, autoCompactions: true);
        using (db)
        {
            FillFiles(db, 8, 30);
            db.WaitForCompact();
            Assert.IsTrue(svc.Completed >= 1);
            Assert.IsFalse(svc.Infos[0].IsManualCompaction);
            Assert.AreEqual(CompactionReason.LevelL0FilesNum, svc.Infos[0].CompactionReason);
            Assert.AreEqual("op0,op1,op2,op3,op4,op5,op6,op7", GetString(db, "m"));
            for (int i = 8; i < 30; i++) Assert.AreEqual(S(Value(i, 7)), GetString(db, S(Key(i))!));
        }
    }

    [TestMethod]
    public void UseLocalAndFailures()
    {
        MemoryFileSystem fs = NewFs();
        (RocksDatabase db, InProcessService svc) = Open(fs, autoCompactions: false);
        using (db)
        {
            FillFiles(db, 2, 20);
            // kUseLocal at Schedule: compacted locally.
            svc.ScheduleStatus = CompactionServiceJobStatus.UseLocal;
            db.CompactRange();
            Assert.AreEqual(0, svc.Completed);
            Assert.AreEqual(S(Value(5, 1)), GetString(db, S(Key(5))!));

            // A malformed result is declined (OnInstallation(kUseLocal)) and the compaction runs locally.
            svc.ScheduleStatus = CompactionServiceJobStatus.Success;
            svc.CorruptResult = true;
            FillFiles(db, 2, 20);
            db.CompactRange();
            Assert.AreEqual(CompactionServiceJobStatus.UseLocal, svc.Installed[^1].Item2);
            Assert.AreEqual(S(Value(5, 1)), GetString(db, S(Key(5))!));

            // kFailure fails the compaction.
            svc.CorruptResult = false;
            svc.ForcedWaitStatus = CompactionServiceJobStatus.Failure;
            FillFiles(db, 2, 20);
            RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() => db.CompactRange());
            Assert.AreEqual(StatusCode.Incomplete, e.Code);
            // Like upstream (kCompaction errors are fatal with paranoid_checks), the failure stops background work.
            Assert.IsNotNull(db.BackgroundError);
            Assert.AreEqual(S(Value(5, 1)), GetString(db, S(Key(5))!));
        }
        (db, svc) = Open(fs, autoCompactions: false);
        using (db)
        {
            svc.ForcedWaitStatus = CompactionServiceJobStatus.Aborted;
            RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() => db.CompactRange());
            Assert.AreEqual(StatusCode.Aborted, e.Code, e.Message);
            Assert.AreEqual(S(Value(5, 1)), GetString(db, S(Key(5))!));
        }
    }

    [TestMethod]
    public void WorkerReportsCancellationAndMissingFiles()
    {
        MemoryFileSystem fs = NewFs();
        byte[]? captured = null;
        var capture = new CaptureService(b => captured = b);
        DbOptions o = NewOptions(fs);
        o.CompactionService = capture;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, o, new ColumnFamilyOptions { DisableAutoCompactions = true }))
        {
            FillFilesPlain(db);
            db.CompactRange(); // UseLocal after capturing the input
        }
        Assert.IsNotNull(captured);
        var ov = new CompactionServiceOptionsOverride { FileSystem = fs };
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        RocksDbException e = Assert.ThrowsExactly<RocksDbException>(() =>
            RocksDatabase.OpenAndCompact(new OpenAndCompactOptions { Canceled = cts.Token }, DbPath, "jobx", captured, ov));
        Assert.AreEqual(StatusCode.Incomplete, e.Code);
        Assert.AreEqual(StatusSubCode.ManualCompactionPaused, e.SubCode);
        // The input files were compacted away locally: the worker fails with InvalidArgument and a serialized result.
        OpenAndCompactException oe = Assert.ThrowsExactly<OpenAndCompactException>(() => RocksDatabase.OpenAndCompact(DbPath, "joby", captured, ov));
        Assert.AreEqual(StatusCode.InvalidArgument, oe.Code);
        Assert.AreEqual(StatusCode.InvalidArgument, CompactionServiceFormat.ReadResult(oe.Result).StatusCode);
    }

    private static void FillFilesPlain(RocksDatabase db)
    {
        for (int f = 0; f < 2; f++)
        {
            for (int i = 0; i < 10; i++) db.Put(Key(i), Value(i, f));
            db.Flush();
        }
    }

    private sealed class CaptureService(Action<byte[]> onInput) : CompactionService
    {
        public override string Name => "Capture";

        public override ValueTask<CompactionServiceScheduleResponse> ScheduleAsync(CompactionServiceJobInfo info, ReadOnlyMemory<byte> input,
            CancellationToken cancellationToken)
        {
            onInput(input.ToArray());
            return ValueTask.FromResult(new CompactionServiceScheduleResponse("", CompactionServiceJobStatus.UseLocal));
        }
    }
}
