using System.Text;
using RocksDb.Managed.Db;
using RocksDb.Managed.Env;
using static RocksDb.Managed.Tests.Db.DbTestUtil;

namespace RocksDb.Managed.Tests.Db;

/// <summary>
/// Ports of the merge-before-filter cases of db/compaction/compaction_service_test.cc (#15517): routing by
/// <see cref="CompactionService.SupportsMergeBeforeFilter"/>, the worker's order acknowledgment and decline, and the
/// wire fields. The "remote" worker runs the managed OpenAndCompact in-process.
/// </summary>
[TestClass]
public sealed class MergeBeforeFilterRemoteTests
{
    private const string DbPath = "/mbf-remote";

    private sealed class Service(IFileSystem fs, MergeOperator merge) : CompactionService
    {
        private readonly Dictionary<string, byte[]> _jobs = new();
        public bool Supports = true;
        /// <summary>The filter the worker is configured with: the primary's unless <see cref="UseWorkerOverride"/>.</summary>
        public CompactionFilter? PrimaryFilter;
        public CompactionFilterFactory? PrimaryFactory;
        public bool UseWorkerOverride;
        public CompactionFilter? WorkerFilter;
        public CompactionFilterFactory? WorkerFactory;
        public Func<CompactionServiceResult, CompactionServiceResult>? ResultMutator;
        public readonly List<CompactionServiceJobInfo> Infos = new();
        public readonly List<CompactionServiceInput> Inputs = new();
        public int UseLocalInstallations;
        public CompactionServiceResult? LastResult;

        public override string Name => "MergeBeforeFilterService";

        public override bool SupportsMergeBeforeFilter => Supports;

        public override ValueTask<CompactionServiceScheduleResponse> ScheduleAsync(CompactionServiceJobInfo info, ReadOnlyMemory<byte> input,
            CancellationToken cancellationToken)
        {
            lock (_jobs)
            {
                Infos.Add(info);
                Inputs.Add(CompactionServiceFormat.ReadInput(input.Span));
                string id = "job-" + Infos.Count.ToString(System.Globalization.CultureInfo.InvariantCulture);
                _jobs[id] = input.ToArray();
                return ValueTask.FromResult(new CompactionServiceScheduleResponse(id, CompactionServiceJobStatus.Success));
            }
        }

        public override async ValueTask<CompactionServiceWaitResult> WaitAsync(string scheduledJobId, CancellationToken cancellationToken)
        {
            byte[] input;
            lock (_jobs) input = _jobs[scheduledJobId];
            CompactionServiceJobStatus status = CompactionServiceJobStatus.Success;
            byte[] result;
            try
            {
                result = await RocksDatabase.OpenAndCompactAsync(new OpenAndCompactOptions(), DbPath, scheduledJobId, input,
                    new CompactionServiceOptionsOverride
                    {
                        FileSystem = fs,
                        MergeOperator = merge,
                        CompactionFilter = UseWorkerOverride ? WorkerFilter : PrimaryFilter,
                        CompactionFilterFactory = UseWorkerOverride ? WorkerFactory : PrimaryFactory,
                    }, cancellationToken);
            }
            catch (OpenAndCompactException e)
            {
                status = CompactionServiceJobStatus.Failure;
                result = e.Result;
            }
            LastResult = CompactionServiceFormat.ReadResult(result);
            if (ResultMutator is { } mutate) result = CompactionServiceFormat.Write(mutate(CompactionServiceFormat.ReadResult(result)));
            return new CompactionServiceWaitResult(status, result);
        }

        public override void OnInstallation(string scheduledJobId, CompactionServiceJobStatus status)
        {
            if (status == CompactionServiceJobStatus.UseLocal) Interlocked.Increment(ref UseLocalInstallations);
        }
    }

    private static (RocksDatabase Db, Service Svc) Open(MergeFilterTrace trace, CompactionFilter? filter, CompactionFilterFactory? factory,
        RecordingMergeOperator? merge = null)
    {
        MemoryFileSystem fs = NewFs();
        merge ??= new RecordingMergeOperator(trace);
        var svc = new Service(fs, merge) { PrimaryFilter = filter, PrimaryFactory = factory };
        DbOptions o = NewOptions(fs);
        o.CompactionService = svc;
        var cf = new ColumnFamilyOptions { DisableAutoCompactions = true, MergeOperator = merge, CompactionFilter = filter, CompactionFilterFactory = factory };
        return (RocksDatabase.Open(DbPath, o, cf), svc);
    }

    private static List<string> L0Files(RocksDatabase db)
    {
        var names = new List<string>();
        foreach (LiveFileMetadata f in db.GetLiveFilesMetadata())
        {
            if (f.Level == 0) names.Add(f.Name);
        }
        return names;
    }

    private static string Get(RocksDatabase db, string key) => GetString(db, key) ?? "NOT_FOUND";

    private static void BaseAndOperand(RocksDatabase db)
    {
        db.Put(B("a"), B("base"));
        db.Flush();
        db.Merge(B("a"), B("M"));
        db.Flush();
    }

    [TestMethod]
    public void RemoteFullResults()
    {
        foreach (bool useFactory in new[] { false, true })
        {
            foreach (CompactionFilterDecision decision in new[]
                     {
                         CompactionFilterDecision.Keep, CompactionFilterDecision.ChangeValue, CompactionFilterDecision.Remove, CompactionFilterDecision.Purge,
                     })
            {
                if (useFactory && decision == CompactionFilterDecision.ChangeValue) continue;
                string ctx = "factory=" + useFactory + " decision=" + decision;
                var trace = new MergeFilterTrace();
                var filter = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace) { Replacement = "replacement" };
                var factory = new RecordingMergeFilterFactory(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
                (RocksDatabase db, Service svc) = Open(trace, useFactory ? null : filter, useFactory ? factory : null);
                using (db)
                {
                    db.Put(B("a"), B("older"));
                    db.Flush();
                    using Snapshot snapshot = db.GetSnapshot();
                    db.CompactFiles(L0Files(db), 2);
                    int previousJobs = svc.Infos.Count;
                    filter.ValueDecision = decision;
                    factory.ValueDecision = decision;
                    BaseAndOperand(db);
                    trace.Clear();
                    db.CompactFiles(L0Files(db), 1);
                    Assert.AreEqual(previousJobs + 1, svc.Infos.Count, ctx);
                    Assert.IsTrue(svc.Infos[^1].MergeBeforeFilter, ctx);
                    Assert.IsTrue(svc.Inputs[^1].MergeBeforeFilter, ctx);
                    trace.AssertEvents("full:a:baseM", "value:a:baseM");
                    Assert.AreEqual(StatusCode.Ok, svc.LastResult!.StatusCode, ctx);
                    Assert.AreEqual(CompactionServiceResult.MergeBeforeFilterVersionCurrent, svc.LastResult.MergeBeforeFilterVersion, ctx);
                    Assert.IsFalse(svc.LastResult.MergeOrderMismatch, ctx);
                    Assert.AreEqual(0, svc.UseLocalInstallations, ctx);
                    string expected = decision switch
                    {
                        CompactionFilterDecision.Keep => "baseM",
                        CompactionFilterDecision.ChangeValue => "replacement",
                        _ => "NOT_FOUND",
                    };
                    Assert.AreEqual(expected, Get(db, "a"), ctx);
                    Assert.AreEqual("older", GetString(db, "a", snapshot), ctx);
                }
            }
        }
    }

    [TestMethod]
    public void UnsupportedServiceRunsMergeBeforeFilterLocally()
    {
        // CompactionJob::ShouldUseLocalCompaction (MergeBeforeFilterLocal); default-order jobs still run remotely.
        foreach (CompactionFilterMergeOrder order in new[] { CompactionFilterMergeOrder.MergeBeforeFilter, CompactionFilterMergeOrder.FilterBeforeMerge })
        {
            var trace = new MergeFilterTrace();
            var filter = new RecordingMergeFilter(order, trace);
            (RocksDatabase db, Service svc) = Open(trace, filter, null);
            using (db)
            {
                svc.Supports = false;
                BaseAndOperand(db);
                db.CompactRange();
                Assert.AreEqual("baseM", Get(db, "a"));
                Assert.AreEqual(order == CompactionFilterMergeOrder.MergeBeforeFilter ? 0 : 1, svc.Infos.Count, order.ToString());
                if (order == CompactionFilterMergeOrder.FilterBeforeMerge)
                {
                    Assert.IsFalse(svc.Infos[0].MergeBeforeFilter);
                    Assert.AreEqual(0UL, svc.LastResult!.MergeBeforeFilterVersion);
                }
            }
        }
    }

    [TestMethod]
    public void RemoteAcknowledgmentFallback()
    {
        foreach (ulong acknowledgment in new ulong[] { 0, 2 })
        {
            var trace = new MergeFilterTrace();
            var filter = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace) { ValueDecision = CompactionFilterDecision.Purge };
            (RocksDatabase db, Service svc) = Open(trace, filter, null);
            using (db)
            {
                svc.ResultMutator = r =>
                {
                    Assert.AreEqual(StatusCode.Ok, r.StatusCode);
                    r.MergeBeforeFilterVersion = acknowledgment;
                    return r;
                };
                BaseAndOperand(db);
                trace.Clear();
                db.CompactRange();
                Assert.AreEqual("NOT_FOUND", Get(db, "a"));
                Assert.AreEqual(1, svc.Infos.Count);
                Assert.AreEqual(1, svc.UseLocalInstallations);
                // The worker's run, then the local one.
                trace.AssertEvents("full:a:baseM", "value:a:baseM", "full:a:baseM", "value:a:baseM");
            }
        }
    }

    [TestMethod]
    public void RemotePartialAndDeclined()
    {
        foreach (bool partialSuccess in new[] { false, true })
        {
            foreach (CompactionFilterDecision decision in new[] { CompactionFilterDecision.Keep, CompactionFilterDecision.ChangeValue, CompactionFilterDecision.Remove })
            {
                string ctx = "partial=" + partialSuccess + " decision=" + decision;
                var trace = new MergeFilterTrace();
                var merge = new RecordingMergeOperator(trace) { PartialSuccess = partialSuccess };
                var filter = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace) { OperandDecision = decision, Replacement = "X" };
                (RocksDatabase db, Service svc) = Open(trace, filter, null, merge);
                using (db)
                {
                    db.Put(B("a"), B("base"));
                    db.Flush();
                    db.CompactFiles(L0Files(db), 2);
                    db.Merge(B("a"), B("A"));
                    db.Flush();
                    db.Merge(B("a"), B("B"));
                    db.Flush();
                    trace.Clear();
                    db.CompactFiles(L0Files(db), 1);
                    Assert.AreEqual(0, svc.UseLocalInstallations, ctx);
                    if (partialSuccess) trace.AssertEvents("partial:a:AB", "operand:a:AB");
                    else trace.AssertEvents("partial:a:AB", "operand:a:B", "operand:a:A");
                    string expected = decision switch
                    {
                        CompactionFilterDecision.Keep => "baseAB",
                        CompactionFilterDecision.ChangeValue => partialSuccess ? "baseX" : "baseXX",
                        _ => "base",
                    };
                    Assert.AreEqual(expected, Get(db, "a"), ctx);
                }
            }
        }
    }

    [TestMethod]
    public void RemoteErrorsDoNotFallBack()
    {
        foreach (bool factoryMismatch in new[] { false, true })
        {
            var trace = new MergeFilterTrace();
            var merge = new RecordingMergeOperator(trace);
            var filter = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
            var factory = new RecordingMergeFilterFactory(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
            (RocksDatabase db, Service svc) = Open(trace, filter, null, merge);
            using (db)
            {
                if (factoryMismatch)
                {
                    factory.InstanceOrder = CompactionFilterMergeOrder.FilterBeforeMerge;
                    svc.UseWorkerOverride = true;
                    svc.WorkerFactory = factory;
                }
                else
                {
                    merge.FailFull = true;
                    merge.FailureScope = MergeOperationFailureScope.TryMerge;
                }
                BaseAndOperand(db);
                trace.Clear();
                var ex = Assert.ThrowsExactly<RocksDbException>(() => db.CompactRange());
                Assert.AreEqual(0, svc.UseLocalInstallations);
                Assert.AreNotEqual(StatusCode.Ok, svc.LastResult!.StatusCode);
                Assert.IsFalse(svc.LastResult.MergeOrderMismatch);
                Assert.AreEqual(0, svc.LastResult.OutputFiles.Count);
                if (factoryMismatch)
                {
                    Assert.AreEqual(StatusCode.InvalidArgument, ex.Code);
                    Assert.AreEqual(0, trace.Events().Count);
                }
            }
        }
    }

    [TestMethod]
    public void RemoteInvalidDecline()
    {
        var trace = new MergeFilterTrace();
        var filter = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
        (RocksDatabase db, Service svc) = Open(trace, filter, null);
        using (db)
        {
            svc.ResultMutator = r =>
            {
                Assert.AreEqual(StatusCode.Ok, r.StatusCode);
                r.StatusCode = StatusCode.IOError;
                r.StatusMessage = "Injected worker error";
                r.MergeOrderMismatch = true;
                r.MergeBeforeFilterVersion = 0;
                r.Stats.NumInputRecords = 0;
                r.OutputFiles.Clear();
                return r;
            };
            BaseAndOperand(db);
            var ex = Assert.ThrowsExactly<RocksDbException>(() => db.CompactRange());
            Assert.AreEqual(StatusCode.Corruption, ex.Code);
            Assert.AreEqual("baseM", Get(db, "a"));
            Assert.AreEqual(0, svc.UseLocalInstallations);
        }
    }

    [TestMethod]
    public void RemoteWorkerOrderMismatch()
    {
        foreach (bool newOrderPrimary in new[] { false, true })
        {
            var trace = new MergeFilterTrace();
            var legacy = new RecordingMergeFilter(CompactionFilterMergeOrder.FilterBeforeMerge, trace);
            var newer = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
            (RocksDatabase db, Service svc) = Open(trace, newOrderPrimary ? newer : legacy, null);
            using (db)
            {
                svc.UseWorkerOverride = true;
                svc.WorkerFilter = newOrderPrimary ? legacy : newer;
                BaseAndOperand(db);
                trace.Clear();
                db.CompactRange();
                Assert.AreEqual("baseM", Get(db, "a"));
                Assert.AreEqual(1, svc.UseLocalInstallations, "newOrderPrimary=" + newOrderPrimary);
                CompactionServiceResult r = svc.LastResult!;
                Assert.AreEqual(StatusCode.NotSupported, r.StatusCode);
                Assert.IsTrue(r.MergeOrderMismatch);
                Assert.AreEqual(0, r.OutputFiles.Count);
                Assert.AreEqual(0UL, r.Stats.NumInputRecords);
            }
        }
    }

    [TestMethod]
    public void NullWorkerFilterRunsRemotely()
    {
        var trace = new MergeFilterTrace();
        var factory = new RecordingMergeFilterFactory(CompactionFilterMergeOrder.MergeBeforeFilter, trace) { ReturnNull = true };
        (RocksDatabase db, Service svc) = Open(trace, null, factory);
        using (db)
        {
            BaseAndOperand(db);
            db.CompactRange();
            Assert.AreEqual("baseM", Get(db, "a"));
            // Without a filter both orders give the same output, so the worker accepts.
            Assert.AreEqual(1, svc.Infos.Count);
            Assert.AreEqual(0, svc.UseLocalInstallations);
            Assert.AreEqual(StatusCode.Ok, svc.LastResult!.StatusCode);
            Assert.IsFalse(svc.LastResult.MergeOrderMismatch);
            Assert.AreEqual(CompactionServiceResult.MergeBeforeFilterVersionCurrent, svc.LastResult.MergeBeforeFilterVersion);
            foreach (string e in trace.Events()) Assert.StartsWith("full:", e);
        }
    }

    [TestMethod]
    public void RemoteWireVersions()
    {
        foreach (bool newOrder in new[] { false, true })
        {
            byte[] serialized = CompactionServiceFormat.Write(new CompactionServiceInput { MergeBeforeFilter = newOrder });
            // Both orders use the existing format; old workers ignore the new field.
            Assert.AreEqual(1, serialized[0]);
            Assert.AreEqual(newOrder, CompactionServiceFormat.ReadInput(serialized).MergeBeforeFilter);
        }
        byte[] legacy = [1, 0, 0, 0, .. Encoding.UTF8.GetBytes("output_level=0;")];
        // A request from an old primary has no field and decodes as the default order; so does an old worker's result.
        Assert.IsFalse(CompactionServiceFormat.ReadInput(legacy).MergeBeforeFilter);
        CompactionServiceResult decoded = CompactionServiceFormat.ReadResult(legacy);
        Assert.AreEqual(StatusCode.Ok, decoded.StatusCode);
        Assert.AreEqual(0UL, decoded.MergeBeforeFilterVersion);
        Assert.IsFalse(decoded.MergeOrderMismatch);
        var withFields = new CompactionServiceResult { MergeBeforeFilterVersion = 1, MergeOrderMismatch = true };
        CompactionServiceResult roundTrip = CompactionServiceFormat.ReadResult(CompactionServiceFormat.Write(withFields));
        Assert.AreEqual(1UL, roundTrip.MergeBeforeFilterVersion);
        Assert.IsTrue(roundTrip.MergeOrderMismatch);
    }
}
