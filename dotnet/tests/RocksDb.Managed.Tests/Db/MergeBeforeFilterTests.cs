using System.Buffers;
using System.Text;
using RocksDb.Managed.Db;
using RocksDb.Managed.Env;
using RocksDb.Managed.Options;
using RocksDb.Managed.Tests.Iterators;
using RocksDb.Managed.Utilities.Transactions;
using static RocksDb.Managed.Tests.Db.DbTestUtil;
using EntryType = RocksDb.Managed.Db.EntryType;

namespace RocksDb.Managed.Tests.Db;

/// <summary>
/// Test helpers of test_util/merge_filter_test_util.h (#15517): a trace of the merge operator and filter calls, a filter
/// that records what it sees and returns configurable decisions, an appending merge operator with optional partial
/// merge / failures, and a factory of recording filters.
/// </summary>
internal sealed class MergeFilterTrace
{
    private readonly List<string> _events = new();

    public void Add(string e)
    {
        lock (_events) _events.Add(e);
    }

    public List<string> Events()
    {
        lock (_events) return new List<string>(_events);
    }

    public void Clear()
    {
        lock (_events) _events.Clear();
    }

    public void AssertEvents(params string[] expected)
    {
        List<string> actual = Events();
        CollectionAssert.AreEqual(expected, actual, string.Join(" | ", actual));
    }
}

internal sealed class RecordingMergeFilter(CompactionFilterMergeOrder order, MergeFilterTrace trace) : CompactionFilter
{
    public CompactionFilterDecision ValueDecision = CompactionFilterDecision.Keep;
    public CompactionFilterDecision OperandDecision = CompactionFilterDecision.Keep;
    public CompactionFilterDecision BlobDecision = CompactionFilterDecision.Undetermined;
    public string ActionKey = "";
    public string ActionValue = "";
    public string Replacement = "";
    public string SkipTarget = "";
    public (string Name, string Value)[] ReplacementColumns = [];
    public int BlobKeyCalls;

    public override string Name => "RecordingMergeFilter";

    public override CompactionFilterMergeOrder MergeOrder => order;

    public override bool SupportsFilterV4 => true;

    public override CompactionFilterDecision Filter(int level, ReadOnlySpan<byte> key, CompactionFilterValueType valueType,
        ReadOnlySpan<byte> existingValue, IBufferWriter<byte> newValue, IBufferWriter<byte> skipUntil) =>
        throw new InvalidOperationException("FilterV4 is overridden");

    public override CompactionFilterDecision FilterV4(int level, ReadOnlySpan<byte> key, CompactionFilterValueType valueType,
        ReadOnlySpan<byte> existingValue, WideColumns? existingColumns, IBufferWriter<byte> newValue, List<WideColumn> newColumns,
        IBufferWriter<byte> skipUntil, WideColumnBlobResolver? blobResolver)
    {
        string payload = Encoding.UTF8.GetString(existingValue);
        string kind = "value";
        if (valueType == CompactionFilterValueType.MergeOperand)
        {
            kind = "operand";
        }
        else if (valueType == CompactionFilterValueType.WideColumnEntity)
        {
            kind = blobResolver is not null ? "lazy_entity" : "entity";
            foreach (WideColumn c in existingColumns!)
            {
                if (c.Name.IsEmpty) payload = Encoding.UTF8.GetString(c.Value.Span);
            }
        }
        string k = Encoding.UTF8.GetString(key);
        trace.Add(kind + ":" + k + ":" + payload);
        if ((ActionKey.Length > 0 && k != ActionKey) || (ActionValue.Length > 0 && payload != ActionValue)) return CompactionFilterDecision.Keep;
        CompactionFilterDecision decision = valueType == CompactionFilterValueType.MergeOperand ? OperandDecision : ValueDecision;
        if (decision == CompactionFilterDecision.ChangeValue) newValue.Write(B(Replacement));
        if (decision == CompactionFilterDecision.ChangeWideColumnEntity)
        {
            foreach ((string n, string v) in ReplacementColumns) newColumns.Add(new WideColumn(B(n), B(v)));
        }
        skipUntil.Write(B(SkipTarget));
        return decision;
    }

    public override CompactionFilterDecision FilterBlobByKey(int level, ReadOnlySpan<byte> key, IBufferWriter<byte> newValue, IBufferWriter<byte> skipUntil)
    {
        Interlocked.Increment(ref BlobKeyCalls);
        return ActionKey.Length == 0 || Encoding.UTF8.GetString(key) == ActionKey ? BlobDecision : CompactionFilterDecision.Undetermined;
    }
}

internal sealed class RecordingMergeOperator(MergeFilterTrace trace) : MergeOperator
{
    public bool PartialSuccess = true;
    public bool AllowSingle;
    public bool FailFull;
    public MergeOperationFailureScope FailureScope = MergeOperationFailureScope.TryMerge;

    public override string Name => "RecordingMergeOperator";

    public override bool AllowSingleOperand => AllowSingle;

    public override bool FullMerge(ReadOnlySpan<byte> key, bool hasExistingValue, ReadOnlySpan<byte> existingValue, in MergeOperands operands,
        IBufferWriter<byte> result) => FullMerge(key, hasExistingValue, existingValue, operands, result, out _);

    public override bool FullMerge(ReadOnlySpan<byte> key, bool hasExistingValue, ReadOnlySpan<byte> existingValue, in MergeOperands operands,
        IBufferWriter<byte> result, out MergeOperationFailureScope failureScope)
    {
        var sb = new StringBuilder(hasExistingValue ? Encoding.UTF8.GetString(existingValue) : "");
        for (int i = 0; i < operands.Count; i++) sb.Append(Encoding.UTF8.GetString(operands[i]));
        trace.Add("full:" + Encoding.UTF8.GetString(key) + ":" + sb);
        failureScope = FailureScope;
        if (FailFull) return false;
        result.Write(B(sb.ToString()));
        return true;
    }

    public override bool PartialMerge(ReadOnlySpan<byte> key, in MergeOperands operands, IBufferWriter<byte> result)
    {
        var sb = new StringBuilder();
        for (int i = 0; i < operands.Count; i++) sb.Append(Encoding.UTF8.GetString(operands[i]));
        trace.Add("partial:" + Encoding.UTF8.GetString(key) + ":" + sb);
        if (!PartialSuccess) return false;
        result.Write(B(sb.ToString()));
        return true;
    }
}

internal sealed class RecordingMergeFilterFactory(CompactionFilterMergeOrder order, MergeFilterTrace trace) : CompactionFilterFactory
{
    private readonly CompactionFilterMergeOrder _order = order;
    public CompactionFilterMergeOrder InstanceOrder = order;
    public bool FilterOtherReason;
    public TableFileCreationReason OtherReason = TableFileCreationReason.Flush;
    public bool ReturnNull;
    public CompactionFilterDecision OperandDecision = CompactionFilterDecision.Keep;
    public CompactionFilterDecision ValueDecision = CompactionFilterDecision.Keep;
    public int Creations;

    public override string Name => "RecordingMergeFilterFactory";

    public override CompactionFilterMergeOrder MergeOrder => _order;

    public override bool ShouldFilterTableFileCreation(TableFileCreationReason reason) =>
        reason == TableFileCreationReason.Compaction || (FilterOtherReason && reason == OtherReason);

    public override CompactionFilter? CreateCompactionFilter(in CompactionFilterContext context)
    {
        Interlocked.Increment(ref Creations);
        if (ReturnNull) return null;
        return new RecordingMergeFilter(InstanceOrder, trace) { OperandDecision = OperandDecision, ValueDecision = ValueDecision };
    }
}

/// <summary>
/// Ports of the merge-before-filter cases of db/compaction/compaction_iterator_test.cc and db/merge_helper_test.cc
/// (#15517) on a vector-backed input.
/// </summary>
[TestClass]
public sealed class MergeBeforeFilterIteratorTests
{
    private static byte[] IKey(string user, ulong seq, EntryType t)
    {
        byte[] u = Encoding.UTF8.GetBytes(user);
        var k = new byte[u.Length + 8];
        DbFormat.AppendInternalKey(k, u, seq, t);
        return k;
    }

    /// <summary>
    /// A compaction of one L1 file into L1: bottommost (nothing below) or not (an L2 file overlaps every key, so
    /// KeyNotExistsBeyondOutputLevel is false, like upstream's FakeCompaction).
    /// </summary>
    private static Compaction MakeCompaction(bool bottommost)
    {
        var options = new ColumnFamilyOptions { NumLevels = 3, LevelCompactionDynamicLevelBytes = false, Ttl = 0 };
        var input = new FileMetaData { FileNumber = 1, FileSize = 1, Smallest = IKey("a", 100, EntryType.Value), Largest = IKey("z", 1, EntryType.Value) };
        var files = new FileMetaData[3][];
        files[0] = [];
        files[1] = [input];
        files[2] = bottommost ? [] : [new FileMetaData { FileNumber = 2, FileSize = 1, Smallest = IKey("a", 1, EntryType.Value), Largest = IKey("z", 1, EntryType.Value) }];
        var vs = new VersionStorageInfo(InternalKeyComparator.Bytewise, 3, options, files);
        return new Compaction(vs, options, [new CompactionInputFiles(1, [input])], 1, 1 << 20, 1 << 30, 0, RocksDb.Managed.Compression.CompressionType.None,
            new List<FileMetaData>(), CompactionReason.ManualCompaction, 0, false, true);
    }

    private sealed class Result
    {
        public readonly List<string> Output = new();
        public CompactionIterationStats Stats;
        public MergeHelper.MergeOutcome Outcome;
        public bool AggregateEligible;
    }

    /// <summary>
    /// Runs a merge-before-filter compaction iterator (the merge helper's latest snapshot is the newest snapshot, as in
    /// the upstream harness) and returns "user@seq:type=value" per output entry.
    /// </summary>
    private static Result Run((string Key, ulong Seq, EntryType Type, string Value)[] entries, MergeOperator merge, CompactionFilter filter,
        bool bottommost = false, ulong[]? snapshots = null, SnapshotChecker? checker = null)
    {
        snapshots ??= [];
        var input = new TestInternalIterator();
        foreach ((string k, ulong s, EntryType t, string v) in entries) input.Add(k, t, v, s);
        input.Finish();
        InternalKeyComparator icmp = InternalKeyComparator.Bytewise;
        RangeDelAggregator rangeDel = RangeDelAggregator.ForCompaction(icmp, snapshots);
        using var mh = new MergeHelper(icmp, merge, filter, snapshots.Length == 0 ? 0 : snapshots[^1], 1) { MergeOrder = filter.MergeOrder };
        using var it = new CompactionIterator(input, icmp, mh, snapshots, DbFormat.MaxSequenceNumber, rangeDel, MakeCompaction(bottommost), filter,
            true, default)
        {
            SnapshotChecker = checker,
            JobSnapshot = DbFormat.MaxSequenceNumber,
        };
        var result = new Result();
        input.SeekToFirst();
        for (it.SeekToFirst(); it.Valid; it.Next())
        {
            DbFormat.UnpackSequenceAndType(DbFormat.ExtractFooter(it.Key), out ulong seq, out EntryType t);
            result.Output.Add(Encoding.UTF8.GetString(it.UserKey) + "@" + seq + ":" + t + "=" + Encoding.UTF8.GetString(it.Value));
        }
        result.Stats = it.Stats;
        result.Outcome = mh.Outcome;
        result.AggregateEligible = mh.AggregateEligible;
        return result;
    }

    private static void AssertOutput(Result r, params string[] expected) =>
        CollectionAssert.AreEqual(expected, r.Output, string.Join(" | ", r.Output));

    private static (MergeFilterTrace, RecordingMergeOperator, RecordingMergeFilter) Setup()
    {
        var trace = new MergeFilterTrace();
        return (trace, new RecordingMergeOperator(trace), new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace));
    }

    [TestMethod]
    public void FullOrder()
    {
        (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
        Result r = Run([("a", 5, EntryType.Merge, "C"), ("a", 4, EntryType.Merge, "B"), ("a", 3, EntryType.Value, "A"), ("b", 2, EntryType.Value, "next")],
            merge, filter);
        AssertOutput(r, "a@5:Value=ABC", "b@2:Value=next");
        trace.AssertEvents("full:a:ABC", "value:a:ABC", "value:b:next");
        Assert.AreEqual(MergeHelper.MergeOutcome.Full, r.Outcome);
        Assert.IsTrue(r.AggregateEligible);
    }

    [TestMethod]
    public void PartialAndDecline()
    {
        foreach (bool partialSuccess in new[] { true, false })
        {
            (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
            merge.PartialSuccess = partialSuccess;
            filter.OperandDecision = CompactionFilterDecision.ChangeValue;
            filter.Replacement = "replacement";
            Result r = Run([("a", 5, EntryType.Merge, "B"), ("a", 4, EntryType.Merge, "A")], merge, filter);
            if (partialSuccess)
            {
                AssertOutput(r, "a@5:Merge=replacement");
                Assert.AreEqual(MergeHelper.MergeOutcome.Partial, r.Outcome);
                trace.AssertEvents("partial:a:AB", "operand:a:AB");
            }
            else
            {
                AssertOutput(r, "a@5:Merge=replacement", "a@4:Merge=replacement");
                Assert.AreEqual(MergeHelper.MergeOutcome.Uncombined, r.Outcome);
                trace.AssertEvents("partial:a:AB", "operand:a:B", "operand:a:A");
            }
        }
    }

    [TestMethod]
    public void SingleOperand()
    {
        foreach (bool allowSingle in new[] { false, true })
        {
            (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
            merge.AllowSingle = allowSingle;
            AssertOutput(Run([("a", 5, EntryType.Merge, "A")], merge, filter), "a@5:Merge=A");
            if (allowSingle) trace.AssertEvents("partial:a:A", "operand:a:A");
            else trace.AssertEvents("operand:a:A");
        }
    }

    [TestMethod]
    public void FullRemovalCursor()
    {
        foreach (bool bottommost in new[] { false, true })
        {
            foreach (bool snapshot in new[] { false, true })
            {
                foreach (CompactionFilterDecision decision in new[] { CompactionFilterDecision.Remove, CompactionFilterDecision.Purge })
                {
                    string ctx = $"bottommost={bottommost} snapshot={snapshot} decision={decision}";
                    (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
                    filter.ActionKey = "a";
                    filter.ValueDecision = decision;
                    Result r = Run([("a", 3, EntryType.Merge, "M"), ("a", 2, EntryType.Value, "base"), ("a", 1, EntryType.Value, "old"), ("b", 4, EntryType.Value, "next")],
                        merge, filter, bottommost, snapshot ? [1] : []);
                    var expected = new List<string>();
                    // kPurge becomes an ordinary Delete; it is dropped at the bottom when no snapshot needs it.
                    if (!bottommost || snapshot) expected.Add("a@3:Deletion=");
                    if (snapshot) expected.Add("a@" + (bottommost ? 0 : 1) + ":Value=old");
                    expected.Add("b@" + (bottommost && !snapshot ? 0 : 4) + ":Value=next");
                    CollectionAssert.AreEqual(expected, r.Output, ctx + ": " + string.Join(" | ", r.Output));
                    Assert.AreEqual(1, r.Stats.NumRecordDropUser, ctx);
                    trace.AssertEvents("full:a:baseM", "value:a:baseM", "value:b:next");
                }
            }
        }
    }

    [TestMethod]
    public void PartialRemovalPreservesBase()
    {
        foreach (bool partialSuccess in new[] { true, false })
        {
            (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
            merge.PartialSuccess = partialSuccess;
            filter.OperandDecision = CompactionFilterDecision.Remove;
            Result r = Run([("a", 4, EntryType.Merge, "B"), ("a", 3, EntryType.Merge, "A"), ("a", 2, EntryType.Value, "base")], merge, filter,
                snapshots: [2]);
            AssertOutput(r, "a@2:Value=base");
            Assert.AreEqual(partialSuccess ? 1 : 2, r.Stats.NumRecordDropUser);
            if (partialSuccess) trace.AssertEvents("partial:a:AB", "operand:a:AB", "value:a:base");
            else trace.AssertEvents("partial:a:AB", "operand:a:B", "operand:a:A", "value:a:base");
        }
    }

    [TestMethod]
    public void InvalidOperandDecision()
    {
        foreach (CompactionFilterDecision decision in new[]
                 {
                     CompactionFilterDecision.Purge, CompactionFilterDecision.ChangeWideColumnEntity, CompactionFilterDecision.Undetermined,
                     CompactionFilterDecision.ChangeBlobIndex, CompactionFilterDecision.IOError,
                 })
        {
            (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
            filter.OperandDecision = decision;
            var ex = Assert.ThrowsExactly<RocksDbException>(() => Run([("a", 5, EntryType.Merge, "A")], merge, filter));
            Assert.AreEqual(StatusCode.NotSupported, ex.Code, decision.ToString());
            trace.AssertEvents("operand:a:A");
        }
    }

    [TestMethod]
    public void UncombinedBatchIsFilteredBeforeOutput()
    {
        // MergeBeforeFilterSingleDeleteAndCancellation: the whole uncombined batch is filtered before its first operand
        // is output.
        (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
        merge.PartialSuccess = false;
        var input = new TestInternalIterator();
        input.Add("a", EntryType.Merge, "B", 5);
        input.Add("a", EntryType.Merge, "A", 4);
        input.Finish();
        InternalKeyComparator icmp = InternalKeyComparator.Bytewise;
        using var mh = new MergeHelper(icmp, merge, filter, 0, 1) { MergeOrder = CompactionFilterMergeOrder.MergeBeforeFilter };
        using var cts = new CancellationTokenSource();
        using var it = new CompactionIterator(input, icmp, mh, [], DbFormat.MaxSequenceNumber, RangeDelAggregator.ForCompaction(icmp, []),
            MakeCompaction(false), filter, true, cts.Token);
        input.SeekToFirst();
        it.SeekToFirst();
        Assert.IsTrue(it.Valid);
        trace.AssertEvents("partial:a:AB", "operand:a:B", "operand:a:A");
        cts.Cancel();
        Assert.ThrowsExactly<OperationCanceledException>(it.Next);
    }

    [TestMethod]
    public void DeletionAndExhaustedHistory()
    {
        foreach (bool deletionBase in new[] { false, true })
        {
            foreach (bool remove in new[] { false, true })
            {
                (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
                filter.ActionKey = "a";
                filter.ValueDecision = remove ? CompactionFilterDecision.Purge : CompactionFilterDecision.Keep;
                var entries = new List<(string, ulong, EntryType, string)> { ("a", 5, EntryType.Merge, "A") };
                if (deletionBase) entries.Add(("a", 4, EntryType.Deletion, ""));
                entries.Add(("b", 3, EntryType.Value, "next"));
                Result r = Run(entries.ToArray(), merge, filter, bottommost: true);
                if (remove) AssertOutput(r, "b@0:Value=next");
                else AssertOutput(r, "a@0:Value=A", "b@0:Value=next");
                Assert.AreEqual(remove ? 1 : 0, r.Stats.NumRecordDropUser);
                trace.AssertEvents("full:a:A", "value:a:A", "value:b:next");
            }
        }
    }

    [TestMethod]
    public void SequenceZeroOperandsAreNotOffered()
    {
        foreach (bool full in new[] { false, true })
        {
            foreach (bool partialSuccess in new[] { false, true })
            {
                foreach (bool allZero in new[] { false, true })
                {
                    (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
                    merge.PartialSuccess = partialSuccess;
                    var entries = new List<(string, ulong, EntryType, string)> { ("a", allZero ? 0UL : 5UL, EntryType.Merge, "B"), ("a", 0, EntryType.Merge, "A") };
                    if (full) entries.Add(("a", 0, EntryType.Value, "base"));
                    Result r = Run(entries.ToArray(), merge, filter);
                    Assert.IsFalse(r.AggregateEligible);
                    var expected = new List<string> { full ? "full:a:baseAB" : "partial:a:AB" };
                    if (!full && !partialSuccess && !allZero) expected.Add("operand:a:B");
                    trace.AssertEvents(expected.ToArray());
                    if (full) Assert.AreEqual(1, r.Output.Count);
                    else if (partialSuccess) Assert.AreEqual("a@" + (allZero ? 0 : 5) + ":Merge=AB", r.Output[0]);
                }
            }
        }
    }

    [TestMethod]
    public void ProtectedAggregate()
    {
        (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
        filter.OperandDecision = CompactionFilterDecision.Remove;
        AssertOutput(Run([("a", 5, EntryType.Merge, "B"), ("a", 4, EntryType.Merge, "A")], merge, filter, snapshots: [6]), "a@5:Merge=AB");
        trace.AssertEvents("partial:a:AB");
        // A stored partial operand can become eligible in a later pass.
        trace.Clear();
        AssertOutput(Run([("a", 5, EntryType.Merge, "AB")], merge, filter));
        trace.AssertEvents("operand:a:AB");
    }

    [TestMethod]
    public void SkipOnOperands()
    {
        foreach (bool validSkip in new[] { false, true })
        {
            (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
            merge.PartialSuccess = false;
            filter.ActionKey = "a";
            filter.OperandDecision = CompactionFilterDecision.RemoveAndSkipUntil;
            filter.SkipTarget = validSkip ? "b+" : "a";
            Result r = Run([("a", 5, EntryType.Merge, "B"), ("a", 4, EntryType.Merge, "A"), ("b", 3, EntryType.Value, "skipped"), ("c", 2, EntryType.Value, "next")],
                merge, filter);
            if (validSkip)
            {
                AssertOutput(r, "c@2:Value=next");
                trace.AssertEvents("partial:a:AB", "operand:a:B", "value:c:next");
            }
            else
            {
                AssertOutput(r, "a@5:Merge=B", "a@4:Merge=A", "b@3:Value=skipped", "c@2:Value=next");
                trace.AssertEvents("partial:a:AB", "operand:a:B", "operand:a:A", "value:b:skipped", "value:c:next");
            }
            Assert.AreEqual(0, r.Stats.NumRecordDropUser);
        }
    }

    [TestMethod]
    public void SkipOnOlderOperandDropsBatch()
    {
        (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
        merge.PartialSuccess = false;
        filter.ActionValue = "A";
        filter.OperandDecision = CompactionFilterDecision.RemoveAndSkipUntil;
        filter.SkipTarget = "b";
        // The skip on the older operand also drops the newer kept operand.
        Result r = Run([("a", 5, EntryType.Merge, "B"), ("a", 4, EntryType.Merge, "A"), ("c", 2, EntryType.Value, "next")], merge, filter);
        AssertOutput(r, "c@2:Value=next");
        trace.AssertEvents("partial:a:AB", "operand:a:B", "operand:a:A", "value:c:next");
        Assert.AreEqual(0, r.Stats.NumRecordDropUser);
    }

    [TestMethod]
    public void FullReplacementAndFailure()
    {
        foreach (CompactionFilterDecision decision in new[] { CompactionFilterDecision.ChangeValue, CompactionFilterDecision.ChangeWideColumnEntity })
        {
            (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
            filter.ValueDecision = decision;
            filter.Replacement = "changed";
            filter.ReplacementColumns = [("extra", "payload"), ("", "changed")];
            Result r = Run([("a", 5, EntryType.Merge, "B"), ("a", 4, EntryType.Value, "A")], merge, filter);
            Assert.AreEqual(1, r.Output.Count);
            Assert.StartsWith(decision == CompactionFilterDecision.ChangeValue ? "a@5:Value=changed" : "a@5:WideColumnEntity=", r.Output[0]);
            trace.AssertEvents("full:a:AB", "value:a:AB");
        }
        (MergeFilterTrace t2, RecordingMergeOperator m2, RecordingMergeFilter f2) = Setup();
        m2.FailFull = true;
        m2.FailureScope = MergeOperationFailureScope.MustMerge;
        f2.OperandDecision = CompactionFilterDecision.ChangeValue;
        f2.Replacement = "changed";
        AssertOutput(Run([("a", 5, EntryType.Merge, "B"), ("a", 4, EntryType.Value, "A")], m2, f2), "a@5:Merge=changed", "a@4:Value=A");
        t2.AssertEvents("full:a:AB", "operand:a:B", "value:a:A");
    }

    private sealed class EverythingCommitted : SnapshotChecker
    {
        public override SnapshotCheckerResult CheckInSnapshot(ulong sequence, ulong snapshotSequence) =>
            sequence <= snapshotSequence ? SnapshotCheckerResult.InSnapshot : SnapshotCheckerResult.NotInSnapshot;
    }

    [TestMethod]
    public void SnapshotCheckerAndTimestampsRejected()
    {
        (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
        var ex = Assert.ThrowsExactly<RocksDbException>(() => Run([("a", 5, EntryType.Merge, "A")], merge, filter, checker: new EverythingCommitted()));
        Assert.AreEqual(StatusCode.NotSupported, ex.Code);
        Assert.AreEqual(0, trace.Events().Count);
    }

    [TestMethod]
    public void MergeHelperOutcomeAndReset()
    {
        // merge_helper_test.cc MergeBeforeFilterOutcomeAndReset: operands are not filtered inside MergeUntil, the outcome
        // is reset by every call, and snapshot-visible operands make the aggregate ineligible.
        (MergeFilterTrace trace, RecordingMergeOperator merge, RecordingMergeFilter filter) = Setup();
        filter.OperandDecision = CompactionFilterDecision.Remove;
        InternalKeyComparator icmp = InternalKeyComparator.Bytewise;
        using var mh = new MergeHelper(icmp, merge, filter, 4, 0) { MergeOrder = CompactionFilterMergeOrder.MergeBeforeFilter };
        var input = new TestInternalIterator();
        input.Add("a", EntryType.Merge, "B", 6);
        input.Add("a", EntryType.Merge, "A", 5);
        input.Add("b", EntryType.Merge, "D", 4);
        input.Add("b", EntryType.Merge, "C", 3);
        input.Finish();
        input.SeekToFirst();
        Assert.AreEqual(MergeUntilResult.MergeInProgress, mh.MergeUntil(input, null, 0, false));
        Assert.AreEqual(MergeHelper.MergeOutcome.Partial, mh.Outcome);
        Assert.IsTrue(mh.AggregateEligible);
        Assert.AreEqual(MergeUntilResult.MergeInProgress, mh.MergeUntil(input, null, 0, false));
        Assert.AreEqual(MergeHelper.MergeOutcome.Partial, mh.Outcome);
        Assert.IsFalse(mh.AggregateEligible);
        trace.AssertEvents("partial:a:AB", "partial:b:CD");
        merge.PartialSuccess = false;
        input.SeekToFirst();
        Assert.AreEqual(MergeUntilResult.MergeInProgress, mh.MergeUntil(input, null, 0, false));
        Assert.AreEqual(MergeHelper.MergeOutcome.Uncombined, mh.Outcome);
        Assert.AreEqual(2, mh.OutputCount);
        // At the bottom the full merge is the outcome.
        input.SeekToFirst();
        Assert.AreEqual(MergeUntilResult.Ok, mh.MergeUntil(input, null, 0, true));
        Assert.AreEqual(MergeHelper.MergeOutcome.Full, mh.Outcome);
    }
}

/// <summary>Ports of the merge-before-filter cases of db/db_compaction_filter_test.cc (#15517).</summary>
[TestClass]
public sealed class MergeBeforeFilterDbTests
{
    private const string DbPath = "/mbf";

    private static ColumnFamilyOptions CfOptions() => new() { DisableAutoCompactions = true };

    /// <summary>CompactAllMergeFilterFiles: CompactFiles of every live file into L1.</summary>
    private static void CompactAll(RocksDatabase db)
    {
        var names = new List<string>();
        foreach (LiveFileMetadata f in db.GetLiveFilesMetadata()) names.Add(f.Name);
        db.CompactFiles(names, 1);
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

    [TestMethod]
    public void ModeDeclarations()
    {
        var trace = new MergeFilterTrace();
        var legacy = new RecordingMergeFilter(CompactionFilterMergeOrder.FilterBeforeMerge, trace);
        var post = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
        var legacyFactory = new RecordingMergeFilterFactory(CompactionFilterMergeOrder.FilterBeforeMerge, trace);
        var postFactory = new RecordingMergeFilterFactory(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
        Assert.AreEqual(CompactionFilterMergeOrder.FilterBeforeMerge, new ColumnFamilyOptions().CompactionFilterFactory?.MergeOrder
            ?? CompactionFilterMergeOrder.FilterBeforeMerge);
        Assert.AreEqual(CompactionFilterMergeOrder.FilterBeforeMerge, CompactionFilterMergeOrders.Get(null, null, TableFileCreationReason.Compaction));
        Assert.AreEqual(CompactionFilterMergeOrder.MergeBeforeFilter, CompactionFilterMergeOrders.Get(post, postFactory, TableFileCreationReason.Compaction));
        Assert.AreEqual(StatusCode.InvalidArgument, Assert.ThrowsExactly<RocksDbException>(
            () => CompactionFilterMergeOrders.Get(legacy, postFactory, TableFileCreationReason.Compaction)).Code);
        Assert.AreEqual(StatusCode.InvalidArgument, Assert.ThrowsExactly<RocksDbException>(
            () => CompactionFilterMergeOrders.Get(post, legacyFactory, TableFileCreationReason.Compaction)).Code);
        foreach (TableFileCreationReason reason in new[] { TableFileCreationReason.Flush, TableFileCreationReason.Recovery, TableFileCreationReason.Misc })
        {
            Assert.AreEqual(CompactionFilterMergeOrder.FilterBeforeMerge, CompactionFilterMergeOrders.Get(legacy, legacyFactory, reason));
            Assert.AreEqual(StatusCode.InvalidArgument, Assert.ThrowsExactly<RocksDbException>(
                () => CompactionFilterMergeOrders.Get(post, postFactory, reason)).Code);
        }
    }

    [TestMethod]
    public void NullFactoryFilter()
    {
        var trace = new MergeFilterTrace();
        var factory = new RecordingMergeFilterFactory(CompactionFilterMergeOrder.MergeBeforeFilter, trace) { ReturnNull = true };
        ColumnFamilyOptions cf = CfOptions();
        cf.CompactionFilterFactory = factory;
        using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(NewFs()), cf);
        db.Put(B("a"), B("value"));
        db.Flush();
        CompactAll(db);
        Assert.AreEqual("value", Get(db, "a"));
        Assert.AreEqual(1, factory.Creations);
        Assert.AreEqual(0, trace.Events().Count);
    }

    [TestMethod]
    public void FlushFilterDeclaringMergeBeforeFilterFailsTheFlush()
    {
        // MergeBeforeFilterSharedCreationRuntimeGuard: a default-order factory whose flush filter declares the new order.
        foreach (bool recovery in new[] { false, true })
        {
            var trace = new MergeFilterTrace();
            var factory = new RecordingMergeFilterFactory(CompactionFilterMergeOrder.FilterBeforeMerge, trace)
            {
                FilterOtherReason = true,
                OtherReason = recovery ? TableFileCreationReason.Recovery : TableFileCreationReason.Flush,
            };
            MemoryFileSystem fs = NewFs();
            ColumnFamilyOptions cf = CfOptions();
            cf.CompactionFilterFactory = factory;
            using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
            {
                db.Put(B("a"), B("durable"));
                factory.InstanceOrder = CompactionFilterMergeOrder.MergeBeforeFilter;
                CompactionFilterMergeOrders.Validate(cf);
                if (!recovery)
                {
                    var ex = Assert.ThrowsExactly<RocksDbException>(() => db.Flush());
                    Assert.AreEqual(StatusCode.InvalidArgument, ex.Code);
                    Assert.AreEqual(0, L0Files(db).Count);
                    Assert.AreEqual("durable", Get(db, "a"));
                }
            }
            if (recovery)
            {
                // The WAL replay flush fails the open (the close above flushed nothing: the memtable stays in the WAL).
                DbOptions o = NewOptions(fs);
                o.AvoidFlushDuringShutdown = true;
                var ex = Assert.ThrowsExactly<RocksDbException>(() => RocksDatabase.Open(DbPath, o, cf).Dispose());
                Assert.AreEqual(StatusCode.InvalidArgument, ex.Code);
            }
            Assert.AreEqual(0, trace.Events().Count);
            factory.InstanceOrder = CompactionFilterMergeOrder.FilterBeforeMerge;
            using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
            {
                Assert.AreEqual("durable", Get(db, "a"));
            }
        }
    }

    [TestMethod]
    public void RepeatedPurgeAndRollback()
    {
        var trace = new MergeFilterTrace();
        var post = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
        var legacy = new RecordingMergeFilter(CompactionFilterMergeOrder.FilterBeforeMerge, trace);
        MemoryFileSystem fs = NewFs();
        ColumnFamilyOptions cf = CfOptions();
        cf.MergeOperator = new RecordingMergeOperator(trace);
        cf.CompactionFilter = post;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
        {
            db.Put(B("a"), B("A"));
            db.Flush();
            db.Merge(B("a"), B("B"));
            db.Flush();
            trace.Clear();
            CompactAll(db);
            trace.AssertEvents("full:a:AB", "value:a:AB");
            Assert.AreEqual("AB", Get(db, "a"));
            using (Snapshot snapshot = db.GetSnapshot())
            {
                db.Merge(B("a"), B("C"));
                db.Flush();
                trace.Clear();
                CompactAll(db);
                trace.AssertEvents("operand:a:C", "value:a:AB");
                Assert.AreEqual("AB", GetString(db, "a", snapshot));
            }
            trace.Clear();
            CompactAll(db);
            trace.AssertEvents("full:a:ABC", "value:a:ABC");
            trace.Clear();
            post.ValueDecision = CompactionFilterDecision.Purge;
            CompactAll(db);
            Assert.AreEqual("NOT_FOUND", Get(db, "a"));
            trace.AssertEvents("value:a:ABC");
        }
        // Switching back to the default order keeps the ordinary removal of the history.
        legacy.ValueDecision = CompactionFilterDecision.Remove;
        cf.CompactionFilter = legacy;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
        {
            Assert.AreEqual("NOT_FOUND", Get(db, "a"));
            db.Put(B("a"), B("new"));
            db.Flush();
            CompactAll(db);
            Assert.AreEqual("NOT_FOUND", Get(db, "a"));
        }
    }

    [TestMethod]
    public void RemovalOutsideInputsAndExactSkip()
    {
        foreach (bool skip in new[] { false, true })
        {
            var trace = new MergeFilterTrace();
            var filter = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace) { ActionKey = "a" };
            MemoryFileSystem fs = NewFs();
            ColumnFamilyOptions cf = CfOptions();
            cf.CompactionFilter = filter;
            cf.MergeOperator = new RecordingMergeOperator(trace);
            using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
            {
                int lastLevel = cf.NumLevels - 1;
                db.Put(B("a"), B("older"));
                db.Flush();
                db.CompactFiles(L0Files(db), lastLevel);
                using (Snapshot snapshot = db.GetSnapshot())
                {
                    db.Put(B("a"), B("base"));
                    db.Put(B("b"), B("middle"));
                    db.Put(B("c"), B("next"));
                    db.Flush();
                    db.Merge(B("a"), B("operand"));
                    db.Flush();
                    filter.ValueDecision = skip ? CompactionFilterDecision.RemoveAndSkipUntil : CompactionFilterDecision.Purge;
                    filter.SkipTarget = "c";
                    trace.Clear();
                    List<string> inputs = L0Files(db);
                    Assert.AreEqual(2, inputs.Count);
                    db.CompactFiles(inputs, 1);
                    Assert.AreEqual(skip ? "older" : "NOT_FOUND", Get(db, "a"));
                    Assert.AreEqual("older", GetString(db, "a", snapshot));
                    Assert.AreEqual(skip ? "NOT_FOUND" : "middle", Get(db, "b"));
                    Assert.AreEqual("next", Get(db, "c"));
                    if (skip) trace.AssertEvents("full:a:baseoperand", "value:a:baseoperand", "value:c:next");
                    else trace.AssertEvents("full:a:baseoperand", "value:a:baseoperand", "value:b:middle", "value:c:next");
                }
                if (!skip)
                {
                    db.CompactRange(new CompactRangeOptions { BottommostLevelCompaction = BottommostLevelCompaction.Force }, null, null);
                    Assert.AreEqual("NOT_FOUND", Get(db, "a"));
                }
            }
            using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
            {
                Assert.AreEqual(skip ? "older" : "NOT_FOUND", Get(db, "a"));
            }
        }
    }

    [TestMethod]
    public void WideEntityAndBlobBase()
    {
        foreach (bool blobs in new[] { false, true })
        {
            var trace = new MergeFilterTrace();
            var filter = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
            MemoryFileSystem fs = NewFs();
            ColumnFamilyOptions cf = CfOptions();
            cf.CompactionFilter = filter;
            cf.MergeOperator = new RecordingMergeOperator(trace);
            cf.EnableBlobFiles = blobs;
            cf.MinBlobSize = 0;
            using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
            {
                db.PutEntity(B("a"), [new WideColumn(B(""), B("A")), new WideColumn(B("extra"), B("payload"))]);
                db.Put(B("b"), B("base"));
                db.Flush();
                db.Merge(B("a"), B("B"));
                db.Merge(B("b"), B("operand"));
                db.Flush();
                trace.Clear();
                CompactAll(db);
                trace.AssertEvents("full:a:AB", "entity:a:AB", "full:b:baseoperand", "value:b:baseoperand");
                WideColumns columns = db.GetEntity(B("a"))!;
                Assert.AreEqual(2, columns.Count);
                Assert.AreEqual("AB", Encoding.UTF8.GetString(columns[0].Value.Span));
                Assert.AreEqual("payload", Encoding.UTF8.GetString(columns[1].Value.Span));
                Assert.AreEqual("baseoperand", Get(db, "b"));
                filter.ValueDecision = CompactionFilterDecision.Purge;
                filter.BlobDecision = CompactionFilterDecision.Purge;
                trace.Clear();
                CompactAll(db);
                Assert.AreEqual("NOT_FOUND", Get(db, "a"));
                Assert.AreEqual("NOT_FOUND", Get(db, "b"));
                if (blobs) Assert.IsGreaterThan(0, filter.BlobKeyCalls);
            }
            using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
            {
                Assert.AreEqual("NOT_FOUND", Get(db, "a"));
                Assert.AreEqual("NOT_FOUND", Get(db, "b"));
            }
        }
    }

    [TestMethod]
    public void EarlyFactoryValidation()
    {
        foreach (TableFileCreationReason reason in new[] { TableFileCreationReason.Flush, TableFileCreationReason.Recovery, TableFileCreationReason.Misc })
        {
            var trace = new MergeFilterTrace();
            var factory = new RecordingMergeFilterFactory(CompactionFilterMergeOrder.MergeBeforeFilter, trace) { FilterOtherReason = true, OtherReason = reason };
            MemoryFileSystem fs = NewFs();
            ColumnFamilyOptions invalid = CfOptions();
            invalid.CompactionFilterFactory = factory;
            invalid.CompactionFilter = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
            Assert.AreEqual(StatusCode.InvalidArgument, Assert.ThrowsExactly<RocksDbException>(() => CompactionFilterMergeOrders.Validate(invalid)).Code);
            using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), CfOptions()))
            {
                var ex = Assert.ThrowsExactly<RocksDbException>(() => db.CreateColumnFamily("rejected", invalid));
                Assert.AreEqual(StatusCode.InvalidArgument, ex.Code);
            }
            CollectionAssert.DoesNotContain(RocksDatabase.ListColumnFamilies(DbPath, fs), "rejected");
            var openEx = Assert.ThrowsExactly<RocksDbException>(() => RocksDatabase.Open(DbPath, NewOptions(fs), invalid).Dispose());
            Assert.AreEqual(StatusCode.InvalidArgument, openEx.Code);
            Assert.AreEqual(0, factory.Creations);
            Assert.AreEqual(0, trace.Events().Count);
        }
    }

    [TestMethod]
    public void UnsupportedConfigsFailEarly()
    {
        var trace = new MergeFilterTrace();
        var post = new RecordingMergeFilter(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
        var legacy = new RecordingMergeFilter(CompactionFilterMergeOrder.FilterBeforeMerge, trace);
        // User-defined timestamps.
        ColumnFamilyOptions ts = CfOptions();
        ts.Comparator = Comparator.BytewiseWithU64Ts;
        ts.CompactionFilter = post;
        Assert.AreEqual(StatusCode.NotSupported, Assert.ThrowsExactly<RocksDbException>(() => CompactionFilterMergeOrders.Validate(ts)).Code);
        MemoryFileSystem fs = NewFs();
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), CfOptions()))
        {
            Assert.AreEqual(StatusCode.NotSupported, Assert.ThrowsExactly<RocksDbException>(() => db.CreateColumnFamily("ts", ts)).Code);
        }
        ts.CompactionFilter = legacy;
        CompactionFilterMergeOrders.Validate(ts);
        // WritePrepared and WriteUnprepared transactions use a snapshot checker.
        foreach (TransactionWritePolicy policy in new[] { TransactionWritePolicy.WriteCommitted, TransactionWritePolicy.WritePrepared, TransactionWritePolicy.WriteUnprepared })
        {
            MemoryFileSystem tfs = NewFs();
            ColumnFamilyOptions cf = CfOptions();
            cf.CompactionFilter = post;
            var txnOptions = new TransactionDbOptions { WritePolicy = policy };
            if (policy == TransactionWritePolicy.WriteCommitted)
            {
                TransactionDatabase.Open("/txn", NewOptions(tfs), txnOptions,
                    [new ColumnFamilyDescriptor(ColumnFamilyDescriptor.DefaultColumnFamilyName, cf)]).Dispose();
                continue;
            }
            var ex = Assert.ThrowsExactly<RocksDbException>(() => TransactionDatabase.Open("/txn", NewOptions(tfs), txnOptions,
                [new ColumnFamilyDescriptor(ColumnFamilyDescriptor.DefaultColumnFamilyName, cf)]).Dispose());
            Assert.AreEqual(StatusCode.NotSupported, ex.Code, policy.ToString());
            // Creating a merge-before-filter CF in such a DB fails too.
            cf.CompactionFilter = legacy;
            using TransactionDatabase txnDb = TransactionDatabase.Open("/txn", NewOptions(tfs), txnOptions,
                [new ColumnFamilyDescriptor(ColumnFamilyDescriptor.DefaultColumnFamilyName, cf)]);
            ColumnFamilyOptions postCf = CfOptions();
            postCf.CompactionFilter = post;
            Assert.AreEqual(StatusCode.NotSupported, Assert.ThrowsExactly<RocksDbException>(() => txnDb.Database.CreateColumnFamily("post", postCf)).Code,
                policy.ToString());
        }
    }

    [TestMethod]
    public void SkipOnOlderOperandMatchesLegacy()
    {
        foreach (CompactionFilterMergeOrder order in new[] { CompactionFilterMergeOrder.FilterBeforeMerge, CompactionFilterMergeOrder.MergeBeforeFilter })
        {
            var trace = new MergeFilterTrace();
            var filter = new RecordingMergeFilter(order, trace)
            {
                ActionValue = "M1", OperandDecision = CompactionFilterDecision.RemoveAndSkipUntil, SkipTarget = "b",
            };
            ColumnFamilyOptions cf = CfOptions();
            cf.CompactionFilter = filter;
            cf.MergeOperator = new RecordingMergeOperator(trace) { PartialSuccess = false };
            using RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(NewFs()), cf);
            db.Put(B("a"), B("base"));
            db.Flush();
            db.CompactFiles(L0Files(db), cf.NumLevels - 1);
            db.Merge(B("a"), B("M1"));
            db.Flush();
            db.Merge(B("a"), B("M2"));
            db.Flush();
            List<string> inputs = L0Files(db);
            Assert.AreEqual(2, inputs.Count);
            db.CompactFiles(inputs, 1);
            // Both orders drop every operand of the batch, exposing the older base.
            Assert.AreEqual("base", Get(db, "a"), order.ToString());
        }
    }

    [TestMethod]
    public void RuntimeDeclarationAndErrors()
    {
        var trace = new MergeFilterTrace();
        var factory = new RecordingMergeFilterFactory(CompactionFilterMergeOrder.MergeBeforeFilter, trace);
        MemoryFileSystem fs = NewFs();
        ColumnFamilyOptions cf = CfOptions();
        cf.MergeOperator = new RecordingMergeOperator(trace);
        cf.CompactionFilterFactory = factory;
        var compact = new CompactRangeOptions
        {
            BottommostLevelCompaction = BottommostLevelCompaction.Force, ChangeLevel = true, TargetLevel = cf.NumLevels - 1,
        };
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
        {
            db.Merge(B("a"), B("A"));
            db.Flush();
            trace.Clear();
            // A filter that disagrees with its factory fails the compaction before it sees any key.
            factory.InstanceOrder = CompactionFilterMergeOrder.FilterBeforeMerge;
            var ex = Assert.ThrowsExactly<RocksDbException>(() => db.CompactRange(compact, null, null));
            Assert.AreEqual(StatusCode.InvalidArgument, ex.Code);
            Assert.AreEqual(1, factory.Creations);
            Assert.AreEqual(0, trace.Events().Count);
            Assert.AreEqual("A", Get(db, "a"));
        }
        factory.InstanceOrder = CompactionFilterMergeOrder.MergeBeforeFilter;
        using (RocksDatabase db = RocksDatabase.Open(DbPath, NewOptions(fs), cf))
        {
            db.CompactRange(compact, null, null);
            factory.OperandDecision = CompactionFilterDecision.Purge;
            // Keep the base in a lower level outside this compaction's inputs.
            db.Merge(B("a"), B("B"));
            db.Flush();
            var ex = Assert.ThrowsExactly<RocksDbException>(() => db.CompactFiles(L0Files(db), 1));
            Assert.AreEqual(StatusCode.NotSupported, ex.Code);
            Assert.AreEqual("AB", Get(db, "a"));
        }
    }
}
