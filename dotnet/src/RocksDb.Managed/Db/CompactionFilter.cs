using System.Buffers;

namespace RocksDb.Managed;

/// <summary>
/// CONTRACT (phase 2). Value type of the entry passed to <see cref="CompactionFilter.Filter"/>. Port of
/// rocksdb::CompactionFilter::ValueType (include/rocksdb/compaction_filter.h).
/// </summary>
public enum CompactionFilterValueType : byte
{
    /// <summary>Plain key-value.</summary>
    Value = 0,
    /// <summary>Merge operand.</summary>
    MergeOperand = 1,
    /// <summary>Internal (stacked BlobDB); never passed to application code.</summary>
    BlobIndex = 2,
    /// <summary>Wide-column entity.</summary>
    WideColumnEntity = 3,
}

/// <summary>Port of rocksdb::CompactionFilter::Decision.</summary>
public enum CompactionFilterDecision : byte
{
    /// <summary>Keep the entry as-is.</summary>
    Keep = 0,
    /// <summary>Remove the entry. Plain values become a tombstone (Delete); merge operands are dropped.</summary>
    Remove = 1,
    /// <summary>Replace the value (or merge operand) with what was written to the <c>newValue</c> writer.</summary>
    ChangeValue = 2,
    /// <summary>
    /// Remove all entries with key in [key, skipUntil), skipUntil being what was written to the <c>skipUntil</c>
    /// writer. A skipUntil &lt;= key is treated as <see cref="Keep"/>. Ignores snapshots.
    /// </summary>
    RemoveAndSkipUntil = 3,
    /// <summary>Internal (stacked BlobDB); not supported from application code.</summary>
    ChangeBlobIndex = 4,
    /// <summary>Internal (stacked BlobDB); not supported from application code.</summary>
    IOError = 5,
    /// <summary>Convert a plain value into a SingleDelete tombstone. Not supported for merge operands.</summary>
    Purge = 6,
    /// <summary>
    /// Replace the entry with a wide-column entity made of the columns added to the <c>newColumns</c> list (any order,
    /// unique names). Only from <see cref="CompactionFilter.FilterV3"/> / <see cref="CompactionFilter.FilterV4"/>.
    /// </summary>
    ChangeWideColumnEntity = 7,
    /// <summary>
    /// Only from <see cref="CompactionFilter.FilterBlobByKey"/> ("read the blob and decide by value"); returning it from
    /// Filter / FilterV3 / FilterV4 fails the compaction.
    /// </summary>
    Undetermined = 8,
}

/// <summary>
/// Port of rocksdb::CompactionFilter::MergeOrder (include/rocksdb/compaction_filter.h): how a compaction filter
/// interacts with the merge operator during compaction. See <see cref="CompactionFilter.MergeOrder"/>.
/// </summary>
public enum CompactionFilterMergeOrder : byte
{
    /// <summary>
    /// (Default) Merge operands are offered to the filter individually before the merge operator combines them. Results
    /// of merging are not offered to the filter in the same compaction.
    /// </summary>
    FilterBeforeMerge = 0,

    /// <summary>
    /// The merge operator runs first and the filter sees its results. Merging only combines a key's entries that are
    /// among the inputs of the current compaction (and not across snapshot boundaries); data in files outside the
    /// compaction is not visible to the merge or the filter. So:
    /// <list type="bullet">
    /// <item>If the inputs include the key's base (a Put or a tombstone), or the compaction is bottommost and no older
    /// entries for the key remain, the full merge result is offered as <see cref="CompactionFilterValueType.Value"/> or
    /// <see cref="CompactionFilterValueType.WideColumnEntity"/>.</item>
    /// <item>Otherwise, the key's operands in the inputs are offered as <see cref="CompactionFilterValueType.MergeOperand"/>:
    /// combined into one by partial merge when possible, or individually if partial merge declines or there is only
    /// one. The base and any older operands outside the compaction are not seen.</item>
    /// </list>
    /// Results changed by the filter are not merged again in the same compaction. Only applies to compaction (not flush
    /// or recovery). Filters that implement only <see cref="CompactionFilter.Filter"/> or
    /// <see cref="CompactionFilter.FilterV3"/> also work.
    /// </summary>
    MergeBeforeFilter = 1,
}

/// <summary>
/// CONTRACT (phase 2). Application hook that can drop or rewrite entries during compaction. Port of the
/// FilterV2 surface of rocksdb::CompactionFilter (include/rocksdb/compaction_filter.h), reshaped for spans:
/// outputs are written to caller-provided <see cref="IBufferWriter{T}"/>s instead of <c>std::string*</c>.
/// <para>
/// Implementations must be thread-safe unless they are created per compaction by a factory, and must not throw
/// (an exception aborts the compaction). The <see cref="Name"/> is persisted in the OPTIONS file
/// (<c>compaction_filter</c>). Entry points, most specific first: <see cref="FilterV4"/> (all value types, lazy blob
/// columns) -&gt; <see cref="FilterV3"/> (entities) -&gt; <see cref="Filter"/> (FilterV2: plain values and merge operands).
/// </para>
/// </summary>
public abstract class CompactionFilter
{
    /// <summary>Name persisted in the OPTIONS file.</summary>
    public abstract string Name { get; }

    /// <summary>
    /// Port of FilterV2. Decide what to do with one entry. <paramref name="newValue"/> receives the replacement for
    /// <see cref="CompactionFilterDecision.ChangeValue"/>; <paramref name="skipUntil"/> receives the exclusive user key
    /// end for <see cref="CompactionFilterDecision.RemoveAndSkipUntil"/>. Both writers start empty.
    /// </summary>
    /// <param name="level">Level of the compaction input (see upstream caveats about its meaning).</param>
    /// <param name="key">User key.</param>
    /// <param name="valueType">Type of <paramref name="existingValue"/>.</param>
    /// <param name="existingValue">Value or merge operand.</param>
    public abstract CompactionFilterDecision Filter(int level, ReadOnlySpan<byte> key, CompactionFilterValueType valueType,
        ReadOnlySpan<byte> existingValue, IBufferWriter<byte> newValue, IBufferWriter<byte> skipUntil);

    /// <summary>
    /// Port of FilterV3: called during compaction for plain values (blob values are read first) and wide-column
    /// entities. For <see cref="CompactionFilterValueType.Value"/>, <paramref name="existingValue"/> is the value and
    /// <paramref name="existingColumns"/> is null; for <see cref="CompactionFilterValueType.WideColumnEntity"/>,
    /// <paramref name="existingColumns"/> holds the entity's columns (blob-backed columns already resolved; valid only
    /// during the call) and <paramref name="existingValue"/> is empty. Besides the <see cref="Filter"/> decisions it may
    /// return <see cref="CompactionFilterDecision.ChangeValue"/> (the entry becomes a plain value written to
    /// <paramref name="newValue"/>) or <see cref="CompactionFilterDecision.ChangeWideColumnEntity"/> (the entry becomes
    /// an entity of the columns added to <paramref name="newColumns"/>). Merge operands still go to <see cref="Filter"/>.
    /// <para>
    /// The default implementation keeps entities (like upstream's default FilterV3) and forwards plain values to
    /// <see cref="Filter"/>. Override it to filter entities.
    /// </para>
    /// </summary>
    public virtual CompactionFilterDecision FilterV3(int level, ReadOnlySpan<byte> key, CompactionFilterValueType valueType,
        ReadOnlySpan<byte> existingValue, WideColumns? existingColumns, IBufferWriter<byte> newValue, List<WideColumn> newColumns,
        IBufferWriter<byte> skipUntil)
    {
        if (valueType == CompactionFilterValueType.WideColumnEntity) return CompactionFilterDecision.Keep;
        return Filter(level, key, valueType, existingValue, newValue, skipUntil);
    }

    /// <summary>
    /// Port of FilterV4: <see cref="FilterV3"/> plus lazy loading of blob-backed entity columns. Called for plain values
    /// (blob values are read first), merge operands and wide-column entities.
    /// <para>
    /// <paramref name="blobResolver"/> is non-null only when <see cref="SupportsFilterV4"/> is true and the entity has
    /// blob-backed columns (written by flush/compaction value separation or blob direct write). Then
    /// <paramref name="existingColumns"/> holds all columns, but a blob-backed column's value is its serialized blob
    /// reference: use <see cref="WideColumnBlobResolver.IsBlobColumn"/> and
    /// <see cref="WideColumnBlobResolver.ResolveColumn"/> to read only the blobs the filter needs. Otherwise (and for
    /// all filters that do not opt in) every column value is already resolved.
    /// </para>
    /// <para>The default implementation delegates to <see cref="FilterV3"/>.</para>
    /// </summary>
    public virtual CompactionFilterDecision FilterV4(int level, ReadOnlySpan<byte> key, CompactionFilterValueType valueType,
        ReadOnlySpan<byte> existingValue, WideColumns? existingColumns, IBufferWriter<byte> newValue, List<WideColumn> newColumns,
        IBufferWriter<byte> skipUntil, WideColumnBlobResolver? blobResolver) =>
        FilterV3(level, key, valueType, existingValue, existingColumns, newValue, newColumns, skipUntil);

    /// <summary>
    /// Port of SupportsFilterV4: true if the filter overrides <see cref="FilterV4"/> and handles a
    /// <see cref="WideColumnBlobResolver"/> (lazy blob loading). When false (default), blob-backed entity columns are
    /// resolved before the filter is called, so FilterV3-only filters see the actual values.
    /// </summary>
    public virtual bool SupportsFilterV4 => false;

    /// <summary>
    /// Port of FilterBlobByKey: for a plain value stored in a blob file, a chance to decide from the key alone without
    /// reading the blob. Return <see cref="CompactionFilterDecision.Undetermined"/> (the default) to have the blob read
    /// and passed to <see cref="FilterV4"/> as a <see cref="CompactionFilterValueType.Value"/>; any other decision is
    /// final (<paramref name="newValue"/> / <paramref name="skipUntil"/> as for <see cref="Filter"/>).
    /// </summary>
    public virtual CompactionFilterDecision FilterBlobByKey(int level, ReadOnlySpan<byte> key, IBufferWriter<byte> newValue,
        IBufferWriter<byte> skipUntil) => CompactionFilterDecision.Undetermined;

    /// <summary>
    /// Port of IgnoreSnapshots. Only true is supported (like upstream): a compaction or flush whose filter returns
    /// false fails with NotSupported.
    /// </summary>
    public virtual bool IgnoreSnapshots => true;

    /// <summary>
    /// Port of GetMergeOrder: the merge order this filter requires. Must return the same value for the lifetime of the
    /// filter; it is read concurrently and without the DB mutex, so it must be cheap and must not call into the DB.
    /// <para>Notes on <see cref="CompactionFilterMergeOrder.MergeBeforeFilter"/>:</para>
    /// <list type="bullet">
    /// <item>A merge result is offered to the filter only if none of its operands is visible to any snapshot. Plain
    /// values are still offered regardless of snapshots, as with the default order.</item>
    /// <item><see cref="CompactionFilterDecision.Purge"/> on a value or entity is treated as
    /// <see cref="CompactionFilterDecision.Remove"/> (an ordinary Delete), because SingleDelete is incompatible with Merge
    /// history. Do not use SingleDelete on affected keys, even after switching back to the default order.</item>
    /// <item><see cref="CompactionFilterDecision.Purge"/> and <see cref="CompactionFilterDecision.ChangeWideColumnEntity"/>
    /// are not supported for <see cref="CompactionFilterValueType.MergeOperand"/> and fail the compaction
    /// (NotSupported).</item>
    /// <item>How operands are grouped into partial results can differ between compactions, and SST files keep no record
    /// of earlier groupings, so filter decisions must be correct for any grouping.</item>
    /// <item>Not supported with user-defined timestamps or WritePrepared / WriteUnprepared transactions: DB open and
    /// column family creation reject these configurations.</item>
    /// <item>Filter wrappers must forward this value from the wrapped filter.</item>
    /// </list>
    /// </summary>
    public virtual CompactionFilterMergeOrder MergeOrder => CompactionFilterMergeOrder.FilterBeforeMerge;

    /// <summary>The NotSupported message of CompactionJob::SetupAndValidateCompactionFilter and BuildTable.</summary>
    internal const string IgnoreSnapshotsFalseMessage = "CompactionFilter::IgnoreSnapshots() = false is not supported anymore.";
}

/// <summary>
/// Port of CompactionFilter::Context: information about the table file creation (compaction, flush or WAL recovery
/// flush) a filter is created for.
/// </summary>
/// <param name="IsFullCompaction">The compaction includes all table files (always false for flushes).</param>
/// <param name="IsManualCompaction">The compaction was requested by the client (always false for flushes).</param>
/// <param name="ColumnFamilyId">The column family that will contain the created table file.</param>
/// <param name="IsFlush">The file is written by a flush (<see cref="Reason"/> is Flush or Recovery).</param>
public readonly record struct CompactionFilterContext(bool IsFullCompaction, bool IsManualCompaction, uint ColumnFamilyId, bool IsFlush)
{
    /// <summary>Context::kUnknownStartLevel.</summary>
    public const int UnknownStartLevel = -1;

    /// <summary>Context::reason: why this table file is being created (Compaction, Flush or Recovery).</summary>
    public TableFileCreationReason Reason { get; init; } = IsFlush ? TableFileCreationReason.Flush : TableFileCreationReason.Compaction;

    /// <summary>
    /// Context::input_start_level: the lowest level among the input files of the compaction, or
    /// <see cref="UnknownStartLevel"/> for flushes.
    /// </summary>
    public int InputStartLevel { get; init; } = UnknownStartLevel;

    private readonly IReadOnlyDictionary<string, Table.TableProperties>? _inputTableProperties;

    /// <summary>
    /// Context::input_table_properties: the table properties of every input file of the compaction, keyed by the file's
    /// path (as <see cref="ColumnFamily.GetPropertiesOfAllTables"/> keys them), including the user properties written by
    /// table properties collectors. Empty for flushes (no input files), and empty when the properties of an input file
    /// could not be loaded (upstream logs the error and creates the filter anyway; the compaction itself then fails when
    /// it reads that file).
    /// <para>
    /// Filled from the table readers the compaction opens for its inputs: no extra file read when the readers are
    /// already open (table cache); otherwise the readers are opened a little earlier than the compaction would open them.
    /// Only computed when a factory creates the filter. Read-only; shared by the filters of all subcompactions.
    /// </para>
    /// </summary>
    public IReadOnlyDictionary<string, Table.TableProperties> InputTableProperties
    {
        get => _inputTableProperties ?? System.Collections.ObjectModel.ReadOnlyDictionary<string, Table.TableProperties>.Empty;
        init => _inputTableProperties = value;
    }
}

/// <summary>Port of rocksdb::CompactionFilterFactory: creates one (possibly stateful) filter per compaction.</summary>
public abstract class CompactionFilterFactory
{
    /// <summary>Name persisted in the OPTIONS file (<c>compaction_filter_factory</c>).</summary>
    public abstract string Name { get; }

    /// <summary>Creates the filter for one compaction (or flush, if <see cref="ShouldFilterTableFileCreation(TableFileCreationReason)"/>), or null for none.</summary>
    public abstract CompactionFilter? CreateCompactionFilter(in CompactionFilterContext context);

    /// <summary>
    /// Simplified form of <see cref="ShouldFilterTableFileCreation(TableFileCreationReason)"/>: <paramref name="isFlush"/>
    /// is true for flushes and WAL recovery flushes. By default only compactions (not flushes) are filtered.
    /// </summary>
    public virtual bool ShouldFilterTableFileCreation(bool isFlush) => !isFlush;

    /// <summary>
    /// Port of ShouldFilterTableFileCreation(TableFileCreationReason): whether table files created for
    /// <paramref name="reason"/> (Compaction, Flush, or Recovery for the flushes of a WAL replay at open) go through a
    /// filter from <see cref="CreateCompactionFilter"/>. The default asks
    /// <see cref="ShouldFilterTableFileCreation(bool)"/> (Flush and Recovery are flushes), so by default, like upstream,
    /// only compactions are filtered. Override this overload to tell flushes from recovery flushes.
    /// </summary>
    public virtual bool ShouldFilterTableFileCreation(TableFileCreationReason reason) =>
        ShouldFilterTableFileCreation(isFlush: reason != TableFileCreationReason.Compaction);

    /// <summary>
    /// Port of CompactionFilterFactory::GetMergeOrder: the merge order of the filters this factory creates. Every non-null
    /// filter it creates must return the same <see cref="CompactionFilter.MergeOrder"/>; otherwise the compaction fails
    /// with InvalidArgument. A null filter means no filtering for that compaction, which is allowed with either order.
    /// Same stability and concurrency requirements as <see cref="CompactionFilter.MergeOrder"/>.
    /// <para>
    /// With <see cref="CompactionFilterMergeOrder.MergeBeforeFilter"/>,
    /// <see cref="ShouldFilterTableFileCreation(TableFileCreationReason)"/> must return false for every reason other than
    /// Compaction (checked at DB open and column family creation): flushes and recovery see only part of a key's history.
    /// </para>
    /// </summary>
    public virtual CompactionFilterMergeOrder MergeOrder => CompactionFilterMergeOrder.FilterBeforeMerge;
}

/// <summary>
/// The merge-order checks of options/options_helper.cc and db/compaction/compaction_job.cc (#15517):
/// GetCompactionFilterMergeOrder, DeclaresMergeBeforeFilter, ValidateCompactionFilterOptions and
/// MergeBeforeFilterTransactionError. Callers must not hold the DB mutex (the properties are application code).
/// </summary>
internal static class CompactionFilterMergeOrders
{
    /// <summary>The NotSupported message of SetupAndValidateCompactionFilter for a snapshot checker or timestamps.</summary>
    public const string UnsupportedConfigurationMessage = "Merge-before-filter does not support SnapshotChecker, timestamps, or stacked BlobDB";

    /// <summary>The NotSupported message for a WritePrepared / WriteUnprepared transaction DB.</summary>
    public const string TransactionErrorMessage = "Merge-before-filter does not support WritePrepared or WriteUnprepared transactions";

    /// <summary>SupportsMergeBeforeFilter(TableFileCreationReason): merge-before-filter runs only in compaction.</summary>
    private static bool SupportsMergeBeforeFilter(TableFileCreationReason reason) => reason == TableFileCreationReason.Compaction;

    private static readonly TableFileCreationReason[] s_allReasons =
        [TableFileCreationReason.Flush, TableFileCreationReason.Compaction, TableFileCreationReason.Recovery, TableFileCreationReason.Misc];

    /// <summary>
    /// GetCompactionFilterMergeOrder: the order of <paramref name="filter"/> and <paramref name="factory"/> (the factory's
    /// when given). Throws InvalidArgument when a non-null filter and the factory disagree, or when merge-before-filter is
    /// used outside compaction.
    /// </summary>
    public static CompactionFilterMergeOrder Get(CompactionFilter? filter, CompactionFilterFactory? factory, TableFileCreationReason reason)
    {
        CompactionFilterMergeOrder filterOrder = filter?.MergeOrder ?? CompactionFilterMergeOrder.FilterBeforeMerge;
        CompactionFilterMergeOrder order = filterOrder;
        if (factory is not null)
        {
            order = factory.MergeOrder;
            if (filter is not null && filterOrder != order) ThrowHelper.InvalidArgument("Compaction filter/factory merge order mismatch");
        }
        if (order == CompactionFilterMergeOrder.MergeBeforeFilter && !SupportsMergeBeforeFilter(reason))
        {
            ThrowHelper.InvalidArgument("Merge-before-filter is supported only during compaction");
        }
        return order;
    }

    /// <summary>DeclaresMergeBeforeFilter: whether the direct filter or the factory declares merge-before-filter.</summary>
    public static bool Declares(ColumnFamilyOptions options) =>
        options.CompactionFilter?.MergeOrder == CompactionFilterMergeOrder.MergeBeforeFilter
        || options.CompactionFilterFactory?.MergeOrder == CompactionFilterMergeOrder.MergeBeforeFilter;

    /// <summary>
    /// ValidateCompactionFilterOptions (DB open, column family creation): a merge-before-filter factory must not filter
    /// non-compaction table files, and user-defined timestamps are not supported.
    /// </summary>
    public static void Validate(ColumnFamilyOptions options)
    {
        if (!Declares(options)) return;
        if (options.CompactionFilterFactory is { MergeOrder: CompactionFilterMergeOrder.MergeBeforeFilter } factory)
        {
            foreach (TableFileCreationReason reason in s_allReasons)
            {
                if (!SupportsMergeBeforeFilter(reason) && factory.ShouldFilterTableFileCreation(reason))
                {
                    ThrowHelper.InvalidArgument("Merge-before-filter factory selects non-compaction creation");
                }
            }
        }
        if (options.Comparator is { TimestampSize: not 0 }) ThrowHelper.NotSupported("Merge-before-filter does not support user-defined timestamps");
    }
}

/// <summary>
/// Port of rocksdb::WideColumnBlobResolver (include/rocksdb/compaction_filter.h): lazily reads the blob-backed columns of
/// the entity passed to <see cref="CompactionFilter.FilterV4"/>, so a filter only pays the I/O for the columns it
/// inspects. Valid only during that call; used by the compaction thread only.
/// </summary>
public abstract class WideColumnBlobResolver
{
    /// <summary>The number of columns of the entity (NumColumns).</summary>
    public abstract int ColumnCount { get; }

    /// <summary>True if column <paramref name="columnIndex"/> is stored in a blob file; false when out of range.</summary>
    public abstract bool IsBlobColumn(int columnIndex);

    /// <summary>
    /// The value of column <paramref name="columnIndex"/>: the blob for a blob-backed column (read once and cached),
    /// the inline value otherwise. The span stays valid until <see cref="CompactionFilter.FilterV4"/> returns, so several
    /// columns can be resolved and compared without copying. Throws <see cref="RocksDbException"/> (InvalidArgument
    /// for an index out of range, Corruption / IOError for blob read failures). After a failed read the filter should
    /// stop and return <see cref="CompactionFilterDecision.Keep"/>: the compaction fails with that error once the filter
    /// returns, even if the filter caught it.
    /// </summary>
    public abstract ReadOnlySpan<byte> ResolveColumn(int columnIndex);
}
