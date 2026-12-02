using RocksDb.Managed.Db.Iterators;
using RocksDb.Managed.Db.Wide;
using RocksDb.Managed.Util;

namespace RocksDb.Managed.Db.Blob;

/// <summary>
/// Replaces references to blob files absent from an immutable input version with deletions, or with entities holding
/// the surviving columns. Port of rocksdb::MissingBlobRepairIterator (db/blob/missing_blob_repair_iterator.h), the
/// compaction input of <see cref="CompactRangeOptions.SkipMissingBlobFiles"/>.
/// <para>
/// A lost blob index becomes a Deletion (DeletionWithTimestamp with user-defined timestamps) at its original sequence
/// number and timestamp, so it keeps hiding older versions, including versions retained for snapshots. Only external,
/// non-TTL references are checked against the version's blob file set (metadata only, no payload read); inlined,
/// same-file and legacy TTL indexes keep their resolution rules. A malformed blob index or entity fails with Corruption.
/// Owns and disposes the wrapped iterator. Cold path (manual repair): the rewritten key and value live in reusable
/// buffers.
/// </para>
/// </summary>
internal sealed class MissingBlobRepairIterator : InternalIterator
{
    private readonly InternalIterator _input;
    private readonly VersionStorageInfo _storage;
    private readonly int _tsSize;
    private readonly PooledBufferWriter _repairedKey = new(64);
    private readonly PooledBufferWriter _repairedValue = new(256);
    private readonly List<WideColumnSlot> _slots = new();
    private readonly EntityColumnList _surviving = new();
    private bool _keyRewritten;
    private bool _valueRewritten;

    public MissingBlobRepairIterator(InternalIterator input, VersionStorageInfo inputStorage, int timestampSize)
    {
        _input = input;
        _storage = inputStorage;
        _tsSize = timestampSize;
    }

    /// <summary>True when the current entry is a value whose blob file is missing, rewritten as a deletion.</summary>
    public bool IsRepairDeletion { get; private set; }

    public override bool Valid => _input.Valid;

    public override ReadOnlySpan<byte> Key => _keyRewritten ? _repairedKey.WrittenSpan : _input.Key;

    public override ReadOnlySpan<byte> Value => _valueRewritten ? _repairedValue.WrittenSpan : _input.Value;

    public override void SeekToFirst()
    {
        _input.SeekToFirst();
        Update();
    }

    public override void SeekToLast()
    {
        _input.SeekToLast();
        Update();
    }

    public override void Seek(ReadOnlySpan<byte> target)
    {
        // A rewritten type can sort after its original type at the same sequence: seek to the first entry of the
        // target's sequence, then skip what sorts before the target.
        if (target.Length < DbFormat.InternalKeyFooterSize) ThrowHelper.Corruption("Corrupted Key: Internal Key too small");
        byte[] copy = target.ToArray();
        byte[] seek = target.ToArray();
        DbFormat.UnpackSequenceAndType(DbFormat.ExtractFooter(copy), out ulong seq, out _);
        Coding.EncodeFixed64(seek.AsSpan(seek.Length - DbFormat.InternalKeyFooterSize), DbFormat.PackSequenceAndType(seq, DbFormat.ValueTypeForSeek));
        _input.Seek(seek);
        Update();
        while (Valid && _storage.Icmp.Compare(Key, copy) < 0) Next();
    }

    public override void SeekForPrev(ReadOnlySpan<byte> target)
    {
        byte[] copy = target.ToArray();
        _input.SeekForPrev(copy);
        Update();
        while (Valid && _storage.Icmp.Compare(Key, copy) > 0) Prev();
    }

    public override void Next()
    {
        _input.Next();
        Update();
    }

    public override void Prev()
    {
        _input.Prev();
        Update();
    }

    public override void SetPinnedItersMgr(PinnedIteratorsManager? manager) => _input.SetPinnedItersMgr(manager);

    /// <summary>
    /// Resets the rewritten buffers on every movement, then rewrites a blob index or entity that references a missing
    /// blob file. Malformed indexes fail.
    /// </summary>
    private void Update()
    {
        _keyRewritten = false;
        _valueRewritten = false;
        IsRepairDeletion = false;
        if (!_input.Valid) return;
        ReadOnlySpan<byte> key = _input.Key;
        if (key.Length < DbFormat.InternalKeyFooterSize) ThrowHelper.Corruption("Corrupted Key: Internal Key too small");
        DbFormat.UnpackSequenceAndType(DbFormat.ExtractFooter(key), out ulong seq, out EntryType type);
        if (type is not (EntryType.BlobIndex or EntryType.WideColumnEntity)) return;
        if (key.Length - DbFormat.InternalKeyFooterSize < _tsSize) ThrowHelper.Corruption("Blob reference key has an invalid timestamp");
        if (type == EntryType.WideColumnEntity)
        {
            RepairEntity(seq);
            return;
        }
        string? error = BlobIndex.TryDecode(_input.Value, out BlobIndex index);
        if (error is not null) ThrowHelper.Corruption(error);
        if (IsMissing(index)) SetDeletion(seq);
    }

    /// <summary>Only external, non-TTL indexes are checked against the input version's blob file set.</summary>
    private bool IsMissing(in BlobIndex index) =>
        !index.IsInlined && !index.HasTtl && !index.IsSameFile && _storage.GetBlobFileMetaData(index.FileNumber) is null;

    /// <summary>Keeps the sequence number and the user key (with its timestamp); only the type changes.</summary>
    private void SetDeletion(ulong seq)
    {
        ReadOnlySpan<byte> key = _input.Key;
        _repairedKey.Clear();
        _repairedKey.Write(key);
        EntryType type = _tsSize == 0 ? EntryType.Deletion : EntryType.DeletionWithTimestamp;
        Coding.EncodeFixed64(_repairedKey.WrittenSpanMutable[^DbFormat.InternalKeyFooterSize..], DbFormat.PackSequenceAndType(seq, type));
        _keyRewritten = true;
        _repairedValue.Clear();
        _valueRewritten = true;
        IsRepairDeletion = true;
    }

    /// <summary>
    /// Inspects the column blob indexes without resolving payloads. Removing columns changes the positions of the
    /// surviving blob indexes, which the serialization rebuilds; only the loss of every column becomes a deletion.
    /// </summary>
    private void RepairEntity(ulong seq)
    {
        ReadOnlySpan<byte> entity = _input.Value;
        if (!WideColumnSerialization.DeserializeWithBlobColumns(entity, _slots)) return;
        bool hasMissing = false;
        foreach (WideColumnSlot s in _slots)
        {
            if (s.IsBlobIndex && IsMissing(BlobIndex.Decode(entity.Slice(s.ValueOffset, s.ValueLength))))
            {
                hasMissing = true;
                break;
            }
        }
        if (!hasMissing) return;
        _surviving.Clear();
        foreach (WideColumnSlot s in _slots)
        {
            ReadOnlySpan<byte> value = entity.Slice(s.ValueOffset, s.ValueLength);
            if (s.IsBlobIndex && IsMissing(BlobIndex.Decode(value))) continue;
            _surviving.Add(entity.Slice(s.NameOffset, s.NameLength), value, s.IsBlobIndex);
        }
        if (_surviving.Count == 0)
        {
            SetDeletion(seq);
            return;
        }
        _repairedValue.Clear();
        // Version 2 only while a surviving column is blob-backed (Serialize / SerializeV2 upstream).
        WideColumnSerialization.Serialize(_surviving, _repairedValue);
        _valueRewritten = true;
    }

    protected override void Dispose(bool disposing)
    {
        if (!disposing) return;
        _input.Dispose();
        _repairedKey.Dispose();
        _repairedValue.Dispose();
        _surviving.Dispose();
    }
}
