using System.Buffers;

namespace RocksDb.Managed;

/// <summary>
/// A value returned by <see cref="ColumnFamily.GetPooled(ReadOnlySpan{byte})"/>: the bytes live in a buffer rented
/// from <see cref="RocksArrayPool{T}.Shared"/>. <see cref="Dispose"/> returns the buffer exactly once (later calls do
/// nothing); afterwards every member throws <see cref="ObjectDisposedException"/>, and memory obtained from
/// <see cref="Memory"/> / <see cref="Span"/> before must no longer be used. The object itself is not pooled, so a
/// reference kept after Dispose never reaches another value's buffer.
/// </summary>
public sealed class PooledValue : IDisposable
{
    private byte[]? _buffer;
    private readonly int _length;

    private PooledValue(byte[] buffer, int length)
    {
        _buffer = buffer;
        _length = length;
    }

    private byte[] Buffer
    {
        get
        {
            byte[]? b = Volatile.Read(ref _buffer);
            if (b is null) ThrowDisposed();
            return b;
        }
    }

    /// <summary>The value bytes.</summary>
    public ReadOnlyMemory<byte> Memory => new(Buffer, 0, _length);
    /// <summary>The value bytes.</summary>
    public ReadOnlySpan<byte> Span => new(Buffer, 0, _length);
    /// <summary>Length of the value in bytes.</summary>
    public int Length
    {
        get
        {
            _ = Buffer;
            return _length;
        }
    }

    /// <summary>Copies the value into a new array.</summary>
    public byte[] ToArray() => Span.ToArray();

    internal static PooledValue Create(ReadOnlySpan<byte> value)
    {
        byte[] buffer = RocksArrayPool<byte>.Shared.Rent(Math.Max(value.Length, 1));
        value.CopyTo(buffer);
        return new PooledValue(buffer, value.Length);
    }

    /// <summary>Returns the buffer to its pool (once; thread-safe, later calls do nothing).</summary>
    public void Dispose()
    {
        byte[]? b = Interlocked.Exchange(ref _buffer, null);
        if (b is not null) RocksArrayPool<byte>.Shared.Return(b);
    }

    [System.Diagnostics.CodeAnalysis.DoesNotReturn]
    private static void ThrowDisposed() => throw new ObjectDisposedException(nameof(PooledValue));
}

/// <summary>Reads a value in place (zero-copy): <paramref name="value"/> is only valid during the call.</summary>
public delegate TResult ReadOnlySpanFunc<in TState, out TResult>(ReadOnlySpan<byte> value, TState state);

/// <summary>Metadata of a live table file. Port of rocksdb::LiveFileMetaData (include/rocksdb/metadata.h).</summary>
/// <param name="Name">File name relative to <paramref name="Directory"/>, with a leading '/', e.g. "/000012.sst".</param>
/// <param name="Directory">Directory holding the file.</param>
/// <param name="FileNumber">Table file number.</param>
/// <param name="ColumnFamilyName">Column family the file belongs to.</param>
/// <param name="Level">LSM level.</param>
/// <param name="Size">File size in bytes.</param>
/// <param name="SmallestKey">Smallest user key.</param>
/// <param name="LargestKey">Largest user key.</param>
/// <param name="SmallestSeqno">Smallest sequence number in the file.</param>
/// <param name="LargestSeqno">Largest sequence number in the file.</param>
/// <param name="EpochNumber">Epoch number (L0 ordering).</param>
public sealed record LiveFileMetadata(string Name, string Directory, ulong FileNumber, string ColumnFamilyName, int Level, ulong Size,
    byte[] SmallestKey, byte[] LargestKey, ulong SmallestSeqno, ulong LargestSeqno, ulong EpochNumber)
{
    /// <summary>File temperature recorded in the MANIFEST (SstFileMetaData::temperature).</summary>
    public Temperature Temperature { get; init; }
    /// <summary>Oldest ancestor time (oldest_ancester_time), unix seconds; 0 = unknown.</summary>
    public ulong OldestAncestorTime { get; init; }
    /// <summary>
    /// When the file's contents were built, unix seconds (SstFileMetaData::file_creation_time); 0 = unknown. For an
    /// ingested or imported file, when it was built by SstFileWriter or by the DB it came from. Preserved when the file
    /// is moved between levels or copied to another temperature.
    /// </summary>
    public ulong FileCreationTime { get; init; }
    /// <summary>
    /// When this DB began holding this physical file (this file number), unix seconds
    /// (SstFileMetaData::db_ownership_start_time): when the DB started writing it (flush or compaction output), when
    /// ingestion or an import linked or copied it into the DB, or when it was copied to a new file with a different
    /// temperature. Preserved when the file is moved between levels; a DB opened from a checkpoint or backup keeps the
    /// values of the DB it was copied from. 0 if unknown, e.g. for a file recorded by an older RocksDB version or found
    /// by a repair. Recorded in the MANIFEST only (RocksDB 11.14+; older versions ignore and drop it).
    /// </summary>
    public ulong DbOwnershipStartTime { get; init; }
    /// <summary>
    /// How this DB got the file's contents and what has happened to the file since (SstFileMetaData::data_file_provenance,
    /// decoded); <see cref="DataFileOrigin.Unknown"/> with no flags if not recorded. Recorded in the MANIFEST only.
    /// Ignored by <see cref="RocksDatabase.CreateColumnFamilyWithImport(string, ColumnFamilyOptions, ImportColumnFamilyOptions, ExportImportFilesMetadata)"/>,
    /// which records its own (as it does for <see cref="DbOwnershipStartTime"/>).
    /// </summary>
    public DataFileProvenance DataFileProvenance { get; init; }
    /// <summary>Whole-file checksum recorded in the MANIFEST (SstFileMetaData::file_checksum); empty when unknown.</summary>
    public byte[] FileChecksum { get; init; } = [];
    /// <summary>Its function name (file_checksum_func_name), "Unknown" when none was recorded.</summary>
    public string FileChecksumFuncName { get; init; } = "Unknown";
    /// <summary>
    /// Estimated number of user reads of the file since it was added to the LSM (SstFileMetaData::num_reads_sampled):
    /// 1 in 1024 point lookups / seeks (1 in 65536 iterator steps) is counted, as 1024 reads. In memory only.
    /// </summary>
    public ulong NumReadsSampled { get; init; }
    /// <summary>
    /// Smallest internal key (SstFileMetaData::smallest: user key + 8-byte footer); empty when unknown (e.g. metadata
    /// built by hand or received from the C API), in which case <see cref="RocksDatabase.CreateColumnFamilyWithImport(string, ColumnFamilyOptions, ImportColumnFamilyOptions, ExportImportFilesMetadata)"/>
    /// reads the bounds from the file.
    /// </summary>
    public byte[] SmallestInternalKey { get; init; } = [];
    /// <summary>Largest internal key (SstFileMetaData::largest); empty when unknown.</summary>
    public byte[] LargestInternalKey { get; init; } = [];
    /// <summary>Oldest blob file referenced by the table (SstFileMetaData::oldest_blob_file_number); 0 = none.</summary>
    public ulong OldestBlobFileNumber { get; init; }
}

/// <summary>
/// Receives one live table file of <see cref="RocksDatabase.VisitLiveFiles{TState}(TState, LiveFileVisitor{TState})"/>.
/// <paramref name="file"/> (and the spans it exposes) is only valid during the call.
/// </summary>
public delegate void LiveFileVisitor<in TState>(in LiveFileInfo file, TState state);

/// <summary>
/// A live table file as seen by <see cref="RocksDatabase.VisitLiveFiles{TState}(TState, LiveFileVisitor{TState})"/>:
/// the fields of <see cref="LiveFileMetadata"/> (rocksdb::LiveFileMetaData) read in place, without copying the keys or
/// building the file name. The spans are valid only during the visitor call; copy what must outlive it.
/// </summary>
public readonly ref struct LiveFileInfo
{
    private readonly Db.FileMetaData _file;
    private readonly Db.ColumnFamilyData _cfd;

    internal LiveFileInfo(Db.FileMetaData file, int level, Db.ColumnFamilyData cfd, string directory)
    {
        _file = file;
        _cfd = cfd;
        Level = level;
        Directory = directory;
    }

    /// <summary>
    /// Table file number. The file is <see cref="Directory"/> + <see cref="LiveFileMetadata.Name"/>, i.e. the number
    /// zero-padded to 6 digits with the ".sst" extension (e.g. "/000012.sst").
    /// </summary>
    public ulong FileNumber => _file.FileNumber;
    /// <summary>Directory holding the file (one of the DB paths; an existing string).</summary>
    public string Directory { get; }
    /// <summary>LSM level.</summary>
    public int Level { get; }
    /// <summary>File size in bytes.</summary>
    public ulong Size => _file.FileSize;
    /// <summary>Id of the column family the file belongs to.</summary>
    public uint ColumnFamilyId => _cfd.Id;
    /// <summary>Name of the column family the file belongs to (an existing string).</summary>
    public string ColumnFamilyName => _cfd.Name;
    /// <summary>Smallest user key.</summary>
    public ReadOnlySpan<byte> SmallestUserKey => Db.DbFormat.ExtractUserKey(_file.Smallest);
    /// <summary>Largest user key.</summary>
    public ReadOnlySpan<byte> LargestUserKey => Db.DbFormat.ExtractUserKey(_file.Largest);
    /// <summary>Smallest internal key (user key + 8-byte footer).</summary>
    public ReadOnlySpan<byte> SmallestInternalKey => _file.Smallest;
    /// <summary>Largest internal key (user key + 8-byte footer).</summary>
    public ReadOnlySpan<byte> LargestInternalKey => _file.Largest;
    /// <summary>Smallest sequence number in the file.</summary>
    public ulong SmallestSeqno => _file.SmallestSeqno;
    /// <summary>Largest sequence number in the file.</summary>
    public ulong LargestSeqno => _file.LargestSeqno;
    /// <summary>Epoch number (L0 ordering).</summary>
    public ulong EpochNumber => _file.EpochNumber;
    /// <summary>File temperature recorded in the MANIFEST.</summary>
    public Temperature Temperature => _file.Temperature;
    /// <summary>Oldest ancestor time, unix seconds; 0 = unknown.</summary>
    public ulong OldestAncestorTime => _file.OldestAncestorTime;
    /// <summary>When the file's contents were built, unix seconds; 0 = unknown (see <see cref="LiveFileMetadata.FileCreationTime"/>).</summary>
    public ulong FileCreationTime => _file.FileCreationTime;
    /// <summary>When this DB began holding the file, unix seconds; 0 = unknown (see <see cref="LiveFileMetadata.DbOwnershipStartTime"/>).</summary>
    public ulong DbOwnershipStartTime => _file.DbOwnershipStartTime;
    /// <summary>How this DB got the file and what happened to it since (see <see cref="LiveFileMetadata.DataFileProvenance"/>).</summary>
    public DataFileProvenance DataFileProvenance => DataFileProvenance.Decode(_file.DataFileProvenance);
    /// <summary>Whole-file checksum recorded in the MANIFEST; empty when unknown.</summary>
    public ReadOnlySpan<byte> FileChecksum => _file.FileChecksum;
    /// <summary>Its function name, "Unknown" when none was recorded (an existing string).</summary>
    public string FileChecksumFuncName => _file.FileChecksumFuncName;
    /// <summary>Estimated number of user reads of the file (see <see cref="LiveFileMetadata.NumReadsSampled"/>).</summary>
    public ulong NumReadsSampled => _file.NumReadsSampled;
    /// <summary>Oldest blob file referenced by the table; 0 = none.</summary>
    public ulong OldestBlobFileNumber => _file.OldestBlobFileNumber;

    /// <summary>A <see cref="LiveFileMetadata"/> copy of this file (allocates).</summary>
    public LiveFileMetadata ToMetadata() => new(
        "/" + Db.FileNames.MakeTableFileName(_file.FileNumber),
        Directory,
        _file.FileNumber,
        _cfd.Name,
        Level,
        _file.FileSize,
        SmallestUserKey.ToArray(),
        LargestUserKey.ToArray(),
        _file.SmallestSeqno,
        _file.LargestSeqno,
        _file.EpochNumber)
    {
        Temperature = _file.Temperature,
        FileChecksum = _file.FileChecksum,
        FileChecksumFuncName = _file.FileChecksumFuncName,
        OldestAncestorTime = _file.OldestAncestorTime,
        FileCreationTime = _file.FileCreationTime,
        DbOwnershipStartTime = _file.DbOwnershipStartTime,
        DataFileProvenance = DataFileProvenance.Decode(_file.DataFileProvenance),
        NumReadsSampled = _file.NumReadsSampled,
        SmallestInternalKey = _file.Smallest,
        LargestInternalKey = _file.Largest,
        OldestBlobFileNumber = _file.OldestBlobFileNumber,
    };
}
