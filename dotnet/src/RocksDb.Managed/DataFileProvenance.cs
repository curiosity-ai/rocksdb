using System.Globalization;
using System.Text;

namespace RocksDb.Managed;

/// <summary>
/// How a DB got an SST file's contents (DataFileProvenance::Origin, include/rocksdb/metadata.h). Values may be added in
/// the future; <see cref="DataFileProvenance.Decode(uint)"/> reports values it does not recognize as
/// <see cref="Unknown"/>. The numeric values are persisted in the MANIFEST.
/// </summary>
public enum DataFileOrigin : byte
{
    /// <summary>Not recorded, e.g. for a file recorded by an older RocksDB version or found by a repair.</summary>
    Unknown = 0,
    /// <summary>Written by a flush of this DB, including flushes of WAL data during DB open or repair.</summary>
    Flush = 1,
    /// <summary>Written by a compaction of this DB, local or remote.</summary>
    Compaction = 2,
    /// <summary>Added by external file ingestion (one- or two-phase), whether written by SstFileWriter or by another DB.</summary>
    Ingestion = 3,
    /// <summary>Added by CreateColumnFamilyWithImport.</summary>
    Import = 4,
}

/// <summary>
/// Decoded form of the MANIFEST's data_file_provenance field (port of rocksdb::DataFileProvenance,
/// include/rocksdb/metadata.h): how this DB got an SST file's contents and what has happened to the file since without
/// its contents being rewritten. Recorded in the MANIFEST, not in the file, since the same file contents can be added to
/// several DBs. Round-trips through <see cref="Encode"/> / <see cref="Decode(uint)"/>.
/// </summary>
/// <remarks>
/// Packed layout (db/version_edit.h), LSB first: bits 0-7 the <see cref="DataFileOrigin"/> (values above
/// <see cref="DataFileOrigin.Import"/> reserved), bits 8-11 the flags, bits 12-31 reserved. <see cref="Decode(uint)"/>
/// ignores bits it does not recognize, so re-encoding a decoded value drops bits added by newer versions (the DB itself
/// carries the packed value over unchanged).
/// </remarks>
public readonly record struct DataFileProvenance
{
    /// <summary>How this DB got the file's contents.</summary>
    public DataFileOrigin Origin { get; init; }
    /// <summary>
    /// Moved to another level without being rewritten (trivial move, CompactRange with change_level, PromoteL0, the
    /// level migration at open). Once set, stays set when the file is moved or copied again.
    /// </summary>
    public bool MovedBetweenLevels { get; init; }
    /// <summary>
    /// Copied as-is to a new file with a different temperature (FIFO compaction with
    /// allow_trivial_copy_when_change_temperature); the new file's ownership start time is the time of the latest copy.
    /// Sticky.
    /// </summary>
    public bool TemperatureChangedByCopy { get; init; }
    /// <summary>
    /// The recorded temperature was updated to where the file system reports the file to be
    /// (UpdateManifestForFilesState upstream), so the file was moved at a time unknown to RocksDB. Sticky.
    /// </summary>
    public bool TemperatureUpdatedFromFileSystem { get; init; }
    /// <summary>
    /// Recorded by a repair, which rebuilds the MANIFEST: for files that existed before the repair, the origin and the
    /// ownership start time are lost. Sticky.
    /// </summary>
    public bool RecordedByRepair { get; init; }

    /// <summary>kProvenanceOriginMask.</summary>
    internal const uint OriginMask = 0xff;
    /// <summary>kProvenanceMovedBetweenLevels.</summary>
    internal const uint MovedBetweenLevelsFlag = 1u << 8;
    /// <summary>kProvenanceTemperatureChangedByCopy.</summary>
    internal const uint TemperatureChangedByCopyFlag = 1u << 9;
    /// <summary>kProvenanceTemperatureUpdatedFromFileSystem.</summary>
    internal const uint TemperatureUpdatedFromFileSystemFlag = 1u << 10;
    /// <summary>kProvenanceRecordedByRepair.</summary>
    internal const uint RecordedByRepairFlag = 1u << 11;

    /// <summary>DataFileProvenanceForOrigin: the packed value for a file this DB got via <paramref name="origin"/>, with no flags.</summary>
    internal static uint ForOrigin(DataFileOrigin origin) => (uint)origin;

    /// <summary>DataFileProvenance::Encode: the packed MANIFEST representation.</summary>
    public uint Encode()
    {
        uint encoded = ForOrigin(Origin);
        if (MovedBetweenLevels) encoded |= MovedBetweenLevelsFlag;
        if (TemperatureChangedByCopy) encoded |= TemperatureChangedByCopyFlag;
        if (TemperatureUpdatedFromFileSystem) encoded |= TemperatureUpdatedFromFileSystemFlag;
        if (RecordedByRepair) encoded |= RecordedByRepairFlag;
        return encoded;
    }

    /// <summary>DataFileProvenance::DecodeFrom: unknown origins decode as <see cref="DataFileOrigin.Unknown"/>, reserved bits are ignored.</summary>
    public static DataFileProvenance Decode(uint encoded)
    {
        uint originValue = encoded & OriginMask;
        return new DataFileProvenance
        {
            Origin = originValue <= (uint)DataFileOrigin.Import ? (DataFileOrigin)originValue : DataFileOrigin.Unknown,
            MovedBetweenLevels = (encoded & MovedBetweenLevelsFlag) != 0,
            TemperatureChangedByCopy = (encoded & TemperatureChangedByCopyFlag) != 0,
            TemperatureUpdatedFromFileSystem = (encoded & TemperatureUpdatedFromFileSystemFlag) != 0,
            RecordedByRepair = (encoded & RecordedByRepairFlag) != 0,
        };
    }

    /// <summary>
    /// DataFileProvenanceToString (db/version_edit.cc), as written by VersionEdit::DebugString / DebugJSON, e.g.
    /// "ingestion+moved+raw:0x103" (the raw value shows reserved bits that aren't decoded).
    /// </summary>
    internal static string ToDebugString(uint encoded)
    {
        DataFileProvenance info = Decode(encoded);
        var r = new StringBuilder(info.Origin switch
        {
            DataFileOrigin.Flush => "flush",
            DataFileOrigin.Compaction => "compaction",
            DataFileOrigin.Ingestion => "ingestion",
            DataFileOrigin.Import => "import",
            _ => "unknown_origin",
        });
        if (info.MovedBetweenLevels) r.Append("+moved");
        if (info.TemperatureChangedByCopy) r.Append("+temperature_copied");
        if (info.TemperatureUpdatedFromFileSystem) r.Append("+temperature_updated");
        if (info.RecordedByRepair) r.Append("+repaired");
        // snprintf "+raw:0x%x": lowercase hex, no padding.
        r.Append("+raw:0x").Append(encoded.ToString("x", CultureInfo.InvariantCulture));
        return r.ToString();
    }
}
