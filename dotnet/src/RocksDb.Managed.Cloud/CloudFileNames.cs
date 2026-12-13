using System.Globalization;
using RocksDb.Managed.Db;

namespace RocksDb.Managed.Cloud;

/// <summary>How the cloud file system treats a file of the database directory.</summary>
internal enum CloudFileKind
{
    /// <summary>Stays on local disk only: WALs, LOCK, info LOGs, temporary files, anything in a subdirectory.</summary>
    Local,
    /// <summary>Written once, then never changed: SST tables, blob files, OPTIONS files. Uploaded when complete.</summary>
    Immutable,
    /// <summary>Append-only MANIFEST: re-uploaded on every sync.</summary>
    Manifest,
    /// <summary>CURRENT (per epoch).</summary>
    Current,
    /// <summary>IDENTITY (one per database).</summary>
    Identity,
}

/// <summary>
/// The object key layout of a cloud database:
/// <code>
/// {prefix}CLOUDMANIFEST          epochs (CloudManifest), the root object and the fencing point
/// {prefix}IDENTITY               the database id
/// {prefix}e000007/CURRENT        CURRENT written by the writer of epoch 7
/// {prefix}e000007/000123.sst     file 123, created by epoch 7 (also MANIFEST-*, OPTIONS-*, *.blob)
/// {prefix}e000007/PENDING-DELETES the deletes epoch 7's writer still has waiting, with their ages (for the next writer)
/// {prefix}cluster/               reserved for RocksDb.Managed.Cloud.Cluster (the leader lease)
/// </code>
/// Local file names are unchanged, so the local directory is always a regular RocksDB directory.
/// </summary>
internal static class CloudFileNames
{
    public const string CloudManifestName = "CLOUDMANIFEST";
    public const string IdentityName = "IDENTITY";
    public const string CurrentName = "CURRENT";
    public const string PendingDeletesName = "PENDING-DELETES";

    public static CloudFileKind Classify(string fileName, out ulong number)
    {
        if (!FileNames.TryParseFileName(fileName, out number, out FileType type)) return CloudFileKind.Local;
        return type switch
        {
            FileType.TableFile or FileType.BlobFile or FileType.OptionsFile => CloudFileKind.Immutable,
            FileType.DescriptorFile => CloudFileKind.Manifest,
            FileType.CurrentFile => CloudFileKind.Current,
            FileType.IdentityFile => CloudFileKind.Identity,
            _ => CloudFileKind.Local,
        };
    }

    public static string EpochDirectory(string prefix, ulong epoch) =>
        prefix + "e" + epoch.ToString("D6", CultureInfo.InvariantCulture) + "/";

    public static string CloudManifestKey(string prefix) => prefix + CloudManifestName;

    /// <summary>Objects of the cluster layer (lease); never part of the database's files.</summary>
    public static string ClusterPrefix(string prefix) => prefix + "cluster/";

    public static string IdentityKey(string prefix) => prefix + IdentityName;

    public static string CurrentKey(string prefix, ulong epoch) => EpochDirectory(prefix, epoch) + CurrentName;

    public static string PendingDeletesKey(string prefix, ulong epoch) => EpochDirectory(prefix, epoch) + PendingDeletesName;

    public static string FileKey(string prefix, ulong epoch, string fileName) => EpochDirectory(prefix, epoch) + fileName;

    /// <summary>Splits <c>{prefix}eNNNNNN/name</c> into epoch and file name.</summary>
    public static bool TryParseKey(string prefix, string key, out ulong epoch, out string fileName)
    {
        epoch = 0;
        fileName = "";
        if (!key.StartsWith(prefix, StringComparison.Ordinal)) return false;
        ReadOnlySpan<char> rest = key.AsSpan(prefix.Length);
        if (rest.Length < 3 || rest[0] != 'e') return false;
        int slash = rest.IndexOf('/');
        if (slash < 2 || slash == rest.Length - 1) return false;
        if (!ulong.TryParse(rest[1..slash], NumberStyles.None, CultureInfo.InvariantCulture, out epoch)) return false;
        ReadOnlySpan<char> name = rest[(slash + 1)..];
        if (name.Contains('/')) return false;
        fileName = name.ToString();
        return true;
    }
}
