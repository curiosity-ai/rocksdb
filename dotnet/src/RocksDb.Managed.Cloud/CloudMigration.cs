using RocksDb.Managed.Db;
using RocksDb.Managed.Env;

namespace RocksDb.Managed.Cloud;

/// <summary>What a migration moved.</summary>
/// <param name="Files">Files transferred.</param>
/// <param name="Bytes">Bytes transferred.</param>
/// <param name="SkippedFiles">Files already present at the destination with the right size (not transferred again).</param>
public readonly record struct CloudMigrationResult(int Files, long Bytes, int SkippedFiles);

/// <summary>
/// Moves databases between local disk and the object store, in both directions. A cloud database's local directory is
/// always a regular RocksDB directory and its objects hold the same, unchanged files, so a migration only copies files
/// and writes the cloud database's root objects; nothing is converted.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item><see cref="MigrateToCloudAsync"/>: an existing (closed) local database becomes a cloud database in place. Its WALs stay
/// where they are, so nothing is lost and no flush is needed: open it with <see cref="CloudDatabase.OpenAsync(string, CloudStorageOptions, DbOptions, CancellationToken)"/>
/// on the same directory afterwards.</item>
/// <item><see cref="CopyToCloudAsync"/>: copies a running local database (point in time, memtables flushed first) into an
/// empty prefix. The copy is self-contained and can be opened on any machine.</item>
/// <item><see cref="MigrateToLocalAsync"/>: a cloud database becomes a regular local database: every live file is downloaded.
/// Run it on the cloud database's local directory (closed) to keep its WALs, or on an empty directory for a copy of what the
/// object store holds. The result opens with <see cref="RocksDatabase.OpenAsync(string, DbOptions, CancellationToken)"/> and with native RocksDB.</item>
/// <item><see cref="DestroyAsync"/>: deletes every object under the prefix.</item>
/// </list>
/// A migration that fails part-way can be run again: the cloud database only exists once its CLOUDMANIFEST is written, which is
/// the last step, and files already transferred with the right size are skipped.
/// </remarks>
public static class CloudMigration
{
    /// <summary>
    /// Turns the closed local database at <paramref name="localDbPath"/> into a cloud database stored at
    /// <see cref="CloudStorageOptions.Prefix"/> (which must not hold a cloud database). The local directory is not
    /// changed and becomes the cloud database's local directory.
    /// </summary>
    public static async ValueTask<CloudMigrationResult> MigrateToCloudAsync(string localDbPath, CloudStorageOptions cloud, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(localDbPath);
        ArgumentNullException.ThrowIfNull(cloud);
        cloud.Validate();
        string dir = Path.TrimEndingDirectorySeparator(Path.GetFullPath(localDbPath));
        IFileSystem fs = LocalFileSystem.Instance;
        using IDisposable dbLock = fs.LockFile(FileNames.LockFileName(dir));
        await EnsureNoCloudDatabaseAsync(cloud, cancellationToken).ConfigureAwait(false);

        RecoveredVersionState state = ManifestReader.RecoverFromDirectory(fs, dir, null, out ulong manifestNumber);
        var files = new List<string>();
        foreach (ColumnFamilyVersion cf in state.ColumnFamilies.Values)
        {
            foreach ((int _, FileMetaData f) in cf.AllFiles()) files.Add(FileNames.MakeTableFileName(f.FileNumber));
            foreach (ulong blob in cf.BlobFiles.Keys) files.Add(FileNames.BlobFileName(blob));
        }
        ulong options = 0;
        foreach (string child in fs.GetChildren(dir))
        {
            if (FileNames.TryParseFileName(child, out ulong n, out FileType t) && t == FileType.OptionsFile && n > options) options = n;
        }
        if (options != 0) files.Add(FileNames.OptionsFileName(options));
        files.Add(FileNames.DescriptorFileName(manifestNumber));

        const ulong epoch = 1;
        CloudMigrationResult result = await UploadAsync(cloud, dir, files, epoch, cancellationToken).ConfigureAwait(false);
        string dbId = await UploadRootAsync(cloud, dir, epoch, FileNames.DescriptorFileName(manifestNumber), cancellationToken).ConfigureAwait(false);
        await CommitAsync(cloud, dbId, cancellationToken).ConfigureAwait(false);
        return result;
    }

    /// <summary>
    /// Copies the running database <paramref name="db"/> into the empty prefix <see cref="CloudStorageOptions.Prefix"/>:
    /// flushes the memtables, pins the live files (file deletions are disabled meanwhile) and uploads them. Writes made after
    /// the flush are not part of the copy. The source keeps running unchanged.
    /// </summary>
    public static async ValueTask<CloudMigrationResult> CopyToCloudAsync(RocksDatabase db, CloudStorageOptions cloud, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(db);
        ArgumentNullException.ThrowIfNull(cloud);
        cloud.Validate();
        if (db.FileSystem is CloudFileSystem) throw new ArgumentException("the database is already a cloud database", nameof(db));
        await EnsureNoCloudDatabaseAsync(cloud, cancellationToken).ConfigureAwait(false);
        string dir = Path.TrimEndingDirectorySeparator(System.IO.Path.GetFullPath(db.Path));
        db.DisableFileDeletions();
        try
        {
            (List<string> live, ulong manifestSize) = await db.GetLiveFilesAsync(flushMemtable: true, cancellationToken).ConfigureAwait(false);
            const ulong epoch = 1;
            var files = new List<string>();
            string? manifest = null;
            foreach (string f in live)
            {
                string name = f.TrimStart('/', '\\');
                switch (CloudFileNames.Classify(name, out _))
                {
                    case CloudFileKind.Immutable:
                        files.Add(name);
                        break;
                    case CloudFileKind.Manifest:
                        manifest = name;
                        break;
                }
            }
            if (manifest is null) throw RocksDbException.Corruption("the live files of " + dir + " name no MANIFEST");
            CloudMigrationResult result = await UploadAsync(cloud, dir, files, epoch, cancellationToken).ConfigureAwait(false);
            // The MANIFEST keeps growing: copy the part that describes the pinned state only.
            byte[] manifestBytes = new byte[manifestSize];
            await using (var f = new FileStream(Path.Combine(dir, manifest), FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
            {
                await f.ReadExactlyAsync(manifestBytes, cancellationToken).ConfigureAwait(false);
            }
            await cloud.Store.PutAsync(CloudFileNames.FileKey(cloud.Prefix, epoch, manifest), manifestBytes, WriteCondition.None, cancellationToken)
                .ConfigureAwait(false);
            string dbId = await UploadRootAsync(cloud, dir, epoch, manifest, cancellationToken).ConfigureAwait(false);
            await CommitAsync(cloud, dbId, cancellationToken).ConfigureAwait(false);
            return result with { Files = result.Files + 1, Bytes = result.Bytes + manifestBytes.Length };
        }
        finally
        {
            db.EnableFileDeletions();
        }
    }

    /// <summary>
    /// Turns the cloud database at <see cref="CloudStorageOptions.Prefix"/> into a regular local database at
    /// <paramref name="localDbPath"/>: CURRENT, the MANIFEST, IDENTITY, OPTIONS and every live SST and blob file are
    /// downloaded (files already there with the right size are kept). The cloud database is not changed; delete it with
    /// <see cref="DestroyAsync"/> once the local database is in use. No writer may run meanwhile, unless it deletes
    /// obsolete files with a <see cref="CloudStorageOptions.FileDeletionDelay"/> longer than the download.
    /// </summary>
    public static async ValueTask<CloudMigrationResult> MigrateToLocalAsync(CloudStorageOptions cloud, string localDbPath, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(cloud);
        ArgumentNullException.ThrowIfNull(localDbPath);
        string dir = Path.TrimEndingDirectorySeparator(Path.GetFullPath(localDbPath));
        LocalFileSystem.Instance.CreateDirectoryIfMissing(dir);
        using IDisposable dbLock = LocalFileSystem.Instance.LockFile(FileNames.LockFileName(dir));
        // A reader fetches CURRENT, the MANIFEST and IDENTITY and knows where every file is.
        var readerOptions = new CloudStorageOptions
        {
            Store = cloud.Store,
            Prefix = cloud.Prefix,
            LocalCacheCapacityBytes = CloudStorageOptions.UnlimitedCache,
        };
        await using CloudFileSystem fs = await CloudFileSystem.OpenAsync(dir, readerOptions, CloudOpenMode.Reader, cancellationToken).ConfigureAwait(false);
        RecoveredVersionState state = ManifestReader.RecoverFromDirectory(LocalFileSystem.Instance, dir, null, out _);
        var names = new List<string>();
        foreach (ColumnFamilyVersion cf in state.ColumnFamilies.Values)
        {
            foreach ((int _, FileMetaData f) in cf.AllFiles()) names.Add(FileNames.MakeTableFileName(f.FileNumber));
            foreach (ulong blob in cf.BlobFiles.Keys) names.Add(FileNames.BlobFileName(blob));
        }
        ulong options = 0;
        foreach (string child in fs.GetChildren(dir))
        {
            if (FileNames.TryParseFileName(child, out ulong n, out FileType t) && t == FileType.OptionsFile && n > options) options = n;
        }
        if (options != 0) names.Add(FileNames.OptionsFileName(options));

        int files = 0, skipped = 0;
        long bytes = 0;
        await Parallel.ForEachAsync(names, new ParallelOptions { MaxDegreeOfParallelism = cloud.MaxConcurrentUploads, CancellationToken = cancellationToken },
            (name, ct) =>
            {
                string path = Path.Combine(dir, name);
                long expected = fs.GetFileSize(path);
                if (File.Exists(path) && new FileInfo(path).Length == expected)
                {
                    Interlocked.Increment(ref skipped);
                    return ValueTask.CompletedTask;
                }
                // Opening it through the cloud file system downloads it into the directory (unlimited cache).
                using (IRandomAccessFile _ = fs.OpenRandomAccess(path))
                {
                }
                if (!File.Exists(path)) throw RocksDbException.IOError("could not download " + name);
                Interlocked.Increment(ref files);
                Interlocked.Add(ref bytes, expected);
                return ValueTask.CompletedTask;
            }).ConfigureAwait(false);
        return new CloudMigrationResult(files, bytes, skipped);
    }

    /// <summary>Deletes every object under <see cref="CloudStorageOptions.Prefix"/> (the CLOUDMANIFEST first, so a crash leaves no half database).</summary>
    public static async ValueTask<int> DestroyAsync(CloudStorageOptions cloud, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(cloud);
        await cloud.Store.DeleteAsync(CloudFileNames.CloudManifestKey(cloud.Prefix), cancellationToken).ConfigureAwait(false);
        var keys = new List<string>();
        await foreach (ObjectMetadata o in cloud.Store.ListAsync(cloud.Prefix, cancellationToken).ConfigureAwait(false)) keys.Add(o.Key);
        await Parallel.ForEachAsync(keys, new ParallelOptions { MaxDegreeOfParallelism = cloud.MaxConcurrentUploads, CancellationToken = cancellationToken },
            async (key, ct) => await cloud.Store.DeleteAsync(key, ct).ConfigureAwait(false)).ConfigureAwait(false);
        return keys.Count + 1;
    }

    // ---- helpers -----------------------------------------------------------------------------------------------------

    private static async ValueTask EnsureNoCloudDatabaseAsync(CloudStorageOptions cloud, CancellationToken ct)
    {
        if (await cloud.Store.GetMetadataAsync(CloudFileNames.CloudManifestKey(cloud.Prefix), ct).ConfigureAwait(false) is not null)
        {
            throw new RocksDbException(StatusCode.InvalidArgument,
                "a cloud database already exists at " + cloud.Store.Description + "/" + cloud.Prefix);
        }
    }

    private static async ValueTask<CloudMigrationResult> UploadAsync(CloudStorageOptions cloud, string dir, List<string> names, ulong epoch,
        CancellationToken cancellationToken)
    {
        int files = 0, skipped = 0;
        long bytes = 0;
        await Parallel.ForEachAsync(names, new ParallelOptions { MaxDegreeOfParallelism = cloud.MaxConcurrentUploads, CancellationToken = cancellationToken },
            async (name, ct) =>
            {
                string path = Path.Combine(dir, name);
                string key = CloudFileNames.FileKey(cloud.Prefix, epoch, name);
                long size = new FileInfo(path).Length;
                ObjectMetadata? existing = await cloud.Store.GetMetadataAsync(key, ct).ConfigureAwait(false);
                if (existing is not null && existing.Value.Size == size && CloudFileNames.Classify(name, out _) == CloudFileKind.Immutable)
                {
                    Interlocked.Increment(ref skipped);
                    return;
                }
                await cloud.Store.UploadFileAsync(key, path, ct).ConfigureAwait(false);
                Interlocked.Increment(ref files);
                Interlocked.Add(ref bytes, size);
            }).ConfigureAwait(false);
        return new CloudMigrationResult(files, bytes, skipped);
    }

    /// <summary>Uploads IDENTITY and the epoch's CURRENT; returns the database id.</summary>
    private static async ValueTask<string> UploadRootAsync(CloudStorageOptions cloud, string dir, ulong epoch, string manifestName, CancellationToken ct)
    {
        string identityPath = Path.Combine(dir, CloudFileNames.IdentityName);
        string dbId = "";
        if (File.Exists(identityPath))
        {
            byte[] id = await File.ReadAllBytesAsync(identityPath, ct).ConfigureAwait(false);
            await cloud.Store.PutAsync(CloudFileNames.IdentityKey(cloud.Prefix), id, WriteCondition.None, ct).ConfigureAwait(false);
            dbId = System.Text.Encoding.UTF8.GetString(id).TrimEnd('\n');
        }
        byte[] current = System.Text.Encoding.UTF8.GetBytes(manifestName + "\n");
        await cloud.Store.PutAsync(CloudFileNames.CurrentKey(cloud.Prefix, epoch), current, WriteCondition.None, ct).ConfigureAwait(false);
        return dbId;
    }

    /// <summary>Writes the CLOUDMANIFEST (epoch 1 owns every file): from now on the cloud database exists.</summary>
    private static async ValueTask CommitAsync(CloudStorageOptions cloud, string dbId, CancellationToken ct)
    {
        var manifest = new CloudManifest(dbId, [new CloudEpoch(1, 0, cloud.WriterId + " (migration)", DateTimeOffset.UtcNow) { BaseManifest = "" }]);
        try
        {
            await cloud.Store.PutAsync(CloudFileNames.CloudManifestKey(cloud.Prefix), manifest.Encode(), WriteCondition.IfNotExists, ct).ConfigureAwait(false);
        }
        catch (ObjectStoreException e) when (e.Kind == ObjectStoreErrorKind.PreconditionFailed)
        {
            throw new RocksDbException(StatusCode.Busy, "a cloud database was created at " + cloud.Store.Description + "/" + cloud.Prefix + " during the migration");
        }
    }
}
