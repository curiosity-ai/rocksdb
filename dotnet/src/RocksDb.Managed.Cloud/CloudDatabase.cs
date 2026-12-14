namespace RocksDb.Managed.Cloud;

/// <summary>
/// A <see cref="RocksDatabase"/> whose SST, blob and MANIFEST files live in an object store (<see cref="CloudFileSystem"/>),
/// opened either as the single writer or as a reader that follows the writer through the object store.
/// </summary>
/// <example>
/// <code>
/// var cloud = new CloudStorageOptions { Store = new S3ObjectStore(s3Client, "my-bucket"), Prefix = "orders/" };
/// await using CloudDatabase cdb = await CloudDatabase.OpenAsync("/var/lib/orders", cloud, new DbOptions { CreateIfMissing = true }, ct);
/// await cdb.Database.PutAsync(key, value);
///
/// // elsewhere: a read replica over the same objects, refreshed periodically
/// await using CloudDatabase replica = await CloudDatabase.OpenReaderAsync("/cache/orders", "/cache/orders-secondary", cloud, new DbOptions(), ct);
/// await replica.RefreshAsync(ct);
/// </code>
/// </example>
public sealed class CloudDatabase : IAsyncDisposable
{
    private int _disposed;

    private CloudDatabase(RocksDatabase database, CloudFileSystem fileSystem)
    {
        Database = database;
        FileSystem = fileSystem;
    }

    /// <summary>The database.</summary>
    public RocksDatabase Database { get; }

    /// <summary>The cloud file system it runs on.</summary>
    public CloudFileSystem FileSystem { get; }

    /// <summary>Opens (or, with <see cref="DbOptions.CreateIfMissing"/>, creates) the cloud database as its writer, with
    /// every column family it has.</summary>
    public static async ValueTask<CloudDatabase> OpenAsync(string localPath, CloudStorageOptions cloud, DbOptions options,
        CancellationToken cancellationToken)
    {
        CloudFileSystem fs = await CloudFileSystem.OpenAsync(localPath, cloud, CloudOpenMode.Writer, cancellationToken).ConfigureAwait(false);
        return await OpenOnAsync(fs, options, null, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Opens the cloud database as its writer with the given column families (all existing ones must be listed).</summary>
    public static async ValueTask<CloudDatabase> OpenAsync(string localPath, CloudStorageOptions cloud, DbOptions options,
        IReadOnlyList<ColumnFamilyDescriptor> columnFamilies, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columnFamilies);
        CloudFileSystem fs = await CloudFileSystem.OpenAsync(localPath, cloud, CloudOpenMode.Writer, cancellationToken).ConfigureAwait(false);
        return await OpenOnAsync(fs, options, columnFamilies, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Opens the database as the writer on a file system prepared with <see cref="CloudFileSystem.OpenAsync(string, CloudStorageOptions, CloudOpenMode, CancellationToken)"/>
    /// (the cluster layer installs WAL files between the two steps). <paramref name="columnFamilies"/> null opens every
    /// column family with default options. Takes ownership of <paramref name="fs"/>.
    /// </summary>
    public static async ValueTask<CloudDatabase> OpenOnAsync(CloudFileSystem fs, DbOptions options, IReadOnlyList<ColumnFamilyDescriptor>? columnFamilies,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fs);
        try
        {
            if (fs.Mode != CloudOpenMode.Writer) throw new ArgumentException("the file system was opened for reading", nameof(fs));
            DbOptions effective = PrepareOptions(fs, options);
            columnFamilies ??= DefaultColumnFamilies(fs);
            RocksDatabase db = await RocksDatabase.OpenAsync(fs.LocalPath, effective, columnFamilies, cancellationToken).ConfigureAwait(false);
            return new CloudDatabase(db, fs);
        }
        catch
        {
            await fs.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Opens a reader: a secondary instance (<see cref="RocksDatabase.OpenAsSecondaryAsync(string, string, DbOptions, IReadOnlyList{ColumnFamilyDescriptor}, CancellationToken)"/>)
    /// over a local mirror of the cloud database. It sees what the writer has flushed (and, when the cluster layer ships the
    /// writer's WAL into <paramref name="localPath"/>, also the writer's unflushed writes). Call <see cref="RefreshAsync"/>
    /// to move forward. Never changes the object store.
    /// </summary>
    /// <param name="localPath">Local mirror directory (CURRENT, MANIFEST, cached SSTs, shipped WALs).</param>
    /// <param name="secondaryPath">The secondary instance's private directory (its info LOG).</param>
    public static async ValueTask<CloudDatabase> OpenReaderAsync(string localPath, string secondaryPath, CloudStorageOptions cloud, DbOptions options,
        CancellationToken cancellationToken)
    {
        CloudFileSystem fs = await CloudFileSystem.OpenAsync(localPath, cloud, CloudOpenMode.Reader, cancellationToken).ConfigureAwait(false);
        try
        {
            DbOptions effective = PrepareOptions(fs, options);
            RocksDatabase db = await RocksDatabase.OpenAsSecondaryAsync(fs.LocalPath, secondaryPath, effective, DefaultColumnFamilies(fs), cancellationToken)
                .ConfigureAwait(false);
            return new CloudDatabase(db, fs);
        }
        catch
        {
            await fs.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Reader: fetches the writer's newest CURRENT/MANIFEST and catches the secondary instance up with it. Returns true
    /// when the cloud state changed. A writer has nothing to refresh (returns false).
    /// </summary>
    public async ValueTask<bool> RefreshAsync(CancellationToken cancellationToken)
    {
        if (FileSystem.Mode != CloudOpenMode.Reader) return false;
        bool changed = await FileSystem.RefreshAsync(cancellationToken).ConfigureAwait(false);
        await Database.TryCatchUpWithPrimaryAsync(cancellationToken).ConfigureAwait(false);
        return changed;
    }

    /// <summary>Writer: waits until every file the database has closed so far is in the object store.</summary>
    public ValueTask WaitForUploadsAsync(CancellationToken cancellationToken) => FileSystem.WaitForUploadsAsync(cancellationToken);

    /// <summary>Closes the database, then waits for the remaining uploads and deletes.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        try
        {
            await Database.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            await FileSystem.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>A copy of <paramref name="options"/> that runs on <paramref name="fs"/> with the cloud's constraints applied.</summary>
    internal static DbOptions PrepareOptions(CloudFileSystem fs, DbOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.DbPaths.Count > 0)
        {
            throw new RocksDbException(StatusCode.InvalidArgument, "DbOptions.DbPaths is not supported for cloud databases: every table file lives in the database directory");
        }
        DbOptions c = options.Clone();
        c.FileSystem = fs;
        ulong maxManifest = fs.MaxManifestFileSize;
        if (c.MaxManifestFileSize > maxManifest) c.MaxManifestFileSize = maxManifest;
        return c;
    }

    internal static IReadOnlyList<ColumnFamilyDescriptor> DefaultColumnFamilies(CloudFileSystem fs)
    {
        if (!fs.FileExists(Path.Combine(fs.LocalPath, "CURRENT")))
        {
            return [new ColumnFamilyDescriptor(ColumnFamilyDescriptor.DefaultColumnFamilyName, new ColumnFamilyOptions())];
        }
        List<string> names = RocksDatabase.ListColumnFamilies(fs.LocalPath, fs);
        var result = new ColumnFamilyDescriptor[names.Count];
        for (int i = 0; i < names.Count; i++) result[i] = new ColumnFamilyDescriptor(names[i], new ColumnFamilyOptions());
        return result;
    }
}
