using System.Collections.Concurrent;
using System.Diagnostics;
using RocksDb.Managed.Db;
using RocksDb.Managed.Env;

namespace RocksDb.Managed.Cloud;

/// <summary>
/// An <see cref="IFileSystem"/> that keeps a database's SST, blob, OPTIONS, MANIFEST, CURRENT and IDENTITY files in an
/// object store while the WAL, LOCK and info LOG files stay on local disk. Similar in spirit to rocksdb-cloud's
/// CloudFileSystem (github.com/rockset/rocksdb-cloud, cloud/cloud_file_system_impl.cc), redesigned for this port.
/// </summary>
/// <remarks>
/// <para><b>Local directory.</b> The database directory on local disk is always a regular RocksDB directory: the same file
/// names, the WALs, a CURRENT and the MANIFEST it names, and a local copy of the SST/blob files that are cached
/// (<see cref="CloudStorageOptions.LocalCacheCapacityBytes"/>). Files that are not cached are read from the object store.</para>
/// <para><b>Writes.</b> SST and blob files are written to local disk and uploaded in the background as soon as the
/// database closes them, so flushes and compactions keep running while earlier outputs upload. Every MANIFEST sync first
/// waits for those uploads (an upload barrier) and then uploads the MANIFEST, so the MANIFEST in the object store never
/// names a file that is not there. CURRENT is uploaded after that, when the database switches to a new MANIFEST. A
/// failed upload fails the next MANIFEST sync, which stops the database's writes (background error), like a local I/O error.</para>
/// <para><b>Epochs and fencing.</b> A writer appends an epoch to the CLOUDMANIFEST with a conditional write and stores
/// its files under that epoch's key prefix (<see cref="CloudManifest"/>). Before uploading CURRENT and before deleting
/// objects it checks that its epoch is still the newest; once another writer has opened the database, this one is
/// fenced: every further CURRENT upload and object delete fails (<see cref="IsFenced"/>).</para>
/// <para><b>Deletes.</b> Files the database deletes are deleted locally at once and in the object store after
/// <see cref="CloudStorageOptions.FileDeletionDelay"/>. Readers never delete objects.</para>
/// <para>Thread-safe. Synchronous <see cref="IFileSystem"/> calls that need the object store block on it; the database
/// calls them on its background threads (flush, compaction, table open), not on cache-hit read paths.</para>
/// </remarks>
public sealed class CloudFileSystem : IFileSystem, IAsyncDisposable
{
    private readonly CloudStorageOptions _options;
    private readonly IObjectStore _store;
    private readonly IFileSystem _local;
    private readonly string _prefix;
    private readonly string _dbDir;
    private readonly CloudOpenMode _mode;
    private readonly Lock _lock = new();
    private readonly Dictionary<string, CloudObject> _index = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Task> _pendingUploads = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Exception> _failedUploads = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> _uploadedMetadataSize = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, Lazy<Task>> _downloads = new(StringComparer.Ordinal);
    private readonly HashSet<Task> _pendingDeletes = new();
    // Waiting deletes (object key -> OpenClock timestamp the file counts as obsolete since; earlier than the schedule time
    // for a delete inherited from the previous writer). Persisted as PENDING-DELETES of this epoch for the next writer.
    private readonly Dictionary<string, long> _pendingDeleteSince = new(StringComparer.Ordinal);
    private Dictionary<string, long>? _inheritedDeleteSince;
    private bool _pendingDeletesDirty;
    private Task? _pendingDeletesWriter;
    private readonly SemaphoreSlim _uploadSlots;
    private readonly SemaphoreSlim _metadataGate = new(1, 1);
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly LocalFileCache? _cache;
    private CloudManifest _manifest = null!;
    private string _manifestVersion = "";
    private ulong _epoch;
    private bool _fenced;
    private bool _olderCurrentsDeleted;
    private long _lastFenceCheckTicks;
    private int _disposed;

    private readonly record struct CloudObject(string Key, long Size);

    private CloudFileSystem(string localDbPath, CloudStorageOptions options, CloudOpenMode mode, IFileSystem local)
    {
        _options = options;
        _store = options.Store;
        _local = local;
        _prefix = options.Prefix;
        _mode = mode;
        _dbDir = NormalizeDirectory(localDbPath);
        _uploadSlots = new SemaphoreSlim(options.MaxConcurrentUploads, options.MaxConcurrentUploads);
        if (options.LocalCacheCapacityBytes != CloudStorageOptions.UnlimitedCache)
        {
            _cache = new LocalFileCache(options.LocalCacheCapacityBytes, DeleteLocalCopy);
        }
    }

    /// <summary>
    /// Connects to the cloud database at <see cref="CloudStorageOptions.Prefix"/> for the local directory
    /// <paramref name="localDbPath"/> (created if missing) and prepares the local directory: CURRENT and the MANIFEST
    /// it names are fetched from the object store, which is always the source of truth for them. A writer also opens a
    /// new epoch (creating the cloud database if there is none yet). Then open the database on the returned file system
    /// (<see cref="DbOptions.FileSystem"/>) with the same path; <see cref="CloudDatabase"/> does both.
    /// </summary>
    /// <exception cref="RocksDbException">InvalidArgument when the local directory holds a different or a non-cloud
    /// database; Busy when another writer opened the database at the same time; NotFound when a reader finds no cloud
    /// database.</exception>
    public static ValueTask<CloudFileSystem> OpenAsync(string localDbPath, CloudStorageOptions options, CloudOpenMode mode,
        CancellationToken cancellationToken) =>
        OpenAsync(localDbPath, options, mode, LocalFileSystem.Instance, cancellationToken);

    /// <summary>
    /// <see cref="OpenAsync(string, CloudStorageOptions, CloudOpenMode, CancellationToken)"/> with the local file system to
    /// use for local files. It must address the same files as <see cref="System.IO.File"/> (for example
    /// <see cref="LocalFileSystem"/>, or a wrapper of it that injects faults or counts I/O): uploads and downloads go
    /// through the object store SDKs, which read and write local paths directly.
    /// </summary>
    public static async ValueTask<CloudFileSystem> OpenAsync(string localDbPath, CloudStorageOptions options, CloudOpenMode mode,
        IFileSystem localFileSystem, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(localDbPath);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(localFileSystem);
        options.Validate();
        var fs = new CloudFileSystem(localDbPath, options, mode, localFileSystem);
        try
        {
            await fs.InitializeAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await fs.DisposeAsync().ConfigureAwait(false);
            throw;
        }
        return fs;
    }

    // ---- public state ----------------------------------------------------------------------------------------------

    /// <summary>The local database directory (full path).</summary>
    public string LocalPath => _dbDir;

    /// <summary>The object store.</summary>
    public IObjectStore Store => _store;

    /// <summary>The key prefix of the database in the store.</summary>
    public string Prefix => _prefix;

    /// <summary>Writer or reader.</summary>
    public CloudOpenMode Mode => _mode;

    /// <summary>The CLOUDMANIFEST as last read or written.</summary>
    public CloudManifest CloudManifest
    {
        get
        {
            lock (_lock) return _manifest;
        }
    }

    /// <summary>The writer epoch this file system writes under (for a reader: the epoch whose CURRENT it follows).</summary>
    public ulong Epoch => Volatile.Read(ref _epoch);

    /// <summary>True once a newer writer has opened the database: this writer can no longer change it.</summary>
    public bool IsFenced => Volatile.Read(ref _fenced);

    internal ulong MaxManifestFileSize => _options.MaxManifestFileSize;

    internal CloudStorageOptions Options => _options;

    /// <summary>Transfer counters.</summary>
    public CloudFileSystemStatistics Statistics { get; } = new();

    /// <summary>Bytes of cloud files currently held on local disk (tracked only with a bounded local cache, else -1).</summary>
    public long LocalCacheBytes => _cache?.TotalBytes ?? -1;

    // ---- initialization / refresh ------------------------------------------------------------------------------------

    private async ValueTask InitializeAsync(CancellationToken ct)
    {
        _local.CreateDirectoryIfMissing(_dbDir);
        // Everything a writer bases its epoch on is read after this moment; see the deadline check before the commit.
        TimeProvider clock = _options.OpenClock;
        long started = clock.GetTimestamp();
        (byte[] Data, string Version)? cm = await _store.GetAsync(CloudFileNames.CloudManifestKey(_prefix), ct).ConfigureAwait(false);
        if (_mode == CloudOpenMode.Reader)
        {
            if (cm is null) throw new RocksDbException(StatusCode.NotFound, "no cloud database at " + Describe(""));
            SetManifest(CloudManifest.Decode(cm.Value.Data), cm.Value.Version);
            CloudCurrent? found = await FindCurrentAsync(_manifest, ct).ConfigureAwait(false);
            if (found is null) throw new RocksDbException(StatusCode.NotFound, "the cloud database at " + Describe("") + " has no CURRENT yet");
            await CheckIdentityAsync(ct).ConfigureAwait(false);
            _epoch = found.Value.Epoch;
            await InstallCurrentAsync(found.Value, appendOnly: true, ct).ConfigureAwait(false);
            await LoadIndexAsync(deleteOrphans: false, ct).ConfigureAwait(false);
            ScanLocalCache();
            return;
        }

        bool localHasDb = _local.FileExists(LocalPath1(CloudFileNames.CurrentName));
        if (cm is null)
        {
            // A new cloud database. Refuse a prefix that holds objects (an interrupted migration or someone else's data).
            await foreach (ObjectMetadata o in _store.ListAsync(_prefix, ct).ConfigureAwait(false))
            {
                if (o.Key.StartsWith(CloudFileNames.ClusterPrefix(_prefix), StringComparison.Ordinal)) continue;
                throw new RocksDbException(StatusCode.InvalidArgument,
                    "the cloud prefix " + Describe("") + " is not empty but holds no CLOUDMANIFEST (first object: " + o.Key +
                    "); an interrupted migration can be retried, other data must be removed first");
            }
            if (localHasDb)
            {
                throw new RocksDbException(StatusCode.InvalidArgument,
                    "the local directory " + _dbDir + " holds a database that is not in the cloud; migrate it with CloudMigration.MigrateToCloudAsync");
            }
            var created = new CloudManifest("", [new CloudEpoch(1, 0, _options.WriterId, DateTimeOffset.UtcNow) { BaseManifest = "" }]);
            string version;
            if (_options.BeforeWriterCommit is { } createCheck) await createCheck(ct).ConfigureAwait(false);
            try
            {
                version = await PutVerifiedAsync(CloudFileNames.CloudManifestKey(_prefix), created.Encode(), WriteCondition.IfNotExists, ct)
                    .ConfigureAwait(false);
            }
            catch (ObjectStoreException e) when (e.Kind == ObjectStoreErrorKind.PreconditionFailed)
            {
                throw new RocksDbException(StatusCode.Busy, "another writer created the cloud database " + Describe("") + " concurrently");
            }
            SetManifest(created, version);
            _epoch = 1;
            return;
        }

        CloudManifest next;
        string nextVersion;
        int removed;
        for (int attempt = 1; ; attempt++)
        {
            if (attempt > 1)
            {
                started = clock.GetTimestamp();
                cm = await _store.GetAsync(CloudFileNames.CloudManifestKey(_prefix), ct).ConfigureAwait(false);
                if (cm is null) throw RocksDbException.Corruption("the CLOUDMANIFEST of " + Describe("") + " disappeared while opening");
            }
            CloudManifest existing = CloudManifest.Decode(cm.Value.Data);
            SetManifest(existing, cm.Value.Version);
            CloudCurrent? cur = await FindCurrentAsync(existing, ct).ConfigureAwait(false);
            ulong firstFileNumber = existing.Current.FirstFileNumber;
            ulong baseEpoch = 0;
            string baseManifest = "";
            long baseManifestSize = 0;
            List<ulong> live = [];
            if (cur is null)
            {
                // Created, but the first writer died before its first CURRENT upload: the database is still empty.
                if (localHasDb)
                {
                    throw new RocksDbException(StatusCode.InvalidArgument,
                        "the local directory " + _dbDir + " holds a database but the cloud database " + Describe("") + " has no CURRENT");
                }
            }
            else
            {
                await CheckIdentityAsync(ct).ConfigureAwait(false);
                // Before the base MANIFEST: every file the record names was then already obsolete in the base's state.
                _inheritedDeleteSince = await ReadPendingDeletesAsync(cur.Value.Epoch, clock, ct).ConfigureAwait(false);
                long installed = await InstallCurrentAsync(cur.Value, appendOnly: false, ct).ConfigureAwait(false);
                RemoveStaleLocalManifests(cur.Value.ManifestName);
                RecoveredVersionState state = ManifestReader.RecoverFromDirectory(_local, _dbDir, null, out _);
                CloudFileNames.Classify(cur.Value.ManifestName, out ulong manifestNumber);
                firstFileNumber = Math.Max(firstFileNumber, Math.Max(state.NextFileNumber, manifestNumber + 1));
                baseEpoch = cur.Value.Epoch;
                baseManifest = cur.Value.ManifestName;
                baseManifestSize = installed;
                live = LiveFileNumbers(state, manifestNumber);
            }

            // A superseded writer deletes a file only FileDeletionDelay after the file became obsolete, and only if its fence
            // check (made after that delay) still sees its own epoch. A file it can delete became obsolete after `started`,
            // or our base would not name it, so committing before `started` + delay fences it off first. Half the delay is
            // the budget; the rest is margin for the commit request. An open that took longer starts over with fresh reads.
            TimeSpan budget = _options.FileDeletionDelay / 2;
            if (_options.FileDeletionDelay >= CloudStorageOptions.MinDeletionDelayForOpenDeadline && clock.GetElapsedTime(started) > budget)
            {
                Statistics.AddWriterOpenRestart();
                if (attempt >= MaxWriterOpenAttempts)
                {
                    throw new RocksDbException(StatusCode.TimedOut,
                        "opening the cloud database " + Describe("") + " as the writer took longer than " + budget.TotalSeconds +
                        " s (half of FileDeletionDelay) " + attempt + " times in a row; the object store is too slow");
                }
                continue;
            }

            // Epochs that created none of the base state's files are dropped, so that the CLOUDMANIFEST stays as small as the
            // set of epochs the database still has files from rather than growing with every writer open. Their leftover
            // objects (files that were already obsolete) become orphans.
            next = existing.WithNewEpoch(firstFileNumber, _options.WriterId, DateTimeOffset.UtcNow, baseEpoch, baseManifest, baseManifestSize)
                .WithoutEpochsOwningNoneOf(live);
            removed = existing.Epochs.Length + 1 - next.Epochs.Length;
            // Last, after every read the epoch is based on: the commit below is conditional on the version read before it.
            if (_options.BeforeWriterCommit is { } check) await check(ct).ConfigureAwait(false);
            try
            {
                nextVersion = await PutVerifiedAsync(CloudFileNames.CloudManifestKey(_prefix), next.Encode(),
                    WriteCondition.IfVersionMatches(cm.Value.Version), ct).ConfigureAwait(false);
            }
            catch (ObjectStoreException e) when (e.Kind == ObjectStoreErrorKind.PreconditionFailed)
            {
                throw new RocksDbException(StatusCode.Busy, "another writer opened the cloud database " + Describe("") + " concurrently");
            }
            break;
        }
        SetManifest(next, nextVersion);
        _epoch = next.Current.Epoch;
        Statistics.AddEpochsRemoved(removed);
        await LoadIndexAsync(_options.DeleteOrphansOnOpen, ct).ConfigureAwait(false);
        ScanLocalCache();
    }

    /// <summary>
    /// Reader: fetches the newest CURRENT and appends what the MANIFEST gained since the last refresh, so that a read-only
    /// or secondary instance on this file system sees the writer's latest flushed state (follow it with
    /// <see cref="RocksDatabase.TryCatchUpWithPrimaryAsync"/>). Returns true when anything changed.
    /// </summary>
    public async ValueTask<bool> RefreshAsync(CancellationToken cancellationToken)
    {
        if (_mode != CloudOpenMode.Reader) throw new InvalidOperationException("RefreshAsync is for readers; a writer's view is always current");
        (byte[] Data, string Version)? cm = await _store.GetAsync(CloudFileNames.CloudManifestKey(_prefix), cancellationToken).ConfigureAwait(false);
        if (cm is null) throw new RocksDbException(StatusCode.NotFound, "the cloud database at " + Describe("") + " was deleted");
        bool changed = false;
        if (cm.Value.Version != _manifestVersion)
        {
            // Merged: the state this reader has open may still name files of epochs the writer has since dropped.
            SetManifest(CloudManifest.MergedWith(CloudManifest.Decode(cm.Value.Data)), cm.Value.Version);
            changed = true;
        }
        CloudCurrent? found = await FindCurrentAsync(CloudManifest, cancellationToken).ConfigureAwait(false);
        if (found is null) return changed;
        Volatile.Write(ref _epoch, found.Value.Epoch);
        long before = Statistics.MetadataBytesDownloaded;
        await InstallCurrentAsync(found.Value, appendOnly: true, cancellationToken).ConfigureAwait(false);
        return changed || Statistics.MetadataBytesDownloaded != before;
    }

    private void SetManifest(CloudManifest manifest, string version)
    {
        lock (_lock)
        {
            _manifest = manifest;
            _manifestVersion = version;
        }
    }

    /// <summary>The database state to open: a MANIFEST, the epoch whose prefix holds it, and how much of it counts.</summary>
    /// <param name="Epoch">Epoch whose key prefix holds the MANIFEST.</param>
    /// <param name="ManifestName">The MANIFEST file name.</param>
    /// <param name="MaxSize">Bytes of it that belong to the state (-1: all of it).</param>
    private readonly record struct CloudCurrent(ulong Epoch, string ManifestName, long MaxSize);

    /// <summary>
    /// The current database state. The newest epoch's own CURRENT when it has uploaded one; otherwise the MANIFEST that epoch
    /// recovered from, cut to the size it read (<see cref="CloudEpoch.BaseManifest"/>). A CURRENT that an older, fenced writer
    /// uploaded after the newest epoch's writer looked is a lineage that lost: it is never used. Epochs recorded by older
    /// versions (no base) fall back to the newest epoch that has a CURRENT.
    /// </summary>
    private async ValueTask<CloudCurrent?> FindCurrentAsync(CloudManifest manifest, CancellationToken ct)
    {
        CloudEpoch latest = manifest.Current;
        (byte[] Data, string Version)? own = await _store.GetAsync(CloudFileNames.CurrentKey(_prefix, latest.Epoch), ct).ConfigureAwait(false);
        if (own is not null) return new CloudCurrent(latest.Epoch, ParseCurrent(own.Value.Data), -1);
        if (latest.BaseManifest is { } baseManifest)
        {
            return baseManifest.Length == 0 ? null : new CloudCurrent(latest.BaseEpoch, baseManifest, latest.BaseManifestSize);
        }
        ReadOnlySpan<CloudEpoch> epochs = manifest.Epochs;
        ulong[] numbers = new ulong[epochs.Length - 1];
        for (int i = 0; i < numbers.Length; i++) numbers[i] = epochs[i].Epoch;
        for (int i = numbers.Length - 1; i >= 0; i--)
        {
            (byte[] Data, string Version)? c = await _store.GetAsync(CloudFileNames.CurrentKey(_prefix, numbers[i]), ct).ConfigureAwait(false);
            if (c is null) continue;
            string name = ParseCurrent(c.Value.Data);
            CloudFileNames.Classify(name, out ulong number);
            return new CloudCurrent(manifest.EpochOf(number), name, -1);
        }
        return null;
    }

    private static string ParseCurrent(byte[] current)
    {
        if (current.Length < 2 || current[^1] != (byte)'\n') throw RocksDbException.Corruption("cloud CURRENT does not end with newline");
        string manifestName = System.Text.Encoding.UTF8.GetString(current, 0, current.Length - 1);
        if (CloudFileNames.Classify(manifestName, out _) != CloudFileKind.Manifest)
        {
            throw RocksDbException.Corruption("cloud CURRENT names no MANIFEST: " + manifestName);
        }
        return manifestName;
    }

    /// <summary>A database id in the cloud must match the local one (the local WALs would otherwise be replayed into it).</summary>
    private async ValueTask CheckIdentityAsync(CancellationToken ct)
    {
        (byte[] Data, string Version)? cloudId = await _store.GetAsync(CloudFileNames.IdentityKey(_prefix), ct).ConfigureAwait(false);
        string localPath = LocalPath1(CloudFileNames.IdentityName);
        if (cloudId is null)
        {
            return;
        }
        if (File.Exists(localPath))
        {
            byte[] local = await File.ReadAllBytesAsync(localPath, ct).ConfigureAwait(false);
            if (!TrimNewline(local).SequenceEqual(TrimNewline(cloudId.Value.Data)))
            {
                throw new RocksDbException(StatusCode.InvalidArgument,
                    "the local directory " + _dbDir + " belongs to a different database than " + Describe("") + " (IDENTITY differs)");
            }
            return;
        }
        await WriteLocalAtomicallyAsync(CloudFileNames.IdentityName, cloudId.Value.Data, ct).ConfigureAwait(false);

        static ReadOnlySpan<byte> TrimNewline(byte[] b) => b.Length > 0 && b[^1] == (byte)'\n' ? b.AsSpan(0, b.Length - 1) : b;
    }

    /// <summary>
    /// Makes the local CURRENT and the MANIFEST it names equal to the cloud's. With <paramref name="appendOnly"/> an
    /// existing local MANIFEST of the same name is extended in place (a secondary instance may be tailing it); otherwise
    /// it is replaced. Returns the MANIFEST's size.
    /// </summary>
    private async ValueTask<long> InstallCurrentAsync(CloudCurrent state, bool appendOnly, CancellationToken ct)
    {
        string manifestName = state.ManifestName;
        byte[] current = System.Text.Encoding.UTF8.GetBytes(manifestName + "\n");
        string key = CloudFileNames.FileKey(_prefix, state.Epoch, manifestName);
        ObjectMetadata? meta = await _store.GetMetadataAsync(key, ct).ConfigureAwait(false);
        if (meta is null) throw RocksDbException.Corruption("cloud CURRENT names a missing MANIFEST: " + key);
        long size = meta.Value.Size;
        if (state.MaxSize >= 0)
        {
            if (size < state.MaxSize) throw RocksDbException.Corruption("the MANIFEST " + key + " is shorter than the epoch recorded (" + size + " < " + state.MaxSize + ")");
            size = state.MaxSize;
        }
        string localManifest = LocalPath1(manifestName);
        long localSize = File.Exists(localManifest) ? new FileInfo(localManifest).Length : -1;
        if (appendOnly && localSize >= 0 && localSize <= size)
        {
            if (localSize < size)
            {
                byte[] delta = new byte[size - localSize];
                int n = await ReadFullyAsync(key, localSize, delta, ct).ConfigureAwait(false);
                await using (var f = new FileStream(localManifest, FileMode.Append, FileAccess.Write, FileShare.ReadWrite | FileShare.Delete))
                {
                    await f.WriteAsync(delta.AsMemory(0, n), ct).ConfigureAwait(false);
                }
                Statistics.AddMetadataDownload(n);
            }
        }
        else if (localSize != size || !appendOnly)
        {
            string tmp = localManifest + ".cloudtmp";
            long n = await _store.DownloadFileAsync(key, tmp, ct).ConfigureAwait(false);
            if (n > size)
            {
                await using var f = new FileStream(tmp, FileMode.Open, FileAccess.Write, FileShare.None);
                f.SetLength(size); // records a fenced writer appended after this state was recorded
            }
            File.Move(tmp, localManifest, overwrite: true);
            Statistics.AddMetadataDownload(n);
        }
        lock (_lock) _index[manifestName] = new CloudObject(key, size);

        string localCurrent = LocalPath1(CloudFileNames.CurrentName);
        if (!File.Exists(localCurrent) || !(await File.ReadAllBytesAsync(localCurrent, ct).ConfigureAwait(false)).AsSpan().SequenceEqual(current))
        {
            await WriteLocalAtomicallyAsync(CloudFileNames.CurrentName, current, ct).ConfigureAwait(false);
            Statistics.AddMetadataDownload(current.Length);
        }
        return size;
    }

    private void RemoveStaleLocalManifests(string keep)
    {
        foreach (string child in _local.GetChildren(_dbDir))
        {
            if (child != keep && CloudFileNames.Classify(child, out _) == CloudFileKind.Manifest) _local.DeleteFile(LocalPath1(child));
        }
    }

    private async ValueTask WriteLocalAtomicallyAsync(string name, byte[] data, CancellationToken ct)
    {
        string path = LocalPath1(name);
        string tmp = path + ".cloudtmp";
        await using (var f = new FileStream(tmp, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            await f.WriteAsync(data, ct).ConfigureAwait(false);
            f.Flush(flushToDisk: true);
        }
        File.Move(tmp, path, overwrite: true);
    }

    /// <summary>Lists the store once; with <paramref name="deleteOrphans"/> schedules objects no epoch maps to for deletion.</summary>
    private async ValueTask LoadIndexAsync(bool deleteOrphans, CancellationToken ct)
    {
        CloudManifest map = CloudManifest;
        var orphans = new List<string>();
        await foreach (ObjectMetadata o in _store.ListAsync(_prefix, ct).ConfigureAwait(false))
        {
            if (!CloudFileNames.TryParseKey(_prefix, o.Key, out ulong epoch, out string name)) continue;
            CloudFileKind kind = CloudFileNames.Classify(name, out ulong number);
            if (kind is CloudFileKind.Immutable or CloudFileKind.Manifest)
            {
                if (map.EpochOf(number) == epoch)
                {
                    // TryAdd: the installed MANIFEST is already indexed at the size that belongs to the state.
                    lock (_lock) _index.TryAdd(name, new CloudObject(o.Key, o.Size));
                }
                else
                {
                    orphans.Add(o.Key);
                }
            }
            else if (kind == CloudFileKind.Local || (kind == CloudFileKind.Current && epoch < map.Current.Epoch))
            {
                // Older epochs' CURRENTs are never read again: an open uses the newest epoch's own CURRENT or its base MANIFEST.
                // This also covers epochs dropped from the CLOUDMANIFEST, which the delete of older CURRENTs no longer lists.
                orphans.Add(o.Key);
            }
        }
        if (deleteOrphans && _mode == CloudOpenMode.Writer)
        {
            foreach (string key in orphans) ScheduleCloudDelete(key);
        }
    }

    /// <summary>The files a recovered state still needs from the store: its tables and blob files, the MANIFEST and OPTIONS.</summary>
    private static List<ulong> LiveFileNumbers(RecoveredVersionState state, ulong manifestNumber)
    {
        var live = new List<ulong> { manifestNumber };
        if (state.CommittedOptionsFileNumber is ulong options) live.Add(options);
        foreach (ColumnFamilyVersion cf in state.ColumnFamilies.Values)
        {
            foreach (IReadOnlyList<FileMetaData> level in cf.Levels)
            {
                foreach (FileMetaData f in level) live.Add(f.FileNumber);
            }
            foreach (ulong blob in cf.BlobFiles.Keys) live.Add(blob);
        }
        return live;
    }

    private void ScanLocalCache()
    {
        if (_cache is null) return;
        foreach (string child in _local.GetChildren(_dbDir))
        {
            if (CloudFileNames.Classify(child, out _) != CloudFileKind.Immutable) continue;
            bool uploaded;
            lock (_lock) uploaded = _index.ContainsKey(child);
            string path = LocalPath1(child);
            if (!uploaded)
            {
                // Not in the cloud: a leftover of a crash before its upload; the database deletes it as obsolete.
                _cache.AddWritten(child, new FileInfo(path).Length);
                continue;
            }
            _cache.AddWritten(child, new FileInfo(path).Length);
            _cache.MarkUploaded(child);
        }
    }

    // ---- path helpers --------------------------------------------------------------------------------------------------

    private static string NormalizeDirectory(string path) => Path.TrimEndingDirectorySeparator(Path.GetFullPath(path));

    private string LocalPath1(string name) => Path.Combine(_dbDir, name);

    private string Describe(string key) => _store.Description + "/" + _prefix + key;

    /// <summary>True when <paramref name="path"/> is a file directly in the database directory; returns its name and kind.</summary>
    private bool TryGetCloudFile(string path, out string name, out CloudFileKind kind, out ulong number)
    {
        name = "";
        kind = CloudFileKind.Local;
        number = 0;
        string full = Path.GetFullPath(path);
        string? dir = Path.GetDirectoryName(full);
        if (dir is null || !string.Equals(Path.TrimEndingDirectorySeparator(dir), _dbDir, StringComparison.Ordinal)) return false;
        name = Path.GetFileName(full);
        kind = CloudFileNames.Classify(name, out number);
        return kind != CloudFileKind.Local;
    }

    private bool TryResolve(string name, ulong number, out CloudObject obj)
    {
        lock (_lock)
        {
            if (_index.TryGetValue(name, out obj)) return true;
        }
        CloudManifest map = CloudManifest;
        string key = CloudFileNames.FileKey(_prefix, map.EpochOf(number), name);
        ObjectMetadata? meta = Wait(_store.GetMetadataAsync(key, _disposeCts.Token));
        if (meta is null)
        {
            obj = default;
            return false;
        }
        obj = new CloudObject(key, meta.Value.Size);
        lock (_lock) _index[name] = obj;
        return true;
    }

    private static T Wait<T>(ValueTask<T> task) => task.IsCompletedSuccessfully ? task.Result : task.AsTask().GetAwaiter().GetResult();

    private static void Wait(ValueTask task)
    {
        if (task.IsCompletedSuccessfully) return;
        task.AsTask().GetAwaiter().GetResult();
    }

    // ---- uploads -------------------------------------------------------------------------------------------------------

    internal void OnImmutableClosed(string name, string path)
    {
        if (_mode != CloudOpenMode.Writer) return;
        long size = new FileInfo(path).Length;
        _cache?.AddWritten(name, size);
        StartUpload(name, path);
    }

    private Task StartUpload(string name, string path)
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            if (_pendingUploads.TryGetValue(name, out Task? running) && !running.IsCompleted) return running;
            Task t = Task.Run(() => UploadImmutableAsync(name, path));
            _pendingUploads[name] = t;
            return t;
        }
    }

    /// <summary>Never throws: a failure is recorded and reported by the next upload barrier, which retries it once.</summary>
    private async Task UploadImmutableAsync(string name, string path)
    {
        await _uploadSlots.WaitAsync().ConfigureAwait(false);
        try
        {
            await UploadImmutableCoreAsync(name, path, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            lock (_lock) _failedUploads[name] = e;
        }
        finally
        {
            _uploadSlots.Release();
        }
    }

    private async ValueTask UploadImmutableCoreAsync(string name, string path, CancellationToken ct)
    {
        string key = CloudFileNames.FileKey(_prefix, Epoch, name);
        long size = new FileInfo(path).Length;
        long start = Stopwatch.GetTimestamp();
        string version = await _store.UploadFileAsync(key, path, ct).ConfigureAwait(false);
        if (!await StoredSizeMatchesAsync(key, version, size, ct).ConfigureAwait(false))
        {
            // The store kept part of the file (it broke write atomicity): upload it again, once.
            version = await _store.UploadFileAsync(key, path, ct).ConfigureAwait(false);
            if (!await StoredSizeMatchesAsync(key, version, size, ct).ConfigureAwait(false))
            {
                throw RocksDbException.IOError("the object store kept a truncated copy of " + key + " twice");
            }
        }
        Statistics.AddUpload(size, Stopwatch.GetElapsedTime(start));
        lock (_lock)
        {
            _index[name] = new CloudObject(key, size);
            _failedUploads.Remove(name);
        }
        _cache?.MarkUploaded(name);
    }

    /// <summary>
    /// Waits until every SST/blob/OPTIONS file closed so far is in the object store, retrying a failed upload once.
    /// Throws IOError when one cannot be uploaded.
    /// </summary>
    public async ValueTask WaitForUploadsAsync(CancellationToken cancellationToken)
    {
        Task[] pending;
        lock (_lock)
        {
            pending = new Task[_pendingUploads.Count];
            _pendingUploads.Values.CopyTo(pending, 0);
        }
        if (pending.Length > 0) await Task.WhenAll(pending).WaitAsync(cancellationToken).ConfigureAwait(false);
        KeyValuePair<string, Exception>[] failed;
        lock (_lock)
        {
            foreach (Task t in pending)
            {
                // Drop finished entries (a newer upload of the same name may have replaced the entry).
                string? doneName = null;
                foreach (KeyValuePair<string, Task> kv in _pendingUploads)
                {
                    if (ReferenceEquals(kv.Value, t)) { doneName = kv.Key; break; }
                }
                if (doneName is not null) _pendingUploads.Remove(doneName);
            }
            failed = [.. _failedUploads];
        }
        foreach (KeyValuePair<string, Exception> f in failed)
        {
            string path = LocalPath1(f.Key);
            if (!File.Exists(path))
            {
                lock (_lock) _failedUploads.Remove(f.Key);
                continue;
            }
            try
            {
                await UploadImmutableCoreAsync(f.Key, path, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                throw RocksDbException.IOError("upload of " + f.Key + " to " + Describe("") + " failed", e);
            }
        }
    }

    /// <summary>Uploads MANIFEST / CURRENT / IDENTITY after the upload barrier (see the class remarks).</summary>
    internal async ValueTask UploadMetadataAsync(string name, CloudFileKind kind, CancellationToken ct)
    {
        if (_mode != CloudOpenMode.Writer) return;
        await _metadataGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (kind == CloudFileKind.Current)
            {
                // The MANIFEST that CURRENT names must be in the store (at its current size) first.
                byte[] current = await File.ReadAllBytesAsync(LocalPath1(name), ct).ConfigureAwait(false);
                if (current.Length > 1 && current[^1] == (byte)'\n')
                {
                    string manifest = System.Text.Encoding.UTF8.GetString(current, 0, current.Length - 1);
                    if (CloudFileNames.Classify(manifest, out _) == CloudFileKind.Manifest && File.Exists(LocalPath1(manifest)))
                    {
                        await UploadMetadataCoreAsync(manifest, CloudFileKind.Manifest, ct).ConfigureAwait(false);
                    }
                }
            }
            await UploadMetadataCoreAsync(name, kind, ct).ConfigureAwait(false);
        }
        finally
        {
            _metadataGate.Release();
        }
    }

    private async ValueTask UploadMetadataCoreAsync(string name, CloudFileKind kind, CancellationToken ct)
    {
        string path = LocalPath1(name);
        long size = new FileInfo(path).Length;
        lock (_lock)
        {
            if (kind == CloudFileKind.Manifest && _uploadedMetadataSize.TryGetValue(name, out long done) && done == size) return;
        }
        await WaitForUploadsAsync(ct).ConfigureAwait(false);
        // A fenced writer must notice before it reports a flush or compaction as durable: its uploads would land in an
        // epoch nobody reads any more. One metadata request per MANIFEST sync (never per user write).
        if (kind != CloudFileKind.Identity) await VerifyNotFencedAsync(force: true, ct).ConfigureAwait(false);
        byte[] data = await File.ReadAllBytesAsync(path, ct).ConfigureAwait(false);
        string key = kind switch
        {
            CloudFileKind.Current => CloudFileNames.CurrentKey(_prefix, Epoch),
            CloudFileKind.Identity => CloudFileNames.IdentityKey(_prefix),
            _ => CloudFileNames.FileKey(_prefix, Epoch, name),
        };
        long start = Stopwatch.GetTimestamp();
        try
        {
            await PutVerifiedAsync(key, data, WriteCondition.None, ct).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OperationCanceledException and not RocksDbException)
        {
            throw RocksDbException.IOError("upload of " + name + " to " + Describe("") + " failed", e);
        }
        Statistics.AddMetadataUpload(data.Length, Stopwatch.GetElapsedTime(start));
        lock (_lock)
        {
            _uploadedMetadataSize[name] = data.Length;
            if (kind == CloudFileKind.Manifest) _index[name] = new CloudObject(key, data.Length);
        }
        if (kind == CloudFileKind.Current && !_olderCurrentsDeleted)
        {
            _olderCurrentsDeleted = true;
            CloudManifest map = CloudManifest;
            foreach (CloudEpoch e in map.Epochs)
            {
                if (e.Epoch < Epoch) ScheduleCloudDelete(CloudFileNames.CurrentKey(_prefix, e.Epoch));
            }
        }
    }

    /// <summary>
    /// False when the object at <paramref name="key"/> is still the version this writer created but holds a different number
    /// of bytes than were sent. Object stores write objects atomically, but emulators (and proxies) have been seen to commit a
    /// partial body when an upload is cut; the database's own files must never point at such an object.
    /// </summary>
    private async ValueTask<bool> StoredSizeMatchesAsync(string key, string version, long size, CancellationToken ct)
    {
        ObjectMetadata? meta = await _store.GetMetadataAsync(key, ct).ConfigureAwait(false);
        return meta is not { } m || m.Version != version || m.Size == size;
    }

    /// <summary>
    /// A put followed by <see cref="StoredSizeMatchesAsync"/>; a truncated copy is replaced (compare-and-swap on its version,
    /// so only the broken object this writer created is ever overwritten).
    /// </summary>
    private async ValueTask<string> PutVerifiedAsync(string key, byte[] data, WriteCondition condition, CancellationToken ct)
    {
        string version = await _store.PutAsync(key, data, condition, ct).ConfigureAwait(false);
        for (int attempt = 0; !await StoredSizeMatchesAsync(key, version, data.Length, ct).ConfigureAwait(false); attempt++)
        {
            if (attempt == 2) throw RocksDbException.IOError("the object store kept a truncated copy of " + key + " three times");
            version = await _store.PutAsync(key, data, WriteCondition.IfVersionMatches(version), ct).ConfigureAwait(false);
        }
        return version;
    }

    private RocksDbException FencedException() =>
        RocksDbException.IOError("fenced: a newer writer opened the cloud database " + Describe("") + " (this writer's epoch is " + Epoch + ")");

    /// <summary>Checks that the CLOUDMANIFEST is still the one this writer wrote; a different version means fenced.</summary>
    private async ValueTask VerifyNotFencedAsync(bool force, CancellationToken ct)
    {
        if (IsFenced) throw FencedException();
        long now = Environment.TickCount64;
        if (!force && now - Volatile.Read(ref _lastFenceCheckTicks) < 1000) return;
        ObjectMetadata? meta = await _store.GetMetadataAsync(CloudFileNames.CloudManifestKey(_prefix), ct).ConfigureAwait(false);
        string expected;
        lock (_lock) expected = _manifestVersion;
        if (meta is null || meta.Value.Version != expected)
        {
            Volatile.Write(ref _fenced, true);
            throw FencedException();
        }
        Volatile.Write(ref _lastFenceCheckTicks, now);
    }

    /// <summary>A writer open that keeps running past its deadline gives up after this many tries.</summary>
    private const int MaxWriterOpenAttempts = 3;

    // ---- deletes -------------------------------------------------------------------------------------------------------

    private void ScheduleCloudDelete(string key)
    {
        if (_mode != CloudOpenMode.Writer) return;
        TimeProvider clock = _options.OpenClock;
        lock (_lock)
        {
            if (_disposed != 0) return;
            long now = clock.GetTimestamp();
            long since = now;
            TimeSpan delay = _options.FileDeletionDelay;
            if (delay > TimeSpan.Zero && _inheritedDeleteSince is not null && _inheritedDeleteSince.TryGetValue(key, out long inherited))
            {
                // The previous writer had this delete waiting already: count the time it waited there.
                since = inherited;
                TimeSpan waited = clock.GetElapsedTime(inherited, now);
                delay = waited >= delay ? TimeSpan.Zero : delay - waited;
                Statistics.AddResumedDelete();
            }
            if (_options.FileDeletionDelay > TimeSpan.Zero)
            {
                if (_pendingDeleteSince.ContainsKey(key)) return;
                _pendingDeleteSince[key] = since;
                _pendingDeletesDirty = true;
                _pendingDeletesWriter ??= PersistPendingDeletesLoopAsync();
            }
            Task t = DeleteLaterAsync(key, delay, _disposeCts.Token);
            if (!t.IsCompleted)
            {
                _pendingDeletes.Add(t);
                _ = t.ContinueWith(static (done, state) =>
                {
                    var self = (CloudFileSystem)state!;
                    lock (self._lock) self._pendingDeletes.Remove(done);
                }, this, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            }
        }
    }

    private async Task DeleteLaterAsync(string key, TimeSpan delay, CancellationToken ct)
    {
        try
        {
            if (delay > TimeSpan.Zero) await Task.Delay(delay, ct).ConfigureAwait(false);
            else await Task.Yield();
            // A writer that was fenced must not delete anything: the new writer may still use the file.
            await VerifyNotFencedAsync(force: delay > TimeSpan.Zero, ct).ConfigureAwait(false);
            await _store.DeleteAsync(key, ct).ConfigureAwait(false);
            Statistics.AddDelete();
            ForgetPendingDelete(key);
        }
        catch (OperationCanceledException)
        {
            // Closed before the delay ran out: the next writer finds the file obsolete and deletes it again, counting the
            // time it waited here from this epoch's PENDING-DELETES.
        }
        catch (Exception)
        {
            // Fenced (the next writer decides) or the store failed (the next writer's open finds the file again).
            Statistics.AddFailedDelete();
            ForgetPendingDelete(key);
        }
    }

    private void ForgetPendingDelete(string key)
    {
        lock (_lock)
        {
            if (_pendingDeleteSince.Remove(key)) _pendingDeletesDirty = true;
        }
    }

    /// <summary>
    /// Reads the PENDING-DELETES record of <paramref name="epoch"/>: object key -> the <see cref="CloudStorageOptions.OpenClock"/>
    /// timestamp the delete has been waiting since. Ages are local elapsed times, so no clock is compared across machines:
    /// a delete the record says waited N ms has waited at least N ms when the record is read.
    /// </summary>
    private async ValueTask<Dictionary<string, long>?> ReadPendingDeletesAsync(ulong epoch, TimeProvider clock, CancellationToken ct)
    {
        if (_options.FileDeletionDelay <= TimeSpan.Zero) return null;
        (byte[] Data, string Version)? record = await _store.GetAsync(CloudFileNames.PendingDeletesKey(_prefix, epoch), ct).ConfigureAwait(false);
        if (record is null) return null;
        long readAt = clock.GetTimestamp();
        return PendingDeletesRecord.Decode(record.Value.Data, readAt, clock.TimestampFrequency);
    }

    /// <summary>
    /// Keeps this epoch's PENDING-DELETES up to date while deletes wait, so that a writer killed before its
    /// <see cref="CloudStorageOptions.FileDeletionDelay"/> ran out does not restart the wait for the next one. Without it,
    /// writers that each live shorter than the delay would never delete anything.
    /// </summary>
    private async Task PersistPendingDeletesLoopAsync()
    {
        TimeSpan period = _options.FileDeletionDelay / 10;
        if (period < PendingDeletesMinPeriod) period = PendingDeletesMinPeriod;
        if (period > PendingDeletesMaxPeriod) period = PendingDeletesMaxPeriod;
        CancellationToken ct = _disposeCts.Token;
        await Task.Yield();
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(period, ct).ConfigureAwait(false);
                await WritePendingDeletesAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Exception)
            {
                // The store is unreachable: try again next period (the record stays dirty).
            }
        }
    }

    private async ValueTask WritePendingDeletesAsync(CancellationToken ct)
    {
        byte[] data;
        lock (_lock)
        {
            if (!_pendingDeletesDirty) return;
            _pendingDeletesDirty = false;
            data = PendingDeletesRecord.Encode(_pendingDeleteSince, _options.OpenClock);
        }
        try
        {
            await _store.PutAsync(CloudFileNames.PendingDeletesKey(_prefix, _epoch), data, WriteCondition.None, ct).ConfigureAwait(false);
        }
        catch
        {
            lock (_lock) _pendingDeletesDirty = true;
            throw;
        }
    }

    private static readonly TimeSpan PendingDeletesMinPeriod = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan PendingDeletesMaxPeriod = TimeSpan.FromSeconds(30);

    // ---- local cache -------------------------------------------------------------------------------------------------

    private bool DeleteLocalCopy(string name)
    {
        try
        {
            File.Delete(LocalPath1(name));
            Statistics.AddEviction();
            return true;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }

    private IRandomAccessFile TrackOpen(string name, IRandomAccessFile file)
    {
        if (_cache is null) return file;
        _cache.Open(name, file.Length);
        return new TrackedRandomAccessFile(this, name, file);
    }

    internal void OnTrackedClosed(string name) => _cache!.Close(name);

    private void EnsureDownloaded(string name, CloudObject obj)
    {
        Lazy<Task> lazy = _downloads.GetOrAdd(name, static (n, s) => new Lazy<Task>(() => s.self.DownloadAsync(n, s.obj)), (self: this, obj));
        try
        {
            lazy.Value.GetAwaiter().GetResult();
        }
        finally
        {
            _downloads.TryRemove(new KeyValuePair<string, Lazy<Task>>(name, lazy));
        }
    }

    private async Task DownloadAsync(string name, CloudObject obj)
    {
        string path = LocalPath1(name);
        if (File.Exists(path)) return;
        string tmp = path + ".cloudtmp";
        long start = Stopwatch.GetTimestamp();
        long n = await _store.DownloadFileAsync(obj.Key, tmp, _disposeCts.Token).ConfigureAwait(false);
        if (n != obj.Size)
        {
            File.Delete(tmp);
            throw RocksDbException.Corruption("downloaded " + obj.Key + " has " + n + " bytes, expected " + obj.Size);
        }
        File.Move(tmp, path, overwrite: true);
        Statistics.AddDownload(n, Stopwatch.GetElapsedTime(start));
    }

    // ---- IFileSystem -------------------------------------------------------------------------------------------------

    /// <inheritdoc/>
    public IWritableFile CreateWritable(string path, bool truncate) => CreateWritable(path, truncate, WritableFileOptions.Default);

    /// <inheritdoc/>
    public IWritableFile CreateWritable(string path, bool truncate, WritableFileOptions options)
    {
        IWritableFile inner = _local.CreateWritable(path, truncate, options);
        if (_mode != CloudOpenMode.Writer || !TryGetCloudFile(path, out string name, out CloudFileKind kind, out _)) return inner;
        return kind == CloudFileKind.Immutable
            ? new ImmutableWritableFile(this, name, Path.GetFullPath(path), inner)
            : new MetadataWritableFile(this, name, kind, inner);
    }

    /// <inheritdoc/>
    public IWritableFile ReopenWritable(string path, WritableFileOptions options)
    {
        if (TryGetCloudFile(path, out _, out _, out _) && _mode == CloudOpenMode.Writer)
        {
            throw RocksDbException.NotSupported("reopening a cloud file for append: " + path);
        }
        return _local.ReopenWritable(path, options);
    }

    /// <inheritdoc/>
    public IWritableFile ReuseWritable(string path, string oldPath, WritableFileOptions options)
    {
        if (TryGetCloudFile(path, out _, out _, out _) && _mode == CloudOpenMode.Writer)
        {
            throw RocksDbException.NotSupported("reusing a cloud file: " + path);
        }
        return _local.ReuseWritable(path, oldPath, options);
    }

    /// <inheritdoc/>
    public IRandomAccessFile OpenRandomAccess(string path) => OpenRandomAccess(path, RandomAccessFileOptions.Default);

    /// <inheritdoc/>
    public IRandomAccessFile OpenRandomAccess(string path, RandomAccessFileOptions options)
    {
        if (!TryGetCloudFile(path, out string name, out CloudFileKind kind, out ulong number) || kind != CloudFileKind.Immutable)
        {
            return _local.OpenRandomAccess(path, options);
        }
        if (_local.FileExists(path))
        {
            try
            {
                return TrackOpen(name, _local.OpenRandomAccess(path, options));
            }
            catch (RocksDbException e) when (e.SubCode == StatusSubCode.PathNotFound && _cache is not null)
            {
                // Evicted between the check and the open: read it like any other file that is not local.
            }
        }
        if (!TryResolve(name, number, out CloudObject obj)) throw RocksDbException.PathNotFound(path + " (not local, not in " + Describe("") + ")");
        if (_cache is null)
        {
            EnsureDownloaded(name, obj);
            return _local.OpenRandomAccess(path, options);
        }
        if (_cache.TryReserveOpen(name, obj.Size))
        {
            try
            {
                EnsureDownloaded(name, obj);
                return new TrackedRandomAccessFile(this, name, _local.OpenRandomAccess(path, options));
            }
            catch
            {
                _cache.Close(name);
                _cache.Remove(name);
                throw;
            }
        }
        Statistics.AddRemoteOpen();
        return new CloudRandomAccessFile(this, obj.Key, obj.Size);
    }

    /// <inheritdoc/>
    public ISequentialFile OpenSequential(string path) => OpenSequential(path, SequentialFileOptions.Default);

    /// <inheritdoc/>
    public ISequentialFile OpenSequential(string path, SequentialFileOptions options)
    {
        if (!TryGetCloudFile(path, out string name, out CloudFileKind kind, out ulong number) || kind != CloudFileKind.Immutable ||
            _local.FileExists(path))
        {
            return _local.OpenSequential(path, options);
        }
        if (!TryResolve(name, number, out CloudObject obj)) throw RocksDbException.PathNotFound(path + " (not local, not in " + Describe("") + ")");
        return new CloudSequentialFile(new CloudRandomAccessFile(this, obj.Key, obj.Size));
    }

    /// <inheritdoc/>
    public bool FileExists(string path)
    {
        if (_local.FileExists(path)) return true;
        if (!TryGetCloudFile(path, out string name, out CloudFileKind kind, out ulong number)) return false;
        return kind is CloudFileKind.Immutable or CloudFileKind.Manifest && TryResolve(name, number, out _);
    }

    /// <inheritdoc/>
    public long GetFileSize(string path)
    {
        if (TryGetCloudFile(path, out string name, out CloudFileKind kind, out ulong number) && kind == CloudFileKind.Immutable &&
            !_local.FileExists(path))
        {
            if (TryResolve(name, number, out CloudObject obj)) return obj.Size;
            throw RocksDbException.PathNotFound(path);
        }
        return _local.GetFileSize(path);
    }

    /// <inheritdoc/>
    public void DeleteFile(string path)
    {
        if (!TryGetCloudFile(path, out string name, out CloudFileKind kind, out _))
        {
            _local.DeleteFile(path);
            return;
        }
        Task? upload;
        lock (_lock) _pendingUploads.TryGetValue(name, out upload);
        upload?.GetAwaiter().GetResult();
        _local.DeleteFile(path);
        _cache?.Remove(name);
        if (kind is CloudFileKind.Current or CloudFileKind.Identity) return;
        CloudObject obj;
        bool known;
        lock (_lock)
        {
            _failedUploads.Remove(name);
            _uploadedMetadataSize.Remove(name);
            known = _index.Remove(name, out obj);
            _pendingUploads.Remove(name);
        }
        if (known) ScheduleCloudDelete(obj.Key);
    }

    /// <inheritdoc/>
    public void RenameFile(string source, string target)
    {
        bool srcCloud = TryGetCloudFile(source, out string srcName, out CloudFileKind srcKind, out _);
        _local.RenameFile(source, target);
        if (_mode != CloudOpenMode.Writer) return;
        if (srcCloud && srcKind is CloudFileKind.Immutable or CloudFileKind.Manifest)
        {
            CloudObject old;
            bool known;
            lock (_lock) known = _index.Remove(srcName, out old);
            if (known) ScheduleCloudDelete(old.Key);
            _cache?.Remove(srcName);
        }
        PublishTarget(target);
    }

    /// <inheritdoc/>
    public void LinkFile(string source, string target)
    {
        if (TryGetCloudFile(source, out _, out CloudFileKind kind, out _) && kind == CloudFileKind.Immutable && !_local.FileExists(source))
        {
            // Not cached locally: callers (checkpoints) fall back to copying, which reads through this file system.
            throw RocksDbException.NotSupported("cannot link " + source + ": it is only in the object store");
        }
        _local.LinkFile(source, target);
        if (_mode == CloudOpenMode.Writer) PublishTarget(target);
    }

    /// <summary>A file that appeared in the database directory under a cloud name by rename or link: upload it now.</summary>
    private void PublishTarget(string target)
    {
        if (!TryGetCloudFile(target, out string name, out CloudFileKind kind, out _)) return;
        if (kind == CloudFileKind.Immutable)
        {
            string full = Path.GetFullPath(target);
            _cache?.AddWritten(name, new FileInfo(full).Length);
            StartUpload(name, full).GetAwaiter().GetResult();
            Exception? failure;
            lock (_lock) _failedUploads.TryGetValue(name, out failure);
            if (failure is not null) throw RocksDbException.IOError("upload of " + name + " to " + Describe("") + " failed", failure);
            return;
        }
        Wait(UploadMetadataAsync(name, kind, CancellationToken.None));
    }

    /// <inheritdoc/>
    public void CreateDirectoryIfMissing(string path) => _local.CreateDirectoryIfMissing(path);

    /// <inheritdoc/>
    public IEnumerable<string> GetChildren(string directory)
    {
        IEnumerable<string> local = _local.GetChildren(directory);
        if (!string.Equals(NormalizeDirectory(directory), _dbDir, StringComparison.Ordinal)) return local;
        var result = new List<string>(local);
        var seen = new HashSet<string>(result, StringComparer.Ordinal);
        lock (_lock)
        {
            foreach (string name in _index.Keys)
            {
                if (seen.Add(name)) result.Add(name);
            }
        }
        return result;
    }

    /// <inheritdoc/>
    public IDisposable LockFile(string path) => _local.LockFile(path);

    /// <inheritdoc/>
    public void SyncDirectory(string path) => _local.SyncDirectory(path);

    /// <inheritdoc/>
    public bool DirectoryExists(string path) => _local.DirectoryExists(path);

    /// <inheritdoc/>
    public void DeleteDirectory(string path) => _local.DeleteDirectory(path);

    /// <inheritdoc/>
    public void WriteAt(string path, long offset, ReadOnlySpan<byte> data)
    {
        if (TryGetCloudFile(path, out _, out _, out _)) throw RocksDbException.NotSupported("random writes to cloud file " + path);
        _local.WriteAt(path, offset, data);
    }

    /// <inheritdoc/>
    public DateTimeOffset GetFileModificationTime(string path) => _local.GetFileModificationTime(path);

    /// <inheritdoc/>
    public long GetFreeSpace(string path) => _local.GetFreeSpace(path);

    // ---- remote reads ----------------------------------------------------------------------------------------------------

    internal async ValueTask<int> ReadFullyAsync(string key, long offset, Memory<byte> destination, CancellationToken ct)
    {
        int total = 0;
        long start = Stopwatch.GetTimestamp();
        while (total < destination.Length)
        {
            int n = await _store.ReadAsync(key, offset + total, destination[total..], ct).ConfigureAwait(false);
            if (n == 0) break;
            total += n;
        }
        Statistics.AddRangeRead(total, Stopwatch.GetElapsedTime(start));
        return total;
    }

    // ---- dispose -----------------------------------------------------------------------------------------------------

    /// <summary>
    /// Waits for running uploads and immediate deletes, then stops. Close the database first. Deletes still waiting for
    /// <see cref="CloudStorageOptions.FileDeletionDelay"/> are dropped; the next writer deletes those files again.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        Task[] uploads;
        lock (_lock)
        {
            uploads = new Task[_pendingUploads.Count];
            _pendingUploads.Values.CopyTo(uploads, 0);
        }
        try
        {
            await Task.WhenAll(uploads).ConfigureAwait(false);
        }
        catch
        {
            // recorded per file
        }
        if (_options.FileDeletionDelay > TimeSpan.Zero)
        {
            // Hand the waiting deletes, with the time they waited, to the next writer.
            try
            {
                await WritePendingDeletesAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // the next writer finds those files obsolete again and waits the whole delay
            }
            await _disposeCts.CancelAsync().ConfigureAwait(false);
        }
        Task[] deletes;
        lock (_lock)
        {
            deletes = new Task[_pendingDeletes.Count];
            _pendingDeletes.CopyTo(deletes);
        }
        await Task.WhenAll(deletes).ConfigureAwait(false);
        if (!_disposeCts.IsCancellationRequested) await _disposeCts.CancelAsync().ConfigureAwait(false);
        Task? writer;
        lock (_lock) writer = _pendingDeletesWriter;
        if (writer is not null) await writer.ConfigureAwait(false);
    }
}

/// <summary>Counters of a <see cref="CloudFileSystem"/>'s traffic (thread-safe, monotonic).</summary>
public sealed class CloudFileSystemStatistics
{
    private long _uploads, _uploadBytes, _uploadTicks, _metaUploads, _metaUploadBytes, _downloads, _downloadBytes, _metaDownloadBytes;
    private long _rangeReads, _rangeReadBytes, _rangeReadTicks, _deletes, _failedDeletes, _evictions, _remoteOpens, _writerOpenRestarts, _resumedDeletes, _epochsRemoved;

    /// <summary>SST/blob/OPTIONS files uploaded.</summary>
    public long FilesUploaded => Interlocked.Read(ref _uploads);
    /// <summary>Bytes of SST/blob/OPTIONS files uploaded.</summary>
    public long BytesUploaded => Interlocked.Read(ref _uploadBytes);
    /// <summary>Total time spent in file uploads (they overlap).</summary>
    public TimeSpan UploadTime => TimeSpan.FromTicks(Interlocked.Read(ref _uploadTicks));
    /// <summary>MANIFEST/CURRENT/IDENTITY uploads.</summary>
    public long MetadataUploads => Interlocked.Read(ref _metaUploads);
    /// <summary>Bytes of MANIFEST/CURRENT/IDENTITY uploads.</summary>
    public long MetadataBytesUploaded => Interlocked.Read(ref _metaUploadBytes);
    /// <summary>Whole files downloaded into the local cache.</summary>
    public long FilesDownloaded => Interlocked.Read(ref _downloads);
    /// <summary>Bytes downloaded into the local cache.</summary>
    public long BytesDownloaded => Interlocked.Read(ref _downloadBytes);
    /// <summary>Bytes of CURRENT/MANIFEST fetched.</summary>
    public long MetadataBytesDownloaded => Interlocked.Read(ref _metaDownloadBytes);
    /// <summary>Ranged GETs of files that are not cached locally.</summary>
    public long RangeReads => Interlocked.Read(ref _rangeReads);
    /// <summary>Bytes read with ranged GETs.</summary>
    public long RangeReadBytes => Interlocked.Read(ref _rangeReadBytes);
    /// <summary>Total time spent in ranged GETs.</summary>
    public TimeSpan RangeReadTime => TimeSpan.FromTicks(Interlocked.Read(ref _rangeReadTicks));
    /// <summary>Files opened for remote (ranged) reads.</summary>
    public long RemoteOpens => Interlocked.Read(ref _remoteOpens);
    /// <summary>Objects deleted.</summary>
    public long ObjectsDeleted => Interlocked.Read(ref _deletes);
    /// <summary>Object deletes that failed (the next writer retries them as orphans/obsolete files).</summary>
    public long FailedDeletes => Interlocked.Read(ref _failedDeletes);
    /// <summary>Local copies evicted from a bounded cache.</summary>
    public long Evictions => Interlocked.Read(ref _evictions);
    /// <summary>
    /// Writer opens that started over because reading the database took more than half of
    /// <see cref="CloudStorageOptions.FileDeletionDelay"/> before the new epoch could be committed.
    /// </summary>
    public long WriterOpenRestarts => Interlocked.Read(ref _writerOpenRestarts);
    /// <summary>
    /// Deletes this writer took over from the previous writer's PENDING-DELETES, counting the time they had already waited
    /// towards <see cref="CloudStorageOptions.FileDeletionDelay"/>.
    /// </summary>
    public long ResumedDeletes => Interlocked.Read(ref _resumedDeletes);
    /// <summary>
    /// Epochs this writer's open dropped from the CLOUDMANIFEST because the database no longer has files they created.
    /// </summary>
    public long EpochsRemoved => Interlocked.Read(ref _epochsRemoved);

    internal void AddUpload(long bytes, TimeSpan t)
    {
        Interlocked.Increment(ref _uploads);
        Interlocked.Add(ref _uploadBytes, bytes);
        Interlocked.Add(ref _uploadTicks, t.Ticks);
    }

    internal void AddMetadataUpload(long bytes, TimeSpan t)
    {
        Interlocked.Increment(ref _metaUploads);
        Interlocked.Add(ref _metaUploadBytes, bytes);
        Interlocked.Add(ref _uploadTicks, t.Ticks);
    }

    internal void AddDownload(long bytes, TimeSpan t)
    {
        Interlocked.Increment(ref _downloads);
        Interlocked.Add(ref _downloadBytes, bytes);
        _ = t;
    }

    internal void AddMetadataDownload(long bytes) => Interlocked.Add(ref _metaDownloadBytes, bytes);

    internal void AddRangeRead(long bytes, TimeSpan t)
    {
        Interlocked.Increment(ref _rangeReads);
        Interlocked.Add(ref _rangeReadBytes, bytes);
        Interlocked.Add(ref _rangeReadTicks, t.Ticks);
    }

    internal void AddDelete() => Interlocked.Increment(ref _deletes);
    internal void AddFailedDelete() => Interlocked.Increment(ref _failedDeletes);
    internal void AddEviction() => Interlocked.Increment(ref _evictions);
    internal void AddRemoteOpen() => Interlocked.Increment(ref _remoteOpens);
    internal void AddWriterOpenRestart() => Interlocked.Increment(ref _writerOpenRestarts);
    internal void AddResumedDelete() => Interlocked.Increment(ref _resumedDeletes);
    internal void AddEpochsRemoved(long n) => Interlocked.Add(ref _epochsRemoved, n);
}
