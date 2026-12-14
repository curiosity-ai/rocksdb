namespace RocksDb.Managed.Cloud;

/// <summary>Where and how a database's files are kept in an object store.</summary>
public sealed class CloudStorageOptions
{
    /// <summary>Unlimited local cache: every cloud file is also kept on local disk (the default).</summary>
    public const long UnlimitedCache = -1;

    /// <summary>The object store (an S3 bucket, an Azure container, a GCS bucket, or <see cref="InMemoryObjectStore"/>).</summary>
    public required IObjectStore Store { get; init; }

    /// <summary>
    /// Key prefix of this database inside the store, e.g. <c>"tenants/42/db/"</c>. Empty stores the database at the root.
    /// A non-empty prefix should end with '/'. Two databases must not share a prefix, and no prefix may be a prefix of
    /// another database's (<c>"db1/"</c> and <c>"db10/"</c> are fine, <c>"db1"</c> and <c>"db10"</c> are not).
    /// </summary>
    public string Prefix { get; init; } = "";

    /// <summary>Id of this process recorded in the epochs it opens (diagnostics only). Default: machine name and process id.</summary>
    public string WriterId { get; init; } = Environment.MachineName + "/" + Environment.ProcessId.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// Bytes of SST/blob files kept on local disk. <see cref="UnlimitedCache"/> (default) keeps a local copy of every
    /// file (the object store is then the durable copy, reads never go to the network once a file is local). A positive
    /// value bounds the local copies: files are evicted least recently used first once they are not open, and files that
    /// do not fit are read with ranged GETs. 0 keeps no local copies at all: files are deleted locally once uploaded and
    /// every read that misses the block cache is a ranged GET.
    /// </summary>
    public long LocalCacheCapacityBytes { get; init; } = UnlimitedCache;

    /// <summary>Uploads run in the background while flushes and compactions continue; at most this many at once.</summary>
    public int MaxConcurrentUploads { get; init; } = 8;

    /// <summary>
    /// How long an obsolete file stays in the object store after the database deleted it. Read replicas that still use
    /// an older version of the database need this; the cluster layer sets it. Default: delete at once.
    /// <para>
    /// When it is at least <see cref="MinDeletionDelayForOpenDeadline"/>, a writer that opens the database must commit its
    /// epoch within half of this delay from its first read of the store, or it starts over with fresh reads (at most three
    /// tries, then the open fails with <see cref="StatusCode.TimedOut"/>). That guarantees a writer it supersedes cannot
    /// delete a file the new epoch's starting MANIFEST still names. With a shorter delay there is no such guarantee if a
    /// writer open takes longer than the delay.
    /// </para>
    /// </summary>
    public TimeSpan FileDeletionDelay { get; init; } = TimeSpan.Zero;

    /// <summary>
    /// Every MANIFEST sync re-uploads the whole MANIFEST object (object stores cannot append), so the database rolls
    /// over to a new MANIFEST once it reaches this size. <see cref="DbOptions.MaxManifestFileSize"/> is lowered to this
    /// value when it is larger. Default 4 MiB.
    /// </summary>
    public ulong MaxManifestFileSize { get; init; } = 4UL << 20;

    /// <summary>
    /// When a writer opens the database, delete objects that no epoch can reference any more (files written by a writer
    /// that had already been fenced off). They are deleted after <see cref="FileDeletionDelay"/>. Default true.
    /// </summary>
    public bool DeleteOrphansOnOpen { get; init; } = true;

    /// <summary>
    /// Called by a writer open right before it commits its epoch (the conditional write of the CLOUDMANIFEST that fences
    /// off older writers), after every read the new epoch is based on. Throw to abort the open; nothing is committed and
    /// the exception propagates. Use it to confirm that this process may still become the writer, e.g. that it still
    /// holds an external lease: because the commit is conditional on the CLOUDMANIFEST version read before this call, a
    /// check that succeeds here cannot be overtaken by a writer that committed in between. Null (default): no check.
    /// </summary>
    public Func<CancellationToken, ValueTask>? BeforeWriterCommit { get; init; }

    /// <summary>
    /// Below this <see cref="FileDeletionDelay"/> a writer open is not bounded by the delay (see
    /// <see cref="FileDeletionDelay"/>): half of a shorter delay is too little time for an ordinary open.
    /// </summary>
    public static readonly TimeSpan MinDeletionDelayForOpenDeadline = TimeSpan.FromSeconds(30);

    /// <summary>Clock that times writer opens against <see cref="FileDeletionDelay"/>; tests replace it.</summary>
    internal TimeProvider OpenClock { get; init; } = SuspendAwareClock.Instance;

    internal void Validate()
    {
        ArgumentNullException.ThrowIfNull(Store);
        ArgumentNullException.ThrowIfNull(Prefix);
        if (Prefix.StartsWith('/')) throw new ArgumentException("the cloud prefix must not start with '/'", nameof(Prefix));
        if (MaxConcurrentUploads < 1) throw new ArgumentOutOfRangeException(nameof(MaxConcurrentUploads));
        if (LocalCacheCapacityBytes < UnlimitedCache) throw new ArgumentOutOfRangeException(nameof(LocalCacheCapacityBytes));
        if (FileDeletionDelay < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(FileDeletionDelay));
        if (MaxManifestFileSize < 64 * 1024) throw new ArgumentOutOfRangeException(nameof(MaxManifestFileSize), "at least 64 KiB");
    }
}

/// <summary>How a <see cref="CloudFileSystem"/> uses the cloud database.</summary>
public enum CloudOpenMode
{
    /// <summary>The single writer: opens a new epoch (fencing off older writers), uploads and deletes files.</summary>
    Writer,
    /// <summary>A reader (read-only or secondary instance): never writes or deletes anything in the object store.</summary>
    Reader,
}
