namespace RocksDb.Managed.Cloud.Cluster;

/// <summary>Configuration of one <see cref="CloudClusterNode"/>. Every member of a cluster uses the same
/// <see cref="Cloud"/> store and prefix and the same <see cref="Members"/>.</summary>
public sealed class CloudClusterOptions
{
    /// <summary>This node's id (unique in the cluster, stable across restarts).</summary>
    public required string NodeId { get; init; }

    /// <summary>All members' ids, this node included. A majority of them must be up to elect a leader and, with
    /// <see cref="WriteAcknowledgement.Majority"/>, to acknowledge writes.</summary>
    public required IReadOnlyList<string> Members { get; init; }

    /// <summary>
    /// This node's local database directory (WAL, cached SSTs, CURRENT/MANIFEST mirror). The node also keeps a small
    /// state directory next to it (<c>{LocalPath}.cluster</c>).
    /// </summary>
    public required string LocalPath { get; init; }

    /// <summary>The shared cloud database. If its <see cref="CloudStorageOptions.FileDeletionDelay"/> is zero, the node uses
    /// <see cref="FileDeletionDelay"/> instead, so that followers can finish reading files the leader made obsolete.</summary>
    public required CloudStorageOptions Cloud { get; init; }

    /// <summary>Database options (the cluster sets the file system and checks the WAL settings it depends on).</summary>
    public DbOptions DbOptions { get; init; } = new() { CreateIfMissing = true };

    /// <summary>
    /// Column families the leader opens the database with (all existing ones must be listed); null opens every existing
    /// column family with default options. Followers open every column family with default options.
    /// </summary>
    public IReadOnlyList<ColumnFamilyDescriptor>? ColumnFamilies { get; init; }

    /// <summary>Lease duration: a leader that cannot renew its lease for about this long steps down, and followers take over
    /// after observing no renewal for 1.5 times this long. Default 10 s.</summary>
    public TimeSpan LeaseDuration { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>Who must have a write's WAL record before it is acknowledged. Default <see cref="WriteAcknowledgement.Majority"/>.</summary>
    public WriteAcknowledgement WriteAcknowledgement { get; init; } = WriteAcknowledgement.Majority;

    /// <summary>How long a write waits for its acknowledgements before failing with TimedOut. Default 10 s.</summary>
    public TimeSpan CommitTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How often a follower applies the shipped WAL to its read replica (when it changed). Default 20 ms.</summary>
    public TimeSpan CatchUpInterval { get; init; } = TimeSpan.FromMilliseconds(20);

    /// <summary>How often a follower fetches the newest CURRENT/MANIFEST from the object store. Default 1 s.</summary>
    public TimeSpan RefreshInterval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Delay of object deletes when <see cref="CloudStorageOptions.FileDeletionDelay"/> is zero. Default 5 minutes.</summary>
    public TimeSpan FileDeletionDelay { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>Followers fsync shipped WAL bytes before acknowledging them. Default false: an acknowledgement means the bytes
    /// are in the follower's OS page cache, which survives the follower process crashing but not its machine.</summary>
    public bool FollowerSyncsWal { get; init; }

    internal int Majority => Members.Count / 2 + 1;

    internal void Validate()
    {
        ArgumentException.ThrowIfNullOrEmpty(NodeId);
        ArgumentNullException.ThrowIfNull(Members);
        ArgumentException.ThrowIfNullOrEmpty(LocalPath);
        ArgumentNullException.ThrowIfNull(Cloud);
        ArgumentNullException.ThrowIfNull(DbOptions);
        bool self = false;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (string m in Members)
        {
            if (!seen.Add(m)) throw new ArgumentException("duplicate member " + m, nameof(Members));
            self |= m == NodeId;
        }
        if (!self) throw new ArgumentException("Members must include NodeId", nameof(Members));
        if (LeaseDuration < TimeSpan.FromMilliseconds(200)) throw new ArgumentOutOfRangeException(nameof(LeaseDuration));
        if (DbOptions.RecycleLogFileNum != 0) throw new ArgumentException("WAL recycling cannot be used in a cluster (WAL files are shipped as they are)", nameof(DbOptions));
        if (DbOptions.ManualWalFlush) throw new ArgumentException("ManualWalFlush cannot be used in a cluster (writes must reach the WAL file to be shipped)", nameof(DbOptions));
        if (!string.IsNullOrEmpty(DbOptions.WalDir)) throw new ArgumentException("a cluster keeps the WAL in the database directory (WalDir must be empty)", nameof(DbOptions));
        if (DbOptions.WalTtlSeconds != 0 || DbOptions.WalSizeLimitMb != 0) throw new ArgumentException("WAL archiving cannot be used in a cluster", nameof(DbOptions));
    }
}
