using RocksDb.Managed.Db;
using System.Text.Json;

namespace RocksDb.Managed.Cloud.Cluster;

/// <summary>
/// One member of a cluster that serves a single cloud database (<see cref="CloudDatabase"/>): exactly one leader writes,
/// every other member is a read replica, and any member can take over when the leader is lost, without losing
/// acknowledged writes.
/// </summary>
/// <remarks>
/// <para><b>Shared storage.</b> All members use the same object store prefix. SST and MANIFEST files are shared: a
/// follower reads the leader's tables from the object store (and caches them locally) instead of receiving copies, so
/// adding a replica costs no data transfer between nodes and a new leader starts without copying the database.</para>
/// <para><b>Leadership.</b> The leader holds a lease in the object store (<c>{prefix}cluster/LEASE</c>) that it renews
/// with conditional writes; each lease term has one holder. When the lease is not renewed, a follower becomes a
/// candidate: it asks every member to promise the new term (a member that promised refuses WAL from older leaders),
/// needs a majority of promises, catches its WAL up from the most up-to-date member among them, takes the lease, opens
/// the database as its writer (a new cloud epoch, which also fences the old leader's storage writes) and flushes the
/// recovered WAL into the object store before it accepts writes.</para>
/// <para><b>WAL shipping.</b> The WAL stays local, as in a single cloud database, and the leader ships its WAL files'
/// bytes as they are written to every follower, which writes them into its own database directory. With
/// <see cref="WriteAcknowledgement.Majority"/>, <see cref="WriteAsync"/> returns once a majority of the members (the leader
/// included) hold the write's WAL record; since every candidate collects the WAL of a majority before taking over, an
/// acknowledged write survives the loss of any minority of members. A write that failed or timed out may or may not
/// survive a failover (it is in the old leader's WAL).</para>
/// <para><b>Reads on followers.</b> A follower runs a secondary instance over its directory: it sees what the leader
/// flushed (via the shared MANIFEST, refreshed every <see cref="CloudClusterOptions.RefreshInterval"/>) and the shipped
/// WAL tail (applied every <see cref="CloudClusterOptions.CatchUpInterval"/>). Reads there are eventually consistent:
/// they lag the leader by roughly the catch-up interval.</para>
/// <para><b>Transport.</b> Members talk through <see cref="IClusterNetwork"/>; route incoming calls to
/// <see cref="HandleAppendWalAsync"/>, <see cref="HandlePrepareAsync"/> and <see cref="HandleReadWalAsync"/>.</para>
/// </remarks>
public sealed class CloudClusterNode : IAsyncDisposable
{
    private const int ShipChunk = 1 << 20;

    private readonly CloudClusterOptions _options;
    private readonly IClusterNetwork _network;
    private readonly CloudStorageOptions _cloud;
    private readonly CloudLease _lease;
    private readonly string _dir;
    private readonly string _stateDir;
    private readonly SemaphoreSlim _gate = new(1, 1);       // role, terms, follower WAL writes
    private readonly SemaphoreSlim _replicaLock = new(1, 1); // the database instance (open / close / catch-up); after _gate
    private readonly CancellationTokenSource _stop = new();
    private readonly WakeSignal _walWritten = new();
    private readonly Random _random = new();
    private Task? _loop;

    private volatile CloudClusterRole _role = CloudClusterRole.Stopped;
    private ulong _term;          // highest term promised or seen (persisted)
    private string? _promisedTo;  // candidate promised in _term
    private ulong _walTerm;       // term of the leader whose WAL this node holds (persisted)
    private string? _leaderId;
    private CloudDatabase? _db;

    // leader state
    private CancellationTokenSource? _leaderCts;
    private CommitTracker? _commit;
    private LeaseRecord _held;
    private string? _heldVersion;
    private long _lastRenewStart;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, long> _lastContact = new(StringComparer.Ordinal);

    // follower state
    private long _quietUntil;      // no own campaign before this tick: a candidate was promised or a leader was heard
    private volatile bool _walDirty;
    private ulong _oldestLiveLog;

    private CloudClusterNode(CloudClusterOptions options, IClusterNetwork network)
    {
        _options = options;
        _network = network;
        _cloud = options.Cloud.FileDeletionDelay > TimeSpan.Zero ? options.Cloud : new CloudStorageOptions
        {
            Store = options.Cloud.Store,
            Prefix = options.Cloud.Prefix,
            WriterId = options.NodeId,
            LocalCacheCapacityBytes = options.Cloud.LocalCacheCapacityBytes,
            MaxConcurrentUploads = options.Cloud.MaxConcurrentUploads,
            MaxManifestFileSize = options.Cloud.MaxManifestFileSize,
            DeleteOrphansOnOpen = options.Cloud.DeleteOrphansOnOpen,
            FileDeletionDelay = options.FileDeletionDelay,
        };
        _lease = new CloudLease(options.Cloud.Store, options.Cloud.Prefix, options.LeaseDuration);
        _dir = Path.TrimEndingDirectorySeparator(Path.GetFullPath(options.LocalPath));
        _stateDir = _dir + ".cluster";
    }

    /// <summary>Starts a member: it joins as a follower and takes part in elections from then on.</summary>
    public static async ValueTask<CloudClusterNode> StartAsync(CloudClusterOptions options, IClusterNetwork network, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(network);
        options.Validate();
        var node = new CloudClusterNode(options, network);
        Directory.CreateDirectory(node._dir);
        Directory.CreateDirectory(node._stateDir);
        node.LoadState();
        await node._gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            node._role = CloudClusterRole.Follower;
            await node.OpenReplicaLockedAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            node._gate.Release();
        }
        node._loop = Task.Run(node.RunAsync);
        return node;
    }

    // ---- public state ----------------------------------------------------------------------------------------------

    /// <summary>This node's id.</summary>
    public string NodeId => _options.NodeId;

    /// <summary>The current role.</summary>
    public CloudClusterRole Role => _role;

    /// <summary>True while this node is the leader and accepts writes.</summary>
    public bool IsLeader => Role == CloudClusterRole.Leader;

    /// <summary>The highest term this node knows of.</summary>
    public ulong Term => Volatile.Read(ref _term);

    /// <summary>The leader this node last heard of (null when unknown).</summary>
    public string? LeaderId => Volatile.Read(ref _leaderId);

    /// <summary>
    /// The database of the current role: the writer on the leader, the read replica on a follower; null while there is
    /// none (no cloud database yet, or during a role change). It changes with the role: do not keep it across calls.
    /// </summary>
    public RocksDatabase? Database => Volatile.Read(ref _db)?.Database;

    /// <summary>Diagnostics: terms, WAL files and local files.</summary>
    internal string DebugState()
    {
        var sb = new System.Text.StringBuilder();
        sb.Append("term ").Append(_term).Append(" walTerm ").Append(_walTerm).Append(" oldestLive ").Append(_oldestLiveLog).Append(" dirty ").Append(_walDirty).Append('\n');
        foreach (string f in Directory.GetFiles(_dir)) sb.Append(Path.GetFileName(f)).Append('=').Append(new FileInfo(f).Length).Append(' ');
        return sb.ToString();
    }

    /// <summary>The last error the background loop recovered from (diagnostics).</summary>
    public Exception? LastError { get; private set; }

    /// <summary>Raised (on a background thread) after the role changed.</summary>
    public event Action<CloudClusterNode, CloudClusterRole>? RoleChanged;

    /// <summary>Leader: the WAL position held by a majority (acknowledged writes end at or before it).</summary>
    public WalPosition CommitPosition => _commit?.Commit ?? WalPosition.Zero;

    // ---- writes (leader) ---------------------------------------------------------------------------------------------

    /// <summary>
    /// Writes a batch on the leader and returns once it is acknowledged (<see cref="CloudClusterOptions.WriteAcknowledgement"/>).
    /// Throws <see cref="NotLeaderException"/> on other nodes, and TimedOut when the acknowledgements do not arrive in time.
    /// </summary>
    public async ValueTask WriteAsync(WriteBatch batch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(batch);
        (CloudDatabase db, CommitTracker commit) = LeaderOrThrow();
        await db.Database.WriteAsync(batch, cancellationToken).ConfigureAwait(false);
        await AcknowledgeAsync(db, commit, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Puts one key on the leader (see <see cref="WriteAsync"/>).</summary>
    public async ValueTask PutAsync(ReadOnlyMemory<byte> key, ReadOnlyMemory<byte> value, CancellationToken cancellationToken)
    {
        (CloudDatabase db, CommitTracker commit) = LeaderOrThrow();
        await db.Database.PutAsync(key, value, cancellationToken).ConfigureAwait(false);
        await AcknowledgeAsync(db, commit, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Deletes one key on the leader (see <see cref="WriteAsync"/>).</summary>
    public async ValueTask DeleteAsync(ReadOnlyMemory<byte> key, CancellationToken cancellationToken)
    {
        (CloudDatabase db, CommitTracker commit) = LeaderOrThrow();
        await db.Database.DeleteAsync(key, cancellationToken).ConfigureAwait(false);
        await AcknowledgeAsync(db, commit, cancellationToken).ConfigureAwait(false);
    }

    private (CloudDatabase, CommitTracker) LeaderOrThrow()
    {
        CloudDatabase? db = Volatile.Read(ref _db);
        CommitTracker? commit = _commit;
        if (Role != CloudClusterRole.Leader || db is null || commit is null)
        {
            throw new NotLeaderException(NodeId + " is not the leader", LeaderId);
        }
        return (db, commit);
    }

    private async ValueTask AcknowledgeAsync(CloudDatabase db, CommitTracker commit, CancellationToken ct)
    {
        _walWritten.Set();
        if (_options.WriteAcknowledgement == WriteAcknowledgement.Leader) return;
        // The record ends at or before the current end of the current WAL (a newer WAL implies the older one is complete).
        ulong log = db.Database.CurrentWalNumber;
        var end = new WalPosition(log, WalFiles.SizeOf(_dir, log));
        await commit.WaitAsync(end, _options.CommitTimeout, ct).ConfigureAwait(false);
    }

    // ---- planned hand-over -----------------------------------------------------------------------------------------

    /// <summary>
    /// Leader: gives up leadership now (releases the lease so that another member takes over at once) and continues as a
    /// follower. Use for rolling restarts. No-op on a follower.
    /// </summary>
    public async ValueTask StepDownAsync(CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_role != CloudClusterRole.Leader) return;
            await StepDownLockedAsync("requested", release: true, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    // ---- main loop -----------------------------------------------------------------------------------------------------

    private async Task RunAsync()
    {
        CancellationToken ct = _stop.Token;
        long lastCatchUp = 0, lastRefresh = 0, lastLease = 0;
        TimeSpan leaseTick = _options.LeaseDuration / 4;
        // Spread the members' first lease checks so that a cold start does not elect in lock-step.
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(_random.Next(0, (int)(leaseTick.TotalMilliseconds / 2) + 1)), ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return;
        }
        while (!ct.IsCancellationRequested)
        {
            try
            {
                long now = Environment.TickCount64;
                if (Role == CloudClusterRole.Leader)
                {
                    if (Volatile.Read(ref _db)?.Database.BackgroundError is { } bgError)
                    {
                        // The writer stopped (e.g. an upload failed during an object store outage): hand over and reopen;
                        // the next leader (possibly this node again) recovers from the WAL.
                        LastError = bgError;
                        await _gate.WaitAsync(ct).ConfigureAwait(false);
                        try
                        {
                            await StepDownLockedAsync("background error: " + bgError.Message, release: true, ct).ConfigureAwait(false);
                        }
                        finally
                        {
                            _gate.Release();
                        }
                        continue;
                    }
                    if (now - lastLease >= (long)(_options.LeaseDuration / 3).TotalMilliseconds)
                    {
                        lastLease = now;
                        await RenewLeaseAsync(ct).ConfigureAwait(false);
                    }
                }
                else
                {
                    if (_walDirty && now - lastCatchUp >= (long)_options.CatchUpInterval.TotalMilliseconds)
                    {
                        lastCatchUp = now;
                        await CatchUpAsync(refresh: false, ct).ConfigureAwait(false);
                    }
                    if (now - lastRefresh >= (long)_options.RefreshInterval.TotalMilliseconds)
                    {
                        lastRefresh = now;
                        await CatchUpAsync(refresh: true, ct).ConfigureAwait(false);
                    }
                    if (now - lastLease >= (long)leaseTick.TotalMilliseconds)
                    {
                        lastLease = now;
                        if (await _lease.ObserveAsync(ct).ConfigureAwait(false) && Environment.TickCount64 >= Volatile.Read(ref _quietUntil))
                        {
                            await TryBecomeLeaderAsync(ct).ConfigureAwait(false);
                            lastLease = Environment.TickCount64 + _random.Next(0, (int)leaseTick.TotalMilliseconds);
                        }
                        else if (_lease.Observed is { } l)
                        {
                            Volatile.Write(ref _leaderId, l.Holder);
                        }
                    }
                }
                TimeSpan tick = _options.CatchUpInterval < leaseTick ? _options.CatchUpInterval : leaseTick;
                await Task.Delay(tick, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception e)
            {
                // Transient (object store or peer unreachable): try again on the next tick.
                LastError = e;
                try
                {
                    await Task.Delay(_options.CatchUpInterval, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }
    }

    private async ValueTask RenewLeaseAsync(CancellationToken ct)
    {
        string? version = _heldVersion;
        if (version is null) return;
        long start = Environment.TickCount64;
        if (_options.WriteAcknowledgement == WriteAcknowledgement.Majority && !HasMajorityContact(start))
        {
            // Cut off from the majority: no write can be acknowledged here. Hand the lease over so that the majority side
            // elects a leader at once instead of waiting for this lease to expire.
            await _gate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (_role == CloudClusterRole.Leader && _heldVersion == version)
                {
                    await StepDownLockedAsync("no contact with a majority", release: true, ct).ConfigureAwait(false);
                }
            }
            finally
            {
                _gate.Release();
            }
            return;
        }
        string? renewed = null;
        bool lost = false;
        try
        {
            LeaseRecord next = _held with { Renewals = _held.Renewals + 1 };
            renewed = await _lease.TryRenewAsync(next, version, ct).ConfigureAwait(false);
            if (renewed is null) lost = true;
            else _held = next;
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // unreachable: decide below whether the lease may have run out
        }
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_role != CloudClusterRole.Leader || _heldVersion != version) return;
            if (renewed is not null)
            {
                _heldVersion = renewed;
                _lastRenewStart = start;
                return;
            }
            if (lost || Environment.TickCount64 - _lastRenewStart > (long)(_options.LeaseDuration * 0.8).TotalMilliseconds)
            {
                await StepDownLockedAsync(lost ? "lease taken over" : "lease could not be renewed", release: false, ct).ConfigureAwait(false);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// After promising a candidate or hearing from a leader, give it one lease period before campaigning (Raft resets its
    /// election timer the same way): otherwise two nodes that see no lease yet keep deposing each other.
    /// </summary>
    private void HoldOffCampaign() => Volatile.Write(ref _quietUntil, Environment.TickCount64 + (long)_options.LeaseDuration.TotalMilliseconds);

    private bool HasMajorityContact(long now)
    {
        int reached = 1;
        long window = (long)_options.LeaseDuration.TotalMilliseconds;
        foreach (string m in _options.Members)
        {
            if (m != NodeId && _lastContact.TryGetValue(m, out long t) && now - t <= window) reached++;
        }
        return reached >= _options.Majority;
    }

    // ---- follower: catch-up ------------------------------------------------------------------------------------------

    private async ValueTask CatchUpAsync(bool refresh, CancellationToken ct)
    {
        await _replicaLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (Role != CloudClusterRole.Follower) return;
            CloudDatabase? db = _db;
            if (db is null)
            {
                if (refresh) await OpenReplicaCoreAsync(ct).ConfigureAwait(false);
                return;
            }
            _walDirty = false;
            if (refresh)
            {
                await db.RefreshAsync(ct).ConfigureAwait(false);
                // WALs older than the leader's oldest were flushed into tables the refreshed MANIFEST now names.
                ulong oldest = Volatile.Read(ref _oldestLiveLog);
                if (oldest > 0) WalFiles.DeleteOlderThan(_dir, oldest);
            }
            else
            {
                await db.Database.TryCatchUpWithPrimaryAsync(ct).ConfigureAwait(false);
            }
        }
        finally
        {
            _replicaLock.Release();
        }
    }

    /// <summary>Opens the read replica (holding <see cref="_gate"/>).</summary>
    private async ValueTask OpenReplicaLockedAsync(CancellationToken ct)
    {
        await _replicaLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await OpenReplicaCoreAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _replicaLock.Release();
        }
    }

    private async ValueTask OpenReplicaCoreAsync(CancellationToken ct)
    {
        if (_db is not null) return;
        try
        {
            CloudDatabase db = await CloudDatabase.OpenReaderAsync(_dir, Path.Combine(_stateDir, "secondary"), _cloud, ReplicaOptions(), ct)
                .ConfigureAwait(false);
            Volatile.Write(ref _db, db);
        }
        catch (RocksDbException e) when (e.Code == StatusCode.NotFound)
        {
            // No cloud database yet (the first leader creates it).
        }
    }

    private DbOptions ReplicaOptions()
    {
        DbOptions o = _options.DbOptions.Clone();
        o.CreateIfMissing = false;
        return o;
    }

    private async ValueTask CloseDatabaseLockedAsync()
    {
        CloudDatabase? db = Interlocked.Exchange(ref _db, null);
        if (db is null) return;
        try
        {
            await db.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception e) when (e is RocksDbException or IOException or ObjectStoreException)
        {
            // A fenced or failed writer: its state is in the WAL / object store already.
        }
    }

    // ---- election ------------------------------------------------------------------------------------------------------

    private async ValueTask TryBecomeLeaderAsync(CancellationToken ct)
    {
        ulong term;
        PrepareResponse self;
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_role != CloudClusterRole.Follower) return;
            term = Math.Max(_term, _lease.Observed?.Term ?? 0) + 1;
            _term = term;
            _promisedTo = NodeId;
            SaveState();
            SetRole(CloudClusterRole.Candidate);
            self = new PrepareResponse(true, term, _walTerm, [.. WalFiles.List(_dir)]);
        }
        finally
        {
            _gate.Release();
        }

        bool won = false;
        try
        {
            won = await CampaignAsync(term, self, ct).ConfigureAwait(false);
        }
        finally
        {
            if (!won)
            {
                await _gate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                try
                {
                    if (_role == CloudClusterRole.Candidate) SetRole(CloudClusterRole.Follower);
                }
                finally
                {
                    _gate.Release();
                }
            }
        }
    }

    private async ValueTask<bool> CampaignAsync(ulong term, PrepareResponse self, CancellationToken ct)
    {
        // 1. Promises from a majority (this node included).
        var request = new PrepareRequest(term, NodeId);
        var calls = new List<(string Peer, Task<PrepareResponse> Call)>();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(_options.LeaseDuration / 2);
        foreach (string peer in _options.Members)
        {
            if (peer != NodeId) calls.Add((peer, _network.GetClient(peer).PrepareAsync(request, timeout.Token).AsTask()));
        }
        var granted = new List<(string Peer, PrepareResponse Response)> { (NodeId, self) };
        foreach ((string peer, Task<PrepareResponse> call) in calls)
        {
            try
            {
                PrepareResponse r = await call.ConfigureAwait(false);
                if (r.Promised) granted.Add((peer, r));
                else if (r.Term > term) return false;
            }
            catch (Exception e) when (e is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                // unreachable member
            }
        }
        if (granted.Count < _options.Majority) return false;

        // 2. The most up-to-date WAL among them (highest WAL term, then position): fetch what this node lacks.
        (string Peer, PrepareResponse Response) best = granted[0];
        foreach ((string Peer, PrepareResponse Response) g in granted)
        {
            if (g.Response.WalTerm > best.Response.WalTerm ||
                (g.Response.WalTerm == best.Response.WalTerm && WalFiles.End(g.Response.Files) > WalFiles.End(best.Response.Files)))
            {
                best = g;
            }
        }
        if (best.Peer != NodeId) await FetchWalAsync(best.Peer, best.Response, ct).ConfigureAwait(false);

        // 3. The lease, then the database.
        string? version = await _lease.TryAcquireAsync(term, NodeId, ct).ConfigureAwait(false);
        if (version is null) return false;
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_term != term || _role != CloudClusterRole.Candidate)
            {
                await _lease.ReleaseAsync(term, version, CancellationToken.None).ConfigureAwait(false);
                return false;
            }
            _held = new LeaseRecord(term, NodeId, 0);
            _heldVersion = version;
            _lastRenewStart = Environment.TickCount64;
            try
            {
                await BecomeLeaderLockedAsync(term, ct).ConfigureAwait(false);
            }
            catch
            {
                _heldVersion = null;
                await _lease.ReleaseAsync(term, version, CancellationToken.None).ConfigureAwait(false);
                await CloseDatabaseLockedAsync().ConfigureAwait(false);
                SetRole(CloudClusterRole.Follower);
                await OpenReplicaLockedAsync(CancellationToken.None).ConfigureAwait(false);
                throw;
            }
            return true;
        }
        finally
        {
            _gate.Release();
        }
    }

    private async ValueTask FetchWalAsync(string peer, PrepareResponse state, CancellationToken ct)
    {
        IClusterPeerClient client = _network.GetClient(peer);
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (state.WalTerm > _walTerm)
            {
                // Our WAL is from an older leader: the peer's replaces it.
                await _replicaLock.WaitAsync(ct).ConfigureAwait(false);
                try
                {
                    await CloseDatabaseLockedAsync().ConfigureAwait(false);
                    WalFiles.DeleteAll(_dir);
                }
                finally
                {
                    _replicaLock.Release();
                }
                _walTerm = state.WalTerm;
                SaveState();
            }
            foreach (WalFileState f in state.Files)
            {
                long have = WalFiles.SizeOf(_dir, f.LogNumber);
                while (have < f.Size)
                {
                    ReadWalResponse r = await client.ReadWalAsync(new ReadWalRequest(f.LogNumber, have, (int)Math.Min(ShipChunk, f.Size - have)), ct)
                        .ConfigureAwait(false);
                    if (r.Data.Length == 0) break;
                    have = WalFiles.Write(_dir, f.LogNumber, have, r.Data, sync: true);
                }
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>Opens the database as its writer (recovering the WAL this node holds), flushes it, starts shipping.</summary>
    private async ValueTask BecomeLeaderLockedAsync(ulong term, CancellationToken ct)
    {
        await _replicaLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await CloseDatabaseLockedAsync().ConfigureAwait(false);
            CloudFileSystem fs = await CloudFileSystem.OpenAsync(_dir, WriterOptions(), CloudOpenMode.Writer, ct).ConfigureAwait(false);
            CloudDatabase db = await CloudDatabase.OpenOnAsync(fs, _options.DbOptions, _options.ColumnFamilies, ct).ConfigureAwait(false);
            // Everything recovered from older leaders' WALs goes into the object store before this term's first write, so
            // followers can drop those WALs and nothing depends on them any more.
            await db.Database.FlushAsync(ct).ConfigureAwait(false);
            Volatile.Write(ref _db, db);
        }
        finally
        {
            _replicaLock.Release();
        }
        _walTerm = term;
        SaveState();
        var followers = new List<string>();
        foreach (string m in _options.Members)
        {
            if (m != NodeId) followers.Add(m);
        }
        int required = _options.WriteAcknowledgement == WriteAcknowledgement.Majority ? _options.Majority - 1 : 0;
        _commit = new CommitTracker(followers, required);
        long started = Environment.TickCount64;
        foreach (string f in followers) _lastContact[f] = started;
        _leaderCts = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        foreach (string f in followers) _ = Task.Run(() => ShipAsync(f, term, _leaderCts.Token));
        Volatile.Write(ref _leaderId, NodeId);
        SetRole(CloudClusterRole.Leader);
    }

    private CloudStorageOptions WriterOptions() => new()
    {
        Store = _cloud.Store,
        Prefix = _cloud.Prefix,
        WriterId = NodeId,
        LocalCacheCapacityBytes = _cloud.LocalCacheCapacityBytes,
        MaxConcurrentUploads = _cloud.MaxConcurrentUploads,
        MaxManifestFileSize = _cloud.MaxManifestFileSize,
        DeleteOrphansOnOpen = _cloud.DeleteOrphansOnOpen,
        FileDeletionDelay = _cloud.FileDeletionDelay,
        BeforeWriterCommit = ConfirmLeaseBeforeCommitAsync,
    };

    /// <summary>
    /// Writer open, right before the epoch commit (holding <see cref="_gate"/>): renews the lease, so that a node whose
    /// open outlasted its lease cannot fence off the leader that took over meanwhile. The open can take long (a slow or
    /// unreachable object store) and nothing renews the lease while it runs. The commit is conditional on the
    /// CLOUDMANIFEST version read before this renewal, so a leader elected after it cannot have committed an epoch that
    /// this commit then overwrites; this node's epoch can only come before that leader's, which then builds on it.
    /// </summary>
    private async ValueTask ConfirmLeaseBeforeCommitAsync(CancellationToken ct)
    {
        string? version = _heldVersion ?? throw new NotLeaderException(NodeId + " holds no lease", null);
        long start = Environment.TickCount64;
        LeaseRecord next = _held with { Renewals = _held.Renewals + 1 };
        string? renewed = await _lease.TryRenewAsync(next, version, ct).ConfigureAwait(false);
        if (renewed is null)
        {
            throw new NotLeaderException(NodeId + " lost the lease of term " + _held.Term + " while opening the database as its writer", null);
        }
        _held = next;
        _heldVersion = renewed;
        _lastRenewStart = start;
    }

    /// <summary>Leader -> follower (holding <see cref="_gate"/>): stop shipping, fail waiting writes, reopen as a replica.</summary>
    private async ValueTask StepDownLockedAsync(string reason, bool release, CancellationToken ct)
    {
        if (_role != CloudClusterRole.Leader) return;
        SetRoleQuiet(CloudClusterRole.Follower);
        _leaderCts?.Cancel();
        _leaderCts = null;
        _commit?.Fail(new NotLeaderException(NodeId + " stepped down (" + reason + ")", null, writeMayHaveBeenApplied: true));
        _commit = null;
        string? version = _heldVersion;
        _heldVersion = null;
        await _replicaLock.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            await CloseDatabaseLockedAsync().ConfigureAwait(false);
        }
        finally
        {
            _replicaLock.Release();
        }
        if (release && version is not null) await _lease.ReleaseAsync(_held.Term, version, ct).ConfigureAwait(false);
        Volatile.Write(ref _leaderId, null);
        try
        {
            await OpenReplicaLockedAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception e) when (e is RocksDbException or IOException or ObjectStoreException)
        {
            LastError = e; // the refresh loop opens it later
        }
        RaiseRoleChanged(CloudClusterRole.Follower);
    }

    // ---- leader: WAL shipping ------------------------------------------------------------------------------------------

    private async Task ShipAsync(string peer, ulong term, CancellationToken ct)
    {
        IClusterPeerClient client = _network.GetClient(peer);
        byte[] buffer = new byte[ShipChunk];
        WalPosition cursor = WalPosition.Zero;
        bool positioned = false;
        long lastSent = 0;
        long heartbeat = (long)(_options.LeaseDuration / 4).TotalMilliseconds;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                Task wake = _walWritten.Arm();
                List<WalFileState> files = WalFiles.List(_dir);
                if (files.Count == 0)
                {
                    await Task.WhenAny(wake, Task.Delay(50, ct)).ConfigureAwait(false);
                    continue;
                }
                ulong oldest = files[0].LogNumber;
                int idx = files.FindIndex(f => f.LogNumber == cursor.LogNumber);
                if (!positioned || idx < 0)
                {
                    // Start (or resume after the file was flushed and deleted) at the oldest WAL the follower still needs.
                    ulong log = oldest;
                    foreach (WalFileState f in files)
                    {
                        if (f.LogNumber >= cursor.LogNumber) { log = f.LogNumber; break; }
                    }
                    if (!positioned) log = oldest;
                    AppendWalResponse probe = await client.AppendWalAsync(new AppendWalRequest(term, NodeId, log, 0, ReadOnlyMemory<byte>.Empty, oldest), ct)
                        .ConfigureAwait(false);
                    if (!await HandleShipResponseAsync(peer, probe, term).ConfigureAwait(false)) return;
                    long leaderSize = files.Find(f => f.LogNumber == log).Size;
                    cursor = new WalPosition(log, Math.Min(probe.Size, leaderSize));
                    positioned = true;
                    _commit?.Report(peer, cursor);
                    continue;
                }
                long size = files[idx].Size;
                if (cursor.Offset < size)
                {
                    int n = WalFiles.Read(_dir, cursor.LogNumber, cursor.Offset, buffer.AsSpan(0, (int)Math.Min(buffer.Length, size - cursor.Offset)));
                    if (n == 0)
                    {
                        positioned = false;
                        continue;
                    }
                    lastSent = Environment.TickCount64;
                    AppendWalResponse r = await client.AppendWalAsync(
                        new AppendWalRequest(term, NodeId, cursor.LogNumber, cursor.Offset, buffer.AsMemory(0, n), oldest), ct).ConfigureAwait(false);
                    if (!await HandleShipResponseAsync(peer, r, term).ConfigureAwait(false)) return;
                    cursor = new WalPosition(cursor.LogNumber, r.Size);
                    if (r.Accepted) _commit?.Report(peer, cursor);
                    continue;
                }
                if (idx < files.Count - 1)
                {
                    // The current file is complete (a newer one exists): move the follower to the next.
                    ulong next = files[idx + 1].LogNumber;
                    AppendWalResponse r = await client.AppendWalAsync(new AppendWalRequest(term, NodeId, next, 0, ReadOnlyMemory<byte>.Empty, oldest), ct)
                        .ConfigureAwait(false);
                    if (!await HandleShipResponseAsync(peer, r, term).ConfigureAwait(false)) return;
                    cursor = new WalPosition(next, 0);
                    _commit?.Report(peer, cursor);
                    continue;
                }
                if (Environment.TickCount64 - lastSent >= heartbeat)
                {
                    // Nothing to ship: a heartbeat keeps the follower's (and this leader's) view of the contact fresh.
                    lastSent = Environment.TickCount64;
                    AppendWalResponse hb = await client.AppendWalAsync(
                        new AppendWalRequest(term, NodeId, cursor.LogNumber, cursor.Offset, ReadOnlyMemory<byte>.Empty, oldest), ct).ConfigureAwait(false);
                    if (!await HandleShipResponseAsync(peer, hb, term).ConfigureAwait(false)) return;
                    continue;
                }
                await Task.WhenAny(wake, Task.Delay(50, ct)).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception)
            {
                positioned = false;
                try
                {
                    await Task.Delay(100, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }
    }

    /// <summary>False when the follower knows a newer term: this leader steps down.</summary>
    private async ValueTask<bool> HandleShipResponseAsync(string peer, AppendWalResponse r, ulong term)
    {
        _lastContact[peer] = Environment.TickCount64;
        if (r.Accepted || r.Term <= term) return true;
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (r.Term > _term)
            {
                _term = r.Term;
                SaveState();
            }
            if (_role == CloudClusterRole.Leader && _held.Term == term)
            {
                await StepDownLockedAsync("a member knows term " + r.Term, release: false, CancellationToken.None).ConfigureAwait(false);
            }
        }
        finally
        {
            _gate.Release();
        }
        return false;
    }

    // ---- handlers (called by the transport) ------------------------------------------------------------------------------

    /// <summary>Follower side of WAL shipping.</summary>
    public async ValueTask<AppendWalResponse> HandleAppendWalAsync(AppendWalRequest request, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            // Only older terms are refused. A promise for this term may have gone to another candidate (or to this node
            // itself), but the lease's conditional write gives every term exactly one leader: the sender holds it.
            if (request.Term < _term)
            {
                return new AppendWalResponse(false, _term, 0);
            }
            if (request.Term > _term)
            {
                _term = request.Term;
                _promisedTo = request.LeaderId;
                SaveState();
            }
            if (_role == CloudClusterRole.Leader)
            {
                // A leader of an older term that missed its own deposition.
                await StepDownLockedAsync("a newer leader exists", release: false, cancellationToken).ConfigureAwait(false);
            }
            else if (_role == CloudClusterRole.Candidate)
            {
                SetRole(CloudClusterRole.Follower);
            }
            Volatile.Write(ref _leaderId, request.LeaderId);
            HoldOffCampaign();
            if (request.Term > _walTerm)
            {
                // First WAL from a new leader: it flushed everything older into the object store before writing, so the
                // WAL of older leaders (and any replica state built from it) is dropped.
                await _replicaLock.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    await CloseDatabaseLockedAsync().ConfigureAwait(false);
                    WalFiles.DeleteAll(_dir);
                    _walTerm = request.Term;
                    SaveState();
                    try
                    {
                        await OpenReplicaCoreAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (Exception e) when (e is RocksDbException or IOException or ObjectStoreException)
                    {
                        LastError = e; // the refresh loop opens it later
                    }
                }
                finally
                {
                    _replicaLock.Release();
                }
            }
            long size = WalFiles.SizeOf(_dir, request.LogNumber);
            if (request.Offset > size) return new AppendWalResponse(false, _term, size);
            size = WalFiles.Write(_dir, request.LogNumber, request.Offset, request.Data.Span, _options.FollowerSyncsWal);
            Volatile.Write(ref _oldestLiveLog, request.OldestLiveLog);
            if (!request.Data.IsEmpty) _walDirty = true;
            return new AppendWalResponse(true, _term, size);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>Election: promise <see cref="PrepareRequest.Term"/> to the candidate if no newer term was promised.</summary>
    public async ValueTask<PrepareResponse> HandlePrepareAsync(PrepareRequest request, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            bool promise = request.Term > _term || (request.Term == _term && _promisedTo == request.CandidateId);
            if (promise)
            {
                _term = request.Term;
                _promisedTo = request.CandidateId;
                SaveState();
                HoldOffCampaign();
                if (_role == CloudClusterRole.Leader)
                {
                    await StepDownLockedAsync("promised term " + request.Term, release: false, cancellationToken).ConfigureAwait(false);
                }
                else if (_role == CloudClusterRole.Candidate)
                {
                    SetRole(CloudClusterRole.Follower);
                }
            }
            return new PrepareResponse(promise, _term, _walTerm, [.. WalFiles.List(_dir)]);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>Election: WAL bytes for a candidate that is catching up.</summary>
    public ValueTask<ReadWalResponse> HandleReadWalAsync(ReadWalRequest request, CancellationToken cancellationToken)
    {
        int max = Math.Clamp(request.MaxBytes, 0, ShipChunk);
        byte[] data = new byte[max];
        int n = WalFiles.Read(_dir, request.LogNumber, request.Offset, data);
        if (n < max) Array.Resize(ref data, n);
        return ValueTask.FromResult(new ReadWalResponse(data));
    }

    // ---- state -------------------------------------------------------------------------------------------------------

    private void SetRole(CloudClusterRole role)
    {
        if (SetRoleQuiet(role)) RaiseRoleChanged(role);
    }

    private bool SetRoleQuiet(CloudClusterRole role)
    {
        if (_role == role) return false;
        _role = role;
        return true;
    }

    private void RaiseRoleChanged(CloudClusterRole role)
    {
        Action<CloudClusterNode, CloudClusterRole>? handler = RoleChanged;
        if (handler is not null) ThreadPool.QueueUserWorkItem(static s => s.handler(s.node, s.role), (handler, node: this, role), preferLocal: false);
    }

    private string StatePath => Path.Combine(_stateDir, "state.json");

    private void LoadState()
    {
        if (!File.Exists(StatePath)) return;
        using JsonDocument doc = JsonDocument.Parse(File.ReadAllBytes(StatePath));
        _term = doc.RootElement.GetProperty("term").GetUInt64();
        _walTerm = doc.RootElement.GetProperty("walTerm").GetUInt64();
        _promisedTo = doc.RootElement.TryGetProperty("promisedTo", out JsonElement p) ? p.GetString() : null;
    }

    /// <summary>Persists the promise and WAL term (fsync'd) before any answer that depends on them.</summary>
    private void SaveState()
    {
        string tmp = StatePath + ".tmp";
        using (var f = new FileStream(tmp, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            using (var w = new Utf8JsonWriter(f))
            {
                w.WriteStartObject();
                w.WriteNumber("term", _term);
                w.WriteNumber("walTerm", _walTerm);
                if (_promisedTo is not null) w.WriteString("promisedTo", _promisedTo);
                w.WriteEndObject();
            }
            f.Flush(flushToDisk: true);
        }
        File.Move(tmp, StatePath, overwrite: true);
    }

    /// <summary>
    /// Tests: stops the node as a crash would (no lease release, no orderly hand-over); its directories stay as they are.
    /// </summary>
    internal async ValueTask CrashAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        _leaderCts?.Cancel();
        _commit?.Fail(new NotLeaderException(NodeId + " crashed", null, writeMayHaveBeenApplied: true));
        SetRoleQuiet(CloudClusterRole.Stopped);
        if (_loop is not null)
        {
            try
            {
                await _loop.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }
        await _replicaLock.WaitAsync().ConfigureAwait(false);
        try
        {
            await CloseDatabaseLockedAsync().ConfigureAwait(false);
        }
        finally
        {
            _replicaLock.Release();
        }
    }

    /// <summary>Stops the node. A leader releases its lease first so that another member takes over at once.</summary>
    public async ValueTask DisposeAsync()
    {
        if (_stop.IsCancellationRequested) return;
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_role == CloudClusterRole.Leader) await StepDownLockedAsync("shutdown", release: true, CancellationToken.None).ConfigureAwait(false);
            await _stop.CancelAsync().ConfigureAwait(false);
            SetRoleQuiet(CloudClusterRole.Stopped);
        }
        finally
        {
            _gate.Release();
        }
        if (_loop is not null) await _loop.ConfigureAwait(false);
        await _replicaLock.WaitAsync().ConfigureAwait(false);
        try
        {
            await CloseDatabaseLockedAsync().ConfigureAwait(false);
        }
        finally
        {
            _replicaLock.Release();
        }
    }
}
