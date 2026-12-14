namespace RocksDb.Managed.Cloud.Cluster;

/// <summary>
/// The leader's view of how far each follower holds the WAL, and the resulting commit position: the highest position
/// held by <c>required</c> followers (with the leader, a majority). Writers wait for it to pass their record's end.
/// Waiting allocates one completion per advance of the commit position, shared by every waiter, not one per write.
/// </summary>
internal sealed class CommitTracker
{
    private readonly Lock _lock = new();
    private readonly Dictionary<string, WalPosition> _matched = new(StringComparer.Ordinal);
    private readonly int _required;
    private readonly WalPosition[] _scratch;
    private WalPosition _commit;
    private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Exception? _failure;

    public CommitTracker(IReadOnlyCollection<string> followers, int required)
    {
        _required = required;
        foreach (string f in followers) _matched[f] = WalPosition.Zero;
        _scratch = new WalPosition[Math.Max(1, followers.Count)];
    }

    public WalPosition Commit
    {
        get
        {
            lock (_lock) return _commit;
        }
    }

    public WalPosition MatchOf(string follower)
    {
        lock (_lock) return _matched.TryGetValue(follower, out WalPosition p) ? p : WalPosition.Zero;
    }

    public void Report(string follower, WalPosition held)
    {
        TaskCompletionSource? wake = null;
        lock (_lock)
        {
            if (!_matched.TryGetValue(follower, out WalPosition old) || held <= old) return;
            _matched[follower] = held;
            if (_required == 0) return;
            int i = 0;
            foreach (WalPosition p in _matched.Values) _scratch[i++] = p;
            Array.Sort(_scratch, 0, i);
            WalPosition commit = _scratch[i - _required];
            if (commit > _commit)
            {
                _commit = commit;
                wake = _changed;
                _changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }
        wake?.TrySetResult();
    }

    /// <summary>Fails current and future waiters (the node stopped being the leader).</summary>
    public void Fail(Exception e)
    {
        TaskCompletionSource wake;
        lock (_lock)
        {
            _failure = e;
            wake = _changed;
        }
        wake.TrySetResult();
    }

    public async ValueTask WaitAsync(WalPosition position, TimeSpan timeout, CancellationToken ct)
    {
        if (_required == 0) return;
        long deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
        while (true)
        {
            Task wait;
            lock (_lock)
            {
                if (_failure is not null) throw _failure;
                if (_commit >= position) return;
                wait = _changed.Task;
            }
            long left = deadline - Environment.TickCount64;
            if (left <= 0) throw new RocksDbException(StatusCode.TimedOut, "the write is in the leader's WAL but not acknowledged by a majority within " + timeout);
            try
            {
                await wait.WaitAsync(TimeSpan.FromMilliseconds(left), ct).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
            }
        }
    }
}

/// <summary>
/// A wake-up for the WAL shippers: writers call <see cref="Set"/>, which costs one interlocked exchange when nobody waits.
/// A shipper calls <see cref="Arm"/> before it looks for new data and awaits the returned task only if it found none, so
/// a write between the look and the wait is never missed.
/// </summary>
internal sealed class WakeSignal
{
    private TaskCompletionSource? _waiter;

    public void Set() => Interlocked.Exchange(ref _waiter, null)?.TrySetResult();

    public Task Arm()
    {
        TaskCompletionSource? current = Volatile.Read(ref _waiter);
        if (current is not null) return current.Task;
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return (Interlocked.CompareExchange(ref _waiter, tcs, null) ?? tcs).Task;
    }
}
