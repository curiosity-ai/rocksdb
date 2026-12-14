using System.Runtime.CompilerServices;

namespace RocksDb.Managed.Cloud;

/// <summary>
/// A thread-safe object store held in process memory, with the same semantics as the cloud providers (versions, conditional
/// writes, ranged reads). For tests and local development; it can also inject failures (<see cref="FailNextWrites"/>) and
/// count requests (<see cref="RequestCount"/>).
/// </summary>
public sealed class InMemoryObjectStore : IObjectStore
{
    private readonly Lock _lock = new();
    private readonly Dictionary<string, (byte[] Data, string Version)> _objects = new(StringComparer.Ordinal);
    private long _nextVersion;
    private long _requests;
    private int _failWrites;
    private int _truncateWrites;

    /// <inheritdoc/>
    public string Description => "memory://";

    /// <summary>Number of requests served so far (all kinds).</summary>
    public long RequestCount => Interlocked.Read(ref _requests);

    /// <summary>Number of objects stored.</summary>
    public int Count
    {
        get
        {
            lock (_lock) return _objects.Count;
        }
    }

    /// <summary>Makes the next <paramref name="count"/> writes (puts and uploads) fail with <see cref="ObjectStoreErrorKind.Other"/>.</summary>
    public void FailNextWrites(int count) => Volatile.Write(ref _failWrites, count);

    /// <summary>
    /// Makes the next <paramref name="count"/> writes succeed but keep only the first half of the bytes (an object store that
    /// breaks write atomicity, as some emulators do when an upload is cut).
    /// </summary>
    public void TruncateNextWrites(int count) => Volatile.Write(ref _truncateWrites, count);

    private bool TakeOne(ref int counter)
    {
        while (true)
        {
            int n = Volatile.Read(ref counter);
            if (n <= 0) return false;
            if (Interlocked.CompareExchange(ref counter, n - 1, n) == n) return true;
        }
    }

    /// <summary>Returns a copy of every key currently stored.</summary>
    public List<string> Keys()
    {
        lock (_lock) return new List<string>(_objects.Keys);
    }

    private void Count1() => Interlocked.Increment(ref _requests);

    private void MaybeFailWrite(string key)
    {
        while (true)
        {
            int n = Volatile.Read(ref _failWrites);
            if (n <= 0) return;
            if (Interlocked.CompareExchange(ref _failWrites, n - 1, n) == n)
            {
                throw new ObjectStoreException(ObjectStoreErrorKind.Other, "injected write failure for " + key);
            }
        }
    }

    /// <inheritdoc/>
    public ValueTask<ObjectMetadata?> GetMetadataAsync(string key, CancellationToken cancellationToken)
    {
        Count1();
        lock (_lock)
        {
            return ValueTask.FromResult<ObjectMetadata?>(_objects.TryGetValue(key, out var o) ? new ObjectMetadata(key, o.Data.Length, o.Version) : null);
        }
    }

    /// <inheritdoc/>
    public ValueTask<(byte[] Data, string Version)?> GetAsync(string key, CancellationToken cancellationToken)
    {
        Count1();
        lock (_lock)
        {
            return ValueTask.FromResult<(byte[], string)?>(_objects.TryGetValue(key, out var o) ? ((byte[])o.Data.Clone(), o.Version) : null);
        }
    }

    /// <inheritdoc/>
    public ValueTask<int> ReadAsync(string key, long offset, Memory<byte> destination, CancellationToken cancellationToken)
    {
        Count1();
        lock (_lock)
        {
            if (!_objects.TryGetValue(key, out var o)) throw NotFound(key);
            if (offset >= o.Data.Length) return ValueTask.FromResult(0);
            int n = (int)Math.Min(destination.Length, o.Data.Length - offset);
            o.Data.AsSpan((int)offset, n).CopyTo(destination.Span);
            return ValueTask.FromResult(n);
        }
    }

    /// <inheritdoc/>
    public ValueTask<string> PutAsync(string key, ReadOnlyMemory<byte> data, WriteCondition condition, CancellationToken cancellationToken)
    {
        Count1();
        MaybeFailWrite(key);
        lock (_lock)
        {
            bool exists = _objects.TryGetValue(key, out var current);
            if (condition.IsIfNotExists && exists) throw Precondition(key, condition);
            if (condition.Version is not null && (!exists || current.Version != condition.Version)) throw Precondition(key, condition);
            string version = (++_nextVersion).ToString(System.Globalization.CultureInfo.InvariantCulture);
            byte[] stored = TakeOne(ref _truncateWrites) ? data[..(data.Length / 2)].ToArray() : data.ToArray();
            _objects[key] = (stored, version);
            return ValueTask.FromResult(version);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<string> UploadFileAsync(string key, string localPath, CancellationToken cancellationToken)
    {
        byte[] data = await File.ReadAllBytesAsync(localPath, cancellationToken).ConfigureAwait(false);
        return await PutAsync(key, data, WriteCondition.None, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<long> DownloadFileAsync(string key, string localPath, CancellationToken cancellationToken)
    {
        (byte[] Data, string Version)? o = await GetAsync(key, cancellationToken).ConfigureAwait(false);
        if (o is null) throw NotFound(key);
        await File.WriteAllBytesAsync(localPath, o.Value.Data, cancellationToken).ConfigureAwait(false);
        return o.Value.Data.Length;
    }

    /// <inheritdoc/>
    public ValueTask DeleteAsync(string key, CancellationToken cancellationToken)
    {
        Count1();
        lock (_lock) _objects.Remove(key);
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc/>
    public async IAsyncEnumerable<ObjectMetadata> ListAsync(string prefix, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        Count1();
        var result = new List<ObjectMetadata>();
        lock (_lock)
        {
            foreach (KeyValuePair<string, (byte[] Data, string Version)> kv in _objects)
            {
                if (kv.Key.StartsWith(prefix, StringComparison.Ordinal)) result.Add(new ObjectMetadata(kv.Key, kv.Value.Data.Length, kv.Value.Version));
            }
        }
        await Task.Yield();
        foreach (ObjectMetadata m in result)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return m;
        }
    }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static ObjectStoreException NotFound(string key) => new(ObjectStoreErrorKind.NotFound, "object not found: " + key);

    private static ObjectStoreException Precondition(string key, WriteCondition c) =>
        new(ObjectStoreErrorKind.PreconditionFailed, "precondition failed (" + c + ") for " + key);
}
