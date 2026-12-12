using RocksDb.Managed.Env;

namespace RocksDb.Managed.Cloud;

/// <summary>An SST/blob/OPTIONS file being written locally; uploaded in the background once closed.</summary>
internal sealed class ImmutableWritableFile(CloudFileSystem fs, string name, string path, IWritableFile inner) : IWritableFile
{
    private int _closed;

    public long Size => inner.Size;
    public void Append(ReadOnlySpan<byte> data) => inner.Append(data);
    public ValueTask AppendAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => inner.AppendAsync(data, cancellationToken);
    public ValueTask FlushAsync(CancellationToken cancellationToken = default) => inner.FlushAsync(cancellationToken);
    public ValueTask SyncAsync(CancellationToken cancellationToken = default) => inner.SyncAsync(cancellationToken);
    public void Flush() => inner.Flush();
    public void Sync() => inner.Sync();

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _closed, 1) != 0) return;
        inner.Dispose();
        fs.OnImmutableClosed(name, path);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _closed, 1) != 0) return;
        await inner.DisposeAsync().ConfigureAwait(false);
        fs.OnImmutableClosed(name, path);
    }
}

/// <summary>MANIFEST / CURRENT / IDENTITY being written: every sync (and the close) uploads the whole file.</summary>
internal sealed class MetadataWritableFile(CloudFileSystem fs, string name, CloudFileKind kind, IWritableFile inner) : IWritableFile
{
    private int _closed;

    public long Size => inner.Size;
    public void Append(ReadOnlySpan<byte> data) => inner.Append(data);
    public ValueTask AppendAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => inner.AppendAsync(data, cancellationToken);
    public ValueTask FlushAsync(CancellationToken cancellationToken = default) => inner.FlushAsync(cancellationToken);
    public void Flush() => inner.Flush();

    public async ValueTask SyncAsync(CancellationToken cancellationToken = default)
    {
        await inner.SyncAsync(cancellationToken).ConfigureAwait(false);
        await fs.UploadMetadataAsync(name, kind, cancellationToken).ConfigureAwait(false);
    }

    public void Sync()
    {
        inner.Sync();
        fs.UploadMetadataAsync(name, kind, CancellationToken.None).AsTask().GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _closed, 1) != 0) return;
        inner.Dispose();
        fs.UploadMetadataAsync(name, kind, CancellationToken.None).AsTask().GetAwaiter().GetResult();
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _closed, 1) != 0) return;
        await inner.DisposeAsync().ConfigureAwait(false);
        await fs.UploadMetadataAsync(name, kind, CancellationToken.None).ConfigureAwait(false);
    }
}

/// <summary>A local copy opened through a bounded cache: counted as open so that it is not evicted while in use.</summary>
internal sealed class TrackedRandomAccessFile(CloudFileSystem fs, string name, IRandomAccessFile inner) : IRandomAccessFile
{
    private int _closed;

    public long Length => inner.Length;
    public int Read(long offset, Span<byte> destination) => inner.Read(offset, destination);
    public ValueTask<int> ReadAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default) =>
        inner.ReadAsync(offset, destination, cancellationToken);
    public bool Prefetch(long offset, long length) => inner.Prefetch(offset, length);

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _closed, 1) != 0) return;
        inner.Dispose();
        fs.OnTrackedClosed(name);
    }
}

/// <summary>
/// A file read with ranged GETs (not cached locally). The database's block cache sits above it; compaction inputs are
/// read through the table reader's readahead buffer, so sequential scans issue large ranged reads.
/// </summary>
internal sealed class CloudRandomAccessFile(CloudFileSystem fs, string key, long length) : IRandomAccessFile
{
    public long Length => length;

    public int Read(long offset, Span<byte> destination)
    {
        if (offset >= length || destination.IsEmpty) return 0;
        int want = (int)Math.Min(destination.Length, length - offset);
        byte[] buffer = RocksArrayPool<byte>.Shared.Rent(want);
        try
        {
            int n = fs.ReadFullyAsync(key, offset, buffer.AsMemory(0, want), CancellationToken.None).AsTask().GetAwaiter().GetResult();
            buffer.AsSpan(0, n).CopyTo(destination);
            return n;
        }
        finally
        {
            RocksArrayPool<byte>.Shared.Return(buffer);
        }
    }

    public ValueTask<int> ReadAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
    {
        if (offset >= length || destination.IsEmpty) return ValueTask.FromResult(0);
        int want = (int)Math.Min(destination.Length, length - offset);
        return fs.ReadFullyAsync(key, offset, destination[..want], cancellationToken);
    }

    public void Dispose()
    {
    }
}

/// <summary>Sequential reads over a <see cref="CloudRandomAccessFile"/>.</summary>
internal sealed class CloudSequentialFile(CloudRandomAccessFile file) : ISequentialFile
{
    private long _position;

    public int Read(Span<byte> destination)
    {
        int n = file.Read(_position, destination);
        _position += n;
        return n;
    }

    public async ValueTask<int> ReadAsync(Memory<byte> destination, CancellationToken cancellationToken = default)
    {
        int n = await file.ReadAsync(_position, destination, cancellationToken).ConfigureAwait(false);
        _position += n;
        return n;
    }

    public void Skip(long bytes) => _position = Math.Min(file.Length, _position + bytes);

    public void Dispose() => file.Dispose();
}

/// <summary>
/// Bookkeeping of the cloud files held on local disk for a bounded cache: size, open count, upload state and last use.
/// Thread-safe; evictions (deletes of local copies) run under the cache lock so that a reservation and the evictions that
/// make room for it are atomic. Eviction is least recently used among files that are uploaded and not open.
/// </summary>
internal sealed class LocalFileCache(long capacity, Func<string, bool> deleteLocalCopy)
{
    private sealed class Entry
    {
        public long Size;
        public int Opens;
        public bool Uploaded;
        public long LastUse;
    }

    private readonly Lock _lock = new();
    private readonly Dictionary<string, Entry> _entries = new(StringComparer.Ordinal);
    private long _total;
    private long _clock;

    public long TotalBytes
    {
        get
        {
            lock (_lock) return _total;
        }
    }

    public long Evictions { get; private set; }

    /// <summary>A file written (or found) locally; not evictable until <see cref="MarkUploaded"/>.</summary>
    public void AddWritten(string name, long size)
    {
        lock (_lock)
        {
            if (_entries.TryGetValue(name, out Entry? e))
            {
                _total += size - e.Size;
                e.Size = size;
                e.LastUse = ++_clock;
                return;
            }
            _entries[name] = new Entry { Size = size, LastUse = ++_clock };
            _total += size;
        }
    }

    public void MarkUploaded(string name)
    {
        lock (_lock)
        {
            if (_entries.TryGetValue(name, out Entry? e)) e.Uploaded = true;
            EvictLocked(0);
        }
    }

    /// <summary>
    /// Makes room for a download of <paramref name="size"/> bytes and records it as open (pinned). False when it cannot fit:
    /// read the file remotely instead.
    /// </summary>
    public bool TryReserveOpen(string name, long size)
    {
        lock (_lock)
        {
            if (_entries.TryGetValue(name, out Entry? existing))
            {
                existing.Opens++;
                existing.LastUse = ++_clock;
                return true;
            }
            if (!EvictLocked(size)) return false;
            _entries[name] = new Entry { Size = size, Opens = 1, Uploaded = true, LastUse = ++_clock };
            _total += size;
            return true;
        }
    }

    /// <summary>A local copy was opened.</summary>
    public void Open(string name, long size)
    {
        lock (_lock)
        {
            if (!_entries.TryGetValue(name, out Entry? e))
            {
                e = new Entry { Size = size, Uploaded = true };
                _entries[name] = e;
                _total += size;
            }
            e.Opens++;
            e.LastUse = ++_clock;
        }
    }

    public void Close(string name)
    {
        lock (_lock)
        {
            if (_entries.TryGetValue(name, out Entry? e) && e.Opens > 0) e.Opens--;
            EvictLocked(0);
        }
    }

    public void Remove(string name)
    {
        lock (_lock)
        {
            if (_entries.Remove(name, out Entry? e)) _total -= e.Size;
        }
    }

    /// <summary>Evicts until <paramref name="incoming"/> more bytes fit; false when that is impossible.</summary>
    private bool EvictLocked(long incoming)
    {
        while (_total + incoming > capacity)
        {
            string? victim = null;
            long oldest = long.MaxValue;
            foreach (KeyValuePair<string, Entry> kv in _entries)
            {
                Entry e = kv.Value;
                if (e.Opens == 0 && e.Uploaded && e.LastUse < oldest)
                {
                    oldest = e.LastUse;
                    victim = kv.Key;
                }
            }
            if (victim is null) return false;
            Entry v = _entries[victim];
            if (!deleteLocalCopy(victim))
            {
                v.LastUse = ++_clock; // could not delete (in use on Windows): try others first next time
                return false;
            }
            _entries.Remove(victim);
            _total -= v.Size;
            Evictions++;
        }
        return true;
    }
}
