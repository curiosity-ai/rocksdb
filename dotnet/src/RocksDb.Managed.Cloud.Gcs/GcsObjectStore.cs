using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Runtime.CompilerServices;
using Google;
using Google.Cloud.Storage.V1;
using GcsObject = Google.Apis.Storage.v1.Data.Object;

namespace RocksDb.Managed.Cloud.Gcs;

/// <summary>Tuning of a <see cref="GcsObjectStore"/>.</summary>
public sealed class GcsObjectStoreOptions
{
    /// <summary>Chunk size of resumable uploads (a multiple of 256 KiB). Default 8 MiB.</summary>
    public int UploadChunkSize { get; init; } = 8 << 20;

    /// <summary>Dispose the <see cref="StorageClient"/> with the store. Default false.</summary>
    public bool OwnsClient { get; init; }
}

/// <summary>
/// <see cref="IObjectStore"/> on a Google Cloud Storage bucket through the official client library
/// (<c>Google.Cloud.Storage.V1</c>). Authentication (Application Default Credentials), retries and endpoints come from
/// the <see cref="StorageClient"/> you pass. Works with fake-gcs-server (see <see cref="CreateEmulatorClient"/>).
/// </summary>
/// <remarks>
/// Conditional writes use generation preconditions (<c>ifGenerationMatch=0</c> creates only, <c>ifGenerationMatch=g</c>
/// compares and swaps); the version tag is the object generation.
/// </remarks>
public sealed class GcsObjectStore : IObjectStore
{
    private readonly StorageClient _client;
    private readonly string _bucket;
    private readonly GcsObjectStoreOptions _options;

    /// <summary>Creates a store on <paramref name="bucket"/> (which must exist).</summary>
    public GcsObjectStore(StorageClient client, string bucket) : this(client, bucket, new GcsObjectStoreOptions())
    {
    }

    /// <summary>Creates a store on <paramref name="bucket"/> (which must exist) with explicit tuning.</summary>
    public GcsObjectStore(StorageClient client, string bucket, GcsObjectStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentNullException.ThrowIfNull(options);
        _client = client;
        _bucket = bucket;
        _options = options;
    }

    /// <summary>
    /// An unauthenticated client for a GCS emulator's JSON API, e.g. fake-gcs-server at
    /// <c>http://127.0.0.1:4443/storage/v1/</c>.
    /// </summary>
    public static StorageClient CreateEmulatorClient(string baseUri)
    {
        ArgumentException.ThrowIfNullOrEmpty(baseUri);
        return new StorageClientBuilder { BaseUri = baseUri, UnauthenticatedAccess = true }.Build();
    }

    /// <summary>The bucket.</summary>
    public string Bucket => _bucket;

    /// <inheritdoc/>
    public string Description => "gs://" + _bucket;

    private static string VersionOf(GcsObject o) => (o.Generation ?? 0).ToString(CultureInfo.InvariantCulture);

    /// <inheritdoc/>
    public async ValueTask<ObjectMetadata?> GetMetadataAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            GcsObject o = await _client.GetObjectAsync(_bucket, key, null, cancellationToken).ConfigureAwait(false);
            return new ObjectMetadata(key, (long)(o.Size ?? 0), VersionOf(o));
        }
        catch (GoogleApiException e) when (e.HttpStatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
        catch (GoogleApiException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<(byte[] Data, string Version)?> GetAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            GcsObject o = await _client.GetObjectAsync(_bucket, key, null, cancellationToken).ConfigureAwait(false);
            using var ms = new MemoryStream((int)(o.Size ?? 0));
            // Download exactly the generation whose metadata we returned (a concurrent overwrite then fails instead of mixing).
            await _client.DownloadObjectAsync(o, ms, new DownloadObjectOptions { Generation = o.Generation }, cancellationToken).ConfigureAwait(false);
            return (ms.ToArray(), VersionOf(o));
        }
        catch (GoogleApiException e) when (e.HttpStatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
        catch (GoogleApiException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<int> ReadAsync(string key, long offset, Memory<byte> destination, CancellationToken cancellationToken)
    {
        if (destination.IsEmpty) return 0;
        var sink = new MemorySinkStream(destination);
        try
        {
            // A ranged response carries the whole object's hash, which cannot be checked against a part; the database checks
            // every block it reads with its own checksums.
            var options = new DownloadObjectOptions
            {
                Range = new RangeHeaderValue(offset, offset + destination.Length - 1),
                DownloadValidationMode = DownloadValidationMode.Never,
            };
            await _client.DownloadObjectAsync(_bucket, key, sink, options, cancellationToken).ConfigureAwait(false);
            return sink.Written;
        }
        catch (GoogleApiException e) when (e.HttpStatusCode == HttpStatusCode.RequestedRangeNotSatisfiable)
        {
            return 0; // at or past the end
        }
        catch (GoogleApiException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<string> PutAsync(string key, ReadOnlyMemory<byte> data, WriteCondition condition, CancellationToken cancellationToken)
    {
        var options = new UploadObjectOptions();
        if (condition.IsIfNotExists) options.IfGenerationMatch = 0;
        else if (condition.Version is not null) options.IfGenerationMatch = long.Parse(condition.Version, CultureInfo.InvariantCulture);
        try
        {
            using var stream = new MemoryStream(data.ToArray(), writable: false);
            GcsObject o = await _client.UploadObjectAsync(_bucket, key, "application/octet-stream", stream, options, cancellationToken, null).ConfigureAwait(false);
            return VersionOf(o);
        }
        catch (GoogleApiException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<string> UploadFileAsync(string key, string localPath, CancellationToken cancellationToken)
    {
        try
        {
            await using var f = new FileStream(localPath, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete, 1 << 16, FileOptions.Asynchronous);
            GcsObject o = await _client.UploadObjectAsync(_bucket, key, "application/octet-stream", f,
                new UploadObjectOptions { ChunkSize = _options.UploadChunkSize }, cancellationToken, null).ConfigureAwait(false);
            return VersionOf(o);
        }
        catch (GoogleApiException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<long> DownloadFileAsync(string key, string localPath, CancellationToken cancellationToken)
    {
        try
        {
            await using var f = new FileStream(localPath, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 16, FileOptions.Asynchronous);
            await _client.DownloadObjectAsync(_bucket, key, f, null, cancellationToken).ConfigureAwait(false);
            return f.Length;
        }
        catch (GoogleApiException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask DeleteAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            await _client.DeleteObjectAsync(_bucket, key, null, cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException e) when (e.HttpStatusCode == HttpStatusCode.NotFound)
        {
        }
        catch (GoogleApiException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async IAsyncEnumerable<ObjectMetadata> ListAsync(string prefix, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        IAsyncEnumerator<GcsObject> e = _client.ListObjectsAsync(_bucket, prefix).GetAsyncEnumerator(cancellationToken);
        try
        {
            while (true)
            {
                try
                {
                    if (!await e.MoveNextAsync().ConfigureAwait(false)) yield break;
                }
                catch (GoogleApiException ex)
                {
                    throw Map(ex, prefix);
                }
                yield return new ObjectMetadata(e.Current.Name, (long)(e.Current.Size ?? 0), VersionOf(e.Current));
            }
        }
        finally
        {
            await e.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public ValueTask DisposeAsync()
    {
        if (_options.OwnsClient) _client.Dispose();
        return ValueTask.CompletedTask;
    }

    private ObjectStoreException Map(GoogleApiException e, string key)
    {
        ObjectStoreErrorKind kind = e.HttpStatusCode switch
        {
            HttpStatusCode.NotFound => ObjectStoreErrorKind.NotFound,
            HttpStatusCode.PreconditionFailed => ObjectStoreErrorKind.PreconditionFailed,
            _ => ObjectStoreErrorKind.Other,
        };
        return new ObjectStoreException(kind, "GCS " + (int)e.HttpStatusCode + " for gs://" + _bucket + "/" + key + ": " + e.Message, e);
    }

    /// <summary>A write-only stream into caller memory (ranged downloads without an intermediate buffer).</summary>
    private sealed class MemorySinkStream(Memory<byte> destination) : Stream
    {
        public int Written { get; private set; }
        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => Written;
        public override long Position { get => Written; set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            int n = Math.Min(buffer.Length, destination.Length - Written);
            buffer[..n].CopyTo(destination.Span[Written..]);
            Written += n;
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Write(buffer.Span);
            return ValueTask.CompletedTask;
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            Write(buffer.AsSpan(offset, count));
            return Task.CompletedTask;
        }
    }
}
