namespace RocksDb.Managed.Cloud;

/// <summary>Why an object store operation failed (provider errors are mapped onto these).</summary>
public enum ObjectStoreErrorKind
{
    /// <summary>Any other failure (network, throttling after retries, authorization, ...).</summary>
    Other,
    /// <summary>The object (or bucket/container) does not exist.</summary>
    NotFound,
    /// <summary>A conditional write's precondition did not hold (the object exists, or its version changed).</summary>
    PreconditionFailed,
}

/// <summary>An object store operation failed.</summary>
public sealed class ObjectStoreException : IOException
{
    /// <summary>Creates the exception.</summary>
    public ObjectStoreException(ObjectStoreErrorKind kind, string message, Exception? inner = null) : base(message, inner) => Kind = kind;

    /// <summary>What went wrong.</summary>
    public ObjectStoreErrorKind Kind { get; }
}

/// <summary>Metadata of one stored object.</summary>
/// <param name="Key">Full object key (including the store's prefix as passed to the call).</param>
/// <param name="Size">Size in bytes.</param>
/// <param name="Version">Opaque version tag that changes whenever the object is overwritten (S3/Azure ETag, GCS generation).
/// Used for conditional writes (<see cref="WriteCondition.IfVersionMatches"/>).</param>
public readonly record struct ObjectMetadata(string Key, long Size, string Version);

/// <summary>Precondition of a write (optimistic concurrency, the basis of fencing in the cloud layer).</summary>
public readonly struct WriteCondition
{
    private WriteCondition(int kind, string? version)
    {
        Kind = kind;
        Version = version;
    }

    /// <summary>Unconditional overwrite.</summary>
    public static WriteCondition None => default;

    /// <summary>Write only if no object exists under the key (S3/Azure <c>If-None-Match: *</c>, GCS <c>ifGenerationMatch=0</c>).</summary>
    public static WriteCondition IfNotExists => new(1, null);

    /// <summary>Write only if the object exists with exactly this <see cref="ObjectMetadata.Version"/>.</summary>
    public static WriteCondition IfVersionMatches(string version)
    {
        ArgumentException.ThrowIfNullOrEmpty(version);
        return new(2, version);
    }

    internal int Kind { get; }

    /// <summary>True for <see cref="None"/>.</summary>
    public bool IsNone => Kind == 0;

    /// <summary>True for <see cref="IfNotExists"/>.</summary>
    public bool IsIfNotExists => Kind == 1;

    /// <summary>The version required by <see cref="IfVersionMatches"/>; null otherwise.</summary>
    public string? Version { get; }

    /// <inheritdoc/>
    public override string ToString() => Kind switch { 1 => "if-not-exists", 2 => "if-version=" + Version, _ => "unconditional" };
}

/// <summary>
/// A flat key/value object store (an S3 bucket, an Azure Blob container, a GCS bucket). The minimal set of operations the
/// cloud file system needs: whole-object puts with optional preconditions, ranged reads, file transfers, listing and
/// deletes. Implementations must be thread-safe and must give read-after-write consistency for a single key (S3, Azure
/// and GCS all do) and strongly consistent conditional writes.
/// </summary>
/// <remarks>
/// Errors are reported as <see cref="ObjectStoreException"/>: <see cref="ObjectStoreErrorKind.NotFound"/> for a missing
/// object on a read, <see cref="ObjectStoreErrorKind.PreconditionFailed"/> for a failed <see cref="WriteCondition"/>.
/// Implementations retry transient failures themselves (the official SDKs do).
/// </remarks>
public interface IObjectStore : IAsyncDisposable
{
    /// <summary>Short description for logs and errors, e.g. <c>s3://bucket</c>.</summary>
    string Description { get; }

    /// <summary>Metadata of <paramref name="key"/>, or null when it does not exist.</summary>
    ValueTask<ObjectMetadata?> GetMetadataAsync(string key, CancellationToken cancellationToken);

    /// <summary>Reads a whole (small) object, or returns null when it does not exist.</summary>
    ValueTask<(byte[] Data, string Version)?> GetAsync(string key, CancellationToken cancellationToken);

    /// <summary>
    /// Reads up to <c>destination.Length</c> bytes at <paramref name="offset"/> (an HTTP range read). Returns the number of
    /// bytes read, short only at the end of the object; 0 at or past the end.
    /// </summary>
    ValueTask<int> ReadAsync(string key, long offset, Memory<byte> destination, CancellationToken cancellationToken);

    /// <summary>Stores <paramref name="data"/> under <paramref name="key"/> if <paramref name="condition"/> holds; returns the new version.</summary>
    ValueTask<string> PutAsync(string key, ReadOnlyMemory<byte> data, WriteCondition condition, CancellationToken cancellationToken);

    /// <summary>
    /// Uploads the local file <paramref name="localPath"/> (unconditionally; multipart/parallel for large files where the
    /// provider supports it). Returns the new version.
    /// </summary>
    ValueTask<string> UploadFileAsync(string key, string localPath, CancellationToken cancellationToken);

    /// <summary>Downloads <paramref name="key"/> into <paramref name="localPath"/> (created or truncated). Returns the object's size.</summary>
    ValueTask<long> DownloadFileAsync(string key, string localPath, CancellationToken cancellationToken);

    /// <summary>Deletes <paramref name="key"/>; deleting a missing object succeeds.</summary>
    ValueTask DeleteAsync(string key, CancellationToken cancellationToken);

    /// <summary>Lists the objects whose key starts with <paramref name="prefix"/>, in no guaranteed order.</summary>
    IAsyncEnumerable<ObjectMetadata> ListAsync(string prefix, CancellationToken cancellationToken);
}
