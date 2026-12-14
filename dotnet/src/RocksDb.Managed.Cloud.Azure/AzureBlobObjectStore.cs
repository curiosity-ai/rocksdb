using System.Runtime.CompilerServices;
using Azure;
using Azure.Storage;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;

namespace RocksDb.Managed.Cloud.Azure;

/// <summary>Tuning of an <see cref="AzureBlobObjectStore"/>.</summary>
public sealed class AzureBlobObjectStoreOptions
{
    /// <summary>Files up to this size are uploaded with a single Put Blob; larger ones in parallel blocks. Default 16 MiB.</summary>
    public long SingleUploadThreshold { get; init; } = 16L << 20;

    /// <summary>Block size of parallel uploads and range size of parallel downloads. Default 8 MiB.</summary>
    public long TransferChunkSize { get; init; } = 8L << 20;

    /// <summary>Parallel requests of one transfer. Default 8.</summary>
    public int MaximumConcurrency { get; init; } = 8;
}

/// <summary>
/// <see cref="IObjectStore"/> on an Azure Blob Storage container (block blobs) through the official Azure SDK
/// (<c>Azure.Storage.Blobs</c>). Authentication, retries and endpoints come from the <see cref="BlobContainerClient"/>
/// you pass (connection string, <c>DefaultAzureCredential</c>, SAS ...). Works with the Azurite emulator.
/// </summary>
/// <remarks>Conditional writes use <c>If-None-Match: *</c> and <c>If-Match: &lt;etag&gt;</c>; the version tag is the ETag.</remarks>
public sealed class AzureBlobObjectStore : IObjectStore
{
    private readonly BlobContainerClient _container;
    private readonly AzureBlobObjectStoreOptions _options;
    private readonly StorageTransferOptions _transfer;

    /// <summary>Creates a store on <paramref name="container"/> (which must exist).</summary>
    public AzureBlobObjectStore(BlobContainerClient container) : this(container, new AzureBlobObjectStoreOptions())
    {
    }

    /// <summary>Creates a store on <paramref name="container"/> (which must exist) with explicit tuning.</summary>
    public AzureBlobObjectStore(BlobContainerClient container, AzureBlobObjectStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(container);
        ArgumentNullException.ThrowIfNull(options);
        _container = container;
        _options = options;
        _transfer = new StorageTransferOptions
        {
            MaximumConcurrency = options.MaximumConcurrency,
            InitialTransferSize = options.SingleUploadThreshold,
            MaximumTransferSize = options.TransferChunkSize,
        };
    }

    /// <summary>The container.</summary>
    public BlobContainerClient Container => _container;

    /// <inheritdoc/>
    public string Description => "azure://" + _container.AccountName + "/" + _container.Name;

    /// <inheritdoc/>
    public async ValueTask<ObjectMetadata?> GetMetadataAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            Response<BlobProperties> r = await Blob(key).GetPropertiesAsync(null, cancellationToken).ConfigureAwait(false);
            return new ObjectMetadata(key, r.Value.ContentLength, r.Value.ETag.ToString());
        }
        catch (RequestFailedException e) when (e.Status == 404)
        {
            return null;
        }
        catch (RequestFailedException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<(byte[] Data, string Version)?> GetAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            Response<BlobDownloadResult> r = await Blob(key).DownloadContentAsync(cancellationToken).ConfigureAwait(false);
            return (r.Value.Content.ToArray(), r.Value.Details.ETag.ToString());
        }
        catch (RequestFailedException e) when (e.Status == 404)
        {
            return null;
        }
        catch (RequestFailedException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<int> ReadAsync(string key, long offset, Memory<byte> destination, CancellationToken cancellationToken)
    {
        if (destination.IsEmpty) return 0;
        try
        {
            var options = new BlobDownloadOptions { Range = new HttpRange(offset, destination.Length) };
            Response<BlobDownloadStreamingResult> r = await Blob(key).DownloadStreamingAsync(options, cancellationToken).ConfigureAwait(false);
            using BlobDownloadStreamingResult result = r.Value;
            int total = 0;
            while (total < destination.Length)
            {
                int n = await result.Content.ReadAsync(destination[total..], cancellationToken).ConfigureAwait(false);
                if (n == 0) break;
                total += n;
            }
            return total;
        }
        catch (RequestFailedException e) when (e.Status == 416)
        {
            return 0; // at or past the end
        }
        catch (RequestFailedException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<string> PutAsync(string key, ReadOnlyMemory<byte> data, WriteCondition condition, CancellationToken cancellationToken)
    {
        var conditions = new BlobRequestConditions();
        if (condition.IsIfNotExists) conditions.IfNoneMatch = ETag.All;
        else if (condition.Version is not null) conditions.IfMatch = new ETag(condition.Version);
        try
        {
            Response<BlobContentInfo> r = await Blob(key).UploadAsync(new BinaryData(data), new BlobUploadOptions { Conditions = conditions },
                cancellationToken).ConfigureAwait(false);
            return r.Value.ETag.ToString();
        }
        catch (RequestFailedException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<string> UploadFileAsync(string key, string localPath, CancellationToken cancellationToken)
    {
        try
        {
            Response<BlobContentInfo> r = await Blob(key).UploadAsync(localPath, new BlobUploadOptions { TransferOptions = _transfer }, cancellationToken)
                .ConfigureAwait(false);
            return r.Value.ETag.ToString();
        }
        catch (RequestFailedException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<long> DownloadFileAsync(string key, string localPath, CancellationToken cancellationToken)
    {
        try
        {
            await Blob(key).DownloadToAsync(localPath, new BlobDownloadToOptions { TransferOptions = _transfer }, cancellationToken).ConfigureAwait(false);
            return new FileInfo(localPath).Length;
        }
        catch (RequestFailedException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask DeleteAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            await Blob(key).DeleteIfExistsAsync(DeleteSnapshotsOption.None, null, cancellationToken).ConfigureAwait(false);
        }
        catch (RequestFailedException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async IAsyncEnumerable<ObjectMetadata> ListAsync(string prefix, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        IAsyncEnumerator<BlobItem> e = _container.GetBlobsAsync(new GetBlobsOptions { Prefix = prefix }, cancellationToken).GetAsyncEnumerator(cancellationToken);
        try
        {
            while (true)
            {
                try
                {
                    if (!await e.MoveNextAsync().ConfigureAwait(false)) yield break;
                }
                catch (RequestFailedException ex)
                {
                    throw Map(ex, prefix);
                }
                BlobItem item = e.Current;
                yield return new ObjectMetadata(item.Name, item.Properties.ContentLength ?? 0, item.Properties.ETag?.ToString() ?? "");
            }
        }
        finally
        {
            await e.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private BlobClient Blob(string key) => _container.GetBlobClient(key);

    private ObjectStoreException Map(RequestFailedException e, string key)
    {
        ObjectStoreErrorKind kind = e.Status switch
        {
            404 => ObjectStoreErrorKind.NotFound,
            // 412 ConditionNotMet for If-Match; 409 BlobAlreadyExists for If-None-Match: *.
            412 or 409 => ObjectStoreErrorKind.PreconditionFailed,
            _ => ObjectStoreErrorKind.Other,
        };
        return new ObjectStoreException(kind, "Azure " + e.Status + " " + e.ErrorCode + " for " + Description + "/" + key + ": " + e.Message, e);
    }
}
