using System.Net;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using Amazon.S3.Transfer;

namespace RocksDb.Managed.Cloud.S3;

/// <summary>Tuning of an <see cref="S3ObjectStore"/>.</summary>
public sealed class S3ObjectStoreOptions
{
    /// <summary>Files at least this large are uploaded in parallel parts (multipart upload). Default 16 MiB.</summary>
    public long MultipartThreshold { get; init; } = 16L << 20;

    /// <summary>Part size of multipart uploads and downloads. Default 8 MiB.</summary>
    public long PartSize { get; init; } = 8L << 20;

    /// <summary>Parallel requests of one multipart transfer. Default 8.</summary>
    public int ConcurrentRequestsPerTransfer { get; init; } = 8;

    /// <summary>Dispose the <see cref="IAmazonS3"/> client with the store. Default false.</summary>
    public bool OwnsClient { get; init; }
}

/// <summary>
/// <see cref="IObjectStore"/> on an Amazon S3 bucket (or an S3-compatible store: MinIO, Ceph RGW, Cloudflare R2, LocalStack,
/// moto ...) through the official AWS SDK for .NET (<c>AWSSDK.S3</c>). Credentials, region, retries and endpoints come
/// from the <see cref="IAmazonS3"/> client you pass, so the standard AWS credential chain (environment, profiles, SSO,
/// instance/container roles) applies.
/// </summary>
/// <remarks>
/// Conditional writes use S3's <c>If-None-Match: *</c> and <c>If-Match: &lt;etag&gt;</c> on PutObject (generally available
/// on AWS since 2024; S3-compatible stores must support them for fencing). Large files go through
/// <see cref="TransferUtility"/> (parallel multipart). The version tag is the ETag.
/// </remarks>
public sealed class S3ObjectStore : IObjectStore
{
    private readonly IAmazonS3 _client;
    private readonly string _bucket;
    private readonly S3ObjectStoreOptions _options;
    private readonly TransferUtility _transfer;

    /// <summary>Creates a store on <paramref name="bucket"/> (which must exist).</summary>
    public S3ObjectStore(IAmazonS3 client, string bucket) : this(client, bucket, new S3ObjectStoreOptions())
    {
    }

    /// <summary>Creates a store on <paramref name="bucket"/> (which must exist) with explicit tuning.</summary>
    public S3ObjectStore(IAmazonS3 client, string bucket, S3ObjectStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentNullException.ThrowIfNull(options);
        _client = client;
        _bucket = bucket;
        _options = options;
        _transfer = new TransferUtility(client, new TransferUtilityConfig
        {
            ConcurrentServiceRequests = options.ConcurrentRequestsPerTransfer,
            MinSizeBeforePartUpload = options.MultipartThreshold,
        });
    }

    /// <summary>
    /// A client for an S3-compatible endpoint (path-style addressing, static credentials), e.g. a local emulator:
    /// <c>S3ObjectStore.CreateClient("http://127.0.0.1:9000", "minioadmin", "minioadmin")</c>.
    /// </summary>
    public static AmazonS3Client CreateClient(string serviceUrl, string accessKey, string secretKey)
    {
        ArgumentException.ThrowIfNullOrEmpty(serviceUrl);
        var config = new AmazonS3Config
        {
            ServiceURL = serviceUrl,
            ForcePathStyle = true,
            AuthenticationRegion = "us-east-1",
        };
        return new AmazonS3Client(new BasicAWSCredentials(accessKey, secretKey), config);
    }

    /// <summary>The bucket.</summary>
    public string Bucket => _bucket;

    /// <inheritdoc/>
    public string Description => "s3://" + _bucket;

    /// <inheritdoc/>
    public async ValueTask<ObjectMetadata?> GetMetadataAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            GetObjectMetadataResponse r = await _client.GetObjectMetadataAsync(new GetObjectMetadataRequest { BucketName = _bucket, Key = key },
                cancellationToken).ConfigureAwait(false);
            return new ObjectMetadata(key, r.ContentLength, r.ETag);
        }
        catch (AmazonS3Exception e) when (e.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
        catch (AmazonServiceException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<(byte[] Data, string Version)?> GetAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            using GetObjectResponse r = await _client.GetObjectAsync(new GetObjectRequest { BucketName = _bucket, Key = key }, cancellationToken)
                .ConfigureAwait(false);
            byte[] data = new byte[r.ContentLength];
            await r.ResponseStream.ReadExactlyAsync(data, cancellationToken).ConfigureAwait(false);
            return (data, r.ETag);
        }
        catch (AmazonS3Exception e) when (e.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
        catch (AmazonServiceException e)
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
            var request = new GetObjectRequest { BucketName = _bucket, Key = key, ByteRange = new ByteRange(offset, offset + destination.Length - 1) };
            using GetObjectResponse r = await _client.GetObjectAsync(request, cancellationToken).ConfigureAwait(false);
            int total = 0;
            while (total < destination.Length)
            {
                int n = await r.ResponseStream.ReadAsync(destination[total..], cancellationToken).ConfigureAwait(false);
                if (n == 0) break;
                total += n;
            }
            return total;
        }
        catch (AmazonS3Exception e) when (e.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable)
        {
            return 0; // at or past the end
        }
        catch (AmazonServiceException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<string> PutAsync(string key, ReadOnlyMemory<byte> data, WriteCondition condition, CancellationToken cancellationToken)
    {
        byte[] array;
        int offset;
        if (MemoryMarshal.TryGetArray(data, out ArraySegment<byte> segment))
        {
            array = segment.Array!;
            offset = segment.Offset;
        }
        else
        {
            array = data.ToArray();
            offset = 0;
        }
        var request = new PutObjectRequest
        {
            BucketName = _bucket,
            Key = key,
            InputStream = new MemoryStream(array, offset, data.Length, writable: false),
            AutoCloseStream = true,
        };
        if (condition.IsIfNotExists) request.IfNoneMatch = "*";
        else if (condition.Version is not null) request.IfMatch = condition.Version;
        try
        {
            PutObjectResponse r = await _client.PutObjectAsync(request, cancellationToken).ConfigureAwait(false);
            return r.ETag;
        }
        catch (AmazonServiceException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<string> UploadFileAsync(string key, string localPath, CancellationToken cancellationToken)
    {
        try
        {
            if (new FileInfo(localPath).Length < _options.MultipartThreshold)
            {
                PutObjectResponse r = await _client.PutObjectAsync(new PutObjectRequest { BucketName = _bucket, Key = key, FilePath = localPath },
                    cancellationToken).ConfigureAwait(false);
                return r.ETag;
            }
            TransferUtilityUploadResponse u = await _transfer.UploadWithResponseAsync(new TransferUtilityUploadRequest
            {
                BucketName = _bucket,
                Key = key,
                FilePath = localPath,
                PartSize = _options.PartSize,
            }, cancellationToken).ConfigureAwait(false);
            return u.ETag;
        }
        catch (AmazonServiceException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<long> DownloadFileAsync(string key, string localPath, CancellationToken cancellationToken)
    {
        try
        {
            using GetObjectResponse r = await _client.GetObjectAsync(new GetObjectRequest { BucketName = _bucket, Key = key }, cancellationToken)
                .ConfigureAwait(false);
            await using (var f = new FileStream(localPath, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 16, FileOptions.Asynchronous))
            {
                await r.ResponseStream.CopyToAsync(f, 1 << 20, cancellationToken).ConfigureAwait(false);
                if (f.Length != r.ContentLength) throw new ObjectStoreException(ObjectStoreErrorKind.Other, "short download of " + key);
                return f.Length;
            }
        }
        catch (AmazonServiceException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async ValueTask DeleteAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            await _client.DeleteObjectAsync(new DeleteObjectRequest { BucketName = _bucket, Key = key }, cancellationToken).ConfigureAwait(false);
        }
        catch (AmazonS3Exception e) when (e.StatusCode == HttpStatusCode.NotFound)
        {
        }
        catch (AmazonServiceException e)
        {
            throw Map(e, key);
        }
    }

    /// <inheritdoc/>
    public async IAsyncEnumerable<ObjectMetadata> ListAsync(string prefix, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var request = new ListObjectsV2Request { BucketName = _bucket, Prefix = prefix, MaxKeys = 1000 };
        while (true)
        {
            ListObjectsV2Response r;
            try
            {
                r = await _client.ListObjectsV2Async(request, cancellationToken).ConfigureAwait(false);
            }
            catch (AmazonServiceException e)
            {
                throw Map(e, prefix);
            }
            if (r.S3Objects is not null)
            {
                foreach (S3Object o in r.S3Objects) yield return new ObjectMetadata(o.Key, o.Size ?? 0, o.ETag);
            }
            if (r.IsTruncated != true || string.IsNullOrEmpty(r.NextContinuationToken)) yield break;
            request.ContinuationToken = r.NextContinuationToken;
        }
    }

    /// <inheritdoc/>
    public ValueTask DisposeAsync()
    {
        _transfer.Dispose();
        if (_options.OwnsClient) _client.Dispose();
        return ValueTask.CompletedTask;
    }

    private ObjectStoreException Map(AmazonServiceException e, string key)
    {
        ObjectStoreErrorKind kind = e.StatusCode switch
        {
            HttpStatusCode.NotFound => ObjectStoreErrorKind.NotFound,
            // 412 for a failed If-Match / If-None-Match; 409 ConditionalRequestConflict when a concurrent conditional write won.
            HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict => ObjectStoreErrorKind.PreconditionFailed,
            _ => ObjectStoreErrorKind.Other,
        };
        return new ObjectStoreException(kind, "S3 " + (int)e.StatusCode + " " + e.ErrorCode + " for s3://" + _bucket + "/" + key + ": " + e.Message, e);
    }
}
