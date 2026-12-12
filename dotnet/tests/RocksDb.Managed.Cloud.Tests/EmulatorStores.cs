using Amazon.S3;
using Amazon.S3.Model;
using Azure.Storage.Blobs;
using Google.Cloud.Storage.V1;
using RocksDb.Managed.Cloud.Azure;
using RocksDb.Managed.Cloud.Gcs;
using RocksDb.Managed.Cloud.S3;

namespace RocksDb.Managed.Cloud.Tests;

/// <summary>
/// Object stores on local cloud emulators. Each is enabled by an environment variable (printed by
/// <c>tools/cloud-emulators.sh start</c>); without it the emulator test classes report Inconclusive.
/// <list type="bullet">
/// <item><c>ROCKSDB_CLOUD_S3_ENDPOINT</c>: an S3-compatible endpoint (moto, MinIO, LocalStack); credentials from
/// <c>ROCKSDB_CLOUD_S3_ACCESS_KEY</c> / <c>ROCKSDB_CLOUD_S3_SECRET_KEY</c> (default test/test).</item>
/// <item><c>ROCKSDB_CLOUD_AZURE_CONNECTION_STRING</c>: Azurite (or a real storage account).</item>
/// <item><c>ROCKSDB_CLOUD_GCS_ENDPOINT</c>: fake-gcs-server's JSON API base URL.</item>
/// </list>
/// </summary>
internal static class EmulatorStores
{
    public const string Bucket = "rocksdb-cloud-tests";

    private static readonly Lazy<Task<bool>> s_s3Bucket = new(CreateS3BucketAsync);

    public static string? S3Endpoint => Environment.GetEnvironmentVariable("ROCKSDB_CLOUD_S3_ENDPOINT");

    private static AmazonS3Client S3Client() => S3ObjectStore.CreateClient(S3Endpoint!,
        Environment.GetEnvironmentVariable("ROCKSDB_CLOUD_S3_ACCESS_KEY") ?? "test",
        Environment.GetEnvironmentVariable("ROCKSDB_CLOUD_S3_SECRET_KEY") ?? "test");

    private static async Task<bool> CreateS3BucketAsync()
    {
        using AmazonS3Client c = S3Client();
        try
        {
            await c.PutBucketAsync(new PutBucketRequest { BucketName = Bucket });
        }
        catch (AmazonS3Exception e) when (e.ErrorCode is "BucketAlreadyOwnedByYou" or "BucketAlreadyExists")
        {
        }
        return true;
    }

    public static IObjectStore? S3()
    {
        if (string.IsNullOrEmpty(S3Endpoint)) return null;
        s_s3Bucket.Value.GetAwaiter().GetResult();
        // A small multipart threshold so that the conformance test's large file takes the multipart path.
        return new S3ObjectStore(S3Client(), Bucket, new S3ObjectStoreOptions { OwnsClient = true, MultipartThreshold = 5L << 20, PartSize = 5L << 20 });
    }

    public static string? AzureConnectionString => Environment.GetEnvironmentVariable("ROCKSDB_CLOUD_AZURE_CONNECTION_STRING");

    private static readonly Lazy<BlobContainerClient?> s_azure = new(static () =>
    {
        if (string.IsNullOrEmpty(AzureConnectionString)) return null;
        var c = new BlobContainerClient(AzureConnectionString, Bucket);
        c.CreateIfNotExists();
        return c;
    });

    public static IObjectStore? Azure()
    {
        BlobContainerClient? c = s_azure.Value;
        // Small transfer sizes so that the conformance test's large file is uploaded and downloaded in parallel blocks.
        return c is null ? null : new AzureBlobObjectStore(c, new AzureBlobObjectStoreOptions { SingleUploadThreshold = 4L << 20, TransferChunkSize = 4L << 20 });
    }

    public static string? GcsEndpoint => Environment.GetEnvironmentVariable("ROCKSDB_CLOUD_GCS_ENDPOINT");

    private static readonly Lazy<StorageClient?> s_gcs = new(static () =>
    {
        if (string.IsNullOrEmpty(GcsEndpoint)) return null;
        StorageClient c = GcsObjectStore.CreateEmulatorClient(GcsEndpoint);
        try
        {
            c.CreateBucket("test-project", Bucket);
        }
        catch (Google.GoogleApiException e) when (e.HttpStatusCode == System.Net.HttpStatusCode.Conflict)
        {
        }
        return c;
    });

    public static IObjectStore? Gcs()
    {
        StorageClient? c = s_gcs.Value;
        return c is null ? null : new GcsObjectStore(c, Bucket, new GcsObjectStoreOptions { UploadChunkSize = 1 << 20 });
    }
}

[TestClass]
public sealed class S3ObjectStoreConformance : ObjectStoreConformance
{
    protected override IObjectStore? CreateStore() => EmulatorStores.S3();

    protected override int LargeFileSize => 12 << 20;
}

[TestClass]
public sealed class S3CloudDatabaseTests : CloudDatabaseScenarios
{
    protected override IObjectStore? CreateStore() => EmulatorStores.S3();
}

[TestClass]
public sealed class AzureObjectStoreConformance : ObjectStoreConformance
{
    protected override IObjectStore? CreateStore() => EmulatorStores.Azure();

    protected override int LargeFileSize => 12 << 20;
}

[TestClass]
public sealed class AzureCloudDatabaseTests : CloudDatabaseScenarios
{
    protected override IObjectStore? CreateStore() => EmulatorStores.Azure();
}

[TestClass]
public sealed class GcsObjectStoreConformance : ObjectStoreConformance
{
    protected override IObjectStore? CreateStore() => EmulatorStores.Gcs();

    protected override int LargeFileSize => 12 << 20;

    // GcsObjectStore sends ifGenerationMatch with every conditional upload (real GCS enforces it on resumable uploads),
    // but fake-gcs-server only checks it for uploadType=multipart, and the official client uploads resumably.
    protected override string? PreconditionsNotEnforcedReason =>
        Environment.GetEnvironmentVariable("ROCKSDB_CLOUD_GCS_ENFORCES_PRECONDITIONS") == "1"
            ? null
            : "fake-gcs-server ignores ifGenerationMatch on resumable uploads; set ROCKSDB_CLOUD_GCS_ENFORCES_PRECONDITIONS=1 against real GCS";
}

[TestClass]
public sealed class GcsCloudDatabaseTests : CloudDatabaseScenarios
{
    protected override IObjectStore? CreateStore() => EmulatorStores.Gcs();
}
