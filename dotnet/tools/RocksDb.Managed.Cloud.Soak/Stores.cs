using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using Azure.Storage.Blobs;
using Google.Cloud.Storage.V1;
using RocksDb.Managed.Cloud.Azure;
using RocksDb.Managed.Cloud.Gcs;
using RocksDb.Managed.Cloud.S3;

namespace RocksDb.Managed.Cloud.Soak;

/// <summary>
/// Object store clients on an emulator endpoint (normally a chaos proxy in front of it), configured like production
/// clients but with short request timeouts so that blackholed connections fail in seconds, not minutes.
/// </summary>
internal static class Stores
{
    public const string Bucket = "rocksdb-cloud-soak";
    public const string AzuriteKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

    public static IObjectStore Create(string provider, int port)
    {
        switch (provider)
        {
            case "s3":
            {
                var config = new AmazonS3Config
                {
                    ServiceURL = "http://127.0.0.1:" + port,
                    ForcePathStyle = true,
                    AuthenticationRegion = "us-east-1",
                    Timeout = TimeSpan.FromSeconds(10),
                    MaxErrorRetry = 4,
                    RetryMode = RequestRetryMode.Standard,
                };
                var client = new AmazonS3Client(new BasicAWSCredentials("test", "test"), config);
                return new S3ObjectStore(client, Bucket, new S3ObjectStoreOptions { OwnsClient = true });
            }
            case "azure":
            {
                var options = new BlobClientOptions();
                options.Retry.NetworkTimeout = TimeSpan.FromSeconds(10);
                options.Retry.MaxRetries = 4;
                options.Retry.Delay = TimeSpan.FromMilliseconds(200);
                var container = new BlobContainerClient(AzureConnectionString(port), Bucket, options);
                return new AzureBlobObjectStore(container);
            }
            case "gcs":
            {
                StorageClient client = GcsObjectStore.CreateEmulatorClient("http://127.0.0.1:" + port + "/storage/v1/");
                client.Service.HttpClient.Timeout = TimeSpan.FromSeconds(15);
                return new GcsObjectStore(client, Bucket, new GcsObjectStoreOptions { OwnsClient = true });
            }
            default:
                throw new ArgumentException("unknown provider " + provider);
        }
    }

    public static string AzureConnectionString(int port) =>
        "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=" + AzuriteKey + ";BlobEndpoint=http://127.0.0.1:" + port + "/devstoreaccount1;";

    /// <summary>Creates the bucket/container directly on the emulator.</summary>
    public static async Task CreateBucketAsync(string provider, int emulatorPort)
    {
        switch (provider)
        {
            case "s3":
            {
                using var c = new AmazonS3Client(new BasicAWSCredentials("test", "test"),
                    new AmazonS3Config { ServiceURL = "http://127.0.0.1:" + emulatorPort, ForcePathStyle = true, AuthenticationRegion = "us-east-1" });
                try
                {
                    await c.PutBucketAsync(new PutBucketRequest { BucketName = Bucket });
                }
                catch (AmazonS3Exception e) when (e.ErrorCode is "BucketAlreadyOwnedByYou" or "BucketAlreadyExists")
                {
                }
                break;
            }
            case "azure":
                await new BlobContainerClient(AzureConnectionString(emulatorPort), Bucket).CreateIfNotExistsAsync();
                break;
            case "gcs":
            {
                StorageClient c = GcsObjectStore.CreateEmulatorClient("http://127.0.0.1:" + emulatorPort + "/storage/v1/");
                try
                {
                    await c.CreateBucketAsync("soak", Bucket);
                }
                catch (Google.GoogleApiException e) when (e.HttpStatusCode == System.Net.HttpStatusCode.Conflict)
                {
                }
                break;
            }
        }
    }
}
