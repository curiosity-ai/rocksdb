# RocksDb.Managed.Cloud

Cloud storage for `RocksDb.Managed`: a database whose **SST, blob, OPTIONS, MANIFEST, CURRENT and IDENTITY files live
in an object store** (Amazon S3 or any S3-compatible store, Azure Blob Storage, Google Cloud Storage), while the **WAL,
LOCK and info LOG stay on local disk**. Losing the machine loses at most what is only in the local WAL. A new machine
opens the database from the object store alone, and read replicas share the same objects without copying them
(see [`RocksDb.Managed.Cloud.Cluster`](../RocksDb.Managed.Cloud.Cluster/README.md)).

| Package | Store | SDK |
|---|---|---|
| `RocksDb.Managed.Cloud` | the file system, migration, `IObjectStore`, `InMemoryObjectStore` | none |
| `RocksDb.Managed.Cloud.S3` | `S3ObjectStore` | `AWSSDK.S3` (official) |
| `RocksDb.Managed.Cloud.Azure` | `AzureBlobObjectStore` | `Azure.Storage.Blobs` (official) |
| `RocksDb.Managed.Cloud.Gcs` | `GcsObjectStore` | `Google.Cloud.Storage.V1` (official) |

Credentials, regions, retries and endpoints come from the SDK client you pass in, so each provider's standard
credential chain applies (AWS profiles, SSO and instance roles; `DefaultAzureCredential`; Application Default
Credentials).

## Quick start

```csharp
using Amazon.S3;
using RocksDb.Managed.Cloud;
using RocksDb.Managed.Cloud.S3;

var cloud = new CloudStorageOptions
{
    Store = new S3ObjectStore(new AmazonS3Client(), "my-bucket"),
    Prefix = "orders/",                       // the database's "directory" in the bucket
};
await using CloudDatabase cdb = await CloudDatabase.OpenAsync("/var/lib/orders", cloud,
    new DbOptions { CreateIfMissing = true }, ct);
RocksDatabase db = cdb.Database;              // the ordinary API from here on
await db.PutAsync(key, value);
```

Azure: `new AzureBlobObjectStore(new BlobContainerClient(connectionString, "container"))`.
GCS: `new GcsObjectStore(StorageClient.Create(), "bucket")`.

## Design

### Which file goes where

| File | Where | When it is uploaded |
|---|---|---|
| `*.sst`, `*.blob`, `OPTIONS-*` | object store, plus an optional local copy | In the background as soon as the database closes the file (flush/compaction output, ingestion, OPTIONS rename) |
| `MANIFEST-*` | object store, plus a local copy | Whole object on every MANIFEST sync, **after** an upload barrier |
| `CURRENT` | object store (per epoch), plus a local copy | When the database switches MANIFEST |
| `IDENTITY` | object store, plus a local copy | Once, at creation |
| `*.log` (WAL), `LOCK`, `LOG*`, temp files, subdirectories | local only | never |

The local directory is always a **regular RocksDB directory** with the same file names. That makes migration in both
directions a copy operation (see below) and lets standard tools inspect it.

### Write path and consistency

A flush or compaction writes its SST files locally, and each upload starts the moment the file is closed. Compactions
therefore keep producing output while earlier outputs upload, up to `MaxConcurrentUploads` uploads at once; large files
use multipart or parallel block uploads. Before a MANIFEST sync uploads the MANIFEST, it waits for every upload started
before it (the **upload barrier**). So **the MANIFEST in the object store never names a file that is not there**, and a
crash at any point leaves a consistent cloud database. A failed upload is retried once by the barrier; if it fails again,
the MANIFEST sync fails. That puts the database into its normal background-error state, exactly like a local disk error.
Nothing is lost: the WAL is local and the cloud MANIFEST never named the missing file.

Object stores cannot append, so every MANIFEST sync re-uploads the whole MANIFEST. `CloudStorageOptions.MaxManifestFileSize`
(default 4 MiB) caps `DbOptions.MaxManifestFileSize`, so the database rolls over to a fresh, compact MANIFEST before these
uploads become large. MANIFEST syncs happen per flush/compaction, never per user write.

### Epochs and fencing (`CLOUDMANIFEST`)

```
{prefix}CLOUDMANIFEST          epochs: [{epoch, firstFileNumber, writer, created, baseManifest, baseEpoch, baseManifestSize}], JSON
{prefix}IDENTITY
{prefix}e000007/CURRENT        written by the writer of epoch 7
{prefix}e000007/000123.sst     file 123 was created by epoch 7 (also MANIFEST-*, OPTIONS-*, *.blob)
{prefix}cluster/               reserved for the cluster layer (leader lease)
```

Every writer that opens the database appends an **epoch** to the `CLOUDMANIFEST` with a conditional write (S3/Azure
`If-Match` on the ETag, GCS `ifGenerationMatch`). That epoch owns all file numbers from the database's next file number
onwards, and the writer stores its files under its own key prefix. As a result:

* a file number always maps to exactly one object key, so an older writer that is still running (a "zombie") can never
  overwrite a newer writer's file, even when both pick the same file number;
* two writers can never open the same database: the second compare-and-swap fails with `Busy`;
* a writer checks that its epoch is still the newest before every MANIFEST/CURRENT upload and before deleting objects.
  A superseded writer's next flush fails (`IsFenced`) instead of reporting data as durable that nobody would ever read,
  and it never deletes a file the new writer uses.

The fence check and the upload it guards are two requests, so a superseded writer can still land a MANIFEST or CURRENT
upload just after the new writer read the store. Each epoch therefore records the MANIFEST its writer recovered from and
how many bytes of it it read (`baseManifest`, `baseEpoch`, `baseManifestSize`). Readers and writers open the newest
epoch's own CURRENT, or, until it has uploaded one, exactly that base: a CURRENT or MANIFEST records uploaded late by a
superseded writer belong to a lineage that lost and are never read (found by the soak test).

A new epoch drops everything its predecessor writes after the new writer's reads, so opening a writer must be
something only the rightful writer does. `CloudStorageOptions.BeforeWriterCommit` runs right before the epoch commit,
after those reads, and can abort the open. The cluster layer uses it to renew its leader lease there, so a node that
lost the lease while its open was stalled cannot fence off the leader that took over. Because the commit is conditional
on the `CLOUDMANIFEST` version read before the hook, a check that succeeds in the hook cannot be overtaken by a writer
that commits in between.

Objects that no epoch can reference any more (for example a zombie's outputs) are deleted when the next writer opens
the database (`DeleteOrphansOnOpen`).

The `CLOUDMANIFEST` does not grow with every writer open: when a writer commits its epoch, it drops every epoch that
created none of the files its starting state still uses (tables, blob files, the MANIFEST, OPTIONS). Live files keep
mapping to the same epoch, because dropping an epoch only widens the range of the one before it. Whatever is left under
a dropped epoch's prefix (files that were already obsolete, its CURRENT) becomes an orphan and is deleted after
`FileDeletionDelay`. A reader that refreshes keeps the epochs it already knew, so the files of the state it has open
still resolve. `Statistics.EpochsRemoved` counts the epochs an open dropped. The list therefore holds the epochs the
database still has files from: a handful once compaction has rewritten older files, instead of one entry per failover.

### Reads and the local cache

`LocalCacheCapacityBytes` controls the local copies of SST and blob files:

* `-1` (default): keep every file locally. The object store is the durable copy, and reads never touch the network once
  a file is local. Files are downloaded on first open, for example on a new machine.
* `> 0`: a bounded cache. Files that are closed and already uploaded are evicted least recently used first. A file that
  does not fit is read remotely.
* `0`: no local copies. Every block-cache miss is a ranged GET.

Remote reads go through the database's block cache, and compaction inputs through the table reader's readahead, so
sequential scans issue large range requests. Readers (read-only or secondary instances) fetch the newest CURRENT and
the new tail of the MANIFEST on `RefreshAsync`, extending the local MANIFEST in place so that a secondary instance can
keep tailing it.

### Deletes

Obsolete files are deleted locally at once, and from the object store after `FileDeletionDelay` (default immediately;
the cluster layer uses 5 minutes) so that replicas still reading an older version can finish. Readers never delete
anything.

The delay also protects a new writer's starting point. A superseded writer may still finish a compaction and delete its
inputs, and its fence check only fails once the new epoch is committed. A file it can delete became obsolete after the
new writer started reading the store (otherwise the new writer's base MANIFEST would not name it), and is deleted no
earlier than `FileDeletionDelay` after that. So a writer open must commit its epoch within half of `FileDeletionDelay`
of its first read, timed on a monotonic clock that keeps counting through machine suspend (`CLOCK_BOOTTIME` on Linux).
An open that takes longer starts over with fresh reads (`Statistics.WriterOpenRestarts`); after three tries it fails
with `TimedOut` without committing anything. The bound applies when `FileDeletionDelay` is at least 30 s
(`MinDeletionDelayForOpenDeadline`). With a shorter or zero delay a writer open that takes longer than the delay
gives no such guarantee, so use a delay of at least 30 s whenever a previous writer may still be running.

Waiting deletes survive a writer that dies. The writer keeps the list of its waiting deletes, each with how long it has
waited, in `eNNNNNN/PENDING-DELETES` (rewritten at most every `FileDeletionDelay / 10`, between 1 s and 30 s, and on close).
The next writer reads its base epoch's list before the base MANIFEST and, for each file its own open finds obsolete,
waits only for the rest of the delay (`Statistics.ResumedDeletes`). Ages are elapsed times measured by each process, so
no clocks are compared between machines. Without this, writers that each lived shorter than the delay (a crash-looping
cluster) would never delete anything, and every open would list an ever larger store.

## Migration (both directions)

```csharp
// A closed local database becomes a cloud database in place. Its WAL stays, so nothing needs flushing.
await CloudMigration.MigrateToCloudAsync("/var/lib/orders", cloud, ct);
await using var cdb = await CloudDatabase.OpenAsync("/var/lib/orders", cloud, options, ct);

// A running local database: point-in-time copy (memtables are flushed first) into an empty prefix.
await CloudMigration.CopyToCloudAsync(db, cloud, ct);

// Back: a cloud database becomes a plain local database. Live files are downloaded; files already present with the
// right size are kept. Run it on the cloud database's own (closed) directory to keep its WAL, or on an empty directory.
await CloudMigration.MigrateToLocalAsync(cloud, "/var/lib/orders", ct);
await using var local = await RocksDatabase.OpenAsync("/var/lib/orders", options);   // native RocksDB opens it too

await CloudMigration.DestroyAsync(cloud, ct);   // delete the cloud copy once it is no longer needed
```

A migration that fails part-way can simply be run again. The cloud database only exists once its `CLOUDMANIFEST` is
written, which is the last step, and files that were already transferred are skipped. A running cloud database can also
be copied to a local directory with `CreateCheckpointAsync`, which reads through the cloud file system.

## Requirements on the object store

Read-after-write consistency per key (S3, Azure and GCS all provide it), conditional writes (create-only and
compare-and-swap on the version tag), ranged GETs and prefix listing. `ObjectStoreConformance` in the tests checks
exactly this contract for every provider. Implement `IObjectStore` to add another store.

## Constraints

* `DbOptions.DbPaths` is not supported: every table file lives in the database directory.
* The WAL directory may be anywhere local (`WalDir`).
* One writer per prefix at a time (enforced). Run any number of readers.
* Every MANIFEST sync costs one HEAD (fencing check) and one PUT.

## Testing

`tests/RocksDb.Managed.Cloud.Tests` runs the conformance suite and the end-to-end scenarios against the in-memory store,
and against the emulators when their endpoints are set (`eval "$(tools/cloud-emulators.sh start)"`): moto or MinIO for
S3, Azurite for Azure, fake-gcs-server for GCS. See [docs/testing.md](../../docs/testing.md) and, for the multi-hour
fault-injection soak, [docs/cloud-soak.md](../../docs/cloud-soak.md).
