# RocksDb.Managed.Cloud.Cluster

Clustering for [`RocksDb.Managed.Cloud`](../RocksDb.Managed.Cloud/README.md): several machines serve **one cloud
database**. One of them, the leader, writes; the others are read replicas; any of them takes over when the leader is
lost, without losing acknowledged writes.

## What moves between nodes (and what does not)

All members read and write the **same object store prefix**, and every node is assumed to have the same access to it.
Nodes never transfer SST, blob or MANIFEST files to each other:

* A follower learns which tables exist from the shared `CURRENT` and `MANIFEST` objects (a few KB). It derives each
  table's object key from its file number and the `CLOUDMANIFEST` epoch table (`{prefix}e000007/000123.sst`): nothing
  is "sent", not even a URL.
* It then reads the tables directly from the object store, either with ranged GETs or by downloading them into its local
  cache, depending on `CloudStorageOptions.LocalCacheCapacityBytes`.
* The only data shipped between nodes is the **WAL tail**: the bytes of the leader's WAL files that are not flushed into
  tables yet (at most a few memtables).

So adding a replica, replacing a machine or failing over costs no bulk data transfer between nodes. A new leader starts
from the object store plus the WAL tail it already holds.

## Usage

```csharp
var options = new CloudClusterOptions
{
    NodeId = "node-a",
    Members = ["node-a", "node-b", "node-c"],
    LocalPath = "/var/lib/orders",
    Cloud = new CloudStorageOptions { Store = new S3ObjectStore(new AmazonS3Client(), "my-bucket"), Prefix = "orders/" },
};
var server = new TcpClusterServer(new IPEndPoint(IPAddress.Any, 7400), application: null);
var network = new TcpClusterNetwork(new Dictionary<string, string> { ["node-b"] = "10.0.0.2:7400", ["node-c"] = "10.0.0.3:7400" },
    requestTimeout: TimeSpan.FromSeconds(3));
await using CloudClusterNode node = await CloudClusterNode.StartAsync(options, network, ct);
server.Attach(node);

if (node.IsLeader) await node.PutAsync(key, value, ct);   // returns once a majority holds the WAL record
byte[]? v = node.Database?.Get(key);                      // reads on any member (followers lag slightly)
```

Any transport works: implement `IClusterNetwork` and route incoming calls to `HandleAppendWalAsync`,
`HandlePrepareAsync` and `HandleReadWalAsync`. `TcpClusterServer`/`TcpClusterNetwork` is a plain binary TCP transport
without authentication, intended for private networks. `InMemoryClusterNetwork` runs everything in one process (tests).

## Protocol

**Lease.** The leader holds `{prefix}cluster/LEASE` and renews it with conditional writes every third of
`LeaseDuration`. Every lease term has exactly one holder. Expiry is judged from local monotonic clocks only, never from
timestamps in the object:

* the holder gives up when it could not renew for 0.8 × the duration;
* others take over only after the lease has not changed for 1.5 × the duration.

A leader that cannot reach a majority of the members for a lease duration releases the lease, so the majority side can
continue. A clean shutdown or `StepDownAsync` also releases it, which lets a follower take over at once.

**Election.** A follower that sees the lease expire becomes a candidate for `term + 1`:

1. It asks every member to **promise** the term and to report its WAL. A member that promises refuses WAL from older
   leaders from then on, and a leader that promises a newer term steps down. The candidate needs a majority of promises.
2. It catches its WAL up from the **most up-to-date** member among those that promised, ranked by the term of the WAL
   it holds, then by WAL position.
3. It takes the lease (compare-and-swap) and opens the database as its writer. That opens a new cloud epoch, which also
   fences the old leader's storage writes. Right before committing the epoch, after every read the epoch is based on,
   it renews the lease once more, and it gives up if the lease was taken over meanwhile. Nothing renews the lease while
   the open runs, and the open can be slow (an object store that stalls). Without this check, a candidate whose open
   outlasted its lease would commit an epoch over the one of the leader that took over, fencing it off and dropping
   whatever that leader had flushed after the candidate's reads. The epoch commit is conditional on the version read
   before the renewal, so a leader elected after the renewal cannot have committed in between.
4. It **flushes** the recovered WAL into the object store before accepting its first write.

**WAL shipping.** The leader ships its WAL files' bytes, as they are written, to every follower. Each follower writes
them at the same offsets into its own database directory. With `WriteAcknowledgement.Majority` (the default), a write
returns once a majority of the members (the leader included) hold its WAL record. Since every new leader first collects
the WAL of a majority, any two majorities share a member, so **an acknowledged write survives the loss of any minority
of members, the leader's disk included**. `WriteAcknowledgement.Leader` acknowledges after the leader's own WAL write, at
lower latency, but can lose the last writes when the leader's machine is lost.

A write that fails is in an **indeterminate** state and may or may not survive a failover, just as with any replicated
database. This covers a timeout and `NotLeaderException` with `WriteMayHaveBeenApplied = true`.
`NotLeaderException` with `WriteMayHaveBeenApplied = false` means the write was never applied.

**Followers** run a secondary instance over their directory. They see what the leader flushed, through the shared
MANIFEST refreshed every `RefreshInterval`, and the shipped WAL tail, applied every `CatchUpInterval`. Their reads are
eventually consistent and lag the leader by about the catch-up interval. When a new term starts, a follower drops the old
leader's WAL (the new leader flushed everything older) and reopens its replica.

## Failure handling

| Failure | Behaviour |
|---|---|
| Leader process killed / machine lost | Lease expires (1.5 × duration); the most up-to-date majority member takes over; acknowledged writes kept |
| Follower lost | Writes continue while a majority is up; the follower catches up from the leader's WAL and the object store when back |
| Majority lost | No leader, writes fail (no split brain); recovers when a majority is back |
| Leader partitioned from the other nodes | Writes fail (no majority); it releases the lease; the majority elects a new leader; when the partition heals, the old leader rejoins as a follower |
| Object store outage / errors | SDK retries; a flush that cannot upload puts the leader's database into background error; the leader steps down and the cluster re-elects once the store is reachable; followers retry their refreshes |
| Two candidates at once | Promises and the lease compare-and-swap leave at most one leader per term |
| Candidate stalled while opening as the writer (store stalls, process paused) | Its lease runs out and another node takes over; when the open resumes, the lease renewal before the epoch commit fails and it continues as a follower |
| Zombie leader (paused, then resumes) | Its lease renewal fails, its storage writes are fenced by the newer epoch, members that promised a newer term refuse its WAL |

## Configuration notes

* `LeaseDuration` (default 10 s) trades failover time against tolerance of pauses and slow object store requests.
* `FileDeletionDelay` (default 5 min) keeps obsolete objects around for followers still reading older versions.
* WAL recycling, `ManualWalFlush`, WAL archiving and a separate `WalDir` are refused: the WAL files are shipped as they are.
* All members must run the same version of this layer (the protocol is not versioned).

## Tests and soak

`tests/RocksDb.Managed.Cloud.Tests/ClusterTests.cs` covers election, follower reads, failover without loss of
acknowledged writes, planned hand-over, an isolated leader and failover over TCP. `tools/RocksDb.Managed.Cloud.Soak`
runs three node processes against each provider's emulator for hours. It uses SIGKILL and SIGTERM restarts, partitions,
quorum loss, full-cluster kills, object store latency, resets and outages, and a checked workload. See
[docs/cloud-soak.md](../../docs/cloud-soak.md).
