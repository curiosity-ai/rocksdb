# Cloud cluster soak test (`tools/RocksDb.Managed.Cloud.Soak`)

A multi-hour fault-injection test of `RocksDb.Managed.Cloud` + `RocksDb.Managed.Cloud.Cluster` against each provider's
emulator, through the providers' official SDKs. One orchestrator process per provider runs:

```
                  chaos proxy n0->n1, n1->n0, ... (6, one per direction of every node pair)
     n0 <-------------------------------------------------------> n1 <-----> n2      (TcpClusterNetwork)
      |                                                            |          |
 chaos proxy store-n0                                  store-n1   store-n2           (+ GCS upload proxy)
      \____________________________________________________________|__________/
                                      emulator (moto | Azurite | fake-gcs-server)
```

* **Three node processes** (`soak node`), each a `CloudClusterNode` with its own directory, a bounded 8 MiB local SST
  cache (so evictions and ranged reads happen), 256 KiB memtables (frequent flushes and compactions, so constant
  uploads, MANIFEST rolls and deletes), a 3 s lease, and the TCP transport.
* **Chaos TCP proxies** in front of the object store (one per node) and on every node-to-node link. They inject latency
  and jitter, connection resets on the way up (the request never arrives) and on the way down (the server applied the
  request but the client never hears so: indeterminate outcomes), blackholes (the client hangs until its SDK timeout)
  and refused connections.
* **Checked workload.** Four writers send batches of 1-16 puts and deletes to the leader. Each writer owns a quarter of
  the 8,000 keys, so the order of updates to every key is known. Values carry their key, writer, counter and a
  checksum. The model keeps, for every key, the set of values it may hold:
  * an acknowledged write replaces the set;
  * an indeterminate one (timeout, transport error, `NotLeaderException` with `WriteMayHaveBeenApplied`) adds to it;
  * a rejected one changes nothing.
* **Faults**, one every 5-25 s (each fault is undone before the next):

| Fault | What happens |
|---|---|
| `kill-leader` / `kill-follower` | SIGKILL, restart after 5-30 s |
| `restart-graceful` | SIGTERM (lease released), restart |
| `step-down` | planned hand-over on the leader |
| `partition` | a node (usually the leader) cut off from its peers, by blackhole or refused connections, 5-30 s |
| `store-latency` | 50-800 ms + jitter on the object store for one node or all |
| `store-resets` | 2-25 % of chunks reset, both directions, for one node or all |
| `store-outage` | object store blackholed for one node or all, 3-20 s |
| `peer-latency` | 20-400 ms + jitter on every node-to-node link |
| `kill-majority` | SIGKILL two of three nodes (no quorum), restart |
| `kill-all` | SIGKILL every node (full cluster restart through lease expiry) |

## Checks

* **During the run.** Writers re-read some of their own keys from the leader after every 25 batches. Each value must be
  in the key's set, so no acknowledged write may be lost and no update may come back from the dead. A deposed leader
  that has not noticed yet may serve stale reads, so a mismatch is re-checked for 5 s before it counts. Random reads on
  random nodes must return well-formed values: right checksum and key, and a counter the writer had issued (no corrupted
  or foreign data).
* **At the end.** Faults stop and the cluster is healed. Every key on the leader is checked against the model, and every
  follower must converge to exactly the leader's contents within 2 minutes. The nodes are then stopped gracefully, the
  cloud database is migrated with `CloudMigration.MigrateToLocalAsync` into the last leader's directory (whose WAL holds
  what was not flushed), opened as a plain local database and compared key by key.

## Running

```bash
eval "$(tools/cloud-emulators.sh start)"; tools/cloud-emulators.sh stop   # or just have moto_server / azurite-blob / fake-gcs-server on PATH
dotnet build tools/RocksDb.Managed.Cloud.Soak -c Release
B=tools/RocksDb.Managed.Cloud.Soak/bin/Release/net10.0/RocksDb.Managed.Cloud.Soak
DOTNET_ROOT=~/.dotnet $B run --provider s3    --duration 4h --base-port 20000 --out /data/soak-s3
DOTNET_ROOT=~/.dotnet $B run --provider azure --duration 4h --base-port 21000 --out /data/soak-azure
DOTNET_ROOT=~/.dotnet $B run --provider gcs   --duration 4h --base-port 22000 --out /data/soak-gcs   # FAKE_GCS_SERVER=/path if not on PATH
```

Options: `--seed n` (fault schedule and workload), `--lease-ms` (default 3000). Each run starts its own emulator on the
base port and uses the next ~30 ports. Output: `soak.log` (events, PROGRESS lines every minute, violations),
`node-*.log` (each node's own log), `node-*.out` (anything a node prints to stdout/stderr, such as a runtime crash
message), `emulator.log`, `report.json`. The orchestrator and nodes log through ZLogger with a bounded queue, and child
output is copied as raw bytes in fixed-size chunks, so the soak's own logging cannot grow its memory; an emulator or
node line longer than 1 MiB is reported in `soak.log`. The exit code is 0 only when there were no violations and the final
verification passed.

## Results

### First 4 h run (2026-12-12): failed, fixed

The three providers ran at the same time on one 4-core, 16 GiB machine. No run lost or corrupted data: no check found an
acknowledged write missing or a malformed value. All three failed to finish, though, and each failure was a real bug:

| Run | What happened | Cause | Fix |
|---|---|---|---|
| S3 | After 59 min, two nodes failed to start, again and again, until the end (the third could not win an election alone) | The accept loops of two of the soak's own store proxies had died, leaving their ports listening with full backlogs | Accept loops (proxy and `TcpClusterServer`) survive any accept error; progress lines report accept errors |
| GCS | After 16 min, every node failed to open the cloud database | fake-gcs-server committed a 0-byte `CLOUDMANIFEST` when a reset cut a resumable upload; the database then stood on a broken object | Every write's stored size is checked and a truncated copy is rewritten by compare-and-swap; GCS puts are single-request uploads with a CRC32C; an unreadable lease waits out its timeout |
| Azure | The orchestrator died with `Out of memory.` after 3 h 23 min (4.65 M acknowledged writes, 196 leader changes, no violation) | The machine ran short of memory: three soaks plus the emulators, with no swap. Live heaps measured afterwards were small: orchestrator ~15 MiB, nodes 20-50 MiB | Node processes run with a 512 MiB GC heap limit (a leak now fails in a node's log); progress lines show each process's memory |

A side effect of the GCS fix: fake-gcs-server enforces preconditions on single-request uploads, so the GCS
conditional-write conformance tests now run on the emulator instead of being skipped.

### Second 4 h run (2026-12-13): failed, fixed

Stopped after 41 minutes. The S3 cluster stopped at 32 minutes: every node failed to open the cloud database with
`cloud CURRENT names a missing MANIFEST: e000077/MANIFEST-032086`. Again no acknowledged write was lost, but this
was a real bug in the epoch design:

1. n0 opened epoch 76 (its first file number was 32083) and created MANIFEST-032086.
2. n1 started opening epoch 77 at the same time and read the store before n0's MANIFEST and CURRENT uploads landed.
   n0's fence check had passed because n1 had not committed yet.
3. n1 committed epoch 77, also starting at 32083, then died before its own first CURRENT upload.
4. Every later opener took the newest CURRENT it could find (epoch 76's) and mapped MANIFEST-032086 by number to
   epoch 77, where no such object exists.

Fix: each epoch records the MANIFEST it recovered from and the bytes it read. The database state is the newest epoch's
own CURRENT, or else that recorded base. Anything a superseded writer uploads after the new writer has looked is never
read; it falls in the new epoch's range, so the next writer deletes it as an orphan.
`ACurrentUploadedByAFencedWriterAfterTheNextOneLookedIsIgnored` replays the sequence. Azure and GCS were stopped at the
same time so that all three runs would be on the fixed code. At that point they had 0.80 M and 0.76 M acknowledged
writes, 30 and 28 leader changes, and no violations.

### Third 4 h run (2026-12-13): passed

Code at bbc8e39; seed 21997933. As before, the three providers ran at the same time on one 4-core, 16 GiB machine
with no swap.

| | S3 (moto) | Azure (Azurite) | GCS (fake-gcs-server) |
|---|---|---|---|
| Duration | 4 h 00 m | 4 h 00 m | 4 h 00 m |
| Acknowledged writes | 3,597,442 | 4,417,472 | 4,104,380 |
| Uncertain / rejected writes | 675 / 362 | 656 / 364 | 796 / 319 |
| Leader / follower read checks | 143,870 / 82,342 | 176,689 / 102,541 | 164,154 / 94,902 |
| Leader changes (max term) | 197 (774) | 212 (726) | 195 (992) |
| Longest write gap | 73 s | 38 s | 76 s |
| Faults injected | 498 | 506 | 504 |
| Violations | 0 | 0 | 0 |
| Final verification | passed | passed | passed |

Each run injected about 66 leader kills, 66 follower kills, 33 majority kills, 45 whole-cluster kills, 32 graceful
restarts, 20 step-downs, 60 peer partitions, 42 peer-latency windows and, on the store links, 41 outages, 43
connection-reset windows and 54 latency windows. At the end, the leader held all 8,000 model keys with the expected
values, both followers caught up within 0.1 s, and the database migrated back to a plain local directory matched it key
for key.

The longest write gaps came from majority and whole-cluster kills: no write can be acknowledged until a quorum restarts
and recovers the WAL. Uncertain writes are those whose connection broke before the answer arrived. The checker accepts
either outcome for them, and the final read settles which one happened. Process memory stayed bounded: nodes
130-290 MiB RSS, the orchestrator's heap rising and falling between 30 MiB and 1.1 GiB with no upward trend.

### Fourth 4 h run (2026-12-13): Azure and GCS passed, S3 failed, fixed

Code at f45c8d3, the first run with the writer-open deadline; seed 482075 (Azure) and 482079 (GCS).

| | Azure (Azurite) | GCS (fake-gcs-server) |
|---|---|---|
| Acknowledged writes | 4,079,163 | 3,586,543 |
| Uncertain / rejected writes | 640 / 435 | 780 / 377 |
| Leader / follower read checks | 163,143 / 94,786 | 143,447 / 84,652 |
| Leader changes (max term) | 223 (689) | 204 (1159) |
| Longest write gap | 41 s | 40 s |
| Faults injected | 496 | 493 |
| Violations | 0 | 0 |
| Final verification | passed | passed |

The S3 run failed three times without a single violation, for two different reasons:

- **The orchestrator ran out of file descriptors.** It died twice with the runtime's bare `Out of memory.`, after 1 h 31 m
  and 1 h 54 m. Underneath was descriptor exhaustion: while the S3 emulator was slow, the chaos proxies kept accepting
  connections, and each one held two sockets open while its upstream connect hung. The proxies now cap open connections
  at 256, give up on an upstream connect after 5 s, and re-issue a pending accept every 2 s;
  `TcpClusterServer`'s accept loop got the same re-issue. With that fix the orchestrator held a flat ~220 descriptors.
- **Obsolete SSTs leaked until the cluster could no longer elect a working leader.** The soak's leaders lasted about
  45 s on average, shorter than its 60 s deletion delay. A writer that is killed or replaced loses the deletes it was
  still waiting on, and the next writer never makes them: no MANIFEST lists the files any more, yet they are not
  orphans, since they belong to an older epoch. After 3 h 37 m the bucket held 19,317 SSTs (1.6 GB). Every open listed
  20 pages from the slow emulator, leaders were deposed before they finished opening, and acknowledged writes stopped
  at 695,532. A writer now records the deletes it is waiting on in its epoch's `PENDING-DELETES` object, with how long
  each has already waited, and the next writer picks them up and waits only for the rest of the delay (see "Deletes" in
  the cloud README).

### Fifth 4 h run (2026-12-13): passed

Code at 53b0ddb; seed 28881032 (S3) and 28881040 (Azure, GCS). Same machine as before, all three providers at the same
time.

| | S3 (moto) | Azure (Azurite) | GCS (fake-gcs-server) |
|---|---|---|---|
| Duration | 4 h 00 m | 4 h 00 m | 4 h 00 m |
| Acknowledged writes | 3,287,229 | 3,872,299 | 3,619,896 |
| Uncertain / rejected writes | 794 / 401 | 675 / 388 | 942 / 367 |
| Leader / follower read checks | 131,470 / 75,474 | 154,861 / 89,544 | 144,779 / 83,000 |
| Leader changes (max term) | 200 (838) | 208 (863) | 215 (1111) |
| Longest write gap | 37 s | 35 s | 35 s |
| Faults injected | 489 | 497 | 496 |
| Violations | 0 | 0 | 0 |
| Final verification | passed | passed | passed |

The S3 bucket, sampled every 5 minutes, stayed between 202 and 1,241 objects for the whole run, about 30-75 MiB, and
rose and fell with no upward trend. At the end, every model key matched, followers caught up, and the database migrated
back to a local directory matched key for key on all three providers.

### First 8 h run (2026-12-13): Azure failed, fixed

Code at 53b0ddb. Stopped on all three providers at 3 h 18 m after the Azure run reported data loss: 39 acknowledged
writes were missing at 21:51:50, 61 by the time it was stopped; S3 and GCS had none yet.

Cause: a candidate that had just taken the lease began opening the database as the writer, and its link to the store
was blackholed for 14 s in the middle of that open. Nothing renewed its lease meanwhile, so it expired and another node
legitimately became leader, recovered the WAL and flushed. When the stalled open resumed, it committed a new epoch
without checking the lease. That fenced the real leader and started from its MANIFEST as read before the stall, so the
real leader's later flushes (whose WAL it had already deleted) were lost. The nodes' RocksDB `LOG` files showed the
stalled node finishing its writer open 8 s after the other node became leader.

Fix (6afa445): `CloudStorageOptions.BeforeWriterCommit`, called after every read the new epoch depends on and right
before its conditional CLOUDMANIFEST write. The cluster renews its lease there and abandons the open if the lease is
gone. Because the commit is conditional on the CLOUDMANIFEST version read before the renewal, this needs no timing
assumption. Test: `ClusterTests.ANodeWhoseWriterOpenOutlastsItsLeaseDoesNotFenceTheNextLeader` (fails 3 of 3 without the
hook).

### Second 8 h run (2026-12-13/14): Azure and GCS passed, S3 stalled (soak tool bug), fixed

Code at 6afa445; seed 55318978 (S3) and 55318982 (Azure, GCS).

| | Azure (Azurite) | GCS (fake-gcs-server) |
|---|---|---|
| Duration | 8 h 00 m | 8 h 00 m |
| Acknowledged writes | 7,967,029 | 7,589,387 |
| Uncertain / rejected writes | 1,395 / 811 | 1,751 / 665 |
| Leader / follower read checks | 318,660 / 183,618 | 303,535 / 173,793 |
| Leader changes (max term) | 437 (1582) | 433 (2101) |
| Longest write gap | 44 s | 45 s |
| Faults injected | 996 | 996 |
| Violations | 0 | 0 |
| Final verification | passed | passed |

Faults per run: 150 leader kills, 99 follower kills, 73 majority kills, 74 whole-cluster kills, 57 graceful restarts,
53 step-downs, 109 peer partitions, 78 peer-latency, 79 store outages, 120 store-reset and 104 store-latency windows.

The S3 run had 6.29M acknowledged writes and no violations when, at 7 h 05 m, writes stopped: every node crashed at
startup with "connection reset" while reading the CLOUDMANIFEST. Cause: when one side of a proxied connection closed
(moto answers every request with `Connection: close`), the chaos proxy aborted both sockets with an RST, which discards
bytes the kernel has not yet delivered. Small responses always arrived; the CLOUDMANIFEST had grown to 127 KB (522
epochs) and lost its tail every time. Azurite and fake-gcs-server keep connections open, so they were not affected.
Fixed in 898a6c2: the proxy forwards a clean close as a half-close and closes gracefully once both directions end. The
S3 run was restarted on the fix (see below).

The CLOUDMANIFEST grew by one epoch per leader change and was never trimmed; fixed in eb4d5c1 (epochs the database has no files from are dropped when a writer opens).

### S3 8 h rerun (2026-12-14): passed

Code at 898a6c2 (the chaos-proxy fix; before CLOUDMANIFEST trimming); seed 81382952.

| | S3 (moto) |
|---|---|
| Duration | 8 h 00 m |
| Acknowledged writes | 9,708,622 |
| Uncertain / rejected writes | 2,487 / 921 |
| Leader / follower read checks | 388,364 / 226,295 |
| Leader changes (max term) | 435 (1719) |
| Longest write gap | 54 s |
| Faults injected | 993 |
| Violations | 0 |
| Final verification | passed |

The bucket, sampled every 5 minutes, held 439 to 2,361 objects (33-189 MiB; the peak at 10:05 fell back to about 1,200
within 35 minutes) and ended at 951, with no upward trend. With this, all three providers
have passed 8 h.

### Third 8 h run (2026-12-14): passed, with CLOUDMANIFEST trimming

Code at b720ad7 (CLOUDMANIFEST trimming); seeds 113883645 (S3), 106590933 (Azure), 106590925 (GCS). Azure and GCS
started at 12:25 UTC, S3 at 14:27 UTC (a first S3 start was killed after 1 h with 0 violations because the soak was
launched from a background job that hit its time limit; no fault of the database).

| | S3 (moto) | Azure (Azurite) | GCS (fake-gcs-server) |
|---|---|---|---|
| Duration | 8 h 00 m | 8 h 00 m | 8 h 00 m |
| Acknowledged writes | 7,401,648 | 7,847,528 | 7,654,352 |
| Uncertain / rejected writes | 1,483 / 866 | 1,295 / 802 | 1,553 / 681 |
| Leader / follower read checks | 296,037 / 172,178 | 313,868 / 182,742 | 306,161 / 178,122 |
| Leader changes (max term) | 402 (1591) | 412 (1438) | 399 (1865) |
| Longest write gap | 73 s | 35 s | 32 s |
| Faults injected | 1,006 | 998 | 1,001 |
| Violations | 0 | 0 | 0 |
| Final verification | passed | passed | passed |

The S3 CLOUDMANIFEST, sampled every 5 minutes, stayed between 265 and 779 bytes for all 8 h (539 at the end; 127 KB
after 7 h before the fix). The bucket mostly held 450-1,000 objects; it peaked twice (2,426 at 20:27 and 3,817 /
303 MiB at 21:52) and was back near 1,000 within 30 minutes each time, ending at 1,110.
