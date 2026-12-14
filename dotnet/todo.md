# RocksDB.Managed — progress tracker

Legend: `[ ]` todo, `[~]` in progress, `[x]` done. Each item names the C++ source it ports.

## Phase 0 — Setup
- [x] Disable upstream CI (`.github/workflows/*.yml` → `.yml.disabled`, `.lgtm.yml.disabled`)
- [x] `dotnet/` skeleton: global.json, Directory.Build.props (net10.0;net11.0), central packages, slnx
- [x] Projects: library, unit tests (MSTest), compat tests (native RocksDB via `RocksDB` NuGet), benchmarks (BenchmarkDotNet)
- [x] Review rocksdb-sharp high-level API → design table in CLAUDE.md
- [x] Foundation: `Core/Status.cs`, `Util/Coding.cs`, `Util/Crc32C.cs`, `Db/DbFormat.cs`, `Util/PooledBufferWriter.cs`
- [x] Verify the native `RocksDB` NuGet package loads in the compat test project (smoke test)

## Phase 1 — Persistent formats (parallel)
### A. WAL + WriteBatch  `[x] merged (b001a9c)`
- [x] `Wal/LogFormat`, `LogWriter` (sync/async, legacy+recyclable, zstd WAL compression), `LogReader` (recovery modes, predecessor WAL info, UnmarkEof tailing)
- [x] WAL metadata records: compression type, user-defined timestamp size, predecessor WAL info
- [x] `Db/WriteBatch` (byte-identical rep, pooled `Rent()`, save points, max bytes), `WriteBatchReader` ref struct, `IWriteBatchHandler` (struct, no boxing)
- [x] Compat: rep bytes == native; parse `GetUpdatesSince`; read native WALs (plain/recyclable/zstd); native replays managed-written WALs
- [x] `FragmentBufferedReader` (tolerant tailing reader for replication)
- [ ] XXH3 per-record checksum, WAL termination point, protection info, timestamps, structured `PutEntity`
- [ ] Public API: `ColumnFamily` object instead of `uint cfId`

### B. Block-based table (SST)  `[x] merged (082f9f0)`
- [x] `BlockBuilder`, `Block` (ref-counted pooled), `BlockIter` (data/index/meta, SeekForGet via hash index), `DataBlockHashIndex`
- [x] `BlockHandle`, `Footer` (fv 2..7, all checksum types, context checksum), `BlockChecksum`, `BlockFetcher`
- [x] Index: binary search (+delta-encoded values, first-key index); partitioned index read-only
- [x] Metaindex + properties (match native incl. compression name/options), range-del block
- [x] `BlockBasedTableBuilder` (sync/async, external SST mode for ingestion), `BlockBasedTableReader` (+Get visitor for merge chains), `BlockBasedTableIterator`
- [x] Compat: native SstFileWriter/flush → managed read (fv2..7 × 5 checksums, partitioned index); managed → native ingest
- [x] format_version 8 read+write (common key prefix, delta escape, metaindex gap) — byte-identical to native
- [x] Prefix extractor + prefix seek/filters, partitioned index+filters (write/read, byte-identical), optimize_filters_for_memory (bloom byte-identical; ribbon may differ by 16 B with glibc heap state), dictionary compression (zstd byte-identical; zlib/lz4hc dict write deviations)
- [ ] Parallel compression, memtable prefix bloom, hash index, UDT, property collectors
- [x] Integration: InternalKeyComparator/separators, Util.Hash, level-aware filter builders — index & data blocks byte-identical to native SstFileWriter (fv2..8)
- [x] Compat with snappy/lz4/lz4hc/zstd/zlib and bloom/ribbon filters both directions
- [x] `Db/TableFactory`: options model → TableFormatOptions/TableBuilderOptions/reader options, filter policy ids, per-level compression
- [ ] Separated key/value data blocks, uniform block hint, super_block_alignment writing, dictionary compression

### C. Hashing, filters, compression  `[x] merged (cffc808)`
- [x] Hashes: `Hash()`, BloomHash, XXPH3-based `Hash64`/`GetSliceHash64` (RocksDB's frozen pre-release XXH3 — NOT System.IO.Hashing.XxHash3), Hash128/Hash2x64, checksum wrappers
- [x] Filters: FastLocalBloom, legacy Bloom, Standard128Ribbon builder+reader; byte-identical to native for fv4/5/6 + ribbon hybrid
- [x] `optimize_filters_for_memory` rounding on build side
- [x] Partitioned filters (reader) — with stream B's table reader
- [x] Compression: Snappy, LZ4/LZ4HC, ZSTD (pooled ctx), Zlib (raw deflate, <=16KiB blocks); BZip2/Xpress NotSupported
- [x] Managed-compressed blocks readable natively (managed SST → native ingest)
- [x] Dictionary compression
- Note: `FilterPolicy.CreateBuilder(in FilterBuildingContext)` added (level/flush aware, needed for ribbon `bloom_before_level`) — table builder must call it

### D. Version metadata & files  `[x] merged (2d9abdd)`
- [x] `Db/FileNames` (builders, TryParseFileName, CURRENT/IDENTITY helpers)
- [x] `VersionEdit` encode/decode, all tags in this tree; byte-identical re-encode of native MANIFEST records
- [x] `ManifestReader`/`ManifestReplayer` (atomic groups, CF add/drop, WALs) → `RecoveredVersionState`; `ManifestWriter` (native opens managed-written MANIFEST)
- [x] Options model (`DbOptions`, `ColumnFamilyOptions`, `BlockBasedTableOptions`, `ReadOptions`, `WriteOptions`, ...) + `OptionsFile` parse/serialize, native loads our OPTIONS
- [x] `ManifestLogReader/Writer` over Wal.LogReader/LogWriter
- [ ] Comparator/num_levels validation on replay, UDT boundary padding, point-in-time/best-efforts recovery
- [x] Type `compaction_options_universal/fifo`, `block_cache` etc. (kept as raw strings)
- [ ] `ReadOptions.Snapshot`; a named static for sync writes (e.g. `WriteOptions.SyncWrites`)

### E. Memtable  `[x] merged (2fb2ccb)`
- [x] Bytewise/ReverseBytewise (+u64ts) comparators with exact separator/successor ports; `ComparatorKind` fast path
- [x] `InternalKeyComparator`, `InternalKey`, `LookupKey` (stackalloc), `IterKey`
- [x] `Arena`/`ConcurrentArena` on pinned-object-heap slabs, pooled (cap 256MB)
- [x] `InlineSkipList<TComparer>` (struct comparer, lock-free reads, CAS concurrent insert)
- [x] `MemTable`: add/concurrent add, get (merge operand collection), iterator, range tombstones + fragmenter, flush triggers
- [ ] Memtable extras: bloom filter, in-place updates, insert hints, protection bytes, wide columns/blob, read callback
- [ ] `MemTableList` (immutable memtables), snapshot-striped tombstone fragmenter
- [x] Index separators byte-identical to native index blocks
- [x] Renamed `Db.ValueType` → `Db.EntryType` (clashed with `System.ValueType`)

### F. Infrastructure  `[x] merged (8d7a3d0)`
- [x] `LocalFileSystem` hardened: pooled growing write buffer, fdatasync, dir fsync, fallocate, direct I/O (Linux), OFD LOCK interoperating with native RocksDB; `MemoryFileSystem` with crash simulation; `FilePrefetchBuffer`
- [x] Block cache: sharded LRU (+priority pools, strict capacity) and HyperClock; `OffsetableCacheKey`; `CachedBlock` ref-counted handles — recommendation: HyperClock default
- [x] db_bench-style runner (`-- dbbench --engine native ...`) + `IKeyValueEngine`; native baseline recorded below
- [x] Block cache wired into `BlockBasedTableReader` (parsed blocks cached, index/filter high priority, per-file OffsetableCacheKey, stats) — see docs/perf.md
- [ ] Rate limiter implementation; hard links (Checkpoint); non-blocking SyncAsync; auto-resizing HyperClock

Native baseline (200k ops, 16B key / 100B value, shared noisy 4-core box): fillseq 3.9–9.1 µs/op, fillrandom 7.1–8.0, readrandom memtable 4.8, readrandom SST 15.4, readmissing 4.0.

## Phase 2 — DB core
Contracts added: `Db/Iterators/InternalIterator.cs`, `Db/MergeOperator.cs` (+`MergeOperands`), `Db/ITableCache.cs`.
Wave 2a agents: S = DB spine (open/recover, VersionSet, write path, Get, flush, CFs, snapshots, TableCache);
I = iterators + merge (MergingIterator, LevelIterator, DBIter, MergeHelper, range-del aggregation);
P = perf + block cache wiring (Table/, Cache/, Memtable/, Util/).

- [x] `RocksDatabase.Open/OpenAsync`: create (IDENTITY/MANIFEST/CURRENT/OPTIONS/LOCK), recover (MANIFEST + WAL replay, all recovery modes, flush on recovery), obsolete file deletion
- [x] Column families (create/drop/list, per-CF memtables/versions, CF-aware WAL replay)
- [x] Write path: async group commit (`WriteThread`, pooled ValueTask sources, sync callers lead on own thread), memtable switch, max_write_buffer_number stall
- [x] Read path: memtable → imm → L0 → Ln with snapshots, range tombstones, merges; TryGet/Get callback/GetPooled/MultiGet + async
- [x] Flush: background flush jobs, L0 build with tombstones + unique ids, MANIFEST rollover; `FlushAsync`
- [x] Snapshots, GetProperty subset, GetLiveFilesMetadata, NewIterator via DbIteratorFactory
- [x] Compat: native→managed→native and managed→native→managed round trips with CFs/merges/range deletes/WAL-only data
- [x] Block cache passed to readers: `BlockBasedTableOptions.BlockCache` or DB-wide default 32 MiB HyperClock shared across CFs
- [ ] Shared bounded table cache across CFs
- [ ] Concurrent memtable insert, pipelined write, `max_total_wal_size`, lazy WAL sync on rotation
- [ ] Read-only open, custom comparators, KeyMayExist, WAL tracking in MANIFEST, keep dropped CF readable while handle alive
- [x] Iterators: MergingIterator, LevelIterator, DBIter, public `Iterator` (+foreach, ScanAsync), `DbIteratorFactory` — matches native exactly on multi-level DB with snapshots/bounds
- [ ] Iterators: range tombstones in heap (skip deleted ranges), prefix seek, async reverse movement, blob/wide columns
- [x] Merge: `MergeHelper` (TimedFullMerge, MergeUntil), `UInt64AddOperator`, `StringAppendOperator`; `RangeDelAggregator` (read + compaction w/ snapshot stripes); `CompactionFilter` contract
- [x] Compaction: leveled (dynamic level bytes, all compaction pris, trivial move, intra-L0, TTL/periodic), CompactionIterator, CompactionJob, scheduling, write stalls + delayed-write token bucket, CompactRange/WaitForCompact, compaction filters (+TTL), universal (size-amp/ratio/count), FIFO (TTL/size/intra-L0)
- [x] Compat: managed-compacted DB valid & readable natively, native multi-level DB compacted by managed, randomized differential vs native
- [ ] Compaction gaps: subcompactions, async input reads, compensated size (deletion boost), bottommost files marked for compaction, persist round-robin cursors, universal periodic/delete-triggered/incremental, FIFO temperature/kv-ratio, persist universal/fifo options to OPTIONS, CompactFiles, drop CF waits for running compaction
- [x] Range deletions (DeleteRange) end-to-end (memtable, flush, SST, Get, iterators)
- [x] Single delete (read path)
- [x] TTL value format + `TtlDatabase` (compatible with native OpenWithTtl)
- [ ] Wire `TtlCompactionFilter` into compaction; TTL iterator wrapper
- [x] Bug: small WriteBufferSize with default ArenaBlockSize (fixed: default 0 → derived like upstream)
- [x] GetLiveFilesMetadata
- [x] GetUpdatesSince (`TransactionLogIterator`, `TailUpdatesAsync` signalled by write path, WAL archival, FragmentBufferedLogReader) — identical sequences/bytes to native both ways
- [x] Checkpoint (hard links via `IFileSystem.LinkFile`), Disable/EnableFileDeletions, GetLiveFiles, GetSortedWalFiles, FlushWal/SyncWal
- [x] SstFileWriter public API + IngestExternalFiles (level picking, global seqno in MANIFEST) — compat both ways
- [x] Replication round trip (checkpoint + tail into managed and native replicas)
- [ ] Ingestion: WriteGlobalSeqno, IngestBehind, overlapping files in one call, running-compaction checks
- [x] Ported rocksdb-sharp Replication/ + Switchover/ + Cluster/ (Raft) into `src/RocksDb.Managed.Replication` (transport-agnostic, no polling, pooled WalBatch, IFileSystem-aware) + `src/RocksDb.Managed.Replication.MagicOnion` (gRPC) + `samples/` — 30 tests incl. gRPC on localhost and a native replica
- [ ] Replication (partition tests: done, see Cluster soak); handoff hold: was 60–220 ms, now 5–6 ms median / 10–20 ms max in process and over gRPC on loopback (re-measured 2026-11-12, `switchover` benchmark; README "Switchover cost"); replication benchmarks
- [x] Read-only and secondary open (+TryCatchUpWithPrimary over a live native primary)
- [ ] Secondary: tail MANIFEST incrementally instead of re-reading
- [x] GetProperty (subset)
- [x] Statistics

First managed vs native db_bench (200k ops, 16B/100B, shared box; managed has no block cache yet):
| benchmark | native µs/op | managed µs/op | managed alloc/op |
|---|---|---|---|
| fillseq | 4.06 | 3.31 | 0 steady (arena warmup) |
| fillrandom | 6.22 | 4.75 | 0 |
| readrandom (memtable) | 4.19 | 2.80 | 0 |
| readrandom (after flush) | 6.90 | 4.92 | ~3 B (table open) |
| flush | 214 ms | 398 ms | |

With block cache (8 MiB both engines, 200k ops, data > cache):
| benchmark | native µs/op | managed µs/op | managed alloc/op |
|---|---|---|---|
| fillrandom | 8.37 | 5.80 | ~0 steady |
| flush | 210 ms | 470 ms | 6 MB/flush |
| readrandom (SST, cache misses) | 7.74 | 6.69 | 44 B (cache-miss path) |

Perf follow-ups: flush is ~2x slower than native and allocates 6 MB; cache-miss read path allocates ~44 B/op;
HyperClock slots as array-of-structs; single-threaded cached table Get +18% vs plain dictionary.

With compaction (1M ops, 16B/100B, 4MB write buffer, no compression, shared box):
| | native µs/op | managed µs/op | managed alloc/op |
|---|---|---|---|
| fillrandom | 7.12 | 4.06 | 35 B (per-file, not per-key) |
| readrandom | 15.08 | 8.26 | 8.8 B |
| overwrite | 6.26 | 3.72 | 75 B |
Write-amp: fill 3.42 native vs 3.24 managed; overwrite 4.12 vs 4.17.

## Phase 3 — Compat + performance
Remaining-gap wave (agents running):
- [x] WritePrepared / WriteUnprepared (commit cache, prepared heap, read callbacks, SnapshotChecker in compaction, recovery; WAL byte-identical and mutual recovery with native 11.12 under both policies). Gaps: two_write_queues, commit-time batches
- [x] Blob direct write + V2 entity blob columns + FilterV3 on entities (compat both ways with native 11.12, which supports both); optimistic txn + UDT = upstream parity (cited); remaining UDT txn overloads done
- [x] Audit #3: `docs/validation-coverage.md` covers all 220 source files (172 line-by-line across audits, 48 managed-only design-reviewed); fixed FIFO TTL newest-key-time, WAL checksum always verified, compaction_options_fifo/universal persisted + SetOptions, blob GC ranges, TTL 2038
- [x] rocksdb-sharp: real linux-x64 glibc CI build with all codecs: exports only rocksdb_* (1772), loader preload not required, all native/managed tests pass (PR #98). arm64/musl/jemalloc not built locally (same flags)
- [x] Audit #3 deviations ported: universal (full picker port: periodic, delete-triggered/marked files, max_read_amp, incremental, compression_size_percent), FIFO (max_data_files_size, kv-ratio, temperature in MANIFEST), output cutting (TTL, SstPartitioner + fixed-prefix, round-robin, upper bound), memtable first-insert time, HyperClock eviction cap/clamp, LRU charge, WAL iterator NotFound on gaps. Universal + FIFO lock-step parity with native (write-amp 3.201 vs 3.202, 4.408 vs 4.408)
- [ ] Left: read-triggered compaction (needs read sampling), reduce_file_locking, preclude_last_level_data_seconds; partition-straddle preselection in CompactRange
- [x] Final benchmarks (`bench/results/2026-11-02-final-warm-r5.md`, `-final-bdn.md`): REPEATS=5 warm, medians + 95% bootstrap CIs.
  Geomean time vs C native over 112 matrix benchmarks: managed 0.66x [0.64-0.67], managed-async 0.68x, rocksdb-sharp 1.03x;
  compaction-heavy managed 0.58x. Known slow spots: 4-thread sync fillrandom/overwrite (1.04-1.81x; async 0.75-1.03x), 4-thread
  readmissing with 100 B values (1.4-3.0x). BDN vs rocksdb-sharp: 0.21-0.60x, hot paths allocation-free.
- [x] Fixed close/background-flush race found by the benchmark warm-up (purge after a flush could run after close and delete a
  new DB's MANIFEST in the same directory).
- [x] Perf: 4-thread sync random writes and 4-thread readmissing (see Remaining gaps)
Final completeness wave (all merged):
- [x] Integrated BlobDB: blob file format/builder/reader/cache/GC, versions & MANIFEST, Get/MultiGet/iterators/merges, checkpoint/GetLiveFiles; blob files byte-identical to native; native↔managed both ways; blob dbbench (`results/2026-11-02-vm-blob.md`: managed 0.55x C)
- [x] Blob: zlib >16 KiB (16 KiB independent chunks; readable by native), blob readers bounded by max_open_files; forced GC universal/FIFO = parity (upstream leveled-only)
- [x] Blob gaps: V2 entity blob columns (native 11.12 never writes them), blob direct write
- [x] Background errors: ErrorHandler (severity maps, soft/hard/fatal, auto-resume, retryable IO errors, new MANIFEST/WAL on recovery), `Resume()`, `EventListener`; BackupEngine + BackupEngineReadOnly (native-identical layout & meta; incremental backups across engines)
- [ ] Backup/error gaps: SstFileManager (no-space auto recovery), atomic WAL-error recovery edits, exclude_files_callback, parallel copies; native-under-.NET-11 empty backup meta FIXED: librocksdb.so (NuGet) statically links libstdc++ but exports std:: symbols; the .NET 11 apphost doesn't load libstdc++.so.6 globally → std::bad_cast on numeric stream writes inside native. Tests/bench preload libstdc++ (`tests/Shared/NativeStdCxxPreload.cs`). NOTE: affects any rocksdb-sharp app hosted by a .NET 11 apphost
- [x] User-defined timestamps (persisted mode): timestamped writes/WriteBatch (byte-identical), Get/MultiGet/iterators (+IterStartTs), filters on key w/o ts, ts min/max properties, full_history_ts_low GC + MANIFEST; compat both ways incl. blob values with timestamps; round-trip scenario
- [x] UDT range deletions (native timestamped range tombstones read correctly; flush/compaction/full_history_ts_low; fixed snapshot×timestamp point lookup), SstFileWriter with timestamps + ingestion
- [x] UDT completion: persist_user_defined_timestamps=false (strip/pad, flush postponement, MANIFEST boundaries, toggling on reopen; compat both ways), UDT in WBWI + WriteCommitted transactions (commit ts, validation, 2PC commit-with-ts recovery; compat both ways), truly async timestamped Get/MultiGet
- [x] UDT leftovers: optimistic txn with UDT (upstream refuses too), do_validate=false GetForUpdate overloads, write_batch_track_timestamp_size
- [x] Fixed flaky `PrefixSameAsStartMatchesModel` (forced bottommost compaction for a deterministic LSM shape)
- [x] Perf #3: flush WAL-on 2.31x → 1.19x native (WAL writeback during switch), no large per-file allocations (59.6 → 5.5 B/put, no gen2 GCs), first-run AggressiveOptimization on per-entry paths; steady-state flush/compaction ≤ native; compaction-heavy config managed 0.62x native geomean (`results/2026-11-02-vm-perf3*.md`)
- [x] Compaction picking parity: root causes were flush keeping hidden versions (now applies upstream rule A per snapshot stripe) and max output size cap (2x target above bottommost). Lock-step harness: all 60 LSM shapes and compaction sequence identical to native; write-amp 4.321 vs 4.322. Compat test `CompactionPickerParityTests`
- [x] Re-measured 2026-11-12 (compaction-heavy config, 5 reps, idle VM): waitforcompaction 0.70 s native / 0.79 s managed (medians), 0 pending compaction bytes at the end for both, write-amp 4.35 / 4.12 while managed fills 1.5x faster (`bench/results/2026-11-12-compaction-r5.md`); L0 count during the fill not sampled
- [x] Fixed secondary/WAL tailing lag at block-aligned EOF (also likely cause of an intermittent replication-test failure: 15/15 clean runs after the fix) and missing-dir open error (InvalidArgument)
- [x] Final verification (both TFMs): unit 886, compat 227, replication 30, round-trip 40 (+1 long), QuickStart 26/26, C bench builds. Fixed last flaky test (EventListenerTests: recorder used two unsynchronized queues; 20/20 after fix)
- [x] Bench warm-up: `--warmup` (default on, all 3 legs) runs every workload + 64 flush/compaction cycles on a throwaway DB, waits for JIT quiescence; per-benchmark JIT counts in reports (managed: median 161 → 0 methods during measurement). Warm three-way geomean vs C: managed 0.50–0.81x, managed-async 0.48–0.73x, rocksdb-sharp 0.89–1.19x (`bench/results/2026-11-02-vm-warm*.md`)
- [ ] Compaction-heavy fills still JIT 40–630 methods while timed (LSM shapes not reached by warm-up); LZ4 1 KiB flush 1.04–1.21x C (K4os encoder)
- [ ] First flush/compaction in a fresh process 1.4–1.64x native (JIT warm-up; affects cold-start only); LZ4 flushes 2.5x (K4os JIT/unoptimized) — consider ReadyToRun guidance or a faster LZ4 path
- [x] Features: WriteBatchWithIndex (+BaseDeltaIterator; transactions now use it), SetOptions/SetDBOptions (+typed), custom comparators e2e (+MANIFEST comparator/num_levels validation), KeyMayExist/GetApproximateSizes/memtable stats/int+map properties/table properties, Statistics (all upstream tickers/histograms, native ToString), info LOG (+rotation), wide columns (PutEntity/GetEntity/iterator columns, merge/compaction) — all compat-tested vs native
- [x] (closed, see Remaining gaps) Features gaps: compaction filters on entities, blob columns/attribute groups/MultiGetEntity, per-SuperVersion options snapshot, mutable block-based table options, KeyMayExist doing filter I/O on cache miss, cfstats interval/file-read histograms, per-level GET_HIT stats, WBWI MultiGetFromBatchAndDB
- [x] Flaky? `PrefixSeekTests.PrefixSameAsStartMatchesModel` failed once on net11.0 (sorted-run file count precondition); 10/10 reruns pass
- [x] Perf #2: async fast paths (preadv2/pwritev2 RWF_NOWAIT, pooled builders) → async ≈ sync, 0 B/op reads/seeks; batched `MultiGetBatch` (+async, 0 B/op); BlockIter.Prev cache (~30% faster reverse); LevelIterator reuses table iterators (0 B/op seeks in multi-level LSM); managed overwrite under compaction now 3.4 vs C 5.1 µs. Three-way geomean vs C: managed 0.69–1.17×, async 0.64–1.17×, rocksdb-sharp 0.85–1.33× (`bench/results/2026-11-02-vm-perf2*.md`)
- [ ] Flush/compaction per-entry cost still 1.4–2x native; reverse iteration copies values (pin blocks instead)
- [ ] Audit #5 open items: blob direct write loses a sealed blob file that a crash leaves out of the MANIFEST (recovery change, same in C++); `use_fsync` ignored; write cancellation only honoured while stalled; `two_write_queues` and split insert read only; flush CompactionIterator path not taken with a snapshot checker or memtable-only timestamps; `FlushOptions.AllowWriteStall` not ported; StopBackup does not abort restores; `Compaction::FilterInputsForCompactionIterator` (skipping input files fully covered by a standalone range tombstone; same output, more I/O) not ported
- [x] Transactions: `OptimisticTransactionDatabase` (serial + parallel validation), `TransactionDatabase` (WriteCommitted, point locks, timeouts, deadlock detection, expiration, 2PC prepare/commit/rollback + recovery); 2PC WAL records byte-identical to native, prepared txns recover across engines; fixed recovery last-sequence bug for 2PC records; dbbench txnoptimistic/txnpessimistic on all engines
- [ ] Transactions gaps: WritePrepared/WriteUnprepared, range locks, UDT; unify IndexedWriteBatch with public WriteBatchWithIndex; pool lock entries/tracked keys (~1.8–2.3 KB/txn)
- [x] Replaced stringy enums: typed FilterPolicy/MergeOperator/CompactionFilter/SliceTransform options (persisted text preserved byte-for-byte), MemTableFactoryType/TableFactoryType/FlushBlockPolicyType, `DbProperties` constants, `AppendEntriesRejectReason`, bench EngineKind/DbBenchmark/CompressionType flags, round-trip FilterKind
- [x] `ColumnFamilyOptions.Comparator` typed (ComparatorName derived/persisted)
- [x] Fixed intermittent hang (CloseRacingWritersAndFlushes): FlushAsync/WaitForCompact waiters slept forever when close stopped scheduling a queued flush; shutdown now signals waiters, which fail with ObjectDisposed/ShutdownInProgress
Goal: finish implementation, validate vs C++ source, comprehensive tests (unit/integration/round-trip) and benchmarks (managed vs rocksdb-sharp vs pure C native).
- [x] Source audit #1 vs C++ (`docs/validation.md`): ~90 files (formats/util/table/wal/options/memtable/iterators); fixed memtable range-tombstone publish race, ArenaBlockSize default (0 → derived), internal-key type validation; added db_iter_test vectors
- [x] Source audit #2 (DB layer): 11 fixes (CF-drop vs MANIFEST, torn MANIFEST continuation, PIT WAL recovery resume, Get sequence/super-version order, ingestion seqno publish, CF drop during flush, cancellation tearing WAL, WAL handle leak on switch failure, writes racing close, option sanitization, snapshot ref leak); `TestHooks`, `FaultInjectionFileSystem`, ~300-point crash sweep, concurrent stress
- [x] Background error auto-recovery (DB stays read-only after failed flush/MANIFEST write until reopen)
- [x] Three-way benchmark suite: C benchmark on librocksdb (`bench/native-c`), dbbench runner with full workload list + percentiles + async, `bench/run-all.sh`, `compare`/`report`, `DbHeadToHeadBenchmarks` (results in `bench/results/`)
- [x] Bench follow-up: compaction flags/stats/waitforcompaction/compact on all 3 engines; compaction-heavy config (`results/2026-11-02-vm-compaction.md`): LSM shape & write-amp match native (2.96 vs 3.05)
- [ ] Perf #2 (from 3-way results): async API allocations (150–300 B/write, ~230 B/TryGetAsync, 0.8–2.9 KB/async seek); span-based MultiGet (130–930 B/key); reverse iteration 1.3–4.6x slower than C; iteration/seek with 1 KiB values 2–5x; flush 1.3–3x slower + 2–8 MB allocs; fillseq 1 KiB allocs ~1.1 KB/op; overwrite under compaction 2.2x C (write stalls: background compaction keeps up less well — 0.83 s pending vs ~0); re-run matrix on a quiet machine
- [x] `tests/RocksDb.Managed.RoundTrip`: 35 crash-isolated managed↔native scenarios (self-invoking child; signals/timeouts decoded; failure state preserved): alternations ×6 option variants, managed-first, unclean shutdown both ways, edge keys/values, 200k–1M keys across levels, SST ingest, checkpoints, TTL, OPTIONS files; long mode `ROUNDTRIP_LONG=1` passes (20 alternations × 6,000 ops × 6 variants). Found/fixed: arena default, native struct-form filter policy in OPTIONS
- [x] Full-DB compat: native writes DB → managed opens/reads/writes → native reopens & verifies (and reverse)
- [x] Randomized differential test vs native (same op stream, compare results)
- [x] Benchmarks vs native: fillseq, fillrandom, readrandom, readseq, seekrandom, multiget; allocation report
- [x] Profile & optimize hot paths (block decoding, skiplist, crc, compaction loop)

## Notes / decisions
- Native reference: `RocksDB` NuGet 11.12.0.7385 (rocksdb-sharp). C++ tree is 11.14.
- .NET SDKs: 10.0.403 and 11.0.100-rc.3 in `/root/.dotnet` (cloud container).

## Remaining gaps (triage 2026-11-02, evidence-based; supersedes the unchecked items above)

Legend: S/M/L = rough size. [~] = agent working on it.

- Compaction
  - [x] read-triggered compaction (read sampling), periodic compaction trigger, reduce_file_locking (bottom-priority pool), preclude_last_level_data_seconds (seqno-to-time mapping, per-key placement), CompactRange partition-straddle; lock-step/compat vs native
  - [x] read-sampling overhead checked on the quiet final run (one thread-local random step per Get; no slowdown beyond noise)
  - [x] subcompactions (index-anchor boundaries, ClippingIterator), compensated size with deletion boost, bottommost files marked for compaction + bottommost_file_compaction_delay, round-robin cursors persisted in MANIFEST (byte-identical to native), CompactFiles API; lock-step parity vs native
  - [x] write-controller: L0 peak re-measured warm = native (7-8); three write-controller deviations fixed
  - [x] async compaction input readahead; subcompactions with UDT; CompactFiles disk-space check + CompactionJobInfo
- Transactions
  - [x] two_write_queues (second WAL-only write queue, published vs allocated seqno) + commit-time write batches, all policies; compat vs native both ways
  - [x] steady-state transactions allocate only what the equivalent WriteBatch does (557 B for 4 puts, was 717-1517 B)
  - [x] flaky under load `WriteSlowdownDelaysWrites`, `AutoFlushPreservesGenerationOrderAndOldestBlobFile`, `CommitsRacingReaders` (root-caused, see below)
  - [x] range locks (RangeLockManager, escalation, deadlock detection; range_locking_test ported); WAL termination point
- Wide columns / blob
  - [x] compaction filters on entities (FilterV4 + lazy WideColumnBlobResolver), MultiGetEntity, attribute groups (Put/Get/MultiGet), coalescing + attribute-group iterators, lazy entity reads (GetEntityLazy/MultiGetEntityLazy, ranged blob column reads); compat-tested vs native
  - [x] WBWI MultiGetFromBatchAndDB; backup exclude_files_callback + parallel copies
  - [x] WBWI GetEntityFromBatchAndDB / MultiGetEntityFromBatchAndDB, transaction entity APIs + cross-CF iterators, lazy MultiResolve
- Table format / options / API
  - [x] hash index (kHashSearch) read+write, separated key/value data blocks, uniform index hint, block_align, super_block_alignment (byte-identical vs native SstFileWriter)
  - [x] user table-properties collectors (+ CompactOnDeletionCollector, NeedCompact), memtable prefix bloom, insert hints, in-place updates (+ callback)
  - [x] parallel compression (byte-identical to serial), per-key protection info (WriteBatch/memtable/block; db_kv_checksum_test ported; serial + parallel inserts), managed LZ4 fast encoder (byte-identical to liblz4, 1.4-2.2x faster than K4os)
  - [x] index_block_search_type (interpolation / auto on is_uniform), CompactForTieringCollector
  - [x] WriteBatch ColumnFamily overloads, WriteOptions.SyncWrites, MarkWalTerminationPoint, max_total_wal_size, lazy WAL sync on rotation (single-CF, non-2PC; else eager = stronger), reads on dropped CF handles
  - [x] shared per-DB table cache, best_efforts_recovery (matches native on 12 damage cases), WAL tracking in MANIFEST, per-SuperVersion options snapshot, mutable block-based table options
  - [x] auto-resizing HyperClock (growable table, writers pause briefly; upstream is lock-free linear hashing), GenericRateLimiter for flush/compaction writes
  - [x] rate limiter on reads + tickers; all block-based table options via SetOptions; damaged SST fails at open (same status as native, directory untouched)
- Write path / iterators perf
  - [x] 4-thread readmissing (per-processor SuperVersion cache, pinned table readers: 0.41->0.31 us sync, 0.62->0.33 async, C 0.43) and sync group-commit wait (AwaitState port), parallel memtable inserts for groups >= 64 entries (loaded-machine numbers; re-measure quietly)
  - [x] reverse iteration pins blocks (readreverse 1 KiB 0.70->0.45 us), async reverse movement, range-deleted runs skipped (scan over 99% deleted 13.8 ms -> 0.16 ms, native 0.66), async compaction input readahead (cold compact 3.05 s -> 1.05 s, native 2.3-2.5)
  - [x] reverse merge operands pinned; async NextAsync direction switch; async index partition loads; user-iterator readahead (auto + ReadaheadSize)
  - [x] forward merge operands pinned; readahead prefetch allocation-free
  - [x] pipelined write (4-thread sync writes 15-20% faster; native WAL compat both ways), parallel memtable inserts for every group (no 64-entry minimum; faster than serial on a non-oversubscribed box), LZ4 encoder / cold start (managed fast encoder)
  - [x] unordered_write (native WAL compat both ways; 4-8 threads 35-60% faster), offloaded async fdatasync (opt-in `LocalFileSystem.OffloadAsyncSync`: slower on this VM), secondary catch-up re-reads the MANIFEST when the replayed state references a deleted file, `MergeOperatorAcrossMemtableAndTables` / blob auto-flush flakes root-caused
  - [x] `WriteSlowdownDelaysWrites` root-caused: version install and write-stall recalculation were in separate mutex sections (upstream: one); spurious recalculations cut the delayed rate; continued delay now keeps write-controller debt
- Ingestion / TTL / stats
  - [x] ingestion: write_global_seqno (legacy, + reader checksum fallback), ingest_behind, overlapping files in one call, allow_db_generated_files, link_files; TTL iterator; GET_HIT_L*, file-read histograms, cfstats intervals; KeyMayExist without I/O
  - [x] file checksums (FileChecksumGenCrc32c in MANIFEST, VerifyFileChecksums, ingestion verify), ingestion temperatures; GET_HIT for MultiGet, FILE_READ_FLUSH/DB_OPEN/VERIFY histograms, per-level file-read histograms
  - [x] ingestion atomic_replace_range (incl. universal partial overlap via range-tombstone SST, power-loss sweep), blob direct-write checksums, backups verify against the DB's crc32c checksums (identical shared_checksum lines to native), blob I/O histograms
- Replication / secondary
  - [x] secondary tails the MANIFEST incrementally (native<->managed secondary compat), Raft network-partition tests, switchover hold trimmed (probe promote, 3 fewer fsyncs), replication benchmarks (bench/RocksDb.Managed.Replication.Benchmarks)
  - [x] secondary verifies new files before installing a version
  - [x] switchover hold re-measured quietly (in-process p50 4.6-6.1 ms; multi-process median 27 ms)
  - [x] replica keeps up at max rate: large chunks inserted into the memtable in parallel ranges (WriteOptions.MemtableInsertParallelism, replica default min(cores,4)); lag p50 39-268 ms -> 5-8 ms
- Backup / error handling
  - [x] SstFileManager (space limit, trash deletion, compaction space pre-check) + no-space auto recovery; atomic WAL-error recovery flush
- [x] Flaky-under-load hunt: LOCK release race (OFD lock shared with vforked children; unlock before close, as upstream), compaction zeroing seqnos of versions committed mid-compaction (current_key_committed_), WriteUnprepared rollback with two_write_queues visible before its commit (rollback batch now AddPrepared, deviation worth reporting upstream), compaction snapshot list taken at pick time (now with the job snapshot under the mutex); test-timing fixes for prefix-seek compat, blob auto-flush, write slowdown
- [x] Final-run regressions fixed: flush (closed WAL writers freed by the background purge, like logs_to_free_: 1 KiB flush 75.9 -> 39.0 ms, C 43.7), readahead via OS prefetch like BlockPrefetcher (seekrandom 1 KiB 16.6 -> 10.2 us, C 14.9), compaction allocations (74 -> 0.45 MB), subcompactions 4x: 294 ms vs C 354 (warm-up now JIT-quiesces compaction)
- [x] readrandom ~86 B/op / overwrite ~80 B/op explained: one-time block-cache fill and second-memtable arena growth on a fresh DB; steady-state Gets with block-cache misses allocate 0 B (unit test + BDN SstUncached); runner no longer counts its own histograms
- [x] Definitive benchmark (bench/results/2026-11-03-definitive-r5.*, same CPU as the previous run): managed 0.72x of C [0.71-0.74], async 0.73x, rocksdb-sharp 1.05x; compaction-heavy 0.58x; 2 of 232 managed cells >1.1x (noisy fillsync / async readmissing); hot paths allocate nothing (BDN)
- [x] 4-thread 100 B readmissing / fillrandom rechecked (7-rep interleaved A/B): noise, no regression; flush allocations: table-builder buffers pooled (TableBuilderBuffers), no longer bimodal
- [x] table readers pin index/filter blocks from the table buffer pool (flush 171 KB -> 40 KB); `BlobReadersBoundedByMaxOpenFiles` failure root-caused: bounded table cache sorted readers by a LastUse field mutated concurrently (List.Sort 'inconsistent comparer'), now sorts a snapshot
- [x] WAL write-error recovery with recycling on (deliberate deviation, user-accepted): 13 unit + 4 native-comparison tests incl. crash sweeps; fixed GetUpdatesSince returning the failed write (recovery-gap fence), tailing iterator missing records of a reused WAL, SstFileManager/flush deadlock
- [x] tailing reused WALs (secondary catch-up, GetUpdatesSince, replication): fixed three reader bugs copied from upstream's FragmentBufferedReader (spin on old record, bad-length block skip, buffer dropped at bad checksum); managed secondary follows a live recycling native primary (native's own secondary hangs there); RateLimiter statistics test made deterministic with a manual clock
- [ ] note: a replication tailer that falls a whole recycle cycle behind gets NotFound 'Gap in sequence numbers' and must resync (recycling keeps no WALs for tailers, as upstream) (by design)
- Out of scope by request: rocksdb-sharp arm64 / musl / jemalloc native builds (only linux-x64 built)

## Missing features wave (2026-11-03, requested)

- [x] PlainTable + CuckooTable (read/write, byte-identical regions vs native SstFileWriter, OPTIONS sections), adaptive reading by magic, user-defined index API
- [x] trie_index user-defined index (byte-identical trie blocks vs native 11.12, each side reads the other's through the trie, 0-alloc Gets); ingestion opens any table format and applies upstream's checks (plain/cuckoo files are rejected by the comparator/version checks, exactly as native rejects its own)
- [x] OPTIONS `user_defined_index_factory=trie_index` resolved to TrieIndexFactory; `index_mode`, `use_udi_as_primary_index`, `fail_if_no_udi_on_open` typed and written like native 11.12 (compat both ways)
- [x] Cache layers: SecondaryCache + adapter, CompressedSecondaryCache, TieredCache, persistent cache (volatile + file tier), WriteBufferManager (shared across DBs, cache charging, stalls; behaves like native's in compat tests), SimCache, CacheReservationManager; block-cache lookups unchanged when unused
- [x] cache layers: batched MultiGet secondary lookups, compressed admission to non-volatile (three-queue) tiers, async persistent-cache reads; index/filter blocks at table open now come from the cache (incl. secondary tiers) like upstream
- [x] Column family export/import, remote compaction (CompactionService + OpenAndCompact; job/result format interoperates with native both ways), GetMergeOperands, PromoteL0, SuggestCompactRange, DeleteFilesInRange(s), LockWAL, Disable/EnableManualCompaction, GetCreationTimeOfOldestFile, ClipColumnFamily, GetPropertiesOfTablesInRange, OpenAndTrimHistory (compat vs native), MultiScan
- [-] remote compaction leftovers (per-subcompaction jobs, blob compactions on the worker, paranoid_hash): out of scope (user decision)
- [x] Query tracing + Replayer, block cache and IO tracing (trace files interoperate with native both ways), RepairDB (compat both ways), tools/RocksDb.Managed.Tools with ldb and sst_dump commands
- [-] tools leftovers (TTL/timestamp/blob/transaction ldb commands, sst_dump on PlainTable/Cuckoo, recompress codec benchmark): out of scope (user decision)
- [-] Deviation inventory: not needed (user accepted the documented reasons in docs/validation.md)
- [ ] (upstream NotSupported, kept) timestamps in optimistic transactions and explicit-timestamp WBWI writes

## Gaps found while porting the utilities (2026-11-06)

- [x] Flaky `BlockCacheTierInsertLookupAcrossFilesAndEviction(False)`: test assumed Insert never returns TryAgain; product fixes: buffer wait no longer gives up after 100 ms (pipelined inserts were dropped), writer-thread I/O errors no longer crash the process (100/100 under CPU hogs)
- [ ] async MultiGet with block cache 2-4% slower after the batched secondary-cache lookups (consistent across runs, within one StdDev) (S)

- [ ] `max_successive_merges` is accepted but ignored (upstream folds merge operands into a Put at write time once the limit is hit) (S)
- [x] `min_write_buffer_number_to_merge`: sealed memtables wait like upstream `IsFlushPending` and are merged in one flush (audit #5)

## Second correctness review (2026-11-06; all items fixed 2026-11-06 with regression tests and native comparisons where observable; remaining deliberate deviations are listed in docs/validation.md (second-review sections) and README "Not ported yet"; 5 reviewers vs C++ 11.14 / native 11.12; evidence in each item's source refs)

P1/P2 confirmed bugs (reproduced):
- [x] avoid_flush_during_recovery: a flush during WAL replay doesn't advance the CF log number (upstream flushes all CFs at the end if any recovery flush happened, db_impl_open.cc MaybeFlushFinalMemtableOrRestoreActiveLogFiles) -> next open replays again, merge operands applied twice (DbImpl.Open.cs RecoverLogFilesAsync) (S)
- [x] rejected SetOptions writes live CF options before validating (DbImpl.Options.cs ValidateMutableCfOptions): bad protection-bytes value poisons later SetOptions/Flush and is persisted to OPTIONS; validate a copy and run ValidateOptions (FIFO ttl, temperature thresholds, max_read_amp) (S)
- [x] TtlDatabase has no TtlMergeOperator wrapper: merges see the 4-byte time suffix (wrong values / Corruption); native TTL DBs with merges misread; TtlDatabase lacks Merge and column families (S)
- [x] SingleDelete+Put dropped under a transaction snapshot: no write-conflict-boundary snapshots (CompactionJob earliestWriteConflict = Max) -> later conflicting txn write succeeds instead of Busy (M)
- [x] ReadTier: BlockCacheTier ignored (Get/MultiGet/iterators do I/O, upstream Incomplete); MemtableTier inverted (Get/MultiGet skip SSTs, iterators don't; Get throws Corruption); PersistedTier iterators should be NotSupported (S)
- [x] SetOptions on struct options (compression_opts, compaction_options_universal/fifo): partial update resets other fields, unknown sub-fields accepted and persisted, dotted names rejected (S)
- [x] can't open a native DB with the `___rocksdb_stats_history___` CF (persist_stats_to_disk); stats persistence options are no-ops (S/M)
- [x] `rocksdb.estimate-num-keys` clamps memtable and table parts separately (native 50, managed 100 after deletes) (S)
- [x] CompactionFilter.IgnoreSnapshots=false accepted (upstream NotSupported) (S)
- [x] ReFitLevel: missing "Moving more than 1 file from non-L0 to L0" Aborted check; files not marked being-compacted while the mutex is released (race with concurrent CompactRange -> Corruption bg error) (S)
- [x] native embedded-blob SSTs (SstFileWriter::OpenWithEmbeddedBlobs, blob file number 0) fail with Corruption: port or NotSupported at open + README (suspected, native C API can't produce one) (M)

Unported / silently ignored (undocumented):
- [x] ~35 options native 11.12 writes are untyped (memtable_max_range_deletions, paranoid_memory_checks, disallow_memtable_writes, strict_max_successive_merges, memtable_op_scan_flush_trigger, compression_opts.auto_skip, max_manifest_space_amp_pct, daily_offpeak_time_utc, background_close_inactive_wals, metadata_cache_options, ...); strict OptionsFile.Load fails on every default native OPTIONS file (M)
- [x] WriteOptions.LowPri (ThrottleLowPriWritesIfNeeded, low_pri_rate_limiter) (S)
- [x] ReadOptions.Tailing, ValueSizeSoftLimit, per-read VerifyChecksums, Deadline/IoTimeout (S each)
- [x] optimize_filters_for_hits; verify_compression, detect_filter_construct_corruption, read_amp_bytes_per_bit parsed but unused (S each)
- [x] VersionBuilder consistency checks + force_consistency_checks; compaction OutputValidator (out-of-order keys) + paranoid_file_checks (S/M)
- [x] oldest_ancestor_time of compaction outputs too old (not narrowed per output) -> early TTL recompaction (S)
- [x] MANIFEST size auto-tuning (max_manifest_space_amp_pct, kLastCompactedManifestFileSize record) (S)
- [x] db_paths / CompactRangeOptions.TargetPathId placement; periodic obsolete-file full scan (delete_obsolete_files_period_micros); trivial copy for temperature change (S each)
- [x] trivial moves don't advance the round-robin compact cursor (upstream now does; validation.md claim is wrong) (S)
- [x] MergeOperator OpFailureScope (kMustMerge) and FullMergeV3 (S/M)
- [x] Transaction: MultiGet / MultiGetForUpdate, public SetLockTimeout, assume_tracked overloads, Disable/EnableIndexing, GetNum* counters, GetElapsedTime (S)
- [x] DestroyDB, public CancelAllBackgroundWork, OnDBShutdownBegin; SstFileReader; row_cache; PerfContext / IOStatsContext (S-M each)
- [x] ~15 properties missing (compression-ratio-at-level, *-write-stall-stats, num-running-bottom-compactions, min-log-number-to-keep, ...); num-files-at-level out of range returns "0"; total-sst-files-size ignores pinned versions (S)
- [x] statistics: seeks inflate BLOOM_FILTER_PREFIX_USEFUL, SEEK_* tickers always 0, *_TRUE_POSITIVE never recorded (S)
- [x] EVENT_LOG: table_file_deletion, blob_file_*, trivial_move, recovery_*, ingest_finished not written (S)

Minor divergences:
- [x] write group stops at the first incompatible writer (upstream keeps scanning with an r_list): throughput only (S)
- [x] SetDBOptions: no immediate SwitchWAL on lower max_total_wal_size / wal_bytes_per_sync, rewrites OPTIONS on no-op, no per-CF validation (S)
- [x] max_open_files not clipped to [20, OS max]; delayed_write_rate=0 with a rate limiter uses 16 MiB, not the limiter rate (S)
- [x] Raft follower commit index uses min(leaderCommit, myLatest) instead of prevLogSeq (inherited from rocksdb-sharp; CommitSeq is status-only today) (S)
- [x] docs: validation.md claims readers never see a partial write group; false on memtable insert failure (published, no fatal bg error) -- fix behaviour (HandleMemTableInsertFailure) or the doc (S)

Missing tests (all added): ReadTier matrix; TTL + merge; avoid_flush with full memtable during recovery; SingleDelete under txn snapshot through compaction; IgnoreSnapshots=false; ReFitLevel guards; MANIFEST with overlapping L1 files; oldest_ancestor_time on multi-output compactions; SEEK_* tickers; txn/WBWI merges over a DB merge chain spanning memtable+SST.
Follow-up review: IsInSnapshot, RangeLockTree and the multi-CF iterator checked consistent; WritePrepared AddCommitted now caps max_evicted_seq by the last published seq (two_write_queues). Not reviewed: the rest of WritePrepared/WriteUnprepared recovery.

Still open from this round:
- [ ] `max_successive_merges` (and `strict_max_successive_merges`), `paranoid_memory_checks`, `memtable_op_scan_flush_trigger` and the other typed-only options listed in README "Not ported yet" (S-M each)
- [x] flush runs the CompactionIterator (merge helper, single deletes, range tombstones, flush compaction filter) when a memtable needs it; default memtables keep the copy loop (audit #5)
- [x] paranoid_file_checks read-back of flush outputs; MANIFEST size check on close (audit #5)

## Combinatorial round trips (2026-11-06)

- [x] Pairwise option/pattern matrix (79 cases, long 279), crash matrix (20, long 80), 2PC engine-switch suite; seeded, see docs/testing.md
- [x] Get / MultiGet (sync + async) stopped at the first file of a level when a key's versions span the file boundary (FilePicker::GetNextFile); fixed + `DbMultiGetTests.KeyVersionsSpanningFilesOfALevel`
- [x] TransactionDB::Write accepted SingleDelete (non-default CF), DeleteRange, TimedPut and blob indexes that upstream LockBatch rejects; fixed + `TransactionTests.WriteBatchWithUnsupportedRecordsIsRejected`
- [ ] Multi-CF `Flush(FlushOptions, IReadOnlyList<ColumnFamily>)` overload (rocksdb_flush_cfs equivalent) (S)
- [ ] Native 11.12 bugs found (same code on main; could be reported upstream): unordered_write + manual_wal_flush self-deadlock on wal_write_mutex_; DBIter::MergeWithBlobBaseValue returns freed memory; hash index / hash skiplist call Transform without InDomain (see docs/validation.md "Combinatorial round trips"; ready-to-file reports with C API repros in docs/upstream-issues/)
- [ ] Upstream issue drafts 05-07 (backup engine, reproduced against native 11.12 with the C programs in them): garbage collection deletes backups it cannot load; a `private/<id>.tmp` makes it delete backup `<id>`; a failing restore deletes the destination first
- [ ] Upstream issue draft 04 (`docs/upstream-issues/04-blob-direct-write-sealed-file-deleted-after-crash.md`): blob direct write on `main` deletes blob files sealed before a crash; not reproduced natively (no release has the feature), reproduction is an uncompiled sketch
- [ ] Round-trip matrix not yet crossing: wide columns (no C API PutEntity in 11.12), preclude_last_level_data_seconds, separate_key_value_in_data_block, db_paths / cf_paths, last_level_temperature

## Allocation-free pass (2026-11-07; tool: tools/RocksDb.Managed.AllocationProfile, user guide: docs/allocations.md)

- [x] Profiler tool (Memory.Introspect allocation ticks + exact B/op per scenario, 121+ scenarios, child process per scenario)
- [x] Iterators: pooled iterator stacks per CF (NewIterator+Dispose 2.1-4 KB -> 56 B handle), `Iterator.Refresh` / `Refresh(Snapshot)` / `RefreshAsync`, `SetBounds`, cached ScanAsync enumerator; base-delta and transaction iterators pooled
- [x] Writes / transactions: concurrent async write-group leader without state-machine boxes (OwnedValueTaskMethodBuilder), transaction resource reuse, optimistic commit and 2PC SetName 0 B, `WriteBatchWithIndex.Rent` / `CreateWriteBatchWithIndex`, undisposed `new WriteBatch()` no longer drains the shared pool
- [x] Range tombstones: closure/lambda-free fragmenter (differential tests), flush / compaction / range-del block without per-tombstone keys or list growth; per-reader tombstone cache lookup without a closure
- [x] Background: EVENT_LOG / LOG formatted only when enabled, table-property string interning, pooled file write buffers, long-lived background thread pool (BackgroundThreadPool), pooled dictionary-compression blocks, cached compression-options string, version installation and filter buffers
- [x] Reads / monitoring / open: pooled legacy MultiGet (20 KB -> 2.2 KB per 16 keys), caller-memory `MultiGet` (+async) 0 B, lazy-entity pin reuse, integer property path (`TryGetIntProperty` 0 B), cached `ColumnFamilies`, `VisitLiveFiles` / list-refill `GetLiveFilesMetadata`, span `GetApproximateSizes`, non-allocating `GetHistogramData`, lazy HyperClock slot table (open 2.7 MB -> 0.75 MB)
- [ ] Open still lists the DB directory more than once (sharing one listing across WAL recovery and obsolete-file scans is unsafe; a few KB per open)
- [x] Features (64 scenarios, Scenarios/Features.cs): attribute-group Get / MultiGet 0 B (were 1.8-18.8 KB; reused internal snapshot for multi-CF consistency) + `GetAttributeGroupsAsync` / `MultiGetAttributeGroupsAsync`; MultiScan 1080 -> 104 B; coalescing-iterator direction switch 0 B; block-cache / IO trace records 0 B; `TryGetFullHistoryTsLow(IBufferWriter)` 0 B; pooled async builders for merge operands, TTL writes, MultiScan; TTL, Plain/Cuckoo reads, blob reads, rate limiter, query tracing, UDT and merge reads already 0 B
- [ ] Features left as is: NewCoalescingIterator ~3 KB per iterator (reuse it), rate-limiter wait ~216 B, async Get under block cache tracing 168 B (AsyncLocal), remote-compaction worker open ~1 MB per job
- [x] Replication / WAL tailing (32 scenarios, Scenarios/Replication.cs): pooled `AsyncBroadcastSignal` for sequence / commit / progress waits (tailing waits ~520 -> ~25 B), pooled async builders across WalTailer / consumer / hosts, WAL listing only after rotation (TransactionLogIterator, ReplicationSource retirement), Raft quorum and heartbeat answers 0 B, lockstep replica round trip 2.3 KB -> <200 B, secondary idle catch-up 7.1 -> 1.4 KB; `RocksDatabase.CurrentWalNumber`
- [ ] Replication left as is: GetUpdatesSince per poll ~3 KB (hold one tail instead), idle TryCatchUpWithPrimary ~1.4 KB (directory listing + CURRENT), Raft leader heartbeat per interval, MagicOnion / gRPC DTOs, checkpoints

## Mixed read/write sweep (2026-11-07, bench/results/2026-11-07-mixed-readwrite.md)

- [x] `readrandomwriterandom` + `--readwritepercent` on all four legs; 0-100% writes, 1 and 4 threads, 3 reps: managed 1.25-1.65x c-native ops/s, rocksdb-sharp 0.91-1.02x
- [x] Write-heavy cells JIT-compiled up to ~550 methods during measurement: the .NET warm-up now replays the measured write benchmarks on a fresh DB until a round compiles < 10 methods (`--warmup_write_rounds`); 6-12 methods left, warm-up 77-102 s for 2M keys (`bench/results/2026-11-12-warmup-jit.md`); `DBBENCH_JIT_METHODS` names what compiles
- [ ] Pure writes 1 / 2 / 4 threads, re-measured 2026-11-12 (5 reps, idle VM): native 235k / 185k / 195k, managed 319k / 240k / 240k ops/s; the per-group hand-off cost is the same as native, the larger relative drop comes from the faster 1-thread baseline. Candidates in validation.md "Audit #5: write path" (shared WriteBatch pool scanned per Put, three WriteThread lock acquisitions per group)
- [ ] bench/README.md lists txnwriteprepared / txnwriteunprepared for the native legs, but native-c implements only txnoptimistic / txnpessimistic

## Jepsen-style soak (2026-11-07; tools/RocksDb.Managed.Soak, docs/soak.md)

- [x] Supervisor / worker / verifier cycles; faults kill, graceful, recovery-kill, pause, I/O errors, power loss, torn-op, torn-seq, crash at N-th fsync; corruption trials on a copy; native cross-check; selftest (13 injected bugs caught)
- [x] 45 min soak: 190 cycles, ~101.8M ops, 0 failures
- [x] Bug: memtable switch synced the closed WAL but not the WAL directory (fixed, DbCrashConsistencyTests regression test)
- [x] Real LazyFS mode (`--lazyfs-bin`): 20 min, 22 cycles, ~24M ops, 0 failures; `--unsafe-skip-fsync` makes VERIFY fail as it must
- [x] LazyFS hangs (its own create/write lock-order deadlock) and silent daemon deaths: watchdog, remount, re-verify with power-loss expectations
- [x] `RocksArrayPool<T>.Shared` (private copy of the runtime's SharedArrayPool, incl. main's zeroing of non-primitive arrays) replaces `ArrayPool<T>.Shared` everywhere; guard test
- [ ] Soak with a separate `wal_dir`; pessimistic / WritePrepared transactions in the workload; native writer worker; torn MANIFEST writes

## Cluster soak (2026-11-07; tools/RocksDb.Managed.ClusterSoak, docs/cluster-soak.md)

- [x] Supervisor + N node processes over MagicOnion gRPC through supervisor-owned TCP proxies; partitions (halves, leader, node, bridge, ring, one-way, slow, client cut), kill / pause / power loss (incl. leader, during snapshot catch-up), clock-rate skew, rolling restart; up to 2 overlapping faults
- [x] Checks: no lost acks, no phantoms, bank, counters, monotonic versions, election safety, log matching, convergence, reads (stale reads as stats), native checkpoint cross-check; Elle EDN export; selftest (13 injected bugs caught)
- [x] Runs: 3 nodes 45 min (353 faults, ~2.08M writes ok, 9 VERIFY passed); 5 nodes 15 min (100 faults, 5 VERIFY passed)
- [x] Bug: Raft log entries (leader writes, no-op, follower chunks) counted towards quorum before fsync; acked writes lost on power loss (fixed, `SyncWal`/`SyncLogWrites`, group fsync; regression test)
- [x] Bug: node killed during snapshot resync restarted empty but kept term/vote and could elect a leader missing a committed write (rebuild from leader before voting; regression test)
- [x] Bug: attaching follower kept stale term ranges past its log (`AdoptTermsAfter`; regression test)
- [x] Bug: follower acknowledged an older-term leader's entries after voting in a later term (term-gated progress; regression test)
- [ ] ReadIndex / linearizable reads, pre-vote, membership changes (then soak them); transactions on the cluster host

## Unported utilities (found 2026-11-03)

- [x] Built-in merge operators: max, put / put_v1, sortlist, bytesxor, StringAppendTEST, AggMerge (+ Aggregator API); resolved by name from OPTIONS; native writes / managed reads and compacts and vice versa for 12 ids; string-append delimiter now persisted like native
- [-] Encrypted file system (env_encryption.h): out of scope (user decision)
- [x] WalFilter (recovery replay rewritten as a port of ProcessLogFiles), track_and_verify_wals predecessor-WAL records written + verified (byte-identical with native both ways), UserWriteCallback; WAL recovery now follows upstream for paranoid_checks=false and point-in-time stops
- [x] WAL recycling at DB level (recycle list, in-place reuse, recyclable records, option rules; native recovers managed recycled WALs and vice versa)
- [x] WAL settings x failure-mode matrices: unit 300 scenarios (15 factors pairwise x 15 faults; long 6,299), compat 1,152 managed-vs-native scenarios (long 36,864); 7 managed/native disagreements found and fixed (corruption messages, seqno-set-backwards check, 2PC WAL retention, 2PC after point-in-time stop, blob direct-write crash images, reused-WAL stale tail)
- [x] GetAllKeyVersions (pooled, 0-alloc enumeration), OptionChangeMigration (all of option_change_migration_test.cc; native opens migrated DBs), MemoryUtil (+ fixed `estimate-table-readers-mem` and `size-all-mem-tables`), InfoLogFinder (finds native LOG files)
- [x] Cache dump / load (cache_dump_load.h): dump file byte-identical to upstream's layout, LRU and HyperClock, `BlockCache.ApplyToAllEntries`; no native comparison possible (no C API)
- [x] TransactionDBMutexFactory (`TransactionDbOptions.CustomMutexFactory`; default lock path unchanged within noise, PointLockBenchmarks)
- [x] EnvMirror as `MirrorFileSystem` (env_mirror_test.cc ported + DB workload); StackableDB has no C# equivalent (transactions / TTL are built in)

## Audit #4 (2026-11-10 / 11; docs/validation.md "Audit #4")

- [x] 17 slices, follow-ups and a closing round against the C++ sources; fixes with regression tests in `tests/RocksDb.Managed.Tests/Validation/Audit4*Tests.cs` and native differentials in `tests/RocksDb.Managed.CompatTests/Audit4/`; one ignored audit test (filter partitions without a block cache, see below)
- [x] atomic_flush for automatic and manual flushes; file quarantine; sticky errors for WAL, table and blob writers
- [x] Flush / compaction byte and CPU tickers match native; MANIFEST edits match native record by record; the primary verifies remote compaction outputs
- [x] `RocksDb.Managed.Replication` reviewed on its own terms (Raft persistence, switchover promise, restore, resync); fixes in `Audit4ReplicationTests`
- [x] Iterator cost of the audit's checks removed (docs/perf.md: forward +0.9%, reverse -5.4% against the pre-audit base)
- [x] Compression dictionary in the block cache: hit / miss / add / bytes-insert tickers, pinning per `unpartitioned_pinning` / `pin_l0_filter_and_index_blocks_in_cache`, re-read after eviction (`Audit4CompressionDictCacheTests`, native differential in `Audit4CompressionDictCacheCompatTests`)
- [x] `BLOCK_CACHE_*_ADD_REDUNDANT` tickers for every block kind and both caches (LRU: the insert replaced the key; HyperClock: the insert ended standalone), read from the handle the insert returns (`Audit4BlockCachePinningTests`)
- [x] Pinning of the index and filter blocks in the block cache: `metadata_cache_options` (`top_level_index_pinning`, `partition_pinning`, `unpartitioned_pinning`) with the kFallback mapping to `pin_top_level_index_and_filter` / `pin_l0_filter_and_index_blocks_in_cache`; index and filter partitions loaded into the cache at open and pinned or looked up per read; MultiGet shares filter lookups per batch; DB open does not prefetch below level 0 (level-0 tables always do, `prefetch_all = prefetch_index_and_filter_in_cache || level == 0`); a no-io filter probe uses a cached unpinned top-level filter index; index / filter tickers match native step by step in 13 option combinations, including a reopen with a level-0 file; read hot path with default options unchanged (docs/perf.md, 2026-11-12) (`Audit4BlockCachePinningTests`, `Audit4BlockCachePinningCompatTests`)
- [ ] Block cache pinning, what remains: without a native `BlockCache` the reader owns every filter partition (C++ reads the partition per probe; one ignored test); `prefetch_index_and_filter_in_cache = false` is applied by DB open only (not by ingestion with `fill_cache = false` or `VerifySstFileChecksum`); with more tables than DB open loads (16, or a quarter of the table cache) the stats load of DB open opens the rest without prefetch, where C++ reads only their properties and prefetches when a read first opens them; `CacheDependencies` reads partitions one by one; under `strict_capacity_limit` a rejected insert of a metadata block is used uncached instead of failing; the user-defined index block is owned by the reader, not a cache entry; `avoid_shared_metadata_cache` (C++ main, not in 11.12) is not ported
- [x] `AutoHyperClockTable` read against C++ (behavioural port without chains): eviction circles kMaxCountdown + 1 times, the table grows at its occupancy limit also over capacity, ApplyToAllEntries is stable across a grow, small shards start at 4 / grow to 64 slots (`Audit4AutoHyperClockTests`)
- [x] Replication compared with the rocksdb-sharp original and tested under faults; 8 fixes, 4 of them bugs in both implementations (`Audit4ReplicationOriginalTests`)
- [x] Failed memtable insert in a write group: every writer of the group gets the insert's error (parallel, serial and pipelined groups, whichever writer finishes last), the group is not published, and without pipelined writes its WAL record is cut at close; unordered_write sets the background error like C++. Matches C++ where C++ is deterministic (leader finishes last; pipelined); known deviations where it is not (a follower finishes last) and for the followers of a serial group, which C++ acknowledges (docs/validation.md, `Audit4WritePathRaceTests`)
- [x] Replication, third round: pair durability modes (`SyncWal`, `WriteAck = Replica`, a restarted primary yields to a replica holding its lost tail), own epochs unique per node, gRPC keep-alive, snapshot receiver atomic on its own, blob files compared by whole content in a snapshot delta, non-member Raft requests refused; Raft election / commit rules and the handoff hold order validated by test (`Audit4ReplicationDurabilityTests`, `Audit4ReplicationProtocolTests`)
- [x] Replication, large payloads: a write batch larger than the chunk size is always sent on the WAL stream in fragments and applied once complete (`WalStreamAssembler`, `MaxBatchBytes`, re-attach once then rebuild on a broken sequence); a client write larger than a chunk is uploaded through `WriteFragmentsAsync` and applied as one write (`MaxWriteBytes`, `MaxPendingBytes`); gRPC's 4 MiB receive limit stays on channels and servers and every message is bounded below it (file lists of a snapshot delta are batched / cut to 1 MiB) (`Audit4ReplicationFragmentTests`)
- [ ] Replication: a receiver still holds one whole batch / client write in memory (fragments bound messages, the caps bound writes); the gRPC write RPCs carry one key and value, no RPC takes a whole `WriteBatch`
- [x] Replication: no compatibility between versions of the layer (never deployed): capability negotiation, fallbacks for older peers, default interface methods, duplicate wire fields, the rocksdb-sharp-shaped `HandleAppendEntries` overload, the `SwitchoverNode` constructor without a peer id and the term-less `WaitForCommitAsync` removed; DTO keys renumbered
- [x] Replication: chunk sizes are checked at start (`MaxChunkBytes` / `SnapshotChunkBytes`: lower bound in the hosts, gRPC message bound in `GrpcNodeServer.StartAsync`, `GrpcNodeServerOptions.MaxStreamPayloadBytes`); `GrpcWriteOptions.MaxChunkBytes` must be positive (an upper bound is the server's to refuse)
- [ ] Replication: no rolling upgrade across versions of the replication protocol (all nodes of a deployment run the same version; nothing is versioned or negotiated); a term / epoch map above 4 MiB (about 100 000 leadership changes) cannot be sent over gRPC with the default limits
- [x] Replication: gRPC transport encrypted and mutually authenticated from a shared secret (`SharedSecretTls`, `GrpcNodeServerOptions.Security`; running without it is an explicit opt-in, see audit #14 second follow-up); not done: rotating the secret without a restart, the Windows key import path is untested (Linux only here)
- [ ] Replication: without `SyncWal` a pair still loses acknowledged writes when the replica is unreachable while the primary restarts after a power loss (documented contract)

## Audit #6 (2026-11-14; docs/validation.md "Audit #6" and "Audit #6 follow-ups")

- [x] The methods and options Mosaik uses traced into the port and the C++ (read path, write path, WAL archive / replication, properties); no wrong read result
- [x] Full disk: NoSpace / PathNotFound mapping for every file-system error, recovered like native (`OutOfSpaceTests`)
- [x] Write buffer manager skips column families with a pending flush; concurrent flushes of one column family; concurrent atomic flushes
- [x] Per-data-block upper bound check, L0 prefix filters on iterators, one exact readahead buffer, `auto_readahead_size`
- [x] Memory properties, `estimate-table-readers-mem`, default cache's auto table, parallel table open at DB open, in LogAndApply and in best-efforts recovery
- [ ] `ArenaSlabPool` keeps up to 256 MiB of freed arena blocks, reported by no metric (kept by decision)
- [ ] Readahead: 4 KiB window alignment; readahead on the async positioning paths (would give async_io real trimming)
- [ ] Atomic flush job ids per column family (upstream: one per flush); a failed non-atomic commit leaves later completed results of that column family to its next flush (same as upstream)
- [ ] Best-efforts recovery verifies blob files by a direct open (BlobSource needs the DbId); loaded readers are not pinned; ingestion's file_opening_threads not ported

## Audit #7 (2026-11-16; docs/validation.md "Audit #7: failure modes and edge cases")

- [x] Corrupt SST / blob / compressed input: only statuses escape (mutation fuzz of every table variant); VerifyChecksum without decompression; block handle offsets and sizes from damaged files; stored uncompressed sizes bounded by the codec's expansion; plain / cuckoo index bounds
- [x] Corrupt WAL / MANIFEST / CURRENT / OPTIONS: differential damage fuzz against native; no hang on a recyclable type in a legacy log (deliberate deviation, upstream hangs; draft `docs/upstream-issues/08-...`); MANIFEST level bound; OPTIONS parsing on torn and odd input
- [x] Write path: close completes and releases everything after a WAL close error; ShutdownInProgress after CancelAllBackgroundWork; stalled writes give up on an unrecovered background error; no spin for operations racing the close
- [x] API: pooled public objects pool only their state (one handle per rent, disposed once); foreign column family handles rejected; disposed MultiGetBatch rejected; ingestion into a CF dropped mid-prepare
- [x] Transactions: timestamp writes through TransactionDB NotSupported; snapshots released when unreferenced; recovered prepared sections the rebuild cannot take fail with InvalidArgument
- [x] Replication: progress reporter survives transport cancellations; follower rejoins after a resync that could not start; resync survives a close error
- [ ] GetUpdatesSince ends with OK where native returns TryAgain when stopped below LastSequence on a damaged recycled record (tailing design)
- [x] OPTIONS parsing never less strict than native (empty `comparator=`, empty / malformed `blob_compression_opts`, malformed `file_checksum_gen_factory` fixed; stricter-than-native classes accepted by rule, listed in validation.md)
- [ ] `BlockBasedTableReader.IterPool` hands out pooled `BlockIter` (a public type): not checked whether user code can hold a stale one

## Audit #8 (2026-11-16; docs/validation.md "Audit #8: the asynchronous implementation")

- [x] Iterator dispose during a pending async move no longer hands its pooled core to another iterator; ScanAsync goes through the iterator core (statistics, tracing, tailing renewal) and rejects overlapping MoveNextAsync; GetAsync merge chains no longer double-count tickers
- [x] Close no longer hangs behind write-buffer-manager stalls or waits for thread-pool work; cancelled MANIFEST writes are atomic for the caller
- [x] Transactions: range lock granted during cancellation released; lock timeouts beyond 24.8 days
- [x] Sync/async parity differential tests for writes, reads, iterators, transactions, backup, control APIs; public async surface inventory test
- [x] A throwing `UserWriteCallback` (OnWriteEnqueued / OnWalWriteFinish) fails safely: hard background error, caller gets the exception, Resume() recovers (deliberate deviation; upstream: undefined behaviour)
- [x] Sync writers behind an async leader depend on a thread-pool continuation: fixed in audit #12 (mixed sync/async writers supported; usage rule and deprecation notice removed)
- [x] `AsyncPrefetchBuffer.TakePending` blocked on a pool continuation without `Prefetch` support: synchronous readahead (audit #11)

## Audit #9 (2026-11-16; docs/validation.md "Audit #9: opening and closing the DB")

- [x] Concurrent second close waits for the first (LOCK released); recovery-task and shutdown-flush failures never stop a close
- [x] IDENTITY handled as SetupDBId (mismatch rewritten, empty regenerated, read-only writes nothing); create_if_missing message
- [x] Crash sweeps over every mutating operation of open (12 scenarios) and close (6 scenarios), TransactionDB open sweep; file listings vs native
- [ ] `OptimisticTransactionDatabase.Open` does not dispose the DB if its constructor throws (only on out-of-memory; unconfirmed)

## Audit #10 (2026-11-16; docs/validation.md "Audit #10: user customization points")

- [x] Native differentials with the same C# callbacks: custom prefix extractor, comparator, merge operator, compaction filter / factory, table filter
- [x] Do-nothing FindShortestSeparator / FindShortSuccessor overrides keep the key; inconsistent comparator -> Corruption at flush; ReadOptions.TableFilter ported
- [x] Throwing user code fails safely everywhere (partitioner, checksum factory, compaction service, merge operator, filters, collectors, listeners, comparators, extractors)
- [x] Compaction filter factories see the table file creation reason
- [x] `CompactionFilter::Context::input_table_properties`; `MergeOperator::ShouldMerge`; `max_successive_merges`; `OnSubcompaction*` / `OnFile*Finish` listeners (audit #11)
- [x] Custom filter policy reusing the built-in compatibility name gets its own reader, as upstream (audit #11)
- [ ] Failed background compaction output possibly kept until the next open (unconfirmed)

## Audit #11 (2026-11-17; docs/validation.md "Audit #11")

- [x] ShouldMerge, max_successive_merges (+ strict), input_table_properties, custom filter readers, listener callbacks (subcompaction, pre-commit, creation started, manual flush scheduled, blob files, file I/O)
- [x] Row cache + ShouldMerge truncated entry (wrong reads; upstream too, draft 16)
- [x] GetUpdatesSince TryAgain like native (recoverable on Next: deviation); WalTailer escalates damaged WAL records to a resync
- [x] Compaction / auto readahead without Prefetch support reads synchronously
- [x] WAL tailer: fresh tailer at a manual_wal_flush-buffered start; recycled-WAL damage and a length past the written end escalate (writer flushed-record-end mark)
- [ ] Future: listener `OnBackgroundJobPressureChanged` (experimental upstream); blob direct-write `OnBlobFileCreationStarted` / `OnBlobFileCreated`; file I/O notifications for `SstFileWriter` / `SstFileReader` (needs a listener list on their options)

## Audit #12 (2026-11-17; docs/validation.md "Audit #12: mixed sync and async writers")

- [x] Sync writers never wait for thread-pool work behind async writers once the DB has had a sync writer: synchronous leading, write wake-up threads, serial inserts for mixed groups, async unbatched operations on wake-up threads; every write mode tested with a dead pool
- [ ] First-sync-writer window: async work in flight when the mode is entered still completes on the pool (capped pool can deadlock once per DB; workaround: one sync write after open)

## Profiling pass (2026-11-23; docs/perf.md "Profiling pass: restart-point search, merging heap, MultiGet sort, block eviction")

- [x] Restart-point binary search fast path with next-probe prefetch (index seek 151 -> ~105 ns), merging-heap sift fetches each child key once, MultiGet sorts bytewise keys by 8-byte prefixes (absent-key batch -18%), exact-type dispose of evicted blocks
- [x] New benchmarks: `MemTableFlushScanBenchmarks` (flush read pattern), `MultiGetFilterBenchmarks` (2M-key SST, absent / present batches)
- [ ] Not kept / open: MultiGet filter prefetch (slower on this CPU), huge pages for memtable arenas (1 MiB slabs; needs advised superblocks), deeper skiplist-iterator prefetch (no change)

## Audit #13 (2026-11-23; docs/validation.md "Audit #13: multi-threading")

- [x] unordered_write: stale "pending writes drained" wake-up released a memtable switch / close under an insert in flight
- [x] Locks of a prepared expirable transaction could be stolen
- [x] Point reads racing close read through disposed table readers (readers now close with the last super version)
- [x] WriteUnprepared + two_write_queues: transaction did not read its own unprepared batches
- [x] WAL tailers not woken when an unbatched operation publishes WAL-only sequence numbers
- [x] `PrimaryWriteGate`: two concurrent holds lost a wake-up; obsolete super version left in a shared processor slot; second commit write of two-queue transactions cancellable; cancel under the DB mutex; persistent cache I/O error filters
- [x] Close waits for foreground purges and for a manual / SstFileManager recovery in flight (CloseHelper)
- [x] Background job accounting released on any exception; pool thread start failure no longer strands a write leader or a manual compaction
- [x] HyperClock automatic table: callbacks re-entering the shard vs a grow; throwing eviction handler / Dispose; `BlockCacheTier.Close` racing inserts and lookups
- [x] Replication: restarted pair primary waits for its role before admitting writes; cluster leader write gate; `ForcePromoteAsync` reattach; election timer re-armed; `ProgressReporter`; gate sealed at dispose
- [x] Thread-pool dependent sync waits: `Dispose` on auto recovery (dedicated thread), synchronous parallel backup (dedicated threads), OCC parallel validation behind an async commit (synchronous once a sync committer exists)
- [x] HyperClock automatic table: eviction handler runs outside the mutator gate
- [x] FileSyncWorkers start rule, trash worker / recovery chain exception types, write buffer manager stall re-check, sub-millisecond lock wait spin
- [x] Replication: resync flag on unexpected exceptions, linked CTS leaks, single-node commit index
- [ ] OCC parallel validation: first-synchronous-committer window (async commits in flight finish on the pool)

## Audit #14 (2026-11-24; docs/validation.md "Audit #14: second review pass")

- [x] Concurrent SetOptions / SetDBOptions lost updates; rolled-back expirable transaction left the expirable map; nested merge clobbered the per-thread operand buffer; in-place memtable values reported pinned; transaction MultiGet torn across keys (WritePrepared / WriteUnprepared); compaction re-read verify flags; new column family visible before its super version; OnBackgroundError for non-stopping errors
- [x] No flush before a successful open + failed open waits for jobs; SstFileManager reservation leak; LOG roll failure; sequential file refill; checkpoint waits for purges; OPTIONS files vs disabled deletions
- [x] LockWAL stops memtable / WAL switches; UnlockWAL waits for stalls to end; SwitchWAL switches empty column families; closed WALs kept while deletions are disabled
- [x] Atomic flush vs drop; compactions hold an options snapshot; manual compaction room check; max-allowed-space check per output file; ingestion / import install callback; zstd thread contexts; abandoned secondary lookups; truncated row cache entry
- [x] Replication: failed chunk write no longer skipped (recovery veto + apply marker); plain replication lineage; commit delay controller stale lag; leftover checkpoint directories; restore without CURRENT; attach pin; strict term map; upload duration bound
- [x] Per-node identities and authorization over gRPC (Node / Operator / Client; insecure mode is an explicit opt-in); resync by restore-then-swap when the disk has room (`ResyncRestoreMode`, default Auto)
- [x] Mandatory lineage (fallbacks removed); `Resume()` refused on replicas; failed marker write stops following
- [x] `LockWalAsync` holder flow; rollback reads at the max snapshot; failed commit timestamp check clears the transaction; WriteUnprepared rollback forgets its WAL
- [ ] Cluster soak cannot cover restore-then-swap (fault file system tracks files by name); swap with an external `WalDir`
- [ ] Identities: separate operator secret, secret rotation; `FollowerFault` in the gRPC status DTOs; remove unused term / epoch map RPCs

## Audit #15 (2026-11-25; docs/validation.md "Audit #15: the database as Mosaik drives it, after audits #7-#14")

- [x] Mosaik's database calls traced again through the engine as audits #7-#14 left it (error contract, concurrent mix, resources at Mosaik's sizes, entry points through the changed code); earlier Mosaik tests still pass; no wrong read result; hot paths unchanged against e749664
- [x] `MosaikProfile` / `NativeMosaikProfile`: Mosaik's exact options on each engine, both resource branches (tests/Shared, CompatTests/Infrastructure)
- [x] WALs, MANIFESTs and compaction outputs preallocated like upstream (full disk: writes go on into the reserved WAL block like native); ENOTDIR is a plain IOError, not PathNotFound
- [x] WALs freed only below the recorded min_log_number_to_keep (low-resource Mosaik: 8-10x native's flush jobs before), recorded by recovery too; SwitchWAL marks an obsolete oldest WAL; per-family super version numbers
- [x] .NET 11.0.0 JIT bug: Tier0 `Interlocked.Or` / `And` with a used result wrote through a garbage address (every first HyperClock insert in a Release build failed); `Util.AtomicBits` compare-exchange loops, source scan in `AtomicBitsTests`
- [x] Mosaik soak: Mosaik's whole concurrent mix with model checks, power loss, native cross-checks (`Audit15MosaikSoak*`, `AUDIT15_SOAK_SECONDS` / `AUDIT15_SOAK_SEED`)
- [ ] Low-resource flush counts 1.5-2x native's (timing dependent, unexplained); checkpoint WAL minimum is the live one; alive-WAL scan per write with deletions disabled
- [ ] ArenaSlabPool trimming under memory pressure (a held 128 MiB content slab: 285 MiB idle RSS against native's 136 MiB)
- [ ] Not ported: sync_file_range errors (ignored), strict_bytes_per_sync (parsed only); first stats_dump at open; flush_started memory_usage
- [ ] Mosaik side (reported, not changed): 128 MiB content arena overfills the write buffer manager below ~3 GB available; flush thread dies on non-NoSpace background errors and flushes only the default family; Dispose / iterator errors escape on the managed build; empty-value stream deserializer; tracker version key can go backwards; MigrateDatabases vs the tracker family; overridden low-resource file-opening threads; database-wide properties summed per family

## Upstream v11.14.0 catch-up (2026-12-02)

Table layer (docs/validation.md "Upstream 11.14.0 catch-up: table layer (ee13e2a64..v11.14.0)"):

- [x] ea5db0c14 (#15556): BlockBuilder limits the fv8 common prefix to each user key; the managed reader already compares full keys in affected blocks; detection ported (DEBUG test hooks); db_etc3_test CommonKeyPrefix* ported; affected blocks written by native 11.12 read correctly (compat)
- [x] 8437f701c (#15589): partitioned prefix filter MultiGet with out-of-domain keys (managed was not affected; regression test)
- [x] 75e965d2a (#15514): CreateColumnFamily runs the table factory validation of DB::Open
- [x] 78eb4900c (#15586): not applicable (no external or read-only table factories)
- [x] 8fd33c2fa (#14968): tools and docs only; parallel compression with a custom index is already single-threaded
- [ ] Optional perf: a prefix-optimized seek for fv8 blocks (strip the target prefix once instead of reconstructing each probed restart key); it would then need the #15556 detection at block load
- [ ] DBIter does not record NUMBER_OF_RESEEKS_IN_ITERATION

## Upstream v11.14.0 catch-up (2026-12-02) — file metadata

- [x] 9d3733d9d: MANIFEST tags 18 / 19 (DB ownership start time, data file provenance), `DataFileProvenance` / `DataFileOrigin` on live file metadata, creation times recorded by the table builder (SstFileWriter, WAL recovery, repair), ingestion / import keep carried times, `RejectTooOldFile`, FIFO TTL of ingested files, temperature copy, ldb `manifest_dump --json`
- [x] 3993edbf3: secondary keeps its view while a newly switched-to MANIFEST does not list a column family's files yet
- [x] 9bfe67777: `Logging/JsonWriter` escaping, non-finite numbers as null
- [ ] 6bc72c508 not applicable (no compaction resume); `temperature_updated_from_file_system` never set (no `UpdateManifestForFilesState`); no mock DB clock for ownership times

## Upstream v11.14.0 catch-up (2026-12-02) — compaction, blob, options

See docs/validation.md "Upstream 11.14.0 catch-up: compaction, blob and options (ee13e2a64..v11.14.0)".

- [x] #15517 merge-before-filter compaction (`CompactionFilterMergeOrder`, `CompactionFilter.MergeOrder`, remote handshake via `CompactionService.SupportsMergeBeforeFilter`)
- [x] #15552 SetOptions skips requests that change no option value (also fixes double options losing changes below 1e-6)
- [x] #15482 a blob direct write file whose seal failed is kept and fails every later flush of its generation; #15483 already correct (space limit counted at the flush commit), documented on `EnableBlobDirectWrite`
- [x] #15538 `CompactRangeOptions.SkipMissingBlobFiles` (MissingBlobRepairIterator), VersionBuilder oldest-blob fix, history GC keeps timestamps of blob-referencing outputs
- [x] #15562 out-of-range statuses in a remote compaction result are rejected
- [ ] READ Env thread pool (#15576): no READ pool; `CompactionThreadPriority` keeps `User` = 3 (upstream `Env::Priority` now has `READ` = 3, `USER` = 4)
- [ ] Multi-scan parallel prefetched-block decompression on a bounded executor (#15409, experimental)
- [ ] Experimental live tuning (#15563) and the trace analyzer library API (#15561, #15564; no managed trace analyzer)
- [ ] `SkipMissingBlobFiles` in a db_stress-like soak (upstream added a db_stress flag)

## Cloud storage and cloud cluster (2026-12-12)

See src/RocksDb.Managed.Cloud/README.md, src/RocksDb.Managed.Cloud.Cluster/README.md, docs/cloud-soak.md.

- [x] `CloudFileSystem`: SST/blob/OPTIONS/MANIFEST/CURRENT/IDENTITY in an object store, WAL/LOCK/LOG local; background uploads with a MANIFEST upload barrier; epochs + conditional CLOUDMANIFEST fencing; delayed deletes; unlimited / bounded / zero local cache with ranged reads; readers with `RefreshAsync`
- [x] Providers on the official SDKs: S3 (`AWSSDK.S3`), Azure (`Azure.Storage.Blobs`), GCS (`Google.Cloud.Storage.V1`); conformance + scenarios on moto, Azurite, fake-gcs-server
- [x] `CloudMigration`: local -> cloud in place (WAL kept), copy of a running database, cloud -> local, destroy
- [x] Cluster: object-store lease, promises + WAL catch-up from a majority, majority-acknowledged WAL shipping, secondary-instance read replicas sharing the SST objects, step-down on background errors / lost majority, TCP transport
- [x] Chaos soak tool (multi-process, SIGKILL, chaos proxies on store and peer links)
- [x] First 4 h soak findings fixed: truncated uploads detected and rewritten (size check + CAS, GCS single-request CRC32C puts), accept loops that survive errors, unreadable lease handled
- [x] Second soak finding fixed: each epoch records its base MANIFEST, so late uploads by a superseded writer are never read
- [x] 4 h chaos soak passed on all three emulators (2026-12-13, 3.6-4.4 M acknowledged writes each, ~200 leader changes, 0 violations)
- [ ] Azure: MANIFEST as an append blob (no whole-object re-upload per sync)
- [ ] gRPC/mTLS transport for the cloud cluster (the TCP transport is unauthenticated)
- [x] Trim the CLOUDMANIFEST: it gains one epoch per writer open and is never trimmed (127 KB after 522 epochs in the 8 h soak); every open reads all of it. Done: a writer open drops epochs that created none of its base state's files (`CloudManifest.WithoutEpochsOwningNoneOf`); readers merge the epochs they knew
- [ ] Linearizable reads on the leader (read index / lease reads); followers are eventually consistent
- [ ] Persistent secondary cache for range-read blocks (survives restarts with a bounded local cache)
- [ ] Column families other than default on followers use default options (fine for reads; document per-CF comparators)
- [ ] Reader file index only grows between replica reopens (prune entries the current MANIFEST no longer names)
- [x] A superseded writer's delayed delete cannot remove a file the new epoch's base MANIFEST names: writer opens commit within half of `FileDeletionDelay` (suspend-aware clock) or start over
- [x] Delayed deletes survive writer crashes: per-epoch `PENDING-DELETES` record (ages, no cross-machine clocks); the next writer waits only the rest of the delay (S3 soak: 19k leaked SSTs when leaders lived shorter than the delay)
- [x] Cluster: a candidate renews its lease right before committing its writer epoch (`CloudStorageOptions.BeforeWriterCommit`); a candidate whose open outlasted its lease fenced the next leader and dropped what it had flushed (Azure 8 h soak, 39 violations)
