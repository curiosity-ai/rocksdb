# Validation of RocksDb.Managed against the C++ sources

Audit of the managed port (`src/RocksDb.Managed`) against the C++ tree in the repository root (RocksDB 11.14, `main`).
Each managed file was read side by side with the C++ files it cites. The audit checked:

- on-disk constants, magic numbers, tags and enum values
- byte order and field order
- boundary conditions: empty input, truncated input, overflow
- error paths: every C++ `Corruption` / `InvalidArgument` path has a managed equivalent
- option defaults against `include/rocksdb/*options*.h` and `table.h`
- algorithm fidelity
- concurrency

Status values used in the tables:

- **verified**: matches upstream. Any differences are listed and harmless.
- **fixed**: a discrepancy was found and corrected in this audit (regression tests in
  `tests/RocksDb.Managed.Tests/Validation/AuditRegressionTests.cs` unless noted).
- **known deviation**: intentional or accepted difference, with the reason.
- **not ported**: an upstream feature a user could hit that the port lacks.

The existing tests and the native compat tests back many "verified" entries. These include the byte-identical
WriteBatch, SST, MANIFEST and filter comparisons and the WAL read/write tests in both directions. Ports of upstream
test vectors added by this audit:

- `db/db_iter_test.cc`: DBIterator1..14, SeekToLastOccurrenceSeq0, the lower-bound tests and a SeekForPrev
  upper-bound clamp. See `Iterators/DbIterUpstreamTests.cs`.
- `util/coding_test.cc`: fixed-width encodings, varints, overflow and truncation, length-prefixed slices, zigzag.
- `db/dbformat_test.cc`: value-type validation in ParseInternalKey.

## Util

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Util/Coding.cs` | `util/coding.h`, `util/coding_lean.h` | verified. Varint32 5th-byte truncation, overflow and truncation failures, and zigzag all match. Upstream coding_test vectors ported. |
| `Util/Crc32C.cs` | `util/crc32c.{h,cc}` | verified (Mask/Unmask delta `0xa282ead8`, 3-way interleave equals the serial CRC; existing tests cover every length and alignment) |
| `Util/Hash.cs` | `util/hash.{h,cc}`, `util/fastrange.h` | verified. `Hash()` sign-extends the tail bytes, seeds 0xbc9f1d34 / 397, Bijective(Un)Hash2x64 constants match. |
| `Util/HashXxph3.cs` | `util/xxph3.h` | verified by upstream `hash_test.cc` vectors (existing tests) |
| `Util/Comparator.cs`, `Util/Comparators.cs` | `include/rocksdb/comparator.h`, `util/comparator.cc` | verified. Bytewise and reverse separator/successor match line by line, as do IsSameLengthImmediateSuccessor and the u64ts ordering. |
| `Util/ByteCompare.cs` | (memcmp) | verified (sign-equivalent to `SequenceCompareTo`, tested) |
| `Util/PooledBufferWriter.cs` | (std::string buffers) | verified (no format impact) |

## Compression

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Compression/CompressionType.cs` | `include/rocksdb/compression_type.h` | verified (byte values) |
| `Compression/BlockCompression*.cs` | `util/compression.{h,cc}` (BuiltinCompressionManagerV2, StartCompressBlockV2, ExtractUncompressedSize), `block_based_table_builder.cc` (max_compressed_bytes_per_kb capped at 1023) | verified for framing, level sanitization and the LZ4/LZ4HC level mapping. Known deviations: (1) a configured BZip2/Xpress type stores blocks uncompressed, where upstream falls back to the default compressor; (2) LZ4 acceleration > 1 runs with acceleration 1; (3) zlib output differs from native's (not byte-identical): inputs above 16 KiB are deflated in independent 16 KiB chunks (sync flush, no final block, then an empty final block) so a native inflater with window_bits -14 accepts them (.NET's deflater has a 32 KiB window on both target frameworks; .NET 11's DeflateEncoder could set the window but .NET 10 has no such API) -- compat: `BlobCompatTests.LargeZlibBlobsAndBlocksReadableBothWays` (64 KiB zlib data blocks and 16 KiB..150 KB zlib blobs written by managed, read, relocated and extended by native, read back); (4) the ZSTD frame checksum option is ignored. All output stays readable by native. |
| `Compression/BlockCompression.Dictionary.cs`, `CompressionDictionary.cs` | `util/compression.{h,cc}` (CompressionDict / UncompressionDict, ZSTD_TrainDictionary / ZSTD_FinalizeDictionary, BuiltinZSTDCompressorV2 / BuiltinLZ4CompressorV2WithDict dictionary paths, Zlib_DecompressBlock) | **ported.** ZSTD with raw, trained (ZDICT_trainFromBuffer) and finalized (ZDICT_finalizeDictionary) dictionaries via ZstdSharp's port of the same zstd: dictionaries and dictionary-compressed blocks are byte-identical to native. Reading LZ4, zlib (dictionary replayed as a stored deflate block) and Snappy (dictionary ignored, as upstream) dictionary tables. Known deviations: LZ4HC with a dictionary compresses with fast LZ4 (same wire format); zlib writes without the dictionary (.NET has no preset-dictionary deflate); both stay readable by native. Parallel compression: see "Parallel compression and per key-value protection" below. |
| `Compression/Lz4BlockEncoder.cs` | `lz4.c` (LZ4_compress_generic, byU16 / noDict / limitedOutput, LZ4_count) as linked into RocksDB | **ported.** Fast LZ4 for inputs below 64 KiB + 11: byte-identical to native LZ4_compress_fast (compat test), 1.4 - 1.7x faster than K4os (docs/perf.md "LZ4 encoder and parallel compression"). Acceleration > 1 is not supported (as before); LZ4HC, larger inputs and decoding use K4os. |

## WAL

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Wal/LogFormat.cs` | `db/log_format.h` | verified (record types 0..11, 130, 131; header sizes 7/11; safe-ignore mask) |
| `Wal/LogWriter.cs` | `db/log_writer.{h,cc}` | verified. The fragmentation loop, the trailer, the legacy vs recyclable header choice (SetCompressionType always uses the legacy header) and the metadata records with MaybeSwitchToNewBlock all match. |
| `Wal/LogReader.cs` | `db/log_reader.{h,cc}` (Reader) | verified. ReadPhysicalRecord, the per-recovery-mode corruption reporting, recycled-log handling, the uncompress loop, UnmarkEOF and predecessor-WAL verification all match. Upstream `log_test.cc` was already ported (47 tests). **Not ported:** XXH3 `record_checksum` output. |
| `Wal/FragmentBufferedLogReader.cs` | `db/log_reader.cc` (FragmentBufferedReader) | verified (record-type switch and recycled-log handling); managed deviations for tailing reused WALs, see "Tailing reused WALs" |
| `Wal/WalMetadataRecords.cs` | `util/compression.h` (CompressionTypeRecord), `util/udt_util.h`, `db/dbformat.h` (PredecessorWALInfo) | verified |
| `Wal/WalStreamingCompression.cs` | `util/compression.cc` (ZSTDStreamingCompress/Uncompress) | verified (`ZSTD_e_end` with the checksum flag on; same output loop condition) |

## Table and filters

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Table/BlockBuilder.cs` | `table/block_based/block_builder.{h,cc}`, `data_block_footer.cc` | verified, including the fv8 common-prefix rewrite and the size estimate. **Ported:** separated key/value storage (separate_key_value_in_data_block: value-offset varint at restart entries, values section, values_section_offset footer word, bit 28) and the uniformity hint (ScanForUniformity / UniformDataTracker / ReadBe64FromKey, bit 29); data and index blocks are byte-identical to native 11.12 (FormatFeatureCompatTests). |
| `Table/Block.cs`, `BlockIter.cs` | `block.cc` (Block ctor, BlockIter::ParseNextKey), `data_block_footer.cc` | verified (footer bits 28..31, restart validation against the keys section). Separated key/value blocks are read: restart entries take their value from values_section + value_offset, the others follow the previous value. Deviation: restart entries are recognized by their offset (restart array) instead of entry index modulo block_restart_interval (equivalent for well-formed blocks, no table property needed). `is_uniform` is exposed (Block.IsUniform) and used by index_block_search_type kAuto; kInterpolation / kAuto index search is ported (see "Small gaps closed (2026-11-03)"). |
| `Table/BlockIter.cs` | `block.cc`, `block_util.h` (DecodeEntry / DecodeKeyV4) | verified (3-byte minimum, shared/non-shared bounds, value-delta decoding) |
| `Table/BlockHandle.cs` | `table/format.cc` (BlockHandle, IndexValue incl. fv8 escape) | verified |
| `Table/Footer.cs` | `table/format.{h,cc}` (Footer, FooterBuilder) | verified (fv2..8, extended magic, context checksum, metaindex gap, legacy magic is NotSupported) |
| `Table/BlockChecksum.cs` | `table/format.cc`, `reader_common.cc` | verified (XXH3 last-byte modifier, context modifier) |
| `Table/BlockFetcher.cs` | `table/block_fetcher.cc` | verified (truncated read and checksum mismatch raise Corruption) |
| `Table/DataBlockHashIndex.cs` | `data_block_hash_index.{h,cc}` | verified (sentinels 255/254, odd bucket count, Initialize bounds) |
| `Table/IndexBuilder.cs` | `index_builder.{h,cc}` (ShortenedIndexBuilder, PartitionedIndexBuilder), `flush_block_policy.cc` | verified by the byte-identical index-block compat tests; partitioned indexes (kTwoLevelIndexSearch, metadata_block_size, coupled and decoupled filter partitions) are byte-identical to native SstFileWriter for fv2..8 (partitions, top level, index properties). kHashSearch (HashIndexBuilder: `rocksdb.hashindex.prefixes` / `rocksdb.hashindex.metadata`, written before the index like BuiltinIndexFactoryBuilder::FinishAndWrite) is byte-identical to native for fv3..8; out-of-domain keys reproduce upstream's unchecked Transform (a fixed-length prefix read from the internal key). Index entries after super block alignment padding force a full key/value (fv &lt;= 7) or use the value-delta escape (fv8); the uniformity hint is counted in `rocksdb.num.uniform.blocks`. |
| `Table/FilterBlockBuilder.cs`, `PinnedFilterPartitions.cs` | `full_filter_block.cc`, `partitioned_filter_block.cc`, `filter_block_reader_common.cc` | **ported.** Full and partitioned filter builders with prefix extractors (whole key + prefix as "alt", boundary prefixes at partition cuts, keys_per_partition), decouple_partitioned_filters on/off; byte-identical to native. The reader uses partitioned filters (partition index seek, partitions pinned without cache_index_and_filter_blocks, block cache otherwise), RangeMayExist / IsFilterCompatible for prefix seeks. |
| `Table/TableProperties.cs` | `table/table_properties.cc`, `table/meta_blocks.cc` | verified. Property names match, unsorted keys raise Corruption, and malformed u64 values are skipped. Trivial difference: a malformed `rocksdb.deleted.keys` value is not copied to the user properties. |
| `Table/BlockBasedTableBuilder.cs`, `BlockBasedTableReader.cs`, `BlockBasedTableIterator.cs`, `TableFormatOptions.cs`, `BlockCacheStatistics.cs` | `block_based_table_{builder,reader,iterator}.cc` | verified at the format level by the byte-identical SST compat tests (fv2..8 × checksums × compressions). Ported in this round: prefix extractor (`rocksdb.prefix.extractor.name`, prefix filtering property, table extractor recreated from its id when the configured one differs, PrefixExtractorChanged), prefix seek in the table iterator (CheckPrefixMayMatch on Seek/SeekForPrev), point lookups through the prefix filter when whole_key_filtering is off, partitioned index writing and partitioned filter reading/writing, pin_top_level_index_and_filter, dictionary buffering/sampling (kBuffered state, prime-stride sampling, `rocksdb.compression_dict`; like upstream, `num_data_blocks` does not count blocks replayed from the buffer). User-defined timestamps: see "User-defined timestamps". Ported later: block_align (padding + FlushBlockBySizePolicy align rule, index value delta encoding off), super_block_alignment_size / _space_overhead_ratio (WriteMaybeCompressedBlockImpl padding, skip_delta_encoding), UseCommonPrefixForIndex gate, kHashSearch write + HashIndexReader / BlockPrefixIndex (point lookups and MultiGet prefix-seek the index when the prefix extractor is unchanged; iterators keep total-order index seeks), user table properties collectors (`TablePropertiesCollector`, see below). Parallel compression: see "Parallel compression and per key-value protection" below. pin_l0_filter_and_index_blocks_in_cache and the partition pinning tiers: `Table/BlockBasedTableReader.MetadataPinning.cs` (`MetadataPins.Compute`), audit #4. |
| `Table/Filters/FilterBitsReaders.cs` | `filter_policy.cc` (GetBuiltinFilterBitsReader) | verified. Every reserved or unknown encoding maps to AlwaysTrue, and an empty filter maps to AlwaysFalse. A Ribbon filter shorter than its metadata raises Corruption (undefined behavior upstream). |
| `Table/Filters/BloomImpl.cs`, `FilterBitsBuilders.cs`, `Standard128Ribbon.cs`, `BuiltinFilterPolicies.cs`, `FilterContracts.cs` | `util/bloom_impl.h`, `filter_policy.cc`, `util/ribbon_*.h` | verified by the byte-identical filter compat tests. `optimize_filters_for_memory` (AllocateMaybeRounding, aggregate_rounding_balance_, GetNumProbes after rounding) is ported with a model of the allocator's `malloc_usable_size` (`Filters/FilterAllocationModel.cs`): glibc on Linux (the NuGet librocksdb.so), none elsewhere (native builds without ROCKSDB_MALLOC_USABLE_SIZE). Known deviation: glibc is not fully deterministic (a free chunk up to 24 bytes larger may be returned unsplit; requests of 128 KiB+ depend on mmap vs heap top), so Ribbon filters (16-byte granularity) can occasionally be one rounding step smaller than native's; Bloom filters below 128 KiB match byte for byte. Readers are unaffected. |

## Db: formats, metadata and the memtable

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Db/DbFormat.cs` | `db/dbformat.{h,cc}` | **fixed.** `TryParseInternalKey` accepted every type below `kTypeMaxValid`, including the WAL-only types (LogData, ColumnFamily*, XID markers), and rejected `kTypeMaxValid`. It now implements `IsExtendedValueType` exactly, and `IsValueType` / `IsExtendedValueType` helpers were added. (low) |
| `Db/InternalKey.cs` (InternalKey, LookupKey, IterKey) | `db/dbformat.h`, `db/lookup_key.h` | verified. `InternalKey.Valid` inherits the fix above. |
| `Table/TablePropertiesCollector.cs`, `BlockBasedTableBuilder.cs`, `Db/FlushJob.cs`, `Compaction/CompactionJob.cs`, `Db/SstFileWriter.cs` | `include/rocksdb/table_properties.h`, `db/table_properties_collector.{h,cc}`, `table/meta_blocks.cc` (NotifyCollectTableCollectorsOn*), `utilities/table_properties_collectors/compact_on_deletion_collector.cc`, `db/builder.cc` / `compaction_outputs.cc` (marked_for_compaction) | **ported.** Collectors of `ColumnFamilyOptions.TablePropertiesCollectorFactories` run for flushes, compactions and SstFileWriter with the factory Context (cf id, level, num_levels); AddUserKey per entry (incl. range deletions, file size = bytes written so far), BlockAdd per data block (compressed-size estimates are 0: no sample_for_compression), Finish properties merged with first-wins semantics before the internal collectors'; `rocksdb.property.collectors` lists all factory names like native (compat-checked with CompactOnDeletionCollector); NeedCompact sets marked_for_compaction. Exceptions from AddUserKey / BlockAdd are ignored and from Finish drop that collector's properties (upstream logs a non-OK Status). CompactForTieringCollector ported later (see "Small gaps closed (2026-11-03)"). Not ported: readable properties logging. |
| `Db/InternalKeyComparator.cs` | `db/dbformat.{h,cc}`, `index_builder.cc` (FindShortestInternalKeySeparator) | verified |
| `Db/VersionEdit.cs` | `db/version_edit.{h,cc}`, `db/wal_edit.cc` | verified. All tags match, as do the NewFile4 custom-tag order, the forward-compat masks (`1<<13` and custom `1<<6`), the signed path_id, the u64 kNewFile seqno defaults and the error messages. `IsValidInternalKey` now delegates to `DbFormat.IsExtendedValueType`. Known deviation: string fields (db id, comparator, CF name) go through UTF-8, so CF names containing invalid UTF-8 bytes would not round-trip byte for byte. |
| `Db/FileMetaData.cs` (+ BlobFileAddition/Garbage, WalAddition) | `db/version_edit.h`, `db/blob/blob_file_{addition,garbage}.cc`, `db/wal_edit.cc` | verified (blob additions/garbage are now applied to versions, see "Integrated BlobDB") |
| `Db/FileNames.cs` | `file/filename.cc`, `util/string_util.cc` (ConsumeDecimalNumber), `db/manifest_ops.cc` | verified (ParseFileName branch for branch, SetCurrentFile protocol, CURRENT parsing). The deviation for an info-log prefix match is documented in the file. |
| `Db/Manifest.cs`, `Db/ManifestLog.cs` | `db/version_edit_handler.cc`, `db/version_set.cc` (AtomicGroupReadBuffer), `db/version_builder.cc`, `db/wal_edit.cc` (WalSet) | verified (atomic groups, CF add/drop, monotonic per-CF log numbers, max min-log, NewestFirstByEpochNumber and BySmallestKey). Comparator/num_levels validation ported (see "User features"). full_history_ts_low is applied, kept in new-MANIFEST snapshots and recovered. UDT boundary padding (persist_user_defined_timestamps = false) ported, see "User-defined timestamps in memtable only". Best-efforts recovery and WAL tracking: see "Recovery, WAL tracking, space and I/O limits" below. |
| `Db/WriteBatch.cs`, `Db/WriteBatchReader.cs`, `Db/IWriteBatchHandler.cs` | `db/write_batch.cc` | verified. Every tag and error string of ReadRecordFromWriteBatch is covered, along with the count check and TimedPut unpacking. A TimedPut value shorter than 8 bytes raises Corruption (undefined behavior upstream). |
| `Db/MemTable.cs` | `db/memtable.{h,cc}` | **fixed.** Concurrency (medium): the fragmented range-tombstone cache published the list and its version as two separate fields. A reader racing a rebuild could pair the previous list with the new version and miss a tombstone visible to its snapshot (a deleted key could reappear). The list and version are now published together as one immutable object. The regression test is a stress test, so it may not catch the race on every run. Get/SaveValue and ShouldFlushNow were checked and match. **Ported:** memtable bloom (DynamicBloom in the arena, `memtable_prefix_bloom_size_ratio` / `memtable_whole_key_filtering`; Get and MultiGet skip the skiplist on a bloom miss, prefix-mode iterators on Seek/SeekForPrev), insert hints (`memtable_insert_with_hint_prefix_extractor`, InlineSkipList::InsertWithHint with a per-prefix splice), inplace_update_support (MemTable::Update / UpdateCallback with striped reader/writer locks, the inserter's DB-read fallback for inplace_callback, CheckConcurrentWritesSupported). Deviations: the locks are spin locks over an int array; Get copies an in-place-updatable value under the read lock into a per-thread buffer; during WAL recovery an inplace_callback for a key not in the memtable sees no existing value (upstream fails the replay with NotSupported). |
| `Db/MemTableSupport.cs`, `Db/MemTableRangeTombstones.cs` | `db/column_family.cc` (arena sanitize), `db/range_tombstone_fragmenter.cc` | verified. The fragmenter is a simplified port that keeps every seqno and applies snapshot striping at query time. |
| `Db/GetContext.cs` | `table/get_context.cc` | verified (range-deletion override of value types); timestamp of the first matched entry (UDT) |
| `Db/MergeHelper.cs`, `Db/MergeOperator.cs` | `db/merge_helper.{h,cc}`, `db/merge_context.h` | verified. Key choice and type rewrite after a full merge, the PartialMergeMulti fold, compaction-filter skip-until and the range-delete check per operand all match. Wide-column base values ported (TimedFullMergeWithEntity, see "User features"). full_history_ts_low handling of MergeUntil ported (UDT). OpFailureScope (kMustMerge keeps the operands, kDefault = kTryMerge) and FullMergeV3 ported in the third pass, see "TTL merges, merge failure scope, FullMergeV3, transaction APIs". Blob base values are fetched through the compaction's blob fetcher (see "Integrated BlobDB"). |
| `Db/MergeHelper.BuiltinOperators.cs` | `utilities/merge_operators/uint64add.cc`, `string_append/stringappend.cc`, `db/merge_operator.cc` | verified (names, malformed values count as 0, ',' delimiter). The other built-ins: see "Built-in merge operators". |
| `Db/RangeDelAggregator.cs` | `db/range_del_aggregator.{h,cc}` (incl. TruncatedRangeDelIterator) | verified (truncation with kTypeMaxValid and seq-1, read and compaction stripes) |
| `Memtable/InlineSkipList.cs` | `memtable/inlineskiplist.h` | verified. Node layout, splice logic and CAS insert match, with acquire/release on links. The random height uses 32-bit xorshift; this only affects performance. |
| `Memory/Arena.cs`, `ConcurrentArena.cs`, `BlockBufferPool.cs` | `memory/arena.{h,cc}`, `memory/concurrent_arena.{h,cc}` | verified (OptimizeBlockSize clamp and alignment) |

## Db: iterators

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Db/Iterators/DbIter.cs` | `db/db_iter.cc` | verified. FindNextUserEntry with the reseek, MergeValuesNewToOld, ReverseToForward / ReverseToBackward, PrevInternal, FindValueForCurrentKey(+UsingSeek), FindUserKeyBeforeSavedKey and bounds clamping were compared line by line, and 14 upstream tests were added. Range tombstones: every visible entry is checked against the RangeDelAggregator (pre-7.x scheme) and a covered entry makes the child that produced it skip the covered range in one seek where its files are older than the tombstone (`SkipCoveredForward` / `SkipCoveredBackward`, the effect of upstream's MergingIterator SkipNextDeleted / SkipPrevDeleted reseeks). Deviation: tombstones are not heap entries and level iterators emit no sentinel keys; skipping uses the files' seqno ranges instead of the level-order invariant, so only entries the per-entry check would drop are skipped (same results as before; the deleted-range benchmark is faster than native, see perf.md). Reverse steps pin data blocks (`PinnedIteratorsManager`, TempPinData / ReleaseTempPinnedData / IsValuePinned, ReadOptions.pin_data) instead of copying values; FindValueForCurrentKey's merge operands are referenced in place too (forward merges still copy). The reverse functions run as one resumable state machine shared by the sync and the async API (PrevAsync / SeekForPrevAsync / SeekToLastAsync await block reads); the ReverseToForward of NextAsync awaits as well. Prefix seek ported: prefix_same_as_start (PrefixCheck / ShouldSetPrefix), expect_total_order_inner_iter_ re-seeks on direction changes, max_skip_ disabled for SeekToFirst/SeekToLast in prefix mode, total_order_seek / auto_prefix_mode; `LevelIterator` invalidates past the seek prefix after skipping a file (LevelIterator::Seek). Identical results to native on native- and managed-written DBs (compat tests). Wide-column entities ported (IsEntity / Columns, merges onto entities). Blob values ported (see "Integrated BlobDB"). User-defined timestamps ported (see "User-defined timestamps"). **Not ported:** read callbacks, tombstone-run conversion. |

| `Db/Iterators/MergingIterator.cs` | `table/merging_iterator.cc`, `util/heap.h` | verified (SwitchToForward / SwitchToBackward protocol; async positioning in both directions, async direction switches; range tombstones: see DbIter) |
| `Db/Iterators/PinnedIteratorsManager.cs` | `db/pinned_iterators_manager.h`, `BlockBasedTableIterator` cleanup delegation (`DelegateCleanupsTo`), `InternalIterator::IsValuePinned` | **ported** for data blocks: the table iterator hands the block it leaves to the manager while pinning; memtable values are always pinned (arena memory at fixed addresses). Not ported: pinning of whole iterators (PinIterator), key pinning (IsKeyPinned). |
| `Db/Iterators/LevelIterator.cs` | `db/version_set.cc` (LevelIterator) | verified. SeekForPrev before the first file reads file 0 instead of returning early; the result is the same. |
| `Db/Iterators/Iterator.cs`, `DbIteratorFactory.cs`, `InternalIterator.cs`, `EmptyIterator.cs`, `MemTableInternalIterator.cs`, `TableInternalIterator.cs` | `db/arena_wrapped_db_iter.cc`, `table/internal_iterator.h` | verified (wrappers) |

## Options

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Options/ColumnFamilyOptions.cs` | `include/rocksdb/{options,advanced_options}.h`, `db/column_family.cc` | **fixed.** `ArenaBlockSize` defaulted to 1 MiB, while upstream defaults to 0 and derives min(1 MiB, write_buffer_size/8), 4 KiB aligned. With a small `WriteBufferSize` a fresh memtable already asked for a flush: this is the todo item "small WriteBufferSize with default ArenaBlockSize trips Debug.Assert", and in release builds it caused flush churn. The default is now 0, which `MemTableOptions.GetEffectiveArenaBlockSize` already maps to the upstream derivation. (medium) Known deviation: OPTIONS files now carry `arena_block_size=0` (native writes the sanitized value); both sides load it. Other defaults checked: LZ4 compression, level0 20/36 triggers, 64 MiB target file size, 256 MiB level base, dynamic level bytes, max_sequential_skip 8. `ttl` stores the sanitized 30 days instead of the `0xfffffffffffffffe` sentinel. |
| `Options/BlockBasedTableOptions.cs` | `include/rocksdb/table.h` | verified (fv7, XXH3, 4 KiB blocks, restart 16/1, decouple_partitioned_filters, optimize_filters_for_memory, readahead sizes) |
| `Options/DbOptions.cs`, `CompressionOptions.cs`, `OperationOptions.cs`, `IngestExternalFileOptions.cs`, `OptionEnums.cs`, `OptionsBase.cs` | `include/rocksdb/options.h`, `compression_type.h` | verified. Audit #3 compared every default with `options.h`, `advanced_options.h`, `advanced_compression.h` and `universal_compaction.h` (all match; `delayed_write_rate` stores the sanitized 16 MiB) and the enum values and names. |
| `Options/OptionsFile.cs`, `OptionTypeInfo.cs` | `options/options_parser.cc`, `util/string_util.cc` (Escape/UnescapeOptionString) | verified (comment and escape handling, section rules, duplicate statements keep the first) |

## Cache and Env

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Cache/LruCache.cs` | `cache/lru_cache.{h,cc}`, `cache/sharded_cache.cc` | verified (Release/Erase ref-count transitions, per-shard capacity rounding); re-audited line by line in audit #3 |
| `Cache/HyperClockCache.cs` | `cache/clock_cache.{h,cc}` (fixed table) | verified line by line in audit #3 (see "Audit #3"). |
| `Cache/CacheKey.cs`, `Cache/BlockCache.cs` | `cache/cache_key.cc`, `include/rocksdb/cache.h` | verified (existing tests) |
| `Env/*` | `env/`, `file/` | managed-only; design-reviewed in audit #3 (rename plus directory fsync, fdatasync, truncate on close, OFD LOCK interop is compat-tested). Not a persisted format. |

## Db: database layer (audit #2)

Audit of the DB layer against `db/db_impl/*.cc`, `db/version_set.cc`, `db/version_builder.cc`, `db/column_family.cc`,
`db/write_thread.cc`, `db/flush_job.cc`, `db/memtable_list.cc`, `db/table_cache.cc`, `db/compaction/*`,
`db/external_sst_file_ingestion_job.cc`, `db/transaction_log_impl.cc`, `db/wal_manager.cc`, `utilities/checkpoint` and
`db/db_impl/db_impl_secondary.cc`. The focus was durability ordering, crash consistency, concurrency and semantics
rather than formats (audit #1). Regression tests are in `tests/RocksDb.Managed.Tests/Db/DbLayerAuditTests.cs` and
`Db/DbCrashConsistencyTests.cs` unless noted.

New test infrastructure:

- `Db/TestHooks.cs` (src): a lite TEST_SYNC_POINT. Named callbacks, invoked only in DEBUG builds
  (`[Conditional("DEBUG")]`), at `DBImpl::RunCompaction:Start` / `:BeforeLogAndApply`,
  `DBImpl::FlushMemTables:Start` / `:BeforeLogAndApply`, `VersionSet::LogAndApply:BeforeManifestWrite` and
  `DBImpl::GetImpl:AfterSuperVersion`.
- `tests/.../Db/FaultInjectionFileSystem.cs`: wraps `MemoryFileSystem`. It fails the N-th mutating operation (and
  every later one, or only that one), optionally with a torn append, can fail the next append to a named file, and
  counts open file handles and locks for leak checks.
- `DbCrashConsistencyTests`: a deterministic workload (puts, deletes, range deletes, sync writes, manual flushes,
  background flushes and compactions, two column families) crashed at about 300 operation indices. It covers power
  loss (unsynced data and directory entries dropped) and process kill with torn writes. After each crash the test
  checks that the DB reopens, that synced (or, for a kill, all acknowledged) writes survive, that the state equals
  some prefix of the issued writes in both CFs, that Get and the iterator agree, and that the DB keeps working
  afterwards. It also asserts that no file handle or LOCK leaks after a failed close or a failed open.
- `ConcurrentStressWithInvariants` runs 2 x 2.5 s. Writers (async and batched) overwrite keys while readers do Get,
  snapshot re-reads and full scans, a thread runs flushes and CompactRange, and another creates, flushes and drops
  column families while one of their iterators is open. It checks that a key is never missing or mis-valued, that
  a snapshot's view does not change, that iterator counts are right, that no background error occurs, and that
  everything survives a reopen.

| Area (managed) | C++ source(s) | Status |
|---|---|---|
| `VersionSet.LogAndApplyAsync`: edits for dropped column families | `version_set.cc` ProcessManifestWrites / LogAndApply (`IsDropped` -> ColumnFamilyDropped) | **fixed (high).** A flush or compaction that checked `Dropped` before calling LogAndApply could append its edit after the drop record. The next open then failed with "MANIFEST record referencing unknown column family", making the DB unopenable. LogAndApply now rejects the edit under the MANIFEST lock, which also serializes drops. |
| `VersionSet.LogAndApplyAsync`: failed MANIFEST write | ProcessManifestWrites (`descriptor_log_.reset()`, keep the new MANIFEST when only the CURRENT update failed) | **fixed (high).** After a failed, possibly torn, append, later edits were appended to the same MANIFEST behind the torn record, and recovery dropped them (a column family created afterwards was lost). The next edit now rolls to a new MANIFEST. If writing a new MANIFEST succeeded but the CURRENT update failed, that MANIFEST is no longer deleted, since CURRENT may already name it. |
| `VersionSet` last_sequence in edits | LogAndApplyHelper (`max_last_sequence` / `descriptor_last_sequence_`) | **fixed (medium, with ingestion below).** The recorded last sequence never decreases and covers the largest seqno of the added files. |
| `DbImpl.Ingest` sequence publication | `DBImpl::IngestExternalFiles` (SetLastSequence after LogAndApply) | **fixed (medium).** The last sequence was published before the MANIFEST write, so a snapshot taken during that window had the ingested seqno but did not see the files, and its view changed once they were installed. It is now published together with the super version install. |
| `DbImpl.Read` Get / GetAsync / NewIterator | `DBImpl::GetImpl`, `NewIteratorImpl` (reference SV, then read the sequence) | **fixed (medium).** The read sequence was taken before the super version. A flush followed by a (non-bottommost) compaction in between could drop the version visible at that sequence, so a Get returned an older, overwritten value. The deterministic test reproduces this: it returned `v0` after `v1` and `v2` were written. Snapshot validation now also happens before the reference, so a bad snapshot no longer leaks a super version reference. |
| Drop CF during flush | `DBImpl::DropColumnFamilyImpl`, MemTableList refs, FlushJob | **fixed (medium).** Drop released the CF's immutable memtables while a flush still read them (arena freed under the reader). It also disposed the CF's table cache under readers, iterators and compactions that still held its versions. The flush also unreferenced the memtables a second time, which tripped an assert in debug builds. Now the flush holds its own memtable references, a drop that commits right after the flush's MANIFEST write is detected, and dropped CFs keep their table cache until close (their files are evicted as they become obsolete). |
| `DbImpl.Open` WAL replay, point-in-time recovery | `RecoverLogFiles` / `MaybeReviseStopReplayForCorruption` / `MaybeHandleStopReplayForCorruptionForInconsistency` | **fixed (high).** After a corrupted record, PIT recovery stopped reading every later WAL. Upstream keeps reading and resumes when a record continues the sequence, which is the case for writes made after an earlier PIT recovery with `avoid_flush_during_recovery`. Those synced writes were lost on the next restart. An IO error is now fatal in PIT mode, and the "SST file contains data beyond the point of corruption" consistency check was added. Read-only open follows the same rules. |
| `DbImpl.Write` group commit: cancellation | WriteImpl (no cancellation) | **fixed (medium).** The leader passed its own CancellationToken to the WAL append and sync. Cancelling the leader's call could abandon a half-written group record in the middle of the WAL (subsequent records then follow a torn one) and failed followers that never asked to be cancelled. WAL I/O is no longer cancellable once the group is committed, and FlushWAL is likewise not cancellable. |
| `DbImpl.Write` SwitchMemtable failure | `DBImpl::SwitchMemtable` (SetBGError on failure) | **fixed (medium).** A failure creating the new WAL or syncing the old one leaked the new WAL's file handle and left writes enabled. The handle is now closed, the file deleted, and a background error set. Found by the crash sweep's handle-leak check. |
| Close vs queued writers / unbatched operations | `DBImpl::CloseHelper`, WriteThread | **fixed (medium).** A writer or flush queued behind close became leader after close. Writers failed with a NullReferenceException wrapped as IOError (and set a background error); a queued flush could create a new WAL after the LOCK was released. Both now fail with ObjectDisposedException. |
| `DbImpl.Open` column family options | `SanitizeCfOptions` (db/column_family.cc) | **fixed (medium).** Out-of-range options were used as given. They are now sanitized like upstream: write_buffer_size clipped to [64 KiB, 64 GiB], max_write_buffer_number >= 2, min_write_buffer_number_to_merge, num_levels (>= 2 for leveled, >= 3 for universal with ingest-behind), level0 trigger ordering (stop >= slowdown >= compaction trigger), FIFO L0 triggers, max_bytes_for_level_multiplier, soft/hard pending-compaction limits, dynamic level bytes only for leveled with one path, and max_compaction_bytes = 25 x target. The OPTIONS file records the sanitized values, like native. Two existing stall tests relied on unsanitized triggers and now block compaction with a test hook instead. Not ported: memtable factory and ttl/periodic adjustments (the managed defaults are already the sanitized values). |
| WAL sync, MANIFEST + CURRENT ordering | `DBImpl::WriteToWAL`, `SyncWAL`, `SetCurrentFile`, `ProcessManifestWrites` | verified. The WAL is synced (plus a directory fsync for a new WAL) before a sync write is acknowledged. Unlike upstream, the managed SwitchMemtable syncs the old WAL eagerly instead of on the next sync write (stricter). A MANIFEST edit is synced before its version is installed. A new MANIFEST is fully written and synced, then CURRENT is written to a temp file, synced, renamed, and the directory fsynced. Table files are synced, and their directory fsynced, before the MANIFEST edit that adds them. |
| Obsolete file deletion | `FindObsoleteFiles` / `PurgeObsoleteFiles` | verified. Table files become obsolete only when the last version referencing them is released, which happens after the MANIFEST edit that dropped them is durable and every reader (super version, iterator, compaction input version) is gone. A file moved trivially is referenced before the old version is released. WALs are deleted only below the minimum log number of all live CFs, never the current WAL. MANIFESTs are deleted only after the new one is installed. Deletions are deferred while `DisableFileDeletions` is in effect (checkpoints). |
| `min_log_number_to_keep` (multi-CF, non-2PC) | `PrecomputeMinLogNumberToKeepNon2PC`, SwitchMemtable empty-CF log number bump | verified. Matches upstream, including the in-memory-only log number advance of empty CFs. Covered by the two-CF crash sweep. |
| Sequence publication vs memtable visibility | WriteImpl, PipelinedWriteImpl, `SetLastSequence` | verified. Sequences are allocated before the WAL write and published only after every memtable insert of the group succeeded (with parallel memtable inserts by the writer that finishes last, after every writer counted down). A failed memtable insert (e.g. a per-key checksum mismatch) leaves the group unpublished and sets a fatal background error with reason kMemTable (HandleMemTableInsertFailure), so readers never see a published partial group; the entries inserted before the failure stay in the memtable above the last sequence until the DB is reopened (see "Recovery and write path (second review)"). With pipelined writes the sequences are allocated by the WAL stage and each memtable group publishes its last sequence after its inserts; memtable groups run one at a time in WAL order, so publication stays monotonic and a write is never visible before every earlier write (test PipelinedWalStageOverlapsMemtableStage). After recovery the last sequence is the maximum of the MANIFEST value and the last replayed record. |
| `Db/SuperVersionCache.cs`, `DbImpl.GetAndRefSuperVersion` / `ReturnAndCleanupSuperVersion` | `ColumnFamilyData::GetThreadLocalSuperVersion`, `ReturnThreadLocalSuperVersion`, `ResetThreadLocalSuperVersions` (kSVInUse / kSVObsolete) | **ported** with per-processor slots instead of thread-local ones. Slots are reset under the mutex before the old super version's CF reference is released (InstallSuperVersion) and when the DB closes (a dropped CF keeps its last super version for reads through its handle until then). Because two threads can share a slot, a reader that finds kSVInUse takes a plain reference, and a cached super version that is no longer current is released instead of used (`PointReadsNeverUseAnObsoleteCachedSuperVersion`). |
| `TableCache.GetReaderForVersion`, `TableCacheStore.TryGetPinned` | `Version::Get` on the pinned `fd.table_reader` (max_open_files = -1) | **ported.** While the DB-wide table cache is unbounded, the first lookup through a referenced version pins the reader with one extra reference (kept until the file is evicted as obsolete or the CF / DB closes, also if SetDBOptions bounds the cache later, like upstream's pinned handles); later lookups take no per-call reference. Bounded caches reference as before. |
| Torn MANIFEST / WAL tails | `log::Reader`, VersionSet::Recover | verified by the process-kill sweep (torn appends at about 120 points). |
| `WriteThread` (pipelined writes) | `db/write_thread.cc` (LinkGroup, the pipelined branch of ExitAsBatchGroupLeader, EnterAsMemTableWriter, ExitAsMemTableWriter, WaitForMemTableWriters, newest_memtable_writer_), `db/db_impl/db_impl_write.cc` (PipelinedWriteImpl, WaitForPendingWrites) | **ported.** The memtable writer queue is a locked linked list like the batch queue (upstream: lock-free list). The WAL leader completes the writers that do not write to the memtables (failed callback, WAL-only prepares, WAL errors), links the others to the memtable queue and only then hands WAL leadership on, so memtable groups follow WAL order; memtable groups are bounded like upstream (size cap of max_write_batch_group_size_bytes / 8 without concurrent memtable writes; a batch with merge operands alone with them). Memtable groups of two or more plain writers insert in parallel, as in the non-pipelined path and upstream. Write stats are recorded by the WAL stage. The memtable stage is drained (WaitForMemTableWriters) before PreprocessWrite switches memtables or WALs (flush scheduler, max_total_wal_size), by every unbatched leader (flush, ingestion, column family changes, error recovery, close) and by a leader whose callback disallows batching. Rejections as upstream: two_write_queues ("pipelined_writes is not compatible with concurrent prepares") and seq_per_batch with NotSupported at write time; unordered_write, atomic_flush with InvalidArgument at open (DBImpl::ValidateOptions, also unordered_write with !allow_concurrent_memtable_write); blob direct write with NotSupported (column family validation). unordered_write has its own path (next row). Tests: overlap with a held memtable stage, concurrent sync/async writers (with and without parallel inserts), memtable / WAL switches with flushes, merges and per-key protection, WAL termination points, fault-injection sweeps (sequential, and concurrent writers with per-writer prefix checks), native recovery both ways (PipelinedWriteCompatTests). |
| `DbImpl.UnorderedWrite.cs` (unordered_write) | `db/db_impl/db_impl_write.cc` (the unordered branch of WriteImpl, WriteImplWALOnly with kDoAssignOrder + kDoPublishLastSeq on write_thread_, UnorderedWriteMemtable), `db/db_impl/db_impl.h` (WaitForPendingWrites, pending_memtable_writes_, switch_cv_ / switch_mutex_), `db/column_family.cc` (max_successive_merges check), `utilities/transactions/pessimistic_transaction_db.cc` (TransactionDB::Open checks) | **ported.** The WAL group runs PreprocessWrite, write callbacks, sequence allocation and the merged WAL record (under the WAL write lock with two write queues), the pre-release callbacks, publishes the group's last sequence, then adds its memtable writers to pending_memtable_writes_ before handing leadership on; every writer inserts its own batch with concurrent memtable inserts (merge operands included, as upstream) and counts down; the writer reaching 0 completes the waiter (switch_cv_ -> a TaskCompletionSource with asynchronous continuations, so async leaders do not block a thread). WaitForPendingWrites runs before PreprocessWrite's WAL / memtable switches and in every EnterUnbatched (upstream: in the EnterUnbatched callers that touch memtables -- flush, ingestion, CF drop, error recovery, GetApproximateMemTableStats; waiting in all of them is stricter). Snapshot semantics as documented in DBOptions::unordered_write: a snapshot may change while earlier-sequence inserts land, writes after it stay invisible, read-your-own-write holds. Rejections with upstream's codes/messages: !allow_concurrent_memtable_write and enable_pipelined_write (InvalidArgument at open), max_successive_merges > 0 (InvalidArgument), blob direct write (NotSupported), TransactionDB with WriteCommitted / WriteUnprepared / WritePrepared without two_write_queues (NotSupported). Deviation: a failed memtable insert is reported to its writer but does not set a background error (consistent with the port's ordered path; upstream's WriteStatusCheck sets one with paranoid_checks). Tests: UnorderedWriteTests (option checks, concurrent writers with one/two write queues under memtable/WAL switches and flushes, held insert: published-before-insert, snapshot relaxation, read-your-own-write, flush drain; WritePrepared on two queues), DbCrashConsistencyTests (serial power-loss/process-kill sweeps and concurrent-writer sweeps), UnorderedWriteCompatTests (native WAL recovery both ways via rocksdb_options_set_unordered_write, native reads the option from a managed OPTIONS file). |
| `WriteThread` | `db/write_thread.cc` | verified. Grouping rules match: no sync write under a non-sync leader, no mixing WAL-disabled or no_slowdown writers, size cap of leader size + 128 KiB. Leader handoff and pooled writers are correct. Known deviation: a leader that is cancelled while delayed by a write stall fails its whole group with OperationCanceledException (upstream has no cancellation). |
| `FlushJob`, recovery flush | `flush_job.cc`, `builder.cc`, `WriteLevel0TableForRecovery` | verified. Like upstream's flush-time CompactionIterator, versions hidden by a newer Put / Delete / blob index / entity of the same key in the same snapshot stripe are dropped (rule (A); snapshots taken when the flush starts). Memtables with merge operands, single deletes, TimedPut entries or range tombstones, a flush compaction filter or paranoid_file_checks go through the CompactionIterator itself (see "Audit #5: flush behaviour"). Known deviation: CFs with persisted user-defined timestamps and only plain entries keep every version (correct, left to compaction). Recovery writes the L0 file and the new log number in one edit per CF; a crash between CFs is handled because each CF skips WALs below its own log number. |
| `TableCache` | `db/table_cache.cc` | verified. Ref-counted handles: eviction and Evict on deletion close a reader only after the last lease is returned. Failed opens are not cached. |
| `GetFromFile` unclipped tombstones | `TableCache::Get` | verified. Upstream also applies a file's tombstones unclipped for keys inside the file's range. Compaction outputs and the iterator/compaction aggregators truncate (`CompactionJob.CollectTruncated` at user-key granularity, which is equivalent for outputs because the point keys at the boundary are resolved by the seq-1 truncated aggregator). |
| Compaction | `compaction_job.cc`, `compaction_outputs.cc`, `compaction_iterator.cc` | verified: snapshots captured at pick time, input version referenced, outputs pending until installed and deleted on failure, edits refused for dropped CFs (above). The CompactionIterator rules and ShouldStopBefore were compared line by line in audit #3. |
| `ExternalSstFileIngestionJob` | `external_sst_file_ingestion_job.cc` | verified: level and seqno assignment (overlap means a new seqno), memtable overlap check with blocking flush, writes stopped during Run. Sequence publication was fixed (above). Overlapping files, ingest_behind, allow_db_generated_files and write_global_seqno: see "Remaining gaps closed" below. |
| Checkpoint | `checkpoint_impl.cc`, `db_filesnapshot.cc` | verified: file deletions are disabled during the copy, the MANIFEST is trimmed to the installed size, CURRENT is replacement contents, the last WAL is trimmed, and the tmp directory is renamed with directory fsyncs. |

Remaining risks:

- The read-sequence race is fixed in DbImpl.Read.cs, which is currently the only place that computes a read
  sequence. New read paths (for example a MultiGet batch, or prefix-seek iterators) must keep the same order:
  super version first, then the sequence.
- Close does not fsync the WAL (like upstream). Unsynced writes acknowledged before a close can be lost on power loss.
- ~~No automatic recovery from background errors~~: ported, see "Background errors, listeners and backups" below.
- ~~Secondary instances re-read the MANIFEST in full on every catch-up~~: they tail it (ReactiveVersionSet /
  ManifestTailer port in `Db/DbImpl.ReadOnly.cs`) and replay a MANIFEST from its start only when CURRENT names a new
  one. Remaining difference: new versions are installed without the point-in-time check that their table files exist.

## Background errors, listeners and backups

Tests: `tests/RocksDb.Managed.Tests/Db/ErrorHandlerTests.cs` (ports of the error_handler_fs_test.cc scenarios),
`Db/EventListenerTests.cs` (listener_test.cc scenarios), `Features/BackupEngineTests.cs` (backup_engine_test.cc
scenarios), `tests/RocksDb.Managed.CompatTests/Api/BackupCompatTests.cs` (native librocksdb 11.12 through the
`rocksdb_backup_engine_*` C API) and the round-trip scenario `FeatureRoundTripTests.Backup_RestoredAndExtendedByOther`.
`FaultInjectionFileSystem` (tests) gained `FailMatching(fragment, ops, count, kind)` to fail creates / appends / syncs /
renames / directory syncs of matching paths with a plain, retryable, file-scoped, no-space or data-loss IOError.

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Core/Status.cs` (`ErrorSeverity`, `IOErrorScope`, `RocksDbException.Retryable/DataLoss/Scope/Severity`, `FromException`) | `include/rocksdb/status.h`, `io_status.h` | **ported.** Severity and scope values are identical. `FromException` maps an out-of-space `IOException` (ENOSPC / EDQUOT / ERROR_DISK_FULL) to IOError(NoSpace), other I/O errors to plain IOError, like a posix Env. |
| `Db/ErrorHandler.cs` | `db/error_handler.{h,cc}`, `DBImpl::Resume` / `ResumeImpl` (`db/db_impl/db_impl.cc`), `EventHelpers::NotifyOnBackgroundError` / `NotifyOnErrorRecoveryEnd` | **ported.** The three severity maps (reason, code, subcode, paranoid_checks); data loss is unrecoverable; manual_wal_flush WAL errors are fatal; retryable / file-scoped IO errors: compaction errors are not recorded (the compaction is retried after 1 s, like BackgroundCallCompaction), flush and MANIFEST errors of a flush are soft with background work paused (kFlushNoWAL / kManifestWriteNoWAL, writes continue), everything else hard; without auto resume everything is hard. Writes fail while the severity is hard or worse (lock-free `is_db_stopped` check); flush / compaction scheduling stops while background work is stopped. Automatic recovery (`max_bgerror_resume_count`, `bgerror_resume_retry_interval`, retried while the new error is retryable, ShutdownInProgress / Aborted("Exceeded resume retry count") reported to OnErrorRecoveryEnd) and `RocksDatabase.Resume/ResumeAsync` (Busy during an automatic recovery, fatal errors refused) share ResumeImpl: wait for background jobs, dummy edit to start a new MANIFEST after a MANIFEST write error, switch and flush all column families (or only retry the pending flushes for kErrorRecoveryRetryFlush), purge obsolete files, clear the error and reschedule. Listeners can replace or suppress an error handled by HandleKnownErrors (OnBackgroundError; data-loss, manual_wal_flush WAL and retryable / file-scoped I/O errors are set before listeners see them, see "Audit #4") and veto automatic recovery (OnErrorRecoveryBegin). Close ends automatic recovery first. Statistics: ERROR_HANDLER_* tickers and the retry-count histogram; `rocksdb.background-errors` now counts errors. Out-of-space errors (NoSpace / SpaceLimit) recover automatically through the SstFileManager (OverrideNoSpaceError, RecoverFromNoSpace; see below). WAL write error recovery: the failed WAL is never written or synced again, the failed write's sequence range is published and persisted as a reservation, every column family is switched to a new WAL and flushed with force_atomic_flush (the per-CF flush edits and the min-log/WAL-deletion edit are one MANIFEST atomic group, `AtomicFlushGroup`), and the recovery checks that all advanced past the failed WAL; manual (non retry-flush) recovery flushes are atomic too, like upstream. The failed write group's sequence range is fenced from GetUpdatesSince iterators (WalRecoverySequenceTracker). Known deviations: WAL-error recovery is not refused for the configurations upstream excludes (track_and_verify_wals_in_manifest, WAL recycling etc.; for recycling see "WAL write error recovery with recycling on"); no AsyncFileOpen errors (file quarantine: see "Audit #4"); two_write_queues: the second queue's WAL writes set the background error like the main queue's, recovery blocks both queues (EnterUnbatched).; closing the DB from OnErrorRecoveryEnd raised by a recovery task (automatic, or the SstFileManager's) does not wait for that task, where upstream's close self-joins the recovery thread (the notification is marked on the execution context, `ErrorRecoveryRun`; tests `ErrorHandlerTests.CloseFromOnErrorRecoveryEnd*`). The synchronous `Resume()` runs the whole recovery on the calling thread. |
| `Db/EventListener.cs`, `Db/EventListener.Notifications.cs` | `include/rocksdb/listener.h`, `db/event_helpers.cc`, `DBImpl::NotifyOn*` | **ported**: OnFlushBegin / OnFlushCompleted (FlushJobInfo with reason, seqnos, stall flags, table properties), OnCompactionBegin / OnCompactionCompleted (inputs, outputs, reason, records, status; also trivial moves and failures), OnTableFileCreated (flush / compaction outputs) / OnTableFileDeleted (obsolete files), OnBackgroundError / OnErrorRecoveryBegin / OnErrorRecoveryEnd, OnStallConditionsChanged, OnMemTableSealed, OnColumnFamilyHandleDeletionStarted, OnExternalFileIngested. Enums `BackgroundErrorReason`, `FlushReason`, `TableFileCreationReason`, `CompactionReason`, `WriteStallCondition` keep the upstream values (WriteStallCondition keeps the managed order Normal/Delayed/Stopped). Events are delivered without the DB mutex on the background job's thread; stall and memtable-sealed events (raised under the mutex by writers) go through an ordered notification queue so user code never runs on the write path. Listener exceptions are caught and logged. Deviations: column family handles live as long as the DB, so OnColumnFamilyHandleDeletionStarted fires on DropColumnFamily and at close; no OnFlushBegin for recovery flushes at open, no OnTableFileCreationStarted, OnSubcompaction*, OnBlobFile*, OnFile*Finish (file I/O tracing) or OnManualFlushScheduled. |
| `Utilities/Backup/BackupEngine.cs`, `BackupEngineReadOnly.cs`, `BackupMeta.cs`, `BackupEngineOptions.cs` | `utilities/backup/backup_engine.cc`, `include/rocksdb/utilities/backup_engine.h` | **ported.** Directory layout and meta files are byte-compatible: `meta/<id>` (schema 1, or "schema_version 2.1"; `metadata` hex field, `crc32` decimal crc32c per file, unknown ignorable fields skipped and `ni::` fields refused when reading), `private/<id>/` for MANIFEST (trimmed), CURRENT (from contents), OPTIONS and WALs, `shared_checksum/<number>_s<db_session_id>_<size>.sst` (kUseDbSessionId \| kFlagIncludeFileSize) or `<number>_<crc32c>_<size>.<ext>` (legacy naming, blob files, SSTs without a session id), `shared/` without checksum naming, temporary `.<name>.tmp` copies renamed into place. Incremental backups reuse files the directory already references (with their known checksum), unreferenced leftovers are overwritten, sizes and checksums of shared files are cross-checked. CreateNewBackup(Async) with app metadata, flush_before_backup (always with 2PC), progress callback (exceptions abort), StopBackup, failed backups deleted and garbage collected; GetBackupInfo (with file details and name_for_open), GetCorruptedBackups, VerifyBackup (sizes, optional crc32c), RestoreDbFromBackup / RestoreDbFromLatestBackup (keep_log_files incl. archive move, kPurgeAllFiles, kVerifyChecksum and kKeepLatestDbSessionIdFiles, crc32c checked while copying, CURRENT.tmp renamed last), PurgeOldBackups, DeleteBackup (also corrupt backups), GarbageCollect, destroy_old_data, max_valid_backups_to_open, BackupEngineReadOnly. Rate limiting: `BackupRateLimiter` hook (token bucket from backup_rate_limit / restore_rate_limit). Compat: native backups are listed, verified, restored and extended by managed; managed backups by native; native and managed backups of the same SST files produce identical meta lines (names and checksums) and share the files. **Resolved (test harness):** under .NET 11 the native librocksdb 11.12 wrote empty `meta/<id>` files. Root cause (gdb: `catch throw` in librocksdb; strace: the meta temp file is opened and renamed with no write): the packaged `librocksdb.so` links libstdc++ statically but exports its `std::` symbols, and its iostreams only work when those are interposed consistently. The .NET 10 apphost and the `dotnet` muxer NEED `libstdc++.so.6`, which is then in the global symbol scope; the .NET 11 apphost no longer does, so the system library is only loaded locally and every numeric `operator<<` on a `std::ostream` inside librocksdb throws `std::bad_cast` (use_facet), leaving BackupMeta::StoreToFile's ostringstream empty (also the numbers of EventLogger / stats lines in the native LOG). Minimal repro: the same program writes a valid meta through `dotnet app.dll` and an empty one through the net11 apphost. Fix: `tests/Shared/NativeStdCxxPreload.cs` (module initializer in the compat, round-trip, replication test and benchmark executables) dlopens `libstdc++.so.6` with RTLD_GLOBAL before librocksdb is loaded; the native-backup compat and round-trip tests now pass on net11.0 and fail (instead of being inconclusive) if the symptom returns. Applications hosting the native package in a .NET 11 apphost need the same workaround (or a librocksdb linked with `-Wl,--exclude-libs,ALL`); the managed port is unaffected. Table and blob files are recognized by file type, so blob files reported by GetLiveFilesStorageInfo are backed up and shared with the legacy naming. exclude_files_callback / alternate_dirs and parallel copies (max_background_operations): see "Remaining gaps closed" below. Not ported: temperatures, BackupEngine on db_paths / cf_paths (NotSupported, as upstream). The DB's crc32c file checksums are used since the "Atomic replace range, blob checksums and histograms, backup checksums, scans" pass. |

## Recovery, WAL tracking, space and I/O limits

Tests: `tests/RocksDb.Managed.Tests/Db/WalTrackingTests.cs`, `SstFileManagerTests.cs`, `RateLimiterTests.cs`,
`VersionEditReplayTests.cs` (PointInTime*), `ErrorHandlerTests.WalErrorRecoveryFlushEditsAreOneAtomicGroup`,
`DbColumnFamilyAndConcurrencyTests.TableCacheIsSharedAcrossColumnFamiliesAndBoundedByMaxOpenFiles`,
`Cache/HyperClockCacheTests.AutoTable*`, `Features/SetOptionsTests`; compat (native librocksdb 11.12):
`Api/BestEffortsRecoveryCompatTests.cs`, `Api/WalTrackingCompatTests.cs`, `Api/SetOptionsCompatTests.MutableTableOptionsLikeNative`.

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Db/PointInTimeRecovery.cs`, `Db/Manifest.cs` (`ManifestReader.TryRecoverPointInTime`), `Db/DbImpl.BestEfforts.cs` | `VersionEditHandlerPointInTime` (`db/version_edit_handler.cc`), VersionBuilder found/missing file tracking (`ValidVersionAvailable`, `OnlyMissingL0Suffix`, `MissingL0FilesAreL0Suffix`, `RemainingSstFilesNotMissingBlobFiles`, `AddBlobFileIfNeeded`), `VersionSet::TryRecover` / `ManifestPicker` / `VerifyFileMetadata`, `DBImpl::Recover` | **ported.** best_efforts_recovery ignores CURRENT (a non-empty MANIFEST means the DB exists), tries the MANIFESTs newest first, verifies every added table file (exists, recorded size, and with verify_sst_unique_id_in_manifest the table opens) and blob file (opens), and gives each column family its latest valid point in time: no missing file, or only a suffix of the newest L0 files missing (with blob files only they reference), missing blob files older than every referenced one. Atomic groups: valid states are saved at group start, no version inside a group, versions after an incomplete group are only used once every CF of the group has one, and a CF edited in a group only accepts complete versions. WALs are not replayed (their numbers are marked used; they become obsolete), the recovered state is written to a new MANIFEST. Equivalent formulation: the state before each file-adding edit of a valid CF is remembered, instead of creating versions at negative edges. Compat: native and managed DBs with the newest / oldest L0 file deleted, a middle file truncated, the newest file's footer zeroed, or the L1 compaction output deleted (12 cases) recover to identical contents in native and managed, and the result reopens normally in both. The former deviation (a non-best-efforts open of a DB with a truncated table file failed only at the first read, after writing a new MANIFEST) is fixed: see "Small gaps closed (2026-11-03)". |
| `Db/DbImpl.WalTracking.cs`, `Db/VersionSet.cs` (WalSet), `Db/Manifest.cs` (`WalSet`) | `db/wal_edit.cc` (WalSet::AddWal / DeleteWalsBefore / CheckWals), `DBImpl::MarkLogsSynced` / `SyncClosedWals` / `ApplyWALToManifest`, `GetDBRecoveryEditForObsoletingMemTables`, `DBImpl::Recover`, `WriteCurrentStateToManifest` | **ported.** With track_and_verify_wals_in_manifest: the closed WALs of this instance are recorded as WalAddition(number, synced size) once they are actually synced, whichever path syncs them (memtable switch with several column families, the lazy closed-WAL sync of either write queue's sync writes, SyncWAL / FlushWAL(sync); switches made by SwitchWAL for max_total_wal_size included), at the next flush (upstream: right after that sync; a lazily synced WAL of a single column family is often obsolete by then and never recorded); a flush writes DeleteWalsBefore(min WAL to keep) in a separate edit of the same MANIFEST write; any WAL file deletion is preceded by a durable WalDeletion (if that MANIFEST write fails the WAL stays); new MANIFESTs carry the tracked WALs and the deletion marker; open verifies the tracked WALs (missing: "Missing WAL with log number: N.", shrunk: "Size mismatch: WAL (log number: N) in MANIFEST is X bytes , but actually is Y bytes on disk.", Corruption) unless best_efforts_recovery; with the option off, tracked WALs are untracked (DeleteWalsBefore(max + 1)). Compat: native opens managed MANIFESTs with tracked WALs and vice versa (option on both sides), and both report the same Corruption for a missing tracked WAL. |
| `Db/VersionSet.cs` (`LogAndApplyAsync(IReadOnlyList<ManifestEditEntry>, atomicGroup, ...)`), `Db/DbImpl.WalTracking.cs` (`AtomicFlushGroup`, `CommitAtomicFlushAsync`) | multi-edit `VersionSet::LogAndApply` / `ProcessManifestWrites`, `InstallMemtableAtomicFlushResults`, `PrecomputeMinLogNumberToKeepNon2PC` | **ported.** Several edits are written with one sync, optionally as an atomic group (kInAtomicGroup with descending remaining counts), and installed together. An atomic flush writes all members' L0 files, then commits their edits plus the min_log_number_to_keep / WAL deletion edit as one group; a member failing before the commit fails the group. |
| `SstFileManager.cs`, `Db/DbImpl.SstFileManager.cs`, `Db/ErrorHandler.cs`, `Env/FileContracts.cs` (`GetFreeSpace`) | `file/sst_file_manager_impl.cc`, `file/delete_scheduler.cc`, `ErrorHandler::OverrideNoSpaceError` / `RecoverFromNoSpace` / `CancelErrorRecoveryForShutDown`, `SanitizeOptions`, `DBImpl::Open` (TrackExistingDataFiles, ReserveDiskBuffer, CleanupDirectory), `DeleteDBFile` | **ported.** Public `SstFileManager` (`DbOptions.SstFileManager`, shareable; every DB gets a private one by default like SanitizeOptions): tracks table and blob files (live files at open, files added by installed edits), max allowed space (after a flush / compaction the DB stops with SpaceLimit "Max allowed space was reached"; Flush() reports it like WaitForFlushMemTables), compaction buffer and reservation accounting, deletion rate limit through `*.trash` renames and a background deletion task (max_trash_db_ratio), trash cleanup at open, and out-of-space recovery: NoSpace / SpaceLimit background errors start ClearError, which polls the free space (`IFileSystem.GetFreeSpace`, statvfs for the local file system) every 5 s and resumes the DB once it exceeds the reserved disk buffer (hard errors) or the compaction trigger (soft errors); listeners can veto it; close cancels it. Automatically picked (non trivial-move) compactions reserve their input size and are cancelled (COMPACTION_CANCELLED) when the space limit with the compaction buffer, or after an out-of-space error the free space, does not allow them (EnoughRoomForCompaction / OnCompactionCompletion). Known deviations: manual compactions are not checked; the space limit is checked after a compaction installs (upstream fails the output file); files are always deleted whole (no bytes_max_delete_chunk truncation, no hard-link count check); ingested files are tracked when their edit installs; no DeleteScheduler statistics or trash buckets. |
| `Env/GenericRateLimiter.cs`, `DbOptions.RateLimiter`, `Db/DbImpl.Flush.cs` (`TableFileWriteOptions`), `Db/Compaction/CompactionJob.cs` | `util/rate_limiter.cc` (GenericRateLimiter, NewGenericRateLimiter), `WritableFileWriter` rate limiting | **ported.** Token bucket refilled every refill period (default 100 ms; no carry-over), single burst bytes, priorities with IO_USER first and the fairness lottery (GeneratePriorityIterationOrderLocked), partial grants, auto-tuning (TuneLocked), SetBytesPerSecond / SetSingleBurstBytes, GetTotalBytesThrough / GetTotalRequests / GetTotalPendingRequests, modes. Waiters do not hold a thread: a one-shot timer performs the refill duty while requests are queued, and RequestAsync waits asynchronously. Flush (and recovery flush) table and blob files are charged at IO_HIGH, compaction outputs at IO_LOW, WAL / MANIFEST not at all (IO_TOTAL). Reads are charged and the RATE_LIMITER_* statistics recorded since the 2026-11-03 pass (see "Small gaps closed (2026-11-03)"). |
| `Db/TableCache.cs` (`TableCacheStore`, per-CF `TableCache` view) | `db/table_cache.cc`, `DBImpl::table_cache_` (db/db_impl/db_impl.cc) | **ported.** One reader cache per DB shared by all column families (handles keyed by file number, each opened with its column family's reader options), bounded by max_open_files - 10 (max_open_files is clipped to at least 20 at open, like SanitizeOptions; unbounded with -1), resized by SetDBOptions(max_open_files); least recently used unreferenced readers are evicted by last-use stamps copied before sorting (lookups stamp them without the lock; `DbColumnFamilyAndConcurrencyTests.BoundedTableCacheEvictsUnderConcurrentLookups`). Blob file readers keep their own per-CF bound. |
| `Cache/HyperClockCache.cs` (automatic table) | `cache/clock_cache.{h,cc}` AutoHyperClockTable | **partial (behavioral port).** estimated_entry_charge = 0 selects a table that starts at 64 slots per shard and doubles while it is more than 70 % occupied and the usage is below capacity, up to capacity / min_avg_entry_charge (default 450) slots (at least 64); growth moves the slot objects to a new array under a mutator gate (inserts, evictions and erases wait; lookups stay lock-free and may miss during a move (no longer: since audit #4 a miss is only trusted when no grow is running)), and with full metadata charging the grown slots are charged. Since audit #4 the table also grows at its occupancy limit when the usage is at or over the capacity, a shard starts with 4 slots when its capacity is at most 4096 bytes, and evictions circle kMaxCountdown + 1 times (see "Audit #4"). Not ported: upstream's lock-free linear-hashing chains (head pointers with shift, incremental splitting). Benchmarks: see docs/perf.md. |

## Transactions (utilities/transactions)

Ported in `src/RocksDb.Managed/Utilities/Transactions/` with small hooks in `Db/` (`TransactionWriteContext.cs`,
`DbImpl.Transactions.cs`, the write group leader and `MemTableInserter` in `DbImpl.Write.cs`, WAL recovery in
`DbImpl.Open.cs`, the 2PC minimum WAL in `DbImpl.Flush.cs` / `DbImpl.cs`). Tests:
`tests/RocksDb.Managed.Tests/Transactions/` (ports of optimistic_transaction_test.cc and transaction_test.cc, 49 cases;
the transaction_test.cc ports also run with the WritePrepared and WriteUnprepared policies) and
`tests/RocksDb.Managed.CompatTests/Api/TransactionCompatTests.cs` (native TransactionDB through the C API). WritePrepared /
WriteUnprepared: see "WritePrepared and WriteUnprepared transactions" below.

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Db/TransactionWriteContext.cs`, leader in `DbImpl.Write.cs` | `DBImpl::WriteImpl` (callback, disable_memtable, log_ref, log_used, pre-release callback), `WriteThread::EnterAsBatchGroupLeader`, `WriteCommittedTxn::CommitInternal` (WAL termination point) | verified. Write callbacks run after PreprocessWrite and before sequence allocation; a failed callback excludes its writer from the WAL record and the memtables. Writers whose callback disallows batching are not grouped behind another leader. Group formation follows EnterAsBatchGroupLeader's r_list since the second review: incompatible writers stay queued in order and compatible writers behind them still join. A prepare writes the WAL only and consumes no sequence numbers; the WAL that received it is marked as holding a prepared section before the write is released (MarkLogCallback). The commit of a prepared transaction writes `[Commit(xid)]` to the WAL and inserts the prepared batch into the memtables at the same sequence numbers (modelled as a separate memtable batch instead of a WAL termination point; the WAL bytes are identical). |
| `MemTableInserter` 2PC markers | `MemTableInserter::MarkBeginPrepare/MarkEndPrepare/MarkCommit/MarkRollback/MarkNoop` (db/write_batch.cc) | verified (write-after-commit only). Live writes ignore the markers. Recovery rebuilds each prepared section (no memtable insert, no sequence numbers), applies it at its commit marker with `log_number_ref` = prepare WAL, drops it at a rollback marker, and fails with NotSupported ("Open with TransactionDB::Open()") without allow_2pc. The seq_per_batch (WritePrepared / WriteUnprepared) mode is described below; begin-prepare markers of another write policy fail with NotSupported (WriteBatchInternal::Iterate's WriteAfterCommit / WriteBeforePrepare checks, same messages). |
| `DbImpl.Open` WAL replay with 2PC | `RecoverLogFiles`, `SetupLogFilesRecovery`, `InsertLogRecordToMemtable` (next_sequence), `SanitizeOptions` | **fixed (high; reachable once 2PC markers are replayed).** The recovered last sequence came from the record header (seq + count - 1). A prepare record counts its entries but consumes no sequence numbers and a commit record has count 0 but consumes the prepared batch's, so the header under-estimated the last sequence after a commit and the next writes would have reused sequence numbers. It now comes from the inserter (next_sequence), also for point-in-time resumption and secondary catch-up. With allow_2pc replay starts at the persisted min_log_number_to_keep (WALs below the CF log numbers may hold prepared sections) and the recovered memtables are always flushed (avoid_flush_during_recovery is ignored, like upstream). |
| `DbImpl.Transactions.cs` prep tracking | `LogsWithPrepTracker`, `FindMinPrepLogReferencedByMemTable`, `PrecomputeMinLogNumberToKeep2PC`, `MemTable::RefLogContainingPrepSection` | verified. WAL deletion (purge, full scan, checkpoint WAL set) keeps WALs with outstanding prepared sections and the prepare WALs of committed data still in memtables; 2PC flushes always persist min_log_number_to_keep. Known deviation: deletion uses the live minimum, which can be newer than the persisted value; this is safe because a WAL is only dropped once no prepared section and no unflushed data needs it. |
| Memtable history | `MemTableList` history, `TrimHistory`, max_write_buffer_size_to_maintain | partial. Flushed memtables are kept (oldest first, referenced) while mutable + immutable + history memory stays below max_write_buffer_size_to_maintain; trimming runs at flush completion and memtable switch (upstream also trims on inserts through the trim-history scheduler). Only conflict checks read the history (as upstream). |
| `DbImpl.Transactions.cs` conflict checks | `TransactionUtil::CheckKey/CheckKeysForConflicts`, `DBImpl::GetEarliestMemTableSequenceNumber`, `GetLatestSequenceForKey` | verified. Busy on a write after the tracked sequence, TryAgain when cache_only and the memtables (with history) do not reach back to it. The table-file lookup records the newest visible entry or covering tombstone (the max of the two is used, which can only report more conflicts). |
| `OptimisticTransactionDatabase.cs` | `optimistic_transaction.cc`, `optimistic_transaction_db_impl.cc` | verified. kValidateSerial runs the check as a non-batching write callback in the group; kValidateParallel (default) takes striped bucket locks in ascending order (async waits) and checks before writing. History is enabled at open. |
| `PessimisticTransaction.cs`, `TransactionDatabase.cs` | `pessimistic_transaction.cc` (WriteCommittedTxn), `pessimistic_transaction_db.cc`, `transaction_base.cc` | verified: TryLock (lock upgrade, snapshot validation after locking, unlock on failed validation), state machine incl. expiration / lock stealing, SetName rules, Prepare / Commit / Rollback (prepared, started, committed), savepoints (unlocking keys locked since the save point), UndoGetForUpdate, direct DB writes wrapped in internal transactions with default_lock_timeout, `Write` locking sorted keys, recovered prepared transactions rebuilt with skip_concurrency_control. Transaction names are written as UTF-8 bytes. The policy-specific steps (PrepareInternal, CommitWithoutPrepareInternal, CommitInternal, RollbackInternal, ValidateSnapshot, RebuildFromWriteBatch) are virtual, as upstream. Commit-time batches (GetCommitTimeWriteBatch): WriteCommitted writes the batch and the commit marker to the WAL and inserts the batch, then the prepared batch, into the memtables (InvalidArgument for a commit without prepare with a non-empty batch). Range locks: see "Range locking" below; entities: see "Wide-column entities in transactions" below. Not ported: commit_bypass_memtable, secondary indices. User-defined timestamps: see "User-defined timestamps in transactions and WriteBatchWithIndex". |
| `PointLockManager.cs` | `lock/point/point_lock_manager.cc` (PointLockManager, not PerKeyPointLockManager) | verified: striped lock maps, shared/exclusive locks, lock limits, expiration and stealing, NotifyAll wake-up on unlock, deadlock detection with the same BFS and path order, bounded deadlock buffer. **Fixed:** the lock limit failed with Busy(LockLimit); upstream Status::LockLimit() is Aborted(LockLimit). Waiting is asynchronous (TaskCompletionSource per wait) for async callers and blocks only synchronous callers. Lock entries (LockInfo + key buffer) are recycled per stripe (up to 256 free entries), so an uncontended lock/unlock allocates nothing. |
| `LockTracker.cs` | `lock/point/point_lock_tracker.cc` | verified: Track / Untrack / Merge / Subtract with read/write counts. Keys live in recycled buffers (`PooledKey` + `KeyBufferPool`, lookups by span), so tracking and clearing keys allocates nothing in steady state. |
| `IndexedWriteBatch.cs`, `TransactionIterator.cs` | `write_batch_with_index.cc` (overwrite_key), `BaseDeltaIterator` | consolidated: thin adapters over the public `WriteBatchWithIndex` (overwrite_key mode, 2PC Noop placeholder) and `BaseDeltaIterator` (see "User features"). |

Compat (native librocksdb 11.12 via the C API): native prepared / committed / rolled back 2PC transactions (including
one left prepared at close) recover in the managed TransactionDB and vice versa; the prepare, commit and rollback WAL
records written by both are byte-identical; managed optimistic commits are readable natively.

Remaining risks: a crashed test instance keeps running its background jobs against `MemoryFileSystem` after
`SimulateCrash()` (tests must quiesce compactions first, see `TransactionTests.Crash`); the parallel validator creates
its bucket semaphores lazily.

Allocations (BenchmarkDotNet `TransactionBenchmarks`, [MemoryDiagnoser], Begin reusing the previous transaction + 4
puts + Commit, 16 B keys, 100 B values): a transaction allocates what the same 4-put WriteBatch written directly
allocates (the memtable arena growth, ~557 B), for Optimistic, Pessimistic, WritePrepared and WritePrepared with
two_write_queues, sync and async (pooled async state machines on the commit paths). Before: Optimistic +160 B,
Pessimistic / WritePrepared +768 B per transaction (lock entries, tracked keys, a closure in AssignCommitTimestamp);
plain writes into a WritePrepared DB +840 B (WriteInternal state is now pooled; SubBatchCounter compares bytewise keys
in a reusable set). A named 2PC cycle still allocates the WriteOptions clone of a prepare with disableWAL.

### Range locking

Tests: `tests/RocksDb.Managed.Tests/Transactions/RangeLockingTests.cs` (ports of range_locking_test.cc -- BasicRangeLocking,
PointRangeLockWithReverseComparator, RangeLockWithTimestampComparator, MyRocksLikeUpdate, UpgradeLockAndGetConflict,
SnapshotValidation, MultipleTrxLockStatusData, BasicLockEscalation, LockEscalationBarrier, LockWaitCount,
LockWaiteeAccess, KilledCallback* -- and of the AnyLockManagerTest cases instantiated for the range lock manager, plus
prefix ranges, endpoint ordering, single transaction mode reporting, lock memory exhaustion, deadlocks through three
transactions and ranges, cancellation, save point / undo semantics, column families, WritePrepared, and two concurrency
stress tests: random two-range transfers that check mutual exclusion directly and conserve a total, and point-lock
increments under escalation pressure). No native compat: the C API has no range lock functions.

| Managed | C++ | Status |
|---|---|---|
| `LockManager.cs`, `TransactionDatabase.cs`, `TransactionOptions.cs` (`RangeLockManager`) | `lock_manager.h`, `TransactionDBOptions::lock_mgr_handle`, `PessimisticTransactionDB` lock manager selection | **ported.** `TransactionDbOptions.RangeLockManager` selects range locking; point locks are single-key ranges (RangeLockManagerBase::TryLock). One manager serves one open database at a time (InvalidArgument otherwise; upstream does not check). WriteUnprepared is rejected with NotSupported (upstream asserts IsPointLockSupported there). |
| `RangeLockManager.cs` (`RangeLockManager`, `RangeLockManagerImpl`), `RangeLockTypes.cs` | `RangeLockManagerHandle` / `RangeTreeLockManager` (`range_tree_lock_manager.cc`), `Endpoint`, `RangeLockInfo`, `RangeDeadlockPath` | **ported**: endpoint serialization (suffix byte SUFFIX_INFIMUM / SUFFIX_SUPREMUM + key), CompareDbtEndpoints (common-prefix compare without timestamps, then suffix; no reverse-comparator compensation: callers flip ranges, as upstream), TryLock result mapping (TimedOut(LockTimeout), Busy(Deadlock) with the cycle recorded at the request's start time, Aborted when killed, Aborted(LockLimit)), lock timeout rounding to ms and one year for "no timeout", the kill callback polled every 100 ms, UnLock of one key / a tracker, GetRangeLockStatusData, GetPointLockStatus and GetDeadlockInfoBuffer reporting start keys, deadlock buffer (initial size 10), SetMaxLockMemory (EDOM -> false), escalation barrier, GetStatus counters. Deviations: lock trees are created lazily per column family with its comparator (no AddColumnFamily hook); transaction ids are the managed ids (upstream uses the transaction's address in range mode); LockWaitCount counts every request, like LTM_WAIT_COUNT (the header comment says only waits). |
| `RangeLockTree.cs` (`RangeLockTree`, `RangeLockRequest`, `RangeLockList`) | toku `locktree.cc` (acquire_lock_consolidated, single transaction optimization, release_locks, escalate, dump_locks, get_conflicts), `keyrange.cc`, `treenode.cc` (shared owners), `lock_request.cc` (start, wait, retry, retry_all_lock_requests, deadlock_exists), `wfg.cc`, `manager.cc` (memory accounting, check_current_lock_constraints, escalator), `range_tree_lock_tracker.cc` (RangeLockList Append / ReleaseLocks / ReplaceLocks) | **ported** with an idiomatic interval structure: the disjoint ranges are a list sorted by endpoint searched by binary search (upstream: a concurrent binary tree with per-node latches) under one mutex per column family; same conflict rules (any overlap with another transaction conflicts, shared locks included, unless a shared request has the exact endpoints of the single overlapping shared lock), consolidation of a transaction's own overlapping locks, STO (STO_SCORE_THRESHOLD 100, STO_BUFFER_MAX_SIZE 50K, buffer reported unmerged), escalation in batches of 128 extracted locks merging consecutive exclusive locks of one transaction unless a barrier separates them (the barrier is checked against the first lock of the run, as upstream), pending requests sorted by transaction id and retried on every release, wait-for graph built from the pending requests of the tree with the same DFS and report order. Memory accounting uses LP64 estimates of the native structure sizes (keyrange 88 B + treenode 208 B + endpoints per lock, 10 B + keys per STO record), so escalation triggers at slightly different lock counts than native. Waits are asynchronous (a TaskCompletionSource per wait) and honour cancellation. Deviation: a transaction already in a shared lock's owner list is not added (and counted) twice. |
| `PessimisticTransaction.cs`, `Transaction.cs` (`GetRangeLock(Async)`) | `PessimisticTransaction::GetRangeLock`, `TryLock` with a range tracker (IsPointLockSupported() == false), `RangeTreeLockTracker` | **ported**: every write / GetForUpdate asks the lock manager (re-locking an owned range is granted at once), validates against the snapshot each time and on failure releases the transaction's locks overlapping the key (upstream behaviour); locks are released only at commit / rollback / dispose (UndoGetForUpdate and RollbackToSavePoint keep them, the range tracker cannot untrack). Optimistic transactions: NotSupported, as the base Transaction::GetRangeLock. |

### Wide-column entities in transactions

Tests: `tests/RocksDb.Managed.Tests/Transactions/TransactionEntityTests.cs` (WriteCommitted, WritePrepared and
WriteUnprepared, plus optimistic transactions and WriteBatchWithIndex), compat
`TransactionCompatTests.ManagedTransactionEntitiesRecoverAndCommitInNative` (a prepared managed PutEntity transaction is
recovered and committed by native TransactionDB; native reads the default columns, managed the full entities).

| Managed | C++ | Status |
|---|---|---|
| `Transaction.Entities.cs`, `IndexedWriteBatch.cs` | `TransactionBaseImpl::PutEntity(Untracked)` / `GetEntity` / `GetEntityForUpdate` / `MultiGetEntity` / `GetCoalescingIterator` / `GetAttributeGroupIterator` / `NewMultiCfIterator`, `WriteCommittedTxn::GetEntityForUpdate` | **ported.** Entity reads go through GetEntityFromBatchAndDB / MultiGetEntityFromBatchAndDB with the transaction's DB reader (WriteUnprepared: its read callback); GetEntityForUpdate locks then reads, with the GetForUpdate timestamp rules ("Snapshot must not be set if validation is disabled"); the multi-CF iterators check the comparators, read one consistent view (implicit snapshot) and are NotSupported for WritePrepared / WriteUnprepared, as upstream. Deviation: MultiGetEntity of a WriteUnprepared transaction reads key by key with one read callback. |
| `TransactionMultiCfIterator.cs` | `MultiCfIteratorImpl`, `CoalescingIterator`, `AttributeGroupIteratorImpl` | **ported** over transaction iterators (the DB versions are bound to DB iterators); same positioning and coalescing rules as `Db/Iterators/MultiCfIterator.cs`. |
| `DbImpl.TransactionReads.cs` | `DBImpl::GetImpl` (columns + callback) | **ported.** |

### WritePrepared and WriteUnprepared transactions

Tests: `tests/RocksDb.Managed.Tests/Transactions/WritePreparedTransactionTests.cs` (ports of key cases of
write_prepared_transaction_test.cc: commit cache eviction and max_evicted_seq, IsInSnapshot, the prepared heap,
delayed prepared, snapshot visibility across eviction / old_commit_map, sub-batches, rollback (with and without
rollback_merge_operands), BasicRecovery, recovery flush of prepared data, iterators / MultiGet / async reads over
uncommitted data, snapshot validation, CompactionShouldKeepUncommittedKeys, CompactionShouldKeepSnapshotVisibleKeys,
SmallestUncommittedOptimization, a concurrent commit/reader check with a tiny commit cache),
`TwoWriteQueuesTests.cs` (two_write_queues with every policy: sequence publication by the second queue, the two-write
commit without prepare / rollback, WriteCommitted prepares on the second queue, recovery across queue modes, commits
racing snapshot readers and memtable switches (sync and async), flushes racing commits, commit-time batches with and
without use_only_the_last_commit_time_batch_for_recovery),
`WriteUnpreparedTransactionTests.cs` (UnpreparedBatch, ReadYourOwnWrite, IterateAndWrite, save points across flushes,
UntrackedKeys, RecoveryTest with crashes via `MemoryFileSystem.SimulateCrash`), the transaction_test.cc suite run with
both policies (`WritePreparedPolicyTransactionTests`, `WriteUnpreparedPolicyTransactionTests`), and compat
`tests/RocksDb.Managed.CompatTests/Api/WritePreparedCompatTests.cs` (native librocksdb 11.12 with the policy selected
through `rocksdb_transactiondb_options_set_write_policy`, each case with and without two_write_queues on both sides)
and `TwoWriteQueuesCompatTests.cs` (WriteCommitted with two_write_queues both ways and byte-identical WAL records;
managed commit-time batches of every policy recovered natively).

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Db/ReadCallback.cs` (`ReadCallback`) and the read paths (`GetContext.Callback`, `MemTable.Get`, `DbImpl.Get` / `GetAsync` / `MultiGetAsync`, `DbIter.IsVisible`, `NewIteratorSources`) | `db/read_callback.h`, GetContext::CheckCallback, MemTable SaveValue, `DBImpl::GetImpl` (snapshot = max(snapshot, max_visible_seq) / `Refresh`), `DBIter::IsVisible`, `NewIteratorImpl` | **ported.** Entries the callback rejects are skipped and the read continues with older versions. A null callback costs one field check per entry (BenchmarkDotNet Get / Seek+Next unchanged). Reads with a callback use the visitor path for table lookups (also async). |
| `SeqPerBatchHooks` in `Db/ReadCallback.cs`, `DbImpl.SetSeqPerBatchHooks` | WritePreparedTxnDB's overrides of Get / MultiGet / NewIterator / GetSnapshot / Write (StackableDB) | **adapted.** The managed TransactionDatabase exposes the `RocksDatabase` itself, so the DB consults the hooks: plain reads get a WritePreparedTxnReadCallback (TryAgain when an unbacked read's snapshot falls behind max_evicted_seq or a snapshot was released, TXN_GET_TRY_AGAIN), iterators read at a (possibly own) snapshot, `GetSnapshot` returns WritePrepared snapshots (min_uncommitted, future_max_evicted_seq retries with AdvanceSeqByOne), and writes that do not come from a transaction go through WriteInternal (SubBatchCounter with the CF comparators, trailing Noop on a copy of the batch, commit-map pre-release callback). MultiGet issues one GetImpl per key, like upstream. |
| `Db/DbImpl.Write.cs` (leader, `TransactionWriteContext.BatchCount` / `PreRelease`) | `DBImpl::WriteImpl` with seq_per_batch / batch_cnt / pre_release_callback | **ported.** Every valid writer consumes its batch_cnt sequence numbers (also with disable_memtable); pre-release callbacks run after the WAL write, before the memtable insert and the publication of the last sequence. Pipelined writes reject seq_per_batch (NotSupported, as upstream). |
| `Db/DbImpl.TwoWriteQueues.cs`, `VersionSet` sequence counters | `DBImpl::WriteImplWALOnly`, `ConcurrentWriteGroupToWAL` (wal_write_mutex_), `nonmem_write_thread_`, `last_seq_same_as_publish_seq_`, `GetLastPublishedSequence`, `VersionSet::LastAllocatedSequence` / `FetchAddLastAllocatedSequence` / `SetLastPublishedSequence` / `SyncLastSequenceWithAllocated`, `WriteRecoverableState` / `cached_recoverable_state_` / `MergeBatch`'s to_be_cached_state | **ported.** disable_memtable writes go to the second write queue (kDoAssignOrder iff seq_per_batch, kDontPublishLastSeq; DelayWrite only). Both queues allocate sequence numbers and append to the WAL under one lock (a `SemaphoreSlim`, so async leaders do not block a thread), so WAL order is sequence order; the main queue takes the same lock while SwitchMemtable replaces the WAL. With seq_per_batch readers and snapshots use the published sequence, advanced by the commit callbacks of the second queue. Adaptations: EnterUnbatched (flush / ingestion / column family changes / close) always blocks both queues and, while holding them, syncs the last sequence with the allocated one and publishes it (upstream does this only at specific call sites); a sync write on the second queue syncs the WAL under the WAL lock instead of calling SyncWAL; WriteRecoverableState runs at every memtable switch (upstream: also selects otherwise empty CFs for a flush when only the recoverable state is pending). |
| `MemTableInserter` (`DbImpl.Write.cs`), `DuplicateDetector` | `MemTableInserter` with seq_per_batch / write_after_commit / write_before_prepare, `MaybeAdvanceSeq`, TryAgain retry on key+seq duplicates, `util/duplicate_detector.h` | **ported.** The sequence advances at batch boundaries (end-prepare, commit, rollback, non-leading Noop) and when the memtable refuses a duplicate key+seq; recovery inserts prepared / unprepared sections and also rebuilds them (batch_cnt = sub-batches, unprepared flag), commit markers only drop the recovered transaction; a skipped (already flushed) CF counts duplicates with the DuplicateDetector (bytewise). |
| `RecoveredTransaction` (`DbImpl.Transactions.cs`) | `DBImpl::RecoveredTransaction` (batches_ map, AddBatch, unprepared_) | **ported.** |
| `Db/Compaction/CompactionIterator.cs`, `MergeHelper`, `DbImpl.Compaction.cs` | `CompactionIterator` with snapshot_checker_ (KeyCommitted, current_key_committed_, findEarliestVisibleSnapshot with released snapshots, DataIsDefinitely(Not)InSnapshot), MergeHelper stop_before check, `InitSnapshotContext` job snapshot | **ported.** Uncommitted versions are output unchanged; compactions take a job snapshot while a checker is installed. |
| `Db/FlushJob.cs` | flush with snapshot_checker / DisableGCSnapshotChecker (use_custom_gc_) | **deviation (conservative).** With a snapshot checker (and during recovery of a seq_per_batch DB) the flush keeps every version instead of evaluating the checker; compaction garbage-collects them later. |
| `Utilities/Transactions/WritePreparedTxnDb.cs` | `write_prepared_txn_db.{h,cc}`, `snapshot_checker.cc` | **ported**: CommitEntry64b format and commit cache (lock-free CAS slots), IsInSnapshot (all branches incl. delayed_prepared_commits_ and old_commit_map, snap_released), PreparedHeap (deque + erased min-heap), AddPrepared / CheckPreparedAgainstMax / RemovePrepared, AddCommitted / AdvanceMaxEvictedSeq (INC_STEP_FOR_MAX_EVICTED, future_max_evicted_seq), snapshot cache + list (UpdateSnapshots, CheckAgainstSnapshots, MaybeUpdateOldCommitMap, CleanupReleasedSnapshots), SmallestUnCommittedSeq, GetSnapshotInternal, AssignMinMaxSeqs / ValidateSnapshot, Initialize after recovery (prepared batches added, everything else committed, sequence advanced by one), the pre-release callbacks. The reader/writer mutexes are plain locks (the read side only runs in rare cases). Options: wp_commit_cache_bits, wp_snapshot_cache_bits, rollback_merge_operands. |
| `Utilities/Transactions/WritePreparedTxn.cs` | `write_prepared_txn.cc` | **ported**: PrepareInternal (kTypeBeginPersistedPrepareXID into WAL + memtables, AddPreparedCallback with the first-prepare-batch log mark), commit without prepare (WriteInternal), CommitInternal (WAL-only commit marker, commit entries), RollbackInternal (old values read with a max-snapshot callback, rollback marker, one write), ValidateSnapshot (CheckKey with the callback and min_uncommitted), RebuildFromWriteBatch. two_write_queues: CommitBatchInternal / RollbackInternal write the data on the main queue with an AddPreparedCallback and commit it with a data-less second write on the WAL-only queue (WAL-less for WriteInternal, PutLogData("") + Noop for rollback) whose WritePreparedCommitEntryPreReleaseCallback (aux batch) / WritePreparedRollbackPreReleaseCallback publishes the commit and removes the prepared entries. Commit-time batches only with use_only_the_last_commit_time_batch_for_recovery (InvalidArgument otherwise, so includes_data is never true, as upstream): written WAL-only with the commit marker and cached as the DB's latest persistent state. Not ported: rollback_deletion_type_callback (always Delete). GetEntity / MultiGetEntity: WritePrepared reads go through the DB-wide hooks (no specialization needed); WriteUnprepared reads entities with its read callback (`DbImpl.GetEntityWithCallback`). |
| `Utilities/Transactions/WriteUnpreparedTxn.cs`, recovery in `TransactionDatabase.cs` | `write_unprepared_txn.cc`, `write_unprepared_txn_db.cc` | **ported**: HandleWrite / MaybeFlushWriteBatchToDB (write_batch_flush_threshold, default_write_batch_flush_threshold), FlushWriteBatchToDBInternal (kTypeBeginUnprepareXID, unprep_seqs_, untracked keys, name required), FlushWriteBatchWithSavePointToDB (flushed save points with snapshots), RollbackToSavePoint(Internal) / PopSavePoint, Prepare / CommitWithoutPrepare / CommitInternal / RollbackInternal (WriteRollbackKeys over tracked and untracked keys), destructor rollback, WriteUnpreparedTxnReadCallback (Get, iterators with the "unvalidated writes" check, conflict checks), WriteUnpreparedTxnDB::Initialize (prepared transactions rebuilt from all their batches, unprepared ones rolled back newest batch first). two_write_queues and commit-time batches as WritePrepared (WriteUnpreparedCommitEntryPreReleaseCallback publishes from the second queue; a rollback's second write commits the rollback batch as another unprepared batch). Deviations: iterators of a finished transaction are not invalidated; the recovery rollback batches are added to the commit cache (upstream relies on min_uncommitted to make them visible); the order of keys in a rollback batch follows the managed lock tracker (upstream: unordered_map order; not part of the format). |
| `TransactionDatabase.cs` | `TransactionDB::Open` (use_seq_per_batch / use_batch_per_txn), `PessimisticTransactionDB::Initialize` | **ported.** |

Compat (native librocksdb 11.12): for both policies, native committed (with duplicate keys), rolled back and prepared
transactions (WriteUnprepared: a prepared transaction written as several unprepared batches) recover in the managed
DB, are committed there, and managed prepared transactions recover natively and vice versa; the WAL records of the same
sequence of operations (plain put, 2PC commit with a duplicate key, rollback, commit without prepare) are
byte-identical; a native WritePrepared WAL with a prepared section is refused by managed WriteCommitted / allow_2pc
opens, a managed WriteUnprepared WAL is refused by native WritePrepared / WriteCommitted, and WriteUnprepared reads
WritePrepared WALs, like upstream. All of these also pass with two_write_queues on both sides (the extra rollback
record and the WAL-less WriteInternal commit are byte-identical too).

Benchmarks (dbbench, warm, 2 threads, 30k transactions of 10 puts, shared 4-core container): txnwriteprepared managed
22.5k txn/s vs rocksdb-sharp 22.0k; txnwriteunprepared 17.9k vs 13.0k; txnpessimistic 21.8k vs 22.2k (measured before the allocation work; see the
allocation note in "Transactions" above: transactions no longer allocate beyond the memtable data).

## User features (WriteBatchWithIndex, dynamic options, comparators, properties, statistics, LOG, wide columns)

Tests: `tests/RocksDb.Managed.Tests/Features/` (unit) and `tests/RocksDb.Managed.CompatTests/Api/{CustomComparator,
PropertiesStatistics,SetOptions,WideColumn,WriteBatchWithIndex}CompatTests.cs` (native librocksdb 11.12).

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Utilities/WriteBatchWithIndex/*` (`WriteBatchWithIndex`, `WriteBatchEntryIndex`, `WriteBatchWithIndexIterator`, `BaseDeltaIterator`) | `utilities/write_batch_with_index/write_batch_with_index{,_internal}.{h,cc}` | **ported.** Skip list over batch offsets ordered by (cf, key by the CF comparator, offset descending) in reusable struct-of-arrays nodes; overwrite_key (Put/Delete/SingleDelete/PutEntity update the newest entry, merges always add); GetFromBatch (MergeInProgress when only merges), GetEntityFromBatch, GetFromBatchAndDB (MergeAcrossBatchAndDB with plain or entity base), WBWIIterator with iterate bounds (Seek/SeekForPrev/SeekToFirst/SeekToLast clamping, NextKey/PrevKey, FindLatestUpdate) and BaseDeltaIterator (direction changes, deletes, merges onto base / batch Put / PutEntity / Delete, entities, columns) line by line; savepoint rollback rebuilds the index. Compat: the batch rep is byte-identical to native WBWI `rocksdb_writebatch_wi_data` for random Put/Delete/SingleDelete/Merge sequences on two CFs (both overwrite modes, also after RollbackToSavePoint), and GetFromBatchAndDB / NewIteratorWithBase results equal native on the same DB. Transactions now use it. GetEntityFromBatchAndDB / MultiGetEntityFromBatchAndDB (one DB MultiGetEntity for the unsettled keys; batch merge operands applied to the DB entity's default column, a plain base when it has only the default column, kWideBaseValue keeping the other columns; timestamp argument checks with upstream's messages). Deviations: DeleteRange throws NotSupported (as upstream); no WBWIMemTable ingestion, allow_unprepared_value. User-defined timestamps: see "User-defined timestamps in transactions and WriteBatchWithIndex". |
| `ColumnFamilyOptions.Comparator`, `Db/DbImpl.Comparators.cs`, `TableFactory.ResolveComparator` | `VersionEditHandler` comparator check, `VersionBuilder::CheckConsistencyForNumLevels` | **ported.** The comparator object is primary (`CustomizableOption`, `ComparatorName` derived and persisted; built-ins recreated from OPTIONS files, unknown names kept). Custom comparators work for open/create/recover/flush/compaction/iterators/read-only/secondary (MANIFEST file ordering uses the configured comparators). A MANIFEST comparator name different from the configured one fails with InvalidArgument "X: does not match existing comparator Y"; files on levels >= num_levels fail with "db has more levels than options.num_levels". Compat: native DBs with a custom comparator / a comparator named `rocksdb.ReverseBytewiseComparator` round-trip with the managed port (flush, compaction, WAL tail on both sides); mismatches fail on both sides. |
| `Db/DbImpl.Options.cs`, `ColumnFamily.Options.cs` | `DBImpl::SetOptions` / `SetDBOptions`, `cf_mutable_options_type_info`, `db_mutable_options_type_info` | **ported.** Empty input, unknown names ("Unrecognized option") and immutable options ("Option not changeable") fail with InvalidArgument and change nothing; values are validated on a copy (with the open-time sanitization), applied under the DB mutex, derived state refreshed (memtable size, compaction score, write stall, flush job limit, delayed write rate, stats dump timer), a new super version installed, flushes/compactions rescheduled and a new OPTIONS file written. bytes_per_sync = 0 is stored as 1 MiB like upstream. Typed overloads take `Action<ColumnFamilyOptions>` / `Action<DbOptions>`. Compat: the same changes give the same OPTIONS-file values as native, with the same accept/reject decisions. Every super version carries an immutable options snapshot (`SuperVersion.MutableOptions`, SuperVersion::mutable_cf_options; iterators take max_sequential_skip_in_iterations and prefix_extractor from it). Block-based table options are mutable like upstream's cloned table factory (`table_factory.NAME`, `block_based_table_factory.NAME`, `block_based_table_factory={a=b;...}`; a different table factory is refused): the builder-side options (block_size, block_size_deviation, block_restart_interval, index_block_restart_interval, metadata_block_size, format_version, checksum, data block index type / util ratio, block_align, super block alignment, separate_key_value_in_data_block, uniform_cv_threshold, enable_index_compression, use_delta_encoding, index_shortening, optimize_key_common_prefix, verify_compression, optimize_filters_for_memory, detect_filter_construct_corruption) replace the column family's table format for the next flush or compaction output and are persisted; compat-tested (same OPTIONS values and data block counts as native). SetDBOptions(max_open_files) resizes the shared table cache. Reader-side table options are accepted too since the 2026-11-03 pass (see "Small gaps closed (2026-11-03)"). Known deviations: background jobs read the live options object (changed under the DB mutex) instead of a copy taken at job start; the *_bytes_per_sync options apply to files created afterwards. Since the second review (see "Options layer (second correctness review, 2026-11-06)") the whole option set is validated before it is installed, struct options are updated field by field, and SetDBOptions switches the WAL for max_total_wal_size / wal_bytes_per_sync, skips no-ops and validates every column family. |
| `Db/DbImpl.Properties.cs`, `ColumnFamily.Properties.cs`, `Core/DbProperties.cs`, `Monitoring/InternalStats.cs` | `db/internal_stats.cc`, `DBImpl::KeyMayExist`, `GetApproximateSizes`, `GetApproximateMemTableStats`, `VersionSet::ApproximateSize/OffsetOf`, `BlockBasedTable::ApproximateOffsetOf/Size`, `Version::GetPropertiesOfAllTables`, `VersionStorageInfo::EstimateLiveDataSize`, `Version::DebugString`, `TableProperties::ToString/Add` | **ported.** KeyMayExist (memtables resolved fully, then only table filters without file I/O, see "Remaining gaps closed"); approximate sizes are identical to native on the same files (compat); GetIntProperty / GetMapProperty / GetAggregatedIntProperty; properties estimate-live-data-size, cur/size-all-mem-tables, block-cache-usage/capacity/pinned-usage, num-live-versions, oldest-snapshot-time/sequence, cfstats (upstream level table format and map keys), dbstats, sstables, aggregated-table-properties[-at-level N] (the aggregatable prefix of the native string, compat-checked), options-statistics; since the second review every other ppt_name_to_info name too (see "Second review: DB API, properties, EVENT_LOG, PerfContext, Raft"). Deviations: CPU time equals wall time. (Earlier notes here said cfstats lacks the file-read latency histograms and that size-all-mem-tables equals cur-size; both were fixed since: cfstats ends with DumpCFFileHistogram, and size-all-mem-tables counts the flushed memtables kept as history or pinned.) |
| `Monitoring/Statistics.cs`, `StatisticsNames.g.cs` | `include/rocksdb/statistics.h`, `monitoring/statistics.cc`, `monitoring/histogram.cc` | **ported.** All upstream tickers/histograms (names generated from TickersNameMap/HistogramsNameMap of the C++ tree), StatsLevel with upstream values, per-processor striped long counters and histogram buckets (HistogramBucketMapper, Percentile, Data, ToString), `ToString` in native format (compat: same line formats, common names in the same order). Recorded: block cache hit/miss/add per type, bloom useful/full positive/prefix (from the table readers), memtable hit/miss, keys/bytes read and written, write done by self/other, WAL bytes/syncs, iterator seek/next/prev (+found, bytes), iterators created/deleted, flush/compaction bytes, compaction key drops, stall micros, DB_GET/DB_WRITE/DB_SEEK/FLUSH_TIME/COMPACTION_TIME/WRITE_STALL/BYTES_PER_READ/WRITE histograms. Off by default (null). Not recorded: per-level GET_HIT_*, file I/O histograms, compression timers, async iterator calls. |
| `Logging/InfoLogger.cs`, `Logging/FileInfoLogger.cs`, `Db/DbImpl.Monitoring.cs` | `env/env.cc` (Logger::Logv), `logging/env_logger.h`, `logging/auto_roll_logger.cc`, `CreateLoggerFromOptions`, `DBImpl::DumpStats`, `db/event_helpers.cc` | **ported.** LOG file in the DB dir (or db_log_dir with the flattened-path prefix) with the native line format, LOG.old.&lt;micros&gt; rotation at open and by max_log_file_size / log_file_time_to_roll (headers replayed), keep_log_file_num trimming, info_log_level filtering with level prefixes, WARN+ flushes; written by a background task (callers never do file I/O). Open summary + options dump, flush/compaction EVENT_LOG_v1 records, shutdown messages, periodic stats dump (stats_dump_period_sec, also adjustable with SetDBOptions). `DbOptions.InfoLog` replaces the file with a user logger. Compat: native and managed rotate each other's LOG. Read-only/secondary instances only log to a user logger. |
| `Db/Wide/*`, `ColumnFamily.Entities.cs`, wide-column paths in `GetContext`, `DbIter`, `MergeHelper`, `MemTableInserter` | `db/wide/wide_column_serialization.cc`, `wide_columns.cc`, `DBImpl::PutEntity/GetEntity`, `GetContext::SaveValue`, `DBIter::SetValueAndColumnsFromEntity`, `MergeWithWideColumnBaseValue`, `MergeHelper` (TimedFullMergeWithEntity) | **ported.** V1 serialization (byte-identical to the C++ test vectors), V1/V2 deserialization with all corruption checks (V2 blob columns: see "Integrated BlobDB"), PutEntity (sorted columns, duplicate names rejected), GetEntity (plain values as a default column), Get of an entity returns the default column, iterator `IsEntity` / `Columns` (forward, reverse, seek-based paths), merges onto entities in Get, iterators and compaction (result stays an entity with the merged default column; a missing default column merges as an existing empty value, like FullMergeV3), WAL replay, flush and compaction. Compat: entities written by managed are read, merged and compacted by native (Get returns the default column) and native-stored entities (written through a WriteBatch rep, as the 11.12 C API has no PutEntity) are read by managed across WAL, L0 and compacted files. Compaction filters on entities and blob-backed columns: see "Integrated BlobDB". Not ported: TTL DBs. |
| `MultiGetBatch` entity mode, `ColumnFamily.MultiGetEntity`, `AttributeGroups.cs` (`AttributeGroup`, `PinnableAttributeGroup`, `PutAttributeGroups`, `GetAttributeGroups`, `MultiGetAttributeGroups`), `WriteBatch.PutAttributeGroups` | `DBImpl::MultiGetEntity` (single CF and `PinnableAttributeGroups`), `DBImpl::GetEntity(key, PinnableAttributeGroups*)`, `DBImpl::PutEntity(attribute_groups)` + `WriteBatch::PutEntity(key, attribute_groups)`, include/rocksdb/attribute_groups.h | **ported.** MultiGetEntity runs the batched MultiGet path and resolves each key as an entity (plain values as a default-column entity, merges applied); `GetValue` of an entity run returns the default column. Attribute-group writes are one write batch with one entity per group (rep byte-identical to per-CF `PutEntity`; empty groups and timestamped CFs rejected with upstream's messages). Attribute-group reads use one consistent view: the explicit snapshot, or an implicit snapshot when several CFs are read (upstream: MultiCFSnapshot), then one batched MultiGetEntity per distinct CF. Naming deviation: the attribute-group overloads are `PutAttributeGroups` / `GetAttributeGroups` / `MultiGetAttributeGroups` (a C# `PutEntity(key, [])` would be ambiguous). Compat: managed attribute-group batches are applied by native and native-written groups are read back by every managed API. |
| `Db/Iterators/MultiCfIterator.cs` (`CoalescingIterator`, `AttributeGroupIterator`) | db/multi_cf_iterator_impl.h, db/coalescing_iterator.{h,cc}, db/attribute_group_iterator_impl.{h,cc}, `DBImpl::NewCoalescingIterator` / `NewAttributeGroupIterator` / `NewMultiCfIterator` | **ported.** Same positioning, direction-switch (re-seek to the current key), grouping of children at the current key, column coalescing (by name, later CF wins) and argument checks (no CF, different comparators). Deviations: children are scanned linearly instead of a binary heap (a handful of CFs), values are coalesced on first access instead of eagerly (allow_unprepared_value semantics always), a single CF still goes through the coalescing iterator (upstream returns the plain iterator), consistent view via an implicit snapshot owned by the iterator. |
| `LazyWideColumns.cs` (`LazyWideColumns`, `LazyWideColumnsBatch`), `Db/DbImpl.LazyEntity.cs`, `GetContext.DeferEntityBlobColumns`, `BlobSource.ReadBlobRange` / `BlobFileReader.ReadValueRange` | include/rocksdb/lazy_wide_columns.h, db/wide/lazy_wide_columns.cc, db/wide/read_path_blob_resolver.{h,cc}, `DBImpl::GetEntityLazy` / `MultiGetEntityLazy` / `GetEntityLazyForBatch` | **ported** (experimental upstream too). The lookup leaves a found V2 entity's blob columns unresolved unless merge operands apply; the result pins the super version (standalone) or shares the batch's pin; inline values, logical sizes (null for compressed references), whole-column resolution cached once per result, partial byte-range reads of uncompressed references (no checksum, no blob cache fill) unless `forceVerify`, kBlockCacheTier -> Incomplete, lazy-read tickers. Deviations: `max_open_files == -1` is not required (the managed port has no SST-embedded blobs, and blob files stay alive through the pinned version); `MultiResolve` (`LazyWideColumns.MultiResolve.cs`, `LazyColumnReadRequest` with per-read Result / Error): the single-result form resolves read by read (as upstream); the batch form plans like upstream (pass 1 classification: individual / whole fetch deduplicated per (entry, column) / partial range; force_verify columns and the records they reference stay individual; passes 3-5 slice the cached columns) and dispatches the blob reads grouped by blob file in offset order, but issues one read per record (the managed BlobSource has no MultiGetBlobLazy / MultiRead coalescing of adjacent records); reads are synchronous (single columns also async via `ResolveColumnAsync`); requests address results and columns by index (InvalidArgument for a not-found entry or an out-of-range column instead of a foreign column pointer); range reads copy into a caller span instead of returning a pinned slice; not supported on WritePrepared/WriteUnprepared DBs (NotSupported). Compat: native-written V2 entities are read lazily (whole and partial) by managed. |

Fixed while doing this: `FlushColumnFamilyAsync(wait)` could wait forever when the DB closed after the memtable switch
(no flush is scheduled once shutdown starts); it now fails with ObjectDisposedException and close wakes waiters (the
same fix was made independently on the port branch).

## User-defined timestamps

Port of persisted user-defined timestamps (UDT) for timestamp-aware comparators (`Comparator.BytewiseWithU64Ts`,
`ReverseBytewiseWithU64Ts` or any custom comparator with `TimestampSize > 0`). Every user key of such a column family
is stored as `key | timestamp`; the comparator orders newer timestamps first. Tests: `tests/RocksDb.Managed.Tests/Db/DbTimestampTests.cs`
(ports of db_with_timestamp_basic_test.cc, db_with_timestamp_compaction_test.cc and the write_batch_test.cc timestamp
cases), `tests/RocksDb.Managed.CompatTests/Api/TimestampCompatTests.cs` and the RoundTrip scenario
`FeatureRoundTripTests.UserDefinedTimestamps_Alternating`.

| Managed file(s) | C++ source(s) | Result |
|---|---|---|
| `Db/WriteBatch.cs` (timestamp overloads, `UpdateTimestamps`) | `db/write_batch.cc` (Put/Delete/SingleDelete/Merge/DeleteRange with ts, `UpdateTimestamps` / `TimestampUpdater`) | **ported.** Records are `key \| ts` (both bounds for DeleteRange); `UpdateTimestamps` rewrites the trailing timestamps in place for the column families whose size callback is non-zero. Compat: the rep is byte-identical to native `rocksdb_writebatch_*_cf_with_ts`. Native batches built with a CF handle carry a placeholder timestamp; the managed batch API takes raw CF ids, so callers pass the timestamp (or use `UpdateTimestamps`). |
| `ColumnFamily.Timestamps.cs`, `RocksDatabase.Timestamps.cs`, `Db/DbImpl.Timestamps.cs` | `DBImpl::Put/Delete/SingleDelete/Merge(..., ts)`, `FailIfCfHasTs`, `FailIfTsMismatchCf`, `FailIfReadCollapsedHistory`, `IncreaseFullHistoryTsLow(Impl)`, `GetFullHistoryTsLow`, `GetNewestUserDefinedTimestamp` | **ported.** Writes without a timestamp to a UDT column family, timestamped writes to other column families and wrong timestamp sizes fail with InvalidArgument (same messages); reads must set `ReadOptions.Timestamp`. `IncreaseFullHistoryTsLow` rejects decreases and writes the MANIFEST edit (TryAgain when a concurrent caller raised it further). Deviation: the collapsed-history check reads the column family's current full_history_ts_low instead of the super version's copy (it only increases, so a read may be rejected slightly earlier, never accepted wrongly). `GetNewestUserDefinedTimestamp` is only defined for non-persisted timestamps (NotSupported for persisted ones; see "User-defined timestamps in memtable only"). |
| `Db/DbImpl.Write.cs` (MemTableInserter, WAL), `Wal/LogWriter.cs`, `Db/DbImpl.Open.cs` | `MemTableInserter::DeleteCF`, `DBImpl::WriteToWAL` (`MaybeAddUserDefinedTimestampSizeRecord`), `util/udt_util.cc` | **ported.** Deletes in UDT column families become `kTypeDeletionWithTimestamp`. Each WAL records the timestamp sizes of the live UDT column families before the first batch that needs them (allocation-free check per write). Recovery compares the recorded sizes with the running ones (AllRunningColumnFamiliesConsistent / CheckWriteBatchTimestampSizeConsistency): consistent WALs replay as is; batches of column families whose timestamp size changed (UDT toggled in memtable only) are reconciled, see "User-defined timestamps in memtable only". |
| `Db/DbImpl.Read.cs`, `Db/DbImpl.MultiGet.cs`, `Db/GetContext.cs`, `Db/MemTable.cs` | `DBImpl::GetImpl`, `Version::Get` / `FilePicker`, `GetContext::SaveValue` (timestamp_, ts_from_rangetombstone_, SetTimestampFromRangeTombstone), `MemTable::Get` / `SaveValue` | **ported.** The lookup key is `key \| read_ts`; entries of the same key are matched with `EqualWithoutTimestamp`, file ranges are checked with `CompareWithoutTimestamp`. The timestamp of the first matched entry (also a deletion) is returned by `TryGet(options, key, value, timestamp)`; a covering range tombstone reports its own timestamp unless a newer point entry is found. Timestamp validation happens after the super version is referenced (audit rule). Timestamped `MultiGet` looks keys up one at a time on one super version/sequence (the batched table lookup is not timestamp-aware); the async forms read table blocks asynchronously (see below). **Fixed:** entries newer than the read snapshot are skipped (older timestamps sort after the lookup key whatever their seqno); previously a point lookup with a snapshot returned keys written after it (native 11.12 does not, compat test `RangeDeletionWithTimestampAndSnapshotsMatchesNative`). |
| `Db/MemTableRangeTombstones.cs` (`FragmentedRangeTombstoneList`), `Db/RangeDelAggregator.cs`, `Db/FlushJob.cs`, `Db/Compaction/CompactionJob.cs` (AddRangeDels), `CompactionIterator.cs`, `Db/Iterators/DbIter.cs`, `DbIteratorFactory.cs` | `db/range_tombstone_fragmenter.cc` (FragmentTombstones with ts, SetMaxVisibleSeqAndTimestamp), `db/range_del_aggregator.{h,cc}` (ts_upper_bound_), `CompactionOutputs::AddRangeDels` (consider_drop with full_history_ts_low, SetMaxSeqAndTs), `CompactionIterator::NextFromInput` (range-del drop only below history_ts_low), `RangeTombstone(sk, ek, seq, ts)`, `MergingIterator` | **ported** (range deletions with timestamps). Tombstones are `start \| ts` -> `end \| ts`; fragments are cut on the keys without timestamps and carry the maximum timestamp at both boundaries (like upstream), so user-key comparisons against keys with timestamps behave like CompareWithoutTimestamp. The timestamps of a fragment are kept next to its seqnos, both sorted newest first independently (as upstream). Readers bound the visible tombstones by the read timestamp (Get, MultiGet, iterators); compactions by full_history_ts_low (keys are only dropped by a tombstone when both are below it; tombstones below it are dropped at the bottommost level); every tombstone is kept per snapshot stripe (no stripe dedup with timestamps). Flush and compaction write each tombstone with its own timestamp (the file boundary end keeps the maximum timestamp). Iterators drop a covered entry individually (like the MergingIterator) instead of skipping the rest of the key, since an older timestamp can have a higher seqno. New API: `DeleteRange(begin, end, ts)` (+ options/async) on `ColumnFamily` / `RocksDatabase`. Compat: native DBs with timestamped range tombstones (WAL, flushed, compacted with and without full_history_ts_low) read identically by managed (Get with timestamps, scans both ways, seeks, iter_start_ts) and after managed flush/compaction by native, and vice versa (`NativeRangeDeletionsWithTimestampsReadIdenticallyBothWays`, `ManagedRangeDeletionsWithTimestampsReadIdenticallyInNative`). Not ported: merge chains whose base value is covered stop like a deletion (upstream drops the covered entry and continues; only differs when timestamps and seqnos are ordered differently). |
| `Db/Iterators/DbIter.cs`, `Iterator.cs`, `LevelIterator.cs` | `db/db_iter.cc` (IsVisible, CompareKeyForSkip, timestamp_ub_/lb_, saved_timestamp_, AppendInternalKeyWithDifferentTimestamp seeks), `DBIter::key()/timestamp()` | **ported** (forward, reverse, reseek and seek-based paths compared line by line). Seek targets and bounds carry no timestamp; seeks use `target \| ts_ub`, SeekForPrev `target \| (ts_lb or min ts)`, reseeks min/max timestamps. `Iterator.Key` never includes the timestamp; `Iterator.Timestamp` returns it; with `IterStartTs` every version in [IterStartTs, Timestamp] is returned, deletions included, and `Iterator.InternalKey` holds upstream's `key()` (internal key). Compat: identical forward/reverse/seek/iter_start_ts results to native on native- and managed-written DBs. |
| `Table/BlockBasedTableBuilder.cs`, `FilterBlockBuilder.cs`, `BlockBasedTableReader.cs`, `Db/FlushJob.cs`, `Compaction/CompactionJob.cs`, `ExternalSstFileIngestionJob.cs` | `BlockBasedTableBuilder::Add` (ExtractUserKeyAndStripTimestamp), `PartitionedFilterBlockBuilder::CutAFilterBlock` (AppendKeyWithMinTimestamp), `TimestampTablePropertiesCollector`, `ExtractTimestampFromTableProperties`, `FullFilterKeyMayMatch` / `PrefixRangeMayMatch`, `UseCommonPrefixForDataBlock` | **ported.** Filters (full, partitioned, prefix) hold user keys without timestamps; decoupled filter partition keys carry the minimum timestamp; `rocksdb.timestamp_min` / `rocksdb.timestamp_max` are written (and land in FileMetaData / MANIFEST NewFile4 custom tags); fv8 common-prefix encoding is off with timestamps. Point lookups use a binary-search Seek instead of the data block hash index (keyed by the user key with its timestamp). Not ported: the table-level TimestampMayMatch skip (an optimization). |
| `Db/Compaction/CompactionIterator.cs`, `Db/MergeHelper.cs`, `Compaction.cs`, `VersionStorageInfo.Compaction.cs`, `LevelCompactionPicker.cs`, `CompactionPicker.cs`, `DbImpl.Compaction.cs`, `VersionSet.cs` | `CompactionIterator::NextFromInput` (UpdateTimestampAndCompareWithFullHistoryLow, cmp_with_history_ts_low_, SingleDelete is_timestamp_eligible_for_gc), `PrepareOutput` (BottommostSeqnoCanBeZeroed + timestamp zeroing), `MergeHelper::MergeUntil` (full_history_ts_low), `KeyNotExistsBeyondOutputLevel`, `sstableKeyCompare`, `GetOverlappingInputs`, `CompactRangeInternal` (CompactRangeOptions::full_history_ts_low) | **ported.** Without full_history_ts_low every timestamp is kept; versions below it are collapsed onto the newest one below it (rule A), deletions/single deletes below it may be dropped, and at the bottommost level the seqno and timestamp are zeroed together. Merge operands of different timestamps are only merged below it. Overlap / clean-cut checks treat all versions of a key as one key. full_history_ts_low is captured when the compaction job starts, persisted in the MANIFEST (also in new-MANIFEST snapshots) and recovered. Compat: native compactions with full_history_ts_low read identically by managed and vice versa. Flush drops nothing (known deviation of the managed flush). |
| `Db/SstFileWriter.cs`, `Db/ExternalSstFileIngestionJob.cs`, `Db/DbImpl.Ingest.cs` | `table/sst_file_writer.cc` (Rep::Add with timestamp, DeleteRangeImpl / DeleteRange(begin, end, ts), "Timestamp size mismatch"), `db/external_sst_file_ingestion_job.cc` (kTypeDeletionWithTimestamp / entity keys, overlapping files and memtable-overlap errors with timestamps, SerializeEndKey), `Version::OverlapWithLevelIterator` (AfterFile / BeforeFile without timestamps) | **ported.** `SstFileWriter.Put(key, ts, value)`, `Delete(key, ts)` (kTypeDeletionWithTimestamp), `DeleteRange(begin, end, ts)`; the untimestamped calls fail with InvalidArgument on a timestamp comparator (and vice versa). Ingestion compares file ranges, level files and memtables without timestamps (an overlap with any version of a key counts; seeks use the maximum timestamp), rejects overlapping files with NotSupported and a memtable overlap with InvalidArgument instead of flushing, as upstream. Compat: `TimestampedSstFilesIngestedBothWays` (managed SST ingested by native, native `rocksdb_sstfilewriter_put/delete_with_ts` SST ingested by managed, identical reads at every timestamp on both sides). Ingestion of files without persisted timestamps: see "User-defined timestamps in memtable only". |

Timestamped `GetAsync` / `MultiGetAsync` are truly asynchronous: memtables are searched synchronously and table files
through `BlockBasedTableReader.GetAsync(ikey, state, visitor, ...)`, the async counterpart of the visitor Get (every
version of the key is visited, data blocks read with async I/O); `TryGetAsync(options, key, value, timestamp)` reports
the timestamp found. **Fixed:** `GetContext.ResolveBlobAsync` looked up blob records of timestamped keys without the
version's timestamp (Corruption: header CRC mismatch). Test: `DbTimestampMemtableOnlyTests.AsyncTimestampedGetAndMultiGetMatchSync`
(no block cache, persisted and memtable-only timestamps, flushed/compacted files, range deletions).

**Not ported:** `TimestampMayMatch` table skipping (an optimization).

### User-defined timestamps in memtable only (persist_user_defined_timestamps = false)

Tests: `tests/RocksDb.Managed.Tests/Db/DbTimestampMemtableOnlyTests.cs` (ports of ColumnFamilyRetainUDTTest,
AutoFlushRetainUDTTest, ManualFlushSkipRetainUDTTest from db/column_family_test.cc, DBWALTestWithTimestamp
RecoverAndNoFlush / RecoverAndFlush / EnableDisableUDT from db/db_wal_test.cc, toggling cases of util/udt_util_test.cc),
compat `TimestampCompatTests.MemtableOnlyTimestampsNativeToManagedAndBack` / `MemtableOnlyTimestampsManagedFirstIdenticalTablesProperties`
(native side: `rocksdb_options_set_persist_user_defined_timestamps(0)` + `allow_concurrent_memtable_write = false`;
flushes, compactions, range deletions and WAL tails written by either side read identically by the other at every
read timestamp, full_history_ts_low equal, every table has `rocksdb.user.defined.timestamps.persisted` = 0).

| Managed file(s) | C++ source(s) | Result |
|---|---|---|
| `Db/ColumnFamilyData.cs` | `ColumnFamilyData::ValidateOptions` | **ported.** NotSupported with atomic_flush, allow_concurrent_memtable_write, or a comparator whose name does not end in ".u64ts" (messages verbatim). |
| `Table/BlockBuilder.cs`, `IndexBuilder.cs`, `FilterBlockBuilder.cs`, `BlockBasedTableBuilder.cs`, `TableFormatOptions.cs` | `BlockBuilder` (strip_ts_sz_, MaybeStripTimestampFromKey, EstimateSizeAfterKV), `ShortenedIndexBuilder` / `PartitionedIndexBuilder` (ShouldUseKeyPlusSeqAsSeparator with CompareWithoutTimestamp, GetFirstInternalKey), `PartitionedFilterBlockBuilder` index, `RangeDelBlockBuilder`, `BlockBasedTableBuilder::Add` (raw_key_size), `TimestampTablePropertiesCollector` gating, `props.user_defined_timestamps_persisted` | **ported.** Every block builder strips the timestamp from the keys it persists (the data block hash index still hashes the key with its timestamp, as upstream); range tombstone end keys are stored without it; no `rocksdb.timestamp_min/max`. The strip costs one predictable branch per `BlockBuilder.Add` on a readonly field. |
| `Table/BlockIter.cs`, `BlockBasedTableReader.cs`, `Db/TableCache.cs`, `RangeDelAggregator.cs` | `BlockIter` pad_min_timestamp_ (UpdateRawKeyAndMaybePadMinTimestamp, TrimAppendWithTimestamp), IndexBlockIter first_internal_key padding, `FragmentedRangeTombstoneList` (tombstone_end_include_ts = false) | **ported.** Padded blocks decode through the generic (slow) entry path into a separate raw-key buffer (delta base) and expose keys with the minimum timestamp; restart keys are padded before comparisons; the hash index and the Prev cache are not used. Blocks of tables with timestamps keep the existing fast path (the fast-path guard is the same single flag test as before). Deviation: whether a table is padded comes from its properties (persisted = 0, or written by "&lt;name&gt;" and read by "&lt;name&gt;.u64ts") instead of FileMetaData::user_defined_timestamps_persisted; both agree for every file the toggling rules accept. |
| `Db/MemTable.cs`, `MemTableSupport.cs` | `MemTable::MaybeUpdateNewestUDT` / `GetNewestUDT` | **ported** (tracked only in this mode; a lock instead of the CAS loop, since concurrent memtable writes are disallowed). |
| `Db/FlushJob.cs`, `Db/DbImpl.Flush.cs`, `Db/DbImpl.Open.cs` | `FlushJob::WriteLevel0Table` (TimestampStrippingIterator, NewTimestampStrippingRangeTombstoneIterator), `GetEffectiveCutoffUDTForPickedMemTables`, `MaybeIncreaseFullHistoryTsLowToAboveCutoffUDT`, `GetFullHistoryTsLowFromU64CutoffTs`, `DBImpl::ShouldRescheduleFlushRequestToRetainUDT`, `ColumnFamilyData::ShouldPostponeFlushToRetainUDT` / `SetFlushSkipReschedule`, `WriteLevel0TableForRecovery` cutoff | **ported.** Memtables are flushed through the min-timestamp view; versions collapsing onto one key are dropped like the flush-time CompactionIterator (rule A per snapshot stripe; merge operands and single deletes keep what follows them) and keys covered by a newer tombstone of the same stripe are dropped (FlushRemovesStaleEntries / RangeDeletionFlushRemovesStaleEntries give upstream's entry counts). full_history_ts_low moves to newest flushed timestamp + 1 (in the flush's own MANIFEST edit; also recovery flushes). Automatic flushes are retried every 100 ms while a picked memtable holds timestamps &gt;= full_history_ts_low, unless writes would stall; manual flushes are never postponed. |
| `Db/Manifest.cs`, `Db/VersionSet.cs`, `Db/DbImpl.Comparators.cs` | `VersionEdit::EncodeFileBoundaries`, `VersionEditHandler::MaybeHandleFileBoundariesForNewFiles` (min ts, max ts for range tombstone sentinels, mixed-flag Corruption), `ValidateUserDefinedTimestampsOptions` / `CompareComparator`, cfds_to_mark_no_udt_ | **ported.** **Fixed:** the MANIFEST writer always encoded boundaries with ts_sz 0, so files not persisting timestamps would have kept them in the MANIFEST; edits and new-MANIFEST snapshots now use the column family's timestamp size. Enabling UDT in memtable only on an existing column family marks and pads every file; disabling removes the padding added by the replay. Other comparator / persist-flag changes fail with upstream's InvalidArgument messages. |
| `Db/DbImpl.Timestamps.cs` | `HandleWriteBatchTimestampSizeDifference`, `TimestampRecoveryHandler` (kReconcileInconsistency) | **ported.** WAL batches of column families whose timestamp size changed are rebuilt with keys padded with the minimum timestamp or stripped; a different non-zero size is unrecoverable (InvalidArgument). Log data is dropped from rebuilt batches, as upstream. |
| `Db/SstFileWriter.cs`, `Db/ExternalSstFileIngestionJob.cs`, `Db/Compaction/CompactionJob.cs` | `SstFileWriter::Rep` strip_timestamp, `ExternalSstFileIngestionJob::GetIngestedFileInfo` (mark_sst_file_has_no_udt, padded boundaries), compaction output `user_defined_timestamps_persisted` | **ported.** SstFileWriter accepts only the minimum timestamp ("persist_user_defined_timestamps flag is set to false, only minimum timestamp is accepted."), writes stripped files and reports keys without timestamps; ingestion accepts stripped files and files written without timestamps into such column families and rejects them elsewhere. Compaction outputs strip as well. |
| `ColumnFamily.Timestamps.cs`, `Db/DbImpl.Timestamps.cs` | `DBImpl::GetNewestUserDefinedTimestamp` | **ported** (mutable memtable, immutable memtables newest first, then full_history_ts_low - 1 when only table files hold data). |

### User-defined timestamps in transactions and WriteBatchWithIndex

Tests: `tests/RocksDb.Managed.Tests/Transactions/TransactionTimestampTests.cs` (ports of key cases of
utilities/transactions/write_committed_transaction_ts_test.cc), compat
`TimestampCompatTests.TimestampedTransactionsRecoverBothWays` (native `rocksdb_transaction_put` +
`rocksdb_transaction_set_commit_timestamp`, plain and 2PC commits left in the WAL, recovered by managed with the
commit timestamps, and managed commits recovered by native).

| Managed file(s) | C++ source(s) | Result |
|---|---|---|
| `Utilities/WriteBatchWithIndex/WriteBatchWithIndex.cs`, `BaseDeltaIterator.cs` | `WriteBatch::Put/Delete/SingleDelete/Merge(cfh, ...)` dummy timestamps (needs_in_place_update_ts_, has_key_with_ts_), `WriteBatchWithIndex::Rep::AddNewEntry` / MakeEntry (index key without ts), `WBWIIteratorImpl::Entry`, `GetFromBatchAndDB` ("Must specify timestamp"), `BaseDeltaIterator::timestamp` | **ported.** Writes to a column family with timestamps append a zero placeholder timestamp to the batch key; the index, lookups and iterators use the key without it. Explicit-timestamp WBWI writes and PutEntity on such column families are NotSupported (upstream: NotSupported / TODO). |
| `Utilities/Transactions/Transaction.cs`, `PessimisticTransaction.cs`, `TransactionOptions.cs`, `TransactionIterator.cs` | `WriteCommittedTxn::SetReadTimestampForValidation`, `SetCommitTimestamp`, `SanityCheckReadTimestamp`, `GetForUpdateImpl`, `CommitWithoutPrepareInternal` / `CommitInternal` (UpdateTimestamps, MarkCommitWithTimestamp, "Must assign a commit timestamp"), `PessimisticTransaction::TryLock` / `ValidateSnapshot` with read_timestamp_, `TransactionDBOptions::enable_udt_validation` | **ported.** GetForUpdate / TryGetForUpdate(Async) with `doValidate` (TransactionBaseImpl::GetForUpdate "If do_validate is false then GetForUpdate with snapshot is not defined.", SanityCheckReadTimestamp "... with read_timestamp is not defined."). `TransactionOptions.WriteBatchTrackTimestampSize` (write_batch_track_timestamp_size, WriteBatch::SetTrackTimestampSize / MaybeTrackTimestampSize / GetColumnFamilyToTimestampSize): timestamp sizes tracked by timestamped writes to `Transaction.WriteBatch` are used first by the commit's UpdateTimestamps; deviation (safer): the fallback is the column family's own timestamp size instead of the WriteBatchWithIndex comparator, so writes bypassing the transaction APIs (WritesBypassTransactionAPIs) are timestamped correctly with the option off too. Not ported: the CommitBatch "timestamp assigned before locking" check. |
| `Utilities/Transactions/OptimisticTransactionDatabase.cs` (UDT) | `include/rocksdb/utilities/transaction.h` (Transaction::SetCommitTimestamp / SetReadTimestampForValidation default `Status::NotSupported("timestamp not supported")`, not overridden by OptimisticTransaction), `db/db_impl/db_impl_write.cc` DBImpl::WriteImpl (`WriteBatchInternal::TimestampsUpdateNeeded` -> `Status::InvalidArgument("write batch must have timestamp(s) set")`) | **upstream parity (no timestamp support).** utilities/transactions/optimistic_transaction*.cc has no timestamp handling, so an optimistic transaction accepts operations on a column family with timestamps (placeholder timestamps in its WriteBatchWithIndex), cannot set a commit timestamp, and a commit with such writes fails with InvalidArgument "write batch must have timestamp(s) set" (raised by the managed commit before the write, the same code and message). Reads with a read timestamp and writes to other column families commit normally. Test: `TransactionTimestampTests.OptimisticTransactionsCannotCommitTimestampedWrites`. |
| `Db/DbImpl.Transactions.cs`, `Db/DbImpl.Write.cs` | `TransactionUtil::CheckKey` (timestamp conflicts with enable_udt_validation), `DBImpl::GetLatestSequenceForKey` (max-ts lookup, timestamp out), `MemTableInserter::MarkCommitWithTimestamp` | **ported.** A newest version with a timestamp above the read timestamp is a conflict (Busy). Recovery assigns the commit timestamp of a `kTypeCommitXIDAndTimestamp` marker to the rebuilt prepared batch before inserting it (previously NotSupported). |

## Integrated BlobDB (blob files)

Ported in `src/RocksDb.Managed/Db/Blob/` with small, isolated hooks in the read paths (`GetContext`, `DbImpl.Read.cs`,
`DbImpl.MultiGet.cs`, `DbIter`, `Iterator.ScanAsync`), flush (`FlushJob`, `DbImpl.Flush.cs`, recovery flush in
`DbImpl.Open.cs`), compaction (`CompactionIterator.PrepareOutput` / `InvokeFilterIfNeeded`, `CompactionJob`,
`MergeHelper.MergeUntil`), the version set (`Version.cs`, `VersionSet.cs`) and obsolete-file deletion (`DbImpl.cs`).
Tests: `tests/RocksDb.Managed.Tests/Blob/` (ports of key cases of blob_file_builder_test.cc, blob_file_reader_test.cc,
db_blob_basic_test.cc, db_blob_compaction_test.cc, db_blob_index_test.cc; 28 cases),
`tests/RocksDb.Managed.CompatTests/Api/BlobCompatTests.cs` (native librocksdb 11.12, blob options through the C API) and
two round-trip scenarios (`FeatureRoundTripTests.BlobDb_BothWays`, native first and managed first).

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Db/Blob/BlobLogFormat.cs` | `db/blob/blob_log_format.{h,cc}` | **ported.** Header (30 bytes), record header (32 bytes, masked crc32c of the first 24 bytes and of key + value), footer (32 bytes, masked crc32c), magic 0x00248f37, version 1, IsValidBlobOffset; every Corruption message. |
| `Db/Blob/BlobIndex.cs` | `db/blob/blob_index.h` | **ported.** kBlob / kBlobTTL / kInlinedTTL encode and decode with the upstream error messages. TTL blob references (stacked BlobDB) raise Corruption when read ("Unexpected TTL blob file"); inlined TTL values are returned as values. |
| `Db/Blob/BlobFileBuilder.cs` | `db/blob/blob_file_builder.cc`, `blob_log_writer.cc`, `util/compression.cc` (LegacyForceBuiltinCompression) | **ported.** Lazy open, min_blob_size (empty values never extracted), blob_file_size rollover, per-blob compression with format-2 framing kept even when larger, footer + fsync on close, BlobFileAddition (no file checksum: empty method/value, as without a checksum factory), prepopulate_blob_cache (flush only). Flushed blob files are **byte-identical** to native for none / snappy / lz4 / zstd (compat test, several files per flush). zlib blobs of any size are written (chunked above 16 KiB, see Compression; readable by native, not byte-identical). |
| `Db/Blob/BlobFileReader.cs` | `db/blob/blob_file_reader.cc` | **ported.** Header/footer validation (magic, version, TTL, column family id, footer CRC, malformed size), offset and compression checks, record + CRC verification when verify_checksums (key, sizes, blob CRC), decompression errors as Corruption, sync and async reads. Not ported: prefetch buffers, multi-blob batched reads (MultiGetBlob reads blob by blob). |
| `Db/Blob/BlobSource.cs` | `db/blob/blob_source.cc`, `blob_file_cache.cc`, `Version::GetBlob` | **ported.** Optional blob cache (`ColumnFamilyOptions.BlobCache`, any `BlockCache`, bottom priority, OffsetableCacheKey(db_id, session, file).WithOffset(offset)), fill_cache, kBlockCacheTier Incomplete, "Invalid blob file number" for files not in the reading version. Blob file readers are bounded by max_open_files like BlobFileCache (capacity `max_open_files - 10`, min 20; least recently used idle readers are closed and reopened on demand; readers in use are reference counted so an eviction never closes one under a read; obsolete files are evicted right away). Deviation: the bound applies to the blob readers of the column family alone, not to table and blob readers together (upstream shares the table cache; the managed table readers of all column families share one cache since the "Recovery, WAL tracking, space and I/O limits" work). Test: `DbBlobTests.BlobReadersBoundedByMaxOpenFiles`. |
| `Db/Blob/BlobFileMetaData.cs`, `Version.cs`, `VersionSet.cs`, `Manifest.cs` | `db/blob/blob_file_meta.{h,cc}`, `db/version_builder.cc` (ApplyBlobFileAddition/Garbage, LinkSst, GetMinOldestBlobFileNumber, SaveBlobFilesTo / AddBlobFileIfNeeded), `VersionStorageInfo::GetBlobStats` | **ported.** Blob files are part of every version (linked SSTs from oldest_blob_file_number, garbage counters); blob files older than the oldest one with linked SSTs, and unlinked fully-garbage files, are dropped exactly like upstream; duplicate additions, unknown files and garbage overflow raise Corruption. New MANIFESTs (WriteCurrentStateToManifest) carry the blob files. **Fixed (high):** previously a managed MANIFEST rewrite of a native blob DB dropped all blob file records. |
| Obsolete blob files (`VersionSet`, `DbImpl.PurgeObsoleteFiles`, full scan) | SharedBlobFileMetaData deleter, `VersionSet::AddObsoleteBlobFile`, `FindObsoleteFiles` | **ported.** Reference counted per version like table files: a blob file is deleted (and its reader evicted) only when no live version (super version, iterator, compaction input) references it; pending blob outputs of running jobs are protected from the open-time scan; failed jobs delete their blob files unless their MANIFEST write was attempted. |
| `Db/Blob/CompactionBlobProcessor.cs`, `CompactionIterator`, `CompactionJob` | `compaction_iterator.cc` (ExtractLargeValueIfNeeded, GarbageCollectBlobIfNeeded, ComputeBlobGarbageCollectionCutoffFileNumber, blob values for the compaction filter), `blob_fetcher.cc`, `compaction_job.cc` | **ported.** Extraction for outputs at levels >= blob_file_starting_level, relocation of blobs older than the age cutoff (CompactRangeOptions blob_garbage_collection_policy / age cutoff overrides), compaction filters on blob values (the blob is read; FilterBlobByKey is not ported), merges onto blob base values in compaction. |
| `Db/Blob/BlobGarbageMeter.cs` | `db/blob/blob_garbage_meter.cc`, `blob_counting_iterator.h` | **ported.** Inflow over every positioned input entry, outflow over outputs, BlobFileGarbage per preexisting file; the garbage recorded by managed and native for the same compaction feeds identical metadata (compat test: native GC on managed garbage and vice versa). |
| Forced GC (`VersionStorageInfo.Compaction.cs`, `LevelCompactionPicker`) | `VersionStorageInfo::ComputeFilesMarkedForForcedBlobGC`, `LevelCompactionBuilder` (kForcedBlobGC) | **ported** for leveled compaction. Universal and FIFO need nothing: upstream 11.12/11.14 only consumes the marks in the leveled picker (`compaction_picker_level.cc` is the only picker referencing FilesMarkedForForcedBlobGC / kForcedBlobGC), so this is parity, not a gap. |
| Read paths (`GetContext`, `DbImpl.Read`, `DbImpl.MultiGet`, `DbIter`) | `GetContext::SaveValue` / GetBlobValue, `DBIter::SetValueAndColumnsFromBlob` | **ported.** Blob indexes (from tables or the memtable) are resolved while the super version is referenced (the audit rule: super version before sequence still holds; blob files are pinned by the same version). Merges onto blob base values in Get, MultiGet, iterators (both directions, the seek-based reverse path) and compaction. Iterators read the blob lazily on the first `Value` access (allow_unprepared_value semantics; `PrepareValueAsync` and `ScanAsync` read it with async I/O). Known deviation: an iterator positioned on a blob whose read fails throws from `Value` instead of being invalidated during positioning. KeyMayExist does not read blobs (value_found = false). |
| WAL replay, WriteBatch, replication, checkpoint | `MemTableInserter::PutBlobIndexCF`, `DBImpl::GetLiveFiles`, `GetLiveFilesStorageInfo` | **ported.** kTypeBlobIndex WAL records (blob direct write / legacy) are replayed into the memtable and flushed as blob indexes; GetLiveFiles and checkpoints include the blob files of the current versions; GetUpdatesSince returns PutBlobIndex records unchanged. |
| Properties and statistics | `internal_stats.cc` (num-blob-files, blob-stats, total-blob-file-size, live-blob-file-size, live-blob-file-garbage-size, blob-cache-*) | **ported.** Flush and compaction write bytes include blob files (bytes_written_blob). Tickers: BLOB_DB_BLOB_FILE_BYTES_WRITTEN/READ, BLOB_DB_BLOB_FILE_SYNCED, BLOB_DB_CACHE_*. Histograms (later pass): BLOB_DB_BLOB_FILE_READ/WRITE/SYNC_MICROS, BLOB_DB_COMPRESSION/DECOMPRESSION_MICROS and the CF's blob file read latency histogram. Not ported: perf context, the blob fields of compaction/flush job info. |
| Options | `options/cf_options.cc` | **ported** (already persisted): enable_blob_files, min_blob_size, blob_file_size, blob_compression_type, enable_blob_garbage_collection, blob_garbage_collection_age_cutoff / force_threshold, blob_compaction_readahead_size (recorded only, no readahead), blob_file_starting_level, prepopulate_blob_cache; `BlobCache` (not serialized, like upstream). Also persisted now: blob_file_writable_file_max_buffer_size, enable_blob_direct_write, blob_direct_write_partitions (see "Blob direct write"). Not ported: blob_compression_opts (default level). |
| `Db/Wide/WideColumnSerialization.cs`, `EntityColumnList.cs` | `db/wide/wide_column_serialization.{h,cc}` (SerializeV2Impl, DeserializeV2Impl, Deserialize with/without blob_columns, HasBlobColumns, ForEachBlobFileNumber, ResolveEntityBlobColumns, ResolveEntityForMerge) | **ported.** Version 2 layout (header, skip info, column types kTypeValue / kTypeBlobIndex, name sizes, value sizes, names, values) byte-identical; version 2 only when a column is blob-backed. Every Corruption / InvalidArgument message copied (recursive entity types, empty / undecodable blob indexes, out-of-order names, section size mismatch, trailing data). Consumers of resolved entities (`WideColumns`, `GetValueOfDefaultColumn`) report a blob reference as Corruption ("Wide column blob reference in a context where it is not expected."). |
| Entity blob columns on the read paths (`GetContext`, `DbIter`, `MultiGetBatch`, `MergeHelper`) | `GetContext::SaveValue` (ResolveEntityBlobColumns), `DBIter::SetValueAndColumnsFromEntity`, `MergeHelper::TimedFullMergeWithEntity` (ResolveEntityForMerge) | **ported.** Get / GetEntity / MultiGet / iterators (both directions, async Get) resolve blob-backed columns while the super version is referenced; merges onto a V2 base resolve it first. Deviations: the whole entity is resolved (upstream's GetValueOfDefaultColumn fast path reads only the default column's blob for a plain Get), async reads resolve entity blob columns with synchronous I/O, the lazy entity API and FilterV4 are ported separately (see the lazy wide columns and compaction filter rows). **Fixed:** MultiGet returned the serialized entity instead of its default column. |
| `Db/Blob/EntityBlobRewriter.cs`, `CompactionIterator.PrepareOutput`, `FlushJob` | `CompactionIterator::ExtractLargeColumnValuesIfNeeded`, `GarbageCollectEntityBlobsIfNeeded` (FetchBlobsNeedingGC, RelocateBlobValues, SerializeEntityAfterGC) | **ported.** Flush and compaction outputs at levels >= blob_file_starting_level move non-empty columns of at least min_blob_size bytes to blob files (entities that already have blob columns are left alone, upstream's simplification); blob GC relocates the columns below the cutoff (inlined when the output gets no blob files; version 1 when no blob column is left). |
| `BlobGarbageMeter`, `FlushJob.UpdateOldestBlobFileNumberForEntity` | `BlobGarbageMeter::ProcessEntityBlobReferences`, `FileMetaData::UpdateBoundaries` (ForEachBlobFileNumber) | **ported.** Entity blob references count as inflow/outflow and set oldest_blob_file_number; native GC of managed entity garbage and vice versa is compat-tested. |
| `CompactionFilter.FilterV3` / `FilterV4` / `FilterBlobByKey`, `Db/Blob/CompactionBlobResolver.cs`, `CompactionIterator.InvokeFilterIfNeeded`, `MergeHelper.FilterMerge` | `CompactionFilter::FilterV3` (default: kKeep for entities) / `FilterV4` / `SupportsFilterV4` / `FilterBlobByKey`, `CompactionBlobResolver`, `CompactionIterator::InvokeFilterIfNeeded`, `MergeHelper::FilterMerge` | **ported.** Plain values (blob values read first) and entities (blob columns resolved eagerly: the FilterV3 compatibility path of FilterV4) reach `FilterV3`; kChangeWideColumnEntity (sorted, serialized V1, large columns separated again by PrepareOutput), kChangeValue on entities, kRemove / kPurge / kRemoveAndSkipUntil; kChangeBlobIndex / kIOError / kUndetermined fail with upstream's NotSupported messages. **FilterV4** (default: FilterV3) is the entry point for every value type, including merge operands (MergeHelper::FilterMerge); with `SupportsFilterV4` an entity with blob columns gets a `WideColumnBlobResolver` (`CompactionBlobResolver`: blob columns carry their blob index, resolved on demand and cached per entity in separate pooled buffers so earlier spans stay valid, sticky first error fails the compaction even if the filter returned kKeep). **FilterBlobByKey** runs first for blob values; kUndetermined reads the blob and continues with FilterV4 as kValue; a kChangeWideColumnEntity from it yields an entity without columns like upstream. Compat: a FilterV4 filter rewrites/removes native-written V2 entities and native reads the result. |

Compat (native librocksdb 11.12): a native blob DB (two CFs, merges, deletes, several blob files per flush, compaction
with forced GC, a WAL-only tail) is read by managed (Get, async Get, MultiGet, both iteration directions), extended,
compacted with GC and handed back to native, which verifies and compacts again; a managed blob DB (garbage recorded
without GC) is read and garbage-collected by native and read back; flushed blob files are byte-identical for none,
snappy, lz4 and zstd. Round trip: `BlobDb_BothWays` (generated op streams, blob CFs with and without compression/GC,
compactions, checkpoint, reopen) passes with either engine first.

Entity blob columns: `tests/RocksDb.Managed.Tests/Blob/EntityBlobTests.cs` (ports of wide_column_serialization_test.cc
V2LayoutStructureVerification / V2BlobColumnRejectsDeserialize / DeserializeV2RejectsRecursiveType / SerializeV2Errors /
RandomizedSerializeDeserializeRoundTrip and db_wide_basic_test.cc EntityBlobAfterFlush / EntityBlobAfterCompaction /
EntityBlobReverseIteration / MergeEntityWithBlobColumns(NoDefault) / AllBlobColumnsEntity / EmptyEntityWithBlobOptions /
CompactionFilter / CompactionFilterWithBlobGC) and `tests/RocksDb.Managed.CompatTests/Api/EntityBlobCompatTests.cs`:
librocksdb 11.12 separates entity columns at flush, so native-written V2 entities are read, merged, garbage collected and
extended by managed and handed back to native (which GCs again), and managed-written V2 entities (with managed garbage
metadata) are read, merged onto and garbage collected by native.

Remaining risks: blob reads in the async Get/MultiGet/scan paths complete synchronously on a blob-cache hit and use
async file reads otherwise, but iterators resolving blobs through `Value` do synchronous I/O.

### Blob direct write

`enable_blob_direct_write` exists in librocksdb 11.12 (the C API has `rocksdb_options_set_enable_blob_direct_write` /
`_blob_direct_write_partitions`; HISTORY.md first mentions blob direct write fixes in 11.2), so the feature is
compat-tested against native. It is off by default; a DB using it needs a RocksDB release with blob direct write (blob
indexes in the WAL / memtable, V2 entities written at write time and the OPTIONS entries).

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Db/Blob/BlobDirectWriteManager.cs` | `db/blob/blob_file_partition_manager.{h,cc}` (WriteBlob, OpenNewBlobFile, SealActiveBlobFile / FinalizeBlobFile, RotateCurrentGeneration, PrepareFlushAdditions, SyncAllOpenFiles, ResolveBlobDirectWriteIndex, RoundRobinBlobFilePartitionStrategy) | **ported.** Partition per blob from the strategy (`% partitions`, entity partition chosen once per PutEntity), rollover at blob_file_size and when the compression changes, records flushed to the OS one by one (kDoFlushEachRecord), footer + sync when sealed, generations per memtable. Reads of files the reading version does not know fall back to a footer-less reader whose visible size follows the writes (BlobFileCache footer-skip retry). Deviations: one writer at a time (the write group leader writes the blobs; upstream serializes on a manager mutex too); blob cache prepopulation is not implemented (file checksums of direct-write files: see "Atomic replace range, blob checksums and histograms, backup checksums, scans" below); failed transformed writes are not tracked with MarkBlobWriteAsGarbage: the flush computes the garbage of each registered file as the blobs its output does not reference, which also covers upstream's "flush-time filtering and overwrite elision" garbage (11.2 fix). |
| `Db/Blob/BlobWriteBatchTransformer.cs`, `DbImpl.Write.cs` (leader) | `db/blob/blob_write_batch_transformer.cc`, `DBImpl::MaybeTransformBatchForBlobDirectWrite`, `SyncBlobDirectWriteManagers` | **ported.** Done by the write group leader after PreprocessWrite (so the blobs belong to the memtable the batch goes to): Put values >= min_blob_size become PutBlobIndex records, PutEntity columns >= min_blob_size become blob-backed V2 columns, everything else (TimedPut, deletes, merges, PutBlobIndex, log data) is copied; batches with merge operands are not transformed (upstream rule); pre-serialized entities with blob references fail ("Blob direct write does not support pre-serialized wide entities with blob references"); a failing writer is excluded from the group; open blob files are synced before a sync WAL write. Deviation: transactional writes (TransactionWriteContext: 2PC prepare/commit, optimistic/pessimistic commits) are not transformed; their values are separated by the flush as without direct write. |
| `DbImpl.Write.cs` (SwitchMemtable), `DbImpl.Flush.cs`, `DbImpl.BlobDirectWrite.cs`, `DbImpl.cs` | `DBImpl::SwitchMemtable` (RotateCurrentGeneration), `FlushJob` (PrepareFlushAdditions + additions/garbage in the flush edit), `CommitFlushedGenerations`, `Protect/UnprotectSealedBlobFileNumbers`, `CancelAllBackgroundWork` (force_flush_for_blob_direct_write) | **ported.** Files stay pending outputs from creation until the memtable referencing them is disposed (then files no version references are deleted), so reads of old super versions keep working; the shutdown flush runs even with avoid_flush_during_shutdown. After a crash, the blob indexes recovered from the WAL are read from the blob files no flush registered (ResolveBlobDirectWriteIndex opens any file the version does not know), and footer-less blob files survive obsolete-file purges (ShouldKeepFooterlessBlobFile), like upstream; see "WAL recycling and the WAL matrix". |
| `ColumnFamilyData`, `DbImpl.Open.cs` (SanitizeCfOptions), `Options/ColumnFamilyOptions.cs`, `Options/BlobDirectWritePartitionStrategy.cs` | `ColumnFamilyData::ValidateOptions`, `SanitizeOptions`, `cf_options.cc` (enable_blob_direct_write, blob_direct_write_partitions, blob_direct_write_partition_strategy kDontSerialize, mutable blob_file_writable_file_max_buffer_size), `include/rocksdb/blob_file_partition_strategy.h` | **ported.** NotSupported (messages verbatim) with pipelined writes, allow_concurrent_memtable_write (default true, as upstream), unordered writes, two write queues, MemPurge and user-defined timestamps; without enable_blob_files the option is sanitized to false; 0 partitions = 1. The options are typed and persisted (native parses managed OPTIONS files with them). blob_file_writable_file_max_buffer_size also applies to the flush/compaction blob builders. |

Tests: `tests/RocksDb.Managed.Tests/Blob/BlobDirectWriteTests.cs` (ports of db_blob_direct_write_test.cc
DirectWriteDefaultRoundRobinSpreadsWriteBatchAcrossPartitionsBeforeAndAfterFlush, DirectWriteCustomPartitionStrategy*,
DirectWriteCloseFlushesWhenShutdownFlushIsDisabled, DirectWriteAutoFlushPreservesBlobGenerationOrder,
DirectWriteRejectsUnsupportedWriteModes / MemPurge, DirectWriteIteratorMixedValuesBeforeAndAfterFlush,
DirectWriteBlobFileRotationSinglePartition, DirectWriteBoundaryValues, DirectWriteWriteBatchNoQualifyingValues,
DirectWriteDeleteAndReput, DirectWriteSnapshotIsolation and db_wide_blob_direct_write_test.cc
DirectWriteWideEntityBeforeAndAfterFlush; plus flush garbage accounting with GC, sync writes with compression, async
reads and OPTIONS round trip) and `tests/RocksDb.Managed.CompatTests/Api/BlobDirectWriteCompatTests.cs` (native
direct-write DB with 3 partitions and an entity read and extended by managed with direct write, reread and compacted by
native; managed direct-write DB with flushes, compaction and sync writes read and extended by native; native
rocksdb_load_latest_options parses the managed OPTIONS file).

## Audit #3: remaining files

Audit #3 closes the coverage gaps of audits #1 and #2. Every managed source file is now listed in
[validation-coverage.md](validation-coverage.md) with its C++ source(s) and the audit that covered it. Files with no
C++ counterpart were design-reviewed instead. These include the I/O layer, pooling and the replication layer ported
from rocksdb-sharp. Base revision: `origin/claude/rocksdb-csharp-dotnet-port-w9bqfg` at 57698f8. Regression tests are
in `tests/RocksDb.Managed.Tests/Validation/Audit3RegressionTests.cs` unless noted.

### Fixed

| Area | C++ source | Finding |
|---|---|---|
| FIFO TTL compaction (`FifoCompactionPicker`, `FlushJob`, `CompactionJob`, `Compaction`, `TableCache`, `FileMetaData`) | `FIFOCompactionPicker::PickTTLCompaction` (`FileMetaData::TryGetNewestKeyTime`), `FlushJob::WriteLevel0Table` (`newest_key_time = current_time`), `CompactionJob::OpenCompactionOutputFile` (`MaxInputFileNewestKeyTime`) | **fixed (medium: data dropped early).** The picker expired a file by its oldest ancestor time. Upstream expires it by its newest key time. An intra-L0 compaction output (FIFO `allow_compaction`) carries the oldest input's ancestor time, so it was dropped as soon as its oldest input expired, together with keys younger than the TTL. Native-flushed files were also expired up to one memtable lifetime early. The port also wrote `rocksdb.newest.key.time` = 0 in every table. Flush now writes the flush time, compaction writes the maximum over its inputs, and the table cache records the property when it opens a file. DB open opens the L0 readers of FIFO column families with a TTL, as upstream pins every reader with `max_open_files = -1`. Tests: `FlushAndCompactionRecordNewestKeyTime`, `CompactionPickerTests.FifoTtlUsesNewestKeyTime`. |
| WAL recovery (`DbImpl.Open`, `DbImpl.ReadOnly`) | `DBImpl::InitializeLogReader` ("We intentionally make log::Reader do checksumming even if paranoid_checks==false") | **fixed (medium: corruption propagated).** The WAL reader verified checksums only with `paranoid_checks`. With `paranoid_checks = false` a corrupted record was replayed into the memtable. A flipped byte inside a value was returned by Get after reopen. Recovery now always verifies record checksums, in the primary and in read-only opens. Test: `WalRecoveryVerifiesChecksumsWithoutParanoidChecks`. |
| `compaction_options_fifo` / `compaction_options_universal` (`CompactionStyleOptions`, `ColumnFamilyOptions`, `DbImpl.Options`) | `options/cf_options.cc` (`fifo_compaction_options_type_info`, `universal_compaction_options_type_info`, both mutable) | **fixed (low/medium: missing behavior).** Neither struct was written to the OPTIONS file, and SetOptions rejected both as unrecognized. Typed settings were lost when options were loaded from an OPTIONS file. They are now struct options: typed members `max_table_files_size` and `allow_compaction`; `size_ratio`, `min_merge_width`, `max_merge_width`, `max_size_amplification_percent`, `compression_size_percent`, `stop_style` and `allow_trivial_move`. Other members are preserved verbatim. A single scalar sets `max_table_files_size`, as upstream. Both are mutable. Test: `CompactionStyleOptionsArePersistedAndMutable`. `OptionsFileTests` now expects the typed struct. |
| Blob GC option validation (`DbImpl.Open`, `DbImpl.Options`) | `ColumnFamilyData::ValidateOptions` | **fixed (low).** At open and CreateColumnFamily, an age cutoff or force threshold outside [0, 1] was accepted. SetOptions rejected it even with garbage collection disabled. Both now follow upstream: InvalidArgument only when `enable_blob_garbage_collection` is set. Test: `OpenValidatesBlobGarbageCollectionRanges`. |
| TTL database (`DbWithTtl.cs`) | `DBWithTTLImpl::IsStale` (`int64_t timestamp_value = DecodeFixed32(...)`) | **fixed (low, year 2038).** The 4-byte write-time suffix was decoded as a signed int32. Values written after January 2038 (suffix >= 2^31) counted as stale and compactions dropped them. The suffix is now zero-extended like upstream. `SanityCheckTimestamp` keeps upstream's signed comparison. Test: `TtlIsStaleZeroExtendsTheTimestampSuffix`. |

### Verified (line by line in this audit)

| Managed file | C++ source(s) | Result |
|---|---|---|
| `Db/Compaction/CompactionIterator.cs` | `compaction_iterator.cc` (NextFromInput, NextImpl, InvokeFilterIfNeeded, PrepareOutput, findEarliestVisibleSnapshot, `BottommostSeqnoCanBeZeroed`) | verified: rule (A), obsolete deletion drop with KeyNotExistsBeyondOutputLevel, bottommost delete skipping per snapshot stripe, SingleDelete (all five sub-cases, `enforce_single_del_contracts` Corruption, the "clear and output next key" optimization), TimedPut preferred-seqno swap with both range-tombstone checks, merge output and `MergeInProgress` reset, filter decisions (RemoveAndSkipUntil before the current key degrades to Keep; Remove/Purge/ChangeValue type changes), UDT `cmp_with_history_ts_low` gating and seqno+timestamp zeroing. Deviations (existing, harmless): no range-deletion sentinel keys, no snapshot checker (WritePrepared work stream), entities are not passed to compaction filters (upstream's default FilterV3 keeps them too), `ChangeWideColumnEntity` is NotSupported. |
| `Db/Compaction/CompactionJob.cs` (ShouldStopBefore, UpdateGrandparentBoundaryInfo), `Compaction.cs` (max output size) | `compaction_outputs.cc`, `compaction.cc` | verified, including the 2x max output size above the bottommost level. The cuts that were not ported (TTL, SST partitioner, round-robin split key, `target_file_size_is_upper_bound`) were added afterwards, see "Compaction features". |
| `Db/Compaction/FifoCompactionPicker.cs` | `compaction_picker_fifo.cc` | verified after the fix above (TTL, size, cost-based intra-L0, CompactRange). Deviation: a file whose newest key time and ancestor time are both unknown is kept, where upstream drops a file whose reader is not pinned. `max_data_files_size`, kv-ratio compaction and temperature change were added afterwards, see "Compaction features". |
| `Db/Compaction/UniversalCompactionPicker.cs` | `compaction_picker_universal.cc` | verified: sorted runs, size amplification (the newest runs up to one being compacted), size-ratio and sorted-run-count picking (min/max merge width, stop styles), output level choice, overlap refusal, trivial move. The deviations found then (compression_size_percent, periodic / delete-triggered compaction, incremental mode, max_read_amp, MightExcludeNewL0sToReduceWriteStop, marked files) were fixed afterwards, see "Compaction features". |
| `Cache/LruCache.cs` | `lru_cache.{h,cc}` | verified: Lookup/Release/Erase/InsertItem ref-count and usage transitions, MemoryLimit and evict-on-insert without handle, the three-pool LRU (LRU_Insert, MaintainPoolSize, LRU_Remove), table resize, capacity changes. The secondary cache hooks (eviction callback, standalone handles) were added later, see "Cache layers". The metadata charge now follows CalcuMetaCharge, see "Compaction features". |
| `Cache/HyperClockCache.cs` | `clock_cache.{h,cc}` (FixedHyperClockTable, BaseClockTable) | verified: meta word (30-bit acquire/release counters, hit bit, state bits renumbered consistently), optimistic Lookup, TryInsert with "already matches" boosting, displacement rollback, ClockUpdate countdown and ownership CAS, Evict (step 4, `kMaxCountdown << length_bits` bound), strict and non-strict charging with the occupancy limit (0.84), standalone entries, Release with erase-if-last-ref, Erase, EraseUnRefEntries, CalcHashBits. Deviations: Erase keeps probing after a match (no effect); a non-strict insert that only needs a free slot requests one freed entry instead of one probe step. The eviction effort cap and the CalcHashBits clamp were added afterwards, see "Compaction features". |
| `Db/TransactionLogIterator.cs` | `db/wal_iterator_impl.cc` (renamed from `transaction_log_impl.cc`) | verified. Existing managed extensions: it follows WAL rotation instead of returning TryAgain, and stays on the start batch instead of skipping it. The gap handling was corrected afterwards (this row first assumed 11.12 still re-seeks; it does not), see "Compaction features". |
| `Db/DbImpl.ReadOnly.cs` | `db_impl_readonly.cc`, `db_impl_secondary.cc` | verified after the checksum fix. The secondary uses a different but equivalent design: a full MANIFEST re-read, and memtables rebuilt when a log number advances, filtered by per-CF log number. Upstream skips batches below the oldest L0 file's largest seqno and seals memtables. Re-inserting an entry that is already in a table file is harmless, since key, seqno and value are identical. |
| `Db/ErrorHandler.cs` (severity classification) | `error_handler.cc` (ErrorSeverityMap, DefaultErrorSeverityMap, DefaultReasonMap) | verified entry by entry. |
| `Db/Blob/BlobIndex.cs`, `BlobLogFormat.cs` | `blob_index.h`, `blob_log_format.cc` | re-verified constants, field order, CRC coverage and error messages. |
| `Db/DbWithTtl.cs` | `utilities/ttl/db_ttl_impl.{h,cc}` | verified after the fix (kTSLength 4, kMinTimestamp, SanityCheckTimestamp, StripTS, filter re-appending the timestamp). TtlMergeOperator, Merge and column families: see "TTL merges, merge failure scope, FullMergeV3, transaction APIs". |
| `Options/*` defaults | `options.h`, `advanced_options.h`, `table.h`, `universal_compaction.h`, `transaction_db.h`, `optimistic_transaction_db.h`, `backup_engine.h` | verified: DB, CF, table, compression, read/write/flush/compact-range, FIFO/universal, transaction DB / transaction / optimistic, and backup engine defaults all match upstream. |
| `Env/*` | `env/io_posix.cc`, `env/fs_posix.cc`, `file/file_prefetch_buffer.cc` | design review: rename is rename(2) with overwrite (atomic). Sync is flush plus fdatasync; directory fsync on new files and renames is done by the DB layer. Preallocated or direct-I/O padded files are truncated to their logical size on close. The LOCK uses OFD locks that conflict with native fcntl locks. FilePrefetchBuffer is a lite port: one buffer, doubling readahead. `LocalRandomAccessFile.Prefetch` is PosixRandomAccessFile::Prefetch (readahead(2) on Linux, not supported with direct I/O); `IRandomAccessFile.Prefetch` defaults to not supported. `AsyncPrefetchBuffer` ports its async_io two-buffer mode (PrefetchAsync of the next chunk while the current one serves reads), used for compaction inputs (`CompactionJob.NoFillTableCache`, compaction_readahead_size, BlockPrefetcher) only when the file does not support Prefetch; deviation: the chunk boundaries follow the previous read's end and a block straddling two chunks is stitched through a reserved gap instead of upstream's overlap buffer. |
| `Env/FileSyncWorkers.cs`, `Env/LocalFileSystem.cs` (`LocalWritableFile.SyncAsync`, `LocalFileSystem.OffloadAsyncSync`) | `env/io_posix.cc` (PosixWritableFile::Sync / Fsync: fdatasync on the calling thread) | **managed-only design.** `SyncAsync` queues the fdatasync to dedicated sync threads (created on demand, at most min(16, cores); a worker polls the queue ~50 us before it blocks) and returns a pooled IValueTaskSource completed with asynchronous continuations, so an async synced write never blocks a thread-pool thread and user continuations never run on a sync thread. Semantics are the blocking call's: the request is queued after the data reached the OS (Flush/FlushAsync first when buffered), the task completes after fdatasync returned and carries its error; sync order is the caller's (each caller awaits). `Sync()` stays inline; `OffloadAsyncSync = false` restores the inline async path. Cost: two thread wake-ups per sync (docs/perf.md). Tests: `FileSystemTests.LocalSyncAsyncOnSyncThreads` (12 files synced concurrently, buffered and flushed tails, closed-file error, both modes), plus every WAL/MANIFEST sync of the unit/compat suites. |
| `src/RocksDb.Managed.Replication*` | rocksdb-sharp `Replication/`, `Switchover/`, `Cluster/` | design review only (no C++ counterpart): WAL tailing goes through `TransactionLogIterator` / `GetUpdatesSince` (audited) and the batches are applied with the regular write path. |

### Remaining deviations found by this audit (not fixed)

The compaction and cache deviations listed here originally (memtable first-insert time, the FIFO and universal picker
features, output cutting, the HyperClock eviction effort cap, TransactionLogIterator gaps) were fixed afterwards; see
"Compaction features (audit #3 remaining deviations)" below for what changed and what still differs.

- Several items are under active change by other work streams and were only reported, not changed:
  `CompactionIterator` snapshot checker (WritePrepared); entity blob columns (filtering, extraction, GC: upstream
  PrepareOutput now handles `kTypeWideColumnEntity` with blob columns).

## Compaction features (audit #3 remaining deviations)

Ports of the compaction features audit #3 left as deviations. The C++ reference is `main`; every function was also
diffed against the 11.12 sources the native package is built from (`compaction_picker_universal.cc`,
`compaction_picker_fifo.cc`, `wal_iterator_impl.cc` and `ComputeFilesMarkedForPeriodicCompaction` are identical up to
declaration style; `compaction_outputs.cc` only moved the partitioner prefix code into `PrepareNewOutputForFirstKey`).
Unit tests are ports from `compaction_picker_test.cc` in `tests/RocksDb.Managed.Tests/Db/CompactionPickerTests.cs` and
DB-level tests in `Db/CompactionFeatureTests.cs`; native comparisons are in
`tests/RocksDb.Managed.CompatTests/Compaction/CompactionPickerParityTests.cs` (lock step) and
`CompactionStyleCompatTests.cs`.

| Area | C++ source | Change | Verified against native |
|---|---|---|---|
| Universal picker | `compaction_picker_universal.cc` (whole file) | Rewritten as a port of UniversalCompactionBuilder: periodic compaction (PickPeriodicCompaction, full compaction from the oldest run, marked-file check), delete-triggered compaction of files marked for compaction (single level: from the marked file to the oldest run; multi level: PickFilesMarkedForCompaction + BuildCompactionToNextLevel), `max_read_amp` (-1, 0 = auto-tuned from max_run_size / size_ratio / write_buffer_size, N), MightExcludeNewL0sToReduceWriteStop, incremental size amplification (PickIncrementalForReduceSizeAmp, GetMaxOverlappingBytes, grandparents for cut alignment), `compression_size_percent` (outputs of newer runs are written uncompressed; GetCompressionFlush disables flush compression), trivial moves decided on user keys like IsInputFilesNonOverlapping. `incremental`, `max_read_amp` and `reduce_file_locking` are typed options now. | Lock-step parity (`LockStepUniversalMatchesNative`, `LockStepUniversalMaxReadAmpMatchesNative` with size_ratio 20, max_read_amp 0, allow_trivial_move): every LSM shape and every compaction identical to native 11.12 over 40 flushes (write-amp 3.201 vs 3.202, 4.408 vs 4.408). `NativeMarkedFilesAreCompactedLikeNative`: an L0 file marked by native's CompactOnDeletionCollector is compacted to the same level by both engines and `compaction-pending` clears. |
| Periodic compaction defaults | `SanitizeCfOptions` (`column_family.cc`), `ComputeFilesMarkedForPeriodicCompaction` | `periodic_compaction_seconds` defaults to 0xfffffffffffffffe and resolves like upstream (30 days for universal and for leveled with a compaction filter; universal takes min(ttl, periodic)); the OPTIONS file records the sanitized value as native does. **Fixed** the file age: upstream uses `file_creation_time` first, then `oldest_ancester_time`; the port used the reverse order (compacted files carry their oldest input's ancestor time, so they were marked again right after a periodic compaction). | unit tests; the OPTIONS value matches native's sanitized one. |
| FIFO picker | `compaction_picker_fifo.cc` (whole file), `ComputeCompactionScore` (FIFO), `ShouldChangeFileTemperature` | `max_data_files_size`: blob-aware score, size-based drop (proportional data per file) and TTL remaining-size estimate. `use_kv_ratio_compaction`: PickRatioBasedIntraL0Compaction (tiered boundaries from the capacity-derived target; SanitizeCfOptions keeps max_compaction_bytes 0 for it). `file_temperature_age_thresholds`: PickTemperatureChangeCompaction rewrites one file at a time with the target temperature, recorded in the MANIFEST; `age_for_warm`, `allow_trivial_copy_when_change_temperature` and `trivial_copy_buffer_size` are persisted (upstream ignores `age_for_warm`; the managed file system has one tier, so the copy options have no effect). Compaction outputs use Compaction::GetOutputTemperature (override, last_level_temperature, default_write_temperature) and flushes `default_write_temperature`. | `LockStepFifoMatchesNative` (size-based deletion plus cost-based intra-L0): identical shapes and compactions. `FifoTemperatureChangeIsVisibleToNative`: managed reads native's `default_write_temperature`, and native's GetLiveFilesStorageInfo reports the temperature a managed temperature-change compaction recorded. kv-ratio / blob-aware sizing: unit-test ports only (the C API cannot attach blob files to a FIFO DB in a way the harness compares). |
| Output cutting | `CompactionOutputs::ShouldStopBefore`, `FillFilesToCutForTtl`, `UpdateFilesToCutForTTLStates`, `PrepareNewOutputForFirstKey`, `Compaction::Compaction` (output_split_key_), `BlockBasedTableBuilder::EstimatedTailSize` | Complete ShouldStopBefore: TTL cuts at old output-level files (leveled kMinOverlappingRatio), SST partitioner (prefix fast path and ShouldPartition fallback; also for level-0 outputs, as upstream), max output size with the estimated tail under `target_file_size_is_upper_bound`, round-robin split at the output level's compact cursor. New public API: `SstPartitioner`, `SstPartitionerFactory`, `SstPartitionerFixedPrefixFactory` (`ColumnFamilyOptions.SstPartitionerFactory`, persisted as `{id=SstPartitionerFixedPrefixFactory;length=N;}`), `ColumnFamilyOptions.TargetFileSizeIsUpperBound`. IsTrivialMove consults CanDoTrivialMove. | unit tests (partitioner cuts and OPTIONS form, per-key partitioner, upper bound keeps outputs below the target, TTL cut candidates, split key); the leveled lock-step parity test is unchanged (none of these cuts fire in it). The C API has no partitioner setter, so the partitioner is not compared with native. |
| Memtable first-insert time | `MemTable::UpdateOldestKeyTime`, `FlushJob::WriteLevel0Table`, `BuildTable` (SetSeqnoTimeTableProperties) | The first insert stores the time with one compare-exchange on a long that is 0 (afterwards one relaxed load per insert). Flush writes it as `rocksdb.oldest.key.time`, uses min(now, it) as oldest_ancester_time and as `rocksdb.creation.time` (FIFO: the file creation time), as upstream. | unit test `FlushRecordsMemtableFirstInsertTime`; the dbbench comparison below shows no write-path change. |
| HyperClock | `BaseClockTable::IsEvictionEffortExceeded`, `FixedHyperClockTable::Evict` / `CalcHashBits` / constructor | `HyperClockCacheOptions.EvictionEffortCap` (default 30, sanitized to >= 1; a strict capacity limit means no cap), `EvictionEffortExceededCount`. CalcHashBits shrinks the table until its metadata fits the capacity. With full metadata charging the slot table (64 bytes per slot, sizeof(HandleImpl)) is charged once at creation and entries are charged their own charge, as upstream; the port charged a per-entry constant. | unit tests (`HyperClockEvictionEffortCapLetsInsertsExceedCapacityWhenAllPinned`, `HyperClockTableIsClampedForTinyCapacities`). |
| LRU metadata charge | `LRUHandle::CalcuMetaCharge` | `malloc_usable_size` of the handle: sizeof(LRUHandle) - 1 + 16-byte key = 87 bytes, served by glibc malloc with 88 usable bytes (the constant was 112). This is an approximation: jemalloc builds report 96 and builds without malloc_usable_size 87; the managed entry object's real size is not measured. | existing tests (usage arithmetic). |
| TransactionLogIterator | `WalIteratorImpl::UpdateCurrentWriteBatch`, `StopBeforeRecoveryGap` | A discontinuity in sequence numbers (writes with disableWAL, ingestion) now ends the run with NotFound "Gap in sequence numbers"; the iterator is spent. Audit #3 kept the older re-seek on the assumption that 11.12 differs from `main`, but the 11.12 sources and the native binary already have this behavior (and the recovery-gap tracker). The recovery-gap tracker itself is not ported: the port never resumes writes after a failed WAL write (the DB stays stopped until reopened), so no indeterminate sequence range can exist. | `WalIteratorStopsAtSequenceGapLikeNative`: same batch count and NotFound status as native. |
| `rocksdb.compaction-pending` | `InternalStats::HandleCompactionPending` | **Fixed**: reported the picker's NeedsCompaction only with auto compactions enabled; upstream reports it regardless of `disable_auto_compactions`. | `NativeMarkedFilesAreCompactedLikeNative` (native reports 1 for a marked file with auto compactions disabled). |

Still different from upstream after this pass:

- Standalone range tombstone files (FileIsStandAloneRangeTombstone, ShouldSkipMarkedFile) are treated like other
  marked files: the port does not keep per-file entry counts. They only come from atomic range replacement ingestion.
- Native SetOptions of `compaction_options_universal` / `compaction_options_fifo` is typed now; unknown future members are
  still preserved verbatim.

Read-triggered compaction, `reduce_file_locking`, `preclude_last_level_data_seconds` and the CompactRange partition
preselection, listed here before, are ported now: see the next section.

## Compaction triggers and tiering (read-triggered compaction, bottom-priority pool, per-key placement)

The last compaction features audit #3 listed as accepted-but-inert options. C++ reference: `main`; the native
comparisons run against the 11.12 package, which has all four features (the C API exports
`read_triggered_compaction_threshold`, `max_compaction_trigger_wakeup_seconds`, `reduce_file_locking`,
`preclude_last_level_data_seconds` and the fixed-prefix partitioner). Unit tests: `Db/CompactionPickerTests.cs`
(ReadTriggered* ports from `compaction_picker_test.cc`), `Db/CompactionFeatureTests.cs`, `Db/SeqnoToTimeMappingTests.cs`
(ports from `seqno_time_test.cc`); native comparisons: `tests/RocksDb.Managed.CompatTests/Compaction/CompactionTriggerCompatTests.cs`.

| Area | C++ source | Managed | Verified against native |
|---|---|---|---|
| Read sampling | `monitoring/file_read_sample.h`, `Version::Get` / `MultiGetFromSST` (`version_set_sync_and_async.h`), `LevelIterator::SampleRead`, `Version::AddIteratorsForLevel` (L0) | `Monitoring/FileReadSample.cs`; `FileMetaData.NumReadsSampled` / `NumCollapsibleEntryReadsSampled` (FileSampledStats, reset by trivial moves like upstream's re-added FileMetaData); `LiveFileMetadata.NumReadsSampled`. A Get or seek is sampled 1/1024 with a thread-local Lehmer generator (`Random::GetTLSInstance`), Next/Prev 1/65536 with a thread-local counter; a sampled lookup that ends NotFound / Merge / Deleted in a file counts a collapsible read, a sampled iterator position on a deletion / single deletion / merge operand likewise. Allocation-free; MultiGet draws per key and file (upstream once per key: same rate). | `ReadTriggeredCompactionMatchesNative` (random sampling on both sides, 20000 lookups of deleted keys). |
| Read-triggered picking | `VersionStorageInfo::ComputeFilesMarkedForReadTriggeredCompaction`, `LevelCompactionBuilder::SetupInitialFiles`, `UniversalCompactionBuilder::PickReadTriggeredCompaction`, `NeedsCompaction` of both pickers, `ColumnFamilyData::ValidateOptions` | `VersionStorageInfo.ReadTriggeredCompactionFiles` (hottest first, last non-empty level skipped except L0, FIFO never), leveled pick after forced blob GC (`kReadTriggered`, compact to next level), universal pick after delete-triggered (clean cut, intra-L0 for one level, BuildCompactionToNextLevel). `ColumnFamilyOptions.ReadTriggeredCompactionThreshold` is typed, validated (>= 0, finite) and mutable. | `ReadTriggeredCompactionMatchesNative`: same LSM shape after enabling auto compactions, with the threshold and with 0; each engine reads the other's OPTIONS value. |
| Periodic compaction trigger | `DBImpl::TriggerPeriodicCompaction`, `ComputeTriggerCompactionPeriod`, `GetMinTimeBasedCompactionInterval` | `DbOptions.MaxCompactionTriggerWakeupSeconds` (typed, persisted, mutable); a timer re-evaluates the scores of column families with ttl / periodic / FIFO temperature / read-triggered settings, so a DB that only serves reads picks up TTL, periodic and read-triggered compactions (before, scores were only recomputed when a version was installed). `bottommost_file_compaction_delay` shortens the period too (see the next section). | OPTIONS value both ways in `ReadTriggeredCompactionMatchesNative`. |
| Bottom-priority pool, `reduce_file_locking` | `DBImpl::BackgroundCompaction` (forwarding branch), `CreateIntendedCompactionForwardedToBottomPriorityPool`, `ResetBottomPriCompactionIntent`, `UniversalCompactionBuilder::MeetsOutputLevelRequirements` | `DbOptions.BottomPriorityBackgroundThreads` (managed-only, not persisted: the equivalent of `Env::SetBackgroundThreads(n, BOTTOM)`, per DB instead of per Env; default 0 like upstream). Automatic compactions to the non-zero max output level that are not trivial moves are queued for the bottom pool; with `reduce_file_locking` only the newest input run (the oldest L0 file or the input level) stays reserved and the bottom thread repicks with `require_max_output_level`. | unit tests (`BottomPriorityPoolReservesFilesPerReduceFileLocking`, `UniversalRequireMaxOutputLevelPicksOnlyLastLevelCompactions`). No native comparison: the native bottom pool belongs to the process-wide default Env, which other compat tests share, and its scheduling is timing dependent. |
| CompactRange first level | `DBImpl::CompactRangeInternal`, `Version::OverlapWithLevelIterator`, `OverlapWithIterator` | With both bounds the managed port now checks keys inside files (seek per file, range tombstones through `RangeDelAggregator.IsRangeOverlapped`), as upstream; it used only file metadata before, so it compacted files whose key range spanned the request without any key in it. With an SST partitioner that has a boundary inside the range (`CanDoTrivialMove(begin, end)` false), file-level overlap preselects the files straddling it. With user-defined timestamps the port keeps the file-level check. | `CompactRangePartitionStraddleMatchesNative` (no partitioner / key in range / boundary in range / no boundary in range). |
| Seqno-to-time mapping | `db/seqno_to_time_mapping.{h,cc}`, `DBImpl::{GetSeqnoToTimeSample, EnsureSeqnoToTimeMapping, PrepopulateSeqnoToTimeMapping, RegisterRecordSeqnoTimeWorker, RecordSeqnoToTimeMapping}`, `BuildTable` (TimedPut conversion, SetSeqnoTimeTableProperties) | `Db/SeqnoToTimeMapping.cs` (encoding, Append/merge, time span, capacity with the min-gap removal, PrePopulate, cutoffs), `Db/DbImpl.SeqnoTime.cs` (DB-wide mapping under the mutex, recording timer at min_preserve_seconds / 100, 100 pre-allocated seqnos on a new DB with the options). Flushes and compactions write `rocksdb.seqno.time.map`. **Fixed**: flush wrote TimedPut entries with their packed write time; it now converts them like BuildTable (preferred seqno from the mapping, else kTypeValue). Upstream copies the mapping into each super version; the port copies it under the mutex when a flush / compaction starts. | `PrecludeLastLevelPlacementMatchesNative`: both engines pre-allocate seqnos to 100, and each engine places the other's data using the mapping in its tables. |
| Per-key placement | `Compaction::{EvaluateProximalLevel, PopulateProximalLevelOutputRange, OverlapProximalLevelOutputRange, GetOutputTemperature, IsTrivialMove}`, `CompactionJob::PrepareTimes`, `ProcessKeyValueCompaction` / `SubcompactionState::AddToOutput`, `FinishCompactionOutputFile` (range tombstone split), `CompactionPicker::{RangeOverlapWithCompaction, FilesRangeOverlapWithCompaction}`, `ShouldSkipLastSortedRunForSizeAmpCompaction` | `CompactionJob` keeps one output group per level (CompactionOutputs); entries above proximal_after_seqno_ (max of the preclude cutoff, the earliest snapshot when lower, and keep_in_last_level_through_seqno) go to the proximal level, range tombstones are split at the same seqno, outputs carry the merged mapping; `preserve_seqno_after_` stops seqno zeroing inside the preserve window (`preserve_internal_time_seconds`). The pickers check overlap with running compactions' proximal output ranges; universal size amplification skips the last sorted run. | `PrecludeLastLevelPlacementMatchesNative` (leveled CompactRange: L5 with the option, L6 without, cross-engine), `UniversalPrecludeLockStepMatchesNative` (12 lock-step flushes, identical shapes). |

Not ported with the tiering features (CompactForTieringCollector was ported later): BlobDB outputs on the proximal level (one
blob builder per compaction, as upstream today), remote compaction inputs for the mapping, and the per-level proximal
output statistics of the compaction LOG / EVENT_LOG lines (the output file counts include both levels).

## Remaining gaps closed (ingestion, TTL iterator, WAL, statistics, backup, WBWI)

| Managed file(s) | C++ reference | Status |
|---|---|---|
| `Db/ExternalSstFileIngestionJob.cs`, `Db/DbImpl.Ingest.cs`, `Options/IngestExternalFileOptions.cs` | `db/external_sst_file_ingestion_job.cc` (Prepare, ComputeFilesOverlap, DivideInputFilesIntoBatches, Run, AssignLevelsForOneBatch, AssignLevelAndSeqnoForIngestedFile, CheckLevelForIngestedBehindFile, SanityCheckTableProperties, GetSeqnoBoundaryForFile), `DBImpl::IngestExternalFiles` | **ported.** Overlapping files in one call: files keep the argument order, a file overlapping the current batch starts a new batch, each batch is placed above the previous one (`must_assign_to_l0` once a batch went to L0, FIFO always L0), every file that needs a seqno gets its own (last_seqno + 1 per file, also for non-overlapping files with snapshots) and the DB's last sequence becomes max_assigned_seqno; levels between L0 and the base level are skipped; a range overlapping a running compaction's output counts as an overlap with the DB. Compat (`IngestionCompatTests.OverlappingFilesMatchNative`): identical levels and per-file seqnos to native 11.12 on the same files, contents identical, DBs cross-open. ingest_behind: requires cf_allow_ingest_behind or the deprecated DB-wide allow_ingest_behind (folded into the CF options used by compaction, `ColumnFamilyOptions.AllowIngestBehind`), last level, seqno 0, epoch kReservedEpochNumberForFileIngestedBehind, "doesn't fit at the last level" / "0 seqno at upper levels" errors, not with timestamps or overlapping files; compat with native (same placement, compaction keeps the last level reserved, cross-open + native compaction). allow_db_generated_files: version 0 without the external-file properties, cf id not checked, keys with any seqno and type, seqno bounds from key_smallest/largest_seqno or a scan, InvalidArgument when such a file overlaps the DB; compat: managed-flushed SSTs ingested by native and native-flushed SSTs ingested by managed keep their seqnos. Also ported: link_files, "External file column family id don't match", "File contain no entries", key_largest_seqno > 0 rejected, V1 files with allow_global_seqno/allow_blocking_flush rejected, unique id from db_id/session/orig file number, marked_for_compaction for single-range-deletion files, upstream's UDT rule that an overlap with the DB is InvalidArgument (the previous port assigned a seqno). write_global_seqno was removed upstream by #15287 (11.12); the port keeps it as the legacy option: the assigned seqno overwrites the fixed64 value of `rocksdb.external_sst_file.global_seqno` in place (no checksum update, file synced; skipped on file systems without random writes, `IFileSystem.WriteAt`). The table reader now verifies the properties block like ReadTablePropertiesHelper: on a checksum mismatch it retries with that value restored to the zero placeholder (`BlockBasedTableReader.VerifyPropertiesBlockChecksum`), so such files (also those written by native < 11.12) open; other corruption is still detected. Compat: native 11.12 reads and compacts DBs with rewritten files. File checksums and temperatures of ingested files were ported later ("Small gaps closed (2026-11-03)"), atomic_replace_range later still (see "Atomic replace range, blob checksums and histograms, backup checksums, scans"). Not ported: PreparedFileInfo, MergeForSameColumnFamily (multi-arg ingestion). |
| `Db/DbWithTtl.cs`, `Db/Iterators/Iterator.cs` | `utilities/ttl/db_ttl_impl.h` (TtlIterator), `DBWithTTLImpl::NewIterator` | **ported.** `TtlDatabase.NewIterator` strips the 4-byte write time from `Value` (and `Range` / `ScanAsync` / `Columns`); like upstream, expired entries stay visible until a compaction drops them and the TTL is not checked. A value shorter than the suffix throws Corruption (upstream asserts in debug). Compat: same scan as native DBWithTTL's iterator. |
| `Db/WriteBatch.cs`, `Db/DbImpl.Write.cs` | `WriteBatch::MarkWalTerminationPoint`, `WriteBatchInternal::Append(wal_only)`, `DBImpl::MergeBatch` | **ported.** The write group logs a single batch as is only without a termination point; otherwise the WAL parts are flattened (records after the point go to the memtables only and consume sequence numbers). `Clear` (and the public `SetContents`) drop the point. Compat: native recovery of a port DB sees only the logged part. Also: WriteBatch overloads taking a `ColumnFamily` (rep identical to native `*_cf` batches) and `WriteOptions.SyncWrites` (shared, read-only). |
| `Db/DbImpl.ColumnFamilies.cs`, `Db/DbImpl.cs` | `DBImpl::DropColumnFamily`, `~ColumnFamilyHandleImpl`, column_family_test ReadDroppedColumnFamily | **fixed (behavior).** Reads and iterators through a dropped column family's handle keep working (upstream contract); the port's handles live as long as the DB, so the CF's memtables / version are released and its files deleted at close (upstream: when the handle is destroyed). Writes to it still fail. |
| `Db/DbImpl.Write.cs` (PreprocessWrite, SwitchWalAsync, SwitchMemtableAsync), `Db/DbImpl.cs`, `Db/DbImpl.Open.cs`, `Db/DbImpl.Replication.cs` | `DBImpl::SwitchWAL`, `GetMaxTotalWalSize`, `wals_total_size_`, `DBImpl::SwitchMemtable` (WriteBuffer of the last log), `WriteToWAL` / `SyncWAL` (sync of every logs_ entry), `FlushMemTableToOutputFile` (SyncClosedWals) | **ported.** WAL bytes are accounted per alive WAL (recovered WALs by file size); with more than one CF, a write that finds the total above max_total_wal_size (0: 4 x the sum of write_buffer_size x max_write_buffer_number, kept up to date on CF add/drop/SetOptions) switches the memtables of the CFs whose data is in the oldest alive WAL (once per WAL, kWalFull flushes). Lazy WAL sync: with a single CF and no 2PC the closed WAL is only written to the OS at the switch and synced by the next sync write / SyncWAL / FlushWAL(sync) (oldest first), WALs whose data was flushed are closed unsynced, like upstream; with several CFs or 2PC the closed WAL is synced at the switch (upstream syncs closed WALs before every flush; the port does it earlier, at least as durable). Deviations: no 2PC prep-log check in SwitchWAL, no atomic_flush selection. |
| `Monitoring/FileReadStatistics.cs`, `Db/TableCache.cs`, `Db/DbImpl.Read.cs`, `Db/GetContext.cs`, `Monitoring/InternalStats.cs`, `Db/DbImpl.Properties.cs` | `Version::Get` (GET_HIT_L0/L1/L2_AND_UP), `RandomAccessFileReader::Read` (SST_READ_MICROS + GetFileReadHistograms), `InternalStats::DumpCFStatsNoFileHistogram` (cf_stats_snapshot_, "Int" row, is_periodic), `DumpDBStats` (db_stats_snapshot_), `DBImpl::KeyMayExist` (kBlockCacheTier) | **ported.** GET_HIT tickers for sync and async Get (MultiGet since the 2026-11-03 pass). With statistics, table files are read through a timing decorator recording SST_READ_MICROS and FILE_READ_GET / MULTIGET / DB_ITERATOR / COMPACTION_MICROS by the thread's activity (set around sync Get, MultiGet, iterator positioning and compaction jobs; async continuations record SST_READ_MICROS only, like kUnknown); no wrapper without statistics. rocksdb.cfstats / rocksdb.stats / the periodic dump start a new interval, cfstats-no-file-histogram does not; dbstats always does; interval lines and the "Int" row follow upstream. KeyMayExist does no file I/O: a table that is not open or a filter that is neither pinned nor cached answers "may exist" (TableReadFlags.BlockCacheTier, TableCache.TryGetOpenReader); flushed tables are opened right after the flush (BuildTable verification). Per-level file-read latency histograms and FILE_READ_FLUSH/DB_OPEN were added in the 2026-11-03 pass. Deviation: values in cached data blocks are not returned by KeyMayExist. |
| `Utilities/Backup/BackupEngine.cs`, `BackupEngineReadOnly.cs`, `BackupEngineOptions.cs`, `BackupMeta.cs` | `BackupEngineImpl::CreateNewBackupWithMetadata` (excludable_items, exclude_files_callback, copy_engine_), `RestoreDBFromBackup` (alternate_dirs, restore_file_infos), max_background_operations | **ported.** `CreateBackupOptions.ExcludeFilesCallback` (requires schema_version >= 2, exceptions -> Aborted) sees the shared_checksum files that would be copied; excluded ones are listed in the meta file as `<file> ni::excluded true` and not copied; `RestoreOptions.AlternateDirs` supplies them (InvalidArgument "Excluded file ... not found" otherwise); `BackupInfo.ExcludedFiles`. Copies of a backup and of a restore run on max_background_operations workers (decisions stay sequential, results recorded in dispatch order). Compat: native lists and verifies backups with excluded files, parallel backups restore natively. Deviation: kKeepLatestDbSessionIdFiles does not accept an excluded file missing from every alternate dir when the DB already has it. |
| `Utilities/WriteBatchWithIndex/WriteBatchWithIndex.cs`, `MultiGetBatch.cs` | `WriteBatchWithIndex::MultiGetFromBatchAndDB` | **ported.** Keys settled by the batch (put, delete, merges over a put/delete) are answered from it; the others (absent, merge in progress) are read with one DB MultiGet (one consistent view) and the batch operands merged on top; per-key status / value / error. Compat: same results as native GetFromBatchAndDB for every key of a random workload. |

## Parallel compression and per key-value protection

| Managed file(s) | C++ source | Status |
|---|---|---|
| `Table/BlockBasedTableBuilder.Parallel.cs`, `BlockBasedTableBuilder.cs` (CompressBlock, WriteMaybeCompressedBlock with a precomputed checksum), `IndexBuilder.cs` (PrepareIndexEntry / FinishIndexEntry, PreparedIndexEntry) | `table/block_based/block_based_table_builder.cc` (ParallelCompressionRep, EmitBlockForParallel, BGWorker, MaybeStartParallelCompression, StopParallelCompression, EstimatedFileSize), `index_builder.{h,cc}` (PrepareIndexEntry / FinishIndexEntry of the shortened, partitioned and hash index builders) | **ported (design deviation, same output).** `CompressionOptions.ParallelThreads` &gt; 1 with compression enabled and without coupled partitioned filters (Rep::Rep's sanitization) emits finished data blocks into a ring of 4/8/16/32 slots (ComputeRingBufferNbits); thread-pool work items (at most min(parallel_threads, ring - 1), no dedicated threads per file) compress them and checksum the compressed payload; the emit thread writes completed blocks in order (trailer with the context modifier added, padding, data size properties, FinishIndexEntry) and compresses a still pending head block itself when it needs a slot, so it never waits for unstarted work. Upstream's lock-free state machine and dedicated writer thread are replaced by per-slot CAS states; writing stays on the emit thread because output is staged in memory anyway. Output is byte-identical to the serial path (unit test over binary search / first key / partitioned (+ decoupled partitioned filters) / hash indexes, LZ4/LZ4HC/ZSTD/Snappy/zlib, raw and trained dictionaries, format_version 2..8, super block alignment, XXH3/xxHash/crc32c, range deletions; parallel_threads 2, 4, 9). Deviation: upstream's PartitionedIndexBuilder::FinishIndexEntry may cut a partition before the last entry (AddIndexEntry does not), so upstream parallel and serial outputs can differ; the port replays AddIndexEntry's rules so they never do. Compaction cuts output files on `EstimatedFileSize` (FileSize plus the in-flight uncompressed blocks, like CompactionOutputs::UpdateFileSize). The table property collectors see the written file size, which lags behind with parallel compression (as upstream). |
| `Db/KvChecksum.cs` | `db/kv_checksum.h` (ProtectionInfo, ProtectionInfoKVO / KVOC / KVOS / KV) | **ported.** Same seeds (kSeedK/V/O/S/C) and hash (NPHash64 = Hash64, the XXH3 preview); the value is never persisted. The C++ wrapper types are not separate C# types (callers track the covered fields). |
| `Db/WriteBatch.Protection.cs`, `Db/WriteBatch.cs` (record hook, save points, Append, UpdateTimestamps), `Db/DbImpl.Protection.cs`, `Db/DbImpl.Write.cs` (MemTableInserter, WAL write) | `db/write_batch.cc` (WriteBatch::ProtectionInfo, ProtectionInfoUpdater, VerifyChecksum, Append, TimestampUpdater), `db/db_impl/db_impl_write.cc` (Write / WriteImpl / WriteToWAL) | **ported.** `new WriteBatch(reserved, maxBytes, protectionBytesPerKey: 8)` protects each record as it is added (computed from the record just written, i.e. the ReadRecordFromWriteBatch view VerifyChecksum uses, which equals upstream's per-op computation); `WriteOptions.ProtectionBytesPerKey` 8 computes it in DB::Write (UpdateProtectionInfo), other non-zero values fail with InvalidArgument "`WriteOptions::protection_bytes_per_key` must be zero or eight". The WAL write verifies the logged batch (VerifyChecksum: Corruption "ProtectionInfo mismatch", nothing written, background error); the memtable insert hands each entry's KVOC -&gt; KVOS (StripC, ProtectS with the entry's sequence; UpdateO for DeletionWithTimestamp) to MemTable.Add, which verifies the encoded entry (VerifyEncodedEntry, upstream messages). Deviations: entries applied through in-place updates (inplace_update_support) do not carry the batch protection into the memtable (the memtable computes its own checksum). Parallel memtable inserts (concurrent_memtable_writes: each writer inserts its own batch through MemTable.AddConcurrently) carry and verify the protection exactly like the serial path (test ParallelMemtableInsertsWithProtection / ParallelMemtableInsertDetectsCorruptedEntry). |
| `Db/MemTable.cs` (entry checksum, Get, MemTableIterator, Update / UpdateCallback), `Db/MemTableSupport.cs` (option + validation) | `db/memtable.cc` (UpdateEntryChecksum, VerifyEncodedEntry, VerifyEntryChecksum, SaveValue, MemTableIterator::VerifyEntryChecksum), `db/column_family.cc` (ValidateOptions) | **ported.** memtable_protection_bytes_per_key (0, 1, 2, 4, 8; else NotSupported "Memtable per key-value checksum protection only supports 0, 1, 2, 4 or 8 bytes per key.") appends the checksum to every entry; point lookups and every memtable iterator position (so DB iterators and flush) verify it: Corruption "Corrupted memtable entry, per key-value checksum verification failed." (iterators throw instead of returning an invalid iterator with a status; a failed flush sets the background error). In-place updates re-encode the checksum. |
| `Table/BlockKvProtection.cs`, `Table/Block.cs`, `Table/BlockIter.cs` (VerifyKvChecksum), `Table/BlockBasedTableReader.cs` (Protect), `Db/TableFactory.cs` | `table/block_based/block.{h,cc}` (Initialize{Data,Index,MetaIndex}BlockProtectionInfo, GenerateKVChecksum, BlockIter::UpdateKey, PerKVChecksumCorruptionError) | **ported (lazy).** block_protection_bytes_per_key (0, 1, 2, 4, 8) protects data, index, metaindex and range deletion blocks loaded by the reader (not filter blocks); every positioning of a block iterator verifies ProtectKV(key, value): Corruption "Corrupted block entry: per key-value checksum verification failed. Offset: N. Entry index: M.". Deviations: the checksums are computed when the block is first verified (upstream: when it is loaded), from the keys as the iterator exposes them (global seqno / padded timestamp applied; upstream uses the raw key), and are found by entry offset (binary search) instead of a tracked entry index, keeping the parse loops untouched. |
| Options | `options/cf_options.cc`, `include/rocksdb/{options,advanced_options}.h` | memtable_protection_bytes_per_key / block_protection_bytes_per_key / compression_opts parallel_threads round-trip through OPTIONS with native (compat tests). Cost when disabled: one predictable branch per record / memtable entry / iterator step on a per-instance field (the options are per column family, so a static readonly gate is not possible). |

Tests: `Table/ParallelCompressionTests` (byte-identical SSTs, abandon with blocks in flight, EstimatedFileSize), `Db/KvProtectionTests` (ports of DbKvChecksumTest NoCorruptionCase / WriteToWALCorrupted / MemTableAddCorrupted[WithColumnFamily] for Put, Delete, SingleDelete, DeleteRange, Merge, PutEntity, TimedPut; DbMemtableKVChecksumTest Get / Iterator / Flush with corruption for 2/4/8 bytes; block entry corruption for 1/2/4/8 bytes; option validation; protected round trip incl. in-place updates), compat `ParallelCompressionCompatTests` and `KvProtectionCompatTests` (native reads parallel-compressed and protected managed DBs, options parsed both ways).

## Compaction completeness (compensated sizes, bottommost files, cursors, CompactFiles, subcompactions, stalls)

The compaction items of the 2026-11-02 triage. C++ reference: `main`, diffed against the 11.12 behaviour of the native
package where the compat tests compare. Unit tests: `tests/RocksDb.Managed.Tests/Db/CompactionPickerTests.cs`
(bottommost marking, compensated sizes, cursors, `WriteStallTests`), `Db/DbCompactionTests.cs` (`DbCompactFilesTests`,
`DbSubcompactionTests`); native comparisons: `CompatTests/Compaction/CompactionPickerParityTests.cs` (lock step) and
`CompactionApiCompatTests.cs`.

| Area | C++ source | Managed | Verified against native |
|---|---|---|---|
| Compensated file size | `Version::UpdateAccumulatedStats` / `MaybeInitializeFileMetaData` (kMaxInitCount = 20, unlimited with max_open_files = -1, the fallback for all-deletion samples), `VersionStorageInfo::UpdateAccumulatedStats`, `GetAverageValueSize`, `ComputeCompensatedSizes` (kDeletionWeightOnCompaction) | `Compaction/VersionStorageInfo.Inherited.cs`. `FileMetaData` keeps num_entries / num_deletions / num_range_deletions / raw sizes, init_stats_from_file and compensated_file_size (in memory). The stats of new files are loaded before the version is published (in LogAndApply under the MANIFEST lock, outside the DB mutex; at open unless skip_stats_update_on_db_open); flush and compaction outputs take them from their table builder instead of reading the properties back (same values). Accumulated stats are inherited by every new version; the compensated size is computed once, when a file first appears, and used by the level scores, kByCompensatedSize / kMinOverlappingRatio ordering, size-based intra-L0 and universal sorted runs. Trivially moved files are re-initialized like upstream's re-added FileMetaData. | `LockStepDeletionHeavyMatchesNative` (70% point deletes, kByCompensatedSize and kMinOverlappingRatio): identical shapes and compactions over 50 flushes; without the boost the shapes diverge at step 23 (checked by disabling it). |
| Bottommost files marked for compaction | `GenerateBottommostFiles`, `UpdateOldestSnapshot`, `ComputeBottommostFilesMarkedForCompaction` (`BottommostSeqnoCanBeZeroed`: preserve-time window, UDT full_history_ts_low, `bottommost_file_compaction_delay`), `DBImpl::ReleaseSnapshot` (bottommost_files_mark_threshold_), `InstallSuperVersionAndScheduleWork` (threshold), `MaybeUpdatePreserveTimeMinSeqno`, `LevelCompactionBuilder` (kBottommostFiles, CompactToNextLevel::kNo), `GetMinTimeBasedCompactionInterval` | Oldest snapshot and preserve-time seqno are inherited per version; releasing a snapshot past the DB-wide threshold re-marks the current versions and schedules the column families with marks (11.12 ReleaseSnapshot behaviour; main's lazier reconciliation gives the same marks). New option `ColumnFamilyOptions.BottommostFileCompactionDelay` (persisted, mutable). **Managed safeguard**: with a snapshot checker (WritePrepared / WriteUnprepared) the oldest snapshot used for marking is capped at SmallestUnCommittedSeq (DisableGC checker: no marking), because prepared-but-uncommitted entries cannot be zeroed and the file would be rewritten forever (found by `PreparedSectionWalSurvivesFlushesAndSwitches`). | `BottommostFilesCompactionAfterSnapshotReleaseMatchesNative` (no delay: both drop the deleted data after the release, same files; 3600 s delay: neither compacts), `BottommostFileCompactionDelayOptionRoundTrips` (OPTIONS both ways). |
| Round-robin compact cursors | `VersionStorageInfo::compact_cursor_` / `GetNextCompactCursor`, `CompactionJob::InstallCompactionResults` (AddCompactCursor for kLevelMaxLevelSize / kRoundRobinTtl from L1+), `VersionBuilder::ApplyCompactCursors`, `WriteCurrentStateToManifest` (SetCompactCursors), `Compaction::Compaction` (output split key from the input version) | Cursors moved from the picker into `VersionStorageInfo` (inherited, applied from the edit, levels >= num_levels dropped); the compaction's edit carries the next cursor; so does a trivially moved kLevelMaxLevelSize compaction (`DBImpl::BackgroundCompaction` trivial-move branch; corrected 2026-11-06, the earlier claim that trivial moves don't was wrong); new MANIFESTs write them and recovery loads them. The cursor no longer advances at pick time, so a second round-robin compaction of a level waits like upstream. | `LockStepRoundRobinMatchesNative` (50 flushes identical); `RoundRobinTrivialMovesAdvanceCursorLikeNative` (ascending keys, mostly trivial moves: shapes, moves and persisted cursors identical); `RoundRobinCursorsResumeAcrossEngines`: the first half written by one engine, copies continued by both: identical shapes and compactions, and the cursors both engines then write are byte-identical. |
| CompactFiles | `DBImpl::CompactFiles` / `CompactFilesImpl`, `CompactionPicker::SanitizeAndConvertCompactionInputFiles`, `SanitizeCompactionInputFilesForAllLevels`, `GetCompactionInputsFromFileNumbers`, `PickCompactionForCompactFiles`, `CompactionOptions` | `Compaction/CompactionPicker.CompactFiles.cs`; `ColumnFamily` / `RocksDatabase` `CompactFiles[Async]` by file name (`/000012.sst`, path or bare name) or number, with `CompactFilesOptions` (output_file_size_limit, compression, max_subcompactions, output temperature, allow_trivial_move, output path id). Runs on the caller's thread (sync) or a long-running thread (async); returns the output file paths. | `CompactFilesMatchesNative`: same added files (older L0 files, overlapping files down to the output level), same LSM after L0 -> L1, L0 -> L2 and a trivial move, same InvalidArgument errors (unknown file, upward compaction, level beyond the last), identical contents, managed outputs read by native. EnoughRoomForCompaction and the CompactionJobInfo output were added in the 2026-11-03 pass. Not ported: cancellation flag. |
| Subcompactions | `Compaction::ShouldFormSubcompactions`, `CompactionJob::GenSubcompactionBoundaries` (+ Acquire/Shrink/ReleaseSubcompactionResources), `BlockBasedTable::ApproximateKeyAnchors`, `ClippingIterator`, `SubcompactionState`, `CompactionOutputs::AddRangeDels` (comp_start / comp_end bounds), `SetOutputSlitKey`, `AggregateCompactionStats` | `CompactionJob` builds one sub-job per range (first on the calling thread, the rest on long-running threads), each with its own outputs, compaction filter, merge helper, blob builder and stats; results merged in key order (blob garbage per file summed). Round-robin leveled compactions may use more subcompactions than max_subcompactions by reserving free compaction slots. NUM_SUBCOMPACTIONS_SCHEDULED is recorded. Column families with user-defined timestamps form subcompactions since the 2026-11-03 pass. | `SubcompactionsMatchNative` (max_subcompactions 4, puts / deletes / a range tombstone across boundaries): identical contents, managed outputs read by native. File boundaries are not required to match: native deduplicates anchors with equal (shortened separator) keys after an unstable std::sort, so which anchor size it keeps is unspecified; in the test both write one L6 run (19 vs 21 files). Bench (`compact` of 1M x 100 B with 16 MiB memtables, `--max_subcompactions 4`, loaded VM): managed 1.57 s -> 0.51 s, c-native 1.62 s -> 0.96 s. |
| Write controller | `ColumnFamilyData::RecalculateWriteStallConditions`, `SetupDelay`, `GetPendingCompactionBytesForCompactionSpeedup`, `GetMarkedFileCountForCompactionSpeedup`, `WriteController::set_delayed_write_rate`, `DBImpl::DelayWrite` | **Fixed**: leaving a delay raises the delayed rate by kDelayRecoverSlowdownRatio (1.4) instead of resetting it at the next delay; compaction pressure also for a soft limit of 0, for debt above min(max(bottommost / 8, 2 x level base), soft / 4) (was soft / 4) and for >= 2 marked files, without the disable_auto_compactions gate; DelayWrite sleeps in ~1 ms steps and ends early when the delay condition clears. **Fixed (2026-11-03)**: compactions, RefitLevel and flushes install the super version (and so recalculate the stall) in the DB-mutex section that installs the version (`VersionSet.LogAndApplyAsync` `installedUnderMutex`; upstream's LogAndApply returns with the mutex held), so no thread sees the new version with the old stall (a manual compaction could return with L0 empty while writes were still delayed); the stall is recalculated only when the version or the memtables changed (`ColumnFamilyData::InstallSuperVersion`; the extra recalculations at open, after every compaction and after bottom-priority jobs each cut the delayed rate by 0.8); a continued delay acquires its new token before releasing the old one, so the controller keeps its credit and refill time. Remaining: the delay is computed from the current write group's size (upstream: the previous group's); SetDBOptions / SetOptions recalculate the stall at once (upstream: at the next version or memtable change). | `WriteStallSingleColumnFamily` port, `ContinuedDelayKeepsWriteControllerDebt`, `CompactionInstallsVersionAndWriteStallTogether`, `WriteSlowdownDelaysWrites`. L0 pile-up under the free-running compaction-heavy config (`docs/perf.md`): with warm code the peak L0 count is 7 / 7 / 9 / 8 / 7 (managed) vs 6 / 7 / 8 / 7 / 7 (native); neither engine reaches a stall trigger, so the write controller is not involved; cold runs reach 10 (JIT). |

## Findings in out-of-scope files (for the coordinator)

1. `Db/ColumnFamilyData.cs` passes `ColumnFamilyOptions.ArenaBlockSize` straight into `MemTableOptions`. With the new
   default of 0, the derivation happens in `MemTableOptions.GetEffectiveArenaBlockSize`, so no change is required.
   The todo item "small WriteBufferSize with default ArenaBlockSize trips Debug.Assert" can be closed.
2. `Db/DbImpl.Read.cs` `GetFromFile`: the file's range tombstones are applied without truncating them to the file
   boundaries. This matches upstream TableCache::Get, so no change; it is noted for when range-tombstone truncation
   in iterators is revisited.
3. Callers of `DbFormat.TryParseInternalKey` (ExternalSstFileIngestionJob, TableCache range-del loading) now reject
   WAL-only value types as corruption, as upstream does. No call sites needed changes.

## Small gaps closed (2026-11-03)

The small items of the 2026-11-02 "Remaining gaps" triage. C++ reference: `main` (11.14); native comparisons against
the 11.12 package.

| Managed file(s) | C++ source | Status | Tests |
|---|---|---|---|
| `Table/BlockIter.cs` (InterpolationSeekRestartPointIndex, UseInterpolationSearch), `Table/BlockBasedTableReader.cs` (InitIndexIter), `Options/BlockBasedTableOptions.cs`, `Options/OptionEnums.cs` (IndexBlockSearchType) | `table/block_based/block.cc` (InterpolationSeekRestartPointIndex, FindRestartPointForSeek, Block::NewIndexIterator's kAuto resolution), `block_util.h` (ReadBe64FromKey), `binary_search_index_reader.cc`, `partitioned_index_reader.cc`, `hash_index_reader.cc`, `block_based_table_factory.cc` (index_block_search_type, ValidateOptions) | **ported.** index_block_search_type (kBinary / kInterpolation / kAuto, OPTIONS-compatible); kAuto uses interpolation search only on blocks with the is_uniform footer bit and the bytewise comparator; kInterpolation with another comparator is InvalidArgument at open. Like upstream, partitioned-index top levels and hash indexes stay binary and stripped common-prefix blocks (format_version 8) use binary search. Deviation: blocks whose restart keys need rewriting before comparison (global seqno, stripped timestamps) also stay binary (same result, other probe sequence). | `TableFeatureTests.IndexSearchTypesMatchBinarySearch` (5 key shapes x 3 index types x fv 5/8, every seek and Get equal to binary), compat `FormatFeatureCompatTests` cases with kAuto / kInterpolation (native reads the managed files with the same search types). |
| `Table/TablePropertiesCollector.cs` (CompactForTieringCollectorFactory), `Db/Compaction/CompactionJob.cs` | `utilities/table_properties_collectors/compact_for_tiering_collector.cc`, `CompactionJob::OpenCompactionOutputFile` (last_level_inclusive_max_seqno_threshold = proximal_after_seqno_) | **ported.** Collector disabled for ratio <= 0, last-level files and without tiering; TimedPut entries use their packed preferred seqno; `rocksdb.eligible.last.level.entries`; data age stats not collected (upstream TODO). | `CompactForTieringCollectorPort` (port of compact_for_tiering_collector_test.cc), `LastLevelSeqnoThresholdReachesCollectors`. No C API in the package for a native comparison. |
| `Env/GenericRateLimiter.cs`, `Env/EnvFileOptions.cs` (IRateLimiter op types), `Table/BlockBasedTableReader.cs` (ChargeRateLimiter), `Table/BlockCacheStatistics.cs` (TableReadFlags priority bits), `Db/DbImpl.Compaction.cs` (CompactionRateLimiterPriority), `Db/DbImpl.Read.cs`, `DbImpl.MultiGet.cs`, `Iterators/LevelIterator.cs`, `DbIteratorFactory.cs` | `util/rate_limiter.cc` (IsRateLimited, RequestImpl statistics), `RandomAccessFileReader::ChargeRateLimiterForRead`, `CompactionJob::GetRateLimiterPriority`, `ReadOptions::rate_limiter_priority` | **ported.** Mode honoured for reads; compaction input block reads charged at IO_LOW (IO_USER while writes are delayed/stopped), user Get / MultiGet / iterator block reads at `ReadOptions.RateLimiterPriority` (default IO_TOTAL: not charged). RATE_LIMITER_REQUESTS / BYTES / DELAYED_REQUESTS / TOTAL_WAIT_MICROS (read/write), NUMBER_RATE_LIMITER_DRAINS and the wait histograms are recorded for callers passing statistics: writes (WritableFileWriter) pass the DB's; read charges pass none, like upstream. The charge is the block size + trailer per block read (prefetch reads charged per block consumed). User reads now also honour `ReadOptions.FillCache` for table blocks. | `RateLimiterTests` (`OpTypesAreChargedPerMode`, `StatisticsAreRecorded`, `ReadsAreCharged`, write tickers in `FlushAndCompactionWritesAreCharged`). |
| `Db/DbImpl.Options.cs`, `Db/ColumnFamilyData.cs` (OnOptionsChanged), `Db/TableCache.cs` (ReaderOptions) | `options/cf_options.cc` (TableFactoryParseFn, CloneTableFactoryForOptionsUpdate), `block_based_table_factory.cc` (block_cache via Cache::CreateFromString) | **ported.** Every block-based table option is changeable through SetOptions; `block_cache` takes a capacity (new LRU cache) or the typed object. New table readers use the new reader options; readers already in the table cache keep theirs (as upstream's readers keep the factory clone they were opened with). | `SetOptionsTests.ReaderTableOptionsApplyToNewlyOpenedTables`, compat `SetOptionsCompatTests.ReaderTableOptionsLikeNative` (native accepts the same keys and persists the same values). |
| `Db/DbImpl.Open.cs` (LoadTableHandlers), `Db/TableCache.cs` (size and unique-id checks) | `VersionEditHandler::LoadTables` / `CheckIterationResult`, `VersionBuilder::LoadTableHandlers` (kInitialLoadLimit), `ReadFooterFromFileInternal` (size check), `BlockBasedTable::Open` (expected_unique_id) | **ported.** Open loads every table (max_open_files = -1) or min(16, capacity / 4) before anything is written; table opens check the MANIFEST size ("Sst file size mismatch ...") and, with verify_sst_unique_id_in_manifest, the unique id ("Mismatch in unique ID on table file ..."). PathNotFound becomes Corruption ("Corruption: IO error: ..."), Corruption messages name the MANIFEST; ignored without paranoid_checks. | `DbOpenErrorTests` (missing / truncated table, paranoid_checks off, bounded table cache, unique id), compat `BestEffortsRecoveryCompatTests` (same status code as native for every damage case, directory unchanged by the failed open). |
| `Db/FileChecksum.cs`, `Db/FlushJob.cs`, `Db/Compaction/CompactionJob.cs`, `Db/Blob/BlobFileBuilder.cs`, `Db/ExternalSstFileIngestionJob.cs` (GenerateAndVerifyChecksums, temperatures), `Db/DbImpl.Ingest.cs` (VerifyFileChecksums), `Options/IngestExternalFileOptions.cs` (IngestExternalFileArg, VerifyFileChecksum), `Options/DbOptions.cs` | `include/rocksdb/file_checksum.h`, `util/file_checksum_helper.h` (FileChecksumGenCrc32c), `GenerateOneFileChecksum`, `ExternalSstFileIngestionJob::Prepare` (checksums, CopyFile destination temperature), `DBImpl::VerifyChecksumInternal(use_file_checksum)` / `VerifyFullFileChecksum`, legacy write_global_seqno recalculation | **ported.** file_checksum_gen_factory (persisted by name; FileChecksumGenCrc32cFactory built in): flush, compaction and blob outputs record the checksum computed while writing; ingestion generates / verifies / trusts provided checksums per verify_file_checksum with upstream's messages; ingested copies get last_level_temperature (ingest_behind / fail_if_not_bottommost_level) or default_write_temperature, linked files keep the `FileTemperature` hint. `VerifyFileChecksums` covers tables and blob files. atomic_replace_range, checksums of blob direct write files and the backup engine's use of the factory were ported later (see "Atomic replace range, blob checksums and histograms, backup checksums, scans"). | `IngestionFeatureTests` (`IngestedFileChecksums`, `FlushAndCompactionOutputsHaveChecksums`, `IngestedFileTemperatures`), compat `IngestionCompatTests.FileChecksumsMatchNative` (identical checksums and OPTIONS value, each side verifies the other's DB and detects a modified file). |
| `Db/DbImpl.MultiGet.cs`, `Db/DbImpl.Flush.cs`, `Db/DbImpl.Open.cs`, `Monitoring/InternalStats.cs` (file_read_latency_, DumpFileHistogram), `Monitoring/FileReadStatistics.cs`, `Db/VersionSet.cs`, `Db/FileMetaData.cs` (LevelHint) | `Version::MultiGetFromSST` (GET_HIT_*), `BuildTable` (kFlush verification read), `VersionSet::Recover` (kDBOpen), `InternalStats::DumpCFFileHistogram`, `TableCache::FindTable` (file_read_hist) | **ported.** GET_HIT_L0/L1/L2_AND_UP for MultiGet; FILE_READ_FLUSH_MICROS, FILE_READ_DB_OPEN_MICROS and FILE_READ_VERIFY_FILE_CHECKSUMS_MICROS; per-level read latency histograms in rocksdb.cfstats / rocksdb.stats / rocksdb.cf-file-histogram (the level a reader was opened at, like upstream's file_read_hist). The blob file read latency histogram was ported later (see "Atomic replace range, blob checksums and histograms, backup checksums, scans"). | `StatisticsDetailTests`, compat `PropertiesStatisticsCompatTests.MultiGetHitTickersMatchNative` (same counts as native). |
| `Db/DbImpl.ReadOnly.cs` (NewFilesPresent) | `ManifestTailer::VerifyFile`, `VersionSet::VerifyFileMetadata` | **ported (deviation).** A catch-up installs a column family's new version only when its new table / blob files exist with their MANIFEST size (and open, with verify_sst_unique_id_in_manifest); otherwise the current version and log number are kept. Since a primary deletes a file only after the MANIFEST edit that dropped it (LogAndApply, then PurgeObsoleteFiles), a missing file means a newer edit was appended after the read: the same catch-up re-reads the MANIFEST (up to 3 times) and installs the newer state, else the install is retried by the next catch-up. Before, the column family kept its old version while the WALs with the newer data were already deleted, leaving the secondary several flushes behind until a later catch-up (the `ManifestRolloverSwitchesToTheNewManifest` flake). Upstream installs the latest intermediate point in time whose files exist (VersionEditHandlerPointInTime) and reaches the newer state at its next catch-up; the managed replayer keeps only the latest state. | `SecondaryManifestTailingTests.VersionWithMissingTableFileIsNotInstalled`, `CatchUpReadsOnWhenTheReplayedStateReferencesADeletedFile` (hook between tail and install deletes the file). |
| `Db/Compaction/CompactionJob.cs` (BoundaryKey) | `CompactionJob::InitializeReadOptionsAndBoundaries` (ts_slice = max timestamp) | **ported.** Subcompactions with user-defined timestamps: clipping and range-deletion bounds use the boundary key with the maximum timestamp. | `DbSubcompactionTests.SubcompactionsWithUserDefinedTimestamps`, compat `TimestampCompatTests.ManagedUdtSubcompactionsReadIdenticallyInNative`. |
| `Db/DbImpl.Compaction.cs` (CompactFilesWithJobInfoAsync), `ColumnFamily.cs` | `DBImpl::CompactFilesImpl` (EnoughRoomForCompaction, BuildCompactionJobInfo) | **ported.** SstFileManager room check (CompactionTooLarge, COMPACTION_CANCELLED, reservation released by the job) and the compaction_job_info output. | `DbCompactFilesTests.CompactFilesChecksRoomAndReturnsJobInfo`. |
| `Db/Iterators/DbIter.cs` (PushNewerOperand, ReverseToForwardAsync), `Db/MergeOperator.cs` (MergeOperands over PinnedSlice) | `DBIter::FindValueForCurrentKey` (PushOperand with IsValuePinned), `DBIter::ReverseToForward` | **ported.** Reverse merges reference pinned operands (copies only when an operand cannot be pinned); NextAsync after reverse movement awaits the re-seek / skip. Forward merges too since the "Atomic replace range, blob checksums and histograms, backup checksums, scans" pass. | `DbBasicTests.ReverseIterationMergesPinnedOperands`, `DbIterTests.DirectionChangesAsync`. |
| `Table/BlockBasedTableIterator.cs` (IndexCursor async moves, PrefetchIfNeeded), `Table/BlockBasedTableReader.cs`, `BlockBasedTableReader.MultiGet.cs`, `Env/AsyncPrefetchBuffer.cs` (growing readahead) | `PartitionedIndexIterator` (async_io), `BlockPrefetcher::PrefetchIfNeeded`, `FilePrefetchBuffer` (implicit auto readahead) | **ported.** The async table paths (iterator, Get, MultiGet) read uncached index partitions asynchronously. User iterators: ReadOptions.readahead_size gives a fixed readahead; otherwise, after num_file_reads_for_auto_readahead sequential blocks, a readahead buffer starts at initial_auto_readahead_size and doubles up to max_auto_readahead_size, reset by a non-sequential block. Like upstream (readahead_limit_, readahead_size_), the auto readahead and the compaction input readahead are an OS prefetch (`IRandomAccessFile.Prefetch`, readahead(2)) of the block plus the readahead size whenever a block lies past the prefetched range, with no buffer; the readahead buffer is the fallback for files without Prefetch (direct I/O, other platforms, in-memory files), and ReadOptions.readahead_size always uses it. Deviation: only the sync positioning paths use readahead. | `BlockBasedTableTests.AsyncPathsReadIndexPartitionsAsynchronously`, `IteratorAutoReadahead` (buffer fallback), `IteratorAutoReadaheadUsesFilePrefetch`. |

## Atomic replace range, blob checksums and histograms, backup checksums, scans

| Managed file(s) | C++ source | Status | Tests |
|---|---|---|---|
| `Db/ExternalSstFileIngestionJob.cs`, `Db/DbImpl.Ingest.cs`, `Options/IngestExternalFileOptions.cs` (`IngestExternalFileArg.AtomicReplaceRange`, `IngestReplaceRange`), `Db/Compaction/CompactionPicker.cs` (RangeOverlapWithCompaction range_limit_exclusive, IsCompactionInProgress, UnregisterCompaction), `Db/Compaction/Compaction.cs` | `db/external_sst_file_ingestion_job.cc` (Prepare's range checks, SupportsAtomicReplaceRangeTombstone / CanUse..., HasPartialOverlap, PrepareAtomicReplaceRangeTombstone, ActivateAtomicReplaceRangeTombstone, NeedsFlush, Run, AddFileToReplace, CreateEquivalentFileIngestingCompactions, RegisterRange / UnregisterRange, Cleanup / DeleteInternalFiles), `DBImpl::IngestExternalFiles` / `PrepareFileIngestion` / `CommitFileIngestionHandles` (argument checks, Run under the mutex, RegisterRange before LogAndApply, UnregisterRange(restore on failure), EnqueuePendingCompaction on failure), `ColumnFamilyData::RangesOverlapWithMemtables(range_limit_exclusive)`, `CompactionPicker::RangeOverlapWithCompaction`, `Compaction::OverlapProximalLevelOutputRange` | **ported.** Argument checks (FIFO NotSupported, ingest_behind InvalidArgument, snapshot_consistency NotSupported, one bound NotSupported, limit <= start, files outside [start, limit)); the memtable overlap / blocking flush applies to the half-open range (whole CF: any memtable data); Run selects from the current version under the DB mutex: files inside the range are deleted by the ingestion's edit, a running compaction over the range (any, for the whole CF) or a replaced file being compacted is InvalidArgument; ingested files go to the deepest level without overlap checks; a partial overlap with universal compaction (+ allow_global_seqno, no DB-generated files, no UDT) ingests the prepared range tombstone file ([start, limit), written into the DB by SstFileWriter at Prepare, default_write_temperature, the factory's checksum) as the oldest batch, consuming one extra seqno; fail_if_not_bottommost_level -> TryAgain; a partial overlap appearing after Prepare -> TryAgain; other configurations InvalidArgument. RegisterRange registers the file-ingesting compactions (now also for plain ingestions) and marks the replaced files being compacted while LogAndApply releases the mutex; failed commits release them and reschedule compactions; replaced files are purged after a successful ingestion; an unused tombstone file is deleted. Deviations: the whole-CF flush check also looks at unflushed immutable memtables (upstream checks the mutable one only, so immutable data could survive the replacement); PreparedFileInfo / multi-handle commits are not ported (single IngestExternalFileArg). The C API of the native 11.12 package cannot request atomic_replace_range, so compat checks the resulting DB directory. | `AtomicReplaceRangeTests` (port of AtomicReplaceRangeGeneratesTombstoneForPartialOverlap: TryAgain / InvalidArgument cases, seqno + 2, levels 0,0,0,0,1,1,2, snapshot reads, compaction and reopen; contained files deleted and purged, leveled partial overlap rejected; whole-CF replacement incl. memtable data; memtable overlap against the exclusive limit; argument validation; port of AtomicReplaceRangeNotSupportedWithFIFOCompaction; running-compaction conflicts; port of AtomicReplaceRangeRacesWithIntraL0UniversalCompaction (a compaction attempted during the MANIFEST write cannot take the replaced file); a failed MANIFEST write releases the files and deletes the tombstone; power loss at every file system operation recovers either the old or the new range), compat `IngestionCompatTests.AtomicReplaceRangeResultIsReadByNative` (partial overlap with tombstone + whole-CF replacement read and compacted by native). |
| `Db/Blob/BlobDirectWriteManager.cs` | `BlobFilePartitionManager::OpenNewBlobFile` (WritableFileWriter with file_checksum_gen_factory), `BlobLogWriter::AppendFooter` (checksum method/value), `FinalizeBlobFile` | **ported.** Direct-write blob files are checksummed while written and the MANIFEST addition records the checksum (empty without a factory), so VerifyFileChecksums and backups cover them. | `BlobDirectWriteTests.DirectWriteFilesRecordFileChecksums` (verify, reopen, a modified byte detected), compat `IngestionCompatTests.BlobDirectWriteFileChecksumsAreVerifiedByNative`. |
| `Monitoring/FileReadStatistics.cs` (hist_type_), `Db/Blob/BlobFileReader.cs`, `BlobSource.cs`, `BlobFileBuilder.cs`, `BlobDirectWriteManager.cs`, `Monitoring/InternalStats.cs` (BlobFileReadHist), `Db/ColumnFamilyData.cs` | `BlobFileReader::OpenFile` (RandomAccessFileReader with BLOB_DB_BLOB_FILE_READ_MICROS and blob_file_read_hist), `UncompressBlobIfNeeded` (BLOB_DB_DECOMPRESSION_MICROS), `BlobFileBuilder::CompressBlobIfNeeded` (BLOB_DB_COMPRESSION_MICROS), `WritableFileWriter::Append` (BLOB_DB_BLOB_FILE_WRITE_MICROS), `BlobLogWriter::Sync` (BLOB_DB_BLOB_FILE_SYNC_MICROS), `InternalStats::DumpCFFileHistogram` ("Blob file read latency histogram") | **ported.** With statistics, blob file reads (header, footer, blobs, sync and async) record BLOB_DB_BLOB_FILE_READ_MICROS, the activity histogram and the CF's blob file read latency histogram shown by rocksdb.cfstats / cf-file-histogram; decompression, compression, appends and syncs of flush/compaction and direct-write blob files record their histograms. Deviations: the per-activity FILE_WRITE_FLUSH/COMPACTION_MICROS of blob appends are not recorded (as for table files); blob values read by an iterator are fetched lazily on Value, outside the iterator activity scope (counted without an activity histogram). | `DbBlobTests.BlobFileIoHistogramsAreRecorded`, `BlobDirectWriteTests.DirectWriteFilesRecordFileChecksums`. |
| `Db/DbImpl.Checkpoint.cs` (GetLiveFilesStorageInfoAsync includeChecksumInfo, LiveFileStorageInfo.FileChecksum*), `Utilities/Backup/BackupEngine.cs` | `DBImpl::GetLiveFilesStorageInfo` (include_checksum_info), `CheckpointImpl::CreateCustomCheckpoint` (get_live_table_checksum), `BackupEngineImpl::CreateNewBackupWithMetadata` (compare_checksum when the DB factory is FileChecksumGenCrc32cFactory), `AddBackupFileWorkItem` (kDbFileChecksumFuncName, "Unknown checksum value"), `CopyEngine` ("Checksum mismatch after copying to ...") | **ported.** Backups of a DB with the crc32c factory take each table / blob file's crc32c from the MANIFEST (no read for the legacy `<number>_<crc32c>_<size>` names, an unknown value aborts the backup) and verify the copy against it, so a file modified after it was written is detected. Checkpoints do not request checksums (upstream passes get_live_table_checksum = false). Layout unchanged: names and crc32 lines identical to native. | `BackupEngineTests.DbFileChecksumsAreUsedAndVerifiedByBackups` (legacy names = MANIFEST crc32c; mismatch detected only with the factory), compat `BackupCompatTests.BackupsOfAChecksummedDbMatchNative` (native and managed backups of the same checksummed DB with blob files have identical shared_checksum lines; native verifies and restores the managed backup). |
| `Db/Iterators/DbIter.cs` (PushOlderOperand, TempPinDataForMerge), `Env/AsyncPrefetchBuffer.cs` | `DBIter::MergeValuesNewToOld` (TempPinData, PushOperand(value, IsValuePinned())), `FindValueForCurrentKeyUsingSeek`, `FilePrefetchBuffer` async reads | **ported.** Forward merges (and the reseek path of reverse merges) reference their operands in the temp-pinned blocks / memtable, newest first, reversed in place for the merge; the first unpinnable operand turns the list into copies. The prefetch of AsyncPrefetchBuffer keeps the file's ValueTask (no `AsTask` / `Task.FromResult` per prefetch); a read still pending gets a cached continuation and a reusable event, so pooled IValueTaskSource reads are never blocked on directly. BenchmarkDotNet `ScanBenchmarks` (short job): cold full scan with auto readahead 6.4 KB -> "-" allocated per scan; merge scans allocate nothing either way and run within noise (24-byte operands 7.8 -> 8.4 ms, 1 KiB operands 40.0 -> 35.9 ms). | `DbBasicTests.ReverseIterationMergesPinnedOperands` (forward pinned merges, async forward equal), `DbIterRandomTests`, `FileSystemTests.AsyncPrefetchBufferWaitsForPooledValueTaskSources`. |

## Cache layers (2026-11-03)

Secondary cache API, compressed and tiered secondary caches, persistent cache tiers, SimCache, CacheReservationManager
and WriteBufferManager. C++ reference: `main` (11.14); native comparisons against the 11.12 package through its C API
(`rocksdb_write_buffer_manager_*`, `rocksdb_options_set_db_write_buffer_size`, `rocksdb_options_set_lowest_used_cache_tier`,
`rocksdb_load_latest_options`). The C API has no secondary, tiered, simulated or persistent cache constructors, so those
layers are covered by unit tests only.

| Managed file(s) | C++ source | Status | Tests |
|---|---|---|---|
| `Cache/SecondaryCache.cs`, `Cache/CacheItemHelper.cs`, `Cache/CacheSupport.cs`, `Cache/CacheTypes.cs`, `Cache/BlockCache.cs` (TryLookup with helper, StartAsyncLookup / WaitAll / WaitAllAsync, TryCreateStandalone, Release, eviction handler) | `include/rocksdb/secondary_cache.h`, `include/rocksdb/advanced_cache.h` (CacheItemHelper, AsyncLookupHandle, CreateStandalone, SetEvictionCallback), `cache/cache_entry_roles.cc`, `CacheTier` / `TieredAdmissionPolicy` / `PrimaryCacheType` | **ported.** Status results map to bool (NotSupported = false); `del_cb` is the value's IDisposable / pooled buffer. Deviation (.NET platform): the helper's create callback has no memory allocator argument. | `SecondaryCacheTests` |
| `Cache/LruCache.cs`, `Cache/HyperClockCache.cs` | `LRUCacheShard::NotifyEvicted`, the clock cache eviction callback and hit bit | **ported.** The callback runs outside the shard lock (LRU) or while the evicting thread owns the slot (HCC), for capacity evictions, insert-and-evict and replaced entries, not for Erase / EraseUnRefEntries. HCC sets the hit bit only while a callback is installed. Deviation: standalone handles created through the base class are charged to a cache-wide counter included in Usage / PinnedUsage, not to a shard, so they never cause evictions. | `SecondaryCacheTests.StandaloneHandles*`, `Adapter*` |
| `Cache/CacheWithSecondaryAdapter.cs` | `cache/secondary_cache_adapter.cc` (EvictionHandler, ProcessDummyResult, Promote, Insert / Release placeholder distribution, Lookup, StartAsyncLookup, WaitAll, SetCapacity, UpdateCacheReservationRatio, UpdateAdmissionPolicy, NewTieredCache, UpdateTieredCache) | **ported** line by line, including the 1 MiB reservation chunks and the shrink/grow orderings. Placeholder releases must go through `BlockCache.Release(ref handle, erase)` (Cache::Release), which `CacheReservationManagerImpl` does. `WaitAllAsync` is a managed addition that awaits pending handles. | `SecondaryCacheTests.Tiered*`, `CacheLayerTests.TieredCacheAsDbBlockCache*` |
| `Cache/CompressedSecondaryCache.cs` | `cache/compressed_secondary_cache.{h,cc}` | **ported.** Dummy-first admission, advise_erase, the tag bytes (source tier, compression type), do_not_compress_roles, the InsertSaved rules, split/merge into malloc-bin chunks with upstream's charges, Deflate / Inflate through a reservation manager, and capacity 0 disables the cache. Deviations: the format is in-memory only and never persisted, so compressed data uses format_version 2 block framing instead of the BuiltinV2 compression manager's; non-split values are charged their tagged length (no malloc_usable_size). | `SecondaryCacheTests.CompressedSecondaryCache*` |
| `Cache/TieredSecondaryCache.cs` | `cache/tiered_secondary_cache.{h,cc}` | **ported** (MaybeInsertAndCreate promotion into the compressed tier, async result handles, WaitAll). | `SecondaryCacheTests.ThreeQueueTier*` (fake non-volatile tier) |
| `Table/BlockBasedTableReader.CacheTiers.cs`, `Table/BlockBasedTableReader.cs`, `Table/BlockFetcher.cs` (ProcessSerializedCopy), `Table/BlockCacheStatistics.cs` (Owner), `Monitoring/Statistics.cs` | `table/block_based/block_cache.h` (BlockCreateContext, FullTypedCacheHelper), `BlockBasedTable::RetrieveBlock` / `MaybeReadBlockAndLoadToCache` with helper and `lowest_used_cache_tier`, `table/persistent_cache_helper.cc`, the persistent cache paths of BlockFetcher | **ported.** Blocks are saved as their uncompressed contents and re-created with the reader as create context (data a tier kept compressed is decompressed); filters are saved as their raw payload. Only caches with `ExtendedLookup` (a secondary tier or SimCache) get lookups with a helper, so plain caches keep their hit path. A secondary hit counts as a block cache hit plus the SECONDARY_CACHE_* tickers; the persistent cache records PERSISTENT_CACHE_HIT/MISS. MultiGet batches the secondary lookups of its data blocks (one WaitAll per batch), blocks read from files are offered compressed to three-queue tiers, and async reads use async persistent cache lookups: see "Cache dump / load and cache-tier refinements". Deviation: the upstream sentinel check that block_cache and persistent_cache do not share a key space is not done. | `CacheLayerTests.Db*`, `LowestUsedCacheTierVolatileBypassesTheSecondaryCache` |
| `Cache/CacheReservationManager.cs` | `cache/cache_reservation_manager.{h,cc}` | **ported** (256 KiB dummy entries, delayed decrease below 3/4, MakeCacheReservation handles, the concurrent wrapper, CreateUniqueForCacheLifetime keys). | `CacheLayerTests.CacheReservationManager*` |
| `Cache/SimCache.cs` | `utilities/simulator_cache/sim_cache.cc` (SimCacheImpl, CacheActivityLogger) | **ported.** Activity log lines are byte-identical (upper-case hex keys). Deviation: the log is written with a FileStream instead of an Env file. | `CacheLayerTests.SimCache*` |
| `Cache/PersistentCache/*` | `include/rocksdb/persistent_cache.h`, `utilities/persistent_cache/persistent_cache_tier.{h,cc}`, `volatile_tier_impl.{h,cc}`, `block_cache_tier.{h,cc}`, `block_cache_tier_file.{h,cc}`, `block_cache_tier_file_buffer.h`, `block_cache_tier_metadata.cc` | **ported** (upstream still ships this legacy API). PersistentCacheConfig with ValidateSettings, PersistentTieredCache, VolatileCacheTier (LRU, eviction into the next tier), and BlockCacheTier: `<path>/cache/<id>.rc` files, the 16-byte record header (magic 0xfefa, crc32c, key size, value size), write buffers padded to 4 KiB, reads from the buffers until a file is closed, LRU eviction of whole files down to 90%, pipelined inserts, and threaded writers that reserve space. Deviations: no direct I/O; the metadata index is a lock-protected dictionary instead of the evictable hash tables; a writer that cannot reserve space retries every 10 ms (upstream: every second) and writes anyway after 30 s; a closing tier stops waiting for free write buffers after 30 s (upstream waits forever); latency histograms are not collected. As upstream, the cache does not survive a restart. | `CacheLayerTests.VolatileTier*`, `BlockCacheTier*`, `DbReadsThroughPersistentCache` |
| `Memtable/WriteBufferManager.cs`, `Memory/AllocTracker.cs`, `Memory/Arena.cs`, `Memory/ConcurrentArena.cs`, `Db/MemTable.cs` (MarkImmutable, tracker), `Db/DbImpl.WriteBufferManager.cs`, `Db/DbImpl.Write.cs` (PreprocessWrite), `Options/DbOptions.cs` | `include/rocksdb/write_buffer_manager.h`, `memtable/write_buffer_manager.cc`, `memtable/alloc_tracker.cc`, the `Arena::AllocateNewBlock` tracker, `MemTable::MarkImmutable`, `DBImpl::PreprocessWrite` (ShouldFlush / TryAcquireLocalFlush / ShouldStall), `HandleWriteBufferManagerFlush`, `CollectFlushableCFs`, `WriteBufferManagerStallWrites`, SanitizeOptions (db_write_buffer_size) | **ported.** ShouldFlush / ShouldStall / ReserveMem / ScheduleFreeMem / FreeMem with cache charging (delayed decrease), BeginWriteStall / MaybeEndWriteStall / RemoveDBFromQueue, SetBufferSize / SetAllowStall / SetFlushPolicy, the oldest and largest flush policies (with atomic_flush: every non-empty CF), FlushReason kWriteBufferManager, and no_slowdown -> Incomplete "Write stall". Deviations: kFlushLargestAcrossDBs uses a simpler coordinator: while ShouldFlush holds, a task asks the registered DB with the most flushable memory to switch its largest CF, one DB at a time. It replaces upstream's sorter thread, flush hand-off leases and fences. The hard-limit local flush grant (one per 20 ms work cycle, or the front of the stall queue) is ported. The stall blocks the write leader, and later writers queue behind it, instead of WriteThread::BeginWriteStall. | `WriteBufferManagerTests` (ShouldFlush and ChargeWriteBuffer ports, stalls, policies, managers shared across CFs and DBs), compat `CacheTierCompatTests` |
| `Options/DbOptions.cs`, `Options/OptionTypeInfo.cs` (CacheTier map), `Options/BlockBasedTableOptions.cs` | `db_options.cc` (`lowest_used_cache_tier`, `db_write_buffer_size`), `cache_tier_string_map` | **ported.** `lowest_used_cache_tier` is persisted (kVolatileTier / kVolatileCompressedTier / kNonVolatileBlockTier); `write_buffer_manager` and `persistent_cache` are not persisted, as upstream. | compat `DbWriteBufferSizeAndLowestUsedCacheTierRoundTripWithNative` (native rocksdb_load_latest_options reads managed's file; managed parses native's) |

Compat (`CacheTierCompatTests`): a 2 MiB `rocksdb_write_buffer_manager_create` manager shared by two native DBs with
64 MiB memtables flushes like the managed manager shared by two managed DBs, and each side reads the other's DBs.
`rocksdb_write_buffer_manager_create_with_cache` charges 256 KiB placeholders that cover the memtable usage, like the
managed cost-to-cache, with memtable usage within 25% of native. The setters (buffer size, allow stall, flush policy)
behave alike. Benchmarks: see docs/perf.md ("Cache layers").

## Cache dump / load and cache-tier refinements (2026-11-06)

C++ reference: `main` (11.14). The C API has no cache dump / load functions (nor secondary or persistent cache
constructors), so there is no native compat test. The dump format is checked against an encoder written in the test
from the upstream definitions (`CacheDumpLoadTests.DumpFileMatchesTheUpstreamFormat`), and the upstream DB tests are
ported.

| Managed file(s) | C++ source | Status | Tests |
|---|---|---|---|
| `Cache/CacheDumpLoad.cs` | `include/rocksdb/utilities/cache_dump_load.h`, `utilities/cache_dump_load.cc`, `utilities/cache_dump_load_impl.{h,cc}` | **ported.** CacheDumpOptions (clock, deadline, max_size_bytes), CacheDumpWriter / CacheDumpReader with the file implementations (fixed32 length prefix per record), CacheDumperImpl (SetDumpFilter by stable base cache key prefix, header / blocks / footer, roles data / filter / filter meta / index, the max-size and deadline checks), CacheDumpedLoaderImpl (header and unit crc32c checks, InsertSaved until the footer). The dump bytes match upstream on little-endian hosts: DumpUnitMeta (fixed32 seq, fixed32 crc32c, fixed64 size), DumpUnit (fixed64 timestamp, type byte, length-prefixed key, fixed32 value size, fixed32 value crc32c, length-prefixed value), the header text with kTraceMagic, format 0.1 and RocksDB 11.14, the footer "cache dump completed", crc32c unmasked. Deviations: (1) SetDumpFilter takes the table properties of every column family of each DB, upstream only those of the default column family (`DB::GetPropertiesOfAllTables(TablePropertiesCollection*)`); (2) upstream ignores the status of each block write and only reports the footer write; the port stops at the first failed write and throws it; (3) the file reader rejects a length prefix that runs past the end of the file before reading (upstream fails on the short read); (4) Status results are exceptions. The clock is a `TimeProvider`. | `CacheDumpLoadTests` (format vector, max size / deadline, corruption and argument errors, writer errors, DumpLoadBasic / DumpLoadWithFilter ports for LRU and HyperClock with and without cached index and filter, dump while readers evict) |
| `Cache/BlockCache.cs`, `Cache/LruCache.cs`, `Cache/HyperClockCache.cs`, `Cache/CacheWithSecondaryAdapter.cs`, `Cache/SimCache.cs` | `ShardedCache::ApplyToAllEntries`, `LRUCacheShard::ApplyToSomeEntries`, `LRUHandleTable::ApplyToEntriesRange`, `ClockCacheShard::ApplyToSomeEntries`, `ConstApplyToEntriesRange`, CacheWrapper | **ported.** Shards are visited in rotation, average_entries_per_lock buckets / slots at a time; LRU reports the charge without the metadata charge, the clock cache its total charge; clock slots are pinned with an optimistic acquire during the callback. Deviation: the clock cache releases that reference like a handle (an entry erased meanwhile is freed by it); upstream undoes the acquire with a plain decrement. | `CacheDumpLoadTests.ApplyToAllEntries*` (incl. concurrent inserts / erases / lookups) |
| `Table/BlockBasedTableReader.MultiGet.cs` | `BlockBasedTable::MultiGet` (`block_based_table_reader_sync_and_async.h`: StartAsyncLookupFull per data block, one WaitAll, then RetrieveMultipleBlocks for the misses) | **ported** for caches with secondary tiers: the first data block of every key is looked up up front (consecutive keys sharing a block share the lookup), one WaitAll (sync MultiGet) or WaitAllAsync (MultiGetAsync) completes them, hits count as block cache hits, misses are read without a second lookup. Deviations: the index is sought twice for those keys (once for the lookups, once while visiting the blocks); misses are read one by one, not coalesced (RetrieveMultipleBlocks is not ported); plain caches keep the previous path (a primary lookup cannot be pending). | `CacheTierReadPathTests.MultiGet*`, `ConcurrentMultiGetsThroughAPendingSecondaryTier` |
| `Table/BlockBasedTableReader.cs`, `Table/BlockFetcher.cs`, `Cache/CacheWithSecondaryAdapter.cs` | `MaybeReadBlockAndLoadToCache` / `PutDataBlockToCache` (compressed_block_contents passed to InsertFull), `BlockFetcher::GetCompressedBlock`, `CacheWithSecondaryAdapter::Insert` (kAdmPolicyThreeQueue InsertSaved) | **ported.** With a three-queue tiered cache, a block read from the file and stored compressed is decompressed for the primary and its compressed payload (no trailer) and type are passed to Cache::Insert; the adapter hands them to the NVM tier. Uncompressed blocks are not offered (empty compressed_value, as upstream). Other caches do not keep the compressed block (`AdmitsCompressedBlocks` is checked on a miss only). Deviation: reads through a compaction readahead buffer or a persistent cache are not offered. | `CacheTierReadPathTests.ThreeQueueTierReceivesCompressedBlocksReadFromFiles`, `NonThreeQueueCachesAreNotOfferedCompressedBlocks` |
| `Table/BlockBasedTableReader.cs` (open) | `PrefetchIndexAndFilterBlocks` / `IndexReaderCommon::ReadIndexBlock` / `RetrieveBlock` with prefetch | **fixed.** With cache_index_and_filter_blocks, the index (unless pinned as the top level of a partitioned index) and the full filter are looked up in the block cache, with the secondary tiers, before being read at open, and the lookup is counted as a hit or miss as upstream. Before, they were always read from the file and re-inserted, so a reopened DB never used index / filter blocks restored by a cache load. | `CacheDumpLoadTests.DumpLoadBasic(False,True)`, `TableBlockCacheTests.IndexAndFilterBlocksInCache` |
| `Cache/PersistentCache/PersistentCache.cs`, `PersistentCacheTier.cs`, `BlockCacheTier.cs`, `Table/BlockBasedTableReader.CacheTiers.cs` | `table/persistent_cache_helper.cc`, `BlockCacheTier::Lookup`, `RandomAccessCacheFile::Read` | **managed addition** (upstream has no async persistent cache reads): `PersistentCache.LookupAsync` (default: the synchronous lookup); BlockCacheTier reads records of closed cache files with async I/O while holding a file reference (records still in write buffers are copied synchronously); async table reads use it and read the file with async I/O on a miss. | `CacheTierReadPathTests.AsyncReadsUseAsyncPersistentCacheLookups`, `BlockCacheTierLookupAsyncReadsBuffersFilesAndNextTier` |
| `Cache/PersistentCache/BlockCacheTier.cs` | `CacheWriteBufferAllocator::WaitUntilUsable`, `WriteableCacheFile::CloseAndOpenForReading` | **fixed** (flaky test, see below). WaitUntilUsable waited at most 100 ms once, so a pipelined insert was dropped after about 400 ms of slow writer threads; it now waits until a buffer is free, as upstream. A file that cannot be reopened for reading no longer throws on the writer thread (which crashed the process): its buffers are returned and it becomes evictable. | `CacheLayerTests.BlockCacheTier*` |

### BlockCacheTierInsertLookupAcrossFilesAndEviction(False): test assumption, plus two product fixes

Under CPU hogs (8 x `yes`, 4 cores) the test failed 25 of 40 runs. Its non-pipelined variant asserted that
`Insert` never returns TryAgain, but it does whenever every write buffer is held by files whose writes the writer
threads have not finished, as upstream (whose `PersistentCacheTierTest::InsertImpl` retries TryAgain). Two runs also
aborted the test host: after the assertion failed, the test deleted the cache directory while writer threads were
still closing files, and the unhandled IOException on the writer thread killed the process. Fixes: the test retries a
TryAgain after waiting for the dispatched writes (`Flush`, no sleep) and asserts that the retry succeeds and that no
insert is dropped, and it closes the tier before deleting the directory; the product changes are the two above. After
the fix: 100 of 100 runs under the same hogs (all three BlockCacheTier tests).

## Other SST formats (PlainTable, CuckooTable, adaptive reading, user-defined index)

Ported 2026-11-03 against `main` (the plain, cuckoo and footer code is identical in 11.12). Tests: unit
`tests/RocksDb.Managed.Tests/Table/PlainCuckooTableTests.cs` (randomized table-level model tests of plain option
combinations and of cuckoo tables against sorted oracles, encoding byte vectors, upstream error contracts, DB-level
flush / compaction / reopen with dictionary oracles, adaptive reading of mixed formats, OPTIONS sections) and
`UserDefinedIndexTests.cs`; compat `tests/RocksDb.Managed.CompatTests/Table/PlainCuckooCompatTests.cs` (native DBs read
by the managed port and vice versa for six plain and three cuckoo configurations, native OPTIONS files loaded and the
table section re-serialized byte-identically, SstFileWriter output with byte-identical plain data / index / bloom
regions and an identical cuckoo hash table and properties) and `UserDefinedIndexCompatTests.cs` (native `trie_index`
UDI files read through the standard index, managed custom-index files read by native, and the trie index below).

| Managed file(s) | C++ source(s) | Status |
|---|---|---|
| `Table/TableReader.cs`, `TableBuilder.cs`, `TableReaderFactory.cs`; `Db/TableCache.cs`, `ITableCache.cs`, `Iterators/TableInternalIterator.cs` (`Create`, `LeasedTableIterator`), `DbImpl.Read.cs`, `DbImpl.MultiGet.cs`, `FlushJob.cs`, `Compaction/CompactionJob.cs`, `SstFileWriter.cs` | `table/table_reader.h`, `table/table_builder.h`, `TableFactory::NewTableReader/NewTableBuilder`, `table/adaptive/adaptive_table_factory.cc` | **ported.** The table cache, reads, iterators, flush, compaction and SstFileWriter go through the format-neutral `TableReader` / `TableBuilder`; the hot read paths call the sealed `BlockBasedTableReader` directly (type test), so block-based reads keep their non-virtual dispatch. The column family's table factory picks the reader: a file of another format fails with Corruption "Bad table magic number" like upstream; `TableFactoryType.AdaptiveTable` ("AdaptiveTableFactory") reads all three formats by magic number and writes `AdaptiveTableWriteFactory` (not persisted: upstream registers no options for it). |
| `Table/Footer.cs` (`TableMagicNumbers`, `Decode(..., enforceTableMagicNumber)`, `BuildForMagic`) | `table/format.cc` (Footer::DecodeFrom, FooterBuilder::Build, IsLegacyFooterFormat / UpconvertLegacyFooterFormat / DownconvertToLegacyFooterFormat, BlockTrailerSizeForMagicNumber), `table/format.h` (IsSupportedFormatVersionForRead) | **ported.** Plain tables write the 48-byte format_version 0 footer with the legacy magic (read back as kPlainTableMagicNumber, checksum type crc32c), cuckoo tables a format_version 1 footer; non-block-based formats have no block trailers. |
| `Table/Plain/*` | `table/plain/plain_table_{builder,reader,key_coding,index,bloom,factory}.{h,cc}` | **ported** (kPlain / kPrefix encodings incl. the seq-0 0xFF marker and the 0x3F inline-size escape, fixed / variable key length, prefix hash index with sub-indexes, PlainTableBloomV1 with and without locality, store_index_in_file, full_scan_mode, the open-time prefix extractor checks and the "requires a prefix extractor" / total_order_seek / non-prefix seek errors). Deviations: (1) the file is always read fully into memory (upstream's mmap mode; the non-mmap buffered reads are not ported) regardless of allow_mmap_reads. (2) Errors upstream reports through the iterator status (`total_order_seek not implemented for PlainTable.`, NotSupported SeekToLast / SeekForPrev) throw `RocksDbException` from the move; `Prev()`, a debug assert and release no-op upstream, throws NotSupported. (3) Get in full_scan_mode throws InvalidArgument (upstream stores it in a member status nobody reads and then indexes an empty hash table). (4) Keys outside the prefix extractor's domain use the whole key as prefix (undefined behaviour upstream). (5) Range deletions throw NotSupported from Add (upstream records a status that a later Add can overwrite). (6) The seqno-to-time mapping property is not written (upstream TODO). (7) huge_page_tlb_size is accepted and persisted but ignored. CACHE_LINE_SIZE is 64 (x86-64 / aarch64 builds). |
| `Table/Cuckoo/*`, `Util/Hash.cs` (`MurmurHash64A`) | `table/cuckoo/cuckoo_table_{builder,reader,factory}.{h,cc}`, `util/murmurhash.cc` | **ported** (MakeHashTable / MakeSpaceForKey BFS incl. the upstream `hash_vals[hash_cnt]` indexing, unused-key search, last-level files storing user keys, module / power-of-two hashing, identity first hash, cuckoo blocks, at most 64 hash functions, the FileSize estimate, the property encodings). Like upstream: only Put / Delete entries, one entry per user key, fixed key and value sizes, no range deletions, reads require allow_mmap_reads (InvalidArgument "File is not mmaped"; DB::Open fails when it loads the table handlers), lookups ignore snapshots and last-level hits report kMaxSequenceNumber. Deviations: SeekForPrev throws NotSupported (assert upstream); lookups of user keys of another length miss instead of asserting; the occupied-bucket sort of the iterator is shared by all iterators of a reader. |
| `Options/PlainAndCuckooTableOptions.cs`, `ColumnFamilyOptions.cs`, `OptionsFile.cs`, `OptionEnums.cs` | `include/rocksdb/table.h`, `plain_table_type_info`, `cuckoo_table_type_info`, `encoding_type_string_map` | **ported.** `[TableOptions/PlainTable "cf"]` and `[TableOptions/CuckooTable "cf"]` are parsed into typed options and written in native 11.12's order (compat-tested byte-identically). |
| `Table/UserDefinedIndex.cs`, `BlockBasedTableBuilder.cs`, `BlockBasedTableReader.cs`, `BlockBasedTableIterator.cs` (IndexCursor), `Footer.cs`, `BlockCacheStatistics.cs` (read-index flags), `Options/BlockBasedTableOptions.cs`, `OperationOptions.cs` (`ReadIndex`) | `include/rocksdb/index_factory.h`, `user_defined_index.h`, `table/block_based/user_defined_index_wrapper.h`, the index_mode parts of `block_based_table_builder.cc` / `block_based_table_reader.cc`, `kFooterFeatureRequireUserDefinedIndex` | **ported** (builder forwarding of OnKeyAdded / AddIndexEntry with user keys and packed tags, the uncompressed `rocksdb.user_defined_index.<name>` meta block, kCustomOnly stub index + footer feature + udi / stub properties, the open-time mode checks and fallbacks, IndexFactoryReaderWrapper routing by index_mode and ReadOptions.ReadIndex). Deviations: (1) one factory per table (upstream's builder keeps a list but configures one). (2) Tables with a custom index are built without parallel compression (upstream falls back the same way unless the builder opts into SupportsParallelAddEntry, which is not ported). (3) The custom iterator receives no ReadOptions (Prepare / scan options and upper-bound results are not ported); a false return means "no position". (4) `IndexMode` and the factory are not persisted: the OPTIONS keys (index_mode, use_udi_as_primary_index, fail_if_no_udi_on_open, skip_standard_index, user_defined_index_factory) are preserved verbatim but not interpreted. (5) ReadOptions::table_index_factory is not ported. The built-in `trie_index` factory is ported (next row). |
| `Table/TrieIndex/Bitvector.cs`, `LoudsTrieBuilder.cs`, `LoudsTrie.cs`, `LoudsTrieIterator.cs`, `TrieIndexFactory.cs` (public `TrieIndexFactory`) | `utilities/trie_index/bitvector.{h,cc}`, `louds_trie.{h,cc}`, `trie_index_factory.{h,cc}` (main; the serialized format and the builder's seqno decision are unchanged since 11.12, where `must_use_separator_with_seq_` was always set) | **ported** (rank LUT / select hints, Elias-Fano, the streaming per-level LOUDS-Dense / LOUDS-Sparse build with retroactive internal marking and prefix-key handle migration, ComputeCutoffLevel, child position tables, path-compression chains with the candidate / 10 % budget filter, BFS-ordered handles and the seqno side-table with overflow runs, every InitFromData validation with upstream's Corruption messages; the iterator's Select-free sparse seek, chain skip, prefix keys, Next / Prev / SeekToLast; TrieIndexBuilder's separators (bytewise FindShortestSeparator, last block unshortened), same-user-key run detection and tags, the EstimatedSize bound, the 32-bit handle NotSupported and the double-Finish error; TrieIndexIterator's post-seek tag correction and overflow walking; the bytewise-comparator check). Verified against native 11.12 (the `RocksDB` NuGet package registers the factory as "trie_index"): trie meta blocks written by SstFileWriter for random key sets, and by a DB flush with snapshot-pinned versions (overflow runs with real tags), are **byte-identical**; native trie files are read through the managed trie and managed trie files by native with `use_udi_as_primary_index`. Unit tests port trie_index_test.cc (bitvector / Elias-Fano oracles and corruption, the 25 topology variants, randomized stress, chains, progressive truncation, seqno side-table cases) and compare every Get / Seek through the trie with the standard index on tables whose user keys span blocks. Deviations: (1) the block's arrays are decoded into typed managed arrays (endian-neutral, bounds-checked) instead of aliased; `ApproximateMemoryUsage` reports them all (upstream counts only the child position tables). (2) Alignment checks are relative to the start of the block (upstream re-aligns a misaligned buffer first, then checks addresses). (3) In the over-budget chain filter, chains of equal length are kept in label order (upstream's std::sort is unstable), so a trie whose chain metadata exceeds the budget with tied lengths at the cut can differ from native (both valid). (4) Prepare / scan bounds (CheckBounds) are not ported (the managed UDI iterator takes no ReadOptions), so every position is in bound. (5) The parallel AddIndexEntry protocol (PrepareAddEntry / FinishAddEntry) is not ported: tables with a trie are built single-threaded (deviation (2) of the row above). (6) An empty separator (a block whose last user key is empty and shortens to empty) throws InvalidArgument from Finish (upstream asserts in debug and writes an inconsistent trie in release). (7) The OPTIONS value `user_defined_index_factory=trie_index` is still preserved verbatim, not instantiated; set `BlockBasedTableOptions.UserDefinedIndexFactory = TrieIndexFactory.Instance`. Iterators are recycled through a per-thread slot, so trie-index Gets allocate nothing (unit test). |
| `Db/ExternalSstFileIngestionJob.cs` (GetIngestedFileInfo, SanityCheckTableProperties, GetSeqnoBoundaryForFile) | `db/external_sst_file_ingestion_job.cc` (GetIngestedFileInfo / ResetTableReader / SanityCheckTableProperties), `util/udt_util.cc` (ValidateUserDefinedTimestampsOptions, CompareComparator) | **ported.** External files are opened with the column family's table factory through `TableReaderFactory` (another format: Corruption "Bad table magic number"; the adaptive factory opens all three), iterated through the format-neutral internal iterator; a plain table's largest key comes from a full scan (no SeekToLast), and verify_checksums_before_ingest is NotSupported "VerifyChecksum() not supported" for non-block-based readers. Upstream applies no plain / cuckoo-specific rule, but its generic checks reject them: neither builder records a comparator name, so the comparator check fails with InvalidArgument "leveldb.BytewiseComparator: does not match existing comparator " (the managed check used to skip files without a comparator name; it now matches upstream, with upstream's message), and SstFileWriter cuckoo files fail earlier with Corruption "External file version not found" because the cuckoo builder runs no property collectors (allow_db_generated_files skips that check). Compat-tested: native 11.12 rejects its own and managed plain / cuckoo SstFileWriter files with the same messages, and the managed port rejects both the same way (`PlainCuckooCompatTests.PlainAndCuckoo_Ingestion_SameValidationAsNative`). |

## DB API wave: export/import, remote compaction, merge operands, file-level operations, MultiScan

C++ reference: `main` (11.14); native comparisons against the 11.12 package through its C API
(`rocksdb_checkpoint_export_column_family`, `rocksdb_create_column_family_with_import`, `rocksdb_compactionservice_create`,
`rocksdb_open_and_compact`, `rocksdb_open_and_trim_history`; bound in `CompatTests/Infrastructure/NativeRemoteCompaction.cs`).

| Managed file(s) | C++ source | Status | Tests |
|---|---|---|---|
| `Db/DbImpl.ExportImport.cs`, `Db/ImportColumnFamilyJob.cs`, `Utilities/Checkpoint/ExportImportFilesMetadata.cs`, `ColumnFamily.ExportImport.cs`, `PooledValue.cs` (LiveFileMetadata internal keys) | `CheckpointImpl::ExportColumnFamily` / `ExportFilesInMetaData`, `DBImpl::CreateColumnFamilyWithImport`, `ImportColumnFamilyJob::Prepare` / `Run` / `Cleanup` / `GetIngestedFileInfo`, `VersionStorageInfo::RecoverEpochNumbers` | **ported.** Export: flush, `<dir>.tmp` with deletions disabled, hard links falling back to copies on the first NotSupported, rename + fsync, metadata with internal-key bounds (now also in `GetLiveFilesMetadata`); blob files are not exported (upstream neither). Import: comparator-name check, CF created first and dropped again on failure, file numbers reserved and persisted with a dummy edit, bounds read from the file when the metadata has none (point keys + range tombstone SerializeKey / SerializeEndKey), "File contain no entries", "CFs have overlapping ranges" across metadata sets, move_files (links, originals deleted on success) or copies, files keep their levels and seqnos (no global seqno), epoch numbers reassigned like RecoverEpochNumbers(force, restarted for the first set only), last sequence raised to the largest imported seqno, the edit installed with writes stopped. Additional check: overlapping files inside one sorted level are Corruption before the edit (upstream's VersionBuilder consistency check fails the LogAndApply instead). | `DbApiWaveTests.ExportAndImportColumnFamily`, `ImportMultipleExportsAndMoveFiles`, `ImportWithoutInternalKeysReadsTheFiles`; compat `ExportImportCompatTests` (native export -> managed import with the same levels and latest sequence; managed export -> native import; deletions and range deletions). |
| `Db/Compaction/CompactionService.cs`, `Db/Compaction/CompactionServiceFormat.cs`, `Db/DbImpl.RemoteCompaction.cs`, `RocksDatabase.RemoteCompaction.cs`, `Db/Compaction/CompactionJob.cs` (OutputDirectory, ForRange), `Db/DbImpl.ReadOnly.cs` (recoverWal), `Db/DbImpl.Compaction.cs` (RunCompaction, CancelAwaitingJobs), `Options/DbOptions.cs` (CompactionService) | `ProcessKeyValueCompactionWithCompactionService`, `CompactionServiceCompactionJob`, `CompactionServiceInput/Result::Read/Write` with `cs_input_type_info` / `cs_output_file_type_info` / `compaction_job_stats_type_info` / `compaction_stats_type_info` / `status_adapter_type_info` / `table_properties_type_info`, `OptionTypeInfo::SerializeType` / `SerializeVector` / `StringMap`, `StringToMap` / `NextToken` / `StripOuterBraces`, `DB::OpenAndCompact`, `DBImplSecondary::CompactWithoutInstallation`, `GetCompactionInputsFromFileNumbers`, `RemoteCompactionJobDir` | **ported.** Wire format: fixed32 version 1 + options string; hex strings, ':' vectors with upstream's brace rules (one output file is `{{{...}}}`), structs, hex string maps; unknown fields ignored and absent ones defaulted, so native 11.12 (which lacks the blob / placement / preserve fields) and the port read each other. Field order is declaration order (native: unordered_map order; irrelevant to every parser). Primary: Schedule / Wait / OnInstallation with upstream's status handling (kUseLocal falls back, kAborted -> Aborted, kFailure -> the worker's status or Incomplete, a malformed result is declined with OnInstallation(kUseLocal)); outputs renamed into the DB under new file numbers with the worker's metadata (tail size from tail_start_offset, entry stats from the table properties); REMOTE_COMPACT_READ/WRITE_BYTES; CancelAwaitingJobs at shutdown. A failed remote compaction is a background error like upstream's (kCompaction + paranoid_checks: fatal). Worker: OPTIONS file by number, override objects and options map, secondary open in `<db>/<output_directory>` without WAL replay (retried on TryAgain / NotFound), MANIFEST floor check, inputs by number without expansion, CompactFiles picker with MaxFileSizeForLevel, begin/end subrange, the primary's db_id for unique ids; like upstream the input-side statistics are left to the primary (native's VerifyInputRecordCount adds the worker's output-level stats to its own: sending them made native fail with "Expected 1600 but processed 800"). Deviations: one remote job per compaction (upstream schedules each subcompaction); compactions with blob files, per-key placement, a snapshot checker or a trim timestamp run locally (11.14 workers support blob files; the snapshot checker is an upstream TODO; trim_ts is not carried by the input); the managed worker declines blob jobs with Incomplete; the MANIFEST floor compares only the file number (the secondary always reads to EOF); paranoid_hash is 0 (not computed); `OpenAndCompact` throws `OpenAndCompactException` carrying the serialized failure result (upstream returns the status and fills the output). | `RemoteCompactionTests` (native input vector, round trips, rejection rules, manual and automatic compactions with snapshots and merges through an in-process worker, UseLocal / malformed / Failure / Aborted, worker cancellation and missing inputs); compat `RemoteCompactionCompatTests` (managed reader parses native jobs and results; native primary installs managed worker results, manual and automatic; managed primary installs native worker results, snapshot honoured, native reopens the DB). |
| `Db/DbImpl.MergeOperands.cs`, `Db/GetContext.cs` (ContinueCallback), `Db/DbImpl.Read.cs` (GetFromMemTables), `Db/MemTableSupport.cs` (MergeContext.Truncate), `ColumnFamily.DbApis.cs` | `DBImpl::GetImpl` with get_merge_operands_options, `FinalizeGetMergeOperands`, `GetContext::SaveValue` (do_merge_ = false, continue_cb), `MemTable` SaveValue (continue_cb) | **ported.** Operands oldest first with the base value (entity: default column) first; NotFound; expected_max_number_of_operands -> `ExceededExpectedMax` with the count (upstream: Incomplete(kMergeOperandsInsufficientCapacity); a result flag instead of an exception, as an expected outcome); continue_cb newest first, ending the lookup at an operand. Deviation: for memtable entries the callback runs after the memtable lookup collected that memtable's operands (same calls in the same order, same result). | `DbApiWaveTests.GetMergeOperandsAcrossMemtableAndFiles`, `GetMergeOperandsLimitAndContinueCallback` (sync and async). No C API in the 11.12 package. |
| `Db/DbImpl.Experimental.cs` | `DBImpl::SuggestCompactRange`, `PromoteL0`, `DeleteFilesInRanges`, `ClipColumnFamily`, `GetCreationTimeOfOldestFile`, `GetPropertiesOfTablesInRange` / `ByLevel`, `Version::GetSstFilesBoundaryKeys`, `MaybeAddTimestampsToRange` | **ported.** Same validation messages and file selection. Deviations: PromoteL0 holds the exclusive-manual barrier instead of the DB mutex across the MANIFEST write (no compaction can pick the L0 files meanwhile); ClipColumnFamily on a column family with user-defined timestamps is InvalidArgument up front (upstream's DeleteRange without timestamp fails later). | `DbApiWaveTests.PromoteL0MovesNonOverlappingFiles`, `SuggestCompactRangeTriggersCompaction`, `DeleteFilesInRangeAndClipColumnFamily`, `PropertiesOfTablesInRangeAndOldestFileTime`, `GetCreationTimeOfOldestFileNeedsUnlimitedOpenFiles`. |
| `Db/DbImpl.LockWal.cs`, `Db/DbImpl.Replication.cs` (FlushWalAsync), `Db/DbImpl.Checkpoint.cs` | `DBImpl::LockWAL` / `UnlockWAL`, `GetLiveFilesStorageInfo` (wal_locked skips the flush) | **ported.** The first lock enters the write thread(s), takes a write-stop token, then FlushWAL; checkpoints skip the memtable flush while locked. Deviations: locks are counted per `WalLock` handle (disposed = UnlockWAL) instead of per thread id (async code has no thread affinity); FlushWAL while locked does not enter the write thread (a stalled leader holds it until unlock; no write can be in its WAL stage). | `DbApiWaveTests.LockWalStopsWritesUntilUnlocked`. |
| `Db/DbImpl.ManualCompaction.cs`, `Db/DbImpl.Compaction.cs` | `DisableManualCompaction` / `EnableManualCompaction`, `manual_compaction_paused_` checks in CompactRange / RunManualCompaction / CompactFiles | **ported.** Incomplete(kManualCompactionPaused) for new and waiting manual compactions; running ones are canceled through their cancellation token (upstream: the canceled flag polled by the compaction iterator); Disable waits until none runs. | `DbApiWaveTests.DisableManualCompactionFailsManualCompactions`. |
| `RocksDatabase.Timestamps.cs` (OpenAndTrimHistory), `Db/Compaction/HistoryTrimmingIterator.cs`, `Db/Compaction/Compaction.cs` (TrimTs), `Db/Compaction/CompactionJob.cs`, `Options/OperationOptions.cs` (internal TrimTs) | `DB::OpenAndTrimHistory`, `CompactRangeInternal(trim_ts)`, `HistoryTrimmingIterator`, `CompactionRangeDelAggregator` (ts upper bound = min(full_history_ts_low, trim_ts)), trivial moves disallowed | **ported.** avoid_flush_during_recovery rejected; each timestamped CF compacted with kForceOptimized; point entries and range tombstones above the bound dropped. Additional check: a trim timestamp of the wrong size is InvalidArgument. | `DbApiWaveTests.OpenAndTrimHistoryDropsNewerVersions`; compat `TimestampCompatTests.OpenAndTrimHistoryMatchesNative` (the same native history incl. range tombstones and WAL tail trimmed by both engines reads identically). |
| `MultiScan.cs`, `Table/BlockBasedTableReader.cs` (TryGetDataBlockSpan) | `MultiScan` / `MultiScanIterator` (db/multi_scan.cc), `ValidateScanOptionsForMultiScan`, `MultiScanArgs`, `DBIter::Prepare` / `BlockBasedTableIterator::Prepare` | **ported (simplified prefetch).** Same validation; forward and reverse (SeekForPrev(limit), limit excluded) scans; the mixed-bounds slow path skips Prepare. Prepare locates each overlapping file's data block span per range through the index, coalesces spans closer than io_coalesce_threshold, caps at max_prefetch_size per file and issues OS readahead (no pinned block buffers, no async MultiRead / rolling prefetch); exceeding max_prefetch_size stops prefetching instead of failing with PrefetchLimitReached. Range bounds are checked by the scan instead of updating the iterator's upper bound in place. | `DbApiWaveTests.MultiScanVisitsEveryRange`. No C API in the 11.12 package. |

## Tracing, RepairDB and tools

C++ reference: `main` (11.14). Native comparisons against the 11.12 package, whose C API exports `rocksdb_start_trace`,
`rocksdb_new_default_replayer`, `rocksdb_start_block_cache_trace`, `rocksdb_start_io_trace`, `rocksdb_trace_reader_*`
and `rocksdb_repair_db`.

| Managed file(s) | C++ source | Status | Tests |
|---|---|---|---|
| `Tracing/TraceFormat.cs`, `Tracing/QueryTracer.cs`, `Tracing/TraceReaderWriter.cs`, `Tracing/TraceRecord.cs` | `trace_replay/trace_replay.{h,cc}` (kTraceMagic, header "Trace Version: 0.2", EncodeTrace / DecodeTrace, TracePayloadType bit order, TracedReadOptions / TracedWriteOptions incl. the kReadOptionsFlags bit list, DecodeTraceRecord for file versions 0.1 and 0.2, ShouldSkipTrace: size limit, filter, sampling), `utilities/trace/file_trace_reader_writer.cc` | **ported.** Byte-compatible records (header, footer, Write, Get, Seek / SeekForPrev with optional bounds, MultiGet, optional read/write options). Unknown payload bits from newer versions stop the decoding of that record, as upstream. Deviations: WriteOptions has no rate_limiter_priority here (recorded as IO_TOTAL); a trace writer error stops recording silently (upstream returns Incomplete from the traced call's trace step, which DBImpl ignores anyway). | `TracingTests` (all record types, filter, sampling, max size, options round trip, header bytes), compat `TraceCompatTests` (native trace replayed by the managed Replayer; managed traces framed by the native FileTraceReader and replayed by the native replayer with 1 and 3 threads). |
| `Db/DbImpl.Tracing.cs`, hooks in `DbImpl.Write.cs` (WriteAsync, LeadWriteGroupAsync), `DbImpl.Read.cs` (Get, GetAsync), `DbImpl.MultiGet.cs`, `Db/Iterators/Iterator.cs` (Seek / SeekForPrev, async), `ColumnFamily.cs` (SetTraceState) | `DBImpl::StartTrace` / `EndTrace` ("No trace file to close"), `WriteImpl` (trace before the sync + disableWAL check; preserve_write_order traces the group's valid writers in the leader), `GetImpl` / `MultiGet` tracing, `DBIter::Seek` / `SeekForPrev` (`TraceIteratorSeek*` with the iterate bounds) | **ported.** Each hook is one null check of the tracer field when no trace runs. Deviations: with preserve_write_order, unordered and two_write_queues WAL-only writes (no group leader in this port) are traced at submission; a plain write into a WritePrepared / WriteUnprepared DB is traced once, with its transformed batch; StartTrace while a trace runs closes the old one with a footer (upstream drops it without one). | as above |
| `Tracing/Replayer.cs` | `utilities/trace/replayer_impl.cc` (Prepare, Next, Execute, Replay: single- and multi-threaded, fast_forward sleeps, the first failing record by trace timestamp, end without footer = OK), `trace_replay/trace_record_handler.cc` (TraceExecutionHandler incl. IsOutcomeOf / IsIteratorOutcomeOf, "Invalid Column Family ID.", result types) | **ported.** Multi-threaded replay uses dedicated threads and a queue (ThreadPoolImpl). Deviations: `NewDefaultReplayer(reader)` without handles maps every open column family (convenience; the overload with handles maps those plus default, as upstream); MultiGet records spanning column families run one MultiGetBatch per run of keys of the same column family; RefusesTailingIterators is not ported (tailing iterators are not ported). | `TracingTests.TraceRecordsAllQueryTypesAndReplaysThemIntoAnotherDb`, `ReplayStopsAtFirstFailingRecord`, compat `NativeQueryTraceReplaysOnManagedDb`. |
| `Tracing/BlockCacheTracer.cs`, hooks in `Table/BlockBasedTableReader.cs` (GetBlockRef*, FilterBlockMayMatch, TraceAccess), `Db/TableCache.cs` (level), `Db/ColumnFamilyData.cs`, `Db/Compaction/CompactionJob.cs` | `trace_replay/block_cache_tracer.cc` (BlockCacheTraceWriterImpl::WriteBlockAccess / WriteHeader, BlockCacheTraceReader::ReadHeader / ReadAccess, ShouldTrace spatial sampling with GetSliceRangedNPHash, NextGetId), `BlockBasedTable::SaveLookupContextOrTraceRecord` / `FinishTraceRecord` (cache key as block key, nkeys estimate, cf id / name / level / file number for tracing) | **ported.** Same record layout; readers check one flag when no trace runs. The caller (Get, MultiGet, compaction, iterator otherwise) flows through an AsyncLocal set only while tracing (upstream: BlockCacheLookupContext). Deviations: accesses are recorded at lookup time, so the Get-only fields referenced_data_size and referenced_key_exist_in_block are 0 / false, and the referenced key is the user key (upstream: the lookup's internal key); uncompression-dictionary and range-deletion blocks (pinned by the reader here) and the legacy IBlockCache seam are not traced; blocks are traced only with a native BlockCache (upstream: with any block cache). | `TracingTests.BlockCacheTraceRecordsLookups`, `BlockCacheTraceSamplingKeepsWholeBlockHistories`, compat `NativeBlockCacheAndIoTracesParseWithManagedReaders`, `ManagedBlockCacheAndIoTracesFrameForNativeReader`. |
| `Tracing/IoTracer.cs` (IoTracer, IoTraceReader, IoTracingFileSystem) | `trace_replay/io_tracer.cc` (IOTraceWriter::WriteIOOp, IOTraceReader, header), `env/file_system_tracer.cc` (FileSystemTracingWrapper and the file wrappers: operation names, io_op_data bits, NowNanos timestamps, latency) | **ported.** The DB's file system is always wrapped (DBImpl::fs_ with io_tracer_), so files opened before StartIOTrace are traced too; when no trace runs each file operation costs one extra interface call and one flag check. `RocksDatabase.FileSystem` still returns the configured file system. Deviations: IODebugContext request ids are never recorded (trace_data = 0); only the operations of the managed IFileSystem are traced (no Fsync / RangeSync / InvalidateCache / PositionedAppend: the managed files have no such calls). | `TracingTests.IoTraceRecordsFileOperations`, compat tests above. |
| `Db/Repair.cs`, `RocksDatabase.Repair.cs` | `db/repair.cc` (FindFiles, ArchiveFile to lost/, NewDB, ScanTable: properties, unique id, key / seqno boundaries incl. range tombstones, unknown CF -> default or Corruption, AddTables with RecoverEpochNumbers order, ConvertLogFilesToTables) | **ported (structure deviation).** The new MANIFEST-000001 (NewDB edit, column family additions, per-CF level-0 files with epoch numbers, last sequence) is written directly; WALs are then converted by opening the repaired DB once (SkipAnyCorruptedRecords recovery + flush) instead of a hand-built memtable + BuildTable, and are deleted by that recovery instead of archived to lost/. Same result: every readable table in level 0, WAL data flushed, the DB opens natively. | `RepairTests` (lost MANIFEST with tables, WAL data, deletes and two CFs; corrupt table archived; unknown CF without options), compat `RepairCompatTests` (managed repair of a native DB opened natively; native `rocksdb_repair_db` of a managed DB opened by the managed port). |
| `tools/RocksDb.Managed.Tools/LdbTool.cs`, `SstDumpTool.cs`, `SstFileDumper.cs`, `ToolText.cs` | `tools/ldb_cmd.cc`, `tools/ldb_tool.cc`, `tools/sst_dump_tool.cc`, `table/sst_file_dumper.cc`, `table/table_properties.cc` (ToString), `db/dbformat.cc` (DebugString), `db/version_edit.cc` (DebugString), `db/version_set.cc` (DumpManifest, Version::DebugString), `db/version_edit_handler.cc` (DumpManifestHandler), `table/block_based/block_based_table_reader.cc` (DumpTable), `table/unique_id.cc` | **ported** (output compared with the C++ formatting code; the native tools were not built). Command-line parsing (`--opt=value`, `--flag`, positional), "Failed: ..." on stderr with exit code 1, " ==> " lines, 0x-prefixed upper-case hex, `'key' seq:N, type:T` internal keys, TableProperties::ToString keys and order, the WAL dump row format and the manifest dump layout match. Deviations: manifest_dump's `version#` numbers are best-effort (one per column family creation, then one per final version); `dump --count_only` prints a summary instead of HistogramImpl::ToString; `raw` omits the per-block checksum lines; `recompress` only names the input compression (the codec benchmark is not ported); `checkconsistency` checks the live file sizes after a read-only open; TTL, timestamps, blob file dumps, transactions-related commands and the remaining ldb commands are not ported. | `ToolsTests` (every command's output on MemoryFileSystem), compat `ToolsCompatTests` (the tools on a native DB: scan, idump, manifest_dump, dump_wal, sst_dump scan / verify, dump --path; native opens a DB written by the tools). |


## Built-in merge operators (utilities/merge_operators, utilities/agg_merge)

C++ reference: `main` (11.14). Native comparisons against the 11.12 package: its object registry creates the
built-ins by name (`rocksdb_get_options_from_string` with `merge_operator=<id>`, and `rocksdb_load_latest_options` of
an OPTIONS file), so no C++ helper is needed.

| Managed file(s) | C++ source | Status | Tests |
|---|---|---|---|
| `Db/MergeHelper.BuiltinOperators.cs` (`MaxOperator`) | `utilities/merge_operators/max.cc`, `max_operator.h` | **ported.** FullMergeV2 starts from the existing value (or an empty slice) and keeps the operand that compares greater with Slice::compare (memcmp, then length); PartialMergeMulti starts from an empty slice. "MaxOperator" / "max". The result is copied into the output buffer (upstream sets existing_operand; the port has no reference-result path). | `BuiltinMergeOperatorTests.MaxMergeOperator` (port of `util_merge_operators_test.cc` MaxMergeOperator); compat below. |
| `Db/MergeHelper.BuiltinOperators.cs` (`PutOperator`, `PutOperatorV2`) | `utilities/merge_operators/put.cc`, `put_operator.h` | **ported.** Both yield the newest operand and ignore the existing value (V1 through FullMerge, V2 through FullMergeV2's existing_operand); PartialMergeMulti = operand_list.back(). Both are named "PutOperator"; nick names "put_v1" / "put". As upstream registers the class name for V2 only, an OPTIONS file written with V1 reloads as V2 (same results). | `PutOperatorsKeepTheNewestOperand`; compat below (put, put_v1, PutOperator). |
| `Db/MergeHelper.BuiltinOperators.cs` (`SortListOperator`) | `utilities/merge_operators/sortlist.cc`, `sortlist.h` | **ported with deviations.** FullMergeV2 ignores the existing value and folds the two-way merge (ties from the right, unsorted operands not re-sorted) over the operands; pieces parsed like std::stoi (whitespace, sign, trailing garbage, int range) and printed with std::to_string. "MergeSortOperator" / "sortlist". **Deviations:** (1) MakeVector scans to a NUL terminator upstream, reading past the operand when the slice points into memtable or block memory; the port stops at the slice end (a NUL byte also ends the list). (2) A piece std::stoi rejects (empty, "1,", out of range) throws upstream (terminating the process); here the merge fails (Corruption / MergeOperatorFailed). (3) Upstream's PartialMergeMulti returns true without writing a value, replacing the operands by an empty operand that later fails to parse; the port declines the partial merge (operands kept). Because the existing value is ignored (as upstream), a value produced by a full merge at the bottommost level, or written by Put, does not take part in later merges. | `SortListMergesSortedLists`, `SortListStoiMatchesStrtol`, `BuiltinMergeOperatorDbTests.SortListInDb`; compat `SortListNamesAgreeWithNative` (names and OPTIONS text only: native's reads of merged values are not reliable, see (1) and (3)). |
| `Db/MergeHelper.BuiltinOperators.cs` (`BytesXorOperator`) | `utilities/merge_operators/bytesxor.{h,cc}`, `db/merge_operator.cc` (AssociativeMergeOperator) | **ported.** XOR of the common prefix, tail of the longer input; folded over existing + operands (FullMergeV2) and operands (PartialMergeMulti), computed in one pass as the XOR of zero-padded inputs (vectorised). "BytesXOR" / "bytesxor". | `BytesXorLengthRules` (randomized against a byte-by-byte port of BytesXOROperator::XOR); compat below. |
| `Db/MergeHelper.BuiltinOperators.cs` (`StringAppendTestOperator`, `StringAppendOperator`) | `utilities/merge_operators/string_append/stringappend2.{h,cc}`, `stringappend.{h,cc}` | **ported.** StringAppendTESTOperator: FullMergeV2 with the delimiter (single operand without existing value returned as is), PartialMergeMulti returns false; default ','. Both string append operators register a "delimiter" string option, so native persists them as `{id=StringAppendOperator;delimiter=,;}`; the port now writes the same struct form (it wrote the bare name before, which native reloads with ',' whatever the delimiter) and parses it with or without braces ("id=stringappend; delimiter=\|\|"). "StringAppendTESTOperator" / "stringappendtest". | `StringAppendTestOperatorMatchesStringAppend`; `BuiltinMergeOperatorDbTests` ports `stringappend_test.cc` (IteratorTest, Simple/Empty/MultiChar/Null delimiters, DelimiterIsDefensivelyCopied, VariousKeys, Persistent*, RandomMixGetAppend, BIGRandomMixGetAppend) for both operators (the TTL-DB variant runs as `TtlDatabaseTests` since TtlMergeOperator was ported); compat below. |
| `Db/MergeOperator.cs` (CreateBuiltin, NickName, OptionsId), `Options/ColumnFamilyOptions.cs` | `utilities/merge_operators.cc` (RegisterBuiltinMergeOperators, CreateFromString, MergeOperators::CreateFromStringId) | **ported.** Every class and nick name of the registry: put / PutOperator (V2), put_v1, uint64add / UInt64AddOperator, max / MaxOperator, sortlist / MergeSortOperator, bytesxor / BytesXOR, stringappend / StringAppendOperator, stringappendtest / StringAppendTESTOperator; struct forms with "delimiter" for the string append operators; unknown ids and unknown properties stay unresolved (the OPTIONS text is preserved). Extension: "AggMergeOperator.v1" resolves to the aggregation operator (upstream does not register it; native leaves merge_operator unset for it). | `MergeOperatorFromString` (options_test.cc MergeOperatorFromString, customizable_test.cc LoadMergeOperatorTest), `OptionsTextRoundTrips`; compat `UnregisteredIdsLeaveNativeWithoutOperator`. |
| `Utilities/AggMerge/AggMergeOperator.cs` (`AggMergeOperator`, `Aggregator`, `AggregatorValues`, `AggMerge`) | `include/rocksdb/utilities/agg_merge.h`, `utilities/agg_merge/agg_merge.cc`, `agg_merge_impl.h` | **ported.** Value format `varint32 len \| func \| payload` (PutLengthPrefixedSlice), kUnnamedFuncName "" and kErrorFuncName "kErrorFuncName", error values packing the existing value and all operands length-prefixed; EncodeAggFuncAndPayload's checks; ExtractAggFuncAndValue / ExtractList with upstream's GetLengthPrefixedSlice quirks; the Accumulator line by line (function switches aggregate the older values first and only in full merges, a malformed operand ignores the rest, partial aggregation only for registered aggregators with DoPartialAggregate()), AllowSingleOperand, name "AggMergeOperator.v1", a thread-local accumulator. Aggregator values are passed oldest first, as agg_merge.cc does (the header comment says the reverse). Upstream ships no aggregators (sum / mul / last3 are test utilities, ported in the tests). Deviations: AddAggregator returns false for an already registered name (upstream: OK, the first one is kept) and the registry is copy-on-write (upstream: an unsynchronized static map); the accumulator keeps (operand, offset) pairs instead of Slices. No native counterpart (not registered by name, no C API). | `AggMergeTests` (port of `agg_merge_test.cc` TestUsingMergeOperator with `test_agg_merge.cc`'s aggregators, encoding vectors, partial / full aggregation, failure packing, compaction above a snapshot, concurrent reads). |

Compat (`MergeOperatorCompatTests.NativeAndManagedMergeIdentically`, for put, put_v1, PutOperator, max, MaxOperator,
uint64add, bytesxor, BytesXOR, stringappend, `{id=stringappend;delimiter=<>;}`, stringappendtest and
`{id=StringAppendTESTOperator;delimiter=|;}`): native writes random merges, puts and deletes (flushed SSTs with native
partial merges, and a WAL tail); managed recreates the operator from native's OPTIONS file, reads identical values,
adds operands, flushes and compacts; native reopens managed's DB, reads identical values and compacts; both OPTIONS
files name the operator with the same text, and native loads and opens managed's OPTIONS file.

## Utilities: debug, migration, memory, info logs, mutexes, EnvMirror, UDI options

C++ reference: `main` (11.14); native comparisons against the 11.12 package through the C API where it exposes the
feature (memory usage, OPTIONS loading, the trie index); OptionChangeMigration, GetAllKeyVersions, GetInfoLogList,
TransactionDBMutexFactory and EnvMirror have no C API, so their compat tests check the on-disk side (native opens the
migrated database with the new options, native's LOG files are found).

| Managed file(s) | C++ source | Status | Tests |
|---|---|---|---|
| `Db/DbImpl.Debug.cs`, `Utilities/Debug/KeyVersions.cs`, `ColumnFamily.Debug.cs` | `utilities/debug.cc`, `include/rocksdb/utilities/debug.h`, `util/udt_util.cc` (MaybeAddTimestampsToRange) | **ported.** The internal iterator of the super version (all memtables and files, total order) from InternalKey::SetMinPossibleForUserKey(begin), stopping after user key `end` (inclusive), adding until `++num_keys >= max_num_ikeys` (so 0 returns one entry, as upstream); a malformed internal key is Corruption. With user-defined timestamps both bounds get the maximum timestamp (exclusive_end default), so versions of `end` itself are excluded, as upstream. `null` = no bound, an empty array = the empty key (upstream's OptSlice change). value_type_string_map copied as a name table (`KeyVersion.GetTypeName`). Results go to a reusable pooled `KeyVersionCollection` (struct enumerator) instead of `std::vector<KeyVersion>`. **Deviation:** keys covered by a range tombstone are skipped through a RangeDelAggregator (upstream's MergingIterator with range tombstones skips them the same way; its file-boundary sentinel keys never surface there either). | `DebugUtilitiesTests` (ports of DBBasicTest.GetAllKeyVersions / ValueTypeString; DBMergeOperatorTest.MaxSuccessiveMergesBaseValues adapted: the port does not implement max_successive_merges, so operands stay merges; bounds, limit, SST + memtable versions, range tombstones, UDT). |
| `Utilities/OptionChangeMigration.cs` | `utilities/option_change_migration/option_change_migration.cc`, `include/rocksdb/utilities/option_change_migration.h` | **ported.** ValidateCFDescriptors (messages kept), DetermineBaseOptions, ApplySpecialSingleLevelSettings, GetNoCompactionOptions, the open with no-compaction options, MigrateToUniversal (ColumnFamilyMetaData::levels.back().level is num_levels - 1 of the open column family), MigrateToLevelBase (L1, or the last level with dynamic level bytes), MigrateToFIFO (L0 with kForce), CompactToLevel (change_level + target_level), and the reopen that rewrites the MANIFEST when the old options were used. Single-CF (Options) and multi-CF (descriptor lists) overloads; sync and async. | `OptionChangeMigrationTests` (Migrate1-4 over the 19 upstream parameter tuples, CompactedSrcToUniversal, BasicMultiCF, DifferentStylesPerCF, ValidationMismatched, FromFIFOMultiCF); compat `OptionChangeMigrationCompatTests` (a native leveled DB migrated to single-level universal opens in native with num_levels = 1; a managed universal DB migrated to FIFO and then to dynamic leveling opens in native). |
| `Utilities/MemoryUtil.cs`, `Db/DbImpl.Properties.cs` (size-all-mem-tables, estimate-table-readers-mem), `Table/BlockBasedTableReader.cs` (ApproximateMemoryUsage) | `utilities/memory/memory_util.cc`, `include/rocksdb/utilities/memory_util.h`, `db/internal_stats.cc` (HandleSizeAllMemTables, HandleEstimateTableReadersMem), `db/version_set.cc` (GetMemoryUsageByTableReaders), `table/block_based/block_based_table_reader.cc` (ApproximateMemoryUsage) | **ported.** Aggregated kSizeAllMemTables / kCurSizeAllMemTables / kEstimateTableReadersMem over the databases and Cache::GetUsage over the distinct caches (a set upstream: duplicates counted once). Property fixes made for it: size-all-mem-tables now also counts flushed memtables still referenced (iterators' super versions, history), like MemTableList::current_memory_usage_ (it equalled cur-size-all-mem-tables before); estimate-table-readers-mem sums open readers' pinned index / filter / range-deletion blocks and UDI memory (it was always 0). **Deviations:** (the reader estimate now counts Rep, the reader objects and the table properties, see "Audit #6"); `MemoryUtil.GetCaches` (block and blob caches of every column family, like the test's TEST_GetAllBlockCaches) has no table-cache entry because the managed table cache is not a block cache. | `MemoryUtilTests` (SharedBlockCacheTotal; MemTableAndTableReadersTotal adapted: written when the port flushed immutable memtables without waiting for min_write_buffer_number_to_merge (ported since, "Audit #5: flush behaviour"): one larger write buffer per CF replaces upstream's one-memtable-per-KV; cache de-duplication, consistency with the properties); compat `MemoryUtilCompatTests` (same workload on native via rocksdb_approximate_memory_usage_*: same direction of every type, memtable usage within 2x). |
| `Utilities/InfoLogFinder.cs` | `utilities/convenience/info_log_finder.cc`, `file/filename.cc` (GetInfoLogFiles, InfoLogPrefix, ParseFileName) | **ported.** Lists db_log_dir (or the DB directory) and keeps names ParseFileName reads as kInfoLogFile with the InfoLogPrefix ("LOG", or the escaped DB path + "_LOG"): LOG, LOG.old, LOG.old.N. **Deviation:** `GetInfoLogList(db)` computes the db_log_dir prefix from the absolute DB path, as the logger names the files; upstream passes DB::GetName() as given (differs only for relative paths). | `InfoLogFinderTests` (rolled logs and decoys in the DB directory; two databases sharing db_log_dir); compat `InfoLogFinderCompatTests` (native's LOG files in both layouts; a managed open continues native's series). |
| `Utilities/Transactions/TransactionDbMutex.cs`, `Utilities/Transactions/PointLockManager.cs` (custom path), `TransactionOptions.cs` (CustomMutexFactory) | `include/rocksdb/utilities/transaction_db_mutex.h`, `utilities/transactions/transaction_db_mutex_impl.cc`, `utilities/transactions/lock/point/point_lock_manager.cc` (LockMapStripe, AcquireWithTimeout, UnLock, GetPointLockStatus) | **ported.** With custom_mutex_factory each stripe allocates a mutex and a condvar from the factory; AcquireWithTimeout follows upstream line by line (Lock for a negative timeout, else TryLockFor(timeout) with kMutexTimeout on failure; cv_end_time from the holder's expiration and the deadline; deadlock detection before each wait; Wait / WaitFor; one more AcquireLocked after a timeout; SetWaitingTxn on timeout); UnLock locks the stripe mutex, unlocks the key and NotifyAll()s. Status results map to `bool` (TimedOut) and thrown RocksDbExceptions (other failures, returned as the lock result like cv_wait_fail). `TransactionDbMutexFactory.Default` mirrors TransactionDBMutexFactoryImpl (TryLockFor honours its timeout instead of ignoring it; the condvar works with any TransactionDbMutex and never reports a timeout early). Without a factory the built-in path is unchanged: one null test per TryLock / UnLock, still allocation-free and asynchronous. **Deviation:** with a custom factory lock waits block the calling thread, also through the async APIs (upstream is synchronous throughout). | `TransactionDbMutexTests` (instrumented counting factory: allocation per stripe, call counts, lock timeout through WaitFor, infinite timeout through Wait woken by NotifyAll, deadlock detection, expired-lock stealing, TryLockFor timeout and Wait failures reported, a concurrent transfer workload); `PointLockBenchmarks` (perf.md). |
| `Env/MirrorFileSystem.cs` | `utilities/env_mirror.cc`, `include/rocksdb/utilities/env_mirror.h` | **ported** as a public IFileSystem in the library (upstream ships EnvMirror in its public utilities). Every operation runs on both file systems; return values, GetChildren listings (sorted), file sizes, Read / sequential read bytes (B re-read until A's length, as SequentialFileMirror) must agree and both must succeed or both fail; results are A's. Upstream asserts (debug builds only); the port throws FileSystemMirrorMismatchException in every build. Not verified, as upstream: modification times, free space, readahead hints. | `MirrorFileSystemTests` (ports of env_mirror_test.cc Basics, ReadWrite, Locks, Misc, LargeWrite over two MemoryFileSystems; async I/O; divergence detection; a DB workload with flush, compaction and reopen over LocalFileSystem mirrored with MemoryFileSystem, whose files then compare byte for byte). |
| `Options/BlockBasedTableOptions.cs` (user_defined_index_factory, index_mode, use_udi_as_primary_index, fail_if_no_udi_on_open) | `table/block_based/block_based_table_factory.cc` (block_based_table_type_info, block_base_table_index_mode_string_map), `include/rocksdb/table.h` (GetEffectiveIndexMode) | **ported.** The factory is a Customizable option by name: "trie_index" (also `{id=trie_index}`) resolves to TrieIndexFactory, unknown names are kept verbatim (UnresolvedUserDefinedIndexFactoryName), unset is `nullptr`. index_mode and the two legacy booleans are typed and persisted as set, which is what 11.12 writes (it keeps index_mode raw and routes by use_udi_as_primary_index only); `IndexMode` returns GetEffectiveIndexMode() and setting it also sets the booleans, so a managed OPTIONS file configures 11.12 the same way. skip_standard_index (kDontSerialize) and 11.14's index_mode_explicit are kept verbatim as unknown options. **Deviation:** a native 11.12 file with `index_mode=kCustomDefault` and `use_udi_as_primary_index=false` routes reads through the trie in the port (effective mode) but not in 11.12. | Compat `TrieIndexOptionsCompatTests` (native OPTIONS files naming trie_index with each mode/boolean: factory resolved, effective mode, section written back with the same lines, a managed DB opened with the parsed options builds the trie as primary or not; nullptr and unknown factories; a managed OPTIONS file loaded by native with rocksdb_load_latest_options builds a primary trie). |

## WAL filter, predecessor-WAL records (track_and_verify_wals) and UserWriteCallback

C++ reference: `main` (11.14); the native comparisons use the 11.12 package, whose C API exports
`rocksdb_options_set_track_and_verify_wals`, `rocksdb_walfilter_create` / `rocksdb_options_set_wal_filter`. The C API
has no `WriteWithCallback`, so `UserWriteCallback` has no native comparison.

Tests: `tests/RocksDb.Managed.Tests/Db/WalFilterTests.cs` (DBTest2.WalFilterTest, WalFilterTestWithChangeBatch,
WalFilterTestWithChangeBatchExtraKeys, WalFilterTestWithColumnFamilies from `db/db_etc2_test.cc`, plus the
wal_recovery_mode and read-only cases), `TrackAndVerifyWalsTests.cs` (DBWALTrackAndVerifyWALsWithParamsTest.Basic from
`db/db_wal_test.cc` for all four recovery modes, the records written at a WAL switch, read-only opens, OPTIONS),
`UserWriteCallbackTests.cs` (WriteCallbackPTest.WriteWithCallbackTest / WriteCallbackTest.WriteCallBackTest from
`db/write_callback_test.cc`, over unordered / two-queue / pipelined / concurrent-memtable / WAL-off writes, sync and
async), `Wal/LogTests.PredecessorWalInfo*` (writer/reader, recyclable type 131); compat:
`Api/WalPredecessorAndFilterCompatTests.cs` (records written by either side verified by the other with the same
messages for a missing / truncated predecessor, native recyclable records read by managed, the option in both OPTIONS
files, and a WAL filter seeing the same records, batch bytes and column family log numbers in native and managed).

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Db/WalFilter.cs`, `Options/DbOptions.cs` (`WalFilter`) | `include/rocksdb/wal_filter.h` | **ported.** `WalProcessingOption` values match the C API constants; `LogRecordFound` defaults to the legacy `LogRecord`; `ColumnFamilyLogNumberMap` gets sorted id -> log number and name -> id maps. Not persisted (upstream: by name, kCompareNever); an exception thrown by the filter fails the open. |
| `Db/DbImpl.Open.cs` (`ProcessLogFilesAsync`, `ReplayNextRecord`, `InvokeWalFilterOnWalRecord`, `InvokeWalFilterOnColumnFamilyToWalNumberMap`, `UpdatePredecessorWalInfo`, `CheckWalFilesExist`), `Db/DbImpl.ReadOnly.cs` | `DBImpl::SetupLogFilesRecovery`, `ProcessLogFiles`, `ProcessLogFile`, `InitializeLogReader`, `ProcessLogRecord`, `MaybeReviseStopReplayForCorruption`, `HandleNonOkStatusOrOldLogRecord`, `UpdatePredecessorWALInfo`, `MaybeHandleStopReplayForCorruptionForInconsistency`, `InvokeWalFilterIfNeededOn*`, `DBImpl::Recover` ("Opening an existing DB with no WAL files") | **ported**, shared by primary and read-only opens like upstream (secondaries replay through `FragmentBufferedLogReader`, without filter or verification, like `FragmentBufferedReader`). The filter sees the record after timestamp-size reconciliation. IgnoreCurrentRecord; StopReplay (the remaining records and WALs are dropped); CorruptedRecord sets the WAL's status, handled per wal_recovery_mode (ignored and replayed without paranoid_checks); other values NotSupported. A replacement batch keeps the original sequence and must not hold more records ("More than original # of records returned by Wal Filter", NotSupported in every recovery mode; the DB is left untouched). The predecessor info of each WAL replayed without error (number, size on disk, sequence of its last record) is checked against the next WAL's record by `LogReader` ("Missing WAL of log number", "Mismatched predecessor log number", "Mismatched last sequence number recorded in the WAL", "Mismatched size of the WAL"; skipped with kSkipAnyCorruptedRecords and once the replay stopped for corruption); WALs below the minimum log to keep are not reported missing. **Fixed while porting:** reader reports are only recorded with paranoid_checks and not kSkipAnyCorruptedRecords (upstream's reporter has no status otherwise; previously paranoid_checks = false still failed the open); a WAL is read only until its status is not OK, and after a point-in-time stop only the first record of each later WAL may resume the replay (`else if (*stop_replay_for_corruption) break;`; previously every record was tried); the corrupted WAL number of the consistency check is the one the reporter names (the missing predecessor), else the WAL; read-only opens also run the consistency check and, with best_efforts_recovery, skip the WALs like upstream. |
| `Db/DbImpl.Write.cs` (`CreateWal`, `SwitchMemtableCoreAsync`, `WriteGroupToWalAsync`), `Db/DbImpl.TwoWriteQueues.cs`, `Wal/LogWriter.cs` | `DBImpl::SwitchMemtable` (PredecessorWALInfo of `logs_.back()`), `CreateWAL` / `StartWALFile`, `log::Writer::MaybeAddPredecessorWALInfo`, `WriteToWAL` (`AddRecord(..., sequence)`) | **ported.** With track_and_verify_wals every WAL created by a memtable switch starts (after the compression type record) with the predecessor record: the previous WAL's number, its size including buffered bytes and the largest *first* sequence number of its records. **Fixed:** the writer recorded the last sequence of each group; upstream (and the reader's last_seqno_observed) use the record's first sequence, so a multi-key last batch would have made native report a mismatch. The first WAL of an open has no predecessor record (an upstream TODO). With WAL recycling (see "WAL recycling and the WAL matrix") the record is type 131 (recyclable). Records are byte-identical with native in both directions (compat). |
| `Wal/LogReader.cs` (`MaybeVerifyPredecessorWalInfo`) | `log::Reader::MaybeVerifyPredecessorWALInfo` | verified; the mismatched-number message now names the WAL file (`FileName`), like upstream's `file_->file_name()`. |
| `Db/UserWriteCallback.cs`, `RocksDatabase.WriteWithCallback(Async)`, `Db/WriteThread.cs` (`Writer.UserCallback`, `JoinBatchGroup`), `Db/DbImpl.Write.cs`, `DbImpl.UnorderedWrite.cs`, `DbImpl.TwoWriteQueues.cs` | `include/rocksdb/user_write_callback.h`, `DBImpl::WriteWithCallback`, `WriteThread::Writer::CheckWriteEnqueuedCallback` / `CheckPostWalWriteCallback`, `WriteThread::JoinBatchGroup`, `WriteGroupToWAL`, `ConcurrentWriteGroupToWAL` | **ported.** OnWriteEnqueued right after the writer is linked into the queue (also as leader); OnWalWriteFinish after the group's WAL record (and sync) for every writer whose write callback did not fail; never with disableWAL or a failed WAL write. Covers the batched, pipelined and unordered paths and the WAL-only queue of two_write_queues (after the WAL lock is released). Zero cost when unused: one null check per enqueue and per writer of a WAL group. **Known deviation:** NotSupported on sequence-per-batch (WritePrepared / WriteUnprepared) DBs, whose plain writes go through the transaction layer (upstream's DBImpl accepts it there; its StackableDB-based TransactionDB returns NotSupported). |

## WAL recycling and the WAL matrix

C++ reference: `main` (11.14); native comparisons use the 11.12 package (`rocksdb_options_set_recycle_log_file_num`).

Tests:

- `tests/RocksDb.Managed.Tests/Db/WalRecyclingTests.cs`: ports of DBWALTest.FullPurgePreservesRecycledLog,
  FullPurgePreservesLogPendingReuse and TrackAndVerifyWALsRecycleWAL (`db/db_wal_test.cc`) and
  DBWriteTest.RecycleLogToggleTest (`db/db_write_test.cc`). It also checks reuse, sanitization, disableWAL, stale tails
  after a crash and the trim on close.
- `Db/WalMatrixTests.cs`: the unit matrix and its regression tests.
- Compat: `Wal/WalRecyclingCompatTests.cs`, `Wal/WalMatrixCompatTests.cs` and `Wal/WalCrashFeatureCompatTests.cs`.

The dimensions of the matrices are in [testing.md](testing.md#the-wal-matrix).

| Managed file | C++ source(s) | Status |
|---|---|---|
| `Db/DbImpl.cs` (`PurgeObsoleteFiles`, `DeleteObsoleteFilesFullScan`, `_walRecycleFiles`, `_minWalNumberToRecycle`), `Db/DbImpl.Write.cs` (`SwitchMemtableCoreAsync`, `PickRecycledWal`, `CreateWal`, `CloseFreedWals`), `Db/DbImpl.Open.cs` | `DBImpl::FindObsoleteFiles` / `PurgeObsoleteFiles` (wal_recycle_files_, MinLogNumberToRecycle), `DBImpl::SwitchMemtable` (recycle_log_number, IsWalInLogs, IsFileDeletionsEnabled), `CreateWALWriter` (ReuseWritableFile, "reusing log N from recycle list"), `DBImpl::Open` (min_wal_number_to_recycle_) | **ported.** Obsolete WALs of this instance go to the recycle list, oldest first, up to recycle_log_file_num ("adding log N to recycle list"). A WAL older than the instance's first WAL is not recycled, and neither is a WAL whose write failed. The full scan keeps recycled WALs. With track_and_verify_wals_in_manifest, the deletion of a recycled WAL is recorded first, because the WAL is renamed when it is reused. The next memtable switch that creates a WAL reuses the front of the list, unless file deletions are disabled or the WAL's writer is still open. A writer still waiting in the free list is closed first. The number stays in the list until the rename, so a concurrent purge cannot delete the WAL. WALs of a previous instance are deleted, never recycled. |
| `Env/FileContracts.cs` (`IFileSystem.ReuseWritable`), `Env/EnvFileOptions.cs` (`TruncateToSizeOnClose`), `Env/LocalFileSystem.cs`, `Env/MemoryFileSystem.cs` | `FileSystem::ReuseWritableFile` (`PosixFileSystem`: rename, open without O_TRUNC), `PosixWritableFile::Close` (ftruncate of preallocated files) | **ported** as an additive contract method; the default renames the file and opens it without truncation. A reused file is cut to its written size when it is closed. Upstream preallocates WALs by default and trims them on close, so a cleanly closed recycled WAL has no stale tail. **Fixed while testing:** without the trim, a closed reused WAL kept its stale tail. The next point-in-time recovery stopped in that WAL while a column family had already flushed into a later, fresh WAL, and the open failed with "Column family inconsistency" (`WalRecyclingTests.ReusedWalIsCutToItsSizeWhenClosed`). After a crash the stale tail stays, like upstream. |
| `Wal/LogWriter.cs` use in `CreateWal`, `Db/DbImpl.Open.cs` (`SanitizeWalOptions`), `Db/DbImpl.Write.cs` (WriteImpl checks), `Db/DbImpl.Checkpoint.cs` | `CreateWALWriter` (`recycle_log_file_num > 0`), `SanitizeOptions`, `DBImpl::WriteImpl` (disableWAL), `GetLiveFilesStorageInfo` (recycling_log_files) | **ported.** Any non-zero value (after sanitization) writes the recyclable record format, so the predecessor record is type 131. SanitizeOptions sets the option to 0 with WAL_ttl_seconds / WAL_size_limit_MB, kTolerateCorruptedTailRecords or kAbsoluteConsistency; the OPTIONS file holds the sanitized value. A disableWAL write fails with InvalidArgument "WriteOptions::disableWAL option is not supported if DBOptions::recycle_log_file_num > 0", except the WAL-less second write of two_write_queues. Checkpoints copy every WAL instead of hard linking it. async_wal_precreate is not ported, so its interplay with recycling does not apply. |
| `Db/DbImpl.Open.cs` (`WalRecoveryReporter.OldLogRecord`, `ProcessLogFilesAsync`) | `DBOpenLogRecordReadReporter::OldLogRecord`, `ProcessLogFile` / `HandleNonOkStatusOrOldLogRecord` | **ported (was missing).** The reader reports a record from a previous use of a recycled WAL in point-in-time mode. Such a record now stops the replay like a corruption: a later WAL resumes it only if it continues the sequence, and the corrupted WAL number is the recycled WAL's. The predecessor info of that WAL is still updated. |

### Disagreements with native found by the matrices (all fixed)

| Finding | C++ reference | Fix and regression test |
|---|---|---|
| The status of a WAL read error included the file name and the dropped bytes ("Corruption: /db/000011.log: dropping 23 bytes; truncated record body"). Native reports "Corruption: truncated record body". | `DBOpenLogRecordReadReporter::Corruption` (status = s; the details go to ROCKS_LOG_WARN) | The status is the reader's. The LOG gets "[(ignoring error) ]FILE: dropping N bytes; STATUS", and "possibly recycled" for old records. `WalMatrixTests.WalCorruptionStatusIsTheReaderStatus` |
| The column family inconsistency message lacked ". WAL recovery stopped at corruption point, but SST files contain newer data." | `MaybeHandleStopReplayForCorruptionForInconsistency` | The message is completed. |
| A stale copy of an old WAL under a newer number, or two swapped WALs, opened in managed. Native fails in every mode with "Sequence number is being set backwards during recovery ... Prev next seqno: P , current next seqno: C". | `CheckSeqnoNotSetBackDuringRecovery` (per record and per WAL); `MemTableInserter::PutCFImpl` TryAgain + `WriteBatchInternal::Iterate` ("two consecutive TryAgain") | Ported. During WAL recovery, a key+seq already in the memtable fails the batch without advancing the sequence. The failure is reported like a read error, or ignored without paranoid_checks, and then the check fails the open. Before, the inserter skipped duplicates. `WalMatrixTests.StaleWalCopyFailsWithSequenceSetBack` |
| With 2PC and track_and_verify_wals, a clean reopen failed with "Missing WAL of log number N". | `FindObsoleteFiles`: `job_context->log_number = MinLogNumberToKeep()` = `versions_->min_log_number_to_keep()` | With allow_2pc, WALs are deleted or recycled only below the persisted min_log_number_to_keep, where recovery also starts. Before, the port used the live minimum, which commits advance between flushes, and deleted WALs the MANIFEST still asked to keep. Unit matrix (WritePrepared rows) |
| With 2PC, the open after a point-in-time stop failed with "Column family inconsistency"; native opens. A 2PC recovery does not advance min_log_number_to_keep, so the kept corrupted WAL is replayed again. | `DBImpl::Open` (recovered_seq: "add a dummy entry with the expected sequence to the first log right after recovery") | After a point-in-time recovery that found a corrupted WAL, the new WAL starts with an empty batch that carries the recovered next sequence, and the record is synced. `WalMatrixTests.PointInTimeStopWritesTheRecoveredSequenceRecord`, `WalRecyclingCompatTests.TwoPcPointInTimeStopIsReplayedByTheNextOpen` |
| In blob direct write crash images, managed reads failed with "Invalid blob file number N", and later with "No such file" once the open had deleted the unregistered blob file. Native reads every recovered value. | `BlobFilePartitionManager::ResolveBlobDirectWriteIndex` (any file unknown to the version, opened by number with footer skip), `DBImpl::ShouldKeepBlobFileDuringPurge` / `ShouldKeepFooterlessBlobFile` | `BlobDirectWriteManager.GetOrphanBlob` reads files that neither the version nor the manager knows. The full scan keeps footer-less blob files; like upstream, orphan files are leaked. `WalMatrixTests.BlobDirectWriteCrashRecoveryReadsUnregisteredBlobFiles`, `WalCrashFeatureCompatTests` (both writers, with and without avoid_flush_during_recovery, two opens) |

Not disagreements (documented outcomes):

- **WAL filter values outside WalProcessingOption.** The C API (`rocksdb_wal_filter_t::LogRecordFound`, db/c.cc) maps
  them to kCorruptedRecord. The managed API follows the default branch of the C++ `DBImpl`: NotSupported "Unknown
  WalProcessingOption returned by Wal Filter", ignored without paranoid_checks.
- **Blob direct write and power loss.** Like upstream, blob files are synced only for sync writes
  (`SyncBlobDirectWriteManagers`). A WAL synced another way (the closed-WAL sync before a flush, SyncWAL) can outlive
  the blob bytes its records point to.
- **Holes in the recovered data.** Damage to an older WAL can leave holes, and so can kSkipAnyCorruptedRecords and
  paranoid_checks = false: the reader drops the damaged block, and without track_and_verify_wals a missing WAL in the
  middle goes unnoticed. Both engines recover the same contents (compat matrix).

### WAL write error recovery with recycling on (deliberate deviation)

Upstream `DBImpl::ResumeImpl` (`db/db_impl/db_impl.cc`, facebook/rocksdb #15193) refuses file-scoped WAL write error
recovery with NotSupported when `recycle_log_file_num != 0`, so the DB stays write-stopped until it is reopened. The
port runs that recovery with recycling on. It never puts a WAL numbered at or below the failed one on the recycle list:
`PurgeObsoleteFiles` deletes it instead (`n > _failedWalNumber`). The failed writer is closed without a flush or sync,
and the replacement WAL may itself be a reused healthy WAL. A later instance never recycles any WAL of an earlier one
(`_minWalNumberToRecycle`). That covers a failed WAL left behind by a crash.

Evidence. These tests use recycle_log_file_num 1 and 4 with kPointInTimeRecovery and kSkipAnyCorruptedRecords. The
other two recovery modes are left out because SanitizeOptions turns recycling off for them. The failed WAL is always a
reused file.

- `tests/RocksDb.Managed.Tests/Db/WalErrorRecyclingTests.cs`. Poisoned writes: a file-scoped append error with nothing,
  half or all of the record written; a file-scoped sync error; NoSpace through the SstFileManager. The tests check:
  - **Recovery.** Writes continue on a replacement WAL, and the failed batch is not in the DB. Its sequence is reserved,
    so later writes start after it.
  - **No reuse.** The failed WAL is never reused: it is not on the recycle list, no rename takes it as its source, and
    the LOG has neither "adding log F" nor "reusing log F". Later healthy WALs are still recycled and reused.
  - **Reopen.** Every acknowledged write survives two reopens and the failed write does not. The sequence never goes
    back.
  - **DisableFileDeletions.** When file deletions are disabled across the failure, the failed WAL stays on disk. A
    tailing iterator opened before the failure and new iterators never return the failed batch. Once deletions are
    re-enabled, the failed WAL is deleted, not recycled.
  - **Crash sweep.** The file system dies at each mutating operation after the failure, with power loss and with a
    process kill. The sweep covers replacement WAL creation (reuse rename and create), the atomic flush's table file,
    the directory sync, the MANIFEST atomic group, the failed WAL's deletion and the first post-recovery writes. Each
    crash is followed by two reopens. Acknowledged writes are always there. The failed write is there only for a
    complete record (fully written, or a sync error), and only when nothing after the failure was acknowledged. The
    failed WAL gets no I/O after the failure.
  - **Concurrent writers.** Eight writers (sync and non-sync writes, sync or async API) run through two poisoned WALs.
    Every acknowledged write survives, no failed write is ever visible, and no WAL batch holds one.
- `tests/RocksDb.Managed.CompatTests/Wal/WalErrorRecyclingCompatTests.cs` (native 11.12). Every crash image of the same
  sweep, and the completed recovery, is copied to disk and opened twice by each engine with the same
  recycle_log_file_num and recovery mode. Both engines recover identical contents. For the complete-record variants,
  some images hold the failed write in both engines: the crash came before the recovery's MANIFEST commit. Native
  cannot run the recovery itself, because it refuses it.

Expected outcome, not a bug: a failed write whose record reached the WAL can reappear after a crash before the recovery
commits, even after a power loss. Its bytes overwrite synced bytes of the reused file in place. This is the usual
outcome of a write that returned an error. Once the recovery's MANIFEST edit is durable, every column family's log
number is past the failed WAL and no open replays it.

Bugs these tests found (fixed):

| Finding | C++ reference | Fix and regression test |
|---|---|---|
| GetUpdatesSince returned the failed batch after a successful recovery when the failed WAL could still be read (file deletions disabled, an iterator already reading it, or the window between publishing the reserved sequence and deleting the WAL). Its sequence is published, and the next batch continues the run. A WalTailer replica would apply a write the primary does not have. | `WalRecoverySequenceTracker`, `WalIteratorImpl::StopBeforeRecoveryGap` (`db/wal_iterator_impl.cc`), `WALIOStatusCheck` -> `RecordIndeterminateWriteSequence` | **Ported.** `Db/WalRecoverySequenceTracker.cs`. The failed range of every failed WAL write group is recorded in the main and the two_write_queues paths. Upstream records only file-scoped errors, but the port recovers every WAL error. An iterator that reaches the range ends its run with NotFound "Gap in sequence numbers after indeterminate WAL write through sequence N". A tailer then restarts after N or rebuilds. `WalErrorRecyclingTests.FailedWalKeptByDisabledDeletionsIsFencedAndNeverRecycled` fails without the fence. |
| A tailing GetUpdatesSince iterator stopped seeing new records in a reused WAL. The reader had buffered the previous use's stale records past the live end, or dropped them on a checksum mismatch, and the writer then overwrote them in place. The iterator later failed with a sequence gap. | `FragmentBufferedReader` (same behaviour upstream) | **Managed fix.** In a recycled log, a read that returns no record remembers the end of the last complete record. `TransactionLogIterator` reopens the WAL there when the DB has published newer sequences (`FragmentBufferedLogReader.AtStaleTail` / `Reposition`). Logs that are not recycled are unaffected. `WalRecyclingTests.TailingIteratorFollowsReusedWal` |
| Deadlock between the SstFileManager's out-of-space recovery and a flush or compaction. `ClearErrorAsync` read the DB's background error, which takes the DB mutex, while it held the manager's lock. `VersionSet.InstallEdit` calls `SstFileManager.OnAddFile`, which takes the manager's lock, while it holds the DB mutex. | `SstFileManagerImpl::ClearError` | The error is read before the lock is taken. `WalErrorRecyclingTests.RecoveryWithRecyclingNeverReusesTheFailedWal(NoSpace)` hung without the fix. |

### Tailing reused WALs: secondaries and replication (deliberate deviation)

C++ reference: `DBImplSecondary::RecoverLogFiles` / `MaybeInitLogReader` (`db/db_impl/db_impl_secondary.cc`) and
`log::FragmentBufferedReader::ReadRecord` / `TryReadFragment` / `TryReadMore` (`db/log_reader.cc`), `main` (11.14).
The same code ships in the native 11.12 package.

A reused WAL keeps its old size, and the primary overwrites it in place. A reader that tails it, such as a secondary
catching up, a GetUpdatesSince iterator or a WalTailer, reads the new records and then bytes of the file's previous use.
The writer later overwrites those bytes. Upstream's tailing reader mishandles them in three ways:

- **Old record.** When the live end is the header of a record of the previous use, `TryReadFragment` returns
  kOldRecord without consuming the record. `ReadRecord` treats kOldRecord like kEof and loops, so it gets the same
  record again forever. `DBImplSecondary::RecoverLogFiles` holds the DB mutex while this happens. So OpenAsSecondary
  or TryCatchUpWithPrimary never returns. The non-tailing `log::Reader` consumes the record and treats it as EOF.
- **Bad length.** A stale header whose length runs past the block makes `TryReadFragment` read the next block. The rest
  of the current block is skipped. The writer then fills that rest with records the reader never returns. A
  stale zero header does the same (kBadRecord clears the buffer).
- **Bad checksum.** A recycled log ends at the first bad checksum, and the buffer is dropped. The next read starts at
  the next block.

The port keeps the record formats. The tailing reader (`Wal/FragmentBufferedLogReader.cs`) never consumes or skips
bytes of a recycled log that it has not validated:

- An old record, a bad checksum, a header whose record does not fit in the rest of the buffered block, and a zero
  header end the read without consuming anything (`StaleData`). Block trailers are still skipped: they are shorter than
  a recyclable header, and an incomplete record at the end of the file still waits for the writer.
- The reader stays stopped (`AtStaleTail`) until `Reposition`. Reposition opens the WAL again and continues from the
  end of the last complete record, or from the First fragment of an unfinished record.
- `TransactionLogIterator` repositions when the DB has published newer sequences. Since the earlier fix, the replication
  layer's `WalTailer` uses this. The secondary repositions each stale reader at the start of every catch-up
  (`DbImpl.ReadOnly.cs`, `TryRepositionSecondaryWalReader`).

Logs that are not recycled are read as before.

Evidence:

- Unit (`tests/RocksDb.Managed.Tests`):
  - `Db/ReplicationTests.FragmentBufferedReaderNeverSkipsStaleBytesOfARecycledLog`. Over 100 seeds, a recycled log is
    overwritten in place while the reader holds buffered stale bytes. Some seeds use same-size records. Every record
    is read, in order. Without the bad-length check, some seeds lose records.
  - `Db/WalRecyclingTests.SecondaryCatchUpFollowsReusedWal(sameSizeRecords)`. A secondary catches up every 13 writes and
    after each rotation into a reused WAL. Before the fix, the same-size variant hung on the old record. With only the
    old-record fix, the secondary missed records and its sequence fell behind.
  - `Db/WalRecyclingTests.TailingIteratorFollowsReusedWalAtOldRecordHeader`. Before the fix, the iterator hung.
- Replication (`tests/RocksDb.Managed.Replication.Tests`): `ReplicationTests.StreamingFromRecyclingSourceKeepsReplicaIdentical`,
  on the local file system and on MemoryFileSystem. A recycling source streams to a replica, first in the middle of
  reused WALs, then with three concurrent writers and rotations. The replica has the same latest sequence, contents
  and digest. Before the bad-length fix, the stream failed with "Gap in sequence numbers" in most runs: the tailer had
  skipped the rest of a block that the writer filled after the tailer buffered it.
- **Limit, not a bug.** Recycling keeps no WAL for tailers, and WAL_ttl_seconds / WAL_size_limit_MB turn recycling
  off. A tailer that falls a whole recycle cycle behind is reading a WAL that the primary renames and overwrites. The
  rest of that WAL's records are gone. The iterator returns only the genuine records it still had buffered, then ends
  with NotFound "Gap in sequence numbers", so a WalTailer replica resyncs.
  `WalRecyclingTests.TailingIteratorGetsNotFoundWhenItsWalIsReused` covers this. Under 8 CPU hogs, the replication test
  above hit this in 3 of 20 runs. The test now waits for the tailer before each rotation, while the other writers keep
  writing.
- Compat (`tests/RocksDb.Managed.CompatTests`): `Api/SecondaryCompatTests.ManagedSecondaryTailsRecyclingNativePrimary`.
  A managed secondary follows a native 11.12 primary with recycle_log_file_num = 2. The data rows use random-size and
  same-size records, and the secondary catches up in the middle of reused WALs.
- Round trip (`tests/RocksDb.Managed.RoundTrip`): `SecondaryRecyclingRoundTripTests.NativeSecondaryOnRecyclingPrimary`.
  The primary is managed or native. The native secondary runs in a child process. While the primary is live and its
  reused WAL ends at an old record, the native OpenAsSecondary never returns for either primary. A native stack
  showed the thread spinning in `FragmentBufferedReader::TryReadFragment` under `ReadRecord`, `RecoverLogFiles` and
  `OpenAsSecondaryImpl`. Once the primary is closed, its reused WAL is cut to its written size. The native secondary
  then reads every record either engine wrote.

Each of these tests passed 20 runs in a row under 8 CPU hogs (net10.0).

So a native secondary cannot follow a live primary with recycle_log_file_num > 0, whichever engine is the primary. A
managed secondary can follow either.

### Key and value size limit: 1 GiB (deliberate deviation)

C++ reference: `WriteBatchInternal::Put` / `Merge` / `Delete` / `DeleteRange` / `PutEntity` (`db/write_batch.cc`:
"key is too large" / "value is too large" past `std::numeric_limits<uint32_t>::max()`), `MemTable::Add`
(`size_t encoded_len`), `SstFileWriter::Rep::AddImpl`.

- **Upstream:** a key or value may be up to 4 GiB; a memtable entry is one arena allocation of any size.
- **Port:** writes accept keys and values of at most 1 GiB each (`RocksDatabase.MaxKeyLength` /
  `MaxValueLength`), checked in `WriteBatch.BeginRecord` (every record type) and `SstFileWriter.AddImpl` before
  anything is written, and rejected with InvalidArgument; the database stays writable. A memtable entry lives in one
  arena allocation, which is one .NET array, so an entry is capped at `Array.MaxLength` (just under 2 GiB) minus room
  for the skip-list node (`MemTable.Insert`); 1 GiB leaves room for a maximum key and value together.
- **Reading native data:** a database native RocksDB wrote with a larger key or value (up to that 2 GiB entry cap)
  still opens and reads, from the WAL (recovery) and from SSTs. A larger entry fails cleanly: NotSupported from the
  record buffer (`PooledBufferWriter.NextCapacity`), or InvalidArgument "memtable entry too large" in recovery.
- **What it replaced:** the memtable rejected entries over `int.MaxValue / 2` (1 GiB) after the write had started,
  as a fatal background error that stopped every later write, and a native WAL holding a 1 GiB value could not be
  opened. `PooledBufferWriter` computed its doubled capacity in 32 bits, which overflowed past 1 GiB and made every
  later append copy the whole buffer: opening a native WAL with a 1.5 GiB record never finished.
- **Tests:** `DbBasicTests.KeysAndValuesOverTheLimitAreRejectedWithoutStoppingTheDatabase` (every write path, over
  never-touched unmanaged memory), `RocksArrayPoolTests.PooledBufferWriterGrowthStaysGeometricPastOneGiB`, and
  `DbCompatTests.ManagedReadsAValueOverItsWriteLimitThatNativeWrote` (a 1.1 GiB native value in the WAL and in an
  SST; needs about 8 GB of memory, so it runs only with `HUGE_ENTRIES=1`). One such entry costs several times its size
  in memory on its way through recovery and flush (record buffer, memtable entry, the data block while it grows).

### GenericRateLimiter statistics test: timing assumption, not a race

`RateLimiterTests.StatisticsAreRecorded` failed once in a full net10.0 run. Under 12 CPU hogs plus allocating threads,
the old test body failed in about 22% of 300 iterations. Each time, the third request was not counted as delayed
(RATE_LIMITER_DELAYED_REQUESTS_READ was 0). The refill timer granted the second request and woke the test thread. That
thread took longer than the 10 ms refill period to issue the third request. The request then found a refill due and
was granted at once, which is correct (upstream `RequestImpl` refills on the request path in the same way). The
statistics are recorded under the limiter's lock before the grant is signalled, so no statistic was lost or raced.

Fix (test only, plus a seam): `GenericRateLimiter` has an internal constructor that takes a microsecond clock, like the
`clock` argument of upstream's constructor that `util/rate_limiter_test.cc` sets to a mock clock. The test advances a
manual clock. It checks that each later request waits while the clock stands still and is granted by the refill
after one period. The test is stricter now: it asserts exact wait totals (10000 us per delayed request) and the read
histogram sum. Results: 300 iterations under 12 hogs with allocation load, all passed.

## Read path, table options and read statistics (second correctness review, 2026-11-06)

Earlier claims corrected: `ReadTier.MemtableTier` used to make Get / MultiGet skip the table files (and fail with
Corruption "Incomplete: ...") while iterators still read them; upstream does the opposite (`NewInternalIterator` skips
`Version::AddIterators` for kMemtableTier, point lookups are not restricted). `ReadTier.BlockCacheTier` only applied to
filter checks. `ReadOptions.Tailing`, `ValueSizeSoftLimit`, `VerifyChecksums` (per read), `Deadline` / `IoTimeout`,
`optimize_filters_for_hits`, `verify_compression`, `detect_filter_construct_corruption` and `read_amp_bytes_per_bit`
were parsed but had no effect, and seeks inflated BLOOM_FILTER_PREFIX_USEFUL.

| Managed | C++ | Status |
|---|---|---|
| `Table/BlockCacheStatistics.cs` (`TableReadFlags`), `Table/BlockBasedTableReader.cs` (`ThrowIfNoIo`, `Verify`), `Db/TableCache.cs` (`GetReaderForVersion` with flags), `Table/BlockBasedTableReader.MultiGet.cs`, `MultiGetBatch.cs` (`SetIncomplete`) | `BlockBasedTable::RetrieveBlock` / `MaybeReadBlockAndLoadToCache` (no_io), `TableCache::FindTable(no_io)`, `BlockBasedTable::MultiGet` (statuses[i] = Incomplete), `BlockPrefetcher::PrefetchIfNeeded`, `BlockFetcher` (read_options.verify_checksums) | **fixed.** kBlockCacheTier: a data / index block or partition that is not cached fails with Incomplete("no blocking io") ("Result incomplete: no blocking io"), per key for MultiGet; filters that are not cached answer "may match"; no prefetching. A table that is not open fails the read (per key for MultiGet). `VerifyChecksums = false` skips block checksum verification for blocks the read loads (persistent-cache paths keep the table setting). |
| `Db/DbImpl.Read.cs`, `Db/DbImpl.MultiGet.cs` | `DBImpl::GetImpl` (skip_memtable), `MultiGetImpl` (skip_memtable, deadline, value_size_soft_limit), `DBImpl::NewIterator` (kPersistedTier), `NewInternalIterator` (kMemtableTier), `FilePicker::GetNextFile` (L0 range check), `Version::IsFilterSkipped` | **fixed.** kPersistedTier point lookups skip the memtables once WAL-disabled data was written (`has_unpersisted_data_`); kPersistedTier iterators are NotSupported("ReadTier::kPersistedData is not yet supported in iterators."); kMemtableTier iterators see only the memtables. MultiGet: keys left after the values found exceed `value_size_soft_limit` are Aborted (the crossing key is returned); a MultiGet starting after `deadline` fails every key with TimedOut. L0 files are not range-checked when the DB has one non-empty level of at most three files (their filters decide, like upstream; BLOOM_FILTER_USEFUL matches native). Deviation: a merge result counts toward the soft limit with its base value's size. |
| `Table/ReadDeadline.cs` | `PrepareIOFromReadOptions` (file/file_util.h) | **ported (deviation).** A file read that starts once `deadline` has passed fails with TimedOut("Deadline exceeded"); memtable and block-cache hits succeed. The deadline is per thread: set around sync Get / MultiGet / iterator moves, so continuations of async reads on other threads are not checked. `io_timeout` is accepted but not enforced, like PosixFileSystem. |
| `Db/Iterators/Iterator.cs` (`TailingSource`), `Db/DbImpl.Read.cs` (`NewTailingIterator`) | `ForwardIterator` (db/forward_iterator.cc) under `DBIter` at kMaxSequenceNumber | **ported (deviation).** A tailing iterator reads at kMaxSequenceNumber (the snapshot is ignored), so later writes are visible to the next Seek / SeekToFirst / Next, and renews itself when the column family installed a new super version (Next re-seeks the current key and steps past it, like ForwardIterator::Next after RenewIterators). SeekToLast / SeekForPrev / Prev are NotSupported with ForwardIterator's messages. Deviation: the regular iterator stack is rebuilt instead of ForwardIterator's incremental mutable / immutable iterators; `ScanAsync` does not renew. |
| `Table/BlockBasedTableBuilder.cs`, `Table/TableFormatOptions.cs` (`IsBottommost`, `OptimizeFiltersForHits`), `Compaction/CompactionJob.cs` (one line), `Db/Iterators/DbIteratorFactory.cs`, `LevelIterator.cs` | `BlockBasedTableBuilder::Rep` (optimize_filters_for_hits && is_bottommost), `Version::IsFilterSkipped`, `AddIteratorsForLevel` (skip_filters) | **fixed.** Bottommost compaction outputs have no filter (the filter policy name is still recorded); Get / MultiGet / iterators skip filters on the last non-empty level. Filter presence and tickers match native (`ReadOptionsCompatTests.OptimizeFiltersForHitsMatchesNative`). Deviation: upstream also skips loading the filter when a table is first opened for such a lookup; here the filter is loaded and just not consulted. |
| `Table/BlockBasedTableReader.cs` (`PrefixRangeMayMatch`, `RecordSeekFilterResult`, `RecordFilterTruePositive`, `IsLastLevel`), `BlockBasedTableIterator.cs` | `block_based_table_iterator.cc` SeekImpl / SeekForPrev, `FullFilterBlockReader::PrefixMayMatch`, `BlockBasedTable::Get` / `MultiGet` (matched) | **fixed.** Seeks record {NON_,}LAST_LEVEL_SEEK_FILTERED / _FILTER_MATCH (by the level the reader was opened at) and no longer BLOOM_FILTER_PREFIX_USEFUL; point lookups that the filter let through and that found the key record BLOOM_FILTER_{FULL,PREFIX}_TRUE_POSITIVE. All filter tickers equal native's on the same workload (`FilterTickersMatchNative`). |
| `Table/BlockBasedTableBuilder.cs` (`VerifyCompressedBlock`), `Table/Filters/VerifyingFilterBitsBuilder.cs`, `Table/BlockReadAmpBitmap.cs`, `Table/Block.cs`, `Table/BlockIter.cs` | `CompressAndVerifyBlock`, `XXPH3FilterBitsBuilder::MaybePostVerify` / `FilterBlockBuilder::MaybePostVerifyFilter`, `BlockReadAmpBitmap` (table/block_based/block.h), `DataBlockIter::value()` | **ported.** verify_compression decompresses every compressed block and fails with Corruption on a mismatch; detect_filter_construct_corruption checks every added entry against the built filter (Corruption "Corrupted filter content"); deviation: the entries themselves are kept instead of a checksum of their hashes. read_amp_bytes_per_bit attaches a bitmap to data blocks read from the file and records READ_AMP_TOTAL_READ_BYTES / READ_AMP_ESTIMATE_USEFUL_BYTES (identical to native in `TableSafetyOptionsMatchNative`); not tracked for separated key/value blocks. All three are off by default (one branch each). |
| `Table/SstFileReader.cs`, `BlockBasedTableReader.VerifyChecksum` | `table/sst_file_reader.cc`, `sst_file_reader_sync_and_async.h`, `BlockBasedTable::VerifyChecksum` / `VerifyChecksumInMetaBlocks` / `VerifyChecksumInBlocks` | **ported.** Open (largest_seqno = kMaxSequenceNumber), NewIterator (DBIter at the snapshot or kMaxSequenceNumber, no range tombstones, like upstream), Get / MultiGet (MergeInProgress for a merge chain without a base), GetTableProperties, VerifyChecksum, VerifyNumEntries. NewTableIterator / ParseTableIteratorKey are not exposed. |
| `Cache/RowCache.cs`, `Db/TableCache.cs` (`RowCacheKey`), `Db/GetContext.cs` (`ReplayLog`, `Replay`), `Db/DbImpl.Read.cs` / `DbImpl.MultiGet.cs` (row cache paths), `Db/DbImpl.Write.cs` (one check), `Options/DbOptions.cs` (`RowCache`) | `TableCache::Get` / `MultiGet` (CreateRowCacheKeyPrefix, GetFromRowCache, replay log insert), `GetContext::appendToReplayLog`, `replayGetContextLog`, `DBImpl::WriteImpl` (DeleteRange with row_cache) | **ported.** The row cache is a sharded LRU of replay logs keyed like upstream; ROW_CACHE_HIT / MISS match native on the same workload; DeleteRange is NotSupported with a row cache. Deviations: lookups with a read callback, user-defined timestamps or a merge-operand callback bypass it; a read sequence equal to the file's largest seqno uses the no-snapshot key. Not persisted in OPTIONS (as upstream). |
| `Table/BlockBasedTableReader.EmbeddedBlobs.cs`, `Db/Iterators/TableInternalIterator.cs`, `Table/BlockBasedTableBuilder.cs` (`AddEmbeddedBlob`), `Db/SstFileWriter.cs` (`OpenWithEmbeddedBlobs`) | `table/embedded_blob_sst.h`, `db/blob/blob_gen2_format.cc`, `BlockBasedTable::ResolveEmbeddedBlob` / `ValidateEmbeddedBlobIndex`, `EmbeddedBlobResolvingIterator`, `BlockBasedTableBuilder::WriteEmbeddedBlobRecord` / `MaybeExtractEmbeddedBlobs`, `SstFileWriter::OpenWithEmbeddedBlobs` | **ported.** Tables with "rocksdb.embedded.blob.stats" resolve same-file blob indexes (file number 0) to values in Get / MultiGet / iterators and so in compaction (outputs hold plain values); Incomplete with kBlockCacheTier. The writer embeds Put values of at least min_blob_size; native 11.12 ingests and reads its files (`EmbeddedBlobSstCompatTests`). Deviation: wide-column values are not embedded, and same-file blob columns of natively written entities are not resolved. |


## Options layer (second correctness review, 2026-11-06)

| Managed file(s) | C++ reference | Status |
|---|---|---|
| `Db/DbImpl.Options.cs` (`ApplyColumnFamilyOptionsAsync`, `ValidateCfOptions`) | `ColumnFamilyData::SetOptions` / `ValidateOptions` (db/column_family.cc) | **fixed (P1: a rejected SetOptions changed the live options).** The candidate (a full copy of the current options with the changes) is validated with the complete port of `ColumnFamilyData::ValidateOptions` before anything is installed. Before, the memtable options rejected a bad `memtable_protection_bytes_per_key` only after the live options had been overwritten, so every later SetOptions and Flush failed and the bad value was persisted. Ported checks: unordered_write + max_successive_merges, TTL / periodic compaction only for block-based tables, blob GC ranges, read_triggered_compaction_threshold, FIFO + ttl requires max_open_files = -1, the open_files_async rules, protection bytes in {0,1,2,4,8}, `file_temperature_age_thresholds` (FIFO, num_levels = 1, sorted), universal `max_read_amp`. DB::Open and CreateColumnFamily run the same function. Not ported: CheckCompressionSupported, CheckCFPathsSupported (no cf_paths). Deviations: the managed default ttl is the sanitized 30 days, so that value counts as the default in the table-format TTL check; a `compression_manager` other than nullptr is NotSupported (no compression manager plugins). Tests: `DynamicOptionsTests.RejectedSetOptionsChangesNothingAndLaterCallsWork`, `SetOptionsRunsColumnFamilyValidateOptions`; compat `OptionsModelCompatTests.RejectedSetOptionsMatchesNative`. |
| `Options/OptionTypeInfo.cs` (`OptionTable.Struct`), `Options/OptionsBase.cs` | `OptionTypeInfo::ParseStruct` / `Find` (options/options_helper.cc), the compression_opts / compaction_options_fifo parse functions (options/cf_options.cc) | **fixed (P2).** Struct options (compression_opts, bottommost_compression_opts, blob_compression_opts, compaction_options_fifo, compaction_options_universal, metadata_cache_options) apply only the named fields to a copy of the current struct (a partial update used to reset the other fields). They accept `struct.field` names in SetOptions and OPTIONS files and reject unknown fields with "Unrecognized option: struct.field", unless unknown options are preserved (then the field is kept and written back). The legacy scalar forms are ported (`compaction_options_fifo=N`, `compression_opts=w:l:s[:...]` per ParseCompressionOptions). Tests: `DynamicOptionsTests.StructOptionsUpdateOnlyTheNamedFields`, `OptionsFileStructParsing`; compat `OptionsModelCompatTests.StructSetOptionsMatchNative` (same persisted structs as native, same rejections). |
| `Options/ColumnFamilyOptions.cs`, `DbOptions.cs`, `CompressionOptions.cs`, `BlockBasedTableOptions.cs` (`MetadataCacheOptions`), `OptionEnums.cs` (`VerifyOutputFlags`, `PinningTier`), `OffpeakTimeOption.cs` | the `cf_options.cc`, `db_options.cc` and `block_based_table_factory.cc` type maps of 11.12, `options/offpeak_time_info.cc` | **fixed (P2: native OPTIONS files did not load strictly).** Every option of a default native 11.12 OPTIONS file is typed (enums for closed sets) and written back with the same value. Upstream's kDeprecated names are accepted and ignored, the misspelled `memtable_veirfy_per_key_checksum_on_seek` is an alias, and `file_checksum_gen_factory` is written as `nullptr` like native. Mutable as upstream: the CF options of `cf_mutable_options_type_info` and the DB options `max_manifest_space_amp_pct`, `verify_manifest_content_on_close`, `optimize_manifest_for_recovery`, `daily_offpeak_time_utc`, `periodic_compaction_phase_recovery_percent`, `fast_sst_open`, `remote_compaction_manifest_floor`. Behaviour implemented: `memtable_max_range_deletions` (flush once reached), `prefix_seek_opt_in_only` (iterators get total_order_seek, ArenaWrappedDBIter::Init), `daily_offpeak_time_utc` (validated at open and by SetDBOptions; pulls periodic compaction forward during the window, VersionStorageInfo::ComputeFilesMarkedForPeriodicCompaction). Typed only (README "Not ported yet"): the other new options; `max_manifest_space_amp_pct`, `verify_manifest_content_on_close` and `verify_output_flags` belong to the compaction / MANIFEST work. Not included: 11.14-only names (`use_separate_remote_compaction_pool`, `mutex_hold_log_threshold_us`) and `disallow_memtable_writes` (another work stream; the compat test tolerates its absence until then). Compat: `OptionsModelCompatTests.NativeDefaultOptionsFilesLoadStrictlyAndRoundTripEveryValue` (strict `OptionsFile.Load` of a native file with three column families including the stats CF; every value written back identically, struct members compared as sets). |
| `Db/DbImpl.StatsHistory.cs`, `Db/DbImpl.Open.cs`, `Db/DbImpl.ReadOnly.cs`, `ColumnFamily.Options.cs` (`GetStatsHistory`, `StatsHistorySlice`) | `version_edit_handler.cc` (implicit `___rocksdb_stats_history___`), `DBImpl::PersistStats` / `FindStatsByTime` / `GetStatsHistory` / `EstimateInMemoryStatsHistorySize` / `InitPersistStatsColumnFamily` / `PersistentStatsProcessFormatVersion`, `monitoring/persistent_stats_history.cc`, `monitoring/in_memory_stats_history.cc` | **fixed (P2: a native DB with persist_stats_to_disk could not be opened).** The stats column family is opened implicitly, always with OptimizeForPersistentStats options, by DB::Open and read-only opens. With persist_stats_to_disk it is created at open with the format / compatible version keys, and dropped and recreated when they are missing or incompatible. stats_persist_period_sec samples the tickers (first run right away, like run_immediately) and stores the deltas in memory (bounded by stats_history_buffer_size with upstream's 64-bit libstdc++ size estimate) or as `%010d#<ticker>` = decimal delta in the stats CF. Deviation: a persisted scan also ends at a key that does not parse (upstream loops on such keys when end_time is UINT64_MAX). Tests: `StatsHistoryTests` (5); compat `OptionsModelCompatTests.NativeStatsHistoryOpensAndReadsInManaged`, `ManagedStatsHistoryOpensAndIsKeptByNative` (native accepts the managed version keys and keeps the managed samples). |
| `Db/DbImpl.Options.cs` (`ApplyDbOptionsAsync`) | `DBImpl::SetDBOptions` (db/db_impl/db_impl.cc) | **fixed.** No-op detection (MutableDBOptionsAreEqual after the bytes_per_sync = 0 -> 1 MiB fix-up, so as upstream the first call on a default DB is never a no-op): nothing is written then. `DBImpl::ValidateOptions` (daily_offpeak_time_utc) and `ColumnFamilyData::ValidateOptions` of every live CF against the new DB options run before anything changes. SwitchWAL when wal_bytes_per_sync changes or the WALs exceed a lowered max_total_wal_size; stats_persist_period_sec re-registers the persist task; the offpeak window changes in place for all column families. Tests: `DynamicOptionsTests.SetDbOptionsSkipsNoOpsAndValidatesColumnFamilies`, `LoweringMaxTotalWalSizeFlushesTheOldestWal`, `StatsHistoryTests.StatsPersistPeriodIsReRegisteredBySetDbOptions`; compat `SetDbOptionsNoOpAndWalSwitchMatchNative`. |
| `Db/DbImpl.Options.cs` (`SanitizeDbOptions`), `Db/TableCache.cs`, `Env/UnixNative.cs` (`GetMaxOpenFiles`), `Env/EnvFileOptions.cs` (`IRateLimiter.BytesPerSecond`) | `SanitizeOptions` (db/db_impl/db_impl_open.cc), `port::GetMaxOpenFiles`, `table_cache_size` (db_impl.cc) | **fixed.** At open, max_open_files (unless -1) is clipped to [20, RLIMIT_NOFILE] (0x400000 when unknown), the table cache holds max_open_files - 10 readers (was max(max_open_files - 10, 20)), delayed_write_rate = 0 takes the rate limiter's rate (else 16 MiB/s) and a rate limiter turns bytes_per_sync = 0 into 1 MiB; the sanitized values are persisted. SetDBOptions does not clip, as upstream (the capacity is kept at least 1 there). Tests: `DynamicOptionsTests.MaxOpenFilesAndDelayedWriteRateAreSanitizedLikeNative`; compat `MaxOpenFilesAndDelayedWriteRateSanitizedLikeNative` (5 -> 20, 25 -> table cache 15, the same persisted values as native). |
## Second correctness review: compaction, versions and MANIFEST (2026-11-06)

C++ reference: `main` (11.14); native comparisons use the 11.12 package. Unit tests:
`tests/RocksDb.Managed.Tests/Db/CompactionReviewFixesTests.cs`; native comparisons:
`CompatTests/Compaction/CompactionReviewCompatTests.cs` and
`CompactionPickerParityTests.RoundRobinTrivialMovesAdvanceCursorLikeNative`.

| Area | C++ source | Managed | Tests |
|---|---|---|---|
| Write-conflict-boundary snapshots | `DBImpl::GetSnapshotForWriteConflictBoundary`, `SnapshotImpl::is_write_conflict_boundary_`, `SnapshotList::GetAll(oldest_write_conflict_snapshot)`, `TransactionBaseImpl::SetSnapshot`, `WritePreparedTxn::SetSnapshot`, `CompactionIterator` (earliest_write_conflict_snapshot) | **fixed.** `Transaction.SetSnapshot` (all policies) takes a boundary snapshot; the compaction job gets the oldest one (read under the mutex when the job starts: a boundary snapshot taken after the snapshot list was loaded is newer than every input, so the pairs it could need are kept anyway). A SingleDelete + Put pair newer than a transaction snapshot is kept (the SingleDelete and the value-less Put), so the conflict check still sees the write. Flush needs no boundary: the managed flush never drops a SingleDelete or what follows it. Remote compaction workers use kMaxSequenceNumber, as upstream (CompactionServiceInput carries no boundary). | pessimistic: `txn.SetSnapshot`, Put + SingleDelete, flush, history pushed out, CompactRange(kForce), `txn.Put` -> Busy; optimistic: both versions survive the compaction; plain snapshot: the pair is dropped |
| `CompactionFilter::IgnoreSnapshots() = false` | `CompactionJob::SetupAndValidateCompactionFilter`, `BuildTable` | **fixed.** Compactions fail with NotSupported "CompactionFilter::IgnoreSnapshots() = false is not supported anymore." before opening an input; a flush fails the same way when the factory filters flushes (ShouldFilterTableFileCreation(kFlush)). | filter, factory and flush-factory cases |
| ReFitLevel / change_level | `DBImpl::ReFitLevel`, `DBImpl::CompactRange` (DisableManualCompaction + PauseBackgroundWork around it) | **fixed.** Aborted "Moving more than 1 file from non-L0 to L0 is not allowed ..."; NotSupported for ongoing compaction output in between levels and for a second refit; a kRefitLevel compaction is registered (files marked being compacted) while LogAndApply releases the mutex; manual compaction is disabled around the refit, so a concurrent CompactRange / CompactFiles fails with Incomplete(kManualCompactionPaused) like upstream. Deviation: flushes are not paused (PauseBackgroundWork also stops flushes upstream); they only add L0 files with newer epoch numbers, and the refit range is registered. | Aborted check; a CompactRange and a CompactFiles started at `DBImpl::ReFitLevel:PostRegisterCompaction` fail with Incomplete; 40 refits racing CompactRange loops: no background error, all keys readable |
| VersionBuilder consistency checks | `VersionBuilder::CheckConsistency` / `CheckConsistencyDetails` (`force_consistency_checks`) | **fixed.** Checked before a LogAndApply edit is written and on the recovered version: L0 newest first (epoch number, or seqnos when an L0 file has no epoch: kMightMissing), no overlapping L0 files of one epoch, sorted non-overlapping L1+, no blob file that is entirely garbage; Corruption "force_consistency_checks: VersionBuilder: ...". The table/blob link check holds by construction (`BlobFileMetaData.Build` derives the links from the table files). Upstream always checks in debug builds; the managed port follows the option in all builds. | live edit with overlapping L1 files rejected (nothing written); MANIFEST with overlapping L1 files fails to open with Corruption (opens with the checks off); unsorted / same-epoch overlap unit cases. Native 11.12 opens the same MANIFEST without an error but does not present the overlapping files either (0 files at L1). |
| Compaction output validation | `OutputValidator` (`db/output_validator.cc`), `CompactionOutputs::AddToOutput`, `CompactionJob::VerifyOutputFiles` (`verify_output_flags`, `paranoid_file_checks`) | **fixed.** Every output key is checked against the previous key of its output file (one comparison with the output's largest key, which the job keeps anyway): "Compaction sees out-of-order keys." / "Compaction tries to write a key without internal bytes." With paranoid_file_checks or kVerifyIteration the rolling NPHash64 of keys and values is kept per output and compared after reading the file back; kVerifyBlockChecksum reads every data block with checksum verification (meta blocks are verified when the reader opens the file, so the block pass and the iteration pass are one scan); kVerifyFileChecksum recomputes the file checksum. Outputs are verified at the end of each subcompaction. New typed option `ColumnFamilyOptions.VerifyOutputFlags` (`verify_output_flags`, mutable). `paranoid_file_checks` also verifies flush outputs (BuildTable's read-back, "Audit #5: flush behaviour"). Cost: compaction CPU within noise, see docs/perf.md. | comparator reordered after picking -> out-of-order Corruption; corrupted output detected for paranoid / each flag, unnoticed without; the two upstream regression tests (iteration without paranoid, all flags) |
| oldest_ancestor_time of outputs | `CompactionJob::OpenCompactionOutputFile` / `FinishCompactionOutputFile`, `Compaction::MinInputFileOldestAncestorTime`, `FileMetaData::TryGetOldestAncestorTime` | **fixed.** The time comes from the inputs overlapping the subcompaction range, refined per finished output to the inputs overlapping its key range (MANIFEST value; the table property keeps the subcompaction value like upstream); a file without a MANIFEST value uses `rocksdb.creation.time` of an open table instead of its file creation time. | multi-output compaction of old and new data with ttl: outputs of new data are not TTL-expired |
| MANIFEST size auto-tuning | `VersionSet::TuneMaxManifestFileSize`, `ProcessManifestWrites` (25% relaxation for `IsForegroundOperation` batches), `WriteCurrentStateToManifest` (kLastCompactedManifestFileSize), `VersionSet::Close` (verify_manifest_content_on_close) | **fixed.** Rotation at max(max_manifest_file_size, last compacted size * (100 + max_manifest_space_amp_pct) / 100), +25% for batches with ingestion, import, DeleteFilesInRanges or CF create/drop edits; new MANIFESTs end the snapshot with the kLastCompactedManifestFileSize record (before the managed writer's next-file-number record, which belongs to the batch edit upstream) and recovery reads it. verify_manifest_content_on_close re-reads the MANIFEST on close and rewrites it once when corrupt (MANIFEST_VALIDATION_FAILURE_COUNT); a second failure makes close throw Corruption after the close finished. New typed options `DbOptions.MaxManifestSpaceAmpPct` (500) and `VerifyManifestContentOnClose` (mutable). The unconditional MANIFEST size check of `VersionSet::Close` (rewrite on a size mismatch) is ported since "Audit #5: flush behaviour". Deviation: the OnIOError listener calls are not ported. | rotation rule per write for pct 0 / 100 / 500; ingestion within the relaxed limit does not rotate, a flush does; record present; corrupted MANIFEST rewritten on close. Native writes the record (managed decodes it) and opens managed MANIFESTs with it. |
| db_paths | `SanitizeOptions` (db_paths), `LevelCompactionBuilder::GetPathId`, `UniversalCompactionBuilder::GetPathId`, `CompactionPicker::CompactRange` (target_path_id) | **fixed.** Path id i names db_paths[i] (the DB directory is path 0 only when db_paths is empty; before, it was always path 0, shifting native path ids); manual compactions write to CompactRangeOptions.TargetPathId; automatic leveled / universal compactions place outputs with the upstream GetPathId (incremental universal size-amp compactions use path 0, as upstream); obsolete-file scans include the DB directory when db_paths does not name it. | GetPathId vectors (leveled, universal); flush to path 0 and CompactRange(target_path_id = 1) to path 1; native opens the DB with the same db_paths and finds every file, and vice versa |
| Periodic obsolete-file scan | `DBImpl::FindObsoleteFiles` (doing_the_full_scan, delete_obsolete_files_period_micros) | **fixed.** After a purge a full scan runs when the period has elapsed (every purge with 0). Deviation: runtime scans keep temp files and MANIFESTs newer than the current one (in-flight writes the managed port does not register as pending outputs); the scans at open delete them as before. | orphan table file kept with the default period, deleted with 0 |
| Round-robin cursor on trivial moves | `DBImpl::BackgroundCompaction` (trivial-move branch: AddCompactCursor for kLevelMaxLevelSize) | **fixed** (see the corrected row in "Compaction completeness" above). | lock step with ascending keys vs native: shapes, moves and persisted cursors identical (fails without the fix) |
| FIFO trivial copy | `Compaction::is_trivial_copy_compaction`, `DBImpl::CopyTrivialCompactionFiles` | **fixed.** A FIFO kChangeTemperature compaction with allow_trivial_copy_when_change_temperature copies the file (trivial_copy_buffer_size reads, IO_LOW, synced) to a new number with the new temperature and the input's metadata and unique id. Deviation: no OnTableFileCreationStarted/Finished notifications and no per-file LOG lines for the copy. | copy byte-identical with the option, rewrite without; native opens and reads the copied files |

## Recovery and write path (second review, 2026-11-06)

| Managed | C++ | Status |
|---|---|---|
| `Db/DbImpl.Open.cs` (`RecoverLogFilesAsync`, `ProcessLogFilesAsync`) | `DBImpl::ProcessLogFile` (`flushed`), `MaybeFlushFinalMemtableOrRestoreActiveLogFiles` | **fixed (P1).** With avoid_flush_during_recovery, a memtable that filled up during the replay was flushed, but the rest stayed in the memtable, so the column family's log number could not advance and the next open replayed the WALs again on top of the flushed data (merge operands applied twice: 5828 instead of 3000). Like upstream, a flush during recovery now makes recovery flush every column family at the end and advance its log number past the replayed WALs. Tests: `DbBasicTests.AvoidFlushDuringRecoveryWithMidRecoveryFlushDoesNotReplayTwice`; compat `RecoveryWritePathCompatTests.AvoidFlushDuringRecoveryWithFullMemtableIsNotReplayedTwice` (each engine recovers twice, then the other opens). |
| `Db/DbImpl.Write.cs` (`ThrottleLowPriWritesAsync`), `Db/Compaction/WriteController.cs` (`LowPriRateLimiter`) | `DBImpl::ThrottleLowPriWritesIfNeeded`, `WriteController::low_pri_rate_limiter_`, `RecalculateWriteStallConditions` (delayed_write_rate / 4) | **ported.** WriteOptions.LowPri was ignored. While the write controller needs compaction to speed up (stop, delay or compaction pressure), a low_pri write with no_slowdown fails with Incomplete "Low priority write stall"; otherwise it is charged to a 1 MiB/s generic rate limiter (IO_HIGH, in chunks of at most the burst size; async writes wait asynchronously). With 2PC, batches with a commit or rollback marker are exempt. When a delay ends the limiter's rate becomes 1/4 of the delayed write rate. Like upstream, the condition is read outside the DB mutex. The limiter is created on first use. Test: `DbBasicTests.LowPriWritesAreThrottledUnderCompactionPressure`. Not ported: the PERF write_delay_time timer around the wait. |
| `Options/ColumnFamilyOptions.cs` (`DisallowMemtableWrites`), `Db/DbImpl.Write.cs` (`CfForInsert`, `ValidateColumnFamilies`), `Db/DbImpl.Open.cs` | `advanced_options.h` disallow_memtable_writes, `MemTableInserter::SeekToColumnFamily`, `WriteBatchInternal::GetColumnFamilyIdAndTimestampSize`, `DBImpl::ValidateOptions` | **ported.** OPTIONS name `disallow_memtable_writes` (immutable). Writes to such a column family fail with InvalidArgument "This column family has disallow_memtable_writes=true"; WAL replay into one fails the open with the same error; the default column family cannot set it. Deviation: upstream rejects at WriteBatch::Put(handle); the managed WriteBatch records column family ids only, so the write path checks the batch before the WAL (only once some column family sets the option, one volatile read otherwise) and the whole batch is rejected; SeekToColumnFamily's check stays as the backstop. Not ported: SanitizeOptions' switch to the vector memtable (MarkReadOnly enforcement). Tests: `DbBasicTests.DisallowMemtableWrites` (port of DBBasicTest.DisallowMemtableWrite); compat `RecoveryWritePathCompatTests.DisallowMemtableWritesAgreesWithNative` (OPTIONS both ways, identical messages). |
| `Db/WriteThread.cs` (`EnterAsBatchGroupLeader`) | `WriteThread::EnterAsBatchGroupLeader` (r_list) | **fixed (throughput).** The group stopped at the first incompatible writer. Incompatible writers now stay queued in order and the compatible ones behind them join (upstream's r_list grafted after the group). Criteria now include protection_bytes_per_key and the growth limit is max_write_batch_group_size_bytes / 8 (was a fixed 128 KiB, equal for the default 1 MiB). rate_limiter_priority (WAL writes are not rate limited) and WBWI ingestion are not ported, so those criteria never apply. Test: `DbColumnFamilyAndConcurrencyTests.WriteGroupTakesCompatibleWritersBehindIncompatibleOnes`. |
| `Db/DbImpl.Write.cs` (`InsertGroupSerially`, `InsertWritersSerially`, `FinishParallelGroup`, `LeadMemTableGroup`, `HandleMemTableInsertFailure`) | `DBImpl::WriteImpl` / `PipelinedWriteImpl` ("Don't publish a partial batch write"), `HandleMemTableInsertFailure`, `WriteBatchInternal::InsertInto(write_group)` | **fixed.** A failed memtable insert used to be reported to its writer only: the group was still published and the DB kept accepting writes. Now the serial insert stops at the first failure (InsertInto returns it; the leader reports it too), the group's sequences are not published, and a fatal background error with reason kMemTable stops further writes; a reopen recovers the batch from the WAL. Deviation (stricter): upstream checks only the status of the writer that finishes a parallel group last (a TODO there); the port checks every writer of the group. unordered_write publishes before its inserts and, like upstream, does not call HandleMemTableInsertFailure. Deviation: once a column family was dropped, batches written without column family validation (writes through a dropped `ColumnFamily` handle) are checked before the WAL and fail with InvalidArgument "Invalid column family specified in write batch"; upstream lets them reach the memtable insert (SeekToColumnFamily), where the failure is a fatal background error. A drop that races with a write still ends that way. Not ported: SetAttemptTruncateSize of the failed group's WAL record. Test: `KvProtectionTests.ParallelMemtableInsertDetectsCorruptedEntry` (now asserts the background error, the unpublished group and recovery after reopen). Superseded by audit #4 ("Failed memtable insert in a write group" under "Known deviations recorded by this audit"): upstream does propagate `write_group->status`, every writer of the group now fails, SetAttemptTruncateSize is ported, and unordered_write sets the background error of WriteStatusCheck. |

## Second review: DB API, properties, EVENT_LOG, PerfContext, Raft

Tests: `tests/RocksDb.Managed.Tests/Db/DestroyAndShutdownTests.cs`, `Features/PerfContextTests.cs`,
`Features/PropertiesAndStatisticsTests.cs`, `tests/RocksDb.Managed.CompatTests/Api/{Destroy,EventLog,
PropertiesStatistics}CompatTests.cs`, `tests/RocksDb.Managed.Replication.Tests/BuildingBlockTests.cs`.

| Finding | C++ | Fix |
|---|---|---|
| `rocksdb.estimate-num-keys` clamped the memtable and table parts separately (native 50, managed 100 after deleting half the flushed keys) | `InternalStats::HandleEstimateNumKeys`, `VersionStorageInfo::GetEstimatedActiveKeys` | **fixed.** One sum (memtables + immutable memtables + estimated active table keys) minus twice the memtable deletes, clamped once; the table part uses the files whose entry stats are loaded (no table reads) and scales by files / samples. Compat: three LSM shapes give native's values. |
| No DestroyDB | `DestroyDB` (db_impl.cc), `DeleteUnaccountedDBFile` / `DeleteExistingTrashDBFile` (file_util.cc) | **ported** (`RocksDatabase.Destroy` / `DestroyAsync`, `Db/DestroyDb.cs`). LOCK first (an open DB fails with IOError and nothing is deleted), every parsed file of the DB directory (METADB-N recursively), trash, db_paths tables / blobs, the archive and a separate wal_dir, through the SstFileManager when set; directories removed in std::set order like upstream, so a DB (or WAL) directory whose `archive` existed stays behind empty, as with native. A missing directory succeeds (upstream's info logger creates it). Compat: native- and managed-created DBs destroyed by either side leave the same files. Deviations: one SstFileManager trash queue instead of a per-call trash bucket (waits for all of the manager's trash); cf_paths not searched (not ported). |
| No public CancelAllBackgroundWork, no OnDBShutdownBegin | `DBImpl::CancelAllBackgroundWork`, `NotifyOnDBShutdownBegin`, `EventListener::OnDBShutdownBegin` | **ported** (`RocksDatabase.CancelAllBackgroundWork(wait)` / async, `EventListener.OnDBShutdownBegin`). Shutdown flush unless already shutting down, CompactionService.CancelAwaitingJobs, OnDBShutdownBegin once per instance (also from Close and from a failed open, with a null DB there), then the shutdown state; Close after it does not flush again. Tests: listener_test.cc's OnDBShutdownBeginOnceForCancelAndClose / OnFailedOpen. |
| Missing properties | `ppt_name_to_info` (internal_stats.cc) | **fixed.** Every name of ppt_name_to_info now answers: compression-ratio-at-level&lt;N&gt; (GetEstimatedCompressionRatioAtLevel), cf-write-stall-stats / db-write-stall-stats (+ map forms; also the "Write Stall (count)" line and map entries of cfstats / dbstats, counted at each RecalculateWriteStallConditions and at WriteBufferManager stalls), block-cache-entry-stats (now the CacheEntryRoleStats text / map) and fast-block-cache-entry-stats (CacheEntryStatsCollector's 10 s / 180 s reuse), num-immutable-mem-table-flushed, num-running-remote-compactions, num-running-bottom-compactions, num-running-compaction-sorted-runs (L0 files + other levels of the registered non-trivial compactions; upstream counts the CompactionMergingIterator children), compaction-abort-count (0: AbortAllCompactions not ported), num-unscheduled-compactions (queued column families), is-file-deletions-enabled, min-log-number-to-keep, min-obsolete-sst-number-to-keep, obsolete-sst-files-size, estimate-oldest-key-time (FIFO without allow_compaction only), live-sst-files-size-at-temperature&lt;N&gt;. num-files-at-level&lt;N&gt; with N &gt;= num_levels is null (was "0"); total-sst-files-size counts the distinct files of every live version (was the current one); the dbstats map uses upstream's keys (db.wal_bytes_written, write-buffer-manager-limit-stops, db.uptime; was db.wal_bytes). Flushes now record min_log_number_to_keep also with a single column family (GetDBRecoveryEditForObsoletingMemTables), as native's MANIFEST does. Compat: the deterministic values equal native's on the same workload; the stall counts are non-zero on both sides. Deviations: the cache entry stats text has seed 0 and table_size 0 and occupancy = entry count (the managed caches expose no hash table); remote-compaction-pool-threads is not a property in 11.12 and not ported. |
| EVENT_LOG records missing | event_helpers.cc, db_impl_open.cc, db_impl_compaction_flush.cc, external_sst_file_ingestion_job.cc, flush_job.cc, compaction_job.cc | **fixed.** table_file_deletion, blob_file_creation, blob_file_deletion, trivial_move, recovery_started, recovery_finished / recovery_failed and ingest_finished are written, and flush_started (total_num_input_entries, num_range_deletes, the real flush_reason string), flush_finished (blob_file_head / tail, immutable_memtables), table_file_creation (checksum, sequence range, the table_properties object, oldest_blob_file_number, status), compaction_started (every input level, oldest_snapshot_seqno) and compaction_finished (cpu micros, blob outputs, num_subcompactions, output_compression, single-delete counters, blob head / tail) now carry upstream's keys in upstream's order; trivial moves log no compaction_finished. Events logged while opening are written after the LOG header. Compat: same workload, same keys in the same order for all 12 event types (and the TableProperties keys of table_file_creation). Deviations: job ids of file deletions are 0; checksums are hex in blob_file_creation; table_file_creation leaves out user-collected properties; seqno_to_time_mapping is "N/A" or "(mapping)" instead of the human-readable mapping; num_subcompactions is always 1. |
| No PerfContext / IOStatsContext | perf_context.h / .cc, perf_context_imp.h, perf_step_timer.h, perf_level.cc, iostats_context.h / .cc | **ported** (`PerfContext`, `PerfMetric` with upstream's 120 metrics generated from DEF_PERF_CONTEXT_METRICS, `PerfLevel`, `IOStatsContext`, `IOStatsMetric`). Thread-local contexts and level, Reset, ToString(exclude_zero_counters) in upstream's format. Updated metrics: user_key_comparison_count (InternalKeyComparator user-key compares), get_from_memtable_count / time, get_from_output_files_time, block_cache_hit_count, block_read_count / byte / time (async reads: count and bytes only), bloom_sst_hit / miss_count (whole-key full filters), iter_seek / next / prev_count, seek_child_seek_count, seek_on / next_on / prev_on_memtable_count, seek_internal_seek_time, internal_key_skipped_count, internal_delete_skipped_count, internal_recent_skipped_count (forward iteration), write_wal_time, write_memtable_time (serial memtable writes); IOStats bytes_read (sync and page-cache-hit reads of LocalFileSystem), bytes_written, fsync_nanos. Zero-cost when disabled: every point reads one static counter of enabled threads; see docs/perf.md for the before/after numbers. Deviations: default level Disable (upstream kEnableCount); IOStats bytes counted only while the thread's level is at least EnableCount (upstream: always); no per-level contexts; mutex, condition, CPU and env timers stay 0; other metrics not updated stay 0. |
| Raft follower commit index used `min(leaderCommit, myLatest)` | Raft §5.3 (AppendEntries receiver rule 5) | **fixed.** `min(leaderCommit, prevLogSeq)`: a heartbeat carries no entries, so only the prefix ending at prevLogSeq is known to match the leader's log; a deposed leader's divergent tail is no longer reported committed. Test: a follower with a term-2 tail past the leader's prevLogSeq commits only up to prevLogSeq and resyncs on a term mismatch inside the tail. |

## TTL merges, merge failure scope, FullMergeV3, transaction APIs

Second correctness review, TTL / merge / transaction items. C++ reference: `main` (11.14); native: the 11.12 package.

| Managed file(s) | C++ source | Status | Tests |
|---|---|---|---|
| `Db/DbWithTtl.cs` (`TtlMergeOperator`) | `utilities/ttl/db_ttl_impl.{h,cc}` (TtlMergeOperator::FullMergeV2 / PartialMergeMulti, RegisterTtlObjects, ttl_merge_op_type_info) | **fixed (P2: merges read the 4-byte time suffix; a native TTL DB with merges was misread).** SanitizeOptions now wraps the column family's merge operator. The suffix is removed from the base value and every operand (a zero-copy operand view, `MergeOperands.WithoutSuffix`) before the user operator, its failure scope is passed through, and the current time is appended to full and partial merge results. A base value or operand shorter than 4 bytes fails the merge (upstream logs and returns false), which surfaces as Corruption / MergeOperatorFailed. OPTIONS: `{id=TtlMergeOperator;user_operator=<id>;}`, byte-identical to native, and `MergeOperator.CreateBuiltin` recreates it. Upstream records no statistics in TtlMergeOperator (NUMBER_MERGE_FAILURES is MergeHelper's, which the port does not record). | `TtlDatabaseTests` (StringAppend and UInt64Add through memtable, flush, compaction and reopen; merge results stamped with the merge time; short operand / base value; partial merge); compat `MergeOperatorCompatTests.TtlMergesMatchNativeDbWithTtl` (stringappend, uint64add): native DBWithTTL writes timestamped puts / merges / deletes (SST + WAL), managed reads the same values, adds merges, flushes and compacts, native reads managed's results and compacts; both OPTIONS files name the operator identically |
| `Db/DbWithTtl.cs` (`TtlDatabase`, `TtlColumnFamily`, `TtlCompactionFilterFactory`) | `DBWithTTL::Open` (descriptors + ttls, read_only), `DBWithTTLImpl::SanitizeOptions`, `CreateColumnFamilyWithTtl`, `CreateColumnFamily`, `SetTtl`, `GetTtl`, `Merge`, `Write` | **ported.** Per column family TTLs (InvalidArgument when the counts differ), OpenReadOnly, CreateColumnFamilyWithTtl (CreateColumnFamily = TTL 0), Merge / Put / Delete / Get / iterators per column family. SanitizeOptions like upstream: a user `CompactionFilter` is wrapped by a TtlCompactionFilter (then there is no TTL factory: GetTtl is InvalidArgument and SetTtl is a no-op, as upstream); otherwise a TtlCompactionFilterFactory wraps the user `CompactionFilterFactory` (which the port used to drop). Deviations: a default column family not listed at open is given the TTL machinery with TTL 0 (upstream's DB::Open adds it with unsanitized options); SetTtl also applies to compactions already running that use the shared TTL filter. | `TtlDatabaseTests.ColumnFamiliesHaveTheirOwnTtl`, `UserCompactionFilterAndFactoryAreWrapped` |
| `Db/MergeOperator.cs`, `Db/MergeHelper.cs`, `GetContext.cs`, `Iterators/DbIter.cs` | `db/merge_operator.cc` (FullMergeV3), `include/rocksdb/merge_operator.h` (OpFailureScope, MergeOperationInputV3 / OutputV3), `db/merge_helper.cc` (TimedFullMergeCommonImpl, the TimedFullMergeImpl visitors, MergeUntil) | **ported.** `FullMerge(..., out MergeOperationFailureScope)` (FullMergeV2's op_failure_scope) and `FullMergeV3(in MergeOperationInputV3, ref MergeOperationOutputV3)`: the base value is none / plain / wide columns and the result a plain value (`NewValue`) or columns (`AddColumn`, sorted afterwards); the default implementation is upstream's (V2 directly, or on the default column keeping the other columns). Every merge (Get, MultiGet, iterators, WBWI, flush and compaction) goes through FullMergeV3. Value-only callers take the default column of a wide result; GetEntity, iterators and MergeUntil keep the entity (kTypeWideColumnEntity output). kDefault reads as kTryMerge; in MergeUntil a kMustMerge failure returns MergeInProgress with the operands kept (with a base value, the iterator is left on it so it is output after them); other failures throw Corruption / MergeOperatorFailed. Reads fail on every scope, as upstream. Deviations: upstream's third result form (an existing operand by reference) is not offered; the 4 GB result check is not ported. The WBWI read paths still merge an entity base on its default column (equivalent to the default FullMergeV3; an operator overriding FullMergeV3 sees a plain base there). | `MergeOperatorV3Tests` (port of DBMergeOperatorTest.MergeOperatorFailsWithMustMerge: three cases x three positions, before flush, after flush and after compaction, iterator directions, GetMergeOperands; kDefault / kTryMerge fail CompactRange; a V3 operator turning plain bases into entities and updating entity bases through memtable, flush and compaction; the default V3 on entities with and without a default column) |
| `Utilities/Transactions/Transaction.cs`, `PessimisticTransaction.cs`, `OptimisticTransactionDatabase.cs`, `WriteUnpreparedTxn.cs`, `IndexedWriteBatch.cs`, `LockTracker.cs`, WBWI | `transaction_base.cc` (MultiGet, MultiGetForUpdate, Put/Merge/Delete/SingleDelete with assume_tracked, GetNumPuts/PutEntities/Deletes/Merges/Keys, GetElapsedTime, DisableIndexing / GetBatchForWrite, SavePoint counters, Reinitialize), `pessimistic_transaction.cc` (TryLock assume_tracked, SetLockTimeout), `optimistic_transaction.cc` (TryLock) | **ported.** MultiGet reads through WBWI MultiGetFromBatchAndDB with the transaction's DB reader (WriteUnprepared: one read callback for all keys); MultiGetForUpdate locks / tracks every key first and fails as a whole. assume_tracked writes skip validation and re-tracking; a pessimistic transaction rejects an untracked key with InvalidArgument "assume_tracked is set but it is not tracked yet" (deviation: the port releases the lock it took for that write; upstream keeps it without tracking it, so it is never released); optimistic transactions ignore it (upstream asserts). Counters are restored by RollbackToSavePoint and reset by Clear / Reinitialize; ElapsedTime is a TimeSpan. DisableIndexing appends without indexing (and without sub-batch counting, like upstream's plain WriteBatch); a rebuild of the index (RollbackToSavePoint) indexes everything. upstream's GetForUpdate has no assume_tracked (do_validate exists already). | `TransactionTests` on WriteCommitted, WritePrepared and WriteUnprepared: ports of AssumeExclusiveTracked, MultiGetBatchedTest, DisableIndexingTest (not WriteUnprepared, as upstream), the SavepointTest counters and the TimeoutTest SetLockTimeout part; `AssumeTrackedOnUntrackedKeyIsInvalidArgument`, `MultiGetForUpdateLocksAllKeys`; `OptimisticTransactionTests.MultiGetForUpdateTracksKeys` |
| Transaction and WBWI reads over a DB merge chain | `WriteBatchWithIndex::GetFromBatchAndDB` (MergeAcrossBatchAndDB), `BaseDeltaIterator` | verified: batch operands over a DB value that is itself an unresolved chain (Put in one SST, operands in a second SST and in the memtable, and a chain without a base value) give the same values through GetFromBatchAndDB, MultiGetFromBatchAndDB, GetEntityFromBatchAndDB, the base-delta iterator in both directions, also at a snapshot inside the chain, and transaction Get / GetForUpdate / MultiGet / iterator on all write policies. | `WriteBatchWithIndexTests.BatchMergesOverDbMergeChainAcrossMemtableAndFiles`, `TransactionTests.BatchMergesOverDbMergeChainAcrossMemtableAndFiles` |

Observation (fixed by "Audit #5: flush behaviour"): the port's flush did not run the merge helper, so in a TTL database a
merge result was stamped at the first compaction instead of at the flush. The flush now merges operands onto a base
value of the same memtables, as native does.

Performance (BenchmarkDotNet, net10.0, `MergeBenchmarks.cs` / `ScanBenchmarks.cs`, a shared 4-core container with load
average 11-23 from other jobs, so absolute numbers are noisy). The default merge path detects (once per operator type)
that neither FullMergeV3 nor the failure-scope overload is overridden and calls FullMerge directly: `FullMergeBenchmarks`
measures MergeHelper.TimedFullMerge at the same cost as the bare virtual FullMerge call (UInt64Add with base 27.15 vs
27.41 ns, StringAppend 44.5 vs 46.6 ns, both "-" allocated). Before / after the change: `MergeCompactionBenchmarks`
(bottommost CompactRange of 50,000 keys x Put + 4 UInt64Add operands over 5 L0 files) median 42.2 ms / 38.4 ms (same
816 KB allocated per compaction); `MergeScanBenchmarks` (5 operands per key over 4 L0 files + memtable) 9.54 / 8.29 ms
(24-byte operands) and 50.4 / 52.0 ms (1 KiB), "-" allocated. A first version that went through the FullMergeV3 adapter
for every merge cost about 30 ns more per merge, hence the fast path.

## Combinatorial round trips (2026-11-06)

Findings of the pairwise option matrix, the crash matrix and the 2PC round trips in `tests/RocksDb.Managed.RoundTrip`
(see [testing.md](testing.md), "The option matrix"). C++ reference: `main` (11.14); native: the 11.12 package.

| Finding | C++ source | Status | Tests |
|---|---|---|---|
| Get / MultiGet looked at one file per sorted level | `FilePicker::GetNextFile` (db/version_set.cc): `if (curr_level_ > 0 && cmp_largest < 0)` ends the level, so a key equal to a file's largest user key continues with the next file; `FilePickerMultiGet` likewise | **fixed (P1: wrong read results).** The versions of one user key can span adjacent files of a level (compaction outputs are cut at the target size by internal key, upstream as well). When the lookup was not done in the first file (merge operands whose base value is in the next file, or only versions newer than the snapshot), the managed Get, GetAsync (also with timestamps), MultiGet and MultiGetAsync went on to the next level: a merge chain lost its base value (Get returned just the operands while iterators were right) or an older snapshot missed its value. The matrix found it on a DB with snapshots, 4-subcompaction compactions and 1 KiB blocks (native read the same files correctly). | `DbMultiGetTests.KeyVersionsSpanningFilesOfALevel` (fails without the fix); `MatrixRoundTripTests` |
| `TransactionDatabase.Write` locked and wrote every record of the batch | `PessimisticTransaction::LockBatch` (utilities/transactions/pessimistic_transaction.cc): its handler overrides PutCF, PutEntityCF, MergeCF and DeleteCF only; the WriteBatch::Handler defaults (include/rocksdb/write_batch.h) return InvalidArgument | **fixed.** A SingleDelete on a non-default column family ("non-default column family and SingleDeleteCF not implemented"), a DeleteRange ("DeleteRangeCF not implemented"), a TimedPut and a blob index now fail the write with InvalidArgument before anything is locked or written; a SingleDelete on the default column family is accepted without locking the key, as upstream. | `TransactionTests.WriteBatchWithUnsupportedRecordsIsRejected` (all write policies); `TransactionRoundTripTests` |
| unordered_write with manual_wal_flush hangs native | `DBImpl::ConcurrentWriteGroupToWAL` holds `wal_write_mutex_` and calls `WriteToWAL`, which locks it again when `manual_wal_flush_ && !two_write_queues_` (db/db_impl/db_impl_write.cc; the "two queues: already held" assumption misses unordered_write without two_write_queues). Same code on main | **native bug (11.12 and main).** The first write self-deadlocks (stack: rocksdb_write, WriteImpl, WriteImplWALOnly, ConcurrentWriteGroupToWAL, WriteToWAL, Mutex::Lock). The combination is excluded from both matrices. | `MatrixRoundTripTests.Excluded`, `CrashMatrixRoundTripTests.Excluded` |
| Native iterators return freed memory for blob values merged with the max operator | `DBIter::MergeWithBlobBaseValue` (db/db_iter.cc) calls `blob_state_.Reset()` after `MergeWithPlainBaseValue`; when the operator's result is the base value itself (MaxOperator sets `existing_operand`), `MergeHelper::TimedFullMerge` returns it as `pinned_value_`, which then points into the released blob buffer. Same code on main | **native bug (11.12 and main).** Native scans returned values whose first 32 bytes were heap garbage; native point lookups and the managed iterator (which copies the merge result) return the right value. The matrix gives no blob files to column families with the max operator. | `MatrixRoundTripTests.ApplyCf` |
| Hash index and hash skip list with keys outside the prefix extractor's domain | `HashIndexBuilder::AddIndexEntry` and `BlockPrefixIndex::GetBlocks` (table/block_based/index_builder.h, block_prefix_index.cc) and `HashSkipListRep` call `Transform` without `InDomain`; a fixed prefix longer than the key reads past it | **outside the contract (undefined behaviour upstream).** Native 11.12 then misses such keys (Get NotFound for the empty key and 1- to 3-byte keys with a 4-byte fixed prefix); the managed port finds them. The matrix uses the hash index and the hash skip list only with the capped prefix extractor (every key in domain). | `MatrixRoundTripTests.AllKeysInDomain` |
| inplace_update_support with range deletions | `MemTable::Update` (db/memtable.cc): an in-place update keeps the overwritten entry's sequence number ("existing_seq prevails") | **upstream semantics, matched by the port.** A range tombstone written between the two puts deletes the new value in both engines. inplace_update_support also breaks snapshot reads. The matrix uses neither range deletions nor snapshots with in-place updates. | `MatrixRoundTripTests.Build` |
| ingest_behind and allow_global_seqno=false placement rules | `ExternalSstFileIngestionJob::CheckLevelForIngestedBehindFile` (refuses while files with sequence number 0 are above the last level), `AssignLevelAndSeqnoForIngestedFile` (FIFO always ingests into L0 with a global seqno; open snapshots force one) | **verified: both engines agree**, including the "Global seqno is required, but disabled" failures. The generator ingests behind only fresh keys without an open snapshot and does not mix the two modes. | `MatrixRoundTripTests` (ingest levels) |
| disableWAL write restrictions | `DBImpl::WriteImpl` (sync writes need the WAL; disableWAL with recycle_log_file_num &gt; 0 is InvalidArgument) | **verified: both engines agree.** | `MatrixRoundTripTests` (excluded pair; disableWAL writes are never synced) |
| change_level followed by ingest_behind | `DBImpl::ReFitLevel` moves the last level's sequence-number-0 files (ingested behind) up; `CheckLevelForIngestedBehindFile` then refuses until a compaction moves them back | **timing-dependent in both engines** (verified with a direct script: both move the files back to the last level shortly after). Excluded from the matrix. | `MatrixRoundTripTests.Excluded` |
| TransactionDB with unordered_write | `PessimisticTransactionDB` open checks ("WRITE_COMMITTED is incompatible with unordered_writes") | not exercised (excluded from the crash matrix). | |

Not covered by the round trips: wide columns (the 11.12 C API has no `PutEntity`), `preclude_last_level_data_seconds`
(no C API setter), separated key/value data blocks (`separate_key_value_in_data_block` has no C API setter, and setting
it through `rocksdb_get_options_from_string` would replace the table factory the other setters configure),
`db_paths` / `cf_paths` and `last_level_temperature` (C API setters exist; not crossed in this pass: on one file system
they only move files or tag them), user-defined timestamps inside the matrix (covered by `FeatureRoundTripTests` only,
since UDT excludes range deletions and ingestion) and OptimisticTransactionDB (no prepared state to recover). The managed port has
no multi-column-family `Flush(FlushOptions, IReadOnlyList<ColumnFamily>)` overload, so the managed side of a FlushAll
flushes the column families one after the other (native uses `rocksdb_flush_cfs`).

## Audit #4: full correctness pass against the C++ sources (2026-11-10 / 11)

A fourth pass over the whole library, split into 17 slices plus follow-up passes on the suspicions and on the files a
slice did not reach. Every finding below was proven by a test that failed before the fix; native comparisons use the
11.12 package. Tests: `tests/RocksDb.Managed.Tests/Validation/Audit4*Tests.cs` (unit) and
`tests/RocksDb.Managed.CompatTests/Audit4/Audit4*CompatTests.cs` (differential against native), one file per slice.
`RocksDb.Managed.Replication` (a port of rocksdb-sharp, not of the C++ tree) was reviewed on its own terms; see
"Coverage of this audit".

### Fixed

| Area | C++ source | What was wrong (now fixed) |
|---|---|---|
| Compaction job | `CompactionJob::Prepare` (preserve-time floor), `compaction_service_job.cc` | A kBottommostFiles compaction ignored the version's preserve-time min seqno: nothing was zeroed and the output was re-marked and rewritten forever (local and remote). Dropped range tombstones were counted for the last output only. |
| Compaction job, flush | `builder.cc` (BuildTable), `CompactionOutputs::AddRangeDels`, `VersionSet::ApproximateSize` | `compensated_range_deletion_size` was never computed (flush and non-bottommost compaction outputs; feeds compaction scoring). |
| Background compaction | `ProcessManifestWrites` file quarantine, `BackgroundCompaction` (kManifestWrite) | Compaction outputs were deleted after a failed MANIFEST write although the record may have reached the MANIFEST: the next open failed on a missing file. The failure is now reported with reason ManifestWrite. |
| CompactRange | `CompactRangeInternal` (MaybeAddTimestampsToRange, RangesOverlapWithMemtables) | Bounds on a column family with user-defined timestamps were used with their last 8 bytes read as a timestamp. With both bounds, the memtable is flushed only when it overlaps the range. A canceled DisableManualCompaction left manual compactions paused. |
| Compaction pickers | `GenerateLevel0NonOverlapping`, `Compaction::IsTrivialMove`, `SortFileByRoundRobin`, `FileTtlBooster`, `compaction_picker_level.cc` (db_paths) | L0 non-overlap compared user keys (native trivially moves files sharing only a boundary user key); universal sorted-run compactions were trivially moved without allow_trivial_move; kRoundRobin ordered L0 by key; no TTL boost in kMinOverlappingRatio; multi-file trivial moves with several db_paths; compaction outputs ignored `Compaction::output_compression` (CompactFiles compression, FIFO intra-L0). |
| DBIter | `db_iter.cc` (FindValueForCurrentKey, FindValueForCurrentKeyUsingSeek, FindUserKeyBeforeSavedKey) | Reverse movement with iter_start_ts over range tombstones returned other positions than native. DbIter and the multi-CF iterators stayed valid after an inner iterator failed. NewMultiScan accepted overlapping / unordered ranges. Async moves recorded no tickers. |
| Point lookups | `MemTable::Get`, `TableCache::Get`, `DBImpl::GetImpl`, `MultiGetCommon`, `DBImpl::KeyMayExist`, `GetContext::SaveValue` | `ignore_range_deletions` was ignored by Get / MultiGet; a read timestamp on a CF without timestamps was accepted by GetAsync / MultiGet; KeyMayExist under a memtable range tombstone and with a mismatched timestamp; the timestamp reported when the newest entry carries kMaxTs; the memtable entry checksum is verified before the visibility check. |
| MultiGet | `DBImpl::MultiGetImpl` (MAX_BATCH_SIZE), `hash_index_reader.cc` | `value_size_soft_limit` is applied per batch of 32 sorted keys. A kHashSearch table whose prefixes block cannot be read fails to open. |
| Level iterator | `LevelIterator::Seek` | The prefix check after a skipped file passed keys with the user-defined timestamp to the prefix extractor (a key could be skipped). |
| Table reader | `full_filter_block.cc`, `partitioned_filter_block.cc`, `meta_blocks.cc` (GetGlobalSequenceNumber), `sst_file_reader` | An unreadable filter block failed the open / lookup (upstream ignores it); the same for a partitioned filter's top-level index, and for a filter partition when there is no block cache; external file version > 2 was Corruption; `SstFileReader.MultiGet` ignored the snapshot. |
| Blocks | `block.cc` (raw_key_ as delta base), `filter_policy.cc` | With a global sequence number BlockIter patched the footer in the buffer that is the delta base of the next entry: a following key sharing those bytes got the seqno spliced into its user key (ingested files). Internal keys shorter than their footer and a FastLocalBloom shorter than a cache line no longer throw non-RocksDb exceptions. RibbonFilterPolicy honors the compaction style (FIFO / none are "bottommost"). |
| Table builder, SstFileWriter | `block_based_table_factory.cc` (InitializeOptions), `sst_file_writer.cc`, `block_based_table_builder.cc` | format_version < 2 is raised to 2 (and persisted so); SstFileWriter wrote a creation time, no original file number and a new session id per Open, and left the file behind when Finish failed; uncompressed data blocks are counted as "bypassed". |
| Compression | `util/compression.cc` | A zlib stream cut before its end marker and an LZ4 block without payload are Corruption. |
| Memtable | `memtable.cc` (SaveValue under the in-place lock), `memtable.h` (UpdateWriteBufferSize) | A TimedPut value was returned without the read lock under inplace_update_support; SetOptions could grow a live memtable that has a bloom filter. |
| Range tombstones | `range_del_aggregator.cc` (TruncatedRangeDelIterator) | The truncated largest bound treated a seqno-0 deletion as covered (unit level; no reachable file layout found). |
| Write path | `WriteThread::BeginWriteStall`, `DBImpl::WALIOStatusCheck`, `WritableFileWriter::seen_error_`, `SetAttemptTruncateSize`, `WriteBatch::ComputeContentFlags` | NoSlowdown writers queued behind a stalled leader waited instead of failing with Incomplete; a failed WAL write always became a background error (only with paranoid_checks upstream); the WAL writer had no sticky error (a retried sync could report success); the WAL is cut back at close after a failed memtable insert; a malformed raw batch in a parallel group failed the group after the WAL write without a background error. |
| Recovery | `DBImpl::ProcessLogRecord` / `InitializeWriteBatchForLogRecord`, `RecoverEpochNumbers`, `MaybeUpdateNextFileNumber`, `DBImpl::Recover` | A WAL record with a malformed batch fails the open in every mode (as native); a batch the memtable refuses is replayed up to the refused entry; sequences above 56 bits are corruption; MANIFESTs without epoch numbers open; next_file_number skips files found on disk; a new DB over a stray WAL is Corruption; open moves files down for level_compaction_dynamic_level_bytes; read-only open statuses (error_if_wal_file_exists, missing DB); obsolete IDENTITY file; full_history_ts_low never goes down in replay; a corrupt atomic group size is Corruption. |
| Versions | `VersionBuilder::ApplyFileAddition` | A live edit adding a table file already in the LSM tree is rejected before it reaches the MANIFEST. |
| Error handler | `ErrorHandler::SetBGError`, `CheckAndSetRecoveryAndBGError` | A listener clearing the status no longer suppresses data-loss, manual_wal_flush WAL and retryable I/O errors; the recovery context follows the error that becomes the background error. (Listeners still replace or suppress errors handled by HandleKnownErrors.) |
| RepairDB | `Repairer::Run`, `ConvertLogToTable` | All WALs were replayed as the newest data, so a stale WAL could shadow newer table data. |
| Secondary | `DBImplSecondary::RecoverLogFiles` | Catch-up dropped a corrupt WAL record silently and applied the later ones. |
| Ingestion, import, checkpoint | `external_sst_file_ingestion_job.cc`, `import_column_family_job.cc`, `checkpoint_impl.cc`, `db_filesnapshot.cc` | Any range tombstone counted as an overlap (wrong level / seqno / refusal); a path listed twice was rejected; move_files kept the original after a copy fallback; import ordered L0 by the exported epochs; stale staging directories; log_size_for_flush with allow_2pc; a checkpoint / backup without a flush while blob direct write files are in flight is NotSupported. |
| Transactions | `transaction_base.cc`, `point_lock_tracker.cc`, `pessimistic_transaction_db.cc`, `point_lock_manager.cc` | SetSnapshotOnNextOperation fired on reads; UndoGetForUpdate bookkeeping released a lock early; direct DB writes skipped locking with skip_concurrency_control; timestamped column families are verified at open and at creation; a reused transaction kept its max write batch size; a pending snapshot request at commit needs a commit timestamp; a no-wait lock timeout records the blockers; locking in a dropped column family is InvalidArgument. |
| WritePrepared / WriteUnprepared | `write_unprepared_txn.cc`, `write_prepared_txn.cc`, `util/duplicate_detector.h`, `write_prepared_txn_db.h` (SubBatchCounter) | RollbackToSavePoint over a flushed save point did not restore untracked keys; an iterator after a flushed unprepared batch with two write queues; rollback and recovery de-duplicate keys with the column family comparator (a recovered prepared sequence could read as committed); a DeleteRange begin key is not a duplicate of a point key; GetUpdatesSince is NotSupported with seq_per_batch. |
| Options | `column_family.cc` (SanitizeCfOptions), `DBImpl::ValidateOptions`, `BlockBasedTableFactory::ValidateOptions` / `InitializeOptions`, `util/string_util.cc`, `advanced_options.h` | Universal compaction with a non-block-based table could not open; DB and table option validation at open; table options sanitized before they are persisted; atomic_flush sanitizes min_write_buffer_number_to_merge; numeric and double value syntax; deprecated mutable options accepted by SetOptions; `DbOptions.Clone` dropped a custom FileChecksumGenFactory; prepopulate_block_cache=kFlushAndCompaction; `max_compaction_bytes` defaults to target_file_size_base * 25. |
| Cache | `clock_cache.cc` (FinishSlotInsert, CorrectNearOverflow), `block_fetcher.cc`, `secondary_cache_adapter.cc` | HyperClockCache handle inserts started one countdown too high (priorities had no effect); the persistent cache was filled with fill_cache = false; role stats snapshots shared arrays; tiered placeholder charge. |
| Backup, WAL listing | `backup_engine.cc`, `wal_manager.cc` (ReadFirstRecord / ReadFirstLine) | A meta file cut in its last line was accepted; an unreadable table file was backed up under a legacy name; GetBackupInfo status; progress callback; a too-small or corrupt first WAL record dropped the WAL silently; empty compressed WALs; the archive size limit deleted the wrong files. |
| Properties, statistics, logging, listeners | `internal_stats.cc`, `histogram.cc`, `auto_roll_logger.cc`, `db_impl_compaction_flush.cc` | A trailing number in a property name is an argument; histogram text; keep_log_file_num counts the current LOG; aggregated block cache properties count a shared cache once; cfstats CompactedFiles; FlushJobInfo stall flags. `MemoryFileSystem`: a failed rename keeps the source. |
| Listeners, filter perf counters | `builder.cc` / `compaction_job.cc` (LogAndNotifyTableFileCreationFinished), `NotifyOnFlushBegin/Completed`, `NotifyOnCompactionBegin/Completed`, `NotifyOnMemTableSealed`, `FullFilterBlockReader::MayMatch` | OnTableFileCreated is raised when the table is finished, before the install, also for a failed flush output and for the recovery flush; no flush / compaction / memtable-sealed notifications after shutdown began; a manual compaction started while manual compactions are paused raises neither Begin nor Completed; bloom_sst_hit / miss perf counters count prefix probes. Not raised: creation events for failed or empty individual compaction outputs and for remote compaction outputs. |
| PlainTable, CuckooTable, tracing, tools | `plain_table_*.cc`, `cuckoo_table_reader.cc`, `trace_replay.cc`, `replayer_impl.cc`, `ldb_cmd.cc` | PlainTable format_version property; corrupt sizes / geometry / trace record sizes are Corruption; replay ends on an undecodable record; ldb entity columns, `dump --to` in comparator order, `idump --max_keys=0`, map properties; sst_dump TimedPut values. |
| Trie index | `louds_trie.cc` | A data block ending with the empty user key failed the flush for good. The empty separator is stored as the root's prefix key (upstream drops the handle and writes a broken index). |

### Closing round (2026-11-11)

A second round closed the items the first one left open, read the files it had not reached and settled its unproven
suspicions one by one (tests: `Audit4Closing*Tests.cs`, `Audit4Final*Tests.cs`). No audit test is `[Ignore]`d.

| Area | C++ source | What was wrong (now fixed) |
|---|---|---|
| atomic_flush | `DBImpl::ScheduleFlushes` / `HandleWriteBufferManagerFlush` / `SwitchWAL`, `AtomicFlushMemTables`, `AtomicFlushMemTablesToOutputFiles` | With atomic_flush a full memtable flushed only its own column family. Automatic (memtable full, write buffer manager, WAL size) and manual flushes, and the flushes of CompactRange, ingestion, checkpoint and shutdown, now switch every column family holding data and commit one MANIFEST atomic group; a failed member installs nothing. The reason tickers are recorded. |
| File quarantine | `VersionSet::AddFilesToQuarantine`, `FindObsoleteFiles` | The files of an edit whose MANIFEST write failed are kept (flush, compaction, ingestion, import outputs: the record may be durable) and skipped by the obsolete-file full scan until the next successful MANIFEST write. Without it the scan, which now also runs at every writable close like `CloseHelper`, deleted a file the MANIFEST may reference. |
| Writers | `WritableFileWriter::seen_error_` | Table and blob file writers keep a sticky error: a file whose append or sync failed cannot be finished or installed by a retry. (The MANIFEST writer is dropped after any failure and a new MANIFEST is started.) |
| Flush | `FlushJob::Run` (RollbackMemtableFlush), `FlushMemTableImpl`, `BackgroundCallFlush`, `DBImpl::SwitchMemtable` | A finished flush is not installed once a background error stopped background work; a manual flush seals the memtable before reporting a background error; a failed flush that does not stop background work is retried after one second (it spun); empty column families' memtables get a new creation sequence at a switch. |
| Best-efforts recovery | `VersionEditHandlerPointInTime` (`MaybeCreateVersionBeforeApplyEdit`, `LoadTables`), `VersionBuilder` (edited_in_atomic_group) | Versions are created on negative edges (and at an atomic group begin / at the end), must load their tables (a Corruption skips that point in time instead of failing the open), are not created while log number / next file number / last sequence are unknown, and a group member without file changes still accepts a missing L0 suffix. |
| Versions | `VersionBuilder::CheckConsistency`, `SaveSSTFilesTo`, `ColumnFamilySet::GetNextColumnFamilyID` | L0 order and the consistency check with files lacking an epoch number; a failed CreateColumnFamily consumes its id. |
| Error recovery, WaitForCompact | `error_handler.cc` (recovery half), `DBImpl::WaitForCompact`, `BackgroundCompaction` | WaitForCompact returns the background error / ShutdownInProgress; recovery end is notified at shutdown; non-retryable file-scoped recovery errors end the retry loop; a manual Resume that throws does not stay "in progress"; a compaction cancelled for lack of room is requeued. |
| Remote compaction | `compaction_service_job.cc`, `DBImplSecondary::CompactWithoutInstallation` / `OpenAndCompact`, `DBImpl::CaptureOptionsFileNumber` | The worker declines a MANIFEST recovered short of the primary's size and a differing per-key placement decision; the primary sends that decision; a non-OK result fails before the blob checks; the job's OPTIONS file is kept while it runs; CompactFiles with a service is never a trivial move. |
| MultiGet | `DBImpl::MultiGetImpl` | With a soft limit the active memtable is read for the whole batch before the immutable ones; the deadline is checked before each batch of 32 keys; MEMTABLE_HIT / MISS are counted. |
| Iterators, entities | `DBIter::MergeWithWideColumnBaseValue`, `GetContext` (default column), `read_path_blob_resolver.cc` | A merge on an entity with blob columns reused the entity resolved for the previous key (wrong result); Get of an entity reads only the default column; an empty range of a lazy blob column does no I/O. |
| Table files | `FileMetaData::CalculateTailSize`, `block_based_table_builder.cc`, `filter_policy.cc`, `block_builder.cc` | Tail size of files without data blocks (ingested, imported, repaired, remote outputs); `rocksdb.lsm.info.at.creation`; the read-only `rocksdb.BuiltinBloomFilter` policy id; the key distribution CV histogram of index blocks; IsFilterCompatible with timestamps; ApproximateOffsetOf on index errors. |
| Caches | `clock_cache.cc`, `cache_reservation_manager.h`, `block_cache_tier.cc`, `persistent_cache_util.h`, `sharded_cache.cc` | HyperClockCache pinned usage; concurrent reservations under one lock; the block cache tier accepts keys of any length; pipelined insert backlog bound; the row cache shard count follows its capacity. |
| Backup, WAL files | `backup_engine.cc` (InferDBFilesToRetainInRestore), `wal_iterator_impl.cc`, `writable_file_writer.cc` | Incremental restore keeps a file only under its exact name; meta lines with a trailing delimiter; the WAL iterator without files stops at a known recovery gap; range sync leaves the last mebibyte and is off with direct I/O. |
| Transactions | `write_unprepared_txn_db.cc`, `point_lock_manager.cc` | A recovered unprepared rollback rejects DeleteRange; waiting info only for lock timeouts. |
| Statistics, EVENT_LOG, listeners | `block_fetcher.cc`, `delete_scheduler.cc`, `builder.cc`, `random_access_file_reader.cc`, `event_helpers.cc`, `compaction_job.cc` | Tickers now recorded: block checksum compute / mismatch, compression bypassed / rejected, files deleted immediately / marked trash, memtable payload / garbage at flush, block cache bytes read / insert, last-level and non-last-level reads, NO_FILE_OPENS, NUMBER_ITER_SKIP. table_file_creation is logged with its status for failed and empty outputs; compaction_started carries the placement cutoffs; seqno-to-time mapping text. An obsolete WAL in the DB directory is deleted through the SstFileManager. |
| Tools, tracing, misc | `ldb_cmd.cc`, `ldb_tool.cc`, `sst_file_dumper.cc`, `louds_trie.cc`, `env_mirror.cc`, `io_tracer.cc`, `db_impl.cc` (CloseHelper) | ldb: per-command option validation, argument and integer parsing, option overrides, idump --count_delim, dump / dump_wal / manifest_dump error handling, blob files in list_live_files_metadata; sst_dump --decode_blob_index; an inconsistent trie block is Corruption; EnvMirror short reads; an unknown IO trace bit is ignored; StartTrace over a running trace; obsolete files are purged at close. |

| RepairDB, obsolete files (last pass) | `db/repair.cc` (ScanTable, AddTables, RepairDB overloads), `DeleteObsoleteFileImpl` | Repair used the default column family's comparator for a table's key range (other comparators: swapped boundaries, missed keys); a table without a column family name is archived; a column family named by a table exists even when that table is archived; descriptors without "default" are InvalidArgument; epoch 1 is reserved with allow_ingest_behind; oldest_blob_file_number is recorded. Orphan table / blob files found by the full scan are deleted through the SstFileManager with event log and listener notification. |

Tickers: the seek-data tickers per level, the superversion tickers, COMPACT_READ_BYTES (job reads, including the
open of each output through the table cache), FLUSH_WRITE_BYTES (file bytes plus the MANIFEST bytes of the install)
and the compaction CPU time (per-thread CPU clock by P/Invoke) were added in the last passes, and a table open reads
its properties block once. `Audit4ClosingToolsCompatTests` compares every ticker of a deterministic workload with
native; COMPACT_READ_BYTES, COMPACT_WRITE_BYTES, FLUSH_WRITE_BYTES and the per-level read tickers are equal. Not
equal by construction: the superversion tickers (the port caches per processor slot for Get / MultiGet, upstream per
thread) and the block cache byte tickers (native charges malloc_usable_size). Not recorded: the compression
dictionary block cache tickers (the dictionary is pinned by the reader, never cached: see "not ported").

| Last residuals | C++ source | What was wrong (now fixed) |
|---|---|---|
| Compaction outputs | `CompactionJob::VerifyOutputFiles` ("Verify that the table is usable") | Every local compaction output is opened through the table cache on the compaction thread; an unusable output fails the compaction. |
| Flush MANIFEST edits | `MemTableList::TryInstallMemtableFlushResults` | A non-atomic flush writes min_log_number_to_keep as a separate edit of the same MANIFEST write, as native (it was folded into the flush edit). |
| Remote compaction format | `options_helper.cc` (ParseInt32 / kUInt8T) | Out-of-range integers in a CompactionServiceInput / Result are InvalidArgument (OverflowException, silent truncation of the status code). |
| HyperClockCache (automatic table) | `AutoHyperClockTable::Lookup` / `Grow` | A lookup of a present entry could miss while the table grew. |
| MANIFEST edits | `VersionSet::LogAndApplyHelper`, `LogAndApplyCFHelper`, `ProcessManifestWrites`, `DBImpl::IngestExternalFiles` | Every non column-family edit carries prev_log_number; max_column_family is written on a drop (not an add) and on the first edit of a new MANIFEST; a new MANIFEST has no extra tail record; an open without WALs writes one empty edit; ingestion persists its reserved file numbers before linking or copying files. A flush, a compaction, an ingestion and a column family creation now match native record by record. Remaining differences: the last_sequence base (the port's value is never below native's) and the edits of a reopen that replays a WAL (one combined edit; native writes four). |
| Remote compaction outputs | `CompactionJob::VerifyOutputFiles`, `CompactionServiceCompactionJob::Run` | The primary opens and verifies the outputs a worker returns (with kEnableForRemoteCompaction: iteration hash against the worker's paranoid_hash, block and file checksums); the worker fills paranoid_hash and no longer verifies its own outputs. |

### Known deviations recorded by this audit

- **Version::Get early stop (upstream bug, not ported).** `Version::Get` leaves the file loop once
  `max_covering_tombstone_seq > 0`; when a compaction cut two versions of one user key into adjacent files of a level
  below an older untruncated range tombstone, native `Get` returns a merge result without its base value (native
  MultiGet and iterators are right: MultiGetFromSST applies the same stop to a by-value copy). The port has no early
  stop. Pinned by `Audit4ReadPathCompatTests.UpstreamGetStopsAtStaleTombstoneWhenUserKeySpansTwoFiles`. Consequence:
  KeyMayExist may answer true where upstream answers false for a key under a table-file range tombstone.
- **kForceOptimized manual compaction.** In `compaction_picker.cc` the loop clearing `covering_the_whole_range` runs
  over an already swapped (empty) vector, so native stops after the first run of old bottommost files; the port
  rewrites the old files after a skipped new one, as the option documents (derived from reading).
- **MultiGet error shape.** A read timestamp on a CF without timestamps and block / index I/O errors fail the whole
  call; upstream sets per-key statuses (InvalidArgument, and Incomplete for the other keys of the call).
- **Commit pre-check failures leave the transaction usable.** After "Must assign a commit timestamp" (or the pending
  snapshot request error) the transaction stays Started with its locks and can be retried; upstream Clear()s it.
  Timestamped snapshots (CreateTimestampedSnapshot, CommitAndTryCreateSnapshot) are not ported: with a commit
  timestamp set, a pending snapshot request is ignored at commit.
- **Merge with a timestamp and no merge operator** is refused up front with NotSupported (upstream fails at the
  memtable with a fatal background error).
- **Empty WAL record.** A group whose callbacks all failed writes no WAL record (upstream writes a header-only one).
- **OnErrorRecoveryBegin veto.** For retryable I/O errors upstream ignores the listener's auto_recovery; the port
  lets it veto the automatic recovery.
- **Lock wait past a holder's expiration.** When the holder has expired but its locks cannot be stolen, upstream
  returns TimedOut at the holder's expiration (FIXME upstream); the built-in lock path keeps waiting until the
  requester's own deadline. The custom-mutex path follows upstream.
- **Failed memtable insert in a write group** (`DBImpl::WriteImpl`, `PipelinedWriteImpl`,
  `WriteThread::CompleteParallelMemTableWriter`, `ExitAsBatchGroupLeader`, `ExitAsMemTableWriter`). In the port every
  writer of the group fails with the insert's status, the group is not published, the failure is a fatal background
  error (kMemTable) and, without pipelined writes, the group's record is cut from the WAL when the DB closes; nothing
  depends on which writer finishes last. A write that failed this way may still be in the WAL: a DB that is not closed
  cleanly, a WAL that cannot be truncated, and every pipelined group replay it at the next open (the same caveat as
  upstream's "indeterminate outcome" of a failed WAL write, `DB::Write` in db.h). Compared with upstream:
  - *Parallel group, the leader finishes last*: same as upstream (the last writer takes `write_group->status`,
    ExitAsBatchGroupLeader gives it to every follower and to the leader; SetAttemptTruncateSize).
  - *Parallel group, a follower finishes last*: deviation. Upstream (release build; ExitAsBatchGroupFollower asserts
    `write_group->status.ok()` in a debug build) still fails every follower, but the leader returns its own insert
    status (OK unless its own insert failed) for a write that is not published, and the WAL truncate size is not set.
    The port takes the leader-last outcome for every order.
  - *Serial group (no concurrent memtable writes, merges, transactions)*: deviation. Upstream completes the followers
    with the leader's WAL status (`write_group.status` is not set on this path), so they return OK, the failing
    follower included, while the group is unpublished and its record is cut at close: acknowledged writes are lost.
    The port fails every writer of the group.
  - *Pipelined, parallel or serial memtable group*: same as upstream (ExitAsMemTableWriter gives
    `write_group.status` to every writer; no truncation, a reopen recovers the group). As upstream, a later memtable
    group whose WAL record was already written still publishes its last sequence, which is above the failed group's.
  - *unordered_write*: same as upstream. Only the failed write fails, its sequence was published by the WAL stage,
    its record is kept, and `WriteStatusCheck` makes it a background error (kWriteCallback) under paranoid_checks
    (the port did not set a background error here before).

  Pinned by `Audit4WritePathRaceTests` (each group shape, failing writer and finishing order) and
  `KvProtectionTests.ParallelMemtableInsertDetectsCorruptedEntry`.
- **Trie index holding only the empty user key.** Native finds the key by Get and forward iteration but not by
  SeekToLast / SeekForPrev (its reverse descent never looks at a label-less root's prefix key).
- **Plain-write sub-batch counting** accepts PutEntity / TimedPut / DeleteRange in a WritePrepared DB (upstream's
  SubBatchCounter has no handler for them).
- **CompactRange on a UDT column family** always flushes the memtable; `ClipColumnFamily` rejects a UDT column family
  up front.
- **DBWithTTL and SingleDelete.** Native `DBWithTTL::Write` drops a SingleDelete inside a user batch (its handler
  has no SingleDeleteCF); the port applies it. Pinned by
  `Audit4FollowUpReadCompatTests.ManagedTtlWriteAppliesSingleDeleteOfABatchWhereNativeDropsIt`.
- **Close.** `Dispose` corresponds to `~DBImpl`: unreleased snapshots do not fail it (upstream's explicit
  `DB::Close` returns Aborted).
- **Flush retry.** The port retries a failed flush by itself after the back-off (upstream consumes the request);
  when the error stopped background work the column family stays queued for the recovery.
- **Atomic flush accounting.** An atomic flush over N column families counts as N running flushes.
- **Remote worker options.** preserve_internal_time_seconds / preclude_last_level_data_seconds come from the OPTIONS
  file named in the job input, not from the input fields.
- **Entity reads.** MultiGet, GetMergeOperands and transaction reads resolve every blob column of an entity (Get
  reads only the default column, as upstream).
- **MultiGet soft limit.** A merge resolved at the end of history counts with its base value's size.
- **OPTIONS parsing.** Unknown options are kept regardless of the file's version (upstream rejects them when the
  file is not newer than the library).
- **Listener details.** OnFlushBegin reports the allocated file number (upstream: 0 at that point);
  OnTableFileDeleted reports job id 0; an empty flush output's creation event reports file number 0; creation events
  are not raised for remote compaction outputs on the primary (as upstream); compactions run by a compaction
  service log compaction_started without the placement cutoffs.
- **EVENT_LOG blob_file_creation** prints the file checksum as hex (upstream streams the raw bytes).
- **WritePrepared transaction Get** throws TryAgain for an invalidated read that found nothing (upstream only for a
  found value).
- **Best-efforts recovery** opens every table of a candidate version (upstream at most 16 with a finite
  max_open_files).
- **Backup.** Backup id 0 means "latest" (native: NotFound); `BackupInfo.env_for_open` is not ported (a backup
  with shared files cannot be opened in place); BackupStatistics and the options dump are not ported.
- **BackgroundThreadPool** ports the idea of `threadpool_imp.cc` only: no fixed thread limit, no UnSchedule, no
  reserved / waiting-thread accounting, no priority lowering.
- Not ported, found by this audit: `MergeOperator::ShouldMerge`, `ReadOptions::merge_operand_count_threshold`,
  `SstFileWriter::PutEntity`, `ReadOptions::auto_refresh_iterator_with_snapshot`,
  `FlushOptions::allow_write_stall` / `CompactRangeOptions::allow_write_stall` (accepted, ignored),
  `Compaction::FilterInputsForCompactionIterator`, the option names `use_separate_remote_compaction_pool`,
  `track_options_file_number_in_manifest`, `rate_limiter_bytes_per_sec`, `skip_standard_index`, the
  NUMBER_BLOCK_COMPRESSION_REJECTED / BYPASSED and BYTES_COMPRESSION_* tickers in the table builder, blob byte
  columns of the level stats.

### Coverage of this audit

Read side by side with the C++ sources over the two rounds: compaction iterator and job, MergeUntil, flush
(BuildTable, FlushJob::Run, the manual and background flush paths), CompactRange / CompactFiles / ReFitLevel, the
pickers and VersionStorageInfo, the job-running branch of BackgroundCompaction and the compaction queue, the remote
compaction driver and worker, DBIter and the multi-CF / attribute-group iterators, Get / MultiGet at DB, version and
table level, GetContext, table cache and row cache, level iterator, range tombstone fragmenter and aggregator, inline
skip list, block iterators, block and index builders, footer, meta blocks, block fetcher, filter block readers,
filter builders, Bloom and Ribbon, SstFileWriter / SstFileReader, the memtable, WriteBatch, write thread, write path
incl. the WAL-only queue, WAL reader for tailing, transaction log iterator, VersionEdit, VersionBuilder, MANIFEST
replay, best-efforts recovery, DB open and WAL recovery, close, the error handler, obsolete-file deletion, column
family creation / drop / super versions, secondary WAL replay, ingestion, import / export, checkpoint, blob files,
wide-column serialization and lazy columns, pessimistic / optimistic / write-prepared / write-unprepared
transactions, point and range lock managers, WriteBatchWithIndex and BaseDeltaIterator, options parsing /
sanitization / validation, LRU and HyperClock (fixed table) caches, reservation manager, cache keys, secondary cache
adapter, compressed / tiered secondary caches, persistent cache, cache dump / load, SimCache, backup engine (from
line 940), WAL manager, seqno-to-time mapping, internal stats properties, histograms, rate limiter, file systems,
EnvMirror, PlainTable, CuckooTable, trace formats, the trie index (builder, reader, iterator, bitvector), the `ldb`
and `sst_dump` tools, EVENT_LOG. Option defaults, ticker / histogram names and perf-context names were diffed by
script; the most used tickers are compared with native on a deterministic workload.

Also read in the last pass: `backup_engine.cc` from its start, `repair.cc` in full, the deletion tail of
`PurgeObsoleteFiles`, the rest of `column_family.cc` (sanitization, write-stall conditions, range overlap helpers,
ColumnFamilySet) and `threadpool_imp.cc`.

`AutoHyperClockTable` (`cache/clock_cache.cc`: Grow, SplitForGrow, ChainRewriteLock, PurgeImpl, DoInsert, Lookup,
TryEraseHandle / Release / Erase / EraseUnRefEntries, Evict, CalcMaxUsableLength, with the shared `BaseClockTable`
and `ClockCacheShard` code) was then read against `Cache/HyperClockCache.cs`. The port stays a behavioural port
without chains (a doubling table behind a mutator gate); what a caller can observe was compared. Fixed
(`Audit4AutoHyperClockTests`, `Audit4AutoHyperClockCompatTests`):

| Automatic HyperClockCache table | C++ source | What was wrong (now fixed) |
|---|---|---|
| Eviction bound | `AutoHyperClockTable::Evict` (clock_cache.cc:3512-3526) | An eviction run circles the table kMaxCountdown + 1 times (the fixed table's kMaxCountdown and one step was used): with every entry at the highest countdown an insert into a full, unpinned cache evicted nothing, and failed under a strict capacity limit. |
| Growth | `BaseClockTable::Insert` (591-594), `AutoHyperClockTable::GrowIfNeeded` (2128-2156) | The table also grows when the occupancy limit is reached while the usage is at or over the capacity (pinned entries, entries getting smaller); it used to stay small, and inserts became standalone entries no lookup finds (or were dropped). |
| Traversal | `ClockCacheShard::ApplyToSomeEntries` (1172-1203) | ApplyToAllEntries walks the array it started on: a grow during the traversal no longer reports entries twice or skips them. |
| Small shards | `GetStartingLength` (1711-1719), `CalcMaxUsableLength` (3535-3550) | A shard starts with 64 slots (4 when its capacity is at most 4096 bytes) and can always grow to 64, as native reports through rocksdb_cache_get_table_address_count. |

Read and found equivalent: the meta word transitions of Lookup / Insert / Release / Erase / ClockUpdate (shared with
the fixed table), usage and occupancy accounting on every failure path of the strict and non-strict charge, the
eviction effort cap, erase-if-last-ref and invisible entries across a grow, the mutator gate against the grower
(a bounded stress test checks that no value is freed twice or while referenced and that the counters end exact).
Remaining differences of the automatic table, all consequences of the documented structure: it doubles (metadata is
charged per doubling, not per slot), its maximum is a power of two derived with the fixed table's load factor, and
inserts, erases and evictions wait for a running grow.

Not read against the C++ (previous audits and the compat tests still apply):
`PerKeyPointLockManager` (not ported), the restore / verify / garbage-collection bodies of the backup engine on the
C# side beyond what the earlier slices compared (read since: "Audit #5: backup engine restore / verify / garbage
collection" below).

Found by the ticker comparison and ported afterwards: the compression dictionary block in the block cache
(`uncompression_dict_reader.cc`, `Table/BlockBasedTableReader.CompressionDict.cs`). Without
`cache_index_and_filter_blocks` the table reader owns the dictionary, as before, and it now counts in
`ApproximateMemoryUsage`. With it the dictionary is a block cache entry (role `OtherBlock`, the priority of the other
metadata blocks): looked up at open and read and inserted on a miss, kept pinned when
`metadata_cache_options.unpartitioned_pinning` / `pin_l0_filter_and_index_blocks_in_cache` say so
(`pin_unpartitioned`, level 0 and at most 1.5 times `write_buffer_size`), otherwise looked up for every data block
retrieval and once per file in MultiGet, and re-read after eviction. `read_tier = kBlockCacheTier` fails with
Incomplete when the dictionary is not cached, `fill_cache = false` reads it without inserting it, and a read error
fails the open or the read. `BLOCK_CACHE_COMPRESSION_DICT_{MISS,HIT,ADD}` match native step by step on a workload
with flushes, Get, MultiGet, scans and a compaction, in four pinning modes (`Audit4CompressionDictCacheCompatTests`;
unit tests in `Audit4CompressionDictCacheTests`). Differences that remain: `..._DICT_BYTES_INSERT` is recorded but the
charge of a dictionary is engine-specific (dictionary bytes plus the digested ZSTD dictionary, within a factor of two
of native in the test); and data blocks of a table whose dictionary is cached unpinned are not offered compressed to
secondary cache tiers.

Ported after that (2026-11-12), the two gaps the dictionary work left open.

`BLOCK_CACHE_*_ADD_REDUNDANT` (`BlockBasedTable::UpdateCacheInsertionMetrics` with `s.IsOkOverwritten()`): the
handle an insert returns says whether the insert was redundant (`CachedBlock.InsertedRedundantly`), with the meaning
each native cache gives `Status::OkOverwritten`: `LRUCacheShard::InsertItem` when the insert replaced an entry with
the same key (a flag on the new entry, set under the shard mutex), `BaseClockTable::Insert` when the entry did not go
into the table and was handed out standalone (the key was present, or the table had no room). No lookup and no
allocation is added to the insert. Recorded for data, index, filter and dictionary blocks, partitions included; the
filter inserts take a handle now, as native does. Not counted through the legacy `IBlockCache` seam, which has no
such result.

Pinning of the index and filter blocks (`BlockBasedTable::PrefetchIndexAndFilterBlocks`, the index / filter readers'
`Create`, `GetOrReadIndexBlock` / `GetOrReadFilterBlock`, `CacheDependencies`; `Table/BlockBasedTableReader.MetadataPinning.cs`).
Before, with `cache_index_and_filter_blocks` the port never pinned an unpartitioned index or a full filter (both were
inserted at open and looked up on every use, whatever the pinning options said), pinned the top level of a
partitioned index / filter under `pin_top_level_index_and_filter` as memory the reader owned next to a copy in the
cache, never loaded index partitions at open, and kept every filter partition as reader-owned memory unless
`cache_index_and_filter_blocks` was set. Now:

- `pin_top_level_index`, `pin_partition` and `pin_unpartitioned` are computed as native (`MetadataPins`): the three
  `metadata_cache_options` tiers, kFallback meaning kAll under `pin_top_level_index_and_filter` for the top level and
  kFlushedAndSimilar under `pin_l0_filter_and_index_blocks_in_cache` for the other two; kFlushedAndSimilar is level 0
  and at most 1.5 times `write_buffer_size`.
- With `cache_index_and_filter_blocks` the (top-level) index and the full filter / top-level filter index are looked
  up at open and read and inserted on a miss (`prefetch_all || pin`). A pinned one keeps its cache handle for the
  reader's lifetime (charged to the cache, counted in its pinned usage, not in `ApproximateMemoryUsage`) and is used
  without a lookup; an unpinned one is looked up on each use: the index once per Get and once per iterator, the
  filter once per probe, and re-read after eviction. `read_tier = kBlockCacheTier` is Incomplete when an unpinned
  index is not cached and "may match" for the filter. An index that cannot be read fails the open; a filter that
  cannot be read at open leaves the table without a filter (`Create` returns no reader).
- Index and filter partitions always live in the block cache. At open (`prefetch_all || pin_partition`) every
  partition is loaded into it; with `pin_partition` the reader keeps the handles (`partition_map_` / `filter_map_`)
  and reads use them without a lookup.
- Found by the native differential and ported with it: MultiGet looks a full filter up once per batch and a filter
  partition once per run of keys it covers (`FullFilterBlockReader::MayMatch(MultiGetRange*)`,
  `PartitionedFilterBlockReader::MayMatchPartition`) instead of once per key; `PartitionedIndexIterator` keeps the
  index partition it has loaded while a move stays in it; DB open loads tables without prefetch
  (`VersionEditHandler::LoadTables`, `prefetch_index_and_filter_in_cache = false`), so below level 0 only pinned
  blocks are read then; a flush and the output verification of a compaction create an iterator over the new table
  (`table_cache->NewIterator`), which is one index lookup when the index is unpinned.

`BLOCK_CACHE_{INDEX,FILTER}_{MISS,HIT,ADD}` and the five `*_ADD_REDUNDANT` tickers match native after every step of a
workload with flushes, Get (present and absent keys), MultiGet, scans, a full compaction, a reopen on a shared
cache and a reopen with a level-0 file, in 13 option combinations: unpartitioned (unpinned on LRU and HyperClock, pin_l0, kAll, kNone over pin_l0,
not cached) and partitioned (defaults, cached top levels, `top_level_index_pinning = kNone`,
`pin_top_level_index_and_filter = false`, `partition_pinning = kAll` with and without
`cache_index_and_filter_blocks`, pin_l0) (`Audit4BlockCachePinningCompatTests`; unit tests in
`Audit4BlockCachePinningTests`). With the defaults (`cache_index_and_filter_blocks` off, binary search index, full
filter) a read takes the same path as before: no lookup, branch or allocation was added (docs/perf.md).

Review of that work (same day, by a second reader of the diff against the C++ sources). Three fixes, each with a
test:

- `BlockBasedTable::Open` computes `prefetch_all = prefetch_index_and_filter_in_cache || level == 0`: a level-0
  table warms the block cache at open whatever the caller passed. The port took the caller's flag alone, so a DB
  reopened with level-0 files recorded one index and one filter hit less than native per file (found by adding a
  reopen with a level-0 file to the native differential, which then failed in the unpinned modes; unit tests
  `LevelZeroTablesAlwaysPrefetch`, `DatabaseOpenLoadsOnlyPinnedMetadataBlocksBelowLevelZero`).
- `read_tier = kBlockCacheTier` with a top-level filter index that is not pinned: `GetOrReadFilterBlock` looks the
  block cache up and only a miss answers "may match". The port answered "may match" without the lookup (Get and the
  MultiGet batch probe), which disabled a partitioned filter for no-io reads under
  `pin_top_level_index_and_filter = false` (`BlockCacheTierProbeUsesTheUnpinnedTopLevelFilterIndexFromTheCache`).
- `PartitionIndexReader::CacheDependencies` pins all partitions or none (`map_in_progress` is dropped). The port
  kept the handles of a partial set until the reader closed without using them; they are released at once now (not
  reachable with a well-formed index; no test).

Checked and left as they are: the pin / no-pin decision per tier and level (`MetadataPins`, table-driven test); a
pinned handle is released by `Dispose` and an open that fails after pinning disposes the reader (the closed DB leaves
`Usage` 0 after `EraseUnreferencedEntries`); an unpinned index is held by the index iterator for its lifetime as a
cache handle, an unpinned filter only for the probe (or the MultiGet batch), neither across an await; without
`cache_index_and_filter_blocks` and with the default binary search index and full filter nothing changed; with a
partitioned index / filter and a block cache the partitions are block cache entries now, loaded at open and looked
up per read unless `partition_pinning` pins them, as native (before, filter partitions were reader-owned and index
partitions loaded on demand); the flush and compaction-output iterators and the per-batch filter lookup of MultiGet
are what native does (`BuildTable`, `CompactionJob::VerifyOutputFiles`, `FullFilterBlockReader::MayMatch(MultiGetRange*)`).
`TableCache.InitialLoad` is a flag on the table cache rather than a parameter; it is only set by the thread that
opens the DB, before reads are served.

Differences that remain: with more tables than DB open loads (16, or a quarter of the table cache) the stats load of
DB open (`UpdateAccumulatedStats`) opens the remaining tables without prefetch, where C++ reads only their
properties and prefetches when a read first opens the table (one index / filter hit more per such table in native);
under `strict_capacity_limit` a metadata block the cache rejects is used uncached (owned by the reader when pinned),
where C++ fails the read or the open with the insert's status, as for data blocks; without a native `BlockCache` (no block cache, or the legacy `IBlockCache` seam) the reader
loads and owns every filter partition, where C++ loads none and reads the partition for each probe (one ignored
test); `prefetch_index_and_filter_in_cache = false` is applied by DB open only, not by the other native callers that
pass it (ingestion with `fill_cache = false`, `VerifySstFileChecksum`); `CacheDependencies` reads the partitions one
by one rather than with one prefetch of their range; the user-defined index block is memory of the reader, not a block
cache entry; `avoid_shared_metadata_cache` (C++ main, after 11.12) is not ported.

`RocksDb.Managed.Replication` is a port of rocksdb-sharp, which is not in this repository. It was reviewed twice:
first on its own terms, then side by side with the original (`csharp/src/Replication`, `Switchover`, `Cluster` and
the hosts under `Tests/`). The original was treated as a second implementation, not as a reference: each difference
was judged against the safety rules of the protocol, and the shared design was tested under faults.

First review (Raft persistence and election rules, the switchover promise, WAL tailing, snapshot restore, host
lifetime). Fixed there, each with a test in
`tests/RocksDb.Managed.Replication.Tests/Audit4ReplicationTests.cs`:

- The Raft vote / term and the switchover promise are written to disk before they are held in memory.
- A snapshot restore deletes `CURRENT` first, so an interrupted restore cannot leave an openable half-restored DB.
- A WAL listing error on the source is surfaced instead of read as "no WAL".
- A follower that is ahead of its source is rebuilt, not streamed to.
- Raft progress reports carry their term; a report from an older term is dropped.
- A source whose WAL is corrupt rebuilds the follower once, not in a loop.
- `ForcePromote` with a detached database no longer throws `NullReferenceException`; host dispose is bounded; a
  snapshot whose size does not match its header is refused.

Comparison with the original, each fix with a test in `Audit4ReplicationOriginalTests.cs`:

| Where | Both implementations? | What was wrong |
|---|---|---|
| `SwitchoverNode.HandleRejectEpochAsync` | both | A promote racing a reject of the same epoch could be promoted while the reject answered "promised": two primaries. |
| `PairNodeHost` start | both | A restarted primary kept its epoch. Pair writes are not fsync'd, so after a power loss it reused sequence numbers the replica already held and the attach check passed. It now starts a new epoch. |
| `RaftClusterNode` bootstrap restart | both | Same for a bootstrap primary and its term. |
| `RaftPersistentState.Load` | both | An unreadable `raft.state` started the node at term 0 without its vote; it could vote twice in a term. The read error is now thrown. |
| `RaftClusterNode` election | port only | A leader elected before it received a term range adopted at attach did not record its own term for those entries. |
| `ProgressReporter` | port only | A lost progress report was not sent again; a write held by a quorum stayed uncommitted until the next write. |
| `PairNodeHost` | port only | No resolve loop: an unresolved handoff left the pair without a writable primary until `ResolveAsync` was called. |
| `ReplicationSource` WAL retention | port only | Kept each replica's highest reported position; a replica restarting lower lost WAL it still needed. |

Third round (the limits the comparison left open, the code it had not read, and the rules it had only read). Tests in
`Audit4ReplicationDurabilityTests.cs` and `Audit4ReplicationProtocolTests.cs`; a power loss there is a
`MemoryFileSystem` that drops everything not fsync'd.

Durability of a pair (`README.md` of the library, "Durability of a pair", has the table of modes):

| Where | Both implementations? | What was wrong / what changed |
|---|---|---|
| `PairNodeHost.WriteAsync` | both | Acknowledged without fsync and by the primary alone; after a power loss of the primary the replica, the only node still holding the writes, was rebuilt from it (`WithoutSyncWalAPrimaryPowerLossLosesAcknowledgedWritesTheReplicaHeld` shows the loss as it was and as it remains with the fix switched off or the replica unreachable). New: `PairNodeHostOptions.SyncWal` (client writes and replicated chunks are fsync'd before they count), `WriteAck = PairWriteAck.Replica` (acknowledged once the replica reported holding the entry; the report is checked under the attach rule; otherwise `PairWriteStatus.NotReplicated`). Defaults unchanged. |
| `PairNodeHost` start | both | A primary that restarts behind its replica now hands the role to it (`SwitchoverNode.YieldToReplicaAheadAsync`) instead of rebuilding it, if the replica's last entry carries the epoch the primary's own fsync'd epoch map has for that sequence number. That makes the tail the primary's own log (one epoch, one history) and the handoff protocol keeps it to one primary. Also covers a node promoted by a handoff that loses the entries it took over with. Until this is settled the node answers no attach check and serves no stream (a replica that is ahead would rebuild itself on the answer). On by default (`YieldToReplicaAheadOnRestart`). |
| `SwitchoverNode` epochs | port only (introduced by the new epoch after a restart; the original has the same collision between `ForcePromote` and an aborted handoff's resume) | Every node took "promised + 1" for an epoch it starts on its own. A replica force-promoted while the primary restarted out of reach ended in the same epoch as the primary, with a different log; the attach check would later take one for a prefix of the other. Own epochs are now even / odd by node id. |

Transport and snapshot (`RocksDb.Managed.Replication.MagicOnion`, `StreamSnapshotAsync` / `SnapshotReceiver`, the
samples and the original's `Tests/*/Program.cs`, `PairService.cs`, `RocksDbWalInspector.cs` read side by side):

| Where | Both implementations? | What was wrong |
|---|---|---|
| gRPC channels | both | gRPC refuses a received message above 4 MB; a WAL chunk is at least one whole write batch. A replica could never receive a larger batch and retried the same chunk for good. A batch above the chunk size is now sent in fragments (below); the 4 MiB limit stays on channels and servers, and every message type is bounded below it (README "Message sizes over gRPC"). |
| gRPC channels and servers | both | No HTTP/2 keep-alive. A replica reading a WAL stream sends nothing, so it never noticed a primary that vanished without closing the connection; a server kept the handler of a vanished replica until the host stopped. Pings on both sides now. |
| `SnapshotChunkDto.ToChunk` | port only | A chunk of an unknown kind was read as file data. Refused. |
| `SnapshotReceiver` | port only (the original has no plan) | Restore atomicity depended on the sender putting CURRENT last; CURRENT is now written under a temporary name and renamed after the end marker. A plan that keeps CURRENT, a MANIFEST, a WAL or a file the receiver does not hold is refused before anything is deleted. |
| `RaftClusterNode` vote / heartbeat | both | A request of a node that is not in the member list was handled like a member's: it could get the vote and its term deposed the leader. Refused. |
| `ReplicationDelta` | both | Reuse trusted name, size and a hash of the length plus the last 1 MiB. Enough for a table file (the properties block in its tail names the session and file number of one creation event), not for a blob file, which has no identity: blob files of two histories descending from one checkpoint can agree in name, size and tail (`BlobFileOfAnotherHistoryWithTheSameNameSizeAndTailIsNotReused`, with real blob files). Blob files are compared by a hash of the whole file. |

Read and found sound: deadlines or caller tokens on every unary call (a progress report of plain replication got a
deadline), DTO defaults (every flag defaults to the refusing answer), stream termination (a
WAL stream that ends is re-attached with the attach check; a snapshot without its end marker is refused),
back-pressure of server streams (each write awaited), disposal order in the samples (server, then host, then client).

Now validated by test instead of by reading: the Raft election restriction, the current-term-only commit rule, two
candidates in one term with the vote surviving a restart (three real `RaftClusterNode`s on manual clocks), and the
write gate's hold / drain order of a handoff (`HandoffPointIsTakenAfterTheAdmittedWritesAndNoWriteIsAcceptedAfterIt`).
`RejectedEpochIsNeverPromotedByAPromoteRacingTheReject` no longer sleeps: it uses a seam of `SwitchoverNode` and
fails on every run with the fix reverted.

Large payloads (`Audit4ReplicationFragmentTests.cs`, 21 tests; README "Large write batches and large client writes"):

| Where | What was wrong | Now |
|---|---|---|
| WAL stream (`WalStreamSender`, the hosts' follower loops) | A chunk is at least one whole write batch, so a large batch was one message of its size: unbounded, 2 GB at most, and above gRPC's 4 MiB receive limit never received at all. | The source always sends a batch larger than `MaxChunkBytes` as fragments (slices of the tailer's buffer) and the follower applies it once complete (`WalStreamAssembler`). The log never ends inside a batch; reports name applied batches only. A broken fragment sequence re-attaches once, then rebuilds from a snapshot; a batch above `MaxBatchBytes` (1 GiB) rebuilds at once. |
| `WalTailer.EnsureCapacity` | Doubled an `int` size: a chunk above 1 GiB overflowed and never left the loop. | Sized in 64 bits, capped at the array limit. |
| Client write RPCs (`IPairService.WriteAsync`, `IClusterService.WriteAsync`) | One unary request; above the server's receive limit (4 MiB) refused with ResourceExhausted. | `GrpcPairClient.WriteAsync` / `GrpcClusterClient.WriteAsync` upload a payload above `MaxChunkBytes` through the client-streaming `WriteFragmentsAsync`; the node reassembles it (caps `MaxWriteBytes` 64 MiB, `MaxPendingBytes` 256 MiB, checked before allocating) and applies it through the same host call as the unary write. A smaller write stays the unary RPC (one request instead of a stream). The server's receive limit is an explicit option, default unchanged. |

No compatibility between versions of the replication layer (it was never deployed; owner's decision): the
capability announcement of the WAL stream (`WalStreamCapabilities`, the `rocksdb-wal-capabilities` header,
`AcceptFragmentedBatches`, `WalTailer.StrictChunkLimit` as an option), the clients' fallback to the unary write RPC on
Unimplemented (`LargeWriteError.NotSupportedByServer`), the `Applied` flag next to `PairWriteResultDto.Status`, the
tolerance for a primary without `ReportProgressAsync`, default interface methods on the transport interfaces and the
tests of old/new wire shapes are gone. All nodes of a deployment run the same version of this layer. Refusing
malformed input is unchanged.

Message sizes re-checked with the default receive limit back in place: WAL chunks and fragments (`MaxChunkBytes`),
snapshot file data (`SnapshotChunkBytes`) and client writes were bounded. Lists of files were not: the hash request of
a snapshot delta, its answer and the inventory of the snapshot request grow with the number of table files (about 25,
90 and 100 bytes per file: 4 MiB at 40 000 to 160 000 files), and a follower with that many files could never ask for
a snapshot again. `GrpcClusterClient` now asks for hashes in batches of at most 1 MiB and cuts the inventory to the
largest files that fit into 1 MiB (the rest is transferred instead of reused); the plan names a subset of the
inventory (`FileListsAreBoundedPerMessage`). The term / epoch map is the one message without a bound of its own: one
line of at most 41 bytes per leadership change that wrote entries, 4 MiB after about 100 000 of them; documented, not
chunked.

Design limits that remain:

- All nodes and clients of a deployment must run the same version of the replication layer; there is no rolling
  upgrade across versions of its protocol.
- A term / epoch map above the gRPC receive limit (about 100 000 leadership changes) cannot be sent; the limits of
  the channels have to be raised then.

- Fragments bound the size of a message, not of a write: a follower holds one whole write batch in memory before it
  applies it (up to `MaxBatchBytes`), a node one whole client write (up to `MaxWriteBytes`), each plus the engine's
  copy while it is applied. The write RPCs carry one key and value; no RPC takes a whole `WriteBatch`.

- Without `SyncWal`, an acknowledged pair write is lost when the primary loses power and the replica did not hold it,
  or cannot be reached while the primary restarts. Raft with `SyncWal = false` has the same property.
- A two-node pair cannot tell a dead peer from an unreachable one; `ForcePromote` can create two primaries, and gives
  up whatever the replica had not received.
- The gRPC transport is plaintext and does not authenticate its peer: any process that can reach the port can send
  the RPCs. Raft requests are checked against the member list, pair requests against the configured peer id, and
  that is all; run it on a trusted network.
- A node that yields to its replica after a restart may itself be rebuilt from it (a replica stores a received chunk
  as one WAL batch, and a WAL stream cannot start inside a batch).
- Not validated by test: the tailer's chunk merging across batches under faults; keep-alive against a real dead
  connection (only the configuration is tested).

Found while checking a suspicion of that comparison (port only; the original has no commit wait): the commit wait
compared only the commit index with the write's sequence number. A leader that wrote an entry, lost the leadership
and had its log rebuilt holds another entry at that number, and a delayed caller was told its lost write was
committed. `RaftClusterNode.WaitForCommitAsync(sequence, term, ...)` now takes the term the entry was written in, and
`ClusterNodeHost.WriteCommittedAsync` reads the term before the write
(`CommitWaitDoesNotAcknowledgeAnEntryThatWasReplacedAfterAStepDown`).

## Audit #5: backup engine restore / verify / garbage collection

`Utilities/Backup/` read side by side with `utilities/backup/backup_engine.cc` (and `utilities/copy_engine/copy_engine.cc`
for the copy loop), function by function. Tests: `Validation/Audit5BackupTests.cs` (14, on `MemoryFileSystem` and
`FaultInjectionFileSystem`), `CompatTests/Audit5/Audit5BackupCompatTests.cs` (3, native 11.12).

| C++ | Verdict |
|---|---|
| `Initialize` (directories, meta file names, `destroy_old_data`, `max_valid_backups_to_open`, corrupt backups, read-only) | matches; a read-only engine writes nothing (`OpenToleratesLeftoversOfInterruptedOperations`) |
| `BackupMeta::LoadFromFile` (schema 1 / 2.x, sizes, checksums, ignorable and `ni::` fields, footer, counts) | matches (`MetaFileValidation`, 20 rows) |
| `BackupMeta::AddFile` / `Delete` (reference counts) | matches |
| `RestoreDBFromBackup` | deviations 2 to 5 below, fixed; otherwise matches: destination emptied first (WAL directory and archive too), `keep_log_files`, every copy checked against the meta file's crc32c, files and directories synced with `sync`, `CURRENT` restored as `CURRENT.tmp` and renamed last |
| `InferDBFilesToRetainInRestore` (`kKeepLatestDbSessionIdFiles`, `kVerifyChecksum`, `kPurgeAllFiles`) | deviation 3 fixed; otherwise matches (`AnIncrementalRestoreReplacesFilesThatDiffer`) |
| `DeleteChildren` | deliberately stricter than upstream (2) |
| `VerifyBackup` | matches (id 0 is not the latest backup here either) |
| `GarbageCollect`, `DeleteBackupNoGC`, `DeleteBackup`, `PurgeOldBackups` | deliberately different for backups that could not be loaded (1) and for temporary meta files (6); otherwise match |
| `CreateNewBackupWithMetadata` failure path, `StopBackup` during a backup | matches: only the failed backup's files go (`AFailedOrStoppedBackupKeepsTheFilesOfEarlierBackups`) |
| `BackupEngineImplThreadSafe::RestoreDBFromBackup` (locks of `alternate_dirs`) | deviation 4 fixed |
| `GetFileFromChecksumFile` | deviation 5 fixed |

Deviations found and fixed (each test failed before its fix unless noted):

1. **Garbage collection deleted the data of backups that could not be loaded.** A backup whose meta file fails
   `LoadFromFile` (damaged, or a schema / `ni::` field this version does not know) holds no reference counts and is not
   in `backups_`. `GarbageCollect` deletes its private directory and the shared files only it uses, `DeleteBackupNoGC`
   deletes a shared file it shares with a deleted backup, and the garbage collection runs by itself on the first
   `DeleteBackup` / `PurgeOldBackups` of a writable engine. The port did the same. **This is upstream behaviour and we
   believe it is wrong**: an older binary that merely purges destroys the backups of a newer one, and a repairable meta
   file loses its data (`backup_engine_test.cc` says "make sure that no corrupt backups have actually been deleted" but
   runs no garbage collection there; the compat test shows native 11.12 deleting them). The managed engine now keeps
   every path the unloadable meta file names (the first word of each line under `shared/`, `shared_checksum/`,
   `private/`) and that backup's private directory until the backup is deleted by id (`DeleteBackup(id)`, which then
   garbage collects). `AddBackupFileWorkItem`'s "already present, but not referenced" case no longer deletes the file
   before copying (the copy is renamed over it), for the same reason. Tests:
   `GarbageCollectionSparesBackupsThatCouldNotBeLoaded`, `DeletingABackupThatCouldNotBeLoadedRemovesItsFiles` (passed
   before), compat `BackupsThatCannotBeLoadedSurviveManagedGarbageCollection`. Not covered: a meta file so damaged that
   its file names cannot be read.
2. **An incremental restore kept every file carrying the number of a kept table file.** `files_to_keep` holds numbers;
   `DeleteChildren` and the restore loop test the number alone, so a stale `000012.log` next to a kept `000012.sst`
   survived the restore and would be replayed by the next open. Upstream does the same; only the table / blob file is
   kept here. Tests: `AnIncrementalRestoreKeepsOnlyTheMatchingTableFileOfANumber`, compat
   `ManagedIncrementalRestoreOverANativeRestore`.
3. **`kKeepLatestDbSessionIdFiles` with excluded files** (`unowned_backups`): an excluded file that no alternate
   directory holds is acceptable when the destination already has the table file with that session id and size. The
   port failed with InvalidArgument first. Test: `KeepLatestDbSessionIdFilesAcceptsExcludedFilesTheDestinationHolds`.
4. **A restore read the file tables of `alternate_dirs` engines without their locks** (upstream read-locks all of
   them in a fixed order). Test: `RestoreWaitsForAnAlternateDirectoryThatIsBeingWritten`.
5. **A backup naming something that is not a DB file** emptied the destination before failing with Corruption
   (upstream too: the names are parsed in the copy loop), and a `shared_checksum` name with no '.' after its '_' threw
   ArgumentOutOfRangeException. Names are parsed before anything is deleted. Test:
   `ABackupListingAFileThatIsNotADbFileIsRefusedBeforeTheDestinationIsTouched`.
6. **`meta/.<id>.tmp` of a failed `StoreToFile` was never removed** (upstream neither: `Initialize` says the auto-GC
   deletes it, `GarbageCollect` never looks into `meta/`). The garbage collection removes them. Test:
   `AFailedOrStoppedBackupKeepsTheFilesOfEarlierBackups` (rows "fail the meta file", "fail the meta file rename").

Upstream behaviour seen and not copied (already so before this audit): `GarbageCollect` empties `private/<id>` when it
meets a `private/<id>.tmp` directory (`GetPrivateFileRel(backup_id)` instead of the child's name), which deletes a
live backup's private files; the port deletes the `.tmp` directory.

Left as it was, on purpose:
- `StopBackup` aborts only backups here; upstream's copy engine also aborts restores and checksum reads of that engine.
- A restore does not check the number of bytes copied when the meta file has no crc32c for a file (never written by
  either engine; schema 2 allows it). Upstream does not either.
- `DeleteBackup` does not sync `meta/` between deleting the meta file and the data files (upstream neither); a crash
  that persisted only the later deletions would leave a backup reported as corrupt, never a silently incomplete one.
- An I/O error while reading for `VerifyBackup(verify_with_checksum)` surfaces as the I/O error; upstream wraps it in
  Corruption.

Not checked: case-insensitive file systems; a backup directory used by two engines at once (unsupported upstream as
well); temperatures (not modelled); the write-side sync calls of a backup (another slice).

## Audit #5: write path under concurrency

Second pass over the write path, this time on the paths that do not fail: `Db/DbImpl.Write.cs`, `Db/WriteThread.cs`,
`Db/DbImpl.UnorderedWrite.cs`, `Db/DbImpl.TwoWriteQueues.cs`, `Db/Compaction/WriteController.cs`, the stall code
(`DelayWriteAsync`, `DbImpl.WriteBufferManager.cs`), `DbImpl.LockWal.cs`, `FlushWalAsync` and `CloseAsync`, read
against `db/db_impl/db_impl_write.cc`, `db/write_thread.cc`, `db/write_batch.cc` (`WriteBatchInternal::InsertInto`),
`db/write_controller.cc` and `DBImpl::FlushWAL` / `LockWAL` / `UnlockWAL` / `CloseHelper` in `db/db_impl/db_impl.cc`.
Where the port is built differently (a lock around the writer queue instead of a lock-free list, value task sources
and monitors instead of condition variables, cancellation, close as the last write leader) it was judged on its own
invariants. Tests: `tests/RocksDb.Managed.Tests/Validation/Audit5WritePathTests.cs`.

### Invariants checked, per write mode

| Mode | Publication | Who may touch what |
|---|---|---|
| default, serial inserts | the leader inserts the group and then sets the last sequence; nothing is published for a group with a failed insert | WAL, `_group`, `_flushScheduler`: the leader only |
| default, parallel inserts (`allow_concurrent_memtable_write`, group of 2+, no merge, no transaction) | the writer that counts `_parallelRemaining` down to 0 publishes, then completes the others and hands leadership on; the leader does not return before that | group state is written by the leader before it wakes the followers and read after the countdown; flush scheduling under the list's lock |
| `enable_pipelined_write` | memtable groups run one at a time in WAL order (`_memLeaderActive`), each publishes its last sequence before the next starts; a memtable switch (WAL leader or unbatched leader) first drains the memtable queue with a marker | WAL stage: WAL leader; memtable stage: memtable leader; the marker is used by the WAL / unbatched leader only, which is also the only one that links writers |
| `unordered_write` | the WAL stage publishes before the inserts (as upstream; snapshots are not immutable); `_pendingMemtableWrites` is raised before leadership is handed on and every switch, unbatched operation and close waits for 0 under `_switchLock` | inserts are concurrent inserts only; the flush scheduler is read by the leader after the drain |
| `two_write_queues` | allocation and WAL append under the WAL write lock, so WAL order is sequence order; the published sequence only moves forward (CAS) | both queues stall on the write controller; unbatched operations hold both queues |

For all modes: a writer is completed exactly once per wait (re-armed by its owner before it can be completed again:
before it is linked to the memtable queue, before the parallel countdown); a follower's fields are written by its
leader before the completion that publishes them (CAS, monitor or `SetResult`); a writer returns to its pool only
after its last completion was consumed; `ManualResetValueTaskSourceCore` is reset only after its result was
observed, which the runtime allows while `SetResult` is returning. Grouping rules match `EnterAsBatchGroupLeader`
line by line (sync behind non-sync, `no_slowdown`, `disableWAL`, protection bytes, unbatched, non-batching callback,
size; no rate limiter priority and no WBWI ingestion in the port). The stall barrier (`BeginWriteStall` /
`EndWriteStall`) fails queued and arriving `no_slowdown` writers and nobody else. Lock-free reads were checked for
ARM64: every cross-thread hand-off goes through a lock, an interlocked operation or a `Volatile` write on the
publishing side; the plain read of `_cfById` in `CfForInsert` is a pointer published by a release store and then
dereferenced (dependency ordered), and the write path orders it through the write queue anyway.

### Fixed

- **A canceled stalled leader failed its whole group.** Only write stalls observe a write's `CancellationToken`
  (`DelayWriteAsync`, the write buffer manager stall). When it fired, the exception was given to every writer of the
  group: writers that had not asked for a cancellation failed with `IOError: A task was canceled`, and so did the
  canceled writer itself instead of `OperationCanceledException`. Now the cancellation is the leader's alone: nothing
  was done for the group yet, so its followers go back to the front of the queue in order
  (`WriteThread.RequeueFollowers`) and the first of them leads when the leader exits. Default, pipelined, unordered
  and the WAL-only queue (`CanceledStalledLeaderDoesNotFailTheFollowersOfItsGroup`).
- **A write stalled by the write buffer manager ignored its cancellation and spun.** The wait was
  `Task.WhenAny(blocked, Task.Delay(n, token))`, which does not throw; with a canceled token the delay completes at
  once, so the loop burned a core (and allocated) until the stall ended. It now throws, leaves the manager's stall
  queue, and is handled like the case above (`CanceledLeaderStalledByWriteBufferManagerIsCanceledAlone`).
- **FlushWAL / SyncWAL under LockWAL used the WAL unprotected.** While LockWAL is held, `FlushWalAsync` does not enter
  the write queue (a write leader stalled by the lock holds it until UnlockWAL) and relied on the write stop alone.
  That excludes write groups, but not a write issued right after UnlockWAL, the memtable switch of a flush (an
  unbatched leader is not stalled; it writes out and replaces the WAL), a second FlushWAL / SyncWAL, or close: two
  threads inside one WAL writer, which is a buffered file without synchronization. Upstream takes
  `wal_write_mutex_` in all of them. The port now has a WAL I/O lock (`_walIoLock`) taken by FlushWAL, UnlockWAL, the
  memtable switch and close, never by a write group (`FlushWalUnderLockWalExcludesOtherWalUsers`, three racers).
- **Close waited for a stalled write.** Close becomes the last write leader, and set the shutdown flag only then; a
  leader waiting for stopped writes holds the queue, so close waited for the stall (for as long as LockWAL was held).
  Close now announces itself before it enters the queue, as upstream's `DelayWrite` stops waiting once
  `shutting_down_` is set; the stalled writers fail with `ObjectDisposedException`, the port's error for a write that
  races the close (upstream: `ShutdownInProgress`). A write that is only briefly stalled when close begins now fails
  where it used to be committed first (`CloseReleasesAWriteStalledByStoppedWrites`).

### Left open

- A `CancellationToken` is observed only while the write leads a group in a stall. A token that fires while the
  write is queued, is a follower, or is being committed is ignored and the write commits (by design: a group commit
  cannot drop one member once its record is being written; a queued writer could be unlinked, but is not).
- `FlushWalAsync` outside LockWAL goes through the write queue, so it waits behind a write leader that is stalled
  (memtable or L0 stop). Upstream's FlushWAL only takes `wal_write_mutex_` and does not wait for stalls.
- Asynchronous followers and hand-offs resume on the thread pool. If every pool thread is blocked in a synchronous
  write queued behind them, the queue only moves when the pool adds a thread (a slowdown, not a deadlock). Not
  reproduced; mixing blocking writes on pool threads with asynchronous writes is the precondition.
- `UserWriteCallback.OnWriteEnqueued` runs after the writer is linked and outside the queue lock, so a fast leader
  can call `OnWalWriteFinish` first, on another thread. Upstream has the same order (`LinkOne`, then
  `CheckWriteEnqueuedCallback`).
- Not covered by a deterministic test in this pass: two write queues with sequence-per-batch transactions, the
  split insert of one large batch (`DbImpl.SplitInsert.cs`), and the interaction of error recovery with a write group
  in flight.

## Audit #5: power-loss durability sweep (2026-11-12)

Scope: every place in `src/RocksDb.Managed` (engine only, not `RocksDb.Managed.Replication*`) that creates, renames,
links, deletes or truncates a persistent file, compared with what the C++ tree (`main`) syncs at the same point and in
which order. A difference counts as a deviation when a power loss at the worst moment can lose acknowledged data,
bring deleted data back, or leave a DB that does not open.

Method. (1) Reading: each call of `CreateWritable`, `ReuseWritable`, `ReopenWritable`, `RenameFile`, `LinkFile`,
`DeleteFile`, `DeleteDirectory`, `WriteAt`, `Truncate` and `SyncDirectory` outside `Env/` against the C++ function it
ports. (2) Sweeps: `tests/RocksDb.Managed.Tests/Validation/Audit5DurabilityTests.cs` runs a deterministic scenario on a
`FaultInjectionFileSystem`, records its file-system operations, and repeats it once per create / sync / rename / link /
delete / directory-sync operation with a power loss at that operation (the operation fails, then
`MemoryFileSystem.SimulateCrash` drops every unsynced byte and every directory entry created, renamed or deleted since
the directory's last fsync). After each power loss the DB must open twice, hold every key recorded as durable before
the loss (sync write, `SyncWal` / `FlushWal(sync)`, flush, ingestion, import, column family creation), not hold a
key whose deletion was durable, and accept a sync write, a flush and a compaction. `AUDIT5_TRACE=<file>` writes each
scenario's operation sequence, which is what the "port" column below was read from. 43 tests, 44 swept scenarios, about
4 300 power-loss points. Scenarios a sweep cannot reach (a held-back flush, a process that dies without closing, an
operation that fails without a crash) are single tests in the same file.

### Points checked

| Point | C++ (what is synced, in order) | Port | Verdict |
|---|---|---|---|
| New DB: IDENTITY | `SetIdentityFile` (`file/filename.cc`): temp file, sync, rename, directory fsync | `FileNames.SetIdentityFileAsync`: same | same |
| New DB: first MANIFEST | `DBImpl::NewDB`: MANIFEST-000001 written and synced, then `SetCurrentFile`; the MANIFEST is deleted only when writing it failed | the MANIFEST was also deleted when `SetCurrentFile` failed | **deviation, fixed** (below) |
| New DB / MANIFEST switch: CURRENT | `VersionSet::ProcessManifestWrites`: new MANIFEST written and synced (`SyncManifest`), then `SetCurrentFile`: `NNNNNN.dbtmp`, sync, rename over CURRENT, directory fsync; the old MANIFEST is deleted afterwards | `VersionSet.LogAndApplyAsync`, `FileNames.SetCurrentFileAsync`: same order; a MANIFEST whose CURRENT update failed is kept | same (`CoreWorkloadManifestRollOnEveryEdit`) |
| MANIFEST append | record(s), `SyncManifest`; no directory fsync | `ManifestWriter.AddEditsAsync` syncs after each batch | same |
| OPTIONS-N | `PersistRocksDBOptions` writes and fsyncs the temp file, `RenameTempFileToOptionsFile` renames it and fsyncs the directory | `OptionsFile.WriteToDbDirectoryAsync`: same | same |
| LOCK | created, never synced | same | same |
| First WAL of an open | `DBImpl::CreateWAL`: created, no directory fsync; the directory is fsynced by the first sync write (`WriteToWAL`, `need_wal_dir_sync = !wal_dir_synced_`) | `CreateWal`; `SyncWalDirIfNeeded` after the first synced record | same. Consequence shared with upstream: with `track_and_verify_wals` a power loss between the first CURRENT and the first sync write leaves "an existing DB with no WAL files" (Corruption on open); nothing was acknowledged (`CoreWorkloadPredecessorWalInfo` accepts exactly that case) |
| Sync write, `SyncWAL`, `FlushWAL(sync)` | every `logs_` entry synced oldest first, then the WAL directory if a WAL was created since its last fsync | `SyncClosedWalsAsync`, `log.Sync`, `SyncWalDirIfNeeded` (write path, `FlushWalAsync`, second write queue). Errors as `SyncWalImpl`: a failed WAL sync goes through `WALIOStatusCheck`, except one that only saw its writer's previous error with `paranoid_checks` (`failed_with_previous_error`, `RocksDbException.WriterHasPreviousError`); a failed WAL directory fsync is returned unclassified | same (`SyncWalAndFlushWalMakeEarlierWritesDurable`, with `wal_dir` and `manual_wal_flush`) |
| Memtable switch | single column family: the old WAL's buffer is written, not synced; several column families / 2PC: `SyncClosedWals` before the flush (file sync, WAL directory fsync if needed) | single column family: same; otherwise the closed WAL is synced (and the WAL directory fsynced) at the switch, before its memtable can be flushed. A failure there is classified as upstream's flush job classifies a failed `SyncClosedWals` (`SyncWalImpl`'s handling, then `SetBGError(kFlush)`, or `kFlushNoWAL` in an atomic flush with no WAL data), not as a switch error (`kMemTable`, always fatal) | same / earlier than upstream |
| Pipelined writes, unordered writes, `two_write_queues` | same WAL sync and WAL directory fsync rules on each path | `DbImpl.Write.cs`, `DbImpl.UnorderedWrite.cs`, `DbImpl.TwoWriteQueues.cs`: same (read only; no change) | same (`CoreWorkloadOtherWritePaths`, each with a separate `wal_dir`) |
| `allow_2pc` | WALs holding a prepared section are kept until the commit is flushed (`PrecomputeMinLogNumberToKeep2PC`); the commit marker is a sync write | `PrecomputeMinLogNumberToKeep2PC`, `MinLogNumberToKeepForDeletion` | same (`TwoPhaseCommitSurvivesPowerLoss`: a prepared transaction spans two flushes and a reopen) |
| WAL recycling | `ReuseWritableFile` (rename + open without truncation); `wal_dir_synced_ = false` | `IFileSystem.ReuseWritable`; `_walDirSynced = false` for every new WAL | same (`CoreWorkloadRecycledWals`, `...SeparateWalDir`) |
| `wal_dir` different from the DB directory | `directories_.GetWalDir()` is the directory fsynced for WALs | `SyncDirectory(WalDir)` | same (`CoreWorkloadSeparateWalDir`) |
| WAL archive / deletion | `WalManager::ArchiveWALFile`: rename, no fsync; deletion after the MANIFEST edit that advances the log number is synced | `DeleteOrArchiveWal`: same; WALs are deleted after the MANIFEST sync | same (`CoreWorkloadArchivedWals`, `...SeparateWalDir`) |
| `track_and_verify_wals_in_manifest` | a WAL's synced size is recorded after the file sync and the directory fsync (`MarkLogsSynced` after `SyncWalImpl`) | `NoteClosedWalSynced` after the sync; the MANIFEST record is written later | same (`CoreWorkloadWalsTrackedInManifest`, `...SeparateWalDir`) |
| Recovered-sequence record at open | written to the new WAL and synced ("otherwise it might get lost after a power reset") | `WriteRecoveredSequenceRecord`: same | same |
| Flush | `BuildTable`: table file synced; blob files synced by `BlobLogWriter`; `FlushJob::WriteLevel0Table` fsyncs the output directory; then the MANIFEST edit | `FlushJob.WriteLevel0TableAsync` syncs, `SyncDirectory(DbPaths[0])`, then the edit | same. Hardened: the directory is also fsynced when the flush only adds sealed direct-write blob files (upstream fsyncs unconditionally); no test, no way found to produce such a flush |
| Recovery flush | `WriteLevel0TableForRecovery`: directory fsync before the recovery edit | same (`DbImpl.Open.cs`) | same |
| Compaction | outputs synced (`CompactionOutputs::WriterSyncClose`), `CompactionJob::SyncOutputDirectories`: output directory, then the blob directory if new blob files were written and it differs | output directory only | **deviation, fixed** (below) |
| Trivial copy (FIFO temperature change) | `CopyTrivialCompactionFiles`: copies synced, output directory fsynced | same | same |
| Remote compaction | worker fsyncs its output directory; the primary renames the files in and fsyncs the output directory | same | same |
| External file ingestion | `ExternalSstFileIngestionJob::Prepare`: copies synced by `CopyFile`; hard links synced by `FileSystem::SyncFile`; data directory fsynced; `write_global_seqno` rewrites and syncs the file; then the MANIFEST edit | hard links were not synced | **deviation, fixed** (below) |
| `SstFileWriter::Finish` | file synced, no directory fsync | same | same |
| Column family import | `ImportColumnFamilyJob::Prepare`: link or `CopyFile` (synced); no sync of linked files, no directory fsync | was the same | **upstream gap, hardened** (below) |
| Column family export | links / synced copies into a staging directory, rename, fsync of the renamed directory | same | same |
| Checkpoint | `GetLiveFilesStorageInfo` + `CreateCustomCheckpoint`: table / blob / OPTIONS files hard linked; MANIFEST copied to its captured size and synced; CURRENT created and synced; a WAL is hard linked only when "known fully synced and no future writes", any WAL still open (`GetOpenWalSizes`) is copied and synced; staging directory renamed, renamed directory fsynced | only the last WAL was copied | **deviation, fixed** (below); the port also fsyncs the parent directory |
| Backup creation (write side) | shared files copied to a temp name, synced, renamed; private files copied and synced; meta file temp + sync + rename; then fsync of the private, `private/`, `meta/`, shared and backup directories (all with `sync`) | same order | same (`BackupSurvivesPowerLoss`) |
| Obsolete table / blob / MANIFEST / OPTIONS files | deleted after the MANIFEST edit that drops them is synced; through the `SstFileManager` trash when rate limited (rename to `.trash`, delete, directory fsync) | same | same (`CoreWorkloadSstFileManagerTrash`, `ColumnFamilyCreateDropAndDeleteFilesInRange`) |
| `db_paths` | each data directory fsynced by the job that wrote into it | flush / ingestion / import: first path; compaction: output path | same after the compaction fix (`CoreWorkloadTwoDbPaths*`, `CompactionToSecondDbPathSurvivesPowerLoss`) |
| Blob direct write | sync write: `BlobFilePartitionManager::SyncAllOpenFiles` (files only), then the WAL | was the same | **upstream gap, hardened** (below) |
| DestroyDB, RepairDB | deletions in directory order, no fsync; repair writes a new MANIFEST with `SetCurrentFile` | same (read only, no sweep) | same |

### Deviations fixed

| Where | Deviation | Consequence | Test (failed before the fix) |
|---|---|---|---|
| `Db/ExternalSstFileIngestionJob.cs` (`PrepareAsync`) | Files ingested with `move_files` / `link_files` were hard linked without the `FileSystem::SyncFile` upstream does ("It is unsafe to assume application had sync the file and file directory before ingest the file"). | An external file the application never fsynced: after the ingestion returned, a power loss left a table file with no data that the MANIFEST names; the DB failed to open (Corruption: file size mismatch). | `IngestWithLinkSyncsTheLinkedFile`, `IngestedFilesSurvivePowerLoss(true, false, true)` and the other unsynced-source rows |
| `Db/DbImpl.Compaction.cs` | Only the compaction's output path was fsynced. With `db_paths` and blob files, a compaction to another path than the first writes its blob files to the first path (`cf_paths.front()`), which was not fsynced before the MANIFEST edit. | After a power loss the MANIFEST named blob files that did not exist: reads of the compacted keys failed with a missing blob file. | `CompactionToSecondDbPathSurvivesPowerLoss(true)` |
| `Db/DbImpl.Open.cs` (`NewDbAsync`) | MANIFEST-000001 was deleted after any failure of the first open, including a `SetCurrentFile` that had already renamed CURRENT into place (its directory fsync failed). Upstream deletes it only when writing the MANIFEST failed. | A failed directory fsync during the creation of a DB left a CURRENT naming a MANIFEST that was gone: every later open failed (IOError, MANIFEST-000001 not found) until the directory was cleaned by hand. Not a power-loss case (after a power loss nothing can be deleted), found while reading the failure paths. | `FailedDirectoryFsyncOfTheFirstCurrentLeavesAnOpenableDb` |
| `Db/DbImpl.Checkpoint.cs` (`GetLiveFilesStorageInfoAsync`), `Db/DbImpl.Replication.cs` (`FlushWalAsync`) | Every live WAL but the last was hard linked. Upstream copies every WAL still open in `logs_`; with one column family a closed WAL is not synced at the memtable switch. | A checkpoint taken without a flush shared the unsynced data of a closed WAL through the hard link: after a power loss the checkpoint missed writes it had captured. | `CheckpointCopiesClosedWalsThatWereNotSynced` |

### Upstream gaps the port no longer shares (stricter than upstream)

| Where | Gap (same in C++) | Consequence | Test (failed before the change) |
|---|---|---|---|
| `Db/ImportColumnFamilyJob.cs` (`PrepareAsync`) | `ImportColumnFamilyJob::Prepare` links or copies the files into the DB directory and `CreateColumnFamilyWithImport` writes the MANIFEST edit; nothing fsyncs the directory, and linked files are not synced. | After a power loss the MANIFEST named table files without a directory entry: the DB failed to open. The port now syncs linked files and fsyncs the directory before the edit. | `ImportedColumnFamilySurvivesPowerLoss(false / true)` |
| `Db/Blob/BlobDirectWriteManager.cs` (`SyncAllOpenFiles`) | A sync write with `enable_blob_direct_write` syncs the open blob files and the WAL, never the directory of a blob file created since the last directory fsync. | The acknowledged sync write was in the WAL but its value could not be read after a power loss (missing blob file). The directory is now fsynced once per new blob file, before the WAL write. | `BlobDirectWriteSyncWriteSurvivesPowerLoss` |

### Open

- **Blob direct write and a crash between sealing and registration** (not a sync-order problem; found by the first
  version of the blob direct write sweep, which was reduced to the case above). A flush seals the direct-write blob
  files of its memtable (footer, sync) and registers them in its MANIFEST edit. If the process dies in between, the WAL
  still holds the blob indexes, the recovery flush writes them into a table file, and the sealed file, which is in no
  version, has a footer and is tracked by no manager, is deleted as obsolete on that open: the keys then fail with a
  missing blob file. A process kill is enough, no power loss is needed. By reading, upstream does the same
  (`ShouldKeepBlobFileDuringPurge` keeps only tracked or footer-less files; recovery registers nothing;
  `db_impl.cc`: "Blob direct-write relies on clean shutdown flushes to register live blob files"); this was not run
  against native RocksDB (the 11.12 package has no blob direct write). Fixing it means registering the blob files the
  replayed WALs reference during recovery, which is a change of the recovery path, not of a sync. Written up for upstream in `upstream-issues/04-blob-direct-write-sealed-file-deleted-after-crash.md`; reading the C++ for it showed the window is wider than a crash during a flush: `WriteBlob` also seals a partition's file when it reaches `blob_file_size`, and that file stays unregistered until its memtable's flush commits.
- A checkpoint also hard links live WALs written by an earlier process (kept alive by `avoid_flush_during_recovery`),
  whose contents that process may never have synced. Upstream does the same: `GetOpenWalSizes` only knows the WALs of
  the running instance.
- `use_fsync` is accepted and ignored: file syncs are `fdatasync` on Linux and `RandomAccess.FlushToDisk` elsewhere
  (`fsync`; `F_FULLFSYNC` on macOS). Upstream's default is `fdatasync` too.
- A close does not sync the WAL, and a failed flush of `disableWAL` writes during close is not reported, as upstream
  (`CancelAllBackgroundWork`: "What to do on error?").

### Not expressible in the crash model

- `MemoryFileSystem` makes a directory and a directory rename durable at once: the fsync of a renamed checkpoint /
  export directory and of its parent cannot fail a test. Those were compared by reading only.
- It drops all unsynced data of a file and nothing else. An in-place overwrite below the synced length (a recycled
  WAL, `write_global_seqno`) survives as if synced, unsynced data never partially survives, and synced data is never
  torn; `WriteAt` marks the whole file synced.
- Nothing models `fsync` versus `fdatasync`, a lying device, or Windows (directory fsync is a no-op there, as in
  upstream).

Not covered by this sweep: the WritePrepared / WriteUnprepared transaction policies, the backup engine's restore,
verify and garbage collection (under review elsewhere), tools, and `RocksDb.Managed.Replication*`.

Seen once while running the suite: `AtomicReplaceRangeTests.UniversalPartialOverlapIngestsRangeTombstoneBelowNewFiles`
failed in a full net10.0 run (level shape `0,0,0,0,1,0,1` instead of `0,0,0,0,1,1,2`) and passed in the net11.0 run and
15 of 15 runs on its own. It asserts the level shape before `WaitForCompact` with automatic universal compactions on,
so a background compaction can race the assertion under load. It does not use `move_files` / `link_files`, the only
ingestion path this audit changed. Left as is (not in this audit's area).

## Audit #5: flush behaviour

Read against `db/flush_job.cc` (WriteLevel0Table), `db/builder.cc` (BuildTable), `db/memtable_list.cc`
(IsFlushPending, PickMemtablesToFlush, FlushRequested), `db/compaction/compaction_iterator.cc`, `db/merge_helper.cc`,
`db/output_validator.cc`, `db/column_family.cc` (SanitizeCfOptions) and `VersionSet::Close`. Native differentials:
`Audit5FlushCompatTests` (every level-0 file read entry by entry with the managed reader: user key, sequence number,
type, value, range tombstones, entry counters, and the memtable payload / garbage tickers). Unit tests:
`Audit5FlushTests`.

| Item | What differed observably | Now | Left |
|---|---|---|---|
| Merge helper, single deletes and range tombstones at flush | BuildTable reads the memtables through a CompactionIterator; the port only applied rule (A). Differentials showed: merge operands written one by one (native: operands of a stripe partially merged into one operand, or fully merged onto a Put / Delete base into a value at the newest operand's seqno); a SingleDelete and the Put it deletes both written (native: both dropped; with a snapshot in between native keeps the SingleDelete and the Put); keys covered by a range tombstone of the same stripe written (native: dropped); different entry counts, raw key / value sizes and MEMTABLE_PAYLOAD / GARBAGE_BYTES_AT_FLUSH; a memtable of a Put + SingleDelete produced an L0 file where native produces none. A merge operator failure did not fail the flush (it does upstream). | `FlushJob.AddPointEntriesThroughCompactionIterator`: when a memtable holds a merge operand, single delete or TimedPut entry (`MemTable.HasFlushResolvedEntries`, set by the first such insert) or the flush has range tombstones, the memtables go through `CompactionIterator` (no compaction, the flush's snapshots, earliest write-conflict snapshot, enforce_single_del_contracts, a `MergeHelper` with snapshots.back(), blob extraction and blob base values from the base version) exactly as BuildTable; TimedPut entries get their preferred seqno after it. Same for the recovery flush. Memtables with only Put / Delete / blob index / entity entries keep the copy loop (its output equals the iterator's for them). Differentials: puts/deletes/snapshots, merges (no base, Put base, Delete base, operand hidden by a Put), merges stopped at snapshots, merges with range tombstones, covered keys, single-delete pairs, several flushes, recovery flushes, 4 seeded random op streams: identical files and tickers. | With a transaction snapshot checker the copy loop is kept (no version dropped, nothing merged; correct, left to compaction); persist_user_defined_timestamps = false keeps its own min-timestamp path (merges not collapsed there). |
| Compaction filter at flush | The factory's flush filter was created and checked for IgnoreSnapshots but never applied. (Not observable against the 11.12 C API: its factory never asks for flushes.) | The filter (Context: not full, not manual, the CF id) goes to the CompactionIterator and the MergeHelper (level 0): Remove (Deletion at the value's seqno), ChangeValue, RemoveAndSkipUntil, Purge, merge operands newer than every snapshot; the plain `compaction_filter` option is not applied to flushes (as upstream). Recovery flushes ask `ShouldFilterTableFileCreation(isFlush: true)` too (the managed API has no reason enum). No ticker: upstream records no dropped-key ticker for flushes. | Same two exceptions as above (snapshot checker, timestamps in memtable only): the filter is not applied there. |
| min_write_buffer_number_to_merge | Ignored: every sealed memtable was flushed into its own L0 file at once (native waits; differential `SealedMemtablesWaitForMinWriteBufferNumberToMergeLikeNative`: native 2 sealed memtables / 0 files, then 1 file of 8 entries after a manual flush). | `ColumnFamilyData.HasPendingFlush` is IsFlushPending: `FlushRequested && n > 0 \|\| n >= min_write_buffer_number_to_merge`. `FlushRequested` is set by manual flushes (also with an empty memtable), WAL-size (kWalFull) and write buffer manager switches and error recovery, not by a full memtable; cleared when a flush picks the last waiting memtable. The picked memtables are merged in one flush (rule (A) across memtables, merges across memtables through the CompactionIterator). Sanitizing (<= max_write_buffer_number - 1; 1 with atomic_flush) was already ported. | `FlushOptions.AllowWriteStall` (WaitUntilFlushWouldNotStallWrites, which also reads min_write_buffer_number_to_merge) is still not implemented. |
| paranoid_file_checks for flush outputs | Not read back. | BuildTable's OutputValidator: the NPHash64 of every key / value added is kept and compared after reading the finished table back through the table cache; "Paranoid checksums do not match" (Corruption), the output deleted. With the option set the flush takes the CompactionIterator path (identical output), which keeps the hash. Test hook `BuildTable:BeforeOutputValidation`. | With a snapshot checker the read-back runs without the hash comparison. The order check of OutputValidator (one key comparison per entry) is not done in the plain copy loop (a memtable iterates in order). |
| MANIFEST size check on close | Not done. | `VersionSet.VerifyManifestSizeOnCloseAsync` on every close of a writable DB: closes the writer, compares the file size with the bytes written, on a mismatch logs "MANIFEST verification on Close ..." and writes a new MANIFEST (empty edit); then the content check of verify_manifest_content_on_close. | OnIOError (kVerify) listener call. |

Default flush output: with default options (no merge operator in use, no filter, min_write_buffer_number_to_merge = 1,
paranoid_file_checks off) memtables of Put / Delete entries take the unchanged copy loop; the differential
`PutsAndDeletesMatchNative` passed before and after these changes (no difference to native found there). Costs to measure:
one predictable branch per memtable insert (the HasFlushResolvedEntries flag), one scan of the memtable list per
HasPendingFlush call; flushes of memtables with merges / single deletes / range tombstones now run the CompactionIterator
(virtual iterator calls per entry, a MergingIterator over several memtables) instead of the copy loop.

## Audit #5: standalone range tombstones in universal compaction

Read against `FileMetaData::FileIsStandAloneRangeTombstone` (`db/version_edit.h`), `UniversalCompactionBuilder`
(`db/compaction/compaction_picker_universal.cc`: constructor, `CalculateSortedRuns`, `ShouldSkipMarkedFile`,
`PickDeleteTriggeredCompaction`, `BuildCompactionToNextLevel`, and every reader of `level_has_marked_standalone_rangedel`),
`CompactionPicker::PickFilesMarkedForCompaction` / `GetOverlappingL0Files` / `SetupOtherInputs` (`starting_l0_file`),
`VersionStorageInfo::ComputeFilesMarkedForCompaction` / `RemoveFilesBeingCompactedFromCompactionCandidates`
(`standalone_range_tombstone_files_mark_threshold_`) and the snapshot release path of `DBImpl`
(`ReconcileOldestSnapshotForColumnFamily`, `UpdateSnapshotCompactionThresholds`). Unit tests:
`Audit5StandaloneRangeTombstoneTests`; native differential: `Audit5StandaloneRangeTombstoneCompatTests` (native 11.12
behaves the same; no gate).

Found through `AtomicReplaceRangeTests.UniversalPartialOverlapIngestsRangeTombstoneBelowNewFiles`, which had dropped the
upstream shape assertions (after `WaitForCompact` with the snapshot held, and after the release): with them restored it
failed 40 of 40 runs, because the port compacted the ingested tombstone file (L5) into L6 while the snapshot was held
(reason `FilesMarkedForCompaction`). The intermittent failure noted in the previous section was that compaction winning
the race against the assertion taken right after the ingestion. Restored; 40 of 40 runs pass.

| Item | What differed | Now |
|---|---|---|
| Standalone files not recognised | The picker header said the per-file entry counts were not kept; they are (`SetEntryStats`). | `FileMetaData.FileIsStandAloneRangeTombstone`. Ingested files get their entry stats from the properties read while validating them (upstream reads the same values in `MaybeInitializeFileMetaData`), so the picker does not depend on the capped stats load of the new version. |
| Deferral while a snapshot is older | A marked standalone file was compacted at once. | `UniversalCompactionPicker` gets the live snapshots and the DB's snapshot checker (`PickCompaction(vstorage, snapshots, snapshotChecker, requireMaxOutputLevel)`; earliest snapshot only without user-defined timestamps). `ShouldSkipMarkedFile` defers the file until `DataIsDefinitelyInSnapshot(largest_seqno, earliest snapshot)`, and while the next older sorted run also has a marked standalone file. Used for the single-level path and, through a skip predicate, `PickFilesMarkedForCompaction`; the leveled picker passes a predicate that never skips, as upstream. The file's sorted run is found by a scan of the (short) run list instead of upstream's per-pick `std::map`. |
| Other universal compactions | Size amp, size ratio, sorted-run count and periodic compactions could take the run holding the file. | `SortedRun.LevelHasMarkedStandaloneRangeDel`: those compactions stop at (or do not count) such a run, as upstream. |
| Newer L0 files pulled in | An L0 standalone file was compacted with the newer L0 files it overlaps. | `starting_l0_file` for `GetOverlappingL0Files` / `SetupOtherInputs`. |
| Rescheduling on snapshot release | Nothing re-examined the deferred file. | `VersionStorageInfo.StandaloneRangeTombstoneFilesMarkThreshold` (computed with the marked files); `DbImpl._standaloneRangeDeletionFilesMarkThreshold` (minimum over the column families, lowered when a version is installed); a snapshot release with the oldest snapshot at or past it schedules the column families whose threshold it passed and recomputes it over all of them, so a later release schedules another attempt while the file is still marked (as in `StandaloneRangeTombstoneSnapshotAdvanceRequeuesScheduling`). |
| Ingestion notification poisoned the table cache | `NotifyOnExternalFileIngested` opened the ingested table through the table cache with a `FileMetaData` lacking its largest seqno; the cached reader had no global sequence number, so a later compaction read the file's range tombstones at seqno 0 and kept the keys they delete. It was hidden while the stats load of the new version opened the table first. | The notification reports the properties read during validation (upstream `info.table_properties = f.table_properties`). Covered by `StandaloneRangeDeletionEndKeyIsExclusive` (listener registered). |

Left: `Compaction::FilterInputsForCompactionIterator` (input files fully covered by a standalone tombstone that the
earliest snapshot sees are dropped without being read, with the `num_filtered_input_files_*` / `bytes_skipped_*`
compaction statistics) is not ported: the port reads those files and drops their keys in the compaction iterator. The
output and the resulting levels are the same; the I/O and those statistics differ (they stay 0).

## Audit #6: the methods and configuration Mosaik uses (2026-11-14)

Every call Mosaik's `ROCKSDB_MANAGED` build makes (`Mosaik/Graph/src/Graph/Storage/`, the `RocksDbManagedCompat` shim) and
every option it sets was traced into the port and into the C++, in four slices: the read path with Mosaik's table options
(partitioned index and filters, cache pinning, the data block hash index, the memtable bloom, fixed-prefix families with
`optimize_filters_for_hits`, a custom comparator); the write path and DB options (one write buffer manager over ~30 column
families, `max_total_wal_size`, DeleteRange / DeleteFilesInRange / CompactRange, flush); WAL archiving, tailing,
checkpoints, backups and read-only open; properties, memory accounting, the shared LRU cache and the info LOG. Managed and
native were compared side by side with Mosaik's exact options (`tests/RocksDb.Managed.CompatTests/Audit6/`).

No wrong read result was found. Three findings were in Mosaik itself and were fixed there (a replica rebuilt from a
checkpoint did not replay the checkpoint's WALs, which it wrote outside its `wal_dir`; a second WAL archive cleanup
ignored the replica retention window; per-family cache numbers came from the default family's private cache).

### Fixed

Write path:

- File-system errors (env/io_posix.cc IOError, port/win/io_win.h IOErrorFromWindowsError): every local file-system failure goes through RocksDbException.FromErrno / FromWin32Error / FromIOException. ENOSPC -> retryable NoSpace, ENOENT -> PathNotFound, ESTALE -> StaleFile; Windows disk-full / not-found the same way. Deviation: EDQUOT is also NoSpace. A flush or WAL write on a full disk is a NoSpace HardError, recovered by the DB's SstFileManager once free space exceeds the reserved buffer (ErrorHandler::RecoverFromNoSpace), or by Resume(). A recovery attempt while the disk is still full can open its new WAL there, so callers may see more than one NoSpace before writes resume. OutOfSpaceTests (/dev/full).
- Write buffer manager flush selection (db_impl_compaction_flush.cc:4705): CFs with imm()->IsFlushPendingOrRunning() are skipped; IsFlushPending / IsFlushPendingOrRunning ported from memtable_list.cc:477-492.
- Parallel flushes of one column family (MaybeScheduleFlushOrCompaction, PickMemtablesToFlush, TryInstallMemtableFlushResults, RemoveMemTablesOrRestoreFlags, RollbackMemtableFlush): ported; results committed oldest memtable first by whichever job is committing; a failed flush rolls back the later completed ones. Deviations: one MANIFEST write per completed flush, not one per commit round; a waiting result's files stay protected individually, released on commit, rollback or close; atomic flushes: see "Audit #6 follow-ups". Fixed along the way: NumNotFlushed counts every listed memtable, Flush(wait) waits for the commit, the 2PC min-prepared-log scan includes completed-but-uncommitted memtables, BlobDirectWriteManager.Seal no longer shares the header buffer with the write leader. Open: epoch numbers are assigned when memtables are picked (flush_job.cc:217), so an older flush rolled back while a newer one runs gets a larger epoch on re-flush (paranoid_checks=false only) - possible upstream flaw, not changed; no test for a MANIFEST write failure while committing a waiting result.

Read path:

- `BlockBasedTableIterator` iterate_upper_bound handling (`FindBlockForward` `next_block_is_out_of_bound`,
  `CheckDataBlockWithinUpperBound`, `CheckOutOfBound` after seeks, `UpperBoundCheckResult` / `IterBoundCheck`, consumed by
  `LevelIterator.SkipEmptyFileForward`): a bounded scan read one data block past the bound per sorted run; it now reads the
  blocks native reads (`Audit6ReadPathCompatTests.BoundedScanDataBlockReadsMatchNative`: 320 data block misses on both over
  32 prefix scans, 352 before). Deviations, measured: no `CheckOutOfBound` per `Next()` within a block and no `DBIter`
  kInbound skip (`DbIter` compares every key; without upstream's `IteratorWrapper` result cache asking the chain cost
  5-7% on short scans and changes nothing observable). auto_readahead_size: see "Audit #6 follow-ups".
- Iterators no longer skip the prefix filter of the last L0 file under `optimize_filters_for_hits`: C++
  `AddIteratorsForLevel` passes `skip_filters=false` for L0, `IsFilterSkipped(level, is_file_last_in_level)` is for
  Get / MultiGet only. Tailing iterators never skip filters (`forward_iterator.cc`).
- Explicit `readahead_size` uses one synchronous buffer as C++ (`num_buffers = async_io ? 2 : 1`, block + readahead,
  `RefitTail`), ending at the end of the file; buffers over 4 MiB are not pooled. A read before the buffer goes to the file
  (`TryReadFromCache`); before, a reverse scan re-read a readahead window per block. Not ported: direct-I/O alignment.

Properties, memory and open:

- Memory properties: cur-size-active-mem-table, cur-size-all-mem-tables, size-all-mem-tables read the active memtable's ApproximateMemoryUsageFast (arena allocated bytes cached by ShouldFlushNow, db/internal_stats.cc); immutables keep ApproximateMemoryUsage; an empty memtable reports its 2 KiB inline block. Deviation: arena blocks counted at requested size, native at malloc_usable_size (glibc rounds a few bytes, heap-state dependent).
- estimate-table-readers-mem: BlockBasedTable::ApproximateMemoryUsage ported in full (Rep, filter/index/uncompression-dict reader objects, owned blocks, TableProperties::ApproximateMemoryUsage, UDI). Object sizes are sizeof constants of main on x86-64/libstdc++ through the malloc_usable_size model; replaces the omission noted under "Utilities: debug, migration, memory". Range tombstones and pinned index/filter partitions not counted, as upstream; filter partitions the port owns without a block cache are counted (port-only memory). The 11.12 package's Rep is 24 bytes smaller (32 after malloc rounding).
- Default block cache: HyperClockCacheOptions(32 MiB) with estimated_entry_charge = 0 (AutoHyperClockTable), as BlockBasedTableFactory::InitializeOptions. Still DB-wide in the port (C++: per table factory).
- LoadTableHandlers with max_file_opening_threads (TableHandlerLoader: VersionBuilder::Rep::LoadTableHandlers + LoadTableHandlersHelper) at DB::Open (before versions are built) and in ProcessManifestWrites (one thread; paranoid_checks failures fail the LogAndApply). Table cache opens files under a striped per-file lock (loader_mutex_). Deviations: no more threads than files; ingestion's file_opening_threads not ported. Best-efforts recovery: see "Audit #6 follow-ups".
- LruCache / HyperClockCache: SetCapacity and SetStrictCapacityLimit hold a config lock (config_mutex_).
- Open: empty default cache pinned usage native 64 (CacheEntryStatsCollector's zero-charge entry), managed 0; cache usage 1.04x and pinned usage 1.39x native after the same workload, not investigated.

### Left as is

- `ArenaSlabPool` keeps up to 256 MiB of freed memtable arena blocks (pinned arrays), reported by no metric and not
  trimmed under memory pressure; C++ frees the blocks with the memtable. Kept by decision.
- `estimate-num-keys` scans every file per call where native keeps counters (values exact).
- `GetSortedWalFiles` does not wait for pending purges or cross-check the MANIFEST like `GetSortedWalFilesImpl`; the WAL
  archive folder is created on the first archive, not at open.
- With file deletions disabled the alive WAL total never drops, so every write runs the `SwitchWal` check, which scans the
  alive WALs for the oldest (C++ reads `alive_wal_files_.begin()`).

## Audit #6 follow-ups: readahead trimming, concurrent atomic flushes, best-efforts recovery through the table cache (2026-11-14)

- `ReadOptions::auto_readahead_size` ported (`BlockCacheLookupForReadAheadSize`, `block_handles_`, `is_index_out_of_bound_` /
  `is_index_at_curr_block_`, `IsNextBlockOutOfReadaheadBound` incl. the seek-key prefix, `direction_`,
  `FilePrefetchBuffer::ReadAheadSizeTuning` for both buffers, `LookupAndPinBlocksInCache`, `use_block_cache_for_lookup =
  false`, READAHEAD_TRIMMED). Applies wherever a readahead buffer is read (readahead_size, async_io, implicit auto readahead
  without OS prefetch); as upstream, OS-prefetch readahead is not trimmed. Fixed with it: column families without a prefix
  extractor did not pass the read options to L0 / level table iterators. Deviations: windows are not aligned to the file's
  4 KiB sector (native aligns even without direct I/O; managed reads at most 2 pages less per scan); async moves still read
  no readahead buffer (NextAsync after a sync Seek consumes the queue synchronously); an index-partition error during the
  lookup throws instead of being deferred; the lookup requires a `Cache.BlockCache` (not the legacy IBlockCache seam).
  `ReadaheadTrimmingCompatTests`: Mosaik-shaped bounded / prefix scans with a 16 MiB readahead read 1.83 MB per 48 scans
  against native's 2.02 MB (82.5 MB before); data block misses, hits and READAHEAD_TRIMMED equal native.
  `ReadaheadTrimmingTests` (prefetch_test.cc ports and randomized tuned-vs-untuned programs).
- Atomic flush (AtomicFlushMemTablesToOutputFiles / InstallMemtableAtomicFlushResults), concurrent as upstream: several atomic flush jobs may run at once, a new one scheduled once the previous one has picked; each job picks every column family's unpicked memtables up to the newest completed switch in one mutex hold; a job waits (atomic_flush_install_cv_, here the background signal) until its first memtable is the oldest in each of its column families, and aborts on a MANIFEST error, shutdown, or (non-recovery) a background error that stopped background work; one MANIFEST atomic group, memtables removed and super versions installed in the LogAndApply critical section; on failure every column family of the flush is rolled back (RollbackMemtableFlush without succeeding memtables). The error-recovery flush (force_atomic_flush) is an ordinary atomic flush, no longer exclusive. Deviations: recovery waits for running atomic flushes before it picks (closes the window between WaitForBackgroundWork and the pick, where an older flush that rolls back would leave the recovery flush waiting); no second SetBGError after an install-wait failure (it would fire OnBackgroundError twice); job ids per column family; global retry back-off. num-running-flushes now counts an atomic flush once, as upstream. Tests: ConcurrentAtomicFlushTests (ports of BgThreadNoWaitAfterManifestError, DBStuckAfterAtomicFlushError, AtomicFlushRollbackSomeJobs). Open, same in upstream: a failed non-atomic commit (RemoveMemTablesOrRestoreFlags) restores only its own batch; later completed results of that column family wait for its next non-atomic flush.
- Best-efforts recovery (VersionEditHandlerPointInTime): table files are verified and loaded through the column families' table caches, as upstream. VerifyFile = VersionSet::VerifyFileMetadata: a size mismatch counts as missing; with verify_sst_unique_id_in_manifest the file is opened through TableCache::FindTable, so a wrong unique id is Corruption, i.e. missing. LoadTables of each point-in-time version = VersionBuilder::LoadTableHandlers via TableHandlerLoader (max_file_opening_threads, initial-load limit min(16, capacity/4), prefetch off); Corruption or PathNotFound skips the point in time. Statuses follow ApplyFileAddition: PathNotFound, NotFound and Corruption are missing, any other error fails that MANIFEST (before, an I/O error quietly counted as missing). Column families the DB does not open are not checked. The readers opened during recovery are adopted by the ColumnFamilyData (ColumnFamilyData.NewTableCache), so nothing is opened twice, and they survive a failed MANIFEST attempt. Deviations: blob files are verified by a direct open, not through BlobSource (it needs the DbId, known only after the replay); the size check uses the file's own path id where upstream uses cf_paths[0] (looks like an upstream bug); loaded readers are not pinned (pin_table_handle); intermediate_files_ (ManifestTailer only) not ported. Tests: BestEffortsRecoveryTableCacheTests.


## Audit #7: failure modes and edge cases (2026-11-16)

Six parallel reviews of what the port does on bad input and bad conditions: corrupt or truncated SST, blob, WAL,
MANIFEST, CURRENT and OPTIONS bytes; I/O errors at every step of the write, flush, compaction and close paths; misuse of
the public API (use after dispose, foreign handles, boundary arguments); transaction, WriteBatchWithIndex, backup and
checkpoint failure paths; and the replication / switchover / Raft layer under transport faults. Every finding was checked
against the C++ (file and function cited in the fix and the test) and, wherever the C API can reach the path, against
native 11.12 in-process side by side (`tests/RocksDb.Managed.CompatTests/Audit7/`). Where native cannot be driven (no C
API, undefined behaviour, or a native crash), the reason is stated. Tests: `tests/RocksDb.Managed.Tests/Validation/Audit7*`,
`tests/RocksDb.Managed.CompatTests/Audit7/`, `tests/RocksDb.Managed.Replication.Tests/Audit7ReplicationTests.cs`. Seeded
fuzzers (`AUDIT7_TABLE_SEED` / `AUDIT7_TABLE_ROUNDS`, `AUDIT7_SEED`) log their seed.

### Fixed

Corrupt input (SST, blob, compression):

- `SstFileReader.VerifyChecksum` decompressed blocks, without the table's dictionary: a valid LZ4 / ZSTD / zlib table with
  a compression dictionary failed with Corruption. Now raw block + checksum only (`BlockBasedTable::VerifyChecksumInBlocks`,
  BlockFetcher with decompress = false). Native `rocksdb_verify_checksum`: OK.
- Block handles from a damaged footer or index: an offset of 2^63 or more reached the file layer as a negative offset
  (ArgumentOutOfRangeException), a size near 2^32 overflowed (`OverflowException` in the cache tiers). Now IOError for an
  offset above long.MaxValue (pread's EINVAL), truncated-read Corruption past the end, Corruption "block too large"; the
  async tail prefetch compares offsets unsigned. Native (ingestion of the damaged file): same codes; native aborts
  (`bad_alloc`) on a 2^40 size and segfaults on a wrapping one, the port returns Corruption.
- A damaged stored uncompressed size: OutOfMemoryException above `Array.MaxLength`, ArgumentOutOfRangeException for a
  snappy length above int.MaxValue, and ~2 GiB allocated (and pooled) per corrupt block below. Now Corruption when the
  size exceeds `Array.MaxLength` or the codec's maximum expansion of the payload (snappy 22x, LZ4 256x + 64, deflate
  1040x + 4 KiB, zstd 32768x + 128 KiB; no valid stream is rejected; native-written maximally compressible blocks read
  back). Native: Corruption for all four codecs, except the LZ4 upstream bug below.
- Plain table: a sub-index offset out of range threw ArgumentOutOfRangeException (C++: unchecked, undefined behaviour);
  cuckoo: a damaged `rocksdb.num.entries` sized a `List` of up to int.MaxValue (C++: `reserve` throws). Both Corruption.

Corrupt metadata (WAL, MANIFEST, OPTIONS):

- DB open hung forever on a single bit flip of a WAL or MANIFEST record type to a recyclable type in a non-recycled log
  (`log_reader.cc` `ReadPhysicalRecord`: `if (first_record_read_ && !recycled_) return kBadRecord;` without consuming
  the header, and `ReadRecord` parses it again; same in `FragmentBufferedReader::TryReadFragment`). **Deliberate
  deviation**: the record is dropped and reported as a checksum mismatch (its CRC covers the type byte), so
  PointInTime / SkipAny keep the records before it and TolerateCorruptedTail / AbsoluteConsistency fail with Corruption.
  Native 11.12 (child process): open hangs. Upstream issue draft: `upstream-issues/08-log-reader-recyclable-type-hang.md`.
- A damaged level number in a MANIFEST new-file record (up to 2^31 - 1) built one level list per level: out of memory or
  minutes of work. Now InvalidArgument "db has more levels than options.num_levels" at once for levels >= 4096 (C++:
  `invalid_level_sizes_` then `CheckConsistencyForNumLevels`). Native: the same code for levels 7, 4096, 1e9, int.MaxValue.
  Deviation: upstream would still open if a later edit deleted that file.
- OPTIONS files: `options_file_version` overflow threw ArgumentOutOfRangeException (now wraps like `ParseVersionNumber`);
  a torn last line without '\n' was parsed (`LineFileReader::ReadLine` drops it); unknown or malformed
  `memtable_factory` / `table_factory` / `flush_block_policy_factory` ids were rejected (native ignores them,
  `ignore_unsupported_options` defaults to true); `read_amp_bytes_per_bit` uses upstream's truncating ParseUint64 and
  `block_protection_bytes_per_key` is a uint8. All compared with `rocksdb_load_latest_options`.

Write path, background errors, close:

- Close with a WAL that fails to close stopped half way: the MANIFEST writer stayed open, table caches and memtables were
  not released, file handles leaked. Now as `CloseHelper`: each WAL is cleared (`ClearWriter`: only the buffer write-out
  is reported, the file close is not), the first error is kept and thrown after the close completes; MANIFEST close
  errors likewise.
- Flush (and WaitForCompact) after `CancelAllBackgroundWork` threw ObjectDisposedException on an open DB; now
  ShutdownInProgress (`WaitForFlushMemTables`). Native 11.12: "Shutdown in progress" for both.
- A write stalled on stopped writes waited forever behind a soft background error that nothing would recover; now
  Incomplete with the background error when no recovery is in progress (`DelayWrite`).
- An operation racing the close (CompactRange, a slow-path read, `Iterator.Refresh` after Dispose) spun a core forever in
  `GetReferencedSuperVersion` on the released super version; close now marks the column family closed first and the
  loop throws ObjectDisposedException. Found by a randomized close race test (a few hangs per 40-60 runs). A failed
  iterator Refresh / RefreshAsync / SetBounds now disposes the iterator and rethrows (before, it silently iterated
  nothing); a foreign or released snapshot is rejected before the iterator's view is released.

- Releasing an iterator never purged the files its super version kept alive: the inputs of a compaction that ran while
  the iterator was open stayed on disk until the next flush, compaction or close. Now as `CleanupIteratorSuperVersion`:
  on the last reference the iterator release runs FindObsoleteFiles / PurgeObsoleteFiles, in the background (HIGH pool)
  with `background_purge_on_iterator_cleanup` / `avoid_unnecessary_blocking_io`. Native 11.12 (`.sst` files on disk:
  2 L0 files, iterator open, CompactRange, iterator disposed): 2 -> 3 -> 1; managed was 2 -> 3 -> 3, now 2 -> 3 -> 1.
  Point reads keep upstream behaviour (`ReturnAndCleanupSuperVersion` does not purge: a Get that drops the last reference
  leaves the files to the next purge), which made `FailedCompactionLeavesNoOrphanOutputs` flaky; that test now triggers a
  purge before comparing, and `PointReadReleasingTheLastReferenceLeavesCompactionInputsToTheNextPurge` pins the race.

Public API:

- Pooled public objects (`WriteBatch`, `WriteBatchWithIndex`, `PooledValue`): a stale second Dispose after the object was
  rented again cleared the next renter's batch (or returned its buffer) while it was in use, losing its writes; two
  Disposes without a rent in between handed the next renter a batch without a header. Each rent now returns a new
  handle and only the inner state (rep buffer, index, value buffer) is pooled; Dispose takes it out once
  (`Interlocked.Exchange`), later use throws ObjectDisposedException, a second Dispose does nothing, writing a disposed
  batch throws instead of writing an empty batch. The engine's single-key writes use an internal pool never handed to
  callers, so `db.Put` is unchanged. Cost (Release, bytes per operation): `WriteBatch.Rent` + Put + Dispose 0 -> 88,
  WBWI 0 -> 152, `GetPooled` + Dispose 0 -> 32 (docs/allocations.md). No native counterpart (no pool; a C++ batch is
  deleted once, rocksdb-sharp's Dispose is idempotent).
- `DropColumnFamily`, `IngestExternalFiles` and `NewIterator` with another DB's column family handle: the drop went through
  the wrong DB's MANIFEST and the memtables were released twice at close. Now InvalidArgument (C++: undefined behaviour).
- Ingestion into a column family dropped during the ingestion's prepare: InvalidArgument "cannot ingest an external file
  into a dropped CF" (`db_impl.cc`, IngestExternalFiles), was ColumnFamilyDropped.
- A disposed `MultiGetBatch` ran as an empty batch; now ObjectDisposedException.

Transactions:

- TransactionDB direct writes on a column family with user timestamps: NotSupported (`FailIfCfEnablesTs`), was
  InvalidArgument; WriteCommitted `Write(batch)` with timestamped keys: NotSupported (`FailIfBatchHasTs`), was unchecked.
  Native: both NotSupported.
- Transaction snapshots are released once neither the transaction nor a save point refers to them (C++: `shared_ptr`
  with `ReleaseSnapshot` as deleter); before, every `SetSnapshot` stayed live until Dispose (100 calls, 100 snapshots).
- A recovered prepared section with a DeleteRange / TimedPut / blob index fails the open with InvalidArgument
  "DeleteRangeCF not implemented" etc. (the `WriteBatch::Handler` defaults reached by `RebuildFromWriteBatch`), was
  NotSupported; every recovered transaction is disposed when one rebuild fails. Native: same message.

Replication layer (reference: rocksdb-sharp):

- `ProgressReporter`: a send failing with the transport's own OperationCanceledException (a call timeout) ended the loop
  for good: a Raft leader could no longer commit that follower's entries, `WriteAck = Replica` answered NotReplicated,
  archived WALs were never retired. Only the reporter's own token ends it now (rocksdb-sharp's hosts swallow any failure).
- A cluster follower whose resync could not start (recording the log end failed) never followed a stable leader again;
  it now re-attaches after the retry delay (rocksdb-sharp's `PerformResyncAsync` always ends with `EnsureFollowerStream`).
- A resync whose close of the old database reported an error left the node "resyncing" for good; the close error is
  logged and the restore goes on (native `rocksdb_close` reports nothing).

### Upstream behaviour found (the port matches native unless noted)

- LZ4 with a stored size of 0xFFFFFFFF: `LZ4_DecompressBlock` passes the size as int -1 and treats LZ4's -1 as success,
  so native accepts 4 GiB of uninitialized memory as the block. The port returns Corruption. Not driven in-process by the
  compat test (it crashed the test host).
- Native aborts on footer handles with a 2^40 or wrapping size, and on a TimedPut WriteBatch record whose value is shorter
  than 8 bytes (`ParsePackedValueWithWriteTime`, `std::length_error`); the port returns Corruption.
- A backup restore whose deletion of a stale WAL in the destination fails reports success, and the next open replays
  that WAL (`BackupEngineImpl::DeleteChildren` ignores errors). Port matches native (compat test with `chattr +i`).
- Silent data loss without an error, in every recovery mode: a zeroed record header, a CRC-valid broken zstd WAL frame, a
  removed or empty WAL, a whole record cut out (sequence gap). Port matches native.

- Upstream issue drafts, each reproduced with a C API program against native 11.12 and checked unchanged on `main`
  (`upstream-issues/`): 08 log reader hang on a recyclable type, 09 LZ4 size 0xFFFFFFFF accepted, 10 huge block handle
  aborts the process, 11 short TimedPut value aborts every open, 12 restore ignores a failed stale-WAL delete, 13 WAL
  records dropped without a report (a zeroed header mid-log leaves a hole; a CRC-valid broken zstd frame), 14
  UserWriteCallback not exception safe (audit #8).

### Open

- `GetUpdatesSince` stopped below LastSequence ended with OK where native returns TryAgain. **Fixed in audit #11**
  (see there).

The port may be stricter than native when reading OPTIONS files, never less strict (project rule). Fixed to that rule:
an empty `comparator=` is InvalidArgument "Missing configurable object" (`OptionTypeInfo::Prepare` / `Validate`, no
kAllowNull); `blob_compression_opts` takes the legacy ':' form like `compression_opts` and rejects an empty or malformed
value ("unable to parse the specified CF option", `cf_options.cc` ParseCompressionOptions); a malformed
`file_checksum_gen_factory={` keeps the factory set earlier (native ignores it as unsupported). The compat fuzz
`MutatedOptionsFileAcceptedOrRejectedLikeNative` fails only when native rejects and the port accepts (240 seeds x 3,000
mutations: none). Stricter than native, accepted by the rule: a malformed Customizable struct (`compression_manager={`),
escaped characters in struct field names (native unescapes the whole value first), unbalanced braces in struct values,
dotted names (`comparator.`, `filter_policy.`, ...; `OptionTypeInfo::Find` maps the prefix), a bare `memtable`, `int`
options whose value or k/m/g shift overflows (native wraps), stricter integers in
`max_bytes_for_level_multiplier_additional`. Resulting option values are not compared (the C API cannot read most back).

### Known deviations recorded by this audit

- A malformed WriteBatch is validated before it is written to the WAL (native writes it, fails the memtable insert and
  stops the DB with a background error; neither shows any of its keys).
- New-WAL creation failure in SwitchMemtable is WAL-related (C++: not), so with manual_wal_flush a retryable error is fatal
  instead of auto-recovered; `LogWriter.WriteBuffer` ignores the seen-error flag at close (native Close reports it);
  DelayWrite with a hard error during a recovery throws at once (C++ waits); the shutdown flush is skipped with a
  background error set (C++ attempts it and fails).
- WriteUnprepared: a failed rollback of a started transaction keeps it (locks, unprep_seqs) for a retry; upstream
  `Clear()`s it (read only, not drivable).
- Replication: cancelling a write that waits on a held write gate throws OperationCanceledException (rocksdb-sharp:
  false); `ReplicaFollower.FollowAsync` does not report its start position before its first chunk (a new replica is not
  tracked for WAL retirement until then; recovers through a resync; not tested).
- `db.NewIterator(foreignCf)` is InvalidArgument (C++: undefined behaviour). Ingestion into a column family dropped
  before the call is ColumnFamilyDropped (main's `LogAndApply`); native 11.12 returns InvalidArgument.
- IOError for a block offset above long.MaxValue carries no file name.

### Verified

- Mutation fuzz of block-based tables (format_version 2-8, every checksum type, every codec with and without a
  dictionary, binary / hash / partitioned / first-key / trie indexes, data block hash index, separated key/value blocks,
  all filter kinds, range deletions; sync, async and adaptive open; Get / MultiGet / iterators sync and async;
  VerifyChecksum): only statuses escape, every operation terminates. Plain, cuckoo and blob file fuzz likewise; DB-level
  fuzz with full checksums returns only correct values. Corrupt filter metadata reads as "may match" like native.
- Differential WAL / MANIFEST damage against native (about 1,000-2,000 damaged copies per seed and row, four recovery modes,
  legacy / recycled / zstd WALs) and 27 fixed damage scenarios, also read-only: same status and same recovered keys.
  CURRENT variants, WriteBatch bytes (2,400+ mutated batches against native), VersionEdit decode fuzz, OPTIONS fuzz. A
  failed open changes no file.
- Transient I/O error sweep over every mutating file operation, four write modes, manual and automatic resume: no
  acknowledged write lost after reopen. Close racing async writers, stalls, compactions and flushes: every call completes.
  Canceled writes are all-or-nothing. Every call after close is ObjectDisposed. Failed compactions leave no orphan output.
- API edge cases side by side with native: dropped column family handles, DeleteRange / CompactRange with reversed
  bounds, open errors (missing DB, LOCK held, unlisted column family, error_if_exists), checkpoint into an existing
  directory, SstFileWriter misuse, ingestion inputs, MultiGet with duplicate and empty keys, read-only and secondary
  misuse.
- Transaction state machines, save points (3000 nested), lock timeouts / cancellation / LockBatch failure, 2PC recovery
  across reopens, optimistic conflicts, WBWI against a randomized model; backup and checkpoint with a fault at every
  mutation; 40 random bit flips / truncations of backup files always Corruption on verify and restore.
- Replication: plain follower against a transport that duplicates, loses and reorders chunks (each chunk applied once),
  cancellation at chunk boundaries, GetUpdatesSince / WalTailer statuses, snapshot receiver validation, Raft term map and
  log end durability, every catch block in Hosting / Switchover / Cluster.

## Audit #8: the asynchronous implementation (2026-11-16)

Four parallel reviews of the async side of the port: the async primitives and the write path; the read path and
iterators; the file layer, background work and the async control APIs; transactions, utilities and the public async
surface. Native RocksDB has no async API, so the reference for an async call is the port's sync path (one implementation
for both, `synchronous: true`) and, below it, the C++ semantics of the operation; native was compared where it can
observe the outcome. The reviews ran the sync and async APIs side by side on file systems whose async members really
complete asynchronously (and out of order), under a deliberately exhausted thread pool, and on a single-threaded
`SynchronizationContext`. Tests: `tests/RocksDb.Managed.Tests/Validation/Audit8*`.

### Fixed

- Disposing an iterator while one of its async moves waited for a file read returned its pooled core immediately; the
  next `NewIterator` rented it and the stale move then repositioned that unrelated iterator (k00300 -> k00305 in the
  test). Pending async moves are now tracked (pooled, no cost when a move completes synchronously) and Dispose hands the
  release to the move. A pending scan step then fails with ObjectDisposedException.
- `ScanAsync` moved the inner DB iterator directly instead of going through the iterator core: no NUMBER_DB_SEEK / NEXT /
  FOUND / ITER_BYTES_READ, no query tracing, and a tailing iterator was not renewed (after a flush ScanAsync missed writes
  the sync `Range()` returns). Overlapping `MoveNextAsync` calls moved the iterator under a pending step; they now throw
  InvalidOperationException, and `MoveNextAsync` after the enumeration's DisposeAsync returns false.
- `GetAsync` restarted the table lookup synchronously for merge chains, counting block cache, filter and bytes-read
  tickers twice (values were correct); it now uses the sync path's entry-visiting table lookup.
- Close hung behind writes stalled by a shared `WriteBufferManager` (allow_stall): close released the first stalled
  write, the next queued writer stalled again, and the stall loop did not observe the closing flag. It now leaves the
  queue with ObjectDisposedException, as `DelayWrite` does (C++: DelayWrite stops at shutting_down_).
- Dispose could block up to 35 s on a starved thread pool: the private SstFileManager's delete scheduler and the info LOG
  writer waited for their thread-pool tasks. Dispose now waits only for a deletion in progress and drains the LOG queue
  itself (C++ CloseHelper joins only the DB's own threads).
- A cancelled MANIFEST write (`CreateColumnFamilyAsync`, `DropColumnFamilyAsync`, `SetOptionsAsync`) could leave the change
  committed in the MANIFEST while the caller saw OperationCanceledException; the OPTIONS write and WAL switch after a
  commit honoured the token too. The token now only bounds the wait for the MANIFEST writer slot; post-commit steps use
  no token (C++ `LogAndApply` cannot be interrupted).
- Range locks: a lock granted while its waiter was being cancelled was kept in the lock tree but never tracked by the
  transaction, so it was never released. The grant now stands (as on the point-lock path).
- Lock timeouts beyond int.MaxValue ms (`TimeSpan.MaxValue`, a far holder expiration) threw ArgumentOutOfRangeException
  from the point lock manager and the default custom mutex; sync and async also diverged between 24.8 and 49.7 days.
  Waits are now stepped (C++ `AcquireWithTimeout` / `TryLockFor` take any int64).
- Async writes counted IOSTATS bytes_written twice on file systems without RWF_NOWAIT buffered writes (ext4);
  `Sync()` and `SyncAsync()` on a closed file threw different exceptions; the OpenAsync documentation claimed asynchronous
  recovery reads.

- A user `UserWriteCallback` whose `OnWriteEnqueued` or `OnWalWriteFinish` throws left its writer linked in the write
  queue: every later write and Dispose hung. Upstream calls these void, non-noexcept callbacks with no exception safety
  (`WriteThread::JoinBatchGroup`: `LinkOne`, then `CheckWriteEnqueuedCallback()`), so a throw is undefined behaviour there.
  **Deliberate deviation** (decided by the maintainers): the exception is recorded on the writer, the writer completes its
  group normally (the other writers get their own outcome), then the DB sets a hard background error (Aborted,
  `BackgroundErrorReason.WriteCallback`, no auto-recovery; managed-only `ErrorHandler.SetHardBgError`, because upstream's
  severity maps make every WriteCallback / MemTable status fatal) and the caller gets the original exception. Later writes
  fail until `Resume()`; the throwing write's outcome is indeterminate (documented). Before, a throwing `OnWalWriteFinish`
  also failed every writer of its group after their WAL record was written. `ThrowingUserWriteCallbackFailsSafely`: 40
  rows (5 write modes x both callbacks x leader / follower x sync / async). Upstream issue draft in
  `upstream-issues/`.

### Open

- A sync writer queued behind an async write leader waits for the leader's thread-pool continuation (async WAL I/O,
  stall waits); with the pool full of sync writers a capped pool deadlocks and the default pool stalls until it injects
  threads. Repro `SyncWritersOnPoolThreadsBehindAnAsyncLeaderProgress`. First documented as a usage rule (do not mix
  the sync and async API); **fixed in audit #12** (mixed sync/async writers supported, the notice removed).
- `AsyncPrefetchBuffer.TakePending` blocked a compaction thread (or a sync CompactRange / scan) on a read continuation
  that needs a pool thread when the file system has no `Prefetch`. **Fixed in audit #11** (synchronous readahead).

### Known deviations recorded by this audit

- NUMBER_SUPERVERSION_ACQUIRES / RELEASES differ between sync and async (the per-processor slot is held across an await);
  FILE_READ_*_MICROS histograms, PerfContext timers and async read bytes_read are thread-local and not recorded (or
  under-counted) for reads that complete on another thread.
- GetAsync and async iterator moves do not apply `ReadOptions.Deadline` (documented); entity blob columns, the pessimistic
  snapshot check, the optimistic commit check and backup's session-id read use synchronous I/O inside async calls.
- Disposing an iterator whose sync moves left an async_io readahead in flight waits for the read (C++: AbortIO).
- Queued and follower writers ignore their CancellationToken (documented); a cancelled delayed leader still consumed its
  write-controller delay; cancelled rate-limiter waiters keep their bytes charged.
- `CancelAllBackgroundWorkAsync(bool)` and `ResumeAsync()` take no CancellationToken (upstream has none);
  `TryGetForUpdateAsync` rejects a null value buffer where the sync form accepts it; `TransactionDatabase` has no
  `SingleDeleteAsync` and WriteBatchWithIndex no async GetFromBatchAndDB.

### Verified

- Sync/async parity, seeded: writes in all five write modes (statuses, sequence numbers, tickers, contents, invalid
  writes), point reads and MultiGet across 13 ReadOptions variants over memtable + L0 + deeper levels with merges, range
  deletions, entities and blob values, iterator moves incl. randomly mixed sync/async moves, ScanAsync vs Range(),
  transactions (WriteCommitted / WritePrepared / WriteUnprepared, optimistic), backup / restore / checkpoint directories,
  WAL tailing, control APIs (same DB files after the same program).
- The sync API never reaches an async file member (no `SyncValueTask` fallback), also from the background work it
  triggers. With the thread pool exhausted, sync Open / Put / Flush / CompactRange / WaitForCompact / Get / iteration /
  Dispose progress.
- No deadlock on a single-threaded SynchronizationContext (sync calls on the context thread, async calls awaited on it,
  incl. a lock wait released by a sync commit); every await in the library uses ConfigureAwait (except the deliberate
  `BackgroundThreadPool.SwitchTo`); no AggregateException escapes.
- Cancellation: async reads cancelled while waiting for I/O leave nothing pinned and pooled objects reusable; canceled
  writes are all-or-nothing; FlushAsync / CompactRangeAsync / WaitForCompactAsync cancellation strands nothing;
  DisposeAsync racing them releases everyone; point-lock cancellation cleans the wait-for graph; backup cancelled
  mid-copy is garbage-collected.
- Mixed sync/async write groups, a failed insert reaching every writer once, async writers never resumed on a sync
  leader's thread; concurrent sync and async MANIFEST writers; FileSyncWorkers (800 concurrent offloaded syncs, each
  completed once, shared across DBs); async moves and scans allocate nothing in Release.
- Public async surface inventory (300 methods): every one takes a CancellationToken and has a sync counterpart, except
  listed and justified cases; the test fails on any change.

## Audit #9: opening and closing the DB (2026-11-16)

A dedicated review of the open and close sequences against `db_impl_open.cc` (DB::Open, Recover, RecoverLogFiles,
SetupDBId, WriteOptionsFile, DeleteObsoleteFiles at open), `db_impl.cc` (Close / CloseHelper / ~DBImpl),
`db_impl_readonly.cc`, `db_impl_secondary.cc` and `destroy_db.cc`, with native 11.12 compared side by side where the C API
reaches. Tests: `tests/RocksDb.Managed.Tests/Validation/Audit9OpenCloseTests.cs`,
`tests/RocksDb.Managed.CompatTests/Audit9/`.

### Fixed

- A second Dispose made while a close was running returned at once, before the first close released the LOCK: a thread
  that disposed and reopened got "lock ... already held by process" (sync and async). Now as `DBImpl::Close` /
  `~DBImpl` holding `closing_mutex_`: later closes wait for the running one (except a close from OnErrorRecoveryEnd raised
  by the recovery task the running close waits for); a close that failed before taking over the DB can be retried; the
  losing writer is returned to the pool; column family handle deletion is notified once. Native: concurrent `delete db`
  is undefined behaviour, argued from the source.
- An unexpected exception from the auto-recovery task escaped Close before anything was closed (e.g.
  `bgerror_resume_retry_interval = ulong.MaxValue` overflowed `TimeSpan`), leaving the LOCK and every file open. The
  interval is clamped to Task.Delay's maximum, the close tolerates any recovery-task failure (C++ CloseHelper:
  `CancelErrorRecoveryForShutDown`, then waits for `ReadyForShutdown`), and shutdown-flush I/O errors no longer stop a
  close (C++ logs "Shutdown flush failed").
- IDENTITY handling now follows `SetupDBId`: an IDENTITY that does not match the MANIFEST's db id is rewritten, an empty
  one gets a new id, and a read-only open generates an id without writing. Native (`rocksdb_get_db_identity`): same in
  all three cases.
- Opening a missing DB without create_if_missing: InvalidArgument "<db>/CURRENT: does not exist (create_if_missing is
  false)", native's message.
- The retry delay of a flush rescheduled to retain user-defined timestamps observes close (upstream also waits 100 ms
  inside the job; hardening).

### Known deviations recorded by this audit

- A missing column family without create_missing_column_families fails before recovery; native recovers first and
  leaves a new WAL, MANIFEST and flushed SST behind. Opening while the LOCK is held leaves the running DB's LOG alone
  (native renames it to LOG.old, its logger is created before LockFile). Opening a missing directory without
  create_if_missing creates nothing (native creates the directory, LOG and LOCK). A leftover `OPTIONS-*.dbtmp` is deleted
  at open (native keeps it). A secondary writes no info LOG. A failed OPTIONS persist at open is the raw IOError (native
  wraps the message, same code).
- No public `Close()` returning Aborted for unreleased snapshots: Dispose behaves like `~DBImpl` / `rocksdb_close`.

### Verified

- Crash during open: power loss, process kill with a torn last write, and a single transient failure at every mutating
  file operation of an open (and of the close after it) in 12 scenarios (replay and flush, avoid_flush_during_recovery,
  flushes during replay, partly flushed column families, create_missing_column_families, WAL recycling, separate
  wal_dir, track_and_verify_wals_in_manifest, after a process kill, best-efforts recovery, new DB, MANIFEST roll): the DB
  reopens twice with exactly the durable writes, nothing resurrected, the same DB id, every handle and the LOCK released.
- Crash during close in 6 scenarios (unflushed memtables, manual_wal_flush, shutdown flush of disableWAL writes,
  avoid_flush_during_shutdown, a pending compaction, a dropped column family purged at close): synced and flushed writes
  survive, the state is a prefix of the issued writes, unlogged writes are all or nothing.
- TransactionDB open crash sweep (WriteCommitted, WritePrepared): committed transactions survive, the prepared one is
  recovered as prepared.
- Against native: the files left after open/close sequences (LOG.old rotation, MANIFEST, 2 OPTIONS kept, WALs kept or
  flushed, SSTs), info log trimming, the last sequence number after every reopen, a fresh db_session_id per open, cleanup
  of leftover files at open, failed opens (unlisted column family, error_if_exists, LOCK held) leaving the same files.
- Read-only open and close perform zero mutating file operations; a secondary follows MANIFEST rotations and its close
  deletes nothing of the primary's; Dispose with an outstanding snapshot, iterator and transaction closes like `~DBImpl`.

## Audit #10: user customization points (2026-11-16)

Two reviews of the features where user code plugs into the engine: read side (prefix extractors / SliceTransform,
comparators, filter policies, read callbacks) and write side (merge operators, compaction filters and factories, table
properties collectors, SST partitioners, WAL filters, event listeners, file checksum generators, compaction services).
For each hook: the header contract and the engine code that calls it were read against the C++; where the C API can
plug the same callback (custom comparator, slice transform, merge operator, compaction filter and factory, table
filter), the same C# callback ran on native 11.12 and on the port over seeded workloads (puts, merges, deletes, range
deletions, snapshots, flushes, compactions, reopen, with the engines swapping directories at reopen), comparing every
read and the recorded table properties; and each hook was made to throw. Tests:
`tests/RocksDb.Managed.Tests/Validation/Audit10*`, `tests/RocksDb.Managed.CompatTests/Audit10/` (`AUDIT10_SEED` replays).

Rule for throwing user code (upstream: undefined behaviour): a foreground call (Get, MultiGet, iterator moves, read
delegates) surfaces the exception to its caller and releases what it pinned; a background job (flush, compaction, a
memtable insert) fails like an I/O error of that job (classified as upstream's DefaultErrorSeverityMap; fatal with
paranoid_checks), leaves no orphan file and keeps the data intact for a reopen; nothing hangs. Each hook's XML docs
now say so.

### Fixed

- A user comparator override of `FindShortestSeparator` / `FindShortSuccessor` that writes nothing produced an empty
  separator; upstream's contract (`comparator.h`: "an implementation of this method that does nothing is correct") keeps
  the key. With a reverse-order comparator the empty key became an index entry: the first lookup after a flush returned
  nothing, and the native differential hung. Now an empty result keeps the key (`InternalKeyComparator.ShortenInternalKey`,
  one length check). Native comparators created through the C API do nothing there; the differential now matches.
- A flush with an inconsistent comparator failed with InvalidArgument (fatal); upstream's `OutputValidator` gives
  Corruption "Compaction sees out-of-order keys." (unrecoverable). Same message and code as native now.
- `ReadOptions::table_filter` was not ported: `ReadOptions.TableFilter` (iterators only, range tombstones of skipped
  tables kept, InvalidArgument with `min_tombstones_for_range_conversion > 0`), matching native.
- A throwing `SstPartitioner.CanDoTrivialMove` / `CreatePartitioner` escaped inside a flush's MANIFEST commit
  (`EnoughRoomForCompaction` under the mutex): with paranoid_checks off `Flush()` never returned, with it on a committed
  flush was reported as a fatal error. The failure is now recorded and fails only the compaction that asked.
- A throwing `FileChecksumGenFactory` left an orphan table file; a throwing `CompactionService.OnInstallation` left the
  worker's outputs in the DB directory. Both now delete what they created.
- Compaction filter factories could not tell a flush from a WAL-recovery flush: new
  `ShouldFilterTableFileCreation(TableFileCreationReason)` (default delegates to the bool overload) and
  `CompactionFilterContext.Reason` / `InputStartLevel`, as `BuildTable` / `Compaction::CreateCompactionFilter`.

### Upstream behaviour found

- Native 11.12 crashes (SIGSEGV) when a DB with merge operands in table files is opened without a merge operator and a
  read merges an operand with an older value or runs backwards: Get / MultiGet of a key whose operand is above an older
  base value (`GetContext::SaveValue` only asserts the operator), Prev / SeekForPrev (`DBIter::FindValueForCurrentKey`
  only asserts it). Forward iteration and keys with operands only return InvalidArgument. The port returns InvalidArgument
  in every case. Upstream issue draft 15. (Operands only in the WAL cannot crash: replay stops at the first Merge record,
  which upstream reports as a corrupted record, so under PointInTime recovery later writes are dropped.)
- With prefix_same_as_start and a seek target outside the extractor's domain upstream falls back to a legacy prefix seek
  (undefined behaviour; native returned an older version at a snapshot); the port returns the total-order result.

### Open

- `input_table_properties`, `ShouldMerge`, `max_successive_merges`, the subcompaction / file I/O listener callbacks and the
  custom filter reader under the built-in name: **implemented in audit #11**. No native EventListener differential beyond
  flush / compaction / subcompaction (the C API exposes no other callbacks).
- The output of a failed background compaction may stay on disk until the next open (not live; unconfirmed).

### Verified

- Prefix extractors: built-ins line by line with `util/slice.cc`; a custom variable-length extractor with out-of-domain
  and empty keys against native through memtable prefix bloom, SST and partitioned filters, optimize_filters_for_hits,
  prefix_same_as_start, auto_prefix_mode, total-order seeks, snapshots, range deletions, cross-engine reopen; an extractor
  changed between opens and through SetOptions (filters of other extractors skipped, reads correct).
- Comparators against native (separator shortening with 256-byte blocks, range tombstones, compaction, cross-engine
  reopen, recorded name); filter policies recorded by name, a changed policy read without its filter.
- Merge operators against native: partial-merge groupings in flush and compaction, failing merges (reads Corruption,
  flush / compaction unrecoverable, WAL replay Corruption), a missing or renamed operator on reopen. Compaction filters
  and factories against native (Remove, ChangeValue, empty value, snapshots, merges, range tombstones, factory context);
  kPurge, kRemoveAndSkipUntil, operand removal, one filter per subcompaction.
- Table properties collectors end to end (contexts for flush / compaction / SstFileWriter, entry types, user properties
  across reopen, NeedCompact marking); file checksum functions changing between opens; a throwing WAL filter fails the
  open without changing the DB; throwing listeners are contained.

## Audit #11: unported features, row cache with ShouldMerge, GetUpdatesSince, readahead (2026-11-17)

Features ported (each against the cited C++, with native differentials where the C API reaches):

- `MergeOperator.ShouldMerge` (merge_operator.h; called from `HandleTypeMerge` in the memtable and `GetContext::SaveValue`
  only): point lookups (Get, MultiGet, GetEntity, KeyMayExist, row-cache replay, the DB part of transaction and WBWI
  reads) stop and merge without a base once it returns true; operands newest first; iterators, flush, compaction and
  GetMergeOperands ignore it. Default costs nothing (override detected once). Port of `LimitMergeOperands`. No C API hook.
- `max_successive_merges` / `strict_max_successive_merges` (were accepted and ignored): `MemTableInserter::MergeCF` folds
  a key's operands into a Put at the write's sequence once the memtable holds the limit (block-cache-only read unless
  strict; not during WAL replay or concurrent inserts). Native differential (400-step seeded workloads, limits 1-3,
  strict on/off, directories swapped at reopen): equal reads and equal merge-operator call counts after every step.
- `CompactionFilterContext.InputTableProperties` (compaction_filter.h; `Compaction::GetInputTableProperties`): from the
  compaction's already-open table readers, once per compaction; empty for flushes and on error.
- A custom filter policy under the built-in compatibility name now gets its own reader (`parsed_full_filter_block.cc`
  calls `GetFilterBitsReader`); built-in policies return the same reader as before. No combination is rejected:
  delegating wrappers (upstream's `LevelAndStyleCustomFilterPolicy`) work both ways with native-written filters.
- Listener callbacks: `OnSubcompactionBegin/Completed` (`SubcompactionJobInfo`, input-side stats as native),
  `OnCompactionPreCommit`, `OnTableFileCreationStarted`, `OnManualFlushScheduled`, blob file creation / deletion,
  the deprecated `OnErrorRecoveryCompleted`, and file I/O (`ShouldBeNotifiedOnFileIO`, `OnFile*Finish`, `OnIOError`) on
  upstream's sites (table, blob, WAL, MANIFEST). Zero cost without a file-I/O listener (Put / Get within noise, no
  allocation); with one, Put about 18% and Get about 8% slower. Native (C API listener): identical flush / compaction /
  subcompaction sequences, reasons, ids and per-subcompaction input counts. Not ported: `OnBackgroundJobPressureChanged`
  (experimental), blob direct-write creation events, SstFileWriter / SstFileReader file I/O (no listener list).

Fixed:

- Row cache + ShouldMerge returned wrong data (also upstream, reproduced on native 11.12; draft 16): a lookup that
  ShouldMerge ended inside a file cached that file's entries so far as the whole entry; a later snapshot read replayed
  the truncated entry and merged an older, overwritten value ("old,b" instead of "base,a,b"; also MultiGet, GetEntity,
  GetMergeOperands). Such a lookup is no longer row-cached. Randomized row-cache-on vs off comparison (25 x 400 steps).
- GetUpdatesSince ends with TryAgain ("Create a new iterator to fetch the new tail.") when its WALs end below
  LastSequence, after following a rotation once, as native; caught-up ends with OK. **Deviation**: `Next()` after
  TryAgain retries (native's iterator is spent), because reopening rescans the WAL from its start; a new iterator works
  too. New `SkippedCorruptBytes` / `SkippedCorruptionReason` report what the reader dropped. `WalTailer` escalates to
  NotFound (the hosts resync) when the DB is ahead, the iterator cannot advance and data was dropped (once more after a
  reopen); unlogged writes (DisableWal, ingestion, manual_wal_flush) never trigger it. Native comparison of every run
  end; the replica resyncs past a damaged primary WAL record.
- Compaction input readahead and the implicit auto-readahead fallback use one synchronous buffer when the file system
  has no `Prefetch` (block_prefetcher.cc: `num_buffers = is_async_io_prefetch ? 2 : 1`), so compaction, output
  verification and sync scans never wait for a thread-pool read continuation. Same bytes and read counts; throughput
  neutral. Remaining opt-in wait, as upstream: a sync iterator with `ReadaheadSize > 0` and `AsyncIo`.

Open:

- WAL tailer edge cases (fixed 2026-11-17): a fresh tailer whose start is still in the manual_wal_flush buffer of an
  empty current WAL waits instead of a false NotFound (`RocksDatabase.CurrentWalBaseSequence`; native's listing also
  skips empty WALs, wal_manager.cc, and its GetUpdatesSince returns an OK, not-valid iterator); damage inside a recycled
  WAL (log_reader.cc ends a recycled log at a bad checksum with no report) and a record length past the written end
  (the tailing reader waits for more data) are detected by comparing where the reader stopped with the writer's flushed
  record end (`LogWriter.FlushedRecordEnd`, kept for alive WALs of this DB instance) and reported through
  `SkippedCorruptBytes`, so the tailer escalates to a resync. Native ends these runs with TryAgain (compared); the
  detection exists only in the port. Limits: WALs written by an earlier instance, or no longer alive, have no mark
  (only bytes the reader dropped count; the gap check catches the rest on the next logged write).
- Row cache: with `ShouldMerge` and a row cache, lookups that ShouldMerge ends inside a file read the table every time.

## Audit #12: mixed sync and async writers (2026-11-17)

Problem (audit #8 open item): group commit makes a writer wait for the writers ahead of it. A sync writer blocks its
thread, so when the work it waits for is a .NET thread-pool continuation of an async writer and every pool thread is a
blocked sync writer, the write path stalls until the pool injects threads, or deadlocks with a capped pool. No upstream
analogue: `WriteThread::AwaitState` waits for threads that each run their own write, there is no shared pool and no async
writer (write_thread.cc, db_impl_write.cc). The fix keeps upstream's protocol (JoinBatchGroup, EnterAsBatchGroupLeader,
ExitAsBatchGroupLeader, the pipelined and unordered stages, two_write_queues) and changes only which thread runs a step.

Inventory of waiting points that could depend on a pool thread (each now synchronous or on a write wake-up thread once
`WriteThread.SyncWriterJoined`):

1. An async leader's WAL I/O: main queue, WAL-only queue, pipelined and unordered WAL stages (synced writes, large
   batches, `OffloadAsyncSync`, a file system whose async I/O completes on the pool).
2. An async leader's stall waits: DelayWrite delays and stops (also LockWAL's stop), `WriteBufferManager` stalls.
3. Hand-off of leadership to an async writer: main queue, WAL-only queue, pipelined memtable leader.
4. Memtable inserts by async writers: parallel inserts (default and pipelined) and unordered inserts waited for by
   `WaitForPendingWrites`.
5. Waits of a leader on other writers: the memtable-writer drain, `WaitForPendingWrites`, `EnterNonMemUnbatched`.
6. Locks held across async I/O: the two-queue WAL write lock, the WAL I/O lock (FlushWAL, SyncWAL, memtable switch,
   UnlockWAL), the MANIFEST slot of `LogAndApply` (flushes and compactions that stalled writers wait for take it).
7. Async unbatched operations (FlushAsync, column family create/drop, ingestion, import, the WAL switch of
   SetDBOptions, ResumeAsync and auto-recovery, LockWalAsync, FlushWalAsync, SyncWalAsync) and the WBM flush
   coordinator (was `Task.Run`, a pool dependency for stalled sync writers even in all-sync DBs).
8. Already independent of the pool: the low-pri rate limiter (a sync requester refills it), SplitInsert workers.

Fixed:

- Async leaders lead synchronously in a DB that has had a sync writer (`DbImpl.LeadsSynchronously`); async writers
  woken to lead run on `BackgroundThreadPool.WriteWakeup` and return to the pool after releasing the leadership; groups
  with async writers are inserted serially by the leader (unordered: the leader inserts its async followers' batches);
  leaders likely to stall and async unbatched operations move to a wake-up thread first. The writer's wait is a
  hand-written `IValueTaskSource` (the `ManualResetValueTaskSourceCore` protocol, but completion chooses the thread,
  also when the waiter registers after completion). The sync DelayWrite sleep observes the cancellation token, so an
  async writer cancelled while stalled behaves as before. Rejected designs: synchronous leading alone (hand-off still on
  the pool); the exiting leader running the next async writer's group (no safe point inside the pipelined exit,
  recursion on chains of hand-offs); a waiting sync writer leading for the async one (cannot join every group, changes
  the group size cap, cancellation and statistics); blocking async writers (starves async apps); a per-DB option (a
  usage rule again).
- Tests (`Audit12SyncAsyncWriteTests`, 41 cases, every pool worker blocked, a file system completing async I/O on the
  pool, per-test deadlines with write-queue dumps): every write mode (default, pipelined, unordered, two_write_queues,
  concurrent memtable writes, SplitInsert), synced writes, large batches, memtable and WAL switches, delayed and stopped
  writes, both WBM flush policies, manual_wal_flush with async control operations, WAL-only queue transactions, a capped
  pool, cancellation of a stalled async leader, callers never resuming on wake-up threads. Against the pre-fix sources
  34 of the 41 cases and the audit #8 repro hang until their deadline; the rest pin semantics.
- Semantics: a seeded mixed program (more writers than pool threads, stalls, flushes) ends with the contents and last
  sequence of the same program run all-sync; a sequential mixed program gives the same per-operation sequence numbers
  and WAL records as all-sync. Native check: native has no async writers, so the comparison is with the managed all-sync
  path, which earlier audits compared with native (group commit, sequence numbers, WAL records).
- Performance (release, 4 alternating runs per side, ops/s): 1 sync Put 720k-810k before / 715k-813k after; 1 PutAsync
  623k-738k / 655k-712k; 8 sync 434k-508k / 439k-474k; 8 async 545k-595k / 542k-561k (noise); 4 sync + 4 async
  470k-543k / 460k-498k (about -5 to -8%: serial inserts and one extra hop per woken leader). Allocations 0.06-0.09 B/op
  in every row, before and after.

Residuals (documented in architecture.md, README, `RocksDatabase` remarks):

- The mode is entered at the first sync writer: async I/O, stall waits or pool wake-ups started before it still finish
  on the pool. A capped pool that fills with sync writers inside that window can deadlock (once per DB); the default
  pool only slows down. One sync write after open avoids it (the audit #8 repro does one).
- In mixed mode an async writer that leads a group may block its caller for the group's synchronous WAL write (fsync
  with `Sync = true`), and async `LogAndApply` callers for the MANIFEST slot.
- A stall that begins between the leader's "likely to stall" check and `PreprocessWrite` blocks the async caller's thread
  for that stall.
- Close (`DisposeAsync`) is unchanged: sync writes racing it wait for the pool, then fail with ObjectDisposed.
- `UnlockWAL` (sync only) waits for an async FlushWAL's I/O in a DB that never had a sync writer (pre-existing, no
  writers involved).

## Audit #13: multi-threading (2026-11-23)

Scope: locks, signals, semaphores, wait/notify ports and lock-free structures of the whole port, read side by side with
the C++ they port: the write path (write_thread.cc, db_impl_write.cc, write_controller.cc, write_buffer_manager.cc), DB
state and background work (db_impl*.cc, version_set.cc, column_family.cc, error_handler.cc, table_cache.cc,
threadpool_imp.cc), memtable and caches (inlineskiplist.h, concurrent_arena.cc, lru_cache.cc, clock_cache.cc,
utilities/persistent_cache), transactions (lock/point, lock/range, pessimistic_transaction*.cc, write_prepared_txn_db.cc,
write_unprepared_txn*.cc, optimistic_transaction*.cc), env / table / blob / backup, and the replication layer (no C++
original). A tree-wide sweep covered every `SemaphoreSlim`, `Monitor.Wait/Pulse`, `TaskCompletionSource`, blocking
`.Wait()` / `GetResult()`, thread-static and lazy-init site of the core library.

Found correct (no change): the writer state machine and pooled `IValueTaskSource` writers, group / parallel / pipelined
/ two-queue protocols and their lock order, `_bgSignal` (bg_cv_) waits, SuperVersion / Version / MemTable reference
counts, `LogAndApply`, pending outputs, flush commit ordering, `BackgroundThreadPool` accounting, `TableCacheStore`,
InlineSkipList publication order and barriers, ConcurrentArena, LRU cache, the fixed HyperClock table's meta word
protocol, block / handle reference counts, the range tombstone cache, point and range lock wake-ups and deadlock
detection, the WritePrepared commit cache / snapshot cache / prepared heap protocols (line for line with upstream),
OCC bucket ordering, GenericRateLimiter, AsyncBroadcastSignal, parallel compression, BlobSource. No blocking call inside
a `lock`, no lock held across an await by manual Enter/Exit, every semaphore Wait paired with a Release in finally.

### Fixed (regression tests in `Validation/Audit13ThreadingTests.cs` unless noted)

| # | Finding | C++ reference | Effect before the fix |
|---|---|---|---|
| 1 | `unordered_write`: a writer that counted `pending_memtable_writes_` down to 0 and was preempted before signalling completed a waiter that had registered for a later group's inserts (`SignalPendingWritesDrained` did not re-check the count) | db_impl.h WaitForPendingWrites: `switch_cv_.wait(guard, [&]{ return pending_memtable_writes_.load() == 0; })` | a memtable switch, flush, close or column family change ran with an insert in flight: the entry could land in the new memtable with its WAL record in the old WAL (lost after a crash once that WAL is released) |
| 2 | Prepare removed an expirable transaction from the expirable map; the lock entries keep their expiration, and "not in the map" reads as "gone" | pessimistic_transaction.cc Prepare only zeroes `expiration_time_`; `TryStealingLocks` fails on PREPARED | another transaction took the keys of a prepared transaction after its expiration; both committed |
| 3 | Point reads racing close: a `Get` past the disposed check reads through table readers that only its version pins; close disposed them (index / filter blocks back to the pools) | closing under a read is undefined upstream; the port promises the value or ObjectDisposedException | `ArgumentOutOfRangeException` (reproduced), possibly a wrong result. Readers are now closed with the last referenced super version |
| 4 | WriteUnprepared, unbacked read with a callback read at the published sequence | db_impl.cc GetImpl: `snapshot = callback->max_visible_seq()` after Refresh | with `two_write_queues` a transaction did not read its own flushed (unprepared) batches |
| 5 | `WaitForSequenceAsync` (WAL tailers) not signalled where LastSequence is raised outside a write group (`SyncLastSequenceWithAllocated`, `WriteRecoverableState`, resume after a WAL error) | none (managed addition) | a tailer slept until the next main-queue write |
| 6 | `PrimaryWriteGate.HoldAsync`: a second holder replaced the drain signal the first waited on (test in `BuildingBlockTests`) | none | `PairNodeHost.DisposeAsync` racing a handoff never returned |
| 7 | A processor's super version slot shared by two readers could be left holding an obsolete super version (was a recorded deviation) | column_family.cc: slots are per thread | memtables and files pinned until the next read on that slot; after close, never released |
| 8 | Two-queue commit / rollback: the caller's cancellation token reached the second (commit-only) write (the test pins the behaviour; the stalled case is not reproduced) | no cancellation upstream | a cancellation during a stall left the first write prepared forever (visible only after a reopen) |
| 9 | `DisableManualCompaction` cancelled the token source under the DB mutex (tokens are handed to a `CompactionService`); `SstFileManager.ClearErrorAsync` checked and cleared in two critical sections; `BlockCacheTier` caught `IOException` where the file systems throw `RocksDbException` (no new test) | atomic flags only; sst_file_manager_impl.cc ClearError; block_cache_tier.cc returns Status | user callbacks under the mutex; a just-recorded error lost; an I/O error on a cache file failed a user read or ended a cache thread |

### Follow-up fixes (second pass; each with a test that fails without the fix unless noted)

| Area | Finding | Fix |
|---|---|---|
| Close | Close did not wait for a foreground purge (iterator release, ingestion, column family drop, recovery); upstream CloseHelper waits on `pending_purge_obsolete_files_` | `PurgeObsoleteFiles` counts itself under the mutex; the close waits for the count and purges alone once it has begun (`CloseWaitsForAForegroundPurge`) |
| Close | Close joined only the automatic recovery task; a manual `Resume` or the SstFileManager's recovery went on after the close (upstream waits on `IsRecoveryInProgress`) | `ResumeImpl` calls are counted; the close refuses new ones and waits for those in flight before it takes the write queue, except when called from inside that recovery (a listener) (`CloseWaitsForARunningManualRecovery`) |
| Exception safety | Flush, atomic flush and compaction skipped their job accounting when the cleanup threw anything but IOException / RocksDbException; the bottom-priority repick and `FlushCommitInProgress` likewise | accounting in an inner finally; the flag and counters are released on any exception (`UnexpectedExceptionInFlushCleanupDoesNotHangTheClose`; the compaction, repick and commit-flag sites have no test) |
| Exception safety | A failed thread start in `SwitchTo` (write wake-up while leading) or for a manual compaction left the leader / the job registered forever | the continuation falls back to the .NET thread pool; the manual compaction runs from the calling flow (no test: needs thread exhaustion) |
| HyperClock (automatic table) | A callback run under the mutator gate (eviction handler, a value's Dispose) that re-entered the shard deadlocked with a concurrent grow | the thread is marked while it runs such code; its re-entry does not wait for the grow, does not start one, and trusts its lookup miss (`EvictionHandlerReenteringTheShardDoesNotDeadlockWithAGrow`) |
| HyperClock | A throwing eviction handler or Dispose left the slot under construction and its charge / occupancy accounted | the slot is always emptied and accounted (`ThrowingEvictionHandlerDoesNotLeakTheSlotOrItsCharge`) |
| BlockCacheTier | `Close` racing inserts (disposed queue, cleared current file) and lookups (reader field re-read after `CloseFile`) threw into table reads | queue lock around add / quit / dispose, closed check in the insert, reader captured under the file lock (`BlockCacheTierCloseRacingInsertsAndLookupsOnlyMisses`) |
| Replication, pair | A restarted primary admitted client writes before `StartAsync` had settled its role | `PairNodeHost.WriteAsync` waits for the start within the caller's hold timeout, else answers NotPrimary |
| Replication, cluster | No leader write gate: a write admitted before a step-down was applied interleaved with follower ingest | client writes pass a gate that closes when leadership is lost and is drained before the follower reads its log end; chunks are applied under an ingest lock that a new leader waits for before its first entry |
| Replication, smaller | failed / cancelled `ForcePromoteAsync` left no follower stream; election timer not re-armed when a campaign start threw; `ProgressReporter` faulted on a non-OperationCanceled cancellation; a cancelled follower loop could trigger a resync; a promotion could reopen the write gate after dispose; heartbeat answers after dispose | reattach in finally; timer reset and term persisted before the role; loop swallows exceptions once cancelled; cancellation checked before the resync; `PrimaryWriteGate.Seal`; disposed check under the gate (tests in `Audit13ReplicationThreadingTests`; the last three by reading only or a gate-level test) |

Behaviour changes: a pair-host write arriving during startup waits or gets NotPrimary (it was applied before); a deposed
cluster leader with a write in flight always rebuilds from a snapshot; a cluster follower's chunk ingest is not
cancellable once started. New public members: `PrimaryWriteGate.Seal`, `PrimaryWriteGate.DrainAsync`,
`RaftClusterNode.QuiesceLogBeforeLeadingAsync`.

### Third pass: the remaining open items

| Area | Finding | Fix | Test |
|---|---|---|---|
| Thread pool | Synchronous `Dispose` waited for the automatic recovery, a thread-pool task that needed pool threads to observe the shutdown | the recovery runs on a dedicated thread with synchronous waits (upstream: recovery_thread_) | `Audit13ThreadPoolTests.DisposeDuringAutoRecoveryDoesNotNeedThePool` |
| Thread pool | Synchronous backup / verify / restore with `MaxBackgroundOperations > 1` blocked on thread-pool workers | the caller is one worker, the others are dedicated threads | `SynchronousParallelBackupDoesNotNeedThePool` |
| Thread pool | OCC parallel validation: an asynchronous committer got its bucket or finished its write through a pool continuation while synchronous committers blocked on the bucket | once the DB has had a synchronous committer, asynchronous commits take buckets and write synchronously (the audit #12 rule) | `OptimisticParallelValidationMixedCommitsDoNotNeedThePool` |
| HyperClock (automatic table) | A slow eviction handler under the mutator gate stalled every insert, erase and lookup miss of the shard during a grow | the evicted value is moved out of the slot and the handler runs after the thread left the gate | `HyperClockCacheTests.SlowEvictionHandlerDoesNotStallTheShard` |
| Env | `FileSyncWorkers` started a worker only when none was idle, so two requests could queue behind one idle worker | a worker is started when queued requests outnumber idle workers | none |
| SstFileManager | The trash worker and the recovery chain ended for good on an unexpected exception type; a delete after Dispose queued trash nobody empties | any exception is the operation's status; deletes after Dispose are immediate | none |
| Write buffer manager | A wake-up meant for an earlier stall round could end the next one | the stall conditions are re-checked after a wake-up | none |
| Lock managers | Timed lock waits spun for the last sub-millisecond (the waits truncate to whole milliseconds) | the wait is at least 1 ms | none |
| Replication | Resync flag stuck on an unexpected exception; linked CancellationTokenSources leaked per attach and per leadership; a cluster with no peers never advanced its commit index | flag released / rebuild continued on any exception; the sources are no longer linked (dispose cancels the current one); a leader without peers commits from its own log | `Audit13ReplicationThreadingTests` (resync on the cluster host, single-node commit); the rest by reading |

Behaviour changes: with parallel validation, an asynchronous optimistic commit blocks its caller for the commit once the
DB has had a synchronous committer; the automatic HyperClock table allocates one small object per eviction when an
eviction handler (a secondary cache) is installed, and the handler sees the entry after its slot was emptied; a
single-node cluster commits its writes.

### Still open

- First-synchronous-committer window (OCC parallel validation), as for the write path in audit #12: an asynchronous
  commit already waiting or writing when the first synchronous committer arrives still finishes on the pool.
- The four fixes without a test above were made from reading only.

## Audit #14: second review pass (2026-11-24)

Scope: what audit #13 left unread, each slice read against the C++ it ports: memtable switch and WAL lifecycle
(db_impl_write.cc, FlushWAL / SyncWAL / LockWAL, wal_manager.cc, transaction_log_impl.cc), flush / compaction /
ingestion / checkpoint / column family / SetOptions job bodies (flush_job.cc, memtable_list.cc, compaction_job.cc,
db_impl_compaction_flush.cc, external_sst_file_ingestion_job.cc, checkpoint_impl.cc), the read path's object lifetimes
(iterators, MultiGet, pooled and per-thread state, row cache, secondary instance), open / recovery / file layer / error
handler / SstFileManager / logging / backup, the transaction internals not read before (transaction_base.cc,
pessimistic_transaction.cc, write_prepared_txn*.cc, write_unprepared_txn*.cc, write_batch_with_index), and the
replication stream internals and gRPC services (no C++ original). This pass also recorded single-threaded divergences.

Found matching upstream (no change), among others: serial versus concurrent memtable inserts (never overlap), WAL
writer ownership and lock order, FlushWAL / SyncWAL coverage, recycling, DelayWrite wake-ups, WAL tailing; flush pick /
rollback / commit ordering, atomic flush install, subcompaction boundaries and aggregation, the CompactRange driver,
ReFitLevel, CompactFiles, ingestion sequence and level assignment; iterator handle / core pooling and disposal, table
iterator block release, GetContext copies, MultiGet pooling; the error severity maps and the auto-resume loop, WAL
replay by recovery mode, LocalWritableFile, the rate limiter, backup engine locking; save points, GetForUpdate
validation, the 2PC state machine, WritePrepared / WriteUnprepared prepare / commit / rollback, WriteBatchWithIndex and
BaseDeltaIterator; the WAL stream assembler, snapshot receiver, Raft persistent state, shared-secret TLS.

### Fixed (tests in `Validation/Audit14ReviewTests.cs` unless noted; each fails without the fix)

| # | Finding | C++ reference | Effect before the fix |
|---|---|---|---|
| 1 | Concurrent SetOptions / SetDBOptions built their candidate from a clone taken before the options lock and applied every option that differed from the live value (`Audit13ThreadingTests.ConcurrentSetOptionsCallsDoNotRevertEachOther`) | db_impl.cc SetOptions / SetDBOptions apply the caller's map under options_mutex_ | a call for option x wrote the old value of y back over a concurrent call's change (in memory and in the OPTIONS file) |
| 2 | A rolled-back expirable transaction left the expirable map (`Clear` removed it; a regression of audit #13 fix 2) | pessimistic_transaction.cc: only the destructor and Reinitialize remove it | its locks could be taken as "owner gone" while it was committing, and it never learned they were stolen |
| 3 | Merge resolution used one per-thread operand buffer without taking it out of its slot | the MergeContext is a stack object | a merge operator that read the DB (a nested merge on the thread) got its operands overwritten: wrong merge result |
| 4 | Memtable values reported as pinned with `inplace_update_support` | memtable.cc `value_pinned_(!inplace_update_support)` | a reverse iterator showed a mix of old and new bytes after an in-place update |
| 5 | Transaction MultiGet on WritePrepared / WriteUnprepared read each key at its own sequence | MultiGetWithCallback: one super version, one sequence, callback refreshed once | a commit between two keys showed in the later key only. Now one snapshot per call |
| 6 | A compaction re-read the live `paranoid_file_checks` / `verify_output_flags` at its end | CompactionJob captures them at construction | enabling them during a compaction compared outputs written without a hash against a computed one: Corruption, DB stopped |
| 7 | A new column family was visible before its memtable and super version were installed | CreateColumnFamilyImpl holds the mutex across both | NullReferenceException in a concurrent read, GetLiveFilesMetadata or the stats dump |
| 8 | OnBackgroundError not raised for errors classified kNoError (e.g. flush error with paranoid_checks off) | error_handler.cc notifies for every non-OK status | listeners that count or alert on background errors saw nothing |

Fixed from reading, without a test: no flush is scheduled before the open succeeded (`opened_successfully_`) and a
failed open waits for background work before it releases LOCK; SstFileManager compaction reservations are released
when a compaction is forwarded to the bottom pool for a repick, the repick checks for room, and a close gives back what
is left; a failed LOG roll no longer leaves the logger without a file and its queue growing; `LocalSequentialFile`
empties its buffer before a refill (a failed or canceled read handed out the previous buffer again); a checkpoint waits
for purges in flight before it lists the WALs (GetSortedWalFilesImpl); old OPTIONS files are not deleted while file
deletions are disabled; the remote-compaction manifest floor is read under the mutex; SetDBOptions cannot start the
stats-dump timer after close.

### Follow-up fixes (the items first left open)

| Area | Finding | Fix | Test (fails without the fix unless noted) |
|---|---|---|---|
| WAL | LockWAL did not stop memtable / WAL switches (upstream: WaitForPendingWrites waits for LockWAL to clear) | every switch waits for the unlock; manual flush returns TryAgain (`Wait = false`, writes stopped) or Aborted "Likely deadlock" (synchronous flush from the thread holding a synchronous LockWal); LockWAL itself, FlushWAL / SyncWAL, column family creation and import pass | `Audit14WalTests.WriteDoesNotSwitchTheWalWhileItIsLocked`, `ManualFlushRespectsTheWalLock` |
| WAL | UnlockWAL returned before stalled leaders ended their stall | begun / ended stall counters in WriteThread; UnlockWal waits on both queues | `NoSlowdownWriteSucceedsRightAfterUnlockWal` |
| WAL | SwitchWAL skipped empty column families; a closed, unsynced WAL was released while file deletions were disabled | empty column families are switched too; the release waits for deletions to be enabled | `SwitchWalReleasesAWalHeldOnlyByAnEmptyColumnFamily`, `ClosedWalStaysOpenForCheckpointsWhileFileDeletionsAreDisabled` |
| Options | SetOptions edited the options object running jobs read | the pickers (and so every Compaction) hold `OptionsSnapshot`, replaced by SetOptions; a flush reads `paranoid_file_checks` once | `Audit14ReviewTests.CompactionsKeepTheOptionsSnapshotTheyWerePickedWith` |
| Flush | A drop racing an atomic flush failed the whole group | the dropped column family's edits are left out of the group (ProcessManifestWrites) | `AtomicFlushRacingADropStillInstallsTheOtherColumnFamilies` |
| Compaction | Manual compactions skipped the SstFileManager room check; the space limit was checked after the install | CompactionTooLarge for a manual compaction without room; outputs are reported to the manager as they finish and the limit fails the job before the install | `ManualCompactionChecksTheSstFileManagerForRoom`; the per-output limit has no test |
| Misc (no test) | statistics pointer of a shared SstFileManager set by a failed open; per-thread native zstd contexts never freed; ready secondary-cache lookups dropped when a wait is abandoned; truncated row cache entry under a range tombstone; ingestion / import super version installed a critical section late | set after the open has the DB; freed by a finalizable per-thread owner; completed before the exception leaves; not cached; installed in the LogAndApply callback | none |
| Replication | A chunk whose WAL write failed on a replica was skipped after the engine's recovery | replicas veto automatic recovery (`ReplicaRecoveryVeto`); a failed apply records the last applied sequence (memory and `REPLICA_APPLY_FAILED`), and a replica whose log no longer ends there is rebuilt | `Audit14ReplicationTests` (cluster, pair, plain with restart, veto) |
| Replication | Plain replication had no lineage check | `ReplicationLineage`: an incarnation per `ReplicationPrimary` open, stamped on the stream, shipped with snapshots, checked at attach (`CheckReplicaLog`; old peers fall back to sequence numbers) | yes |
| Replication | stale replica lag pinned the commit delay; leftover checkpoint directories; a failing apply retried forever; restore without CURRENT accepted; deletion pin ended with the snapshot stream; abandoned gRPC stream writes; unbounded fragmented uploads; lenient term-map parsing; throwing Log delegate; term map after a snapshot from a separate RPC | lag ages out (`ReplicaLagStaleAfter`), `ForgetReplica`; cleaned at start; second failure at a position rebuilds; refused; `SnapshotAttachTimeout`; call aborted and write awaited; `MaxUploadDuration`; strict; swallowed; shipped in the snapshot plan and persisted before CURRENT | partly (see the fork's tests); the attach pin and the aborted gRPC write have none |

Behaviour changes: under LockWAL, `Flush`, ingestion, column family drop, `CompactRange` with a flush and
`GetLiveFiles` with a flush block until the unlock (or fail as above); an operation waiting for the unlock holds the
write queue, as upstream. `UnlockWal` can block briefly until stalled writers have run. SwitchWAL flushes an empty
memtable of an idle column family. A manual compaction can fail with CompactionTooLarge. A replica or follower with a
background error is rebuilt from a snapshot instead of recovering in place (the veto applies to every background error
while the node is a replica). `ReplicationPrimary` writes `<db>/replication/lineage` and removes `checkpoint-*` under
its checkpoint root when constructed. New replication API and one new RPC (`IReplicationService.CheckReplicaLog`);
see `src/RocksDb.Managed.Replication/README.md`.

### Second follow-up (2026-11-25; no deployments yet, so no backward compatibility was kept)

| Area | Change | Test |
|---|---|---|
| WAL | A lock taken with `LockWalAsync` marks the asynchronous flow that took it (and flows it starts while holding it); a waiting flush from that flow fails with Aborted "Likely deadlock" like a flush from the thread of a synchronous lock | `Audit14ReviewTests.FlushFromTheFlowHoldingAnAsyncWalLockFailsInsteadOfWaitingForever` |
| Transactions | WritePrepared / WriteUnprepared rollback reads at the max snapshot (GetMaxSnapshot); a commit without prepare that fails its commit timestamp check clears the transaction and leaves it in AwaitingCommit (as upstream); a WriteUnprepared rollback from Started forgets the WAL of its unprepared batches (deviation: upstream keeps log_number_ and can release the old WAL twice) | `WriteUnpreparedRollbackForgetsTheWalOfItsUnpreparedBatches`, `TransactionTimestampTests.CommitRequiresCommitTimestamp` (updated); the max-snapshot read has none |
| Replication | Lineage is mandatory: a replica with data and no lineage must resync; the sequence-only attach, the "Unimplemented" fallback and the separate term-map fetch after a snapshot are removed; a snapshot without the log description is refused before anything is deleted | `Audit15ReplicationDataPathTests` |
| Replication | No dependence on the failure marker: `Resume()` is refused on a replica / follower database (new engine hook `EventListener.OnManualRecoveryRequested`); a failed marker write stops following and is reported as `FollowerFault` | yes |
| Replication | Resync by restore-then-swap: the snapshot is restored next to the database (`<db>.resync-new`), swapped in once CURRENT is in place, and the old copy deleted afterwards, so the node keeps a promotable copy while the source may still die. `ResyncRestoreMode` = Auto (default) / AlwaysSwap / AlwaysDeleteFirst; Auto swaps only when `IFileSystem.GetFreeSpace` reports the announced transfer size plus `ResyncFreeSpaceMarginBytes` (64 MiB), and deletes first when there is less room, the free space is unknown or the source announced no size. An interrupted swap is completed or discarded at host start | mode x free-space matrix, crash points, pair and cluster resync |
| Replication | Per-node identities: a certificate states an identity (Node / Operator / Client + name) bound to its key by an HMAC from the shared secret and verified in the TLS handshake; node-to-node calls are accepted only from configured peers and only under the caller's own name; operators may hand off; clients may read status and write. An optional second secret makes its holders clients only. Running without authentication is an explicit opt-in (`GrpcSecurity.InsecureNoAuthentication`) | `Audit15NodeIdentityTests` |

### Still open

- Identities: with a single shared secret any holder can mint any identity (protection against misconfiguration, not
  against a lying holder; the client secret narrows that); no separate operator secret, no secret rotation; a client
  holding only the client secret cannot verify that a server holds the nodes' secret.
- Restore-then-swap: the cluster soak runs with `AlwaysDeleteFirst` because its fault-injecting file system tracks files
  by name and cannot follow a replaced directory (swap is covered by unit tests on a memory file system and on disk);
  a `WalDir` outside the database directory is not handled by the swap; free space is checked once, at the plan; plain
  `ReplicaFollower.SyncInitialStateAsync` still deletes first.
- `FollowerFault` is not in the gRPC status DTOs (in-process only); the unused `GetRaftTermsAsync` / `GetEpochsAsync`
  RPCs remain (the soak tool uses the former).
- A WriteUnprepared rollback from Started that fails keeps its locks (upstream releases them): kept, the safer choice.

Test note: `Audit8AsyncWritePathTests.FailedInsertOfMixedGroupFailsEveryWriterOnce (Pipelined, "async,async,sync", 2)`
was timing sensitive (in pipelined mode the held writer's memtable group may or may not include the writers behind
it; the insert failure is the status of that whole group): it failed in 2 of 25 runs. The test now accepts both
groupings (40 of 40 runs pass).

## Audit #15: the database as Mosaik drives it, after audits #7-#14 (2026-11-25)

Scope: every database call of Mosaik's `ROCKSDB_MANAGED` build (`Mosaik/Graph/src/Graph/Storage/`, the
`RocksDbManagedCompat` shim, `Mosaik/Server/src/TemporaryMemoryCapture.cs`; replication excluded) traced again through
the engine as audits #7-#14 left it. Mosaik's database code has not changed since audit #6; the engine has (141 files,
+7265 lines since merge e749664). Four slices: the error contract Mosaik's handlers depend on, Mosaik's concurrent mix
run at once, memory / resources / scheduling at Mosaik's sizes, and every Mosaik entry point through the changed code.
The earlier Mosaik passes (2026-11-09, `tests/RocksDb.Managed.CompatTests/Api/Mosaik*CompatTests.cs`, and audit #6)
still pass at HEAD (55 of 55).

Test infrastructure: `tests/Shared/MosaikProfile.cs` (linked into the unit and compat tests) and
`tests/RocksDb.Managed.CompatTests/Infrastructure/NativeMosaikProfile.cs` reproduce Mosaik's options on each engine,
call for call (`DBOptionsExt`, `RocksDbBase` table and family options, `RocksDbStorage`'s family map, the change
tracker with its ulong comparator), in both resource branches; machine-derived values (processor count, cache and
write buffer sizes) are parameters. `Audit15MosaikProfileCompatTests` cross-opens them. Tests:
`Validation/Audit15Mosaik{Errors,Flows,Resources,Soak}Tests.cs` and `CompatTests/Audit15/`.

No wrong read result was found.

### Fixed (each test fails without the fix unless noted)

| # | Finding | C++ reference | Effect on Mosaik before the fix | Test |
|---|---|---|---|---|
| 1 | No file was preallocated: the file layer could reserve blocks, but nothing set a block size for WALs, MANIFESTs or compaction outputs | db_impl_open.cc CreateWAL + db_impl_write.cc GetWalPreallocateBlockSize (write_buffer_size + 10%, capped by max_total_wal_size, db_write_buffer_size, the write buffer manager); version_set.cc / NewDB (manifest_preallocation_size); compaction.cc OutputFilePreallocationSize; io_posix.cc PrepareWrite / Close | on a full disk native keeps writing into the reserved WAL block (1 MiB low-resource, 64-70 MiB normal) and a flush can use the space the closed WAL gives back; managed failed Put and Flush with NoSpace at once, so SafeRocksDb's Put / Write entered their NoSpace retry loop where native went on | `Audit15MosaikErrorsCompatTests.WalPreallocationKeepsWritesGoingOnAFullDiskLikeNative`, `FlushOnAFullDiskUsesTheReleasedWalPreallocationLikeNative`; `Audit15MosaikErrorsTests.FilesArePreallocatedLikeUpstream`; `ClosingAPreallocatedFileReleasesTheUnusedBlocks` (passes without the fix on ext4, where ftruncate already frees the blocks) |
| 2 | ENOTDIR (a component of the path is a regular file) was PathNotFound: .NET raises DirectoryNotFoundException for both ENOENT and ENOTDIR | io_posix.cc IOError: only ENOENT is PathNotFound, ENOTDIR is a plain IOError ("Not a directory") | a journal folder replaced by a file made managed Mosaik `Environment.FailFast` (SafeRocksDb.TryRecoverException); native rethrows | `NotADirectoryIsAPlainIOErrorAndAMissingDirectoryIsPathNotFound`, `JournalFolderReplacedByAFileGetsTheSameMosaikReactionsAsNative` |
| 3 | Without 2PC, WALs were freed below the live minimum log number of the column families instead of the minimum the last flush commit recorded | db_impl_files.cc FindObsoleteFiles: job_context->log_number = MinLogNumberToKeep() = versions_->min_log_number_to_keep() | a WAL switch advances an idle family's log number in memory, so the oldest WAL was released before any commit recorded it and the next SwitchWAL round of all families started sooner. Low-resource (max_total_wal_size 1 MiB, 31 families), 100 MiB from one writer: 1277-1860 flush jobs against native's 121-204, MANIFEST 103,765 B against 14,197 B; after the fix 187-293 against 86-189, 17-28 KB against 10-14 KB (the rest is timing dependent, see "Still open") | `Audit15MosaikResourcesTests.WalsAreFreedOnlyBelowTheRecordedMinLogNumberToKeep` |
| 3b | Recovery never recorded min_log_number_to_keep without 2PC; harmless while WALs were freed below the live minimum, but after fix 3 the WALs replayed at open stayed alive until the next flush commit (found by the full suites after the slices were merged) | db_impl_open.cc RecoverLogFiles / MaybeFlushFinalMemtableOrRestoreActiveLogFiles: `if (flushed \|\| !data_seen)` the wal_deletion edit sets min_log_number_to_keep = max_wal_number + 1 (and DeleteWalsBefore with track_and_verify_wals_in_manifest) | a reopened Mosaik database kept the replayed WAL besides the new one (wal x2 against native's 1) until a family flushed | `WalTrackingTests.ClosedWalsAreTrackedAndObsoleteWalsDeleted`, `Audit9OpenCloseCompatTests.FilesLeftByOpenCloseSequencesMatchNative`, `OldInfoLogsAreTrimmedToKeepLogFileNumLikeNative`, `FailedOpenLeavesTheFilesNativeLeaves` (all fail with fix 3 alone) |
| 4 | SwitchWAL did not mark an oldest WAL that no column family needed (introduced by audit #14) | db_impl_write.cc SwitchWAL: `alive_wal_files_.begin()->getting_flushed = true` outside 2PC, whatever there is to switch | while a replica is registered (RocksDbBase.RegisterReplica disables file deletions) obsolete WALs stay alive, and every write over max_total_wal_size allocated a list and scanned the families again: with 200 obsolete WALs alive, 94-98 B and 1.63-1.76 us per Put before, 52 B and 1.43-1.49 us after | `Audit15MosaikFlowsCompatTests.SwitchWalWithFileDeletionsDisabledMarksTheOldestWalOnceLikeNative`; `Audit15MosaikFlowsTests.SwitchWalMarksAnObsoleteOldestWalOnce` (written after the fix) |
| 5 | `rocksdb.current-super-version-number` came from one counter for the DB, and DB open also counted the installs made while recovering | column_family.cc InstallSuperVersion: `++super_version_number_` per column family; DB::Open installs once per column family | after open Mosaik's 31 families reported 3..32 (native 1 each), and 2 or more after every reopen; RocksDbBase.UpdateStats sums the property | `Audit15MosaikFlowsCompatTests.WalLifecycleOfIdleFamiliesMatchesNative`, `Audit15MosaikFlowsTests.SuperVersionNumberIsPerColumnFamily` |
| 6 | In a Release build on .NET 11.0.0 every first insert into a HyperClock cache (the default block cache) failed with a NullReferenceException: the runtime's Tier0 expansion of an `Interlocked.Or` / `And` whose previous value is used gives the target address and the new value one register (`mov rcx, rax; or rcx, rdx; lock cmpxchg [rcx], rcx`). Debug IL, optimized code (tiered compilation off) and .NET 10 are not affected; the suites run Debug IL, so none of them saw it. Found by Mosaik's migration test, which opens an old database with default options | runtime bug (x64 JIT), not RocksDB | Mosaik runs on .NET 11.0.0: MigrateDatabases (default options) failed; its own families use the shared LRU cache | the three call sites that use the result (`ClockShard.TryInsert`, the erase path's `And`, `BlockReadAmpBitmap.GetAndSet`) use `Util.AtomicBits`, compare-exchange loops (what optimized code emits for them anyway); a discarded result stays a single `lock or` / `lock and` | `AtomicBitsTests.SourcesDoNotUseTheResultOfInterlockedOrOrAnd` (source scan: lists the three sites without the fix); the cache tests in Release on .NET 11: 63 of 92 failed and the run aborted before, 138 of 140 pass after (the 2 are thread-count tests that fail in Release on .NET 10 too) |
| 7 | A live write whose memtable insert found its key+seq already there (MemTable::Add's TryAgain) without seq_per_batch was acknowledged with the entry dropped; WAL recovery already failed the batch, a secondary's catch-up still skips an entry it applied before (follow-up, found while ruling the engine out of a stale read in Mosaik's graph soak, which was Mosaik's own `NodesConcurrentCollection.ContainsKey`) | write_batch.cc WriteBatchInternal::Iterate: a second TryAgain on the same entry is Corruption ("two consecutive TryAgain in WriteBatch handler"); db_impl_write.cc MemTableInsertStatusCheck: SetBGError(kMemTable) | none known: no way to produce one was found; had one happened, the entry would have been in the WAL and not in the memtable, reads returning the older value until a reopen | `ErrorHandlerTests.LiveInsertOfAnExistingKeySeqFailsWithCorruptionLikeUpstream` |

Behaviour changes: with `allow_fallocate` (the default) WALs, MANIFESTs and compaction outputs reserve space in
blocks (fallocate KEEP_SIZE, Linux only) and release what is left at close (ftruncate, then FALLOC_FL_PUNCH_HOLE
without upstream's fstat pre-check; the result is the same). Without 2PC a WAL is deleted once the flush commit that
releases it is recorded, not as soon as no column family needs it in memory, as upstream; an open records the new
minimum after replaying the WALs, so it deletes them as before. The preallocation tests on
a real full disk mount a size-limited tmpfs and need root; without it they report Inconclusive (the `/dev/full` trick
of OutOfSpaceTests does not work there: native's fdatasync on the device fails with EINVAL and replaces the NoSpace
error).

### Known deviations recorded by this audit

- An archived WAL deleted while a checkpoint or backup lists the WALs fails nothing in the port: a checkpoint lists
  the live WALs only and a vanished archived WAL is skipped. Native fails with "IO error: No such file or directory:
  while stat a file for size" (wal_manager.cc GetSortedWalsOfType retries only live WALs; db_filesnapshot.cc
  GetSortedWalFilesImpl lists the archive): 511-1192 failed native checkpoints beside 267-295 successful ones with
  about 200 archived files churned, none managed. Mosaik's `CleanOldWalArchive` deletes archived WALs this way
  (`Audit15MosaikSoakCompatTests.CheckpointsWhileArchivedWalsAreDeletedBehindTheEngine`,
  `Audit15MosaikResourcesTests.ArchivedWalsDeletedBehindTheEngineFailNothing`).
- A failed `sync_file_range` (bytes_per_sync / wal_bytes_per_sync) is ignored: range syncs are best effort. Upstream
  PosixWritableFile::RangeSync returns an IOError and fails the write. `strict_bytes_per_sync` is parsed and persisted
  but not applied (the range sync never waits for earlier writeback). Mosaik sets bytes_per_sync and wal_bytes_per_sync
  (1 MiB), not the strict mode.
- Message text: managed messages add .NET's text after the errno text ("...: No space left on device : '<path>'"), and
  Incomplete reads "Incomplete: " where native says "Result incomplete: ". Mosaik's managed build matches codes; the
  one substring it matches ("No space left", the flush thread) is present.
- Unchanged and recorded again because Mosaik meets them: `Dispose` reports the close error (`DB::Close`, audit #7)
  where rocksdb-sharp's Dispose (`rocksdb_close`, the destructor) drops it; on a full disk the managed close throws
  NoSpace (the WAL buffer cannot be written), and after the database folder vanished it throws PathNotFound. Iterators
  throw on an I/O error or corruption where rocksdb-sharp's turn invalid and Mosaik's `while (it.Valid())` loops end
  silently: kept, a silently partial scan is the worse failure.

### Mosaik-side findings (reported; fixed in curiosity-ai/mosaik#2776)

Unless noted, these behave the same on both engines. Since the fix the test profiles (`MosaikProfile`,
`NativeMosaikProfile`) give `content` the engine's default arena block, as Mosaik does; the tests of the 128 MiB block
below pass it explicitly (`MosaikProfile.ContentArenaBlockSizeBefore2776`).

- The `content` family's `SetArenaBlockSize(128 MiB)` (RocksDbStorage.cs:172) with the 1.28 MiB memtable bloom of the
  point-lookup families: the bloom is allocated in the arena, so every content memtable takes its whole 128 MiB block
  when it is created. Measured at open: 141,002,656 B (native) and 140,992,496 B (managed) charged to the write buffer
  manager. Mosaik sizes the manager at available memory / 20, clamped to 64 MiB..4 GiB (RocksDbBase.cs:686), and the
  manager flushes over 7/8 of its size, so in normal mode below about 3 GB available every write that finds a
  non-empty memtable flushes one: 39 one-key flushes for 40 writes at the 64 MiB floor, 19 for 20 with a 100 MiB
  manager; in the soak at the floor, writes were stopped in 221 of 850 property polls and one node writer reached
  7,019 writes against 137,047 with a 512 MiB manager. The content memtable is cut at about 96 MiB, and two are
  charged during its flush. The default arena block (1 MiB here) avoids all of it.
- The flush thread (RocksDbBase.FlushRocksDBMemory) catches only messages containing "No space left": any other
  background error (verified: journal or database folder removed or replaced by a file, a vanished table file, a
  damaged block met by compaction) comes back from the next Flush and escapes the dedicated thread, which ends the
  process within about 5 s. UpdateMemoryUsage runs outside any try (it never threw in the fault sweep).
- That flush (`db.Flush`, every 5 s and at stop) flushes the default column family only (rocksdb_flush and
  RocksDatabase.Flush alike), which Mosaik never writes: it does nothing.
- SafeRocksDb.Dispose / RocksDbBase.Dispose (SafeRocksDb.cs:236, RocksDbBase.cs:1433, catches SEHException only) let
  a managed close error escape, and GraphStorage.Close stops half way. Most likely on a shutdown on a full disk.
- The managed build's iterator loops fail where native ones end early: the tracker cleanup in SafeRocksDb.Open (the
  open fails), EnumerateChangesFromPrimary (catches only NullReferenceException; the flush thread dies on a replica),
  the graph-load threads in RocksDbStorage (the process dies at start). With native, the graph load leaves a partial
  graph instead.
- The native build ignores read errors in RocksDBExt.rocksdb_get_long_from_cf / _ulong_ (the error pointer is not
  checked, null becomes 0), so a failed read restarts the persisted version counters at 0; the managed build throws.
- `RocksDbManagedCompat.DeserializeFromStream` and `SafeIterator.Deserialize` pin an empty value, get a null pointer,
  and `UnmanagedMemoryStream` throws ArgumentNullException (managed build only; rocksdb-sharp passes an empty stream).
  Reached by `Get<T>(key, Func<Stream, T>)` (RocksDbStorage.cs:2327) and the iterator's `Key<T>` / `Value<T>`.
- TrackChangesHandler (RocksDbBase.cs:435-460) increments the version and then puts the graphsettings version key
  without a lock, so a slower caller can store an older version last: readers saw the stored key below an
  acknowledged one 17 to 57 times per 60 s soak run. A stop right after such an inversion would make
  InitializePrimaryVersion resume below the highest issued version (unconfirmed end to end).
- MigrateDatabases opens every listed family with default options (RocksDbStorage.cs:561), so an old database holding
  the change tracker family (ulong comparator) fails with InvalidArgument at every start (caught and logged).
- DBOptionsExt sets MaxFileOpeningThreads to 2 in the low-resource branch and then to max(ProcessorCount, 16), which
  also ignores ROCKSDB_PARALLELISM. RocksDbBase.UpdateStats adds the default family's value of the database-wide
  properties `num-snapshots`, `actual-delayed-write-rate` and `is-write-stopped` to each family's, so they are reported
  about 30 times over (metric gauges only). `DumpMallocStats = true` has no effect in the managed engine. In normal
  mode the info LOG may take 640 MiB per database (64 MiB x 10 files).
- ArenaSlabPool (kept by decision in audit #6) holds the freed 128 MiB content slab: idle after a 300 MiB burst and a
  full GC, 285 MiB RSS managed against 136 MiB native, 189 MiB after `ArenaSlabPool.Trim()`. Mosaik's
  `OnContainerMemoryPressure` could call it before its compacting GC.

### Verified

- Error contract, side by side with native: out of space on a WAL append (both branches), a flush output, a
  compaction output and at close; Put / Write / Delete fail with NoSpace (managed SubCode, native message prefix)
  while stopped and during auto recovery, the flush thread's Flush returns the background error (contains "No space
  left"), and the SstFileManager resumes writes on both once space is freed. A removed journal folder (at a WAL
  switch), a removed database folder (at a flush) and a vanished table file (at reopen) are PathNotFound on both; a
  damaged block is Corruption on Get and an unrecoverable compaction on both. All 37 property names Mosaik reads, plus
  unknown, empty and level-99 names, on the DB and on four families: the same null / number / text, none throw.
  Backup and checkpoint on a full disk (NoSpace), of a stopped DB (its background error), restore from an empty folder
  or a missing id (NotFound), restore with a separate journal folder. A transient error injected at each of the 519
  file operations of a Mosaik-shaped workload and at close (527 runs): only RocksDbException left Mosaik's calls.
- Concurrent mix (`Audit15MosaikSoakTests`, `Audit15MosaikSoakCompatTests`; about 21 threads): Mosaik's write shapes,
  its flush thread with the stats properties, MemoryUtil, the WAL archive cleanup behind the engine and file deletions
  toggled, manual compactions (exclusive and not), readers in Mosaik's iterator shapes, checkpoints and backups. Reads
  are checked against acknowledged and invoked writes, batches whole under a snapshot, the reopened database against
  the model, checkpoints and verified backups as one point in time and byte for byte on native. Power loss on the
  fault-injecting file system with kSkipAnyCorruptedRecords: no phantoms, batches whole across families, writes
  covered by a completed flush or full compaction survive. 160 short runs with fresh seeds and 60 s runs of every
  configuration passed; `SoakChecksReportInjectedDefects` shows the checks catch torn batches and values, stale values
  and unknown keys. Again on the merged tree (all audit #15 fixes): 25 unit and 4 compat runs of 10 s, all passed.
- Resources: write buffer manager reservation per arena block and release with the memtable, ShouldFlushNow, the
  inline and shard blocks, the oldest-memtable choice skipping pending flushes; the content memtable cut at 64,378
  entries on both engines with cur-size-active-mem-table 134,223,856 (native) and 134,219,776 (managed); `CreateLru`
  defaults (shard bits, strict_capacity_limit false, high-priority pool 0.5, low 0, full metadata charge); usage and
  pinned usage through SetCapacity shrink and restore under reads (data block charge 4054 B native, 4097 B managed;
  pinned usage within 8%, not the 1.39x of audit #6), evicted blocks released; GetBGJobLimits in both of Mosaik's
  branches (observed maximum concurrent flushes equal the limits); CompactRange(null, null) with max_subcompactions 2
  forms the same subcompactions and outputs as native; the 100-year WAL ttl (600 s purge period, no overflow, a
  future-stamped archived WAL kept as on main); SwitchWAL rounds flush every family once per MiB of WAL in the
  low-resource branch on both engines (empty ones included); the bytes_per_sync rule, skip_stats_update_on_db_open,
  delete_obsolete_files_period, LOG rolling and trimming. Threads: native 7 -> 17 after open, managed 7 -> 15 at open
  (4 of them .NET pool workers) and 16 after a burst.
- Entry points: Open with create_missing_column_families (default family added), OpenReadOnly with an empty list and
  ListColumnFamilies (MigrateDatabases), single writes and batches with null WriteOptions, the TryGet shapes of the
  shim (callback, fixed buffer returning the full length with a partial copy, -1 when missing), UTF-8 strings,
  iterators with bounds, PrefixSameAsStart, readahead and SeekForPrev, held across DeleteFilesInRange, the default
  family Flush, CompactRange (defaults; exclusive=false, target -1), DeleteRange, DeleteFilesInRange(include_end),
  BackupEngine, CreateCheckpoint with deletions disabled, Disable/EnableFileDeletions, GetProperty, MemoryUtil.
- Performance on Mosaik's hot paths, e749664 against HEAD (Release, alternating processes, medians of 9-11 warm
  rounds on a shared 4-core machine): point Get 1.10-1.23 / 1.03-1.19 us, single Put 1.26-1.35 / 1.23-1.37 us, a
  10-op batch over 5 families 8.2-10.8 / 8.3-9.9 us, content Get 2.31-2.66 / 2.19-2.71 us, a 20-entry bounded prefix
  scan 2.14-2.21 / 2.13-2.26 us: no change beyond noise.

### Still open

- Low-resource flush counts are still 1.5-2x native's after fix 3, timing dependent: native's recorded
  min_log_number_to_keep stayed at one WAL through all 31 flush commits of a round (about 750 ms, 87 MiB written);
  not explained from the C++.
- A checkpoint's WAL minimum is the live one (DbImpl.Checkpoint.cs) where upstream uses MinLogNumberToKeep()
  (db_filesnapshot.cc); it matters only with flush_memtable, where the checkpoint's own flush commits first.
- With file deletions disabled each write still scans the alive WALs for the oldest (audit #6): about 1.5 us per Put
  with 300 alive WALs, 2.1-2.7 us with 1000; a fix needs a maintained minimum.
- ArenaSlabPool trimming under memory pressure (numbers above): a design decision.
- The first stats_dump runs one period after open (upstream: at open, staggered); the flush_started event's
  memory_usage is ApproximateMemoryUsageFast (2048 for an empty memtable, native 728) and the "Flushing memtable"
  info line names the current WAL.
- A null `byte[]` assigned to `ReadOptions.IterateLowerBound` / `IterateUpperBound` converts to an empty, non-null
  bound (an empty upper bound excludes every key); Mosaik's shim maps null itself.
- Unconfirmed: .NET may surface EFBIG / ECANCELED as ArgumentOutOfRangeException / OperationCanceledException past
  the writable-file paths that catch IOException; an ENOTDIR on a rename's target is still PathNotFound (classified by
  the source path); native keeps more table readers open in the low-resource branch (its sharded table cache rounds
  each shard up to one reader).
- Not measured: the cost of syncing the closed WAL inside the memtable switch (a deliberate deviation) at Mosaik's
  switch rates; power loss on a real disk; SwitchWAL has no 2PC prepared-log handling (Mosaik does not use 2PC).

## Upstream 11.14.0 catch-up: file metadata and recovery (ee13e2a64..v11.14.0)

| Upstream commit | Status | Port | Tests |
|---|---|---|---|
| 9d3733d9d Accurate SST file times and DB ownership metadata | ported, with deviations below | NewFile4 custom tags 18 (`db_ownership_start_time`, length-prefixed varint64) and 19 (`data_file_provenance`, length-prefixed varint32), written only when known and safe to ignore (`Db/VersionEdit.cs`); `FileMetaData.DbOwnershipStartTime` / `DataFileProvenance` and `TryGetDbOwnershipStartTime`; `VersionEdit.AddExistingFile` with the moved flag at PromoteL0, trivial moves, ReFitLevel and the dynamic-level migration at open; public `DataFileProvenance` struct / `DataFileOrigin` enum on `LiveFileMetadata`, `LiveFileInfo` and export metadata; the table builder reads `rocksdb.file.creation.time` from the clock in Finish (`TableBuilderOptions.Clock`), so SstFileWriter files, WAL-recovery flushes and repair record it; flush / compaction / remote-compaction outputs record ownership and origin; ingestion and import keep the file's carried times (unknown or future: now) and set Ingestion / Import; `RejectTooOldFile` on `IngestExternalFileOptions` / `ImportColumnFamilyOptions` (periodic_compaction_seconds, FIFO: ttl judged by newest_key_time, else oldest ancestor time, else creation time); FIFO TTL judges ingested files by their creation time; the FIFO temperature copy keeps the creation time, takes a new ownership time and the temperature_copied flag; bottommost_file_compaction_delay uses the ownership start time; repair marks every table `repaired` and WAL-built ones also Flush; ldb `manifest_dump` prints both fields and gains `--json` (DebugJSON) | `Db/FileTimesAndOwnershipTests.cs` (24: encode/decode incl. a reserved bit, exact bytes and position before kTerminate, safe-ignore mask, provenance encoding table, AddExistingFile, ldb verbose / JSON, creation times of SstFileWriter / ingestion / WAL recovery / repair, ingestion and import times, reject_too_old_file for leveled / universal / FIFO, FIFO TTL of an ingested file, ownership of flush / compaction / PromoteL0 / ReFitLevel / trivial move / FIFO temperature copy / repair, persisted across reopen and a MANIFEST rewrite); `RemoteCompactionTests.ManualCompactionRunsRemotely`; compat `Manifest/FileOwnershipCompatTests` (native 11.12 opens a managed MANIFEST carrying both tags, reads, writes, and the port reopens it; field preservation asserted only for native >= 11.14) |
| 3993edbf3 Secondary keeps its view when catch-up switches to a MANIFEST listing deleted files | ported | `DbImpl.ReadOnly.cs`: the awaiting-file-list sets of ManifestTailer (a column family stops waiting at its first record that sets a log number; ones still awaited from the previous MANIFEST are released by the next-file-number record); catch-up installs nothing for an awaiting column family, and nothing at all while a newly switched-to MANIFEST has not yet shown log number, next file number and last sequence (before: a Corruption after five retries) | `SecondaryManifestTailingTests.SecondaryKeepsViewWhileNewManifestListsNoFilesYet` (a file system showing only the records before the file list of the primary's new MANIFEST: the secondary keeps serving its files, then installs the full state once the rest is visible) |
| 6bc72c508 Compaction resume fixes | not applicable | the port does not resume compactions: `SubcompactionProgress` is kept as an opaque MANIFEST payload | - |
| 9bfe67777 JSONWriter escapes strings, non-finite numbers as null | ported | `Logging/JsonWriter.cs` (escapes `"`, `\`, `\b \f \n \r \t`, other control characters as `\u00xx`; NaN / infinities as `null`); EVENT_LOG_v1 helpers delegate to it | `FileTimesAndOwnershipTests.JsonWriterEscapesStrings`, `JsonWriterWritesNonFiniteNumbersAsNull` |

Deviations and limits:

- No DB clock abstraction: the ownership and ingestion times use the system clock (the table builder's clock is a
  `TimeProvider` seam, set on `SstFileWriter` in tests). Upstream tests that drive a mock DB clock (bottommost delay
  by ownership time, TTL ages of ingested files) are covered with real past timestamps instead.
- The `temperature_updated_from_file_system` flag is decoded and printed but never set: the port has no
  `UpdateManifestForFilesState`.
- ldb `manifest_dump --json` leaves out `SubcompactionProgress` (opaque in the port).
- The remote compaction wire format is unchanged upstream; the primary sets ownership (= the output's creation time)
  and the Compaction origin when installing the outputs.
- Native libraries before 11.14 write `rocksdb.file.creation.time` = 0 for SstFileWriter files and drop tags 18 / 19
  when they rewrite the MANIFEST; the compat tests gate on the native version (`Audit4TableReaderCompatTests`,
  `Audit4ClosingToolsCompatTests` discount the two fields' MANIFEST bytes from `rocksdb.flush.write.bytes`).
