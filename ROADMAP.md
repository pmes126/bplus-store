# Roadmap

Current release: **0.7.2** (pre-1.0). Fixed items are recorded in
[CHANGELOG.md](CHANGELOG.md); this file lists open work only.

1.0 is a semver commitment: a frozen public API and an on-disk format that 1.x
releases will not break.

## Known bugs

Both are 1.0 blockers.

- [ ] **Nested pins on one thread break snapshot isolation.** The reader
  registry (`EpochManager::active_readers`) holds one entry per thread. A `get`
  or `put` issued while a `RangeIter` is open on the same thread overwrites the
  iterator's epoch, and its guard then removes the entry. The iterator is no
  longer protected, so commits can reclaim pages it is reading. Reproduced: an
  iteration over 3,000 keys with same-thread updates returned a post-snapshot
  value and stopped after 72 entries. Fixed by the reader-slot redesign below.
- [ ] **The previous root page leaks on every commit.**
  `propagate_node_update` reclaims each replaced child but not the old root,
  and `write_and_propagate` does not reclaim the old leaf when it is the root.
  The file grows by about one page per commit and the freelist stays nearly
  empty. Space only; the freelist rebuild after an unclean shutdown recovers
  the pages. Fix: reclaim the old root when a commit publishes a new one; test
  that a steady update workload keeps the file size bounded. Include pages still
  in the epoch manager's deferred list at clean close, which the snapshot omits.

## Reader-slot redesign

Replaces the `active_readers` mutex, which every read takes twice, and fixes
the nested-pin bug.

- [ ] Fixed array of cache-padded `AtomicU64` slots (0 = unpinned); a thread
  claims a slot once and caches its index in thread-local storage.
- [ ] Pin: store the epoch, then a `SeqCst` fence before reading tree state
  (Acquire/Release alone does not order the store before the reclaimer's scan).
- [ ] Unpin: store 0. Reclaimer: minimum over non-zero slots, without a lock.
- [ ] Nesting: a thread-local depth; set the slot on the outermost pin only and
  clear it when the depth returns to 0.
- [ ] Release the slot on thread exit; support several `EpochManager`s per
  thread.
- [ ] Loom model of pin versus reclaim.

## Known limitations

- **Merge declines for oversized variable-length entries.** Two underfull nodes
  whose combined bytes exceed a page are left underfull (`handle_underflow`).
  Correct, but adds space amplification under delete-heavy workloads.
- **No corrupt-metadata recovery.** If either A/B slot of a tree fails its CRC,
  open keeps the root recorded at tree creation and `open_tree` fails. A
  freelist rebuild in the same open walks that stale root; it should refuse
  with `DatabaseError::Corruption` instead. The test is a stub
  (`tests/tree_ops.rs`).
- **No compaction.** Freed pages are reused, but `data.db` never shrinks.
- **`KeyLimits` is stored but not enforced** (`database/catalog.rs`).
- **No format migration.** A different `SUPERBLOCK_VERSION` is rejected on open.
- **Module cycles.** `storage`, `bplustree`, and `database` import from each other
  (`NodeId`/`NodeView` live in `bplustree`, `Metadata` in `database`). Move them to
  lower modules, as was done for `tree_spec`.
- **Flaky test.** `cache_concurrent_read_write` asserts that every reader thread read at
  least once, which depends on scheduling. Readers should finish one pass before
  checking the stop flag.

## Path to 1.0

- [ ] **Per-page checksums**, verified by `PagedNodeStorage` on read. Node pages
  are currently unchecked; only the superblock, metadata, manifest records, and
  freelist snapshot carry CRCs.
- [ ] **Metadata fallback.** Use the other A/B slot when the active one fails its
  CRC. Requires keeping the previous version's pages unreclaimed for one commit,
  and the freelist rebuild to treat them as live.
- [ ] **Failpoints inside the commit path**, between the node-page flush, the
  metadata write, and the final flush. The only existing failpoint
  (`tree::commit::try_commit_failure`) fires before anything is written.
- [ ] **Crash harness**: crash at every failpoint, reopen, and verify the last
  committed state with no partial commits.
- [ ] **API freeze** of `Db`, `Tree`, `WriteTxn`, `RangeIter`, `ApiError`
  (consider `#[non_exhaustive]`), and the `KeyCodec`/`ValueCodec` error type.
- [ ] **Format freeze with compatibility tests**: golden-bytes tests per on-disk
  structure (pinning field order, sizes, byte order, checksum algorithm and
  coverage), and a committed 1.0 database that every later release must open.
  Until then the format is guarded by `offset_of!` assertions in
  `database/superblock.rs`.

## After 1.0

Each phase depends on the previous one.

### Phase 1: database primitives

- [ ] Atomic commits across trees: one commit record for several trees. Also
  the natural place to persist the freelist per commit.
- [ ] Read snapshots spanning all trees at one committed version.
- [ ] Secondary indexes, maintained in the same commit as their tree.
- [ ] Benchmarks against redb and LMDB on the target workload: many concurrent
  writers across many trees.

### Phase 2: server mode

A separate crate on top of `Db` for databases shared by several processes.

- [ ] Tokio server on a Unix domain socket and TCP.
- [ ] Wire protocol: Redis RESP or gRPC (undecided).
- [ ] Client library.

Each request costs an IPC round trip (tens of µs) instead of an in-process call
(~1 µs), so embedded use stays the default.

### Phase 3: replication

- [ ] Raft-replicated commit log (e.g. `openraft`).
- [ ] Time, network, disk I/O, and randomness behind interfaces a simulator can
  control, designed in from the start.

### Phase 4: deterministic simulation testing

- [ ] A seeded harness (e.g. `turmoil` or `madsim`) injecting partitions,
  reordering, and crashes into the replicated system.

### If there is demand

- Native multi-process access (LMDB-style): commit pointer, reader slots, and
  allocator in shared memory. Harder than server mode; COW keeps per-process
  page caches valid.
