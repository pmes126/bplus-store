# Roadmap

Current release: **0.7.2** (pre-1.0). Fixed items are recorded in
[CHANGELOG.md](CHANGELOG.md); this file lists open work only.

1.0 is a semver commitment: a frozen public API and an on-disk format that 1.x
releases will not break.

## Known bugs

Both are 1.0 blockers.

- [ ] **Concurrent commits on one tree write metadata out of order.** The CAS
  orders publication, but nothing orders the durability phase after it: a commit
  delayed between its CAS and its metadata write (preemption, fsync wake-up order)
  can overwrite slot `n % 2` after commit n+2, already acknowledged, wrote it.
  Recovery then picks n+1 and the acknowledged commit is lost if a crash lands
  before the slot is rewritten. Measured on btrfs (8 writers, one tree): up to
  ~10% of metadata writes landed after a newer one in the same slot. Missed
  because test databases are on tmpfs and the concurrent tests never reopen.
  Test: `a_stalled_commit_does_not_overwrite_a_newer_commits_metadata`
  (ignored). Fix: a per-tree guard that writes metadata only if newer than the
  last write.
- [ ] **The previous root page leaks on every commit.**
  `propagate_node_update` reclaims each replaced child but not the old root,
  and `write_and_propagate` does not reclaim the old leaf when it is the root.
  The file grows by about one page per commit and the freelist stays nearly
  empty. Space only; the freelist rebuild after an unclean shutdown recovers
  the pages. Fix: reclaim the old root when a commit publishes a new one; test
  that a steady update workload keeps the file size bounded. Include pages still
  in the epoch manager's deferred list at clean close, which the snapshot omits.

## Reader-slot redesign

Replaces the `active_readers` mutex, which every read takes twice. Must keep
the re-entrancy of the current registry (a per-thread depth).

- [ ] Fixed array of cache-padded `AtomicU64` slots (0 = unpinned); a thread
  claims a slot once and caches its index in thread-local storage.
- [ ] Pin: store the epoch, then a `SeqCst` fence before reading tree state
  (Acquire/Release alone does not order the store before the reclaimer's scan).
- [ ] Unpin: store 0. Reclaimer: minimum over non-zero slots, without a lock.
- [ ] Nesting: set the slot on the outermost pin only and clear it when the depth
  returns to 0. Decide where the depth lives: a thread-local counter, as in
  crossbeam-epoch (cheapest; the guard, and so `RangeIter`, becomes `!Send`), or
  packed with the epoch in the slot and updated by CAS (guards record their slot
  index and stay `Send`).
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
- **Commits on one hot tree can exhaust their retries.** Writers to the same
  tree that collide retry up to 10 times, then return `ApiError::TxnAborted`
  (about 2 in 800 puts with four writers on one tree). Backoff between retries
  would reduce this.
- **Module cycles.** `storage`, `bplustree`, and `database` import from each other
  (`NodeId`/`NodeView` live in `bplustree`, `Metadata` in `database`). Move them to
  lower modules, as was done for `tree_spec`.

## Path to 1.0

- [ ] **Group commit.** One flusher batches the commits waiting for durability
  into one `fdatasync` and gives all of them its result; it keeps the per-tree
  "write only newer metadata" rule, writing the newest record per tree once per
  batch. Fewer fsyncs under
  concurrent writers, and it closes the fail-stop window: an `fdatasync`
  overlapping a failing one can return `Ok`, since Linux reports a writeback
  error once per open file (see ARCHITECTURE *Fail-stop*).

- [ ] **Fail-stop on more fatal errors.** A failed commit fsync poisons the
  database. Not yet: corruption found at runtime (needs per-page checksums to tell
  it from a bug), and failed fsyncs of the manifest (`create_tree`, `rename_tree`,
  `drop_tree`), whose next fsync is no more trustworthy.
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
- [ ] Transactional scan-and-modify (`retain`, `update_range`): scan and changes
  in one commit, retried on conflict. Writing through `put` inside a `RangeIter`
  loop is not transactional (see README *Gotchas*).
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
