# Roadmap

Current release: **0.7.2** (pre-1.0). Fixed items are recorded in
[CHANGELOG.md](CHANGELOG.md); this file lists open work only.

1.0 is a semver commitment: a frozen public API and an on-disk format that 1.x
releases will not break.

## Known limitations

- **Merge declines for oversized variable-length entries.** Two underfull nodes
  whose combined bytes exceed a page are left underfull (`handle_underflow`).
  Correct, but adds space amplification under delete-heavy workloads.
- **Corrupt metadata is not recovered, by design.** If either A/B slot of a
  tree fails its CRC, `open_tree` fails and `drop_tree` refuses with
  `DatabaseError::Corruption`; other trees are unaffected. A freelist rebuild
  (after a crash) does not walk the tree, so its node pages become free and the
  tree is lost. One torn metadata write during a power loss is enough. Falling
  back to the other slot was considered and rejected: it is safe for a torn
  write, but node pages carry no tree id or `txn_id`, so open cannot tell a
  torn write from a slot that went bad after its record was durable, whose
  other slot may point at pages since reused, by this or another tree.
- **`len()` is O(n).** It walks the tree, since a stored count cannot be
  published atomically with the root. An exact O(1) count needs no format
  change: before its CAS, each commit records `new word → (base word, delta)`
  in a per-tree map (withdrawn if the CAS fails), and the metadata write sums
  the deltas back to the last written version and stores the count in the
  reserved `size` field. Two empty transactions on one base build the same
  word, so entries must count their registrations.
- **At most 262,144 reader pins alive at once.** Each live guard (an open
  `RangeIter`, or an operation in progress) holds a reader slot; the slot array
  grows to 4,096 chunks of 64, and a pin beyond that panics. The array never
  shrinks while the database is open (8 KB per 64 slots).
- **No compaction.** Freed pages are reused, but `data.db` never shrinks.
- **`KeyLimits` is not enforced.** It is written to the manifest's `CreateTree`
  record but discarded when the catalog replays it (`database/catalog.rs`).
- **No format migration.** A different `SUPERBLOCK_VERSION` is rejected on open.
- **Commits on one hot tree can exhaust their retries.** Writers to the same
  tree that collide retry up to 10 times, then return `ApiError::TxnAborted`.
  With four writers on one tree: about 4 in 800 puts when `fdatasync` is cheap
  (tmpfs), none in 40,000 on btrfs, where slow fsyncs spread the commits out.
  Backoff between retries would reduce this.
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
  A batch is also the natural epoch: one `advance` after the batch's CASes,
  every commit in it retiring its replaced pages at that epoch, and one reclaim
  pass per batch. That groups commits into epochs (fewer advances, each of
  which invalidates the `global_epoch` line every reader reads, and fewer
  deferred-page groups) without delaying any page beyond the batch's own
  durability step. Safe because every CAS in the batch precedes the advance.
  Today each commit advances once; an earlier periodic extra advance
  (`COMMIT_COUNT`) did not group anything and was removed.

- [ ] **Fail-stop on more fatal errors.** A failed commit fsync poisons the
  database. Not yet: corruption found at runtime (needs per-page checksums to tell
  it from a bug), and failed fsyncs of the manifest (`create_tree`, `rename_tree`,
  `drop_tree`), whose next fsync is no more trustworthy.
- [ ] **Per-page checksums**, verified by `PagedNodeStorage` on read. Node pages
  are currently unchecked; only the superblock, metadata, manifest records, and
  freelist snapshot carry CRCs.
- [ ] **Failpoints inside the commit path**, between the node-page flush, the
  metadata write, and the final flush. The only existing failpoint
  (`tree::commit::try_commit_failure`) fires before anything is written.
- [ ] **Crash harness**: crash at every failpoint, reopen, and verify the last
  committed state with no partial commits.
- [ ] **Loom model of pin versus reclaim** (`storage/epoch.rs`). The stress test
  `pinned_readers_never_reach_a_freed_page` catches a reclaimer that misses
  slots, but not the two orderings the proof rests on (the fence after a pin;
  the global epoch read before the reclaimer's scan): their windows are too
  narrow to hit by chance.
- [ ] **API freeze** of `Db`, `Tree`, `WriteTxn`, `RangeIter`, `ApiError`
  (consider `#[non_exhaustive]`), and the `KeyCodec`/`ValueCodec` error type.
  Their `Send`/`Sync` bounds are part of the API and already pinned by
  `handles_are_send_and_sync`.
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
