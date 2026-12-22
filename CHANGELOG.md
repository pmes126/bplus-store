# Changelog

All notable changes to this project will be documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

From 1.0.0, the public API (`bplus_store::api`) and the on-disk format follow
semver: 1.x releases do not break them.

## [Unreleased]

### Changed
- **A tree survives one damaged metadata slot.** If a slot fails its CRC (a
  torn write, or damage later), the tree opens from the other slot instead of
  being refused. To keep that safe, a tree holds the pages its last commits
  replaced until neither slot can point at them: one durable metadata write
  longer than before, about one commit's replaced pages per tree. Open makes
  both slots of every tree equal (repairing a bad one), and a clean close does
  the same, so the held pages are freed. A tree is lost only if both slots are
  damaged. No format change; a database written by 1.0.x is protected from its
  first open by this version.

## [1.0.3] - 2026-12-22
Pages and manifest records damaged on disk are reported as corruption. The API
and the on-disk format are unchanged.

### Fixed
- **A page damaged on disk could panic, or be written on top of.** A node page
  with an unknown key format, a key count or key-block length that does not
  match its keys, or a value slot outside the page panicked in the page code;
  some damage to a leaf's value area let a `put` succeed on top of it. Every page
  read from disk is now checked for structure and returns `ApiError::Corruption`
  if it fails.
- A manifest whose key-format id or encoding version is out of range is rejected
  as corrupt instead of being truncated into another value.

### Removed
- The unused `bincode` and `bytemuck` dependencies.

## [1.0.2] - 2026-12-22
Bug fixes, several found by an external review. The API and the on-disk format
are unchanged.

### Fixed
- **Keys of mixed lengths could become unreachable.** Replacing a key with a
  shorter one in a page moved the child pointers (or the leaf's slot directory)
  before the keys after it, overwriting the last keys. Borrowing on delete
  replaces the parent's separator this way, so a separator could be corrupted:
  lookups then missed keys that a scan still returned.
- **Deletes could fail with `PageFull`.** A borrow replaces the parent's
  separator, possibly with a much longer key; if the parent had no room, the
  delete failed, and retrying failed the same way. A borrow now runs on copies
  and is skipped, changing nothing, when any step does not fit; the delete then
  merges or leaves the node underfull.
- **Borrowing into a nearly full internal node panicked.** `push_front` shifted
  one child pointer too many, past the end of the page.
- **A range scan could hide a read error and look complete.** If reading the
  next leaf failed (I/O error, damaged page), the iterator dropped the error and
  ended, as if the range had no more entries. It now yields the error, once,
  after the last entry it could read, then ends. An entry that could not be read
  inside a leaf returned the same error on every later call; the scan now ends
  after it too.
- **The `failpoints` feature did nothing.** It now enables the `fail` crate's
  failpoints. `tree::commit::try_commit_failure` takes the id of the tree whose
  commits it fails (`return(<tree id>)`), and a commit it fails frees its staged
  pages.
- **Damaged pages were reported as `ApiError::Internal`.** A node page that does
  not decode, a page with an invalid layout or key format, or a metadata page
  that fails its checksum now returns `ApiError::Corruption`; `Internal` is
  left for bugs. An I/O error inside a decode is `ApiError::Io`.

## [1.0.1] - 2026-12-22
Bug fixes from an external review of 1.0.0. The API and the on-disk format are
unchanged.

### Fixed
- **Repeated overwrites of a key panicked.** A leaf never reclaimed the bytes of
  replaced values, so it filled with dead bytes and split, even when it held a
  single key; that left an empty leaf with a duplicate separator. The 5th put of
  a 1,500-byte value to one key panicked; with 8-byte values, put 1,523. A leaf
  now compacts before reporting `PageFull`, writes a value no larger than the
  old one in place, and compacts after a split; splitting a leaf with fewer than
  two keys is an error.
- **Deletes with long keys failed or panicked.** Merging an internal node into
  its left sibling put the parent's separator at the wrong index (`Index out of
  bounds`, or keys out of order). The merge checks left out that separator's
  bytes and key (`PageFull` with keys of 200 bytes or more). Removing a child
  pointer read one past the last, which panicked on an exactly full page.
  Internal merges are now built on a copy and change the parent only if they
  fit.
- **Puts with keys of mixed lengths could fail with `PageFull`.** A full
  internal node was split by key count, which can leave one half too full for
  the new separator. It is now split by bytes, so both halves always fit.

### Changed
- The crate description on crates.io.

## [1.0.0] - 2026-12-10
First stable release: the public API and the on-disk format are frozen.

### Added
- **Fail-stop.** A commit whose `fdatasync` or metadata write fails poisons the
  database: every operation on every handle returns `ApiError::Poisoned` until it
  is reopened, and no freelist snapshot is written. So does a failed manifest
  write or fsync in `create_tree`, `rename_tree` or `drop_tree`. `Db::poison(reason)` does the
  same for the client and waits for in-flight writes.
- **Format feature flags.** The superblock's two unused words (`next_page_id`,
  `freelist_head`, always 0) are now `compat_flags` and `incompat_flags`. Open
  refuses a database with an unknown `incompat_flags` bit
  (`ApiError::IncompatibleFormat`) and ignores unknown `compat_flags` bits. No
  bits are defined yet; the layout and format version are unchanged.
- `ApiError::TreeDropped`, `ApiError::InUse`.
- `ROADMAP.md`: limitations and the path to 1.0.
- **`Send`/`Sync` guarantee.** `Db`, `Tree`, `RangeIter`, and `WriteTxn` are
  `Send` (`Db` and `Tree` also `Sync`), pinned by a compile-time test; a test
  streams a scan across `.await` on a multi-thread tokio runtime while another
  task commits. The lock-free reader registry (see *Changed*) keeps guards
  `Send`.

- **Key length limit and minimum order.** `put` and transactions reject keys
  longer than `MAX_KEY_LEN` (1348 bytes, derived from the internal page
  layout: three keys must fit for a split) with `ApiError::KeyTooLarge`, and
  `create_tree` rejects orders below `MIN_ORDER` (3) with
  `ApiError::InvalidOrder`. Both constants are exported from `api`.

### Changed
- **`Tree::delete` returns `Result<bool>` (breaking API)**: whether the key was
  present. Deleting an absent key is no longer an error, and in a `WriteTxn` it
  no longer fails the whole transaction: the delete does nothing and the other
  operations commit. A transaction that changes nothing (no operations, or only
  deletes of absent keys) publishes no new version and does not sync.
- **`ApiError` is `#[non_exhaustive]` (breaking API)**: a `match` on it needs a
  wildcard arm, so later releases can add variants without breaking callers.
- **Codec `decode` returns `DecodeError` (breaking API)** instead of
  `ApiError`. `DecodeError` wraps the codec's own error (`DecodeError::new`
  takes any error or a message), and callers recover it from
  `ApiError::Decode(DecodeError)` with `get_ref().downcast_ref()`. Previously a
  codec stringified its error into `ApiError::Decode(String)` and could return
  any `ApiError`, which reads passed through unchanged. `ApiError` being
  `Send + Sync` is now pinned by `handles_are_send_and_sync`.
- **`KeyCodec` is sealed (breaking API)**: only `u64`, `i64`, `String` and
  `Vec<u8>` implement it. A user implementation had to claim one of the
  built-in `KeyEncodingId`s, so `open_tree` could not tell two such codecs
  apart, and an encoding that does not preserve order breaks scans. Other key
  types can be encoded to an order-preserving `Vec<u8>`. `KeyEncodingId` is
  `#[non_exhaustive]`, so key types can be added later.
- **Typed errors (breaking API).** Errors a caller can act on have their own
  `ApiError` variants instead of strings in `Internal` or `Tree`:
  `TreeNotFound(name)` (`open_tree`, `rename_tree`, `drop_tree`), `Locked`
  (another process has the database open), `IncompatibleFormat` (another
  format version or page size), `Corruption` (bad superblock magic or CRC,
  unreadable tree metadata, a damaged manifest record), and
  `EntryTooLarge { len, max }`. I/O errors arrive as `Io`, keeping the
  `io::Error`. `Internal` now means a bug. Removed: `Tree`, `Commit` and
  `Storage`, folded into these, and `BadRangeBounds`, which nothing returned;
  a range with `end <= start` is empty. `MAX_ENTRY_PAYLOAD` is exported from
  `api`.
- **Lifecycle (breaking API).** `Db` and every `Tree` share the open database;
  it closes, writing the freelist snapshot and releasing the file lock, when
  the last handle is dropped. A `Tree` keeps working after the `Db` is dropped.
  `Db::close()` is optional: as the last handle it closes and returns snapshot
  errors, otherwise it returns `ApiError::InUse`.
- **Breaking on-disk format** (`SUPERBLOCK_VERSION` 1 → 2): 0.7.x databases are
  rejected on open.
  - Checksums use CRC-32C (`crc32c` crate) instead of CRC-32 (`crc32fast`), as
    the documentation already stated.
  - Magic numbers are stored so the files begin with `SUPR` and `FLS1`
    (previously `RPUS` and `FSL1`).
  - Freelist snapshot format v2 adds a CRC-32C; a v1 snapshot is ignored.
  - Node page headers are 12 bytes, with a `checksum u32` at byte 8 in both
    leaf and internal pages, reserved (written as 0 and not read). Leaf pages
    hold 4 bytes less, internal pages 6.
  - The manifest's `CreateTree` record no longer carries key limits.
  - Open checks the superblock's recorded page size (written before, never
    read) and refuses a database whose size differs from this build's 4096.
- Checksum offsets are derived with `offset_of!` and pinned by compile-time
  assertions.
- **Lock-free reader pins.** The reader registry, a mutex every read took
  twice, is now an array of cache-padded slots, one per live guard: a pin is a
  CAS and a fence, an unpin a store, and no shared reference count is touched.
  Concurrent `get`s: −22% time at 2 threads, about −50% at 4 and 8
  (`bench_epoch`). Nested pins take their own slot, so re-entrancy needs no
  per-thread depth, and a guard can be dropped on any thread. At most 262,144
  pins can be alive at once. Commits and `drop_tree` retire their replaced
  pages in one batch (one lock, not one per page), and a commit runs one
  reclaim pass, after retiring, instead of two. The tree lends its epoch
  manager instead of cloning an `Arc` per call.
- **Group commit on flush.** `FilePageStorage::flush` keeps at most one
  `fdatasync` in flight; callers that arrive while it runs share the next one
  (leader/follower). Concurrent writers no longer issue one sync each, which on
  btrfs stalled for seconds with three or more writers, and a failed sync now
  fails every commit it covered, closing the window in which an overlapping
  `fdatasync` could report a false success. Durability is unchanged.
  `bench_durable_writers` (one tree per writer, btrfs on NVMe): 8 writers
  commit about 3,000 times per second steadily, where the median was 26 with
  runs from 8 to 3,100; 4 writers about 2,100, where unstalled runs matched
  that and stalled ones fell to 180. Cost: with 2 writers, about 1,300 per
  second against 1,700 for an unstalled run, since their syncs no longer
  overlap. 1 writer is unchanged.
- **`Tree::len()` and `Tree::is_empty()` return `Result` (breaking API)**, and
  `len()` is now O(n): it counts the entries of the latest committed version by
  walking the tree, instead of reading a stored count. The metadata `size`
  field is reserved and written as 0.
- `TreeId` and `KeyEncodingId` moved to an internal `tree_spec`
  module so lower layers no longer import from `api`. Public paths are
  unchanged.

### Removed
- **Internal items from the public API (breaking API).** The `codec` module is
  private: its node codecs (`codec::bincode`) and buffer-level codec traits
  were reachable from outside. `KeyCodec`, `ValueCodec` and `DecodeError` are
  exported from `api`. Also removed: the `TreeId` re-export (no public
  function takes or returns one) and `Tree::height` (now only with the
  `testing` feature, for benchmarks).
- **`KeyLimits` (breaking API).** It was written to the manifest but never
  enforced, and no public API accepted it; oversized entries are still rejected
  (`EntryTooLarge`).

### Fixed
- **`Db::tree` created a tree on any error from opening it**, not only when the
  name was missing; with an incompatible key type it now returns
  `IncompatibleKeyType` instead of trying to create. Two threads calling it for
  one missing name both get the tree.
- **`create_tree` and `rename_tree` onto a taken name orphaned the existing
  tree.** Both returned `Ok`; the name then opened the new (or renamed) tree,
  and the old tree's data could not be reached under any name, even after a
  reopen, while its pages stayed allocated. Both now return
  `ApiError::TreeExists` (new). The name check runs under the manifest lock,
  so concurrent creates of one name admit exactly one.
- **`open_tree` did not check the key type.** A tree created with `u64` keys
  opened as `Tree<String, _>` and decoded its keys as garbage. `open_tree` now
  compares the key type's encoding with the one the tree recorded and returns
  `ApiError::IncompatibleKeyType`, which was defined but never returned. The
  value type is not recorded, so it is still not checked.
- **A created tree could be lost or unopenable after a crash.** `create_tree`
  made its manifest record durable without flushing the tree's root and
  metadata pages, so after a power loss the record could name metadata slots
  that were never written, and the tree could not be opened. Creating
  a database did not flush the superblock or fsync the directory, so a crash
  could leave a directory that no longer opened, or lose `manifest.log` with
  every tree recorded in it. `create_tree` now flushes the data file before
  appending its record, and open flushes and fsyncs a new database before
  returning.
- **Keys of 1349–2036 bytes broke the tree's inserts.** They passed the
  entry-size check, but an internal page holds only two of them, too few to
  split: after a few inserts every `put` of such keys failed with "Index out of
  bounds". They are now rejected up front (`MAX_KEY_LEN`).
- **Orders below 3 did not work.** Order 0 panicked on subtraction overflow
  (`max_keys = order - 1`); orders 1 and 2 failed on the first split. They are
  now rejected by `create_tree`.
- **A write with long keys could panic when an internal page filled up.**
  The page's capacity check counted two child pointers too few and compared
  against the page size rather than the buffer after the header, so an insert
  that should have split the page overran it (reproduced with 200-byte
  `String` keys at order 64). The check now counts every child pointer after
  the change and uses the buffer size; a full page returns `PageFull` and
  splits.
- **`len()` drifted under concurrent writers on one tree**, and kept the
  wrong count across reopens. A commit took its base count from the last
  metadata write, which can lag behind the root it builds on, so racing commits
  lost each other's updates (4 writers: 1,189–1,198 of 1,200). The count is no
  longer stored (see *Changed*).
- **The previous root page leaked on every commit.** Replaced pages were
  retired by their parent's update, so the root, which has none, never was:
  not when rewritten, split, or copied by an ancestor update, at any height.
  The file grew by about one page per commit. Each of those paths now retires
  the old root, including one staged earlier in the same transaction. 5,000
  single puts now take 728 KB instead of 20.7 MB (space amplification 9.5×
  instead of 269×).
- **`drop_tree` with unreadable metadata freed pages from a stale root.** It fell
  back to the catalog's root (from the last open, or the manifest's initial
  root), whose pages may since have been reused by other trees, and freed them.
  With old roots now reclaimed this could hit any tree. `drop_tree` now refuses
  with `DatabaseError::Corruption` and changes nothing.
- **A freelist rebuild walked stale roots.** After a crash, a tree with
  unreadable metadata (one torn slot is enough) was walked from the manifest's
  initial root. With old roots reclaimed, that page may belong to another tree,
  and the whole open failed with "reached twice". The rebuild now skips such a
  tree: the database opens, other trees are intact, and the damaged tree's
  pages are freed.
- **Concurrent writers on one tree could walk freed pages.** `WriteTransaction`
  read its base word and root when created, and again before each retry, without
  an epoch pin. A commit landing before the pin could free and reuse that root's
  pages, and the replay walked them: `put` failed with `tree invariant violated`
  (about one round in 100 with 4 writers on an order-8 tree), and a stale walk
  that does not fail builds a garbage tree that the CAS then rejects. Each
  commit attempt now pins, then loads the base word and takes root and height
  from it. `Tree::range` had the same window between reading the root and the
  iterator's pin; it now pins first.
- **Pages still deferred at close were lost.** Pages retired while a reader was
  pinned wait for a later commit's reclaim pass. If none ran before close, the
  freelist snapshot omitted them, and since a valid snapshot is trusted on open,
  they were never reused. Closing now runs a reclaim pass before writing the
  snapshot.
- **Concurrent commits on one tree could lose an acknowledged commit.** The
  CAS orders publication but not the durability phase: a commit delayed after
  its CAS could write slot `txn_id % 2` after a newer commit, already
  acknowledged, wrote the same slot; a crash before the slot was rewritten
  recovered the older state. Measured on btrfs with 8 writers on one tree: up to
  ~10% of metadata writes landed after a newer one in the same slot. A per-tree
  guard now writes metadata only if newer than the last write, alternating
  slots per write, and publishes `len()` with it (it could also go backwards).
  The on-disk format is unchanged.
- **Failed fsync after the commit's CAS.** `WriteTransaction` treated it as a
  lost race: it queued the published root's pages for reuse, retried on top of
  the undurable root, and reported `TxnAborted`. A failed metadata write was
  rolled back although readers could already see the new root. Both now return
  `CommitError::NotDurable` and poison the database; `CommitError::Metadata` is
  removed. A failed `fdatasync` makes every later one on the file fail.
- **Handles to the same tree lost writes.** Each `open_tree`/`create_tree` built a
  separate tree engine with its own committed root: handles did not see each
  other's writes, and a commit through one discarded the other's (four writers
  with their own handles kept 205 of 800 puts). The database now shares one
  engine per tree among all its handles.
- **`drop_tree` with live handles.** It freed the tree's pages, including its
  metadata pages, immediately; a surviving handle could write metadata into pages
  that now belonged to another tree, and an open iterator could read reused
  pages. `drop_tree` now waits for the tree's in-flight writes, makes its handles
  return `ApiError::TreeDropped`, and retires its pages through the epoch
  manager.
- **Page reuse after an unclean shutdown.** The allocator restarted from page 16
  or from a stale freelist snapshot and could overwrite live pages. On open the
  high-water mark is now at least the data file length; the snapshot is used
  only if it verifies and is deleted once read; otherwise the freelist is
  rebuilt by walking every tree. A tree that cannot be walked fails the open
  with a corruption error.
- **Handles outliving the `Db`.** `Tree` handles kept working after `Db::close()`
  or drop, so their writes could make the freelist snapshot stale (the next open
  reused live pages), and the file lock was released while they still used the
  file. The database now closes only when its last handle is dropped (see
  *Changed*).
- Superblock and snapshot version errors no longer say "manifest".
- **Nested epoch pins.** A `get` or `put` on any tree inside a `RangeIter` loop on
  the same thread (e.g. a lookup in a related tree) unregistered the iterator, so
  commits could reclaim pages it was still reading: it returned values written
  after its snapshot and could stop early.
  Pins are now re-entrant (per-thread depth; the oldest epoch is kept).
- `cache_concurrent_read_write` no longer fails when a reader thread is scheduled after
  the writer finishes, and now fails on a missing key or read error instead of
  skipping them.

## [0.7.2] - 2026-11-01
### Fixed
- Corrected stale entries in the documentation.

## [0.7.1] - 2026-07-14
### Changed
- Tightened README and relevant documentation.

## [0.7.0] - 2026-07-04
### Changed
- Commit path now publishes `(metadata pointer, height, txn_id)` via a single
  128-bit atomic CAS, eliminating the ABA/UAF hazards of the previous scheme
  without needing `ArcSwap` alongside the `EpochManager` (#29).
### Fixed
- Durability corrections and associated test fixes (#27, #28).

## [0.6.0] - 2026-05-31
### Removed
- Unused prefix key-format implementation and references (#26).

## [0.5.0] - 2026-05-22
### Added
- Per-tree page reclamation: all pages of a tree are reclaimed when the tree is
  dropped (#22).
### Changed
- Ongoing storage/concurrency hardening (epoch-based reclamation, metadata A/B
  slots, manifest-log catalog durability).

## [0.1.0] - 2025-06-24
### Added
- Initial implementation: copy-on-write B+-tree core, storage/page/codec layers,
  multi-tree catalog, and basic operations with tests.
