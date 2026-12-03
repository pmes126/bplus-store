# Changelog

All notable changes to this project will be documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Pre-1.0: minor versions may include breaking changes. See `ROADMAP.md` for the
path to a stable 1.0.0.

## [Unreleased]
### Added
- **Fail-stop.** A commit whose `fdatasync` or metadata write fails poisons the
  database: every operation on every handle returns `ApiError::Poisoned` until it
  is reopened, and no freelist snapshot is written. `Db::poison(reason)` does the
  same for the client and waits for in-flight writes.

### Changed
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
- Checksum offsets are derived with `offset_of!` and pinned by compile-time
  assertions.
- `TreeId`, `KeyEncodingId`, and `KeyLimits` moved to an internal `tree_spec`
  module so lower layers no longer import from `api`. Public paths are
  unchanged.

### Fixed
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
  the same thread (e.g. a lookup in a related tree) unregistered the iterator, so commits could reclaim pages it was still
  reading: it returned values written after its snapshot and could stop early.
  Pins are now re-entrant (per-thread depth; the oldest epoch is kept).
- `cache_concurrent_read_write` no longer fails when a reader thread is scheduled after
  the writer finishes, and now fails on a missing key or read error instead of
  skipping them.

### Added
- `ApiError::TreeDropped`, `ApiError::InUse`.
- `ROADMAP.md`: known bugs, limitations, and the path to 1.0.
- `loom-model` crate modelling the commit publish protocol (branch
  `CASPtrPlusGeneration`, not yet on `main`).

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
