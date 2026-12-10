# bplus_store

> Status: **1.0**. The public API and the on-disk format follow semver: 1.x releases
> will not break them. Databases written before 1.0 (0.7.x and earlier) cannot be opened.
> Crash recovery is not yet exercised by a crash harness; see [ROADMAP.md](ROADMAP.md).
> License: **MIT OR Apache-2.0**

An embedded, copy-on-write **B+-tree** key-value store in Rust: synchronous, in-process,
with concurrent writers (optimistic CAS commits) and snapshot readers (epoch-based
reclamation).

---

## Why

Same design space as [LMDB](https://www.symas.com/lmdb),
[BoltDB](https://github.com/etcd-io/bbolt), and [redb](https://github.com/cberner/redb):
crash-safe COW B+-trees with snapshot isolation. Differences:

- **Concurrent writers.** LMDB and BoltDB serialise writes behind one writer lock. Here
  each tree commits by CAS on its own 128-bit metadata word: writers on different trees
  never conflict; writers on the same tree retry. Concurrent commits share `fdatasync`s
  (group commit). Not yet benchmarked against LMDB or redb.
- **No WAL.** Crash safety comes from immutable COW pages and alternating A/B metadata
  slots with CRC-32C.
- **Bounded page cache.** Decoded nodes are cached in a CLOCK-Pro cache (`quick_cache`,
  default 16,384 pages ≈ 64 MB). COW pages never change while live, so entries never go
  stale, and CLOCK-Pro keeps scans from evicting hot internal nodes.
- **Layered storage traits.** `PageStorage` (raw pages) and `NodeStorage` (encoded nodes)
  are separate, so the node encoding can change without touching page I/O.

---

## Features

- COW page mutation over 4 KB slotted pages
- Concurrent writers with CAS commits; batched write transactions; group commit (concurrent
  commits share one `fdatasync`)
- Snapshot range iteration (cursor over a root-to-leaf stack; no sibling pointers)
- Many named trees per database: create, open, rename, drop, list
- Crash recovery: CRC-framed manifest, A/B metadata, allocator rebuild
- Exclusive `flock` against multi-process access
- Order-preserving codecs for `u64`, `i64`, `String`, `Vec<u8>`; typed `Tree<K, V>` API
- No `unsafe` in the public API

---

## Quick start

```toml
[dependencies]
bplus_store = "1"
```

```bash
cargo test --tests
cargo run --example typed_api
cargo bench
```

```rust
use bplus_store::api::Db;

let db = Db::open(dir)?;                                  // directory must exist
let tree = db.create_tree::<u64, String>("users", 64)?;   // order 64

tree.put(&42, &"answer".to_string())?;
assert_eq!(tree.get(&42)?.as_deref(), Some("answer"));

let mut txn = tree.txn();                                 // batched, atomic
txn.insert(&1, &"first".to_string());
txn.delete(&42);
txn.commit()?;

for entry in tree.range(&0, &100)? {
    let (k, v) = entry?;
}
// The database closes when its last handle (here `db` or `tree`) is dropped.
// Optionally, drop the trees and call `db.close()?` to see shutdown errors.
```

Bytes-level use works the same with `Tree<Vec<u8>, Vec<u8>>` (see `examples/bytes_api.rs`).

**Async.** `Db`, `Tree`, `RangeIter`, and `WriteTxn` are `Send` (`Db` and `Tree` also `Sync`),
so a scan can be held across `.await` in a task on a multi-thread runtime, which may resume
it on another worker. It still reads one snapshot, however long the client takes:

```rust
async fn export(tree: Arc<Tree<u64, String>>, mut sock: TcpStream) -> anyhow::Result<()> {
    for entry in tree.range_from(&0)? {                  // snapshot fixed here
        let (k, v) = entry?;
        sock.write_all(format!("{k}={v}\n").as_bytes()).await?;   // may resume elsewhere
    }
    Ok(())
}
tokio::spawn(export(Arc::clone(&tree), sock));
```

Calls are synchronous: a commit waits for `fdatasync` on the calling thread, so move heavy
writes off the async workers (e.g. `tokio::task::spawn_blocking`). While a scan is open, pages
replaced by later commits cannot be reused, so a scan held open for a long time grows the file.

---

## API

**`Db`**: `open(dir)`, `create_tree(name, order)`, `open_tree(name)`, `tree(name, order)`
(open or create), `rename_tree`, `drop_tree`, `list_trees`, `format_version`, `poison`,
`close`. Tree names are unique: `create_tree` and `rename_tree` onto a taken name return
`ApiError::TreeExists`. A tree records its key encoding, and `open_tree` with a key type
of another encoding returns `ApiError::IncompatibleKeyType`; the value type is not
recorded or checked.

**`Tree<K, V>`**: `put`, `get`, `contains_key`, `delete` (returns whether the key was present),
`txn`, `range(start, end)` (half-open; empty if `end <= start`), `range_from(start)`, `len` (counts the leaves,
O(n)), `is_empty`.

**`WriteTxn<K, V>`**: `insert`, `delete`, `commit`. Operations are buffered and applied to
the tree's state at commit time; a `delete` of a key absent then does nothing. Commit
retries up to 10 times on conflict, then returns `ApiError::TxnAborted`. A transaction
that changes nothing writes nothing.

**Codecs.** Keys and values are stored through `KeyCodec` and `ValueCodec`, implemented
for `u64`, `i64`, `String`, and `Vec<u8>`; implement `ValueCodec` for your own value types.
`KeyCodec` is sealed: keys are compared as encoded bytes, so each key encoding must
preserve order and is recorded with the tree. For another key type, encode it to an
order-preserving `Vec<u8>` yourself. `KeyEncodingId` is `#[non_exhaustive]`.
`decode` returns `DecodeError`, which wraps the codec's own error
(`DecodeError::new(e)`); callers receive it as `ApiError::Decode` and can recover the
original with `get_ref().downcast_ref::<E>()`. `encode` cannot fail: if serializing a
value can, serialize it before the write and store a `Vec<u8>`.

**`ApiError`** is `#[non_exhaustive]`: later releases may add variants, so a `match` on it
needs a wildcard arm. Errors a caller can act on have their own variants: `TreeNotFound`,
`TreeExists`, `IncompatibleKeyType`, `Locked`, `IncompatibleFormat` (another format version,
page size, or a format feature this build does not support), `Corruption`, `KeyTooLarge`, `EntryTooLarge`, `InvalidOrder`, `TxnAborted`,
`TreeDropped`, `InUse`, `Poisoned`, `Decode`, and `Io` (keeping the `io::Error` and its
kind). `Internal` means a bug.

**Handles.** Every handle to a tree (each `open_tree` or `create_tree` result) shares one
committed root, so handles see each other's writes and their commits conflict and retry
rather than overwrite each other.

**Dropping a tree.** After `db.drop_tree(name)`, operations on that tree's handles return
`ApiError::TreeDropped`. `drop_tree` waits for writes in progress on the tree; a `RangeIter`
created before the drop can still be read to the end.

**Closing.** `Db` and every `Tree` share the open database, which closes when the last of
them is dropped: it writes the freelist snapshot and releases the file lock. A `Tree` keeps
working after the `Db` is dropped. Commits are durable when they return, so closing only
affects the snapshot (a hint for the next open) and the lock. `db.close()` closes explicitly
and returns snapshot errors that `drop` can only log; it returns `ApiError::InUse` if other
handles are still alive.

**Fail-stop.** If a commit's `fdatasync` or metadata write fails, or the manifest write
of `create_tree`, `rename_tree` or `drop_tree`, the database stops: that operation and every
later operation on every handle return `ApiError::Poisoned` until the database is reopened,
which recovers the last durable state. `close` then writes no snapshot and returns
`Poisoned` too. `db.poison(reason)` stops it the same way on request.
There is no flush call; commits are durable when they return.

---

## Concurrency

**Writers.** A commit pins the epoch, loads the tree's committed `(root, height, txn_id)`
word, applies its changes to COW copies, and publishes the new root with `compare_exchange`
on an `AtomicU128`. If another writer published first, it replays on the new root and
retries.
The monotonic `txn_id` makes the CAS ABA-safe.

**Readers.** A reader pins the current epoch, then reads the root and walks an immutable
snapshot; it never blocks writers. Writers retire replaced pages with the commit epoch, and
a page is freed only when no reader pinned before that epoch is still pinned. Pins are re-entrant: a `get` or `put` on any
tree of the same database, issued inside a `RangeIter` loop on the same thread (e.g. looking
up a related key in another tree), keeps the iterator's snapshot protected. Pin and unpin
are lock-free: one CAS and a fence on a reader slot.

---

## Durability

A commit (1) publishes the new root by CAS, visible to in-process readers at once;
(2) `fdatasync`s the new node pages; (3) writes metadata to the A/B slot not written last,
unless a newer commit on the tree already wrote its own; (4) `fdatasync`s again. A crash before step 4 completes leaves either the
previous commit or, if the metadata reached disk intact, the new one. A failed `fdatasync`
is not retried; the database fails stop (see *API*).

Concurrent commits share their syncs: at most one `fdatasync` runs at a time, and the
commits that arrive while it runs share the next one, so syncs per second are bounded by
the disk rather than by the number of writers. Each commit still returns only after a sync
that started after its own writes. A failed sync fails every commit it covered.

If the metadata write is torn, that slot fails its CRC and the tree cannot be opened (by
design, see [ROADMAP.md](ROADMAP.md#known-limitations)); other trees are unaffected.

Allocator state is not written on commit; it is restored on open (below).

---

## On-disk layout and recovery

```
<dir>/
  data.db            # superblock (page 0), tree nodes, metadata slots
  manifest.log       # CRC-framed tree lifecycle log: CreateTree, RenameTree, DeleteTree
  freelist.snapshot  # freelist hint: written on clean close, deleted on open
  db.lock            # exclusive flock, held until the last handle is dropped
```

`Db::open`:

1. Takes the `db.lock` flock and validates the superblock (magic `SUPR`, version, CRC-32C,
   page size 4096, no unknown incompatible feature flags).
2. Replays the manifest into the catalog.
3. Reads each tree's root and height from its newer A/B metadata slot.
4. Restores the page allocator:
   - High-water mark ≥ the data file length in pages. Node pages are flushed before
     metadata, so every committed page lies inside the file.
   - Freelist from `freelist.snapshot` if it verifies (magic `FLS1`, version, exact length,
     CRC-32C) and its page IDs are valid (not reserved, below the high-water mark, unique,
     not metadata pages).
   - Otherwise rebuilt: every page not reachable from a committed root and not a metadata
     page is free. A tree that cannot be walked fails the open with a corruption error. A
     tree with unreadable metadata is skipped: its pages become free and the tree is lost.
   - The snapshot is deleted (and the directory fsynced) before any allocation, so a stale
     snapshot cannot survive a later crash.

Details in [ARCHITECTURE.md](ARCHITECTURE.md).

---

## Source layout

```
src/
  api.rs, api/        # Db, Tree<K,V>, WriteTxn, RangeIter, ApiError
  tree_spec.rs        # TreeId, KeyEncodingId (shared by all layers)
  codec.rs, codec/    # KeyCodec/ValueCodec, bincode node codec
  database.rs, database/  # Database, recovery, catalog, manifest, metadata, superblock, gate
  bplustree/          # search, insert, delete, CAS commit, WriteTransaction, iterator
  storage.rs, storage/    # PageStorage, NodeStorage, FilePageStorage, page cache, EpochManager
  page.rs, page/      # slotted leaf and internal page layouts
  keyfmt.rs, keyfmt/  # on-page key formats (raw)
  layout.rs           # PAGE_SIZE
examples/             # bytes_api, typed_api, concurrent_web_store, example
benches/              # insert, contention, epoch, metrics, durable_writers (Criterion)
```

Layers, bottom to top: page → storage → bplustree → database → api.

---

## Design trade-offs

- **COW**: each write copies the leaf and its ancestors; readers never block. Same as
  LMDB, BoltDB, redb.
- **No sibling pointers**: under COW a copied leaf gets a new page ID, which would
  invalidate its neighbour's pointer. Range scans use a parent stack instead.
- **Physical fullness**: large entries can fill a page before the tree order is reached, so
  splits are driven by bytes. Entries are capped at 2036 bytes (`MAX_ENTRY_PAYLOAD`) so two
  always fit in a leaf, and keys at 1348 bytes (`MAX_KEY_LEN`) so a full internal node
  holds the three keys a split needs. Orders below 3 (`MIN_ORDER`) are rejected for the
  same reason.

### When to use it

"Embedded" means in-process, not embedded devices. The target is **server-side software
holding many independent datasets in one process**, where writes to one dataset should not
wait for another:

- multi-tenant services (a tree per tenant);
- per-session or per-entity state (workflow runs, game matches, devices on a gateway);
- metadata stores inside infrastructure software (volumes, topics, jobs);
- read-heavy configuration stores needing consistent snapshots.

Assumed: moderate write rates, data on one machine, SSD, stable power.

### When not to use it

- **Hard real-time**: commit latency includes variable `fdatasync` time and retries.
- **Small edge devices**: COW rewrites whole 4 KB pages (flash wear); frequent power loss
  means frequent slow recoveries.
- **Write-heavy ingestion**: an LSM engine (RocksDB) is the better fit.
- **Heavy contention on one tree**: conflicting writers redo their work.
- **Bulk loads and values over ~2 KB**: no bulk-load path or overflow pages yet.
- **Transactions across trees**: not supported yet.

For general-purpose embedded storage use SQLite; for read-heavy single-writer key-value
storage, LMDB or redb.

---

## Gotchas

- Key codecs must preserve order, or range scans return wrong results.
- Keys over 1348 bytes are rejected with `ApiError::KeyTooLarge`, and entries (key + value)
  over 2036 bytes (`MAX_ENTRY_PAYLOAD`) with `ApiError::EntryTooLarge`. Near the key limit an
  internal node holds only three keys, so the tree gets deep: keep keys short.
- `create_tree` rejects orders below 3 with `ApiError::InvalidOrder`.
- The database stays open, and locked, while any handle is alive, including a `Tree`
  kept by a background thread after the `Db` is dropped.
- `len()` is not stored: it walks the tree, reading every node once. Avoid calling it in
  a hot loop on a large tree; `is_empty()` is cheap.
- Heavy contention on one tree can make a commit exhaust its retries
  (`ApiError::TxnAborted`); retry it.
- A `RangeIter` shows the tree as of its creation, not later writes. A `put` inside the
  loop is a separate commit, so read-modify-write based on iterator values can lose a
  concurrent update to the same key. Prefer staging changes in a `WriteTxn` and
  committing after the loop.

---

## Roadmap

Known limitations and later phases are in [ROADMAP.md](ROADMAP.md). Feature
ideas not yet scheduled:

- Prefix-compressed keys with restart points.
- Bulk-load path (sorted input, leaves filled left to right, internal nodes built bottom-up).
- Overflow pages for large values.
- Fuzz testing of operation sequences against tree invariants.
- Page size chosen when a database is created (the superblock records it, and open
  already refuses a size other than 4096).
- Deferred value compaction in leaves (today it runs on every delete).

---

## License

Dual-licensed under MIT or Apache-2.0.

## Contact

Paris Mesidis — pmesidis@gmail.com
