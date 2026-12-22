# Architecture

Internal design of `bplus_store`: on-disk format, concurrency model, recovery, and the
trade-offs behind them. Open work is in [ROADMAP.md](ROADMAP.md).

## Design motivation

The goal is **concurrent readers with bounded, application-controlled memory**.

LMDB, the reference COW B-tree, reads through `mmap`: zero-copy, but the address space
grows with the database, page faults are invisible to the application, and the OS decides
the resident set. In containers with memory limits or multi-tenant hosts that is a poor fit.

`bplus_store` keeps LMDB's concurrency model and replaces the I/O model:

- **COW** pages give readers immutable snapshots; writers never disturb them.
- **Epoch-based reclamation** (as in crossbeam-epoch and RCU) decides when a replaced page
  can be reused.
- **`pread`/`pwrite` with a bounded page cache** fixes how much memory the engine uses.

The cost is a syscall per cache miss where `mmap` serves cached pages at memory speed.
B-tree access concentrates on the upper levels, which stay cached, so the overhead is
small except for full scans with poor locality.

| Engine | Readers vs writers | I/O | Memory control | WAL |
|--------|--------------------|-----|----------------|-----|
| SQLite | concurrent in WAL mode | pread/pwrite | application | yes |
| LMDB | non-blocking (COW + mmap) | mmap | OS | no |
| RocksDB | non-blocking (MVCC + LSM) | pread/pwrite, mmap | mixed | yes |
| **bplus_store** | **non-blocking (COW + epochs)** | **pread/pwrite** | **application** | **no** |

"Non-blocking" means readers never wait for writers. Pinning a reader is lock-free (see
*Epoch-based reclamation*).

Platform: Unix only (`flock`, `pread`/`pwrite` via `FileExt`).

---

## Layers

```
api          Db, Tree<K,V>, WriteTxn, RangeIter, ApiError           src/api.rs, src/api/
database     Database, recovery, Catalog, manifest, Metadata,       src/database.rs,
             Superblock, per-tree WriteGate                         src/database/
bplustree    BPlusTree, SharedBPlusTree, WriteTransaction,          src/bplustree/
             BPlusTreeIter, NodeView
storage      PageStorage, NodeStorage, FilePageStorage,             src/storage.rs,
             PagedNodeStorage (cache), EpochManager, MetadataManager src/storage/
page         LeafPage, InternalPage (slotted layouts)               src/page/
keyfmt       KeyBlockFormat, RawFormat                              src/keyfmt/
codec        KeyCodec/ValueCodec (API), node codecs                 src/codec/
tree_spec    TreeId, KeyEncodingId                                  src/tree_spec.rs
```

Intended order, bottom to top: page → storage → bplustree → database → api. In practice
`storage`, `bplustree`, and `database` share types in both directions (`NodeId`/`NodeView`
are defined in `bplustree` but used by `storage`; `Metadata` is defined in `database` but
used by `storage` and `bplustree`). `tree_spec` and the lower layers do not import from
`api`.

---

## On-disk format

```
<dir>/
  data.db            # superblock (page 0), tree nodes, metadata slots
  manifest.log       # tree lifecycle log
  freelist.snapshot  # freelist hint: written on clean close, deleted on open
  db.lock            # exclusive flock
```

All checksums are CRC-32C. Checksum offsets are derived with `offset_of!` and pinned by
compile-time assertions. `src/tests/format_golden.rs` writes each structure below with the
production code and compares it byte for byte with the layout described here.

### Superblock (page 0)

```
 0      4      8          16         24         32         40     44    48
 ┌──────┬──────┬──────────┬──────────┬──────────┬──────────┬──────┬─────┐
 │magic │vers  │ gen_id   │page_size │compat    │incompat  │crc32c│ pad │
 │"SUPR"│  2   │  u64     │  u64     │  u64     │  u64     │ u32  │ u32 │
 └──────┴──────┴──────────┴──────────┴──────────┴──────────┴──────┴─────┘
```

The CRC covers bytes 0..40. Magic, version, CRC, and page size are checked on every open;
any mismatch fails the open. The page size is checked after the CRC, so a damaged field
reports as corruption; a valid superblock with a size other than this build's 4096 is
refused, since its pages would be misread. `gen_id` is reserved (written as 1, not read).

`compat` and `incompat` are feature-flag words, one bit per optional format feature. A bit
is set only once the database uses its feature, and a bit's meaning is never reused. An
unknown `incompat` bit fails the open with `IncompatibleFormat`, naming the bits; unknown
`compat` bits are ignored. This build defines no bits in either word and writes both as 0.

### Manifest log

```
 ┌─────┬─────────┬───────────┬────────┐
 │ tag │ len(LE) │ payload   │ crc32c │
 │ 1 B │ 4 B     │ len bytes │ 4 B    │
 └─────┴─────────┴───────────┴────────┘
```

| Tag | Record | Payload |
|-----|--------|---------|
| 1 | `CreateTree` | id, name, metadata slot pages, key encoding, key format, encoding version, order, initial root/height/size |
| 2 | `DeleteTree` | id |
| 3 | `RenameTree` | id, new name |

On open the log is replayed into the catalog. A truncated trailing record (crash during
append) is skipped; a CRC mismatch on a complete record is corruption.

A log instead of a catalog page: appends are atomic without double-buffering a page, the
number of trees is not bounded by a page, and renames and deletes are small appends. Open
time grows with the number of records; a compaction into a single checkpoint record would
bound it.

Each record is appended and fsynced before the change it records takes effect in
memory. A failed append or fsync poisons the database (see *Fail-stop*): a partial
record would stop replay before every later one, and after a failed fsync a later one proves
nothing. `create_tree` writes the new tree's root leaf and both metadata slots, then
flushes the data file, before appending `CreateTree`, so a durable record never names
pages that are not on disk. Creating a database flushes the superblock and fsyncs the
directory, making `data.db` and `manifest.log` durable before `open` returns.

### Per-tree metadata (A/B slots)

```
root_node_id | tree_id | txn_id | height | order | size | crc32c
```

`size` is reserved: written as 0 and ignored on read (see *Entry count*).

Each metadata write goes to the other slot from the tree's previous write, leaving the
last record intact; open uses the slot with the higher `txn_id` and resumes alternation
from it. If one slot fails its CRC (a torn write, or damage after the fact), the tree
opens from the other.

That is safe because both records always name intact trees. A page a commit replaces is
still used by older records, so it stays allocated until no record that may be in a slot
after a crash points at it. Writes are numbered per tree; once every write up to `d` is
durable, the slots hold write `d - 1` or later, so a page replaced by commit `c` is freed
once write `d - 1` has `txn_id ≥ c` (and, as always, no reader can reach it). Freeing on
write `d` instead, as a single protected slot would, lets the next commit reuse pages the
older record uses; a crash before that commit's metadata write, then a damaged newest slot,
would open a corrupt tree. The cost is one commit's replaced pages (O(height)) held per
tree. The bookkeeping (`MetaWrites`: write numbers, durable mark, held pages) shares the
per-tree metadata mutex.

Open makes both slots of every tree hold its newest valid record (writing the other slot
if it differs or is bad, then one fsync), and a clean close copies each written tree's
record into its other slot and frees the held pages. Each session then starts with equal
slots, the freelist rebuild walks one root per tree, and nothing held is lost across a
restart. A database written by 1.0.x gets its slots made equal on the first open; writing
it with 1.0.x again drops the protection until the next open by a later version.

### Freelist snapshot (format v2)

```
 0      4      6      8          16     20     24
 ┌──────┬──────┬──────┬──────────┬──────┬──────┬──────────────────────┐
 │magic │vers  │ pad  │next_pid  │count │crc32c│ count × u64 page ids │
 │"FLS1"│  2   │      │  u64     │ u32  │ u32  │ (little-endian)      │
 └──────┴──────┴──────┴──────────┴──────┴──────┴──────────────────────┘
```

The CRC covers bytes 0..20 and all page-id bytes. Written on clean close without fsync or
atomic rename: it is a hint, and any missing, damaged, or stale snapshot leads to a
rebuild.

---

## Catalog

The catalog maps tree names to `TreeId` and each `TreeId` to its `TreeMeta` (metadata slot
pages, key encoding and format, order, and a cached root and height). It exists only in
memory and is rebuilt on open by replaying the manifest, then reconciled with each tree's
metadata slots, which are authoritative for root and height.

Tree names are unique. `create_tree` and `rename_tree` check the name, append their
record and update the catalog under the manifest lock, so concurrent creates and renames
cannot claim one name twice; `drop_tree` holds it until the catalog drops the name.

### Open trees

`Database` keeps a registry `TreeId → OpenTree`: one `SharedBPlusTree` (and so one
committed root) and one per-tree `WriteGate`. `open_tree` and `create_tree` return handles
to the existing entry, so every handle to a tree sees one root and commits through one CAS
word. Registration checks the catalog under the registry lock, which `drop_tree` also holds
while removing a tree, so a tree being dropped cannot be re-registered.

### Dropping a tree

0. Read the tree's metadata. If neither slot is readable, refuse with `DatabaseError::Corruption`
   and change nothing: only the metadata names the committed root, and the catalog's root
   (from the last open, or the manifest's initial root) has since been replaced, so its
   pages may belong to other trees.
1. Close the tree's gate and wait for its in-flight writes; later operations on its handles
   return `ApiError::TreeDropped`.
2. Append `DeleteTree` to the manifest and fsync (a failure poisons the database).
3. Remove the tree from the catalog and the registry.
4. Re-read the metadata (commits may have landed since step 0) and retire the node pages
   reachable from its root, and those the tree held for its other slot, through the epoch
   manager, like pages replaced by a commit, so
   an iterator already open on the tree reads its snapshot to the end. If neither slot is
   readable any more, the node pages are left allocated rather than guessed.
5. Free its two metadata pages (only the tree's own commits write them, and its gate is
   closed).

---

## Page layout

All pages are `PAGE_SIZE = 4096` bytes.

### Leaf page

```
 ┌────────┬───────────┬──────────┬──────┬─────────────────────┐
 │ header │ key block │ slot dir │ free │ ← value arena       │
 │  12 B  │           │          │      │                     │
 └────────┴───────────┴──────────┴──────┴─────────────────────┘
 0        12      keys_end   slots_end values_hi           4096
```

- Header: `kind u8 | keyfmt_id u8 | key_count u16 | key_block_len u16 | values_hi u16 |
  checksum u32`.
- Key block: `[u16 klen | key]...`, packed from the front.
- Slot directory: one `(val_off u16, val_len u16)` per entry.
- Value arena: grows down from the end. An update no larger than the old value is written
  in place; a larger one is appended and the slot repointed, leaving the old bytes dead.
  A split compacts the left page, which still holds the moved values.
- Before returning `PageFull`, an insert or update runs `compact_values()` (an update
  first drops its old value), so `PageFull` means the live entries do not fit, never
  that dead bytes fill the arena. A failed update keeps the old value.
- A leaf split needs at least 2 keys, so neither half is empty.

### Internal page

```
 ┌────────┬───────────┬────────────────────────┬──────┐
 │ header │ key block │ children (n+1) × u64   │ free │
 │  12 B  │           │                        │      │
 └────────┴───────────┴────────────────────────┴──────┘
```

Header: `kind u8 | keyfmt_id u8 | key_count u16 | key_block_len u16 | reserved u16 |
checksum u32`.

`checksum` sits at byte 8 in both node kinds (`PAGE_CHECKSUM_OFFSET`, pinned by
compile-time assertions), so a verifier can find it without knowing the kind. It is
reserved: written as 0 and not read. Node pages carry no checksum, as in LMDB and bbolt:
COW never makes a torn page reachable, so checksums would only detect media or
filesystem damage.

A page read from disk is checked for structure instead (`validate`, in `NoopNodeViewCodec::decode`):
a known key format, a key block of exactly `key_count` keys, and for a leaf, a slot
directory ending before the value arena and every value inside the page. A page that
fails is `ApiError::Corruption`; without the check some damage panicked in the page code,
and some let a write proceed on top of it. Pages already in the cache are not rechecked.

### Why slotted pages

Compared with packing `[klen|key|vlen|val]` records back to back:

- **Index access is O(1)**: a binary-search hit at index *i* reads `slots[i]` instead of
  scanning *i* variable-length records.
- **Keys are contiguous**, so a search touches only the key block, not value bytes.
- **Value updates don't shift other entries**: the new value goes to the arena.
- **Keys and values share one free region**, growing towards each other.

Cost: 4 bytes per entry for the slot, plus compaction logic.

---

## Copy-on-write

A write never modifies a committed page. It writes a new copy of the leaf, which means the
parent needs a new child pointer, so the parent is copied too, up to the root:

```
Before insert:                 After insert:
      [P5]                          [P9]        ← new root
     /    \                        /    \
  [P3]    [P4]                  [P3]    [P8]    ← new parent
  /  \    /  \                  /  \    /  \
[P1][P2][L1][L2]              [P1][P2][L1][L3]  ← new leaf

Retired: P5, P4, L2     New: P9, P8, L3
```

Publishing the root swaps P5 for P9 atomically. Readers that started earlier keep walking
P5 → P4 → L2 until they finish; the epoch manager keeps those pages from being reused.

Consequences:

- **No torn pages and no WAL.** Committed pages are never overwritten; the metadata write
  is the commit point.
- **Readers never wait for writers.**
- **Write amplification**: each commit writes O(height) pages, 3–4 for millions of keys.
- **Garbage**: each commit retires O(height) pages that must be reclaimed.

### Dirty pages within a transaction

Pages allocated by the current transaction are tracked in `dirty_pages`. Rewriting a dirty
page reuses its page ID (`write_node_view_at_offset`), so no new allocation is made and
propagation stops there: its parent already points at it. This is safe because no reader
can reach uncommitted pages.

### Write path

Each public operation pins the epoch once at its entry point; the `*_inner` helpers rely on
the caller's guard. For writes, `WriteTransaction::commit` pins around the whole replay of
staged operations and unpins before `try_commit`. Each attempt loads the base word after
pinning and takes the root and height from it; a transaction holds no snapshot between
`txn()` and `commit`, so its operations apply to the state committed at commit time.
Per insert:

1. Reject keys over `MAX_KEY_LEN` and entries over `MAX_ENTRY_PAYLOAD` (see *Physical
   fullness*).
2. Walk from the root to the leaf, recording `(page, child index)` per level.
3. Insert or replace in the leaf. On `PageFull`, split and retry from the new root; if the
   leaf exceeds `max_keys`, split and propagate.
4. Copy each ancestor with the new child pointer, recording replaced pages for
   reclamation. `propagate_split` also inserts the separator, splitting ancestors as
   needed and creating a new root when the path is exhausted.

### Physical fullness

Order (`max_keys`) and page bytes are independent limits; large values fill a page before
the order is reached.

| Condition | Handling |
|-----------|----------|
| `insert_at`/`replace_at` → `PageFull` | split leaf, retry from new root |
| `keys_len() > max_keys` | split leaf, propagate |
| `insert_separator_at` → `PageFull` | split internal node around the new separator, by bytes (`split_with_separator`) |
| borrow does not fit (the receiving node, or the parent's new separator, which can be much longer) | skip borrow, try merge; a borrow runs on copies and changes nothing unless every step fits |
| leaf merge would not fit (`can_merge_physically`) | skip merge |
| internal merge (separator included) exceeds `max_keys` or a page | skip merge; built on a copy, so the parent is unchanged |
| neither borrow nor merge possible | keep the node underfull |

A merge removes the separator and the absorbed sibling's pointer from the parent in one
step (`delete_separator`), then points the surviving child at the merged node.

Two limits make every split possible, both derived from the page layout:

- `MAX_ENTRY_PAYLOAD = leaf BUFFER_SIZE / 2 - per-entry overhead = 4084 / 2 - 6 = 2036`
  bytes, so two entries always fit in a leaf and every split yields two non-empty halves.
- `MAX_KEY_LEN = (internal BUFFER_SIZE - 4 × 8) / 3 - 2 = 1348` bytes, so a full internal
  node holds at least three separators with their `u16` length prefixes and four child
  pointers: a split moves the middle one up and keeps one on each side. Pinned by a
  compile-time assertion. A split for a separator that does not fit picks the promoted
  key by bytes, not count: with mixed key lengths a count split can leave one half too
  full for the new key. The promoted key is the first whose end reaches half the total,
  so each half holds at most half of a page plus one entry, which fits.
- For the same reason the order must be at least 3 (`MIN_ORDER`): a node splits when it
  holds more than `order - 1` keys. `create_tree` rejects smaller orders.

---

## Commit protocol

Each tree publishes `(root_id, height, txn_id)` as one `AtomicU128` word.

```
1. Pin the epoch, then load the committed word (Acquire).
2. Replay staged writes on COW copies from that word's root; unpin.
3. CAS the committed word (SeqCst), expecting the word loaded in step 1.
   ├─ success: fdatasync node pages → write metadata if newest (ordering guard) → fdatasync
   │           → advance epoch → hold replaced pages; retire those no slot can need (see
   │           A/B slots) → one pass reclaims pages no reader can see
   │           (any failure here: CommitError::NotDurable, see Fail-stop)
   └─ failure: retire speculative pages at epoch 0 → CommitError::RebaseRequired;
               WriteTransaction retries from the new root (MAX_COMMIT_RETRIES = 10)
```

- The new root is visible to in-process readers at step 3, before it is durable. The
  second `fdatasync` makes it durable: a crash before it leaves the previous commit, or the
  new one if its metadata reached disk intact. Pages written for a commit that did not
  become durable are unreachable; the next open's freelist rebuild frees them.
- `txn_id` increases on every commit, so a stale CAS can never match a reused value (no
  ABA). On targets without a native 128-bit CAS, `portable_atomic` falls back to a lock;
  x86-64 and AArch64 have one.
- `SeqCst` on the CAS is stronger than needed; it is off the hot path and keeps the
  ordering obvious.
- Optimistic commits suit low contention. Writers to the same tree that collide redo
  their work; writers to different trees never collide.

### Metadata ordering

The CAS orders publication, not the durability phase after it: writers on one tree make
their commits durable concurrently, and a commit delayed after its CAS (preemption,
fsync wake-up order) can reach its metadata write after a newer commit. Writing then
would replace the newer record with an older one, losing an acknowledged commit if a
crash followed.

A per-tree mutex holds `(txn_id, slot)` of the last metadata write. A commit writes its
record only if its `txn_id` is higher, into the other slot; otherwise it skips: the newer
record covers it, since that commit was built on it. The
final `fdatasync` makes the newer record durable either way, because it reached the page
cache before that flush started. The mutex is held for the one-page write, never across an
fsync; writers on different trees never share it.

Slots alternate per write rather than by `txn_id` parity: with skips, parity could send two
writes in a row to one slot, and a torn write would then destroy the last good record.

### Entry count

The entry count is not stored. A stored count would have to be published atomically with
the root, and the publish word has no room for it; kept beside the word, it would lag
behind the root, and racing commits on one tree would lose each other's updates. `len()`
instead pins an epoch, reads the root, and walks the tree, summing each leaf's `key_count`
header: one page read per node, no entry decoded, exact for that one version. `is_empty()`
stops at the first non-empty leaf.

### Group flush

Every tree shares one data file, and `fdatasync` works on the whole file: it makes
durable every write that reached the page cache before the call started.
`FilePageStorage::flush` lets one `fdatasync` serve many callers (leader/follower, as in
PostgreSQL's WAL flush). State behind one mutex: `requested` (tickets handed out),
`durable` (every ticket up to it is on disk), `flushing`, `failed`.

```
flush():
  ticket = ++requested                 (the caller's writes are already in the page cache)
  loop:
    durable >= ticket  → Ok            (an earlier sync covered it)
    failed             → Err
    flushing           → wait on the condvar
    else lead: flushing = true; target = requested; unlock
               fdatasync
               lock; flushing = false; durable = target (or failed = true); notify_all
```

- The leader reads `target` before its sync starts, so every ticket up to it belongs to
  a write the sync covers. A ticket taken during the sync may belong to a write the sync
  missed; that caller waits, and one sync then covers everyone who arrived meanwhile.
- At most one `fdatasync` is in flight. Syncs per second are bounded by the device, not
  by the number of writers; a larger batch costs no extra sync.
- Durability is unchanged: `flush` returns only after a sync that started after the
  caller's writes, so pages still reach disk before the metadata that points to them.
- Latency: a caller that arrives during a sync waits for it and then one more, at most
  about two sync times per `flush`. `bench_durable_writers` on btrfs/NVMe, commits/s:
  about 1,170 with 1 writer, 1,300 with 2, 2,100 with 4, 3,000 with 8.
- `durable` is checked before `failed`: a caller covered by an earlier successful sync
  returns `Ok` even if a later sync failed before it woke.

### Fail-stop

A commit stops the database on a failure after its CAS, and `create_tree`, `rename_tree`
and `drop_tree` on a failure to write or sync their manifest record (see *Manifest
log*); both use the same poison flag.

A failure after the CAS (either `fdatasync` or the metadata write) leaves a root that
readers may already see but that may not survive a restart. It cannot be rolled back
(a reader may have seen it, another commit may build on it) and the `fdatasync` cannot be
retried: after a failure the kernel may drop the dirty pages and report a later
`fdatasync` as successful (PostgreSQL "fsyncgate", 2018). So:

- `try_commit` returns `CommitError::NotDurable`. `WriteTransaction` retries only on
  `RebaseRequired`; any other error is returned without freeing the staged pages, which
  the published root may reference.
- `FilePageStorage::flush` fails permanently after its first failure, so a commit in
  flight on another tree cannot report success once the flag is set. A failed sync
  fails every caller it covered (see *Group flush*).
- The API poisons the database (`Database::poison`): it stores the cause, and
  `checkpoint_freelist` then refuses (from `Drop` and from `Db::close` alike), since the
  in-memory freelist may list pages the durable roots still use. Every
  operation on every handle checks the flag and returns `ApiError::Poisoned`; `open_tree`
  checks it under the registry lock that `poison` holds, so no tree opens afterwards.
  `poison` does not wait: the caller is itself inside a write, and in-flight writes on
  other trees fail at the sticky flush. Reopening runs recovery from the last durable
  metadata.
- `Db::poison` sets the same flag, then closes every tree's gate, waiting for in-flight
  writes. The gate's closed bit and in-flight count share one word, so a write either
  is counted before the close (and waited for) or sees it closed; a flag plus a separate
  counter would let a write slip in after the wait.

---

## Epoch-based reclamation

```
Writer                                Reader
                                      pin → epoch 5
commit: advance epoch → 6
        retire pages [A, B] at 6      (still walking the epoch-5 snapshot)
        reclaim ≤ oldest pinned (5)   → A, B kept
                                      unpin
next commit: no reader pinned
        reclaim ≤ current epoch       → A, B freed
```

- A reader pins the global epoch **before reading the root** and unpins when done. A root
  read before the pin is unprotected: a commit can retire and free its pages in between.
- A commit advances the epoch, then retires the pages it replaced at the new epoch, so
  they are always tagged later than any reader that could still see them.
- After each commit, and once more at close, pages retired at or before the oldest pinned
  epoch (the current epoch when no reader is pinned) are freed and evicted from the cache.

Registry: a lock-free array of reader slots, one per live guard, each an `AtomicU64` on its
own 128-byte line pair holding the pinned epoch or 0 (free). It grows by chunks of 64 slots,
never freed while the database is open, up to 262,144 guards alive at once.

- **Pin:** load the global epoch, claim a free slot with one CAS (starting at a per-thread
  hint, usually the slot the thread used last, so threads settle on distinct lines), then a
  `SeqCst` fence before the caller reads the root.
- **Unpin:** store 0 in the guard's slot, from whichever thread drops it. Guards borrow the
  epoch manager and name a slot, not a thread, so they and `RangeIter` are `Send`; no shared
  reference count is touched per pin.
- **Reclaim:** load the global epoch, `SeqCst` fence, then take the minimum over the pinned
  slots (the global epoch if none).

Why a reader never reaches a freed page: either the scan sees the reader's slot, and nothing
at or after its epoch is freed (anything retired before it was replaced by a commit the
reader's root load already sees); or the scan misses it, so the reader's fence follows the
reclaimer's and its root load sees every commit counted in the global epoch the reclaimer
read. That is why the reclaimer reads the global epoch before its fence and scan, not after.
The full argument is in `storage/epoch.rs`.

Pins are re-entrant. The registry is shared by all trees of a database, so a `get` or `put`
on any tree inside a `RangeIter` loop is a nested pin. It takes a second slot; the outer
slot keeps its older epoch, so the minimum still protects the outer snapshot and everything
newer the nested operation reads. This is LMDB's `MDB_NOTLS` model (a reader slot per read
transaction) rather than crossbeam-epoch's (a slot per thread with a thread-local depth,
which makes its guards `!Send`).

A long-lived reader delays reclamation of everything retired after it pinned.

---

## Storage

```
PageStorage    raw page I/O: read, write, allocate, free       FilePageStorage
NodeStorage    NodeView encode/decode over a PageStorage       PagedNodeStorage
```

The tree is generic over both traits; tests use an in-memory `PageStorage`.

### Page cache

`PagedNodeStorage` caches decoded `NodeView`s by page ID in a `quick_cache` CLOCK-Pro cache
(`DEFAULT_CACHE_CAPACITY` = 16,384 pages ≈ 64 MB; set with `from_parts_with_capacity`).

- A committed page never changes, so cache entries cannot go stale. `free_node` evicts a
  page before its ID can be reused.
- Reads that miss do a `pread` and populate the cache; writes populate it directly.
- **CLOCK-Pro** separates frequency from recency: internal nodes hit on every lookup stay
  resident while leaves touched once by a scan are evicted first. Plain LRU would let a
  large scan flush the hot internal nodes.
- `quick_cache` is sharded and readable concurrently; `lru::LruCache::get` needs
  `&mut self`, which would serialise readers.
- A hit costs ~78 ns more than a `HashMap` lookup; a miss costs a 2–10 µs `pread` on SSD.

Buffered I/O means hot pages are also in the kernel page cache. `O_DIRECT` would remove
the duplicate but loses read-ahead and needs aligned buffers; it only pays off when memory
is scarce and the working set exceeds this cache.

---

## Keys

**Key block format** (`KeyBlockFormat`): only `RawFormat` exists: `[u16 klen | key]...`.
`seek` builds a stack `SmallVec<[u16; 512]>` of key offsets in one pass, then binary
searches it: O(n) per search, dominated by that pass. Hot paths use a stack scratch buffer
(`SmallVec<[u8; 256]>`) for keys up to 256 bytes.

**Key codecs** (`KeyCodec`) turn typed keys into bytes:

| Encoding | Mapping |
|----------|---------|
| `BeU64` | big-endian `u64` |
| `BeI64` | sign bit flipped, then big-endian |
| `Utf8` | UTF-8 bytes |
| `RawBytes` | unchanged |

Codecs must preserve order: search and range scans compare bytes. `KeyCodec` is sealed
(a private supertrait implemented for the four types above), so every key encoding is one
of these, and the `KeyEncodingId` a tree records identifies its key type exactly.
`ValueCodec` is open.

`decode` on both traits returns `DecodeError`, a box around the codec's own error (like
`io::Error`), not `ApiError`: a codec can only report a decode failure. It is transparent:
`ApiError::Decode` displays `decode: ` and the codec's message, and the chain continues
with that error's own source.

---

## Open, recovery, and close

### Locking

`Db::open` takes an exclusive, non-blocking `flock` on `db.lock` before touching other
files; a second opener gets `DatabaseError::Locked`. The lock is a field of `Database` and is
released when it is dropped, after the last handle (`Db` or `Tree`). `flock` is advisory, as
in SQLite, LMDB, and RocksDB.

### Recovery

1. Validate the superblock.
2. Replay the manifest into the catalog.
3. Reconcile each tree with its newest valid metadata slot, and make both slots hold that
   record (one fsync for all trees). With one bad slot the tree opens from the other.
4. Restore the page allocator (`recover_page_allocator`), whose state is not persisted per
   commit:
   - **High-water mark** ≥ data file length in pages, so no existing page is handed out
     again.
   - **Freelist from the snapshot** if it passes magic, version, exact length, and CRC,
     and its IDs are valid: not reserved (below page 16), below the high-water mark,
     unique, and not metadata pages.
   - **Otherwise rebuilt**: walk every tree from its committed root; every page below the
     high-water mark that is neither reached nor a metadata page is free. Liveness is
     tracked in a bitmap (`PageBitmap`). An undecodable node, an out-of-range ID, or a page
     reached twice (two parents or a cycle) fails the open with
     `DatabaseError::Corruption`, before anything is written. A tree with both slots
     unreadable is not walked: the catalog only has its initial root, which commits have
     freed and another tree may now use. Its node pages become free and the tree is lost.
   - **Delete the snapshot** and fsync the directory before the first allocation, so a
     snapshot exists only after a clean close.

### Closing

`Db` and every `Tree` hold an `Arc<Database>`. Shutdown is `Database`'s `Drop`, which runs
when the last handle is dropped: it copies each written tree's metadata into its other
slot and fsyncs, frees the pages trees held for those slots and those still deferred by the
epoch manager, writes the freelist snapshot, then the lock file is released as its field drops. No handle
exists at that point, so no write can follow the snapshot and no reader is pinned; this
needs no gate. Freeing the deferred pages matters: pages retired while a reader was pinned
wait for a later commit's reclaim pass, and with a valid snapshot the next open does not
walk the trees to find them.

`Db::close(self)` uses `Arc::try_unwrap`: as the last handle it writes the snapshot itself,
returning any error (`Drop` can only log one), and skips the write in `Drop`; otherwise it
returns `ApiError::InUse` and the database closes with the remaining handles.

A tree's `WriteGate` (one `AtomicU64`: closed bit plus in-flight count, and a condition
variable) is the only gate. Writes hold it for the whole commit; `drop_tree` closes it and
waits for the in-flight count to drain. `Db::poison` closes every tree's gate.

---

## Space amplification

Measured by `bench_metrics` as directory size ÷ (key bytes + value bytes), with `u64` keys
and short string values, one `put` per entry:

| Entries | Height | Disk (KB) | Data (KB) | Space amp | Bytes/entry |
|---------|--------|-----------|-----------|-----------|-------------|
| 100 | 2 | 96 | 1.4 | 71× | 984 |
| 1,000 | 2 | 208 | 14.5 | 14× | 213 |
| 5,000 | 3 | 728 | 77.0 | 9.5× | 149 |
| 25,000 | 3 | 3,304 | 404.2 | 8.2× | 135 |

Small databases are dominated by fixed costs: 16 reserved pages (64 KB) and two metadata
pages per tree. For reference, typical
space amplification is 10–30× for LSM trees, 2–5× for in-place B-trees with a WAL, and
3–10× for COW B-trees such as LMDB.

Other contributors:

- Whole-page writes, even for small entries.
- O(height) page copies per commit.
- `data.db` never shrinks; freed pages are only reused.
- A single large `WriteTxn` frees the pages its own splits replace only after its one
  commit, so they take file space until then (17.6× for one 5,000-key transaction,
  against 9.5× for 5,000 single puts).

A bulk-load or merge-rebuild path for large sorted batches (pack leaves left to right,
build internal nodes bottom-up, CAS the new root) is estimated at ~129 pages and ~6.7× for
5,000 entries.

---

## Future directions

Scheduled phases are in ROADMAP. Design notes:

- **WAL.** Not needed for durability. Useful for replication (the commit stream to ship),
  one fsync per commit instead of two (group commit already shares syncs between
  commits, see *Group flush*), and recovering leaked pages without the full-tree walk.
- **Compaction.** Walk live pages, assign them contiguous IDs in a new file, swap files.
- **Replication.** Ship committed changes to followers that serve reads from local
  snapshots; ROADMAP Phase 3 plans this on a Raft-replicated log.
