//! Embedded database façade.
//!
//! `Db::open` initialises a `Database` and exposes `create_tree` / `open_tree`
//! to obtain typed [`Tree`] handles. All storage details are encapsulated inside
//! the `Database` layer — this module never touches storage types directly.

use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;

use crate::api::ApiError;
use crate::bplustree::iterator::BPlusTreeIter;
use crate::bplustree::transaction::{TxnStatus, WriteTransaction};
use crate::bplustree::tree::{CommitError, SharedBPlusTree, TreeError};
use crate::codec::kv::{KeyCodec, ValueCodec};
use crate::database::gate::{WriteGate, WriteGuard};
use crate::database::{self, Database, DatabaseError};
use crate::keyfmt::KeyFormat;
use crate::keyfmt::raw::RawFormat;
use crate::storage::file_page_storage::FilePageStorage;
use crate::storage::paged_node_storage::PagedNodeStorage;

type InnerTree = SharedBPlusTree<PagedNodeStorage<FilePageStorage>, FilePageStorage>;

/// Handle for managing the trees of an open database.
///
/// `Db` creates, opens, renames, drops, and lists trees; a [`Tree`] reads and
/// writes one tree. Both are handles to the same open database, and it stays
/// open while `Db` or any `Tree` exists: dropping the `Db` (letting it go out
/// of scope) releases only this handle, so existing trees keep working but no
/// trees can be opened or created. When the last handle is dropped the
/// database closes: it writes its freelist snapshot and releases its file
/// lock. [`Db::close`] closes explicitly and reports errors that dropping can
/// only log.
///
/// A `Tree` kept elsewhere, such as by a background thread, therefore keeps
/// the database open and its directory locked.
pub struct Db {
    database: Arc<Database<FilePageStorage>>,
}

impl Db {
    /// Opens (or creates) the database rooted at `dir`.
    ///
    /// The directory must already exist. On first open the data file and
    /// manifest are created automatically.
    ///
    /// # Errors
    ///
    /// [`ApiError::Locked`] if another process has it open,
    /// [`ApiError::IncompatibleFormat`] if another build wrote it,
    /// [`ApiError::Corruption`] if the superblock, manifest or a tree fails
    /// validation, and [`ApiError::Io`] otherwise (e.g. a missing directory).
    pub fn open<P: AsRef<Path>>(dir: P) -> Result<Self, ApiError> {
        let db = database::open::<FilePageStorage, _>(dir)?;
        Ok(Self {
            database: Arc::new(db),
        })
    }

    /// Creates a new named tree and returns a typed handle.
    ///
    /// # Errors
    ///
    /// [`ApiError::TreeExists`] if the name is taken,
    /// [`ApiError::InvalidOrder`] if `order` is below [`MIN_ORDER`](crate::api::MIN_ORDER),
    /// [`ApiError::Poisoned`] after a fatal error (a failed manifest write
    /// here is one), and [`ApiError::Io`].
    pub fn create_tree<K, V>(&self, name: &str, order: u64) -> Result<Tree<K, V>, ApiError>
    where
        // Trait Delegation: the caller's K/V types must implement KeyCodec/ValueCodec
        K: KeyCodec,
        V: ValueCodec,
    {
        let key_format = KeyFormat::Raw(RawFormat);
        let tree_meta = self
            .database
            .create_tree(name, K::ENCODING, key_format, order)?;
        let open = self.database.open_tree(&tree_meta)?;
        Ok(Tree {
            inner: open.tree,
            gate: open.gate,
            database: Arc::clone(&self.database),
            _k: PhantomData,
            _v: PhantomData,
        })
    }

    /// Opens an existing named tree from the catalog. The value type is not
    /// recorded, so it cannot be checked.
    ///
    /// # Errors
    ///
    /// [`ApiError::TreeNotFound`] if no tree has this name,
    /// [`ApiError::IncompatibleKeyType`] if `K` encodes keys differently from
    /// the type the tree was created with, [`ApiError::Corruption`] if its
    /// metadata is unreadable, and [`ApiError::Poisoned`] after a fatal error.
    pub fn open_tree<K, V>(&self, name: &str) -> Result<Tree<K, V>, ApiError>
    where
        K: KeyCodec,
        V: ValueCodec,
    {
        let tree_meta = self.database.tree_meta_by_name(name)?;
        if tree_meta.key_encoding != K::ENCODING {
            return Err(ApiError::IncompatibleKeyType {
                expected: tree_meta.key_encoding,
            });
        }
        let open = self.database.open_tree(&tree_meta)?;
        Ok(Tree {
            inner: open.tree,
            gate: open.gate,
            database: Arc::clone(&self.database),
            _k: PhantomData,
            _v: PhantomData,
        })
    }

    /// Opens an existing tree, or creates one with the given `order` if no
    /// tree has this name. It never creates a tree in place of one that exists.
    ///
    /// # Errors
    ///
    /// Those of [`open_tree`](Self::open_tree) other than
    /// [`ApiError::TreeNotFound`], and those of
    /// [`create_tree`](Self::create_tree).
    pub fn tree<K, V>(&self, name: &str, order: u64) -> Result<Tree<K, V>, ApiError>
    where
        K: KeyCodec,
        V: ValueCodec,
    {
        loop {
            match self.open_tree(name) {
                Err(ApiError::TreeNotFound(_)) => match self.create_tree(name, order) {
                    // Created by another thread since the open: loop to open it.
                    Err(ApiError::TreeExists(_)) => {}
                    created => return created,
                },
                opened => return opened,
            }
        }
    }

    /// Renames an existing tree from `old_name` to `new_name`.
    ///
    /// The change is recorded durably in the manifest log. After this call,
    /// [`open_tree`](Self::open_tree) with `old_name` will fail and `new_name`
    /// must be used instead. Renaming a tree to its own name does nothing.
    ///
    /// # Errors
    ///
    /// [`ApiError::TreeNotFound`] if no tree is named `old_name`,
    /// [`ApiError::TreeExists`] if another tree is named `new_name`, and
    /// [`ApiError::Poisoned`] after a fatal error (a failed manifest write
    /// here is one).
    pub fn rename_tree(&self, old_name: &str, new_name: &str) -> Result<(), ApiError> {
        let meta = self.database.tree_meta_by_name(old_name)?;
        self.database
            .rename_tree(meta.id, new_name)
            .map_err(|e| with_tree_name(e, old_name))
    }

    /// Stops the database (fail-stop), for a client that hit an unrecoverable
    /// error and wants every handle on every thread to stop.
    ///
    /// Afterwards every operation on every handle returns
    /// [`ApiError::Poisoned`] with `reason`, and no freelist snapshot is
    /// written at close. Writes in flight on other threads finish first:
    /// once this returns, nothing more is written. Commits that already
    /// returned are durable; reopening the database recovers them.
    pub fn poison(&self, reason: &str) {
        self.database
            .poison_and_wait(format!("poisoned by the client: {reason}"));
    }

    /// Removes a tree from the catalog.
    ///
    /// The deletion is recorded durably in the manifest log. After this call,
    /// [`open_tree`](Self::open_tree) with `name` will fail.
    ///
    /// # Errors
    ///
    /// [`ApiError::TreeNotFound`] if no tree has this name,
    /// [`ApiError::Corruption`] if its metadata is unreadable (its pages cannot
    /// be found, so nothing is changed), [`ApiError::Poisoned`] after a fatal
    /// error (a failed manifest write here is one), and [`ApiError::Io`].
    pub fn drop_tree(&self, name: &str) -> Result<(), ApiError> {
        let meta = self.database.tree_meta_by_name(name)?;
        self.database
            .drop_tree(meta.id)
            .map_err(|e| with_tree_name(e, name))
    }

    /// Returns the names of all trees currently in the catalog.
    #[must_use]
    pub fn list_trees(&self) -> Vec<String> {
        self.database.list_trees()
    }

    /// Returns the on-disk format version read from the superblock.
    #[must_use]
    pub fn format_version(&self) -> u32 {
        self.database.format_version()
    }

    /// Closes the database if this is its last handle, returning any error
    /// from writing the freelist snapshot.
    ///
    /// Committed writes are already durable; closing only writes the snapshot
    /// (a hint that speeds up the next open) and releases the file lock.
    /// Dropping the last handle does the same but can only log a snapshot
    /// error.
    ///
    /// # Errors
    ///
    /// [`ApiError::InUse`] if other handles ([`Tree`]s) are still alive: the
    /// database stays open, and closes when the last of them is dropped.
    /// [`ApiError::Poisoned`] if it is poisoned: it closes without the
    /// snapshot. [`ApiError::Io`] if writing the snapshot fails.
    pub fn close(self) -> Result<(), ApiError> {
        match Arc::try_unwrap(self.database) {
            Ok(database) => {
                let result = database.checkpoint_freelist().map_err(ApiError::from);
                database.skip_snapshot_on_drop();
                result
            }
            Err(_still_shared) => Err(ApiError::InUse),
        }
    }

    /// Returns the id of tree `name`; for testing only.
    #[cfg(test)]
    pub(crate) fn tree_id(&self, name: &str) -> u64 {
        self.database.tree_id(name)
    }

    /// Returns the pages retired but not yet freed; for testing only.
    #[cfg(test)]
    pub(crate) fn deferred_pages(&self) -> Vec<u64> {
        self.database.deferred_pages()
    }

    /// Makes every later `fdatasync` fail; for testing only.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn inject_flush_failure(&self) {
        self.database.inject_flush_failure();
    }

    /// Makes every later manifest fsync fail; for testing only.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn inject_manifest_failure(&self) {
        self.database.inject_manifest_failure();
    }

    /// Returns the metadata slot pages of tree `name`; for testing only.
    #[cfg(test)]
    pub(crate) fn meta_pages(&self, name: &str) -> (u64, u64) {
        self.database.meta_pages(name)
    }

    /// Drops the handle the way a crash would: the freelist snapshot is never
    /// written, even when the last handle goes. Committed data is already
    /// durable. The database (and its lock) is released once every [`Tree`]
    /// handle is dropped too, so tests can reopen the directory in-process.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn simulate_crash(self) {
        self.database.skip_snapshot_on_drop();
    }
}

// ---------------------------------------------------------------------------
// Tree<K, V>
// ---------------------------------------------------------------------------

/// Typed handle to a single B+ tree inside a [`Db`].
pub struct Tree<K, V>
where
    K: KeyCodec,
    V: ValueCodec,
{
    inner: InnerTree,
    /// Keeps the database open (and its file lock held) while this handle
    /// exists, and is poisoned through it after a fatal error.
    database: Arc<Database<FilePageStorage>>,
    /// Shared by every handle to this tree; closed by `Db::drop_tree`.
    gate: Arc<WriteGate>,
    _k: PhantomData<fn() -> K>,
    _v: PhantomData<fn() -> V>,
}

impl<K, V> Tree<K, V>
where
    K: KeyCodec,
    V: ValueCodec,
{
    /// Enters the tree's write gate for one write; hold the returned guard
    /// until the write has committed. Fails once the tree is dropped.
    fn begin_write(&self) -> Result<WriteGuard<'_>, ApiError> {
        self.database.check_poisoned()?;
        self.gate.enter().map_err(|_| self.closed_error())
    }

    /// Fails if the database is poisoned or the tree has been dropped.
    fn check_open(&self) -> Result<(), ApiError> {
        self.database.check_poisoned()?;
        if self.gate.is_closed() {
            return Err(self.closed_error());
        }
        Ok(())
    }

    /// Why the gate is closed: `Db::poison` (which closes every gate), or
    /// `drop_tree`.
    fn closed_error(&self) -> ApiError {
        match self.database.check_poisoned() {
            Err(poisoned) => poisoned.into(),
            Ok(()) => ApiError::TreeDropped,
        }
    }

    /// Commits `txn`, returning how many of its deletes removed a key. A commit
    /// that published its root but could not make it durable poisons the
    /// database (fail-stop).
    fn commit(&self, mut txn: WriteTransaction) -> Result<usize, ApiError> {
        match txn.commit(&self.inner) {
            Ok(TxnStatus::Committed { deleted }) => Ok(deleted),
            Ok(TxnStatus::Aborted) => Err(ApiError::TxnAborted),
            Err(TreeError::Commit(CommitError::NotDurable(cause))) => {
                self.database.poison(cause);
                // Carries the first cause, which may be another thread's.
                Err(self.database.check_poisoned().unwrap_err().into())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Inserts or replaces the value for `key`.
    ///
    /// # Errors
    ///
    /// [`ApiError::KeyTooLarge`] or [`ApiError::EntryTooLarge`] (nothing is
    /// written), and
    /// [`ApiError::TxnAborted`] if concurrent commits on this tree exhaust the
    /// retries; [`ApiError::Poisoned`] after a fatal error, including a failed
    /// sync of this commit; [`ApiError::TreeDropped`] after `drop_tree`;
    /// [`ApiError::Corruption`] or [`ApiError::Io`] reading the tree.
    pub fn put(&self, key: &K, value: &V) -> Result<(), ApiError> {
        let _write = self.begin_write()?;
        let mut txn = WriteTransaction::new(self.inner.clone());
        txn.insert(key.encode(), value.encode());
        self.commit(txn).map(|_| ())
    }

    /// Returns the value for `key`, or `None` if the key is absent.
    ///
    /// # Errors
    ///
    /// [`ApiError::Decode`] if the stored value does not decode as `V`, and
    /// [`ApiError::TreeDropped`] after `drop_tree`, [`ApiError::Poisoned`] after
    /// a fatal error, [`ApiError::Corruption`] if a page fails validation, and
    /// [`ApiError::Io`] on a read failure.
    pub fn get(&self, key: &K) -> Result<Option<V>, ApiError> {
        self.check_open()?;
        let kb = key.encode();
        match self.inner.search(kb)? {
            Some(bytes) => Ok(Some(V::decode(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Returns `true` if `key` exists in the tree, without decoding the value.
    ///
    /// # Errors
    ///
    /// [`ApiError::TreeDropped`] after `drop_tree`, [`ApiError::Poisoned`] after
    /// a fatal error, [`ApiError::Corruption`] if a page fails validation, and
    /// [`ApiError::Io`] on a read failure.
    pub fn contains_key(&self, key: &K) -> Result<bool, ApiError> {
        self.check_open()?;
        let kb = key.encode();
        Ok(self.inner.contains_key(kb)?)
    }

    /// Deletes the value for `key`. Returns whether the key was present; deleting
    /// an absent key is not an error and writes nothing.
    ///
    /// # Errors
    ///
    /// [`ApiError::TxnAborted`] if concurrent commits on this tree exhaust the
    /// retries; [`ApiError::Poisoned`] after a fatal error, including a failed
    /// sync of this commit; [`ApiError::TreeDropped`] after `drop_tree`;
    /// [`ApiError::Corruption`] or [`ApiError::Io`] reading the tree.
    pub fn delete(&self, key: &K) -> Result<bool, ApiError> {
        let _write = self.begin_write()?;
        let mut txn = WriteTransaction::new(self.inner.clone());
        txn.delete(key.encode());
        Ok(self.commit(txn)? > 0)
    }

    /// Starts a batched write transaction.
    #[must_use]
    pub fn txn(&self) -> WriteTxn<'_, K, V> {
        WriteTxn {
            inner: WriteTransaction::new(self.inner.clone()),
            tree: self,
        }
    }

    /// Returns a forward range iterator from `start` (inclusive) to `end`
    /// (exclusive).
    ///
    /// # Errors
    ///
    /// [`ApiError::TreeDropped`] after `drop_tree`, [`ApiError::Poisoned`] after
    /// a fatal error, [`ApiError::Corruption`] if a page fails validation, and
    /// [`ApiError::Io`] on a read failure.
    /// Later read errors come from the iterator, which then ends.
    pub fn range(&self, start: &K, end: &K) -> Result<RangeIter<'_, K, V>, ApiError> {
        self.check_open()?;
        let start_bytes = start.encode();
        let end_bytes = end.encode();
        let inner = self.inner.search_range(&start_bytes, Some(&end_bytes))?;
        Ok(RangeIter {
            inner,
            _k: PhantomData,
            _v: PhantomData,
        })
    }

    /// Returns a forward range iterator from `start` (inclusive) to the end
    /// of the tree.
    ///
    /// # Errors
    ///
    /// As [`range`](Self::range).
    pub fn range_from(&self, start: &K) -> Result<RangeIter<'_, K, V>, ApiError> {
        self.check_open()?;
        let start_bytes = start.encode();
        let inner = self.inner.search_range(&start_bytes, None)?;
        Ok(RangeIter {
            inner,
            _k: PhantomData,
            _v: PhantomData,
        })
    }

    /// Returns the number of entries in the tree's latest committed version.
    ///
    /// The count is not stored: this walks the tree and sums the key counts of
    /// its leaves, reading every node once (O(n), no entry is decoded). The
    /// result is exact for one version, the one a scan started now would see.
    ///
    /// # Errors
    ///
    /// [`ApiError::TreeDropped`] after `drop_tree`, [`ApiError::Poisoned`] after
    /// a fatal error, [`ApiError::Corruption`] if a page fails validation, and
    /// [`ApiError::Io`] on a read failure.
    pub fn len(&self) -> Result<u64, ApiError> {
        self.check_open()?;
        Ok(self.inner.count_entries()?)
    }

    /// Returns `true` if the tree's latest committed version has no entries.
    /// Reads about one node per level, not the whole tree.
    ///
    /// # Errors
    ///
    /// [`ApiError::TreeDropped`] after `drop_tree`, [`ApiError::Poisoned`] after
    /// a fatal error, [`ApiError::Corruption`] if a page fails validation, and
    /// [`ApiError::Io`] on a read failure.
    pub fn is_empty(&self) -> Result<bool, ApiError> {
        self.check_open()?;
        Ok(self.inner.is_empty()?)
    }

    /// Returns the current height of the tree (1 = single leaf); for tests and
    /// benchmarks only.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    #[must_use]
    pub fn height(&self) -> u64 {
        self.inner.get_height()
    }
}

// ---------------------------------------------------------------------------
// WriteTxn
// ---------------------------------------------------------------------------

/// Batched write transaction with optimistic CAS commit.
pub struct WriteTxn<'t, K, V>
where
    K: KeyCodec,
    V: ValueCodec,
{
    inner: WriteTransaction,
    tree: &'t Tree<K, V>,
}

impl<K, V> WriteTxn<'_, K, V>
where
    K: KeyCodec,
    V: ValueCodec,
{
    /// Stages an insert of `key` → `value`.
    pub fn insert(&mut self, key: &K, value: &V) {
        self.inner.insert(key.encode(), value.encode());
    }

    /// Stages a delete of `key`. If the key is absent when the transaction
    /// commits, the delete does nothing.
    pub fn delete(&mut self, key: &K) {
        self.inner.delete(key.encode());
    }

    /// Commits all staged operations atomically.
    ///
    /// # Errors
    ///
    /// [`ApiError::KeyTooLarge`] or [`ApiError::EntryTooLarge`] for a staged
    /// insert (nothing is written), and
    /// [`ApiError::TxnAborted`] if concurrent commits on this tree exhaust the
    /// retries; [`ApiError::Poisoned`] after a fatal error, including a failed
    /// sync of this commit; [`ApiError::TreeDropped`] after `drop_tree`;
    /// [`ApiError::Corruption`] or [`ApiError::Io`] reading the tree.
    pub fn commit(self) -> Result<(), ApiError> {
        let _write = self.tree.begin_write()?;
        self.tree.commit(self.inner).map(|_| ())
    }
}

/// Converts `e`, naming the tree in a not-found error: the database layer
/// looks trees up by id, and finds none only if the tree was dropped after the
/// caller resolved its name.
fn with_tree_name(e: DatabaseError, name: &str) -> ApiError {
    match e {
        DatabaseError::TreeNotFound(_) => ApiError::TreeNotFound(name.to_string()),
        e => e.into(),
    }
}

// ---------------------------------------------------------------------------
// RangeIter
// ---------------------------------------------------------------------------

type InnerNodeStorage = PagedNodeStorage<FilePageStorage>;

/// Typed forward-range iterator over `(K, V)` pairs.
///
/// Wraps a bytes-level `BPlusTreeIter` and decodes keys and values via
/// [`KeyCodec`] / [`ValueCodec`].
pub struct RangeIter<'t, K, V>
where
    K: KeyCodec,
    V: ValueCodec,
{
    inner: BPlusTreeIter<'t, InnerNodeStorage>,
    _k: PhantomData<fn() -> K>,
    _v: PhantomData<fn() -> V>,
}

impl<K, V> Iterator for RangeIter<'_, K, V>
where
    K: KeyCodec,
    V: ValueCodec,
{
    type Item = Result<(K, V), ApiError>;

    fn next(&mut self) -> Option<Self::Item> {
        let (key_bytes, val_bytes) = match self.inner.next()? {
            Ok(pair) => pair,
            Err(e) => return Some(Err(e.into())),
        };
        let key = match K::decode(&key_bytes) {
            Ok(k) => k,
            Err(e) => return Some(Err(e.into())),
        };
        let value = match V::decode(&val_bytes) {
            Ok(v) => v,
            Err(e) => return Some(Err(e.into())),
        };
        Some(Ok((key, value)))
    }
}
