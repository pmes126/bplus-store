//! Database layer: catalog, manifest, metadata, and superblock management.
//!
//! [`Database`] owns one [`PageStorage`] instance (via `Arc<S>`) shared between:
//! - `node_storage: PagedNodeStorage<S>` — pluggable node encoding strategy
//! - `meta_storage: Arc<S>` — raw page I/O for metadata slots and superblock
//!
//! Both point to the same `Arc<S>`, so page-allocation counters stay in sync.

pub mod catalog;
pub(crate) mod gate;
pub mod manifest;
pub mod metadata;
pub mod superblock;

use crate::bplustree::NodeView;
use crate::bplustree::tree::MIN_ORDER;
use crate::bplustree::tree::{BPlusTree, SharedBPlusTree};
use crate::database::catalog::{Catalog, TreeMeta};
use crate::database::gate::WriteGate;
use crate::database::manifest::ManifestRec;
use crate::database::manifest::reader::ManifestReader;
use crate::database::manifest::writer::ManifestWriter;
use crate::database::metadata::Metadata;
use crate::database::superblock::{
    SUPERBLOCK_MAGIC, SUPERBLOCK_VERSION, Superblock, read_freepages_snapshot,
    write_freepages_snapshot,
};
use crate::keyfmt::KeyFormat;
use crate::layout::PAGE_SIZE;
use crate::page::LeafPage;
use crate::storage::epoch::EpochManager;
use crate::storage::metadata_manager::MetadataManager;
use crate::storage::paged_node_storage::PagedNodeStorage;
use crate::storage::{NodeStorage, PageStorage};
use crate::tree_spec::{KeyEncodingId, TreeId};

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use thiserror::Error;
use zerocopy::AsBytes;

/// Errors that can occur during database operations.
#[derive(Debug, Error)]
pub enum DatabaseError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Storage(#[from] crate::storage::StorageError),
    /// No tree has this name.
    #[error("tree {0:?} not found")]
    TreeNotFound(String),
    /// `create_tree` or `rename_tree` named a tree that already exists.
    #[error("tree {0:?} already exists")]
    TreeExists(String),
    /// The database was written by an incompatible build (format version or
    /// page size).
    #[error("incompatible database format: {0}")]
    IncompatibleFormat(String),
    #[error("database is locked by another process")]
    Locked,
    #[error("database corruption: {0}")]
    Corruption(String),
    #[error("database poisoned: {0}")]
    Poisoned(String),
    #[error("invalid tree order {order}: must be at least {min}")]
    InvalidOrder { order: u64, min: u64 },
}

/// Page 0 is reserved for the superblock.
const SUPERBLOCK_PAGE: u64 = 0;

/// Holds all open state for a single database instance.
///
/// A single `Arc<S>` page-storage instance is shared between `node_storage`
/// (pluggable node encoding) and `meta_storage` (raw metadata / superblock I/O),
/// keeping page-allocation counters in sync.
pub struct Database<S: PageStorage + Send + Sync + 'static> {
    node_storage: Arc<PagedNodeStorage<S>>,
    meta_storage: Arc<S>,
    epoch_mgr: Arc<EpochManager>,
    manifest: Mutex<ManifestWriter>,
    catalog: RwLock<Catalog>,
    format_version: u32,
    base_path: std::path::PathBuf,
    /// Exclusive `flock` on `db.lock`, released when the `Database` is
    /// dropped, which happens when its last handle (`Db` or `Tree`) goes away.
    _lock_file: File,
    /// Whether dropping the `Database` writes the freelist snapshot. Cleared
    /// when `Db::close` has already written it, and by crash simulation.
    snapshot_on_drop: AtomicBool,
    /// Trees opened in this process, one entry per tree. Every handle to a tree
    /// shares its entry, so all of them see one committed root and their
    /// commits conflict through one CAS word.
    open_trees: Mutex<HashMap<TreeId, OpenTree<S>>>,
    /// Set by [`poison`](Self::poison) to the first fatal error. Never cleared:
    /// the database refuses every operation until it is reopened.
    poisoned: std::sync::OnceLock<String>,
}

/// A tree open in this process: the engine shared by all of its handles, and
/// the gate `drop_tree` closes to stop them.
pub struct OpenTree<S: PageStorage + Send + Sync + 'static> {
    /// The tree engine, shared by every handle.
    pub tree: SharedBPlusTree<PagedNodeStorage<S>, S>,
    /// Closed when the tree is dropped; handles then refuse operations.
    pub gate: Arc<WriteGate>,
}

impl<S: PageStorage + Send + Sync + 'static> Clone for OpenTree<S> {
    fn clone(&self) -> Self {
        Self {
            tree: self.tree.clone(),
            gate: Arc::clone(&self.gate),
        }
    }
}

impl<S: PageStorage + Send + Sync + 'static> Database<S> {
    // -----------------------------------------------------------------
    // Tree lifecycle
    // -----------------------------------------------------------------

    /// Creates a new named tree: writes an empty root leaf, seeds the A/B
    /// metadata pages, appends a manifest record, and updates the catalog.
    ///
    /// Fails with [`DatabaseError::TreeExists`] if the name is taken. The
    /// check, the record and the catalog update run under the manifest lock,
    /// so concurrent creates and renames cannot claim one name twice.
    pub fn create_tree(
        &self,
        name: &str,
        enc: KeyEncodingId,
        key_format: KeyFormat,
        order: u64,
    ) -> Result<TreeMeta, DatabaseError> {
        self.check_poisoned()?;
        if order < MIN_ORDER {
            return Err(DatabaseError::InvalidOrder {
                order,
                min: MIN_ORDER,
            });
        }
        let mut manifest = self.manifest.lock().unwrap();
        self.check_name_free(name)?;
        let id = Self::alloc_tree_id(name);

        // Allocate metadata page slots via the raw page storage.
        let meta_a = self.meta_storage.as_ref().allocate_page()?;
        let meta_b = self.meta_storage.as_ref().allocate_page()?;

        // Write an initial empty root leaf via the node storage.
        let root_view = NodeView::Leaf {
            page: LeafPage::new(key_format),
            page_id: None,
        };
        let root_id = self.node_storage.write_node_view(&root_view)?;

        // Seed both metadata pages.
        let init_meta = Metadata {
            root_node_id: root_id,
            id,
            txn_id: 1,
            height: 1,
            order,
            size: 0,
            checksum: 0,
        };
        MetadataManager::commit_metadata_with_object(
            self.meta_storage.as_ref(),
            meta_a,
            &init_meta,
        )
        .map_err(metadata_error)?;
        MetadataManager::commit_metadata_with_object(
            self.meta_storage.as_ref(),
            meta_b,
            &init_meta,
        )
        .map_err(metadata_error)?;

        // Append manifest record.
        let rec = ManifestRec::CreateTree {
            seq: 0,
            id,
            name: name.to_string(),
            key_format,
            key_encoding: enc,
            encoding_version: 1,
            meta_a,
            meta_b,
            order,
            root_id,
            height: 1,
            size: 0,
        };

        // Once the record is durable the tree exists after a crash, so its
        // root and metadata pages must be on disk first.
        self.meta_storage
            .flush()
            .map_err(|e| self.fail_stop(format!("flushing a new tree's pages: {e}")))?;
        let seq = self.append_manifest(&mut manifest, rec.clone())?;

        // Replay into catalog with the assigned sequence number.
        let mut committed = rec;
        if let ManifestRec::CreateTree { seq: s, .. } = &mut committed {
            *s = seq;
        }

        let mut cat = self.catalog.write().unwrap();
        cat.replay_record(&committed);

        cat.metas
            .get(&id)
            .cloned()
            .ok_or_else(|| DatabaseError::TreeNotFound(name.to_string()))
    }

    /// Looks up a tree by name and returns its catalog metadata.
    pub fn tree_meta_by_name(&self, name: &str) -> Result<TreeMeta, DatabaseError> {
        let cat = self.catalog.read().unwrap();
        cat.get_by_name(name)
            .cloned()
            .ok_or_else(|| DatabaseError::TreeNotFound(name.to_string()))
    }

    /// Returns the live, shared state of a tree in the catalog, opening it on
    /// first use.
    ///
    /// Every handle to a tree gets the same `OpenTree`, so all of them see one
    /// committed root. The catalog check runs under the registry lock, which
    /// `drop_tree` also holds while removing a tree, so a tree being dropped
    /// cannot be re-registered.
    pub fn open_tree(&self, tree_meta: &TreeMeta) -> Result<OpenTree<S>, DatabaseError> {
        let mut open = self.open_trees.lock().unwrap();
        // Checked under the registry lock, which `poison` holds while setting
        // the flag, so no tree opens after a poison.
        self.check_poisoned()?;
        if let Some(existing) = open.get(&tree_meta.id) {
            return Ok(existing.clone());
        }
        if !self
            .catalog
            .read()
            .unwrap()
            .metas
            .contains_key(&tree_meta.id)
        {
            return Err(DatabaseError::TreeNotFound(tree_meta.name.clone()));
        }

        let (meta, active_slot) = MetadataManager::read_active_meta_and_slot(
            self.meta_storage.as_ref(),
            tree_meta.meta_a,
            tree_meta.meta_b,
        )
        .map_err(metadata_error)?;

        let bpt = BPlusTree::open(
            Arc::clone(&self.node_storage),
            Arc::clone(&self.meta_storage),
            meta,
            tree_meta.meta_a,
            tree_meta.meta_b,
            active_slot,
            tree_meta.keyfmt_id,
            Arc::clone(&self.epoch_mgr),
        );
        let entry = OpenTree {
            tree: SharedBPlusTree::new(bpt),
            gate: Arc::new(WriteGate::new()),
        };
        open.insert(tree_meta.id, entry.clone());
        Ok(entry)
    }

    /// Stops the database after a fatal error (fail-stop): every later
    /// operation on any handle fails with `cause` until the database is
    /// reopened, which runs recovery. The first cause is kept.
    ///
    /// Does not wait, so it can be called from inside a write. Writes already
    /// in flight cannot succeed after a failed fsync, since the flush failure
    /// is sticky. No freelist snapshot is written at close: in-memory state may
    /// be ahead of the disk, and the next open rebuilds the freelist from the
    /// committed roots instead.
    pub fn poison(&self, cause: String) {
        // Under the registry lock, which `open_tree` checks the flag under, so
        // no tree is opened after this.
        let _open = self.open_trees.lock().unwrap();
        let _ = self.poisoned.set(cause);
        self.skip_snapshot_on_drop();
    }

    /// Like [`poison`](Self::poison), then closes every tree's gate, waiting
    /// until no write is in flight, so nothing more is written once it
    /// returns. Must not be called from inside a write.
    pub fn poison_and_wait(&self, cause: String) {
        self.poison(cause);
        let gates: Vec<_> = self
            .open_trees
            .lock()
            .unwrap()
            .values()
            .map(|t| Arc::clone(&t.gate))
            .collect();
        for gate in gates {
            gate.close();
        }
    }

    /// Poisons the database with `cause` and returns the resulting error, which
    /// carries the first cause (possibly another thread's).
    fn fail_stop(&self, cause: String) -> DatabaseError {
        self.poison(cause);
        self.check_poisoned().unwrap_err()
    }

    /// Appends `rec` to the manifest and syncs it, returning its sequence
    /// number. Any failure poisons the database: a failed write may leave a
    /// partial record that stops replay before every later one, and after a failed
    /// fsync a later fsync proves nothing.
    ///
    /// Takes the locked writer, so the caller can check the catalog and apply
    /// the record to it under the same lock.
    fn append_manifest(
        &self,
        w: &mut ManifestWriter,
        rec: ManifestRec,
    ) -> Result<u64, DatabaseError> {
        w.append(rec)
            .and_then(|seq| w.fsync().map(|()| seq))
            .map_err(|e| self.fail_stop(format!("writing the manifest: {e}")))
    }

    /// Fails with [`DatabaseError::TreeExists`] if a tree is named `name`.
    /// Call with the manifest lock held.
    fn check_name_free(&self, name: &str) -> Result<(), DatabaseError> {
        if self.catalog.read().unwrap().get_by_name(name).is_some() {
            return Err(DatabaseError::TreeExists(name.to_string()));
        }
        Ok(())
    }

    /// Fails with [`DatabaseError::Poisoned`], carrying the first cause, if the
    /// database has been poisoned.
    pub fn check_poisoned(&self) -> Result<(), DatabaseError> {
        self.poisoned
            .get()
            .map_or(Ok(()), |cause| Err(DatabaseError::Poisoned(cause.clone())))
    }

    /// Writes the current freelist and next-page-id to a snapshot file.
    /// Called during graceful shutdown so that freed pages are restored on
    /// the next open.
    pub fn checkpoint_freelist(&self) -> Result<(), DatabaseError> {
        // After a poison the in-memory freelist may list pages the durable
        // roots still use; the next open must rebuild it instead.
        self.check_poisoned()?;
        // Trees hold the pages their last commits replaced while the other
        // metadata slot may point at them. Copy each tree's committed record
        // into that slot, make it durable, and the held pages are free: the
        // snapshot can list them, and the next open finds equal slots. Called
        // only at shutdown (`Drop`, `Db::close`), when no write is in flight.
        let mut held = Vec::new();
        for open in self.open_trees.lock().unwrap().values() {
            held.extend(
                open.tree
                    .mirror_metadata()
                    .map_err(|e| DatabaseError::Io(std::io::Error::other(e.to_string())))?,
            );
        }
        self.meta_storage.flush()?;
        self.epoch_mgr
            .add_reclaim_candidates(self.epoch_mgr.current(), held);
        // Pages retired while a reader was pinned stay deferred until a later
        // commit's reclaim pass. Without one before shutdown they would be in
        // neither the freelist nor a tree, and a valid snapshot means the next
        // open does not walk the trees to find them. At shutdown no reader is
        // pinned, so this pass frees them all; on a live database it frees only
        // what no pinned reader can reach.
        for page_id in self.epoch_mgr.reclaim(self.epoch_mgr.oldest_active()) {
            self.node_storage.free_node(page_id)?;
        }
        let freelist_path = self.base_path.join("freelist.snapshot");
        let freed = self.meta_storage.as_ref().get_freelist();
        let next_pid = self.meta_storage.as_ref().get_next_page_id();
        write_freepages_snapshot(&freelist_path, next_pid, &freed)?;
        Ok(())
    }

    /// Stops `Drop` from writing the freelist snapshot.
    pub(crate) fn skip_snapshot_on_drop(&self) {
        self.snapshot_on_drop.store(false, Ordering::Relaxed);
    }

    /// Returns the on-disk format version read from the superblock.
    pub const fn format_version(&self) -> u32 {
        self.format_version
    }

    /// Returns the allocator's `(high-water mark, freelist)`; for testing only.
    #[cfg(test)]
    pub(crate) fn allocator_state(&self) -> (u64, Vec<u64>) {
        (
            self.meta_storage.get_next_page_id(),
            self.meta_storage.get_freelist(),
        )
    }

    /// Returns the pages retired but not yet freed; for testing only.
    #[cfg(test)]
    pub(crate) fn deferred_pages(&self) -> Vec<u64> {
        self.epoch_mgr
            .get_deferred_pages()
            .into_values()
            .flatten()
            .collect()
    }

    /// Returns the two metadata slot pages of the tree named `name`; for testing only.
    #[cfg(test)]
    pub(crate) fn meta_pages(&self, name: &str) -> (u64, u64) {
        let cat = self.catalog.read().unwrap();
        let meta = cat
            .metas
            .values()
            .find(|m| m.name == name)
            .expect("tree exists");
        (meta.meta_a, meta.meta_b)
    }

    /// Returns the id of the tree named `name`; for testing only.
    #[cfg(test)]
    pub(crate) fn tree_id(&self, name: &str) -> TreeId {
        *self
            .catalog
            .read()
            .unwrap()
            .by_name
            .get(name)
            .expect("tree exists")
    }

    /// Returns the committed root page of the tree named `name`; for testing only.
    #[cfg(test)]
    pub(crate) fn committed_root(&self, name: &str) -> u64 {
        let cat = self.catalog.read().unwrap();
        let meta = cat
            .metas
            .values()
            .find(|m| m.name == name)
            .expect("tree exists");
        MetadataManager::read_active_meta(self.meta_storage.as_ref(), meta.meta_a, meta.meta_b)
            .expect("readable metadata")
            .root_node_id
    }

    /// Returns every page a tree in the catalog uses: its two metadata pages
    /// and the nodes reachable from its committed root. Computed independently
    /// of the allocator; for testing only.
    #[cfg(test)]
    pub(crate) fn live_pages(&self) -> std::collections::HashSet<u64> {
        let cat = self.catalog.read().unwrap();
        let mut live = std::collections::HashSet::new();
        for meta in cat.metas.values() {
            live.insert(meta.meta_a);
            live.insert(meta.meta_b);
            let root = MetadataManager::read_active_meta(
                self.meta_storage.as_ref(),
                meta.meta_a,
                meta.meta_b,
            )
            .expect("readable metadata")
            .root_node_id;
            live.extend(collect_tree_pages(self.node_storage.as_ref(), root).unwrap());
        }
        live
    }

    // -----------------------------------------------------------------
    // Rename / drop
    // -----------------------------------------------------------------

    /// Renames an existing tree, recording the change in the manifest.
    ///
    /// Fails with [`DatabaseError::TreeExists`] if another tree is named
    /// `new_name`; renaming a tree to its own name does nothing.
    pub fn rename_tree(&self, id: TreeId, new_name: &str) -> Result<(), DatabaseError> {
        self.check_poisoned()?;
        let mut manifest = self.manifest.lock().unwrap();
        {
            let cat = self.catalog.read().unwrap();
            let Some(meta) = cat.metas.get(&id) else {
                return Err(DatabaseError::TreeNotFound(format!("id {id}")));
            };
            if meta.name == new_name {
                return Ok(());
            }
        }
        self.check_name_free(new_name)?;
        let seq = self.append_manifest(
            &mut manifest,
            ManifestRec::RenameTree {
                seq: 0,
                id,
                new_name: new_name.to_string(),
            },
        )?;

        let mut cat = self.catalog.write().unwrap();
        cat.replay_record(&ManifestRec::RenameTree {
            seq,
            id,
            new_name: new_name.to_string(),
        });
        Ok(())
    }

    /// Removes a tree: records the deletion in the manifest, stops its handles,
    /// and releases its pages.
    ///
    /// 1. Close the tree's gate and wait for its in-flight writes. Later
    ///    operations on its handles fail, so none can write to its pages again.
    /// 2. Record the deletion in the manifest.
    /// 3. Remove it from the catalog and the registry (under the registry lock,
    ///    so a concurrent `open_tree` cannot re-register it).
    /// 4. Retire its node pages through the epoch manager, like pages replaced
    ///    by a commit, so an iterator still open on the tree finishes safely.
    /// 5. Free its two metadata pages, which no reader uses.
    pub fn drop_tree(&self, id: TreeId) -> Result<(), DatabaseError> {
        self.check_poisoned()?;
        let tree_meta = {
            let cat = self.catalog.read().unwrap();
            cat.metas
                .get(&id)
                .cloned()
                .ok_or_else(|| DatabaseError::TreeNotFound(format!("id {id}")))?
        };

        // Dropping frees every page reachable from the tree's committed root, and
        // only its metadata says which root that is. Refuse while nothing has
        // changed if it is unreadable: the catalog's root is from the last open
        // or from the manifest, and once replaced its pages may be reused by
        // other trees.
        MetadataManager::read_active_meta(
            self.meta_storage.as_ref(),
            tree_meta.meta_a,
            tree_meta.meta_b,
        )
        .map_err(|e| {
            DatabaseError::Corruption(format!(
                "dropping tree {}: unreadable metadata: {e}",
                tree_meta.name
            ))
        })?;

        let gate = self
            .open_trees
            .lock()
            .unwrap()
            .get(&id)
            .map(|open| Arc::clone(&open.gate));
        if let Some(gate) = gate {
            gate.close();
        }

        // Held until the catalog drops the name, so a create of the same name
        // cannot see it taken after the record is durable.
        let mut manifest = self.manifest.lock().unwrap();
        let seq = self.append_manifest(&mut manifest, ManifestRec::DeleteTree { seq: 0, id })?;

        // Pages the tree held for its other metadata slot: the walk below
        // finds only those of the newest record.
        let held = {
            let mut open = self.open_trees.lock().unwrap();
            self.catalog
                .write()
                .unwrap()
                .replay_record(&ManifestRec::DeleteTree { seq, id });
            open.remove(&id)
                .map(|t| t.tree.take_held_pages())
                .unwrap_or_default()
        };
        drop(manifest);

        // With the gate drained, the durable metadata holds the last committed
        // root; commits may have landed since the check above, so read it again.
        // It was readable then; if it no longer is, leave the node pages
        // allocated rather than walk a guessed root.
        if let Ok(meta) = MetadataManager::read_active_meta(
            self.meta_storage.as_ref(),
            tree_meta.meta_a,
            tree_meta.meta_b,
        ) {
            let mut node_pages: HashSet<u64> =
                collect_tree_pages(self.node_storage.as_ref(), meta.root_node_id)?
                    .into_iter()
                    .collect();
            node_pages.extend(held);
            let retire_epoch = self.epoch_mgr.advance();
            self.epoch_mgr
                .add_reclaim_candidates(retire_epoch, node_pages);
            for page_id in self.epoch_mgr.reclaim(self.epoch_mgr.oldest_active()) {
                self.node_storage.free_node(page_id)?;
            }
        }

        self.meta_storage.free_page(tree_meta.meta_a)?;
        self.meta_storage.free_page(tree_meta.meta_b)?;
        Ok(())
    }

    /// Returns the names of all trees currently in the catalog.
    pub fn list_trees(&self) -> Vec<String> {
        let cat = self.catalog.read().unwrap();
        cat.by_name.keys().cloned().collect()
    }

    // -----------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------

    fn alloc_tree_id(name: &str) -> TreeId {
        use std::hash::{Hash, Hasher};
        use std::time::{SystemTime, UNIX_EPOCH};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        name.hash(&mut hasher);
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        ts.hash(&mut hasher);
        hasher.finish()
    }
}

#[cfg(any(test, feature = "testing"))]
impl Database<crate::storage::file_page_storage::FilePageStorage> {
    /// Makes every later data-file flush fail; for testing only.
    pub(crate) fn inject_flush_failure(&self) {
        self.meta_storage.inject_flush_failure();
    }

    /// Makes every later manifest fsync fail; for testing only.
    pub(crate) fn inject_manifest_failure(&self) {
        self.manifest.lock().unwrap().inject_fsync_failure();
    }
}

/// Shutdown runs when the last handle to the database (`Db` or `Tree`) is
/// dropped. No handle exists then, so no write can follow the freelist
/// snapshot; the file lock is released after it, when `_lock_file` drops.
impl<S: PageStorage + Send + Sync + 'static> Drop for Database<S> {
    fn drop(&mut self) {
        if !self.snapshot_on_drop.load(Ordering::Relaxed) {
            return;
        }
        // Drop cannot return the error; `Db::close` reports it instead.
        if let Err(e) = self.checkpoint_freelist() {
            eprintln!("warning: failed to write the freelist snapshot: {e}");
        }
    }
}

// ---------------------------------------------------------------------------
// Superblock helpers
// ---------------------------------------------------------------------------

fn read_superblock<S: PageStorage>(storage: &S) -> Result<Superblock, DatabaseError> {
    let mut buf = [0u8; PAGE_SIZE];
    storage.read_page(SUPERBLOCK_PAGE, &mut buf)?;
    let sb = Superblock::from_bytes(
        buf[..std::mem::size_of::<Superblock>()]
            .try_into()
            .expect("superblock size fits in page"),
    )
    .map_err(DatabaseError::Io)?;
    sb.validate()?;
    Ok(*sb)
}

fn write_superblock<S: PageStorage>(storage: &S) -> Result<(), DatabaseError> {
    let sb = Superblock {
        magic: SUPERBLOCK_MAGIC,
        version: SUPERBLOCK_VERSION,
        gen_id: 1,
        page_size: PAGE_SIZE as u64,
        compat_flags: 0,
        incompat_flags: 0,
        crc32c: 0,
        _pad: 0,
    }
    .with_crc();
    let mut buf = [0u8; PAGE_SIZE];
    let sb_bytes = sb.as_bytes();
    buf[..sb_bytes.len()].copy_from_slice(sb_bytes);
    storage.write_page_at_offset(SUPERBLOCK_PAGE, &buf)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// File locking
// ---------------------------------------------------------------------------

/// Attempts to acquire an exclusive `flock` on `path`, returning the open file
/// handle on success. The lock is released automatically when the file is closed
/// (i.e. when the returned `File` is dropped).
fn try_lock_file(path: &Path) -> Result<File, DatabaseError> {
    use std::fs::OpenOptions;
    use std::os::unix::io::AsRawFd;

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;

    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::WouldBlock {
            return Err(DatabaseError::Locked);
        }
        return Err(DatabaseError::Io(err));
    }
    Ok(file)
}

// ---------------------------------------------------------------------------
// database::open — recovery entry point
// ---------------------------------------------------------------------------

/// Opens or creates a [`Database`] from a directory.
///
/// On a fresh directory: writes the superblock, creates an empty manifest.
/// On an existing directory: validates the superblock version, replays the
/// manifest, and reconciles catalog metadata against on-disk pages.
///
/// An exclusive file lock (`db.lock`) is held for the lifetime of the returned
/// [`Database`]. If another process already holds the lock,
/// [`DatabaseError::Locked`] is returned.
pub fn open<S, P>(base_path: P) -> Result<Database<S>, DatabaseError>
where
    S: PageStorage + Send + Sync + 'static,
    P: AsRef<Path>,
{
    let base = base_path.as_ref();

    // Acquire the exclusive lock before touching any other files.
    let lock_file = try_lock_file(&base.join("db.lock"))?;

    let data_path = base.join("data.db");
    let manifest_path = base.join("manifest.log");

    let is_fresh = !data_path.exists();

    let storage = Arc::new(S::open(&data_path)?);
    let epoch_mgr = Arc::new(EpochManager::new());
    let node_storage = Arc::new(PagedNodeStorage::from_parts(Arc::clone(&storage)));

    let format_version = if is_fresh {
        write_superblock(storage.as_ref())?;
        SUPERBLOCK_VERSION
    } else {
        let sb = read_superblock(storage.as_ref())?;
        sb.version
    };

    // Trees whose metadata cannot be read. Their catalog root is the manifest's
    // initial root, which a later commit freed and may have reused, so it must
    // not be walked.
    let mut unreadable_meta = HashSet::new();
    let (catalog, manifest) = if is_fresh {
        let cat = Catalog::new();
        let manifest = ManifestWriter::open(&manifest_path, 0)?;
        // Make the superblock and both files' directory entries durable, or a
        // crash could leave a database that no longer opens, or drop a
        // manifest whose records were acknowledged.
        storage.flush()?;
        File::open(base)?.sync_all()?;
        (cat, manifest)
    } else {
        let mut reader = ManifestReader::open(&manifest_path)?;
        let (mut catalog, last_seq) = replay_manifest(&mut reader)?;

        // Reconcile catalog with metadata pages (source of truth after crash),
        // and make both slots of each tree hold its newest valid record. One
        // slot may be bad (a torn write, or damage); a tree holds the pages
        // its commits replaced until neither slot can point at them, so the
        // other slot's record names an intact tree. Equal slots then let the
        // freelist rebuild walk one root per tree, and give every tree the
        // same starting point as a fresh session assumes (see `MetaWrites`).
        let mut wrote_slots = false;
        for (id, meta) in &mut catalog.metas {
            match MetadataManager::equalize_slots(storage.as_ref(), meta.meta_a, meta.meta_b) {
                Ok(eq) => {
                    if let Some(e) = eq.repaired {
                        eprintln!(
                            "warning: tree {}: one metadata slot unreadable ({e}); opened from the other and repaired it",
                            meta.name
                        );
                    }
                    meta.root_id = eq.meta.root_node_id;
                    meta.height = eq.meta.height;
                    wrote_slots |= eq.written;
                }
                Err(e) => {
                    eprintln!(
                        "warning: tree {}: both metadata slots unreadable ({e}); its pages are treated as free",
                        meta.name
                    );
                    unreadable_meta.insert(*id);
                }
            }
        }
        if wrote_slots {
            storage.flush()?;
        }

        let manifest = ManifestWriter::open(&manifest_path, last_seq)?;
        (catalog, manifest)
    };

    if !is_fresh {
        recover_page_allocator(
            storage.as_ref(),
            node_storage.as_ref(),
            &catalog,
            &unreadable_meta,
            &data_path,
            &base.join("freelist.snapshot"),
            base,
        )?;
    }

    Ok(Database {
        node_storage,
        meta_storage: storage,
        epoch_mgr,
        manifest: Mutex::new(manifest),
        catalog: RwLock::new(catalog),
        format_version,
        base_path: base.to_path_buf(),
        _lock_file: lock_file,
        snapshot_on_drop: AtomicBool::new(true),
        open_trees: Mutex::new(HashMap::new()),
        poisoned: std::sync::OnceLock::new(),
    })
}

/// Restores the page allocator (high-water mark and freelist) on open.
///
/// Allocator state is persisted only as `freelist.snapshot`, written on a
/// clean close. On open:
///
/// 1. The high-water mark is never below the end of the data file. Commits
///    flush node pages before writing metadata, so every page that durable
///    metadata references lies within the file.
/// 2. If a snapshot exists and passes verification (checksum in
///    [`read_freepages_snapshot`], page-id checks in [`check_snapshot_ids`]),
///    its freelist is used.
/// 3. Otherwise the freelist is rebuilt by walking every tree from its
///    committed root ([`rebuild_freelist`]). If a tree cannot be walked, the
///    open fails with [`DatabaseError::Corruption`]. A tree with unreadable
///    metadata is not walked: its node pages become free and the tree is
///    lost (it can be neither opened nor dropped).
/// 4. The snapshot is deleted, and the deletion made durable, before any page
///    is allocated. A snapshot can then only exist if the previous session
///    closed cleanly, so a stale one can never be loaded after a crash.
fn recover_page_allocator<S: PageStorage + Send + Sync + 'static>(
    storage: &S,
    node_storage: &PagedNodeStorage<S>,
    catalog: &Catalog,
    unreadable_meta: &HashSet<TreeId>,
    data_path: &Path,
    snapshot_path: &Path,
    base: &Path,
) -> Result<(), DatabaseError> {
    let first_allocatable = storage.get_next_page_id();
    let file_pages = data_file_pages(data_path)?;

    let snapshot = if snapshot_path.exists() {
        match read_freepages_snapshot(snapshot_path) {
            Ok((next_pid, ids)) => {
                let high_water = file_pages.max(next_pid).max(first_allocatable);
                match check_snapshot_ids(&ids, first_allocatable, high_water, catalog) {
                    Ok(()) => Some((high_water, ids)),
                    Err(reason) => {
                        eprintln!("warning: ignoring freelist snapshot: {reason}");
                        None
                    }
                }
            }
            Err(e) => {
                eprintln!("warning: ignoring freelist snapshot: {e}");
                None
            }
        }
    } else {
        None
    };

    let (high_water, freelist) = if let Some(restored) = snapshot {
        restored
    } else {
        let high_water = file_pages.max(first_allocatable);
        let freelist = rebuild_freelist(
            node_storage,
            catalog,
            unreadable_meta,
            first_allocatable,
            high_water,
        )
        .map_err(|reason| {
            DatabaseError::Corruption(format!("rebuilding the freelist: {reason}"))
        })?;
        (high_water, freelist)
    };

    if snapshot_path.exists() {
        std::fs::remove_file(snapshot_path)?;
        File::open(base)?.sync_all()?;
    }

    storage.set_next_page_id(high_water)?;
    storage.set_freelist(freelist)?;
    Ok(())
}

/// Checks the page ids of a checksum-verified snapshot against the database.
///
/// The checksum proves the file is intact, not that its contents are right,
/// so a snapshot is rejected outright if any id is reserved, beyond the
/// high-water mark, duplicated (two allocations would get the same page), or a
/// tree's metadata page (never free).
fn check_snapshot_ids(
    ids: &[u64],
    first_allocatable: u64,
    high_water: u64,
    catalog: &Catalog,
) -> Result<(), String> {
    let mut listed_free = PageBitmap::new(first_allocatable, high_water);
    for &id in ids {
        if id < first_allocatable {
            return Err(format!("page {id} is reserved"));
        }
        if id >= high_water {
            return Err(format!(
                "page {id} is beyond the high-water mark {high_water}"
            ));
        }
        if !listed_free.insert(id) {
            return Err(format!("page {id} is listed twice"));
        }
    }
    for meta in catalog.metas.values() {
        for page in [meta.meta_a, meta.meta_b] {
            if listed_free.contains(page) {
                return Err(format!("page {page} is metadata for tree {}", meta.name));
            }
        }
    }
    Ok(())
}

/// Rebuilds the freelist from the trees: every page in
/// `first_allocatable..high_water` that is neither a tree's metadata page nor
/// reachable from a tree's committed root is free.
///
/// Uses each tree's root as reconciled from its active metadata slot.
/// Fails if a walk reads a node it cannot decode, or finds a page id
/// outside the valid range or already claimed by another node or metadata page.
///
/// Trees in `unreadable_meta` keep their metadata pages but are not walked:
/// without metadata their root is unknown (the catalog only has the initial
/// root, which may now belong to another tree), so their node pages are free.
fn rebuild_freelist<S: PageStorage + Send + Sync + 'static>(
    node_storage: &PagedNodeStorage<S>,
    catalog: &Catalog,
    unreadable_meta: &HashSet<TreeId>,
    first_allocatable: u64,
    high_water: u64,
) -> Result<Vec<u64>, String> {
    let in_range = |id: u64| (first_allocatable..high_water).contains(&id);
    let mut live = PageBitmap::new(first_allocatable, high_water);

    for (id, meta) in &catalog.metas {
        for page in [meta.meta_a, meta.meta_b] {
            if !in_range(page) {
                return Err(format!(
                    "metadata page {page} of tree {} out of range",
                    meta.name
                ));
            }
            if !live.insert(page) {
                return Err(format!(
                    "metadata page {page} of tree {} is already in use",
                    meta.name
                ));
            }
        }

        if unreadable_meta.contains(id) {
            continue;
        }
        let mut stack = vec![meta.root_id];
        while let Some(node_id) = stack.pop() {
            if !in_range(node_id) {
                return Err(format!("node {node_id} of tree {} out of range", meta.name));
            }
            if !live.insert(node_id) {
                return Err(format!(
                    "node {node_id} of tree {} reached twice",
                    meta.name
                ));
            }
            let node = node_storage
                .read_node_view(node_id)
                .map_err(|e| format!("reading node {node_id} of tree {}: {e}", meta.name))?
                .ok_or_else(|| format!("node {node_id} of tree {} not found", meta.name))?;
            if node.is_internal() {
                let n = node
                    .children_len()
                    .map_err(|e| format!("node {node_id} of tree {}: {e}", meta.name))?;
                for i in 0..n {
                    let child = node
                        .child_ptr_at(i)
                        .map_err(|e| format!("node {node_id} of tree {}: {e}", meta.name))?;
                    stack.push(child);
                }
            }
        }
    }

    Ok(live.unset_ids().collect())
}

/// A set of page ids over the contiguous range `base..end`, one bit per page.
struct PageBitmap {
    base: u64,       // first page id in the range (inclusive)
    end: u64,        // first page id outside the range (exclusive)
    words: Vec<u64>, // one bit per page id in the range, 64 page ids per word
}

impl PageBitmap {
    fn new(base: u64, end: u64) -> Self {
        let len = end.saturating_sub(base);
        Self {
            base,
            end,
            words: vec![0; usize::try_from(len.div_ceil(64)).expect("page range fits in memory")],
        }
    }

    /// Returns the word index and bit mask for an in-range id.
    fn slot(&self, id: u64) -> (usize, u64) {
        debug_assert!((self.base..self.end).contains(&id));
        let offset = id - self.base;
        ((offset / 64) as usize, 1u64 << (offset % 64))
    }

    /// Marks `id`, returning `false` if it was already marked. `id` must be in
    /// range.
    fn insert(&mut self, id: u64) -> bool {
        let (word, mask) = self.slot(id);
        let was_set = self.words[word] & mask != 0;
        self.words[word] |= mask;
        !was_set
    }

    /// Returns whether `id` is marked; ids outside the range are not.
    fn contains(&self, id: u64) -> bool {
        if !(self.base..self.end).contains(&id) {
            return false;
        }
        let (word, mask) = self.slot(id);
        self.words[word] & mask != 0
    }

    /// Iterates over the ids in range that are not marked, in ascending order.
    fn unset_ids(&self) -> impl Iterator<Item = u64> + '_ {
        (self.base..self.end).filter(|&id| !self.contains(id))
    }
}

/// Returns the number of pages spanned by the data file, rounding a partial
/// trailing page up. A missing file counts as zero pages.
fn data_file_pages(data_path: &Path) -> Result<u64, DatabaseError> {
    match std::fs::metadata(data_path) {
        Ok(m) => Ok(m.len().div_ceil(PAGE_SIZE as u64)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(DatabaseError::Io(e)),
    }
}

/// Replays all manifest records into a fresh catalog.
fn replay_manifest(reader: &mut ManifestReader) -> Result<(Catalog, u64), DatabaseError> {
    let mut catalog = Catalog::new();
    let mut last_seq = 0u64;
    while let Some(rec) = reader.read_next().map_err(|e| match e.kind() {
        std::io::ErrorKind::InvalidData => DatabaseError::Corruption(format!("manifest: {e}")),
        _ => DatabaseError::Io(e),
    })? {
        last_seq = seq_of(&rec);
        catalog.replay_record(&rec);
    }
    Ok((catalog, last_seq))
}

/// A failed metadata read or write: I/O errors stay I/O errors, the rest
/// (checksum mismatch, undecodable page) are corruption.
fn metadata_error(e: crate::storage::metadata_manager::MetadataError) -> DatabaseError {
    use crate::storage::metadata_manager::MetadataError;
    match e {
        MetadataError::Io(e) => DatabaseError::Io(e),
        e => DatabaseError::Corruption(format!("tree metadata: {e}")),
    }
}

const fn seq_of(rec: &ManifestRec) -> u64 {
    match rec {
        ManifestRec::CreateTree { seq, .. }
        | ManifestRec::RenameTree { seq, .. }
        | ManifestRec::DeleteTree { seq, .. } => *seq,
    }
}

/// Iterative DFS that collects all page IDs reachable from `root_id`.
fn collect_tree_pages<S: PageStorage + Send + Sync + 'static>(
    node_storage: &PagedNodeStorage<S>,
    root_id: u64,
) -> Result<Vec<u64>, DatabaseError> {
    let mut pages = Vec::new();
    let mut stack = vec![root_id];

    while let Some(node_id) = stack.pop() {
        let node = node_storage
            .read_node_view(node_id)?
            .ok_or_else(|| DatabaseError::Corruption(format!("node {node_id} not found")))?;
        pages.push(node_id);

        if node.is_internal() {
            let n_children = node.children_len().map_err(|e| {
                DatabaseError::Corruption(format!("failed to read children count: {e}"))
            })?;
            for i in 0..n_children {
                let child_id = node.child_ptr_at(i).map_err(|e| {
                    DatabaseError::Corruption(format!("failed to read child pointer: {e}"))
                })?;
                stack.push(child_id);
            }
        }
    }

    Ok(pages)
}

#[cfg(test)]
mod page_bitmap_tests {
    use super::PageBitmap;

    #[test]
    fn insert_contains_and_unset_across_word_boundaries() {
        // 16..200 spans several 64-bit words with a partial last word.
        let mut b = PageBitmap::new(16, 200);
        for id in [16, 79, 80, 143, 199] {
            assert!(b.insert(id), "first insert of {id} is new");
            assert!(!b.insert(id), "second insert of {id} is a duplicate");
            assert!(b.contains(id));
        }
        assert!(!b.contains(17));
        assert!(!b.contains(15), "below the range is never contained");
        assert!(!b.contains(200), "the end is exclusive");

        let unset: Vec<u64> = b.unset_ids().collect();
        assert_eq!(unset.len(), 184 - 5);
        assert!(!unset.contains(&79) && unset.contains(&78) && unset.contains(&198));
    }

    #[test]
    fn empty_range() {
        let b = PageBitmap::new(16, 16);
        assert_eq!(b.unset_ids().count(), 0);
        assert!(!b.contains(16));
    }
}
