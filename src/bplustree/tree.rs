use std::collections::{HashSet, VecDeque};
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use portable_atomic::AtomicU128;

use crate::bplustree::NodeView;
use crate::bplustree::node_view::NodeViewError;
use crate::bplustree::packed_meta::PackedMeta;
use crate::database::metadata::Metadata;
use crate::keyfmt::KeyFormat;
use crate::page::PageError;
use crate::storage::epoch::EpochManager;
use crate::storage::metadata_manager::{MetadataError, MetadataManager};
use crate::storage::{NodeStorage, PageStorage, StorageError};
use crate::tree_spec::TreeId;

use std::result::Result;
use thiserror::Error;
use zerocopy::AsBytes;

/// Numeric identifier for a B+ tree node (page ID).
pub type NodeId = u64;
/// A node on the traversal path, represented as (node ID, index in parent).
pub type PathNode = (NodeId, usize);

/// Result of deleting from a B+ tree node
#[derive(Debug, Error)]
pub enum DeleteResult<N> {
    /// Node was updated in-place (no underflow)
    Deleted(N),
    /// Key was not found in the node
    NotFound,
}

/// Result of splitting a B+ tree node.
pub enum SplitResult<N> {
    /// The two halves and the key to push up into the parent.
    SplitNodes {
        /// Left half, including the newly inserted key.
        left_node: N,
        /// Right half.
        right_node: N,
        /// First key of the right node, to be pushed into the parent.
        split_key: Vec<u8>,
    },
}

/// Errors that can occur during B+ tree operations.
#[derive(Debug, Error)]
pub enum TreeError {
    /// The caller supplied an invalid key or parameter.
    #[error("bad input: {0}")]
    BadInput(String),
    /// An internal tree invariant was violated (indicates a bug or corruption).
    #[error("tree invariant violated: {0}")]
    Invariant(&'static str),
    /// A required node was not found in storage.
    #[error("node not found: {0}")]
    NodeNotFound(String),
    /// A storage-layer error during node I/O.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// A metadata page read or write failed.
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    /// A node-view operation failed (wrong kind or underlying page error).
    #[error(transparent)]
    NodeView(#[from] NodeViewError),
    /// A commit failed after its root was published; see
    /// [`CommitError::NotDurable`].
    #[error(transparent)]
    Commit(#[from] CommitError),
    /// The key is longer than [`MAX_KEY_LEN`].
    #[error("key too large: {key_len} bytes exceeds max {max_len} bytes")]
    KeyTooLarge { key_len: usize, max_len: usize },
    /// The key-value pair is too large to fit in a single page.
    #[error(
        "entry too large: key ({key_len} bytes) + value ({val_len} bytes) exceeds max {max_len} bytes"
    )]
    EntryTooLarge {
        key_len: usize,
        val_len: usize,
        max_len: usize,
    },
}

/// Per-entry overhead in a leaf page: u16 key-length prefix + `LeafSlot` (`val_off` + `val_len`).
const LEAF_PER_ENTRY_OVERHEAD: usize = std::mem::size_of::<u16>() + crate::page::leaf::SLOT_SIZE;

/// Maximum combined key + value size (in bytes) that can be inserted into a
/// leaf page.
///
/// Each leaf entry occupies:
///   - key block: `size_of::<u16>()` (length prefix) + key bytes
///   - slot directory: `SLOT_SIZE` bytes (u16 offset + u16 length)
///   - value arena: value bytes
///
/// We require that at least **two** entries fit in a single page so that every
/// split produces two valid pages.  Therefore:
///
///   `max_entry_payload = LEAF_BUFFER_SIZE / 2 - LEAF_PER_ENTRY_OVERHEAD`
pub const MAX_ENTRY_PAYLOAD: usize = crate::page::leaf::BUFFER_SIZE / 2 - LEAF_PER_ENTRY_OVERHEAD;

/// Fewest separator keys an internal node must hold to split: the middle one
/// moves up and each half keeps at least one. Also the smallest valid order
/// ([`MIN_ORDER`]).
const MIN_SEPARATORS: usize = 3;

/// Smallest tree order `create_tree` accepts: a node splits when it holds
/// more than `order - 1` keys, which must leave `MIN_SEPARATORS` (3) to split.
pub const MIN_ORDER: u64 = MIN_SEPARATORS as u64;

/// Longest key the tree accepts: 1,348 bytes with 4 KB pages.
///
/// Derived from the internal page layout: `MIN_SEPARATORS` (3) keys of this length, each with its `u16` length prefix,
/// plus one more child pointer than keys, fill an internal page. Longer keys
/// would leave a full internal node with too few keys to split. (Leaves allow key + value up to [`MAX_ENTRY_PAYLOAD`].)
///
/// At this length internal nodes hold only three keys, so the tree is deep;
/// short keys give a much higher fanout.
pub const MAX_KEY_LEN: usize = (crate::page::internal::BUFFER_SIZE
    - (MIN_SEPARATORS + 1) * crate::page::internal::CHILD_ID_SIZE)
    / MIN_SEPARATORS
    - std::mem::size_of::<u16>();
const _: () = assert!(MAX_KEY_LEN == 1348);
const _: () = assert!(MAX_KEY_LEN <= MAX_ENTRY_PAYLOAD);

/// Errors that can occur when committing a transaction.
#[derive(Debug, Error)]
pub enum CommitError {
    /// Freeing reclaimed pages failed after the commit was made durable.
    #[error("storage error during commit: {0}")]
    Storage(#[from] StorageError),
    /// The base version is stale; the caller should rebase and retry.
    #[error("stale base — rebase and retry")]
    RebaseRequired,
    /// The new root was published (readers may already see it), but flushing
    /// its pages or writing its metadata failed, so it may not survive a
    /// restart. In-memory state is ahead of the disk and must not be built on:
    /// the database has to stop until it is reopened. Retrying the flush is not
    /// safe, since after a failed `fdatasync` the kernel may have dropped the
    /// dirty pages.
    #[error("commit published but not durable: {0}")]
    NotDurable(String),
    /// Commit was aborted by a test failpoint.
    #[error("commit aborted (test injection)")]
    Injected,
}

/// Collects per-transaction accounting: nodes added, reclaimed, and staged tree shape.
pub trait TxnTracker {
    /// Records a node ID to be reclaimed after the transaction commits.
    fn reclaim(&mut self, node_id: NodeId);
    /// Records a newly written node ID as part of this transaction.
    fn add_new(&mut self, node_id: NodeId);
    /// Records the staged tree height for this transaction.
    fn record_staged_height(&mut self, height: u64);
    /// Returns the staged tree height, or `None` if no height has been staged yet.
    fn staged_height(&self) -> Option<u64>;
    /// Returns `true` if `node_id` was allocated during this transaction
    /// (i.e. it is dirty and can be mutated in place).
    fn is_dirty(&self, node_id: NodeId) -> bool;
    /// Marks `node_id` as dirty (allocated in this transaction).
    fn mark_dirty(&mut self, node_id: NodeId);
}

/// Staged (not yet committed) metadata produced by a write transaction.
#[derive(Debug, Clone, Copy)]
pub struct StagedMetadata {
    /// New root node page ID.
    pub root_id: NodeId,
    /// New tree height.
    pub height: u64,
}

/// Holds the packed committed-metadata word used as the compare-exchange base.
///
/// This is the `(root_node_id, height, txn_id)` publish word captured at transaction
/// start. The monotonic `txn_id` makes the commit CAS ABA-safe by construction.
pub struct BaseVersion {
    /// Packed publish word ([`PackedMeta`]) at transaction start.
    pub base_word: u128,
}

/// B+ tree with generic storage backends for nodes and pages.
///
/// # Memory ordering
///
/// The concurrency model uses a single 128-bit atomic (`committed`) holding the packed
/// `(root_node_id, height, txn_id)` publish word ([`PackedMeta`]) as the publish point
/// for new tree roots.  Ordering contracts:
///
/// - **`committed`** (`AtomicU128`): writers publish via `compare_exchange` with `SeqCst`
///   success ordering, ensuring a total order across all CAS operations.  The monotonic
///   `txn_id` packed into the word makes the CAS ABA-safe by construction.  Readers load
///   with `Acquire` so that all COW page writes performed before the word was published
///   are visible.  Rollback stores (on metadata-write failure) use `Release` to pair with
///   readers' `Acquire`.
///
/// The entry count is not stored: [`Self::count_entries`] walks the tree.
pub struct BPlusTree<S, P>
where
    S: NodeStorage + Send + Sync + 'static,
    P: PageStorage + Send + Sync + 'static,
{
    id: TreeId,
    storage: Arc<S>,
    page_storage: Arc<P>,
    epoch_mgr: Arc<EpochManager>,
    key_format: KeyFormat,
    meta_a: u64,
    meta_b: u64,
    max_keys: usize,
    min_internal_keys: usize,
    min_leaf_keys: usize,
    /// Packed `(root_node_id, height, txn_id)` publish word ([`PackedMeta`]).
    /// The monotonic `txn_id` makes the commit CAS ABA-safe by construction.
    committed: AtomicU128,
    /// Branching factor / order — constant for the life of the tree.
    order: u64,
    /// Orders the metadata writes of this tree's commits, and holds the pages
    /// they replaced until neither slot can need them. The CAS orders
    /// publication, but commits make themselves durable concurrently, so an
    /// older commit can reach its metadata write after a newer one. Held only
    /// for that write (one page into the page cache) or for bookkeeping, never
    /// across an fsync.
    meta_writes: std::sync::Mutex<MetaWrites>,
    /// Called with the new `txn_id` right after a successful CAS, before the
    /// commit is made durable; lets tests stall a commit there.
    #[cfg(any(test, feature = "testing"))]
    after_publish_hook: std::sync::Mutex<Option<AfterPublishHook>>,
}

/// A tree's metadata writes, and the pages its commits replaced.
///
/// Either slot must stay usable: if one fails its CRC, open falls back to the
/// other. So a replaced page stays allocated until no record that may be in a
/// slot after a crash still points at it. Writes are numbered; if every write
/// up to `durable` is on disk, the slots hold write `durable - 1` or a later
/// one. A page replaced by commit `c` belongs to records older than `c`, so it
/// can be freed once write `durable - 1` has a `txn_id` of at least `c`: one
/// durable write later than a single slot would need.
#[derive(Debug)]
struct MetaWrites {
    /// `txn_id` of the last write.
    txn_id: u64,
    /// Slot of the last write; the next one goes to the other.
    slot: u64,
    /// Number of the last write. Writes 0 and 1 are the two slots as found on
    /// open, both holding the tree's committed record (open makes them equal).
    seq: u64,
    /// Every write up to this number is durable.
    durable: u64,
    /// `(number, txn_id)` of each write from `durable - 1` on, oldest first.
    recent: VecDeque<(u64, u64)>,
    /// Pages replaced by a commit, with its `txn_id`, not yet freeable.
    held: Vec<(u64, Vec<NodeId>)>,
}

impl MetaWrites {
    fn new(txn_id: u64, slot: u64) -> Self {
        Self {
            txn_id,
            slot,
            seq: 1,
            durable: 1,
            recent: VecDeque::from([(0, txn_id), (1, txn_id)]),
            held: Vec::new(),
        }
    }

    /// Records a write of `txn_id` to `slot`; returns its number.
    fn record_write(&mut self, txn_id: u64, slot: u64) -> u64 {
        self.seq += 1;
        self.txn_id = txn_id;
        self.slot = slot;
        self.recent.push_back((self.seq, txn_id));
        self.seq
    }

    /// Notes that every write up to `seq` is durable.
    fn mark_durable(&mut self, seq: u64) {
        if seq <= self.durable {
            return;
        }
        self.durable = seq;
        while self.recent.front().is_some_and(|&(n, _)| n + 1 < seq) {
            self.recent.pop_front();
        }
    }

    /// Pages replaced by commits up to this `txn_id` may be freed: no record
    /// that may be in a slot uses them.
    fn release_bound(&self) -> u64 {
        let (n, txn_id) = self.recent.front().copied().unwrap_or((0, 0));
        debug_assert_eq!(n + 1, self.durable, "write history out of step");
        txn_id
    }

    /// Adds `pages`, replaced by commit `txn_id`, and takes out every held
    /// page that may now be freed.
    fn hold_and_release(&mut self, txn_id: u64, pages: Vec<NodeId>) -> Vec<NodeId> {
        if !pages.is_empty() {
            self.held.push((txn_id, pages));
        }
        let bound = self.release_bound();
        let mut ready = Vec::new();
        self.held.retain_mut(|(c, p)| {
            if *c <= bound {
                ready.append(p);
                false
            } else {
                true
            }
        });
        ready
    }
}

/// See `BPlusTree::after_publish_hook`.
#[cfg(any(test, feature = "testing"))]
pub type AfterPublishHook = Arc<dyn Fn(u64) + Send + Sync>;

/// Default [`TxnTracker`] implementation that accumulates node accounting in memory.
#[derive(Default)]
pub struct TransactionTracker {
    /// Node IDs to be freed after the transaction commits.
    pub reclaimed: Vec<NodeId>,
    /// Node IDs written during this transaction.
    pub added: Vec<NodeId>,
    /// Staged tree height, if updated.
    pub staged_height: Option<u64>,
    /// Pages allocated during this transaction (dirty set). Lookups are the
    /// hot path — every traversed node checks "is this dirty?" to decide
    /// COW-clone vs mutate-in-place — so a `HashSet` gives O(1) checks.
    pub dirty_pages: HashSet<NodeId>,
}

impl TransactionTracker {
    /// Creates a new, empty [`TransactionTracker`].
    pub fn new() -> Self {
        Self {
            reclaimed: Vec::new(),
            added: Vec::new(),
            staged_height: None,
            dirty_pages: HashSet::new(),
        }
    }
}

impl TxnTracker for TransactionTracker {
    fn reclaim(&mut self, node_id: NodeId) {
        self.reclaimed.push(node_id);
    }
    fn add_new(&mut self, node_id: NodeId) {
        self.added.push(node_id);
    }
    fn record_staged_height(&mut self, height: u64) {
        self.staged_height = Some(height);
    }
    fn staged_height(&self) -> Option<u64> {
        self.staged_height
    }
    fn is_dirty(&self, node_id: NodeId) -> bool {
        self.dirty_pages.contains(&node_id)
    }
    fn mark_dirty(&mut self, node_id: NodeId) {
        self.dirty_pages.insert(node_id);
    }
}

/// Result of a write operation (insert or delete).
#[derive(Debug)]
pub struct WriteResult {
    /// New root node ID after the write.
    pub new_root_id: NodeId,
    /// Node IDs that can be freed after commit.
    pub reclaimed_nodes: Vec<NodeId>,
    /// Node IDs written speculatively during this operation.
    pub staged_nodes: Vec<NodeId>,
    /// New tree height after the write.
    pub new_height: u64,
}

/// A cheaply clonable, shared handle to a [`BPlusTree`].
pub struct SharedBPlusTree<S, P>
where
    S: NodeStorage + Send + Sync + 'static,
    P: PageStorage + Send + Sync + 'static,
{
    inner: Arc<BPlusTree<S, P>>,
}

impl<S, P> Clone for SharedBPlusTree<S, P>
where
    S: NodeStorage + Send + Sync + 'static,
    P: PageStorage + Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<S, P> SharedBPlusTree<S, P>
where
    S: NodeStorage + Send + Sync + 'static,
    P: PageStorage + Send + Sync + 'static,
{
    /// Creates a new shared handle by wrapping `tree` in an [`Arc`].
    pub fn new(tree: BPlusTree<S, P>) -> Self {
        Self {
            inner: Arc::new(tree),
        }
    }

    /// Inserts a key-value pair starting from `root_id`, using a caller-owned
    /// tracker so that the staged height accumulates across multiple calls.
    pub fn put_with_root_tracked<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &self,
        key: K,
        value: V,
        root_id: NodeId,
        collector: &mut TransactionTracker,
    ) -> Result<WriteResult, TreeError> {
        let new_root_id = self.inner.put_inner(key, value, root_id, collector)?;
        let write_res = WriteResult {
            new_root_id,
            reclaimed_nodes: std::mem::take(&mut collector.reclaimed),
            staged_nodes: std::mem::take(&mut collector.added),
            new_height: collector
                .staged_height
                .unwrap_or_else(|| self.inner.get_height()),
        };
        Ok(write_res)
    }

    /// Deletes a key starting from `root_id`, using a caller-owned tracker.
    /// Returns `None`, changing nothing, if the key is absent.
    pub fn delete_with_root_tracked<K: AsRef<[u8]>>(
        &self,
        key: &K,
        root_id: NodeId,
        collector: &mut TransactionTracker,
    ) -> Result<Option<WriteResult>, TreeError> {
        let delete_res = self.inner.delete_inner(key, root_id, collector)?;
        let DeleteResult::Deleted(new_root_id) = delete_res else {
            return Ok(None);
        };
        let write_res = WriteResult {
            new_root_id,
            reclaimed_nodes: std::mem::take(&mut collector.reclaimed),
            staged_nodes: std::mem::take(&mut collector.added),
            new_height: collector
                .staged_height
                .unwrap_or_else(|| self.inner.get_height()),
        };
        Ok(Some(write_res))
    }

    /// Searches for a key using the current committed root.
    pub fn search<K: AsRef<[u8]>>(&self, key: K) -> Result<Option<Vec<u8>>, TreeError> {
        self.inner.get(key)
    }

    /// Returns `true` if the key exists, without copying the value.
    pub fn contains_key<K: AsRef<[u8]>>(&self, key: K) -> Result<bool, TreeError> {
        self.inner.contains_key(key)
    }

    /// Returns the current committed root node ID.
    #[cfg(test)]
    pub fn get_root_id(&self) -> NodeId {
        self.inner.get_root_id()
    }

    /// Returns the current committed tree height.
    #[cfg(any(test, feature = "testing"))]
    pub fn get_height(&self) -> u64 {
        self.inner.get_height()
    }

    /// Counts the entries of the current committed version; see
    /// [`BPlusTree::count_entries`].
    pub fn count_entries(&self) -> Result<u64, TreeError> {
        self.inner.count_entries()
    }

    /// Returns `true` if the current committed version has no entries.
    pub fn is_empty(&self) -> Result<bool, TreeError> {
        self.inner.is_empty()
    }

    /// Attempts to commit the staged metadata via a compare-and-exchange.
    pub fn try_commit(
        &self,
        version: &BaseVersion,
        new_metadata: StagedMetadata,
    ) -> Result<(), CommitError> {
        self.inner.try_commit(version, new_metadata)
    }

    /// Returns the committed publish word, for use as a compare-exchange base.
    pub fn base_word(&self) -> u128 {
        self.inner.base_word()
    }

    /// See [`BPlusTree::set_after_publish_hook`]; for testing only.
    #[cfg(test)]
    pub fn set_after_publish_hook(&self, hook: Option<AfterPublishHook>) {
        self.inner.set_after_publish_hook(hook);
    }

    // --- Test-only convenience methods (not used by the library itself) ---

    #[cfg(test)]
    pub fn search_with_root<K: AsRef<[u8]>>(
        &self,
        key: &K,
        root_id: NodeId,
    ) -> Result<Option<Vec<u8>>, TreeError> {
        self.inner.get_inner(key, root_id)
    }

    #[cfg(test)]
    pub fn put_with_root<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &self,
        key: K,
        value: V,
        root_id: NodeId,
    ) -> Result<WriteResult, TreeError> {
        let mut collector = TransactionTracker::new();
        self.put_with_root_tracked(key, value, root_id, &mut collector)
    }

    #[cfg(test)]
    pub fn put<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &self,
        key: K,
        value: V,
    ) -> Result<WriteResult, TreeError> {
        let _guard = self.inner.epoch_mgr.pin();
        let root_id = self.inner.get_root_id();
        self.put_with_root(key, value, root_id)
    }

    #[cfg(test)]
    pub fn delete_with_root<K: AsRef<[u8]>>(
        &self,
        key: &K,
        root_id: NodeId,
    ) -> Result<WriteResult, TreeError> {
        let mut collector = TransactionTracker::new();
        self.delete_with_root_tracked(key, root_id, &mut collector)?
            .ok_or_else(|| TreeError::NodeNotFound("key not found for deletion".to_string()))
    }

    #[cfg(test)]
    pub fn insert_with_root<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &self,
        key: K,
        value: V,
        root_id: NodeId,
    ) -> Result<WriteResult, TreeError> {
        self.put_with_root(key, value, root_id)
    }

    #[cfg(test)]
    pub fn insert<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &self,
        key: K,
        value: V,
    ) -> Result<WriteResult, TreeError> {
        self.put(key, value)
    }

    #[cfg(test)]
    pub fn get_metadata(&self) -> Metadata {
        self.inner.metadata()
    }

    /// Returns a forward range iterator scanning `[start, end)`.
    ///
    /// Pass `None` for `end` to scan from `start` to the end of the tree.
    pub fn search_range(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> Result<super::iterator::BPlusTreeIter<'_, S>, TreeError> {
        // Pin before reading the root, so its pages cannot be reclaimed before
        // the iterator pins. The iterator's own pin nests and keeps this epoch.
        let _guard = self.inner.epoch_mgr.pin();
        let root_id = self.inner.get_root_id();
        super::iterator::BPlusTreeIter::new(
            &self.inner.storage,
            root_id,
            &self.inner.epoch_mgr,
            start,
            end,
        )
    }

    /// Returns the shared epoch manager, borrowed from the tree: callers use
    /// it within a call, so no reference count is touched.
    pub fn epoch_mgr(&self) -> &EpochManager {
        &self.inner.epoch_mgr
    }

    /// See [`BPlusTree::hold_replaced_pages`].
    pub fn hold_replaced_pages(&self, txn_id: u64, pages: Vec<NodeId>) -> Vec<NodeId> {
        self.inner.hold_replaced_pages(txn_id, pages)
    }

    /// See [`BPlusTree::mirror_metadata`].
    pub fn mirror_metadata(&self) -> Result<Vec<NodeId>, CommitError> {
        self.inner.mirror_metadata()
    }

    /// See [`BPlusTree::take_held_pages`].
    pub fn take_held_pages(&self) -> Vec<NodeId> {
        self.inner.take_held_pages()
    }

    /// Runs a reclamation pass, freeing any deferred pages that are safe to
    /// reclaim (no reader is pinned at or before their epoch).
    pub fn reclaim_deferred(&self) -> Result<(), TreeError> {
        let safe_epoch = self.inner.epoch_mgr.oldest_active();
        self.inner
            .epoch_mgr
            .reclaim(safe_epoch)
            .into_iter()
            .try_for_each(|pid| self.inner.storage.free_node(pid))?;
        Ok(())
    }
}

impl<S, P> BPlusTree<S, P>
where
    S: NodeStorage + Send + Sync + 'static,
    P: PageStorage + Send + Sync + 'static,
{
    /// Opens a [`BPlusTree`] over the root and metadata in `meta`; writes
    /// nothing.
    ///
    /// `active_slot` is the metadata slot `meta` was read from; the next
    /// commit writes the other one.
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        storage: Arc<S>,
        page_storage: Arc<P>,
        meta: Metadata,
        meta_a: u64,
        meta_b: u64,
        active_slot: u64,
        key_format: KeyFormat,
        epoch_mgr: Arc<EpochManager>,
    ) -> Self {
        let id = meta.id;
        let order = meta.order;
        let word = PackedMeta::new(meta.root_node_id, meta.height, meta.txn_id).to_raw();
        let order_us = usize::try_from(order).expect("tree order fits in usize");
        Self {
            id,
            storage,
            page_storage,
            epoch_mgr,
            key_format,
            meta_a,
            meta_b,
            max_keys: order_us - 1,
            min_internal_keys: order_us.div_ceil(2) - 1,
            min_leaf_keys: (order_us - 1).div_ceil(2),
            committed: AtomicU128::new(word),
            order,
            meta_writes: std::sync::Mutex::new(MetaWrites::new(meta.txn_id, active_slot)),
            #[cfg(any(test, feature = "testing"))]
            after_publish_hook: std::sync::Mutex::new(None),
        }
    }

    /// Reads a node view from storage by its ID.
    fn read_node_view(&self, id: NodeId) -> Result<Option<NodeView>, TreeError> {
        Ok(self.storage.read_node_view(id)?)
    }

    /// Writes a node view to storage and records it with the transaction tracker.
    fn write_node_view(
        &self,
        node: &NodeView,
        tracker: &mut impl TxnTracker,
    ) -> Result<u64, TreeError> {
        let new_id = self.storage.write_node_view(node)?;
        tracker.add_new(new_id);
        tracker.mark_dirty(new_id);
        Ok(new_id)
    }

    /// Returns the path to the leaf where `key` belongs, without fully decoding nodes.
    pub fn get_insertion_path<K: AsRef<[u8]>>(
        &self,
        key: K,
        root_id: NodeId,
    ) -> Result<(Vec<PathNode>, bool), TreeError> {
        let mut path = vec![];
        let mut current_id = root_id;
        // Find insertion point
        loop {
            match self.storage.read_node_view(current_id)? {
                Some(node) => match &node {
                    NodeView::Leaf { .. } => {
                        let mut found = false;
                        let i = match node.lower_bound(key.as_ref()) {
                            Ok(i) => {
                                found = true;
                                i
                            }
                            Err(i) => i,
                        };
                        path.push((current_id, i));
                        return Ok((path, found));
                    }
                    NodeView::Internal { .. } => {
                        let i = match node.lower_bound(key.as_ref()) {
                            Ok(i) => i + 1,
                            Err(i) => i,
                        };
                        path.push((current_id, i));
                        let child_id = node.child_ptr_at(i)?;
                        current_id = child_id;
                    }
                },
                None => {
                    // Node not found, this should not happen as we are traversing the path
                    return Err(TreeError::Invariant("node not found while traversing path"));
                }
            }
        }
    }

    /// Inserts a key-value pair starting from `root_id`.
    pub fn put_inner<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &self,
        key: K,
        value: V,
        root_id: NodeId,
        track: &mut impl TxnTracker,
    ) -> Result<NodeId, TreeError> {
        let key_bytes = key.as_ref();
        let val_bytes = value.as_ref();

        // Reject entries that can never fit — no amount of splitting helps.
        if key_bytes.len() > MAX_KEY_LEN {
            return Err(TreeError::KeyTooLarge {
                key_len: key_bytes.len(),
                max_len: MAX_KEY_LEN,
            });
        }
        let payload = key_bytes.len() + val_bytes.len();
        if payload > MAX_ENTRY_PAYLOAD {
            return Err(TreeError::EntryTooLarge {
                key_len: key_bytes.len(),
                val_len: val_bytes.len(),
                max_len: MAX_ENTRY_PAYLOAD,
            });
        }

        // Caller must hold an epoch guard — pinning here would nest with an
        // outer guard and the inner Drop would remove the thread's epoch entry.
        let mut current_root = root_id;

        loop {
            let (mut path, found) = self.get_insertion_path(key_bytes, current_root)?;
            let (leaf_node_id, idx) = path
                .pop()
                .ok_or(TreeError::Invariant("insertion path is empty"))?;
            let mut leaf_node = self.storage.read_node_view(leaf_node_id)?.ok_or_else(|| {
                TreeError::NodeNotFound(format!("Leaf node with ID {leaf_node_id} not found"))
            })?;

            let NodeView::Leaf { .. } = &mut leaf_node else {
                return Err(TreeError::Invariant(
                    "expected leaf node at insertion point",
                ));
            };

            if found {
                match leaf_node.replace_at(idx, val_bytes) {
                    Ok(()) => {}
                    Err(NodeViewError::Page(PageError::PageFull {})) => {
                        // Value arena full (new value larger than old).
                        // Split the leaf, then retry — the loop will find the
                        // key again in the correct half and overwrite there.
                        current_root = self.handle_leaf_split(path, leaf_node, track)?;
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                }
            } else {
                match leaf_node.insert_at(idx, key_bytes, val_bytes) {
                    Ok(()) => {}
                    Err(NodeViewError::Page(PageError::PageFull {})) => {
                        // Page is physically full before reaching max_keys.
                        // Split the leaf (without the new entry), propagate the
                        // split upward, then loop to retry the insert from the
                        // new root.  This handles recursive physical splits
                        // naturally — each iteration makes progress by reducing
                        // entries per leaf.
                        current_root = self.handle_leaf_split(path, leaf_node, track)?;
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                }
            }

            let base_height = track.staged_height().unwrap_or_else(|| self.get_height());
            track.record_staged_height(base_height);

            if leaf_node.keys_len() > self.max_keys {
                return self.handle_leaf_split(path, leaf_node, track);
            }
            return self.write_and_propagate(path, &leaf_node, track);
        }
    }

    /// Splits an overfull leaf node and propagates the new separator key upward.
    // The leaf is consumed by the split; one 4 KB copy is small next to the
    // page writes it leads to.
    #[allow(clippy::large_types_passed_by_value)]
    fn handle_leaf_split(
        &self,
        path: Vec<(NodeId, usize)>,
        leaf_node: NodeView,
        track: &mut impl TxnTracker,
    ) -> Result<NodeId, TreeError> {
        // A leaf with no parent is the root: the split replaces it with a new root
        // above two new leaves, and no ancestor update will retire it.
        if path.is_empty() {
            if let Some(old_root) = leaf_node.page_id() {
                track.reclaim(old_root);
            }
        }
        let SplitResult::SplitNodes {
            left_node,
            right_node,
            split_key,
        } = Self::split_leaf_node(leaf_node)?;
        let right_id = self.write_node_view(&right_node, track)?;
        let left_id = self.write_node_view(&left_node, track)?;

        self.propagate_split(path, left_id, right_id, split_key, track)
    }

    /// Splits a leaf node in half and returns both halves plus the first key of the right half.
    fn split_leaf_node(mut leaf_node: NodeView) -> Result<SplitResult<NodeView>, TreeError> {
        if let NodeView::Leaf { .. } = &mut leaf_node {
            // Each half must keep at least one key: an empty leaf with a
            // separator equal to its sibling's first key misroutes lookups.
            if leaf_node.keys_len() < 2 {
                return Err(TreeError::Invariant(
                    "cannot split a leaf with fewer than 2 keys",
                ));
            }
            let mid = leaf_node.keys_len() / 2;
            let right_node = leaf_node.split_off(mid)?;
            let split_key = right_node.first_key()?;

            Ok(SplitResult::SplitNodes {
                left_node: leaf_node,
                right_node,
                split_key,
            })
        } else {
            Err(TreeError::Invariant("expected leaf node for splitting"))
        }
    }

    /// Splits an internal node in half and returns both halves plus the middle key to push up.
    fn split_internal_node(
        mut internal_node: NodeView,
    ) -> Result<SplitResult<NodeView>, TreeError> {
        if let NodeView::Internal { .. } = &mut internal_node {
            let mid = internal_node.keys_len() / 2;
            let split_idx = mid + 1;
            let right_node = internal_node.split_off(split_idx)?;
            let split_key = internal_node.pop_key()?.ok_or(TreeError::Invariant(
                "internal node has no mid key for split",
            ))?;

            Ok(SplitResult::SplitNodes {
                left_node: internal_node,
                right_node,
                split_key,
            })
        } else {
            Err(TreeError::Invariant("expected internal node for splitting"))
        }
    }

    /// Writes a node and propagates the new ID up the parent path.
    ///
    /// If the node's `page_id` is in the dirty set, it is rewritten in place
    /// (no new page allocation) and propagation is skipped entirely since
    /// the page ID is unchanged.
    fn write_and_propagate(
        &self,
        path: Vec<(u64, usize)>,
        node: &NodeView,
        track: &mut impl TxnTracker,
    ) -> Result<NodeId, TreeError> {
        if let Some(pid) = node.page_id() {
            if track.is_dirty(pid) {
                // Node was allocated in this transaction — rewrite in place.
                // Page ID is unchanged so no parent update is needed.
                self.storage.write_node_view_at_offset(node, pid)?;
                // Return the root (first element of path), or this node's ID if it is the root.
                let root_id = path.first().map_or(pid, |(id, _)| *id);
                return Ok(root_id);
            }
        }
        let new_node_id = self.write_node_view(node, track)?;
        if path.is_empty() {
            // `node` is the root: its new copy replaces it, and with no parent to
            // update, nothing else retires the old page.
            if let Some(old_root) = node.page_id() {
                track.reclaim(old_root);
            }
            Ok(new_node_id)
        } else {
            let new_root = self.propagate_node_update(path, new_node_id, track)?;
            Ok(new_root)
        }
    }

    /// Propagates a node update up the parent path, rewriting each ancestor.
    ///
    /// When a parent is in the dirty set (allocated during this transaction),
    /// it is rewritten in place — the page ID doesn't change, so no further
    /// propagation is needed and the loop breaks early.
    fn propagate_node_update(
        &self,
        mut path: Vec<(NodeId, usize)>,
        mut updated_child_id: NodeId,
        track: &mut impl TxnTracker,
    ) -> Result<NodeId, TreeError> {
        // Remember the root so we can return it even if we break early.
        let old_root = path.first().map(|(id, _)| *id);
        let root_id = old_root.unwrap_or(updated_child_id);

        while let Some((parent_id, insert_pos)) = path.pop() {
            let mut parent_node = self.storage.read_node_view(parent_id)?.ok_or_else(|| {
                TreeError::NodeNotFound(format!("Parent node {parent_id} not found"))
            })?;

            let NodeView::Internal { .. } = parent_node else {
                return Err(TreeError::Invariant(
                    "expected internal node while updating parents",
                ));
            };
            if insert_pos > parent_node.keys_len() + 1 {
                return Err(TreeError::Invariant(
                    "insert position out of bounds for parent node",
                ));
            }
            // Reclaim the original child and replace its pointer.
            track.reclaim(parent_node.child_ptr_at(insert_pos)?);
            parent_node.replace_child_at(insert_pos, updated_child_id)?;

            if track.is_dirty(parent_id) {
                // Parent was allocated in this transaction — mutate in place.
                // Page ID is unchanged so no ancestors need updating.
                self.storage
                    .write_node_view_at_offset(&parent_node, parent_id)?;
                return Ok(root_id);
            }

            updated_child_id = self.write_node_view(&parent_node, track)?;
        }
        // Every ancestor was copied, the root last. Each copied node was retired
        // by its parent's iteration; the root has none, so retire it here.
        if let Some(old_root) = old_root {
            track.reclaim(old_root);
        }
        Ok(updated_child_id)
    }

    /// Propagates a node split up the parent path, creating a new root if needed.
    fn propagate_split(
        &self,
        mut path: Vec<(NodeId, usize)>,
        mut left: NodeId,
        mut right: NodeId,
        mut key: Vec<u8>,
        track: &mut impl TxnTracker,
    ) -> Result<NodeId, TreeError> {
        let old_root = path.first().map(|(id, _)| *id);
        while let Some((parent_id, insert_pos)) = path.pop() {
            let Some(mut node) = self.storage.read_node_view(parent_id)? else {
                return Err(TreeError::NodeNotFound(format!(
                    "Parent node {parent_id} not found"
                )));
            };
            let NodeView::Internal { .. } = &mut node else {
                return Err(TreeError::Invariant(
                    "expected internal node in propagation path",
                ));
            };
            let left_child_prev = node.child_ptr_at(insert_pos)?;
            track.reclaim(left_child_prev);

            // Replace the old child with the new left child (no size change).
            node.replace_child_at(insert_pos, left)?;

            match node.insert_separator_at(insert_pos, &key, right) {
                Ok(()) => {
                    // No further overflow: write the updated parent and return.
                    if node.keys_len() <= self.max_keys {
                        return self.write_and_propagate(path, &node, track);
                    }
                    // Parent itself overflowed (logical); split it and continue up.
                    let SplitResult::SplitNodes {
                        left_node,
                        right_node,
                        split_key,
                    } = Self::split_internal_node(node)?;

                    left = self.write_node_view(&left_node, track)?;
                    right = self.write_node_view(&right_node, track)?;
                    key = split_key;
                }
                Err(NodeViewError::Page(PageError::PageFull {})) => {
                    // Internal page is physically full before reaching max_keys.
                    // The old child at insert_pos has already been replaced with
                    // `left`. Split around the new separator by bytes, so both
                    // halves fit whatever the key lengths.
                    let (left_node, right_node, split_key) =
                        node.split_internal_with_separator(insert_pos, &key, right)?;
                    left = self.write_node_view(&left_node, track)?;
                    right = self.write_node_view(&right_node, track)?;
                    key = split_key;
                }
                Err(e) => return Err(e.into()),
            }
        }

        // The old root split too, so a new root goes above it. Splitting replaced
        // the old root (even one staged earlier in this transaction), and no
        // parent update retires it. A root leaf is retired by `handle_leaf_split`.
        if let Some(old_root) = old_root {
            track.reclaim(old_root);
        }
        let mut new_root = NodeView::new_internal(self.key_format);
        new_root.write_leftmost_child(left)?;
        new_root.insert_separator_at(0, &key, right)?;

        let new_root_id = self.write_node_view(&new_root, track)?;
        let base_height = track.staged_height().unwrap_or_else(|| self.get_height());
        track.record_staged_height(base_height + 1);

        Ok(new_root_id)
    }

    /// Searches for a key and returns its value, or `None` if not found.
    pub fn get<K: AsRef<[u8]>>(&self, key: K) -> Result<Option<Vec<u8>>, TreeError> {
        let _guard = self.epoch_mgr.pin();
        let root_id = self.get_root_id();
        self.get_inner(key, root_id)
    }

    /// Returns `true` if the key exists in the tree, without copying the value.
    pub fn contains_key<K: AsRef<[u8]>>(&self, key: K) -> Result<bool, TreeError> {
        let _guard = self.epoch_mgr.pin();
        let root_id = self.get_root_id();
        self.contains_key_inner(key, root_id)
    }

    /// Returns `true` if the key exists starting from `root_id`, without copying the value.
    pub fn contains_key_inner<K: AsRef<[u8]>>(
        &self,
        key: K,
        root_id: NodeId,
    ) -> Result<bool, TreeError> {
        let mut current_id = root_id;

        loop {
            match self.storage.read_node_view(current_id)? {
                Some(node) => match &node {
                    NodeView::Leaf { .. } => {
                        return Ok(node.lower_bound(key.as_ref()).is_ok());
                    }
                    NodeView::Internal { .. } => {
                        let i = match node.lower_bound(key.as_ref()) {
                            Ok(i) => i + 1,
                            Err(i) => i,
                        };
                        current_id = node.child_ptr_at(i)?;
                    }
                },
                None => {
                    return Err(TreeError::Invariant("node not found during search"));
                }
            }
        }
    }

    /// Searches for a key starting from `root_id` and returns its value, or `None` if not found.
    pub fn get_inner<K: AsRef<[u8]>>(
        &self,
        key: K,
        root_id: NodeId,
    ) -> Result<Option<Vec<u8>>, TreeError> {
        // Caller must hold an epoch guard.
        let mut current_id = root_id;

        loop {
            match self.storage.read_node_view(current_id)? {
                Some(node) => match &node {
                    NodeView::Leaf { .. } => {
                        match node.lower_bound(key.as_ref()) {
                            Ok(i) => {
                                let vb = node.value_bytes_at(i)?;
                                return Ok(Some(vb.to_vec()));
                            }
                            Err(_) => {
                                return Ok(None);
                            }
                        };
                    }
                    NodeView::Internal { .. } => {
                        let i = match node.lower_bound(key.as_ref()) {
                            Ok(i) => i + 1,
                            Err(i) => i,
                        };
                        current_id = node.child_ptr_at(i)?;
                    }
                },
                None => {
                    return Err(TreeError::Invariant("node not found during search"));
                }
            }
        }
    }

    /// Deletes a key starting from `root_id` and handles any resulting leaf underflow.
    pub fn delete_inner<K: AsRef<[u8]>>(
        &self,
        key: K,
        root_id: NodeId,
        track: &mut impl TxnTracker,
    ) -> Result<DeleteResult<NodeId>, TreeError> {
        // Caller must hold an epoch guard.
        let (mut path, found) = self.get_insertion_path(key, root_id)?;
        let (leaf_node_id, idx) = path
            .pop()
            .ok_or(TreeError::Invariant("insertion path is empty"))?;

        if !found {
            return Ok(DeleteResult::NotFound);
        }

        let mut leaf_node = self.storage.read_node_view(leaf_node_id)?.ok_or_else(|| {
            TreeError::NodeNotFound(format!("Leaf node with ID {leaf_node_id} not found"))
        })?;

        let NodeView::Leaf { .. } = &mut leaf_node else {
            return Err(TreeError::Invariant("expected leaf node at deletion point"));
        };

        leaf_node.delete_at(idx)?;

        // Height may decrease later if the root collapses.
        let base_height = track.staged_height().unwrap_or_else(|| self.get_height());
        track.record_staged_height(base_height);

        // No underflow if the node has enough keys or it is the root.
        if leaf_node.entry_count() >= self.min_leaf_keys || path.is_empty() {
            let new_root_id = self.write_and_propagate(path, &leaf_node, track)?;
            return Ok(DeleteResult::Deleted(new_root_id));
        }

        let new_root_id = self.handle_underflow(path, leaf_node, track)?;
        Ok(DeleteResult::Deleted(new_root_id))
    }

    /// Resolves underflow for leaf and internal nodes by borrowing or merging with siblings.
    fn handle_underflow(
        &self,
        mut path: Vec<(NodeId, usize)>,
        mut node: NodeView,
        track: &mut impl TxnTracker,
    ) -> Result<NodeId, TreeError> {
        while let Some((parent_id, idx)) = path.pop() {
            let Some(mut parent_node) = self.storage.read_node_view(parent_id)? else {
                return Err(TreeError::NodeNotFound(format!(
                    "Parent node {parent_id} not found"
                )));
            };
            {
                let NodeView::Internal { .. } = &mut parent_node else {
                    return Err(TreeError::Invariant("expected internal node as parent"));
                };
                // Try borrowing from a sibling first; on success the parent key count is unchanged.
                if idx > 0 && self.try_borrow_from_left(&mut node, &mut parent_node, idx, track)? {
                    return self.write_and_propagate(path, &parent_node, track);
                }
                if (idx < parent_node.keys_len())
                    && self.try_borrow_from_right(&mut node, &mut parent_node, idx, track)?
                {
                    return self.write_and_propagate(path, &parent_node, track);
                }
                // Borrowing failed; try merging with a sibling.
                let mut merged = None;
                if let Some(id) =
                    self.try_merge_with_left(&mut node, &mut parent_node, idx, track)?
                {
                    merged = Some(id);
                } else if let Some(id) =
                    self.try_merge_with_right(&mut node, &mut parent_node, idx, track)?
                {
                    merged = Some(id);
                }
                if merged.is_some() {
                    // Parent underflowed after merge.
                    if parent_node.keys_len() < self.min_internal_keys {
                        // Handle root underflow: collapse the root if it has a single child.
                        if path.is_empty() {
                            if parent_node.children_len()? == 1 {
                                track.reclaim(parent_id);
                                let bh = track.staged_height().unwrap_or_else(|| self.get_height());
                                track.record_staged_height(bh.saturating_sub(1));
                                return Ok(parent_node.child_ptr_at(0)?);
                            }
                            return self.write_and_propagate(path, &parent_node, track);
                        }
                        // Continue resolving underflow up the tree.
                        node = parent_node;
                        continue;
                    }
                    // Parent is still balanced; write and return.
                    return self.write_and_propagate(path, &parent_node, track);
                }
                // Neither borrow nor merge succeeded.  With variable-size
                // entries the combined physical size of two underfull nodes
                // can exceed a page even when the key count is within bounds.
                // Accept the underfull node as-is rather than violating an
                // invariant — the tree remains correct, just slightly unbalanced.
                let new_node_id = self.write_node_view(&node, track)?;
                let current_child_id = parent_node.child_ptr_at(idx)?;
                track.reclaim(current_child_id);
                parent_node.replace_child_at(idx, new_node_id)?;
                return self.write_and_propagate(path, &parent_node, track);
            }
        }
        Err(TreeError::Invariant("node underflow could not be resolved"))
    }

    /// Borrows a key (and child pointer for internal nodes) from the left
    /// sibling, all or nothing: [`Self::borrow_from_left`] runs on copies of
    /// `node` and the parent, written back only if the borrow succeeds. If a
    /// page cannot take its new key (the parent's new separator can be much
    /// longer than the old one), returns `false` with nothing changed, and the
    /// caller tries a merge. Every size-changing step comes before any page is
    /// written or retired, so a `PageFull` leaves no trace.
    fn try_borrow_from_left(
        &self,
        node: &mut NodeView,
        parent_node: &mut NodeView,
        idx: usize,
        track: &mut impl TxnTracker,
    ) -> Result<bool, TreeError> {
        let mut node_copy = *node;
        let mut parent_copy = *parent_node;
        match self.borrow_from_left(&mut node_copy, &mut parent_copy, idx, track) {
            Ok(true) => {
                *node = node_copy;
                *parent_node = parent_copy;
                Ok(true)
            }
            Ok(false) | Err(TreeError::NodeView(NodeViewError::Page(PageError::PageFull {}))) => {
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// See [`Self::try_borrow_from_left`]; changes `node` and `parent_node` in place.
    fn borrow_from_left(
        &self,
        node: &mut NodeView,
        parent_node: &mut NodeView,
        idx: usize,
        track: &mut impl TxnTracker,
    ) -> Result<bool, TreeError> {
        if idx == 0 {
            return Ok(false);
        }
        // The separator key in the parent sits one position to the left of the current child.
        let parent_key_idx = idx - 1;
        let left_child_idx = idx - 1;
        let left_sibling_id = parent_node.child_ptr_at(left_child_idx)?;
        let Some(mut left_sibling) = self.storage.read_node_view(left_sibling_id)? else {
            return Err(TreeError::NodeNotFound(format!(
                "Left sibling id: {left_sibling_id} not found"
            )));
        };
        match (&mut left_sibling, &mut *node) {
            (NodeView::Leaf { .. }, NodeView::Leaf { .. }) => {
                if left_sibling.keys_len() > self.min_leaf_keys {
                    let borrowed_key = left_sibling.key_bytes_at(left_sibling.keys_len() - 1)?;
                    let borrowed_value =
                        left_sibling.value_bytes_at(left_sibling.keys_len() - 1)?;
                    match node.insert_at(0, borrowed_key, borrowed_value) {
                        Ok(()) => {}
                        Err(NodeViewError::Page(PageError::PageFull {})) => return Ok(false),
                        Err(e) => return Err(e.into()),
                    }

                    // The separator must always equal the first key of the right child.
                    parent_node.replace_key_at(parent_key_idx, borrowed_key)?;
                    left_sibling.delete_at(left_sibling.keys_len() - 1)?;
                } else {
                    return Ok(false);
                }
            }
            (NodeView::Internal { .. }, NodeView::Internal { .. }) => {
                if left_sibling.keys_len() > self.min_internal_keys {
                    let borrowed_key = left_sibling.key_bytes_at(left_sibling.keys_len() - 1)?;
                    let borrowed_child =
                        left_sibling.child_ptr_at(left_sibling.children_len()? - 1)?;
                    let separator_key = parent_node.key_bytes_at(parent_key_idx)?;
                    match node.push_front(separator_key, borrowed_child) {
                        Ok(()) => {}
                        Err(NodeViewError::Page(PageError::PageFull {})) => return Ok(false),
                        Err(e) => return Err(e.into()),
                    }

                    // Update the parent key with the borrowed key
                    parent_node.replace_key_at(parent_key_idx, borrowed_key)?;
                    left_sibling.delete_at(left_sibling.keys_len() - 1)?;
                } else {
                    return Ok(false);
                }
            }
            _ => {
                return Err(TreeError::Invariant("mismatched node types for borrow"));
            }
        }
        let new_node_id = self.write_node_view(node, track)?;
        let new_left_node_id = self.write_node_view(&left_sibling, track)?;

        track.reclaim(left_sibling_id);
        parent_node.replace_child_at(left_child_idx, new_left_node_id)?;

        let current_child_id = parent_node.child_ptr_at(idx)?;
        track.reclaim(current_child_id);

        parent_node.replace_child_at(idx, new_node_id)?;

        Ok(true)
    }

    /// Borrows a key (and child pointer for internal nodes) from the right
    /// sibling, all or nothing: [`Self::borrow_from_right`] runs on copies of
    /// `node` and the parent, written back only if the borrow succeeds. If a
    /// page cannot take its new key (the parent's new separator can be much
    /// longer than the old one), returns `false` with nothing changed, and the
    /// caller tries a merge. Every size-changing step comes before any page is
    /// written or retired, so a `PageFull` leaves no trace.
    fn try_borrow_from_right(
        &self,
        node: &mut NodeView,
        parent_node: &mut NodeView,
        idx: usize,
        track: &mut impl TxnTracker,
    ) -> Result<bool, TreeError> {
        let mut node_copy = *node;
        let mut parent_copy = *parent_node;
        match self.borrow_from_right(&mut node_copy, &mut parent_copy, idx, track) {
            Ok(true) => {
                *node = node_copy;
                *parent_node = parent_copy;
                Ok(true)
            }
            Ok(false) | Err(TreeError::NodeView(NodeViewError::Page(PageError::PageFull {}))) => {
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// See [`Self::try_borrow_from_right`]; changes `node` and `parent_node` in place.
    fn borrow_from_right(
        &self,
        node: &mut NodeView,
        parent_node: &mut NodeView,
        idx: usize,
        track: &mut impl TxnTracker,
    ) -> Result<bool, TreeError> {
        if idx >= parent_node.keys_len() {
            return Ok(false);
        }
        let parent_key_idx = idx;
        let right_sibling_id = parent_node.child_ptr_at(idx + 1)?;
        let Some(mut right_sibling) = self.storage.read_node_view(right_sibling_id)? else {
            return Err(TreeError::NodeNotFound(format!(
                "Right sibling id: {right_sibling_id} not found"
            )));
        };
        match (&mut *node, &mut right_sibling) {
            (NodeView::Leaf { .. }, NodeView::Leaf { .. }) => {
                if right_sibling.keys_len() > self.min_leaf_keys {
                    let borrowed_key = right_sibling.key_bytes_at(0)?;
                    let borrowed_value = right_sibling.value_bytes_at(0)?;
                    match node.insert_at(
                        node.keys_len(),
                        borrowed_key.as_bytes(),
                        borrowed_value.as_bytes(),
                    ) {
                        Ok(()) => {}
                        Err(NodeViewError::Page(PageError::PageFull {})) => return Ok(false),
                        Err(e) => return Err(e.into()),
                    }
                    right_sibling.delete_at(0)?;

                    // Separator must equal the new first key of the right sibling.
                    let separator_key = right_sibling.key_bytes_at(0)?;
                    parent_node.replace_key_at(parent_key_idx, separator_key.as_bytes())?;
                } else {
                    return Ok(false);
                }
            }
            (NodeView::Internal { .. }, NodeView::Internal { .. }) => {
                if right_sibling.keys_len() > self.min_internal_keys {
                    // Rotate: pull separator from parent down into the left node,
                    // push the right sibling's first key up into the parent.
                    let separator_key = parent_node.key_at(parent_key_idx)?;
                    let right_first_key = right_sibling.delete_key_at(0)?;
                    parent_node.replace_key_at(parent_key_idx, right_first_key.as_bytes())?;
                    let borrowed_child = right_sibling.child_ptr_at(0)?;
                    node.insert_separator_at(node.keys_len(), &separator_key, borrowed_child)?;
                    right_sibling.delete_child_at(0)?;
                } else {
                    return Ok(false);
                }
            }
            _ => {
                return Err(TreeError::Invariant("mismatched node types for borrow"));
            }
        }
        let new_node_id = self.write_node_view(node, track)?;
        let new_right_node_id = self.write_node_view(&right_sibling, track)?;

        track.reclaim(right_sibling_id);
        parent_node.replace_child_at(idx + 1, new_right_node_id)?;
        let current_child_id = parent_node.child_ptr_at(idx)?;
        track.reclaim(current_child_id);
        parent_node.replace_child_at(idx, new_node_id)?;

        Ok(true)
    }

    /// Attempts to merge the current node into its left sibling.
    fn try_merge_with_left(
        &self,
        node: &mut NodeView,
        parent_node: &mut NodeView,
        idx: usize,
        track: &mut impl TxnTracker,
    ) -> Result<Option<NodeId>, TreeError> {
        if idx == 0 {
            return Ok(None);
        }
        let left_child_idx = idx - 1;
        let left_sibling_id = parent_node.child_ptr_at(left_child_idx)?;
        let parent_key_idx = idx - 1;
        let Some(mut left_sibling) = self.storage.read_node_view(left_sibling_id)? else {
            return Err(TreeError::NodeNotFound(format!(
                "Left sibling id: {left_sibling_id} not found"
            )));
        };
        match (&mut left_sibling, &mut *node) {
            (NodeView::Leaf { .. }, NodeView::Leaf { .. }) => {
                if left_sibling.keys_len() + node.keys_len() > self.max_keys
                    || !left_sibling.can_merge_physically(node)
                {
                    return Ok(None);
                }
                let merged_node = self.merge_leaves(&mut left_sibling, node)?;
                let merged_node_id = self.write_node_view(merged_node, track)?;

                track.reclaim(parent_node.child_ptr_at(idx)?);
                track.reclaim(left_sibling_id);
                // Drop the separator and `node`'s pointer (child `idx`); the
                // left pointer then points to the merged node.
                parent_node.delete_at(parent_key_idx)?;
                parent_node.replace_child_at(left_child_idx, merged_node_id)?;
                Ok(Some(merged_node_id))
            }
            (NodeView::Internal { .. }, NodeView::Internal { .. }) => {
                let separator_key = parent_node.key_bytes_at(parent_key_idx)?.to_vec();
                let Some(merged_node) = self.merge_internal(&left_sibling, &separator_key, node)?
                else {
                    return Ok(None);
                };
                // The merge fits: only now change the parent.
                let merged_node_id = self.write_node_view(&merged_node, track)?;
                track.reclaim(parent_node.child_ptr_at(idx)?);
                track.reclaim(left_sibling_id);
                parent_node.delete_at(parent_key_idx)?;
                parent_node.replace_child_at(left_child_idx, merged_node_id)?;
                Ok(Some(merged_node_id))
            }
            _ => Err(TreeError::Invariant("mismatched node types for merge")),
        }
    }

    /// Builds the merge of two adjacent internal nodes: `left`'s entries, the
    /// parent's `separator` (pulled down, pointing to `right`'s first child),
    /// then `right`'s entries. Returns `None`, changing nothing, if the result
    /// would exceed `max_keys` or not fit in a page; the separator's bytes
    /// count, so this is decided by trying the merge on a copy.
    fn merge_internal(
        &self,
        left: &NodeView,
        separator: &[u8],
        right: &NodeView,
    ) -> Result<Option<NodeView>, TreeError> {
        if left.keys_len() + 1 + right.keys_len() > self.max_keys {
            return Ok(None);
        }
        let mut merged = *left;
        let attempt = merged
            .insert_separator_at(merged.keys_len(), separator, right.child_ptr_at(0)?)
            .and_then(|()| merged.merge_into(right));
        match attempt {
            Ok(()) => Ok(Some(merged)),
            Err(NodeViewError::Page(PageError::PageFull {})) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Attempts to merge the current node with its right sibling.
    fn try_merge_with_right(
        &self,
        node: &mut NodeView,
        parent_node: &mut NodeView,
        idx: usize,
        track: &mut impl TxnTracker,
    ) -> Result<Option<NodeId>, TreeError> {
        let right_idx = idx + 1;
        if right_idx >= parent_node.children_len()? {
            return Ok(None);
        }

        let right_sibling_id = parent_node.child_ptr_at(right_idx)?;
        let parent_key_idx = idx;
        let Some(mut right_sibling) = self.storage.read_node_view(right_sibling_id)? else {
            return Err(TreeError::NodeNotFound(format!(
                "Right sibling id: {right_sibling_id} not found"
            )));
        };
        match (&mut *node, &mut right_sibling) {
            (NodeView::Leaf { .. }, NodeView::Leaf { .. }) => {
                if node.keys_len() + right_sibling.keys_len() > self.max_keys
                    || !node.can_merge_physically(&right_sibling)
                {
                    return Ok(None);
                }
                let merged_node = self.merge_leaves(node, &right_sibling)?;
                let merged_node_id = self.write_node_view(merged_node, track)?;
                track.reclaim(parent_node.child_ptr_at(right_idx)?);
                track.reclaim(parent_node.child_ptr_at(idx)?);
                // Drop the separator and the right sibling's pointer (child
                // `idx + 1`); child `idx` then points to the merged node.
                parent_node.delete_at(parent_key_idx)?;
                parent_node.replace_child_at(idx, merged_node_id)?;
                Ok(Some(merged_node_id))
            }
            (NodeView::Internal { .. }, NodeView::Internal { .. }) => {
                let separator_key = parent_node.key_bytes_at(parent_key_idx)?.to_vec();
                let Some(merged_node) =
                    self.merge_internal(node, &separator_key, &right_sibling)?
                else {
                    return Ok(None);
                };
                // The merge fits: only now change the parent.
                let merged_node_id = self.write_node_view(&merged_node, track)?;
                track.reclaim(parent_node.child_ptr_at(right_idx)?);
                track.reclaim(parent_node.child_ptr_at(idx)?);
                parent_node.delete_at(parent_key_idx)?;
                parent_node.replace_child_at(idx, merged_node_id)?;
                Ok(Some(merged_node_id))
            }
            _ => Err(TreeError::Invariant("mismatched node types for merge")),
        }
    }

    /// Appends the leaf `right_node`'s entries to the leaf `left_node` and
    /// returns it. Internal nodes merge through [`Self::merge_internal`], which
    /// also pulls down the parent's separator.
    fn merge_leaves<'a>(
        &self,
        left_node: &'a mut NodeView,
        right_node: &NodeView,
    ) -> Result<&'a NodeView, TreeError> {
        if left_node.is_internal() || right_node.is_internal() {
            return Err(TreeError::Invariant("merge_leaves on a non-leaf node"));
        }
        if left_node.keys_len() + right_node.keys_len() > self.max_keys {
            return Err(TreeError::Invariant("merge would exceed max keys"));
        }
        left_node.merge_into(right_node)?;
        Ok(left_node)
    }

    /// Attempts to commit staged metadata via a lock-free compare-and-exchange.
    pub fn try_commit(
        &self,
        base_version: &BaseVersion,
        new_meta: StagedMetadata,
    ) -> Result<(), CommitError> {
        // Fails the commit before anything is published or written. The
        // action's argument names the tree (`return(<tree id>)`): failpoints
        // are process-wide, so this lets a test fail one tree's commits while
        // tests on other trees run in parallel.
        #[cfg(feature = "failpoints")]
        if let Some(target) = fail::eval("tree::commit::try_commit_failure", |arg| arg) {
            if target.as_deref() == Some(self.id.to_string().as_str()) {
                return Err(CommitError::Injected);
            }
        }

        // The base word captured at transaction start is the compare-exchange expected
        // value. Its monotonic `txn_id` is the authoritative sequence number — on a
        // successful CAS the base equals the live word, so the new id is base.txn + 1.
        let expected = base_version.base_word;
        let base = PackedMeta::from_raw(expected);
        let new_txn_id = base.txn_id() + 1;
        let new_word = PackedMeta::new(new_meta.root_id, new_meta.height, new_txn_id);

        let result = self.committed.compare_exchange(
            expected,
            new_word.to_raw(),
            Ordering::SeqCst,
            Ordering::Relaxed,
        );

        match result {
            // CAS succeeded; the new root word is published. Make it durable.
            Ok(_) => {
                #[cfg(any(test, feature = "testing"))]
                {
                    let hook = self.after_publish_hook.lock().unwrap().clone();
                    if let Some(hook) = hook {
                        hook(new_txn_id);
                    }
                }
                // Reconstruct the full on-disk metadata record (checksum is filled in by
                // the metadata manager on write).
                let metadata = Metadata {
                    root_node_id: new_meta.root_id,
                    id: self.id,
                    txn_id: new_txn_id,
                    height: new_meta.height,
                    order: self.order,
                    size: 0,
                    checksum: 0,
                };

                // From here on the root is published. A failure leaves it published but not
                // durable; it is not rolled back, since a reader may already have seen it and a
                // later writer may already have committed on top of it.
                // Flush pages first: metadata must not reach disk before the pages it points to.
                self.storage
                    .flush()
                    .map_err(|e| CommitError::NotDurable(format!("flushing node pages: {e}")))?;
                let write = self.write_metadata_if_newest(&metadata)?;
                // Makes this commit's record durable, or a newer one that replaced it: that
                // record reached the page cache before this flush started.
                self.storage
                    .flush()
                    .map_err(|e| CommitError::NotDurable(format!("flushing metadata: {e}")))?;
                // So is every earlier write.
                self.meta_writes.lock().unwrap().mark_durable(write);
                // The new root is durable. Advance the epoch, so the caller can
                // retire the replaced pages at an epoch newer than any reader of the
                // old root; the caller then runs the reclaim pass
                // (`WriteTransaction::commit`).
                self.epoch_mgr.advance();

                Ok(())
            }
            Err(_) => {
                // CAS lost the race; the caller must rebase.
                Err(CommitError::RebaseRequired)
            }
        }
    }

    /// Returns a snapshot of the current committed publish state (root, height, txn).
    #[inline]
    fn snapshot(&self) -> PackedMeta {
        PackedMeta::from_raw(self.committed.load(Ordering::Acquire))
    }

    /// Returns the raw committed publish word, for use as a compare-exchange base.
    pub fn base_word(&self) -> u128 {
        self.committed.load(Ordering::Acquire)
    }

    /// Reconstructs a full [`Metadata`] from the publish word plus the out-of-word
    /// fields (`id`, `order`). `size` is reserved and always 0 (the count is
    /// not stored; see [`Self::count_entries`]). `checksum` is recomputed when
    /// written to disk.
    #[cfg(test)]
    const fn reconstruct(&self, p: PackedMeta) -> Metadata {
        Metadata {
            root_node_id: p.root_node_id(),
            id: self.id,
            txn_id: p.txn_id(),
            height: p.height(),
            order: self.order,
            size: 0,
            checksum: 0,
        }
    }

    /// Returns a copy of the current committed metadata.
    #[cfg(test)]
    pub fn metadata(&self) -> Metadata {
        self.reconstruct(self.snapshot())
    }

    /// Returns the current committed root node ID.
    pub fn get_root_id(&self) -> NodeId {
        self.snapshot().root_node_id()
    }

    /// Returns the current committed tree height.
    pub fn get_height(&self) -> u64 {
        self.snapshot().height()
    }

    /// Counts the entries of the current committed version.
    ///
    /// The count is not stored, since it cannot be published atomically with
    /// the root (it does not fit in the publish word). Instead this walks the
    /// tree from the root under an epoch pin and sums each leaf's key count:
    /// one page read per node, without decoding any entry. The result is exact
    /// for one committed version.
    pub fn count_entries(&self) -> Result<u64, TreeError> {
        let _guard = self.epoch_mgr.pin();
        let root_id = self.get_root_id();
        self.count_leaf_keys(root_id, false)
    }

    /// Returns `true` if the current committed version has no entries.
    /// Stops at the first non-empty leaf, so it reads one node per level on a
    /// tree whose leftmost leaf has entries.
    pub fn is_empty(&self) -> Result<bool, TreeError> {
        let _guard = self.epoch_mgr.pin();
        let root_id = self.get_root_id();
        Ok(self.count_leaf_keys(root_id, true)? == 0)
    }

    /// Sums the key counts of the leaves under `root_id`, leftmost first. With
    /// `stop_at_first`, returns as soon as a leaf has keys. The caller must
    /// hold an epoch pin taken before `root_id` was read.
    fn count_leaf_keys(&self, root_id: NodeId, stop_at_first: bool) -> Result<u64, TreeError> {
        let mut total = 0u64;
        let mut stack = vec![root_id];
        while let Some(node_id) = stack.pop() {
            let node = self
                .read_node_view(node_id)?
                .ok_or_else(|| TreeError::NodeNotFound(format!("node {node_id}")))?;
            if node.is_internal() {
                // Pushed in reverse, so the leftmost child is visited first.
                for i in (0..node.children_len()?).rev() {
                    stack.push(node.child_ptr_at(i)?);
                }
            } else {
                total += node.keys_len() as u64;
                if stop_at_first && total > 0 {
                    break;
                }
            }
        }
        Ok(total)
    }

    /// Writes `metadata` to the tree's next slot, unless a newer commit has
    /// already written its own, which covers this one (it was built on it).
    ///
    /// The slot alternates per write, not by `txn_id` parity: skipped commits
    /// would otherwise let two writes in a row land in one slot, and a torn
    /// write could then destroy the last good record.
    ///
    /// Returns the number of the write that holds this record or a newer one;
    /// it is in the page cache, so the caller's next flush makes it durable.
    fn write_metadata_if_newest(&self, metadata: &Metadata) -> Result<u64, CommitError> {
        let mut last = self.meta_writes.lock().unwrap();
        if metadata.txn_id <= last.txn_id {
            return Ok(last.seq);
        }
        let slot = self.other_slot(last.slot);
        MetadataManager::commit_metadata_with_object(&*self.page_storage, slot, metadata)
            .map_err(|e| CommitError::NotDurable(format!("writing metadata: {e}")))?;
        Ok(last.record_write(metadata.txn_id, slot))
    }

    fn other_slot(&self, slot: u64) -> u64 {
        if slot == self.meta_a {
            self.meta_b
        } else {
            self.meta_a
        }
    }

    /// Takes `pages`, replaced by commit `txn_id` (whose `try_commit` has
    /// returned), and returns every held page that may now be retired to the
    /// epoch manager: no metadata record that may be in a slot after a crash
    /// points at it. The rest stay held until a later write.
    pub fn hold_replaced_pages(&self, txn_id: u64, pages: Vec<NodeId>) -> Vec<NodeId> {
        self.meta_writes
            .lock()
            .unwrap()
            .hold_and_release(txn_id, pages)
    }

    /// At shutdown, with no write in flight: if this session wrote metadata,
    /// copies the committed record into the other slot, so both slots hold
    /// it; the caller must flush. Returns every held page, since neither slot
    /// needs them once that write is durable.
    pub fn mirror_metadata(&self) -> Result<Vec<NodeId>, CommitError> {
        let mut last = self.meta_writes.lock().unwrap();
        if last.seq > 1 {
            let snap = self.snapshot();
            if snap.txn_id() != last.txn_id {
                return Err(CommitError::NotDurable(format!(
                    "committed txn {} has no metadata record (last written: {})",
                    snap.txn_id(),
                    last.txn_id
                )));
            }
            let metadata = Metadata {
                root_node_id: snap.root_node_id(),
                id: self.id,
                txn_id: snap.txn_id(),
                height: snap.height(),
                order: self.order,
                size: 0,
                checksum: 0,
            };
            let slot = self.other_slot(last.slot);
            MetadataManager::commit_metadata_with_object(&*self.page_storage, slot, &metadata)
                .map_err(|e| CommitError::NotDurable(format!("writing metadata: {e}")))?;
            last.record_write(metadata.txn_id, slot);
        }
        Ok(last.held.drain(..).flat_map(|(_, p)| p).collect())
    }

    /// Takes every held page; for dropping the tree, with no write in flight.
    pub fn take_held_pages(&self) -> Vec<NodeId> {
        let mut last = self.meta_writes.lock().unwrap();
        last.held.drain(..).flat_map(|(_, p)| p).collect()
    }

    /// Installs a hook called with each new `txn_id` right after its CAS,
    /// before the commit is made durable; for testing only.
    #[cfg(test)]
    pub fn set_after_publish_hook(&self, hook: Option<AfterPublishHook>) {
        *self.after_publish_hook.lock().unwrap() = hook;
    }

    /// Force-publishes the given metadata without a CAS; for testing only.
    #[cfg(test)]
    pub fn test_force_publish(&self, metadata: &Metadata) {
        let word =
            PackedMeta::new(metadata.root_node_id, metadata.height, metadata.txn_id).to_raw();
        self.committed.swap(word, Ordering::SeqCst);
    }

    /// Returns the epoch manager; for testing only.
    #[cfg(test)]
    pub fn get_epoch_mgr(&self) -> &EpochManager {
        &self.epoch_mgr
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::common::{test_storage::TestStorage, test_tree};

    /// The publish word must be a true lock-free atomic on supported targets; a
    /// lock-based `portable-atomic` fallback would serialize commits and is a
    /// performance regression we want to catch.
    #[test]
    fn committed_atomic_is_lock_free() {
        assert!(
            AtomicU128::is_lock_free(),
            "AtomicU128 is NOT lock-free on this target — commits would serialize"
        );
    }

    #[test]
    fn commit_happy_path() {
        let storage = TestStorage::new();
        let test_harness = test_tree::<TestStorage>(storage, 128);
        let tree = test_harness.tree;

        let base = BaseVersion {
            base_word: tree.base_word(),
        };
        let staged = StagedMetadata {
            root_id: 42,
            height: 3,
        };

        let res = tree.try_commit(&base, staged);

        assert!(res.is_ok(), "Commit should succeed");

        let m = tree.metadata();
        assert_eq!(m.root_node_id, 42);
        assert_eq!(m.txn_id, 2); // txn_id is initialized at 1 so txn_id should be 2
    }

    // commit should succeed if the base version is the current committed version
    #[test]
    fn commit_happy_path_2() {
        let storage = TestStorage::new(); // Reset the test storage state
        let h = test_tree::<TestStorage>(storage, 128);
        let base = BaseVersion {
            base_word: h.tree.base_word(),
        };

        let staged = StagedMetadata {
            root_id: 42,
            height: 3,
        };
        h.tree.try_commit(&base, staged).expect("commit ok");

        let m = h.tree.metadata();
        assert_eq!(m.root_node_id, 42);
        assert_eq!(m.height, 3);
        assert_eq!(m.txn_id, 2);

        let (slot, txn, rid, hgt, _ord, sz) = h.storage.last_commit().unwrap();
        assert_eq!(slot, 1, "A is active on open, so the first write goes to B");
        assert_eq!(txn, 2);
        assert_eq!(rid, 42);
        assert_eq!(hgt, 3);
        assert_eq!(sz, 0, "the size field is reserved and written as 0");

        // Two flushes per commit: data pages first (durability ordering), then the
        // metadata page (the commit point).
        assert_eq!(h.storage.flush_count(), 2);
    }

    // commit should fail if the base version is not the current committed version
    #[test]
    fn commit_aborts_on_conflict() {
        let storage = TestStorage::new(); // Reset the test storage state
        storage.inject_commit_failure(true);
        let test_harness = test_tree::<TestStorage>(storage, 128);
        let tree = test_harness.tree;
        let base = BaseVersion {
            base_word: tree.base_word(),
        };
        let staged = StagedMetadata {
            root_id: 42,
            height: 3,
        };

        let result = tree.try_commit(&base, staged);
        println!("Commit result: {result:?}");
        assert!(result.is_err());
    }

    // txn_id should be strictly monotonic, each commit should increment the txn_id
    #[test]
    fn txn_id_is_strictly_monotonic() {
        let storage = TestStorage::new(); // Reset the test storage state
        let h = test_tree::<TestStorage>(storage, 128);
        let mut prev = h.tree.metadata().txn_id;

        for i in 0..5 {
            loop {
                let base = BaseVersion {
                    base_word: h.tree.base_word(),
                };
                if h.tree
                    .try_commit(
                        &base,
                        StagedMetadata {
                            root_id: 100 + i,
                            height: 3,
                        },
                    )
                    .is_ok()
                {
                    break;
                }
            }
            let now = h.tree.metadata().txn_id;
            assert_eq!(now, prev + 1);
            prev = now;
        }
    }

    // Each metadata write goes to the other slot from the previous write.
    #[test]
    fn metadata_slots_alternate_per_write() {
        let storage = TestStorage::new(); // Reset the test storage state
        let h = test_tree::<TestStorage>(storage, 128);
        for i in 0..6 {
            let base = BaseVersion {
                base_word: h.tree.base_word(),
            };
            h.tree
                .try_commit(
                    &base,
                    StagedMetadata {
                        root_id: 200 + i,
                        height: 3,
                    },
                )
                .unwrap();
            let (slot, txn, ..) = h.storage.last_commit().unwrap();
            assert_eq!(txn, i + 2);
            assert_eq!(slot, ((i + 1) % 2) as u8, "write {i} went to slot {slot}");
        }
    }

    // Concurrent commits, delayed at random between their CAS and their
    // metadata write: the records written must only move forward, alternating
    // slots, so neither slot ever regresses.
    #[test]
    fn concurrent_commits_write_metadata_in_order() {
        let h = test_tree::<TestStorage>(TestStorage::new(), 128);
        h.tree.set_after_publish_hook(Some(Arc::new(|txn: u64| {
            // Deterministic pseudo-random stall for some commits.
            let x = txn.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 59;
            if x < 8 {
                std::thread::sleep(std::time::Duration::from_micros(x * 200));
            }
        })));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let tree = Arc::clone(&h.tree);
                std::thread::spawn(move || {
                    let mut done = 0;
                    while done < 100 {
                        let base = BaseVersion {
                            base_word: tree.base_word(),
                        };
                        let staged = StagedMetadata {
                            root_id: 7,
                            height: 1,
                        };
                        match tree.try_commit(&base, staged) {
                            Ok(()) => done += 1,
                            Err(CommitError::RebaseRequired) => {}
                            Err(e) => panic!("{e}"),
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }

        let writes = h.storage.all_commits();
        assert!(!writes.is_empty());
        for pair in writes.windows(2) {
            let ((slot0, txn0, ..), (slot1, txn1, ..)) = (pair[0], pair[1]);
            assert!(
                txn1 > txn0,
                "metadata went backwards: txn {txn0} then {txn1}"
            );
            assert_ne!(slot0, slot1, "two writes in a row to slot {slot0}");
        }
        // The last commit (txn 801) always writes: nothing newer exists.
        assert_eq!(writes.last().unwrap().1, 801);
    }

    // A commit whose metadata write comes after a newer commit's writes
    // nothing: the newer record covers it.
    #[test]
    fn a_stale_metadata_write_is_skipped() {
        let h = test_tree::<TestStorage>(TestStorage::new(), 128);
        let base = |w| BaseVersion { base_word: w };
        let staged = |root_id| StagedMetadata { root_id, height: 1 };
        h.tree
            .try_commit(&base(h.tree.base_word()), staged(10))
            .unwrap(); // txn 2 → B
        h.tree
            .try_commit(&base(h.tree.base_word()), staged(11))
            .unwrap(); // txn 3 → A
        let writes_before = h.storage.all_commits().len();

        // Txn 2's metadata write arriving late must be a no-op.
        let stale = Metadata {
            root_node_id: 10,
            id: 1,
            txn_id: 2,
            height: 1,
            order: 128,
            size: 0,
            checksum: 0,
        };
        h.tree.write_metadata_if_newest(&stale).unwrap();
        assert_eq!(h.storage.all_commits().len(), writes_before);
        assert_eq!(h.storage.last_commit().unwrap().1, 3);
    }

    // A metadata write failure after the CAS is not rolled back: readers may
    // already see the new root.
    #[test]
    fn commit_metadata_write_failure_is_not_durable() {
        let storage = TestStorage::new(); // Reset the test storage state
        storage.inject_commit_failure(true);
        let test_harness = test_tree::<TestStorage>(storage, 128);
        let tree = test_harness.tree;
        let base = BaseVersion {
            base_word: tree.base_word(),
        };
        let staged = StagedMetadata {
            root_id: 42,
            height: 3,
        };

        let result = tree.try_commit(&base, staged);
        assert!(
            matches!(result, Err(CommitError::NotDurable(_))),
            "{result:?}"
        );
        assert_eq!(
            tree.metadata().root_node_id,
            42,
            "the publish stays visible"
        );
    }

    // A flush failure after the CAS leaves the root published and reports NotDurable.
    #[test]
    fn flush_failure_after_cas_keeps_published_state() {
        let storage = TestStorage::new(); // Reset the test storage state
        storage.inject_flush_failure(true);
        let test_harness = test_tree::<TestStorage>(storage, 128);
        let tree = test_harness.tree;
        let base = BaseVersion {
            base_word: tree.base_word(),
        };
        let staged = StagedMetadata {
            root_id: 42,
            height: 3,
        };

        let md_before = tree.metadata(); // Ensure metadata is still valid
        let result = tree.try_commit(&base, staged);
        assert!(
            matches!(result, Err(CommitError::NotDurable(_))),
            "{result:?}"
        );
        let md_after = tree.metadata(); // Ensure metadata is still valid
        assert_ne!(
            md_before.root_node_id, md_after.root_node_id,
            "Metadata should be published regardless of flush failure"
        );
    }
}
