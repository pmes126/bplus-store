#![allow(dead_code)]

//! Epoch-based reclamation of copy-on-write pages.
//!
//! A reader pins an epoch before it reads a tree's root and keeps it pinned
//! while it walks that version; a commit retires the pages it replaced at a
//! newer epoch, and a retired page is freed only when no pin at or below its
//! retire epoch remains.
//!
//! # Reader slots
//!
//! Pins live in a lock-free array of cache-padded slots, one per live guard
//! (not per thread, as LMDB's `MDB_NOTLS` gives each read transaction its own
//! slot). A slot holds the pinned epoch, or [`FREE`]. Pinning claims a free
//! slot with one CAS, starting at a per-thread hint so threads settle on
//! distinct slots; unpinning stores `FREE`, from whichever thread drops the
//! guard, so guards are `Send`. A nested pin (a `get` inside a `RangeIter`
//! loop) takes a second slot: the outer slot keeps its older epoch, so the
//! minimum over slots still protects the outer reader's version. The array
//! grows by chunks, which are never freed while the manager lives.
//!
//! # Why a reader cannot reach a freed page
//!
//! Reader: claim a slot with epoch `e` (`SeqCst` CAS), `SeqCst` fence, then
//! read the root. Reclaimer ([`EpochManager::oldest_active`]): load the
//! global epoch `g`, `SeqCst` fence, then scan the slots; pages retired at
//! epochs up to the minimum pinned epoch (or `g` if none) are freed. A commit
//! publishes its root (CAS) before the `advance` that yields the epoch its
//! replaced pages are retired at. By the fence rules, either the scan sees
//! the reader's slot, so nothing at or after `e` is freed, and anything
//! retired at or before `e` was replaced by a commit whose root CAS precedes
//! the reader's root load; or the scan misses it, so the reader's fence
//! follows the reclaimer's, and every commit counted in `g` is visible to the
//! reader's root load. Either way the reader's version holds no freed page.

use crate::bplustree::NodeId;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Mutex, OnceLock};

/// A monotonically increasing epoch counter value.
pub type Epoch = u64;

/// A slot holding no pin. The global epoch starts at 1, so no pin is 0.
const FREE: u64 = 0;
/// Slots per chunk.
const CHUNK_SLOTS: usize = 64;
/// Chunks a manager can grow to: at most `MAX_CHUNKS * CHUNK_SLOTS` (262,144)
/// guards alive at once.
const MAX_CHUNKS: usize = 4_096;

/// One reader slot on its own 128-byte line pair (x86 prefetches adjacent
/// lines), so threads pinning different slots do not share a cache line.
#[repr(align(128))]
#[derive(Default)]
struct Slot(AtomicU64);

type Chunk = [Slot; CHUNK_SLOTS];

/// Hands each thread a distinct starting slot.
static NEXT_THREAD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// The slot this thread claimed last: where its next pin looks first.
    /// Only a hint, shared by every manager the thread uses.
    static SLOT_HINT: Cell<Option<usize>> = const { Cell::new(None) };
}

/// Tracks pinned reader epochs and coordinates deferred page reclamation.
///
/// See the module documentation for the slot design and its ordering
/// argument. Retiring and reclaiming pages (writers only) still go through a
/// mutex; pinning and unpinning (every read) never take a lock.
pub struct EpochManager {
    global_epoch: AtomicU64,
    /// Reader slots, by chunk. Chunks `0..allocated` are initialized.
    chunks: Box<[OnceLock<Box<Chunk>>]>,
    /// Number of initialized chunks. Only grows; updated `SeqCst` after the
    /// chunk is initialized, and read `SeqCst`, so a scan after its fence sees
    /// every chunk a reader could have pinned in (module docs).
    allocated: AtomicUsize,
    /// Mapping from epoch to the node IDs deferred for reclamation at that epoch.
    deferred_pages: Mutex<BTreeMap<u64, Vec<NodeId>>>,
}

impl std::fmt::Debug for EpochManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EpochManager")
            .field("global_epoch", &self.global_epoch)
            .field("allocated_chunks", &self.allocated)
            .finish_non_exhaustive()
    }
}

impl EpochManager {
    /// Creates a new [`EpochManager`] starting at epoch 1.
    pub fn new() -> Self {
        let chunks: Box<[OnceLock<Box<Chunk>>]> =
            (0..MAX_CHUNKS).map(|_| OnceLock::new()).collect();
        chunks[0].get_or_init(new_chunk);
        Self {
            global_epoch: AtomicU64::new(1),
            chunks,
            allocated: AtomicUsize::new(1),
            deferred_pages: Mutex::new(BTreeMap::new()),
        }
    }

    /// Creates a new [`EpochManager`] wrapped in an [`Arc`].
    pub fn new_shared() -> Arc<Self> {
        Arc::new(Self::new())
    }

    /// Advances the global epoch by one and returns the new value.
    pub fn advance(&self) -> u64 {
        self.global_epoch.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Returns the current global epoch value.
    pub fn current(&self) -> u64 {
        self.global_epoch.load(Ordering::SeqCst)
    }

    /// Registers a page ID for deferred reclamation at the given epoch.
    pub fn add_reclaim_candidate(&self, epoch: u64, page_id: u64) {
        self.add_reclaim_candidates(epoch, [page_id]);
    }

    /// Registers page IDs for deferred reclamation at the given epoch, under
    /// one lock: a commit retires all the pages it replaced at once. Fewer
    /// lock round trips also mean fewer writes to the mutex word, which can
    /// share a cache line with the `global_epoch` every pin reads.
    pub fn add_reclaim_candidates(&self, epoch: u64, pages: impl IntoIterator<Item = NodeId>) {
        let mut pages = pages.into_iter().peekable();
        if pages.peek().is_none() {
            return;
        }
        self.deferred_pages
            .lock()
            .unwrap()
            .entry(epoch)
            .or_default()
            .extend(pages);
    }

    /// Pins the current epoch and returns a guard that releases the pin on
    /// drop, on any thread. Read the tree's root only after this returns.
    ///
    /// Lock-free: claims a free slot with one CAS, usually the one this thread
    /// used last. A nested pin takes its own slot (module docs).
    ///
    /// # Panics
    ///
    /// If `MAX_CHUNKS * CHUNK_SLOTS` guards are alive at once.
    pub fn pin(&self) -> ReaderGuard<'_> {
        let epoch = self.global_epoch.load(Ordering::SeqCst);
        let slot = self.claim_slot(epoch);
        // Orders the slot store before the caller's root load, against the
        // reclaimer's fence (module docs).
        fence(Ordering::SeqCst);
        ReaderGuard {
            epoch_mgr: self,
            slot,
            epoch,
        }
    }

    /// Claims a free slot for `epoch` and returns its index.
    fn claim_slot(&self, epoch: Epoch) -> usize {
        let hint = SLOT_HINT.with(|h| {
            h.get().unwrap_or_else(|| {
                let first = NEXT_THREAD.fetch_add(1, Ordering::Relaxed);
                h.set(Some(first));
                first
            })
        });
        loop {
            let capacity = self.allocated.load(Ordering::SeqCst) * CHUNK_SLOTS;
            for k in 0..capacity {
                let index = (hint + k) % capacity;
                let slot = &self.slot(index).0;
                if slot.load(Ordering::Relaxed) == FREE
                    && slot
                        .compare_exchange(FREE, epoch, Ordering::SeqCst, Ordering::Relaxed)
                        .is_ok()
                {
                    SLOT_HINT.with(|h| h.set(Some(index)));
                    return index;
                }
            }
            self.grow(capacity / CHUNK_SLOTS);
        }
    }

    /// Initializes chunk `next` if no other thread has, so a pin that found
    /// every slot taken can retry with more.
    fn grow(&self, next: usize) {
        assert!(
            next < MAX_CHUNKS,
            "more than {} reader pins alive at once",
            MAX_CHUNKS * CHUNK_SLOTS
        );
        self.chunks[next].get_or_init(new_chunk);
        self.allocated.fetch_max(next + 1, Ordering::SeqCst);
    }

    /// Returns slot `index`, which must be in an initialized chunk.
    fn slot(&self, index: usize) -> &Slot {
        let chunk = self.chunks[index / CHUNK_SLOTS]
            .get()
            .expect("slot index within an initialized chunk");
        &chunk[index % CHUNK_SLOTS]
    }

    /// Releases slot `index`. The `Release` store pairs with the reclaimer's
    /// `Acquire` scan: every page read under the pin happens before a page it
    /// protects can be freed.
    fn release(&self, index: usize) {
        self.slot(index).0.store(FREE, Ordering::Release);
    }

    /// Returns the oldest pinned epoch, or the global epoch if nothing is
    /// pinned: every page retired at or before it is unreachable.
    ///
    /// Lock-free. The global epoch is read before the fence and the scan, not
    /// after: read after, it could count a commit the scan cannot vouch for
    /// (module docs).
    pub fn oldest_active(&self) -> Epoch {
        let global = self.global_epoch.load(Ordering::SeqCst);
        fence(Ordering::SeqCst);
        let mut oldest = global;
        for index in 0..self.allocated.load(Ordering::SeqCst) * CHUNK_SLOTS {
            let epoch = self.slot(index).0.load(Ordering::Acquire);
            if epoch != FREE {
                oldest = oldest.min(epoch);
            }
        }
        oldest
    }

    /// Collects and returns all page IDs deferred at epochs up to and including `safe_epoch`.
    pub fn reclaim(&self, safe_epoch: Epoch) -> Vec<NodeId> {
        let mut reclaimed = vec![];
        let mut deferred = self.deferred_pages.lock().unwrap();
        let to_reclaim: Vec<u64> = deferred.range(..=safe_epoch).map(|(e, _)| *e).collect();

        for epoch in to_reclaim {
            if let Some(pages) = deferred.remove(&epoch) {
                reclaimed.extend(pages);
            }
        }
        reclaimed
    }

    #[cfg(test)]
    /// Returns the epochs of all live pins, in slot order; for testing only.
    pub fn pinned_epochs(&self) -> Vec<Epoch> {
        (0..self.allocated.load(Ordering::SeqCst) * CHUNK_SLOTS)
            .map(|index| self.slot(index).0.load(Ordering::Acquire))
            .filter(|&epoch| epoch != FREE)
            .collect()
    }

    #[cfg(test)]
    /// Returns a snapshot of the deferred pages map; for testing only.
    pub fn get_deferred_pages(&self) -> BTreeMap<u64, Vec<NodeId>> {
        self.deferred_pages.lock().unwrap().clone()
    }

    #[cfg(test)]
    /// Returns the current global epoch value; for testing only.
    pub fn get_global_epoch(&self) -> Epoch {
        self.global_epoch.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    /// Sets the deferred reclamation list for `epoch`; for testing only.
    pub fn set_reclaim_list(&self, epoch: u64, pages: Vec<NodeId>) {
        let mut deferred = self.deferred_pages.lock().unwrap();
        deferred.insert(epoch, pages);
    }
}

impl Default for EpochManager {
    fn default() -> Self {
        EpochManager::new()
    }
}

fn new_chunk() -> Box<Chunk> {
    Box::new(std::array::from_fn(|_| Slot::default()))
}

/// An RAII guard holding one pin; dropping it, on any thread, releases it.
///
/// `Send`: it names its slot, not the thread that pinned (module docs).
pub struct ReaderGuard<'a> {
    epoch_mgr: &'a EpochManager,
    slot: usize,
    epoch: Epoch,
}

impl ReaderGuard<'_> {
    /// Returns the epoch this guard is pinned to.
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }
}

impl Drop for ReaderGuard<'_> {
    fn drop(&mut self) {
        self.epoch_mgr.release(self.slot);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_epoch_reclamation_flow() {
        let mgr = EpochManager::new_shared();

        let mut epochs = vec![];
        let iterations = 10;
        for _ in 0..iterations {
            let g = mgr.pin();
            epochs.push(g.epoch());
            mgr.advance();
        }

        for epoch in epochs[0..iterations - 1].iter() {
            let reclaim_id = *epoch;
            mgr.add_reclaim_candidate(*epoch, reclaim_id);
        }

        assert!(mgr.pinned_epochs().is_empty());

        let safe = mgr.oldest_active();
        assert!(safe >= *epochs.last().unwrap());

        let reclaimed = mgr.reclaim(safe);
        assert!(reclaimed.len() == epochs.len() - 1);
    }

    #[test]
    fn test_epoch_manager_basic() {
        let mgr = EpochManager::new_shared();
        let initial_epoch = mgr.current();

        let guard = mgr.pin();
        assert_eq!(guard.epoch(), initial_epoch);
        assert_eq!(mgr.pinned_epochs(), vec![initial_epoch]);

        let new_epoch = mgr.advance();
        assert_eq!(new_epoch, initial_epoch + 1);
        assert_eq!(mgr.current(), new_epoch);

        drop(guard);
        assert!(mgr.pinned_epochs().is_empty());
    }

    #[test]
    fn nested_pin_keeps_the_outer_epoch_until_the_outer_guard_drops() {
        let mgr = EpochManager::new_shared();
        let outer = mgr.pin();
        let first = outer.epoch();
        mgr.advance();
        mgr.advance();

        let inner = mgr.pin();
        assert_eq!(inner.epoch(), first + 2, "a nested pin takes its own slot");
        assert_eq!(
            mgr.oldest_active(),
            first,
            "the outer pin still bounds reclamation"
        );

        drop(inner);
        assert_eq!(
            mgr.pinned_epochs(),
            vec![first],
            "the outer reader stays pinned"
        );
        assert_eq!(mgr.oldest_active(), first);

        drop(outer);
        assert!(mgr.pinned_epochs().is_empty());
        assert_eq!(mgr.oldest_active(), mgr.current());
    }

    #[test]
    fn guards_may_drop_in_any_order() {
        let mgr = EpochManager::new_shared();
        let outer = mgr.pin();
        let first = outer.epoch();
        mgr.advance();
        let inner = mgr.pin();

        drop(outer);
        assert_eq!(mgr.pinned_epochs(), vec![first + 1], "inner still pinned");
        drop(inner);
        assert!(mgr.pinned_epochs().is_empty());
    }

    #[test]
    fn nested_pin_blocks_reclamation_of_pages_the_outer_reader_needs() {
        let mgr = EpochManager::new_shared();
        let outer = mgr.pin();
        // A commit inside the nested operation retires pages at a newer epoch.
        let retired_at = mgr.advance();
        mgr.add_reclaim_candidate(retired_at, 42);
        {
            let _inner = mgr.pin();
        }
        assert!(
            mgr.reclaim(mgr.oldest_active()).is_empty(),
            "pages retired after the outer pin must survive the nested pin's release"
        );
        drop(outer);
        assert_eq!(mgr.reclaim(mgr.oldest_active()), vec![42]);
    }

    #[test]
    fn guard_dropped_on_another_thread_releases_its_slot() {
        let mgr = EpochManager::new_shared();
        std::thread::scope(|s| {
            let guard = mgr.pin();
            s.spawn(move || drop(guard)).join().unwrap();
        });
        assert!(
            mgr.pinned_epochs().is_empty(),
            "the slot of the guard is released, wherever it is dropped"
        );
    }

    #[test]
    fn slots_grow_past_one_chunk_and_are_reused() {
        let mgr = EpochManager::new_shared();
        let guards: Vec<_> = (0..3 * CHUNK_SLOTS + 1).map(|_| mgr.pin()).collect();
        assert_eq!(mgr.allocated.load(Ordering::SeqCst), 4);
        assert_eq!(mgr.pinned_epochs().len(), guards.len());
        mgr.advance();
        assert_eq!(mgr.oldest_active(), 1, "pins in every chunk are scanned");
        drop(guards);
        assert!(mgr.pinned_epochs().is_empty());
        let _again: Vec<_> = (0..3 * CHUNK_SLOTS).map(|_| mgr.pin()).collect();
        assert_eq!(
            mgr.allocated.load(Ordering::SeqCst),
            4,
            "freed slots are reused"
        );
    }
}
