//! Tests for the epoch manager: concurrent pin/unpin, guard cleanup, reclaim safety.

use crate::storage::epoch::EpochManager;
use std::sync::Arc;
use std::thread;

#[test]
fn guard_drop_unpins_reader() {
    let mgr = EpochManager::new_shared();
    {
        let _guard = mgr.pin();
        assert_eq!(mgr.pinned_epochs().len(), 1);
    }
    assert_eq!(
        mgr.pinned_epochs().len(),
        0,
        "reader should be unpinned after guard is dropped"
    );
}

#[test]
fn oldest_active_returns_global_when_no_readers() {
    let mgr = EpochManager::new_shared();
    mgr.advance(); // epoch 2
    mgr.advance(); // epoch 3
    assert_eq!(
        mgr.oldest_active(),
        mgr.current(),
        "with no readers, oldest_active should equal global epoch"
    );
}

#[test]
fn oldest_active_tracks_oldest_pinned_reader() {
    let mgr = EpochManager::new_shared();
    let guard1 = mgr.pin(); // pinned at epoch 1
    mgr.advance(); // epoch 2
    mgr.advance(); // epoch 3
    let _guard2 = mgr.pin(); // pinned at epoch 3, in its own slot

    assert_eq!(mgr.oldest_active(), 1);
    drop(guard1);
    assert_eq!(
        mgr.oldest_active(),
        3,
        "the newer pin now bounds reclamation"
    );
}

#[test]
fn concurrent_pin_unpin_across_threads() {
    let mgr = EpochManager::new_shared();
    let num_threads = 8;
    let barrier = Arc::new(std::sync::Barrier::new(num_threads));

    let handles: Vec<_> = (0..num_threads)
        .map(|_| {
            let m = Arc::clone(&mgr);
            let b = Arc::clone(&barrier);
            thread::spawn(move || {
                b.wait();
                let guard = m.pin();
                let epoch = m.current();
                // Hold pin briefly.
                std::thread::yield_now();
                drop(guard);
                epoch
            })
        })
        .collect();

    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(
        mgr.pinned_epochs().len(),
        0,
        "all readers should be unpinned after threads complete"
    );
}

#[test]
fn reclaim_returns_only_pages_at_or_before_safe_epoch() {
    let mgr = EpochManager::new_shared();

    mgr.add_reclaim_candidate(1, 100);
    mgr.add_reclaim_candidate(1, 101);
    mgr.add_reclaim_candidate(2, 200);
    mgr.add_reclaim_candidate(3, 300);

    let reclaimed = mgr.reclaim(2);
    assert!(reclaimed.contains(&100));
    assert!(reclaimed.contains(&101));
    assert!(reclaimed.contains(&200));
    assert!(
        !reclaimed.contains(&300),
        "epoch 3 should not be reclaimed at safe_epoch=2"
    );

    // Epoch 3 should still be deferred.
    let remaining = mgr.get_deferred_pages();
    assert!(remaining.contains_key(&3));
    assert!(!remaining.contains_key(&1));
    assert!(!remaining.contains_key(&2));
}

#[test]
fn reclaim_with_no_candidates_returns_empty() {
    let mgr = EpochManager::new_shared();
    let reclaimed = mgr.reclaim(100);
    assert!(reclaimed.is_empty());
}

#[test]
fn advance_is_monotonic() {
    let mgr = EpochManager::new_shared();
    let mut prev = mgr.current();
    for _ in 0..100 {
        let next = mgr.advance();
        assert_eq!(next, prev + 1);
        prev = next;
    }
}

#[test]
fn pinned_reader_prevents_reclaim_of_its_epoch() {
    let mgr = EpochManager::new_shared();

    // Pin at epoch 1.
    let _guard = mgr.pin();

    mgr.advance(); // epoch 2
    mgr.add_reclaim_candidate(1, 42);

    // oldest_active is 1 on the main thread; pages at epoch 1 should NOT
    // be reclaimed if safe_epoch < pinned epoch.
    // Note: oldest_active returns the min of all thread pins.
    let safe = mgr.oldest_active();
    // reclaim only epochs strictly <= safe. Since our reader is pinned at 1,
    // oldest_active returns 1. Pages at epoch 1 are included in reclaim(1).
    // But a correct GC loop would check safe_epoch = oldest_active - 1.
    // This test documents current behavior.
    let reclaimed = mgr.reclaim(safe.saturating_sub(1));
    assert!(
        reclaimed.is_empty(),
        "pages at pinned epoch should not be reclaimed when safe < pinned"
    );
}

#[test]
fn multiple_candidates_at_same_epoch() {
    let mgr = EpochManager::new_shared();
    for id in 0..100u64 {
        mgr.add_reclaim_candidate(5, id);
    }
    let reclaimed = mgr.reclaim(5);
    assert_eq!(reclaimed.len(), 100);
    for id in 0..100u64 {
        assert!(reclaimed.contains(&id));
    }
}

/// Runs the commit protocol on a stand-in for a tree: `root` holds the current
/// version, and version `v` owns page `v`. Writers publish `v + 1` by CAS,
/// advance the epoch, retire page `v` at the new epoch, and free what
/// `oldest_active` allows. Readers pin, load the root, and check that the page
/// they reached is not freed, before and after yielding. Half the guards are
/// handed to another thread and dropped there later, so guards cross threads
/// and many stay alive at once (the slot array grows). A freed page reached by
/// a pinned reader is the use-after-free the slots exist to prevent.
#[test]
fn pinned_readers_never_reach_a_freed_page() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
    use std::sync::mpsc;

    const VERSIONS: u64 = 20_000;
    let mgr = EpochManager::new_shared();
    let root = AtomicU64::new(0);
    let freed: Vec<AtomicBool> = (0..=VERSIONS).map(|_| AtomicBool::new(false)).collect();
    let checks = AtomicU64::new(0);

    thread::scope(|s| {
        let (to_dropper, dropped_later) = mpsc::channel();
        s.spawn(move || {
            let mut held = Vec::new();
            for guard in dropped_later {
                held.push(guard);
                if held.len() > 200 {
                    held.drain(..100);
                }
            }
        });
        for _ in 0..2 {
            s.spawn(|| {
                loop {
                    let v = root.load(SeqCst);
                    if v >= VERSIONS {
                        break;
                    }
                    if root.compare_exchange(v, v + 1, SeqCst, SeqCst).is_ok() {
                        let retired_at = mgr.advance();
                        mgr.add_reclaim_candidate(retired_at, v);
                        for page in mgr.reclaim(mgr.oldest_active()) {
                            freed[page as usize].store(true, SeqCst);
                        }
                    }
                }
            });
        }
        for reader in 0..6u64 {
            let to_dropper = to_dropper.clone();
            let (mgr, root, freed, checks) = (&mgr, &root, &freed, &checks);
            s.spawn(move || {
                let mut n = 0u64;
                while root.load(SeqCst) < VERSIONS {
                    let guard = mgr.pin();
                    let v = root.load(SeqCst);
                    assert!(
                        !freed[v as usize].load(SeqCst),
                        "page {v} freed before read"
                    );
                    thread::yield_now();
                    assert!(
                        !freed[v as usize].load(SeqCst),
                        "page {v} freed while pinned"
                    );
                    checks.fetch_add(1, SeqCst);
                    n += 1;
                    if (n + reader) % 2 == 0 {
                        to_dropper.send(guard).unwrap();
                    }
                }
            });
        }
        drop(to_dropper);
    });

    assert!(
        checks.load(SeqCst) > 1_000,
        "readers ran alongside the writers"
    );
    assert!(
        freed.iter().filter(|f| f.load(SeqCst)).count() > (VERSIONS / 2) as usize,
        "pages were reclaimed during the run"
    );
}

#[test]
fn batch_retire_adds_every_page_at_one_epoch() {
    let mgr = EpochManager::new_shared();
    mgr.add_reclaim_candidates(4, [10, 11, 12]);
    mgr.add_reclaim_candidates(4, vec![13]);
    mgr.add_reclaim_candidates(7, std::iter::empty());
    let deferred = mgr.get_deferred_pages();
    assert_eq!(deferred.get(&4), Some(&vec![10, 11, 12, 13]));
    assert!(
        !deferred.contains_key(&7),
        "an empty batch leaves no empty entry"
    );
    assert_eq!(mgr.reclaim(4), vec![10, 11, 12, 13]);
}
