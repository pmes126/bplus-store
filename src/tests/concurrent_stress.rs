//! Stress tests for concurrent writers.
//!
//! A writer that read the root before pinning the epoch could walk pages that
//! a concurrent commit had already freed and reused. That surfaced as invariant
//! violations ("expected internal node while updating parents", "expected leaf
//! node at insertion point") under multi-threaded put workloads.

use crate::api::{ApiError, Db};
use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use std::thread;
use tempfile::TempDir;

/// Disk-backed temp dir to avoid RAM-backed tmpfs pressure.
fn stress_tempdir() -> TempDir {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/test_tmp");
    std::fs::create_dir_all(&base).unwrap();
    tempfile::tempdir_in(base).unwrap()
}

/// Baseline: single-threaded put of 2000 keys to rule out tree logic bugs.
#[test]
fn single_thread_put_2000() {
    for round in 0..5 {
        let dir = stress_tempdir();
        let db = Db::open(dir.path()).expect("open db");
        let tree = db
            .create_tree::<u64, String>("baseline", 64)
            .expect("create tree");

        for i in 0..2000u64 {
            tree.put(&i, &format!("val_{i}")).unwrap();
        }

        let mut missing = Vec::new();
        for i in 0..2000u64 {
            match tree.get(&i) {
                Ok(Some(v)) if v == format!("val_{i}") => {}
                Ok(Some(v)) => missing.push(format!("{i}(wrong:{v})")),
                Ok(None) => missing.push(format!("{i}")),
                Err(e) => missing.push(format!("{i}(err:{e})")),
            }
        }
        assert!(
            missing.is_empty(),
            "round {round}: single-thread missing: {missing:?}"
        );
    }
}

#[test]
fn concurrent_put_4_threads() {
    let num_threads = 4;
    let per_thread = 500u64;
    let rounds = 5;

    for round in 0..rounds {
        let dir = stress_tempdir();
        let db = Arc::new(Db::open(dir.path()).expect("open db"));
        let tree = Arc::new(
            db.create_tree::<u64, String>("stress", 64)
                .expect("create tree"),
        );

        let handles: Vec<_> = (0..num_threads)
            .map(|t| {
                let tree = Arc::clone(&tree);
                thread::spawn(move || {
                    let base = t as u64 * per_thread;
                    for i in 0..per_thread {
                        tree.put(&(base + i), &format!("val_{}", base + i))
                            .unwrap_or_else(|e| {
                                panic!("round {round} thread {t} key {}: {e}", base + i)
                            });
                    }
                })
            })
            .collect();

        for (i, h) in handles.into_iter().enumerate() {
            h.join()
                .unwrap_or_else(|e| panic!("round {round} thread {i} panicked: {e:?}"));
        }

        // Verify every key is present
        let read_tree = db.open_tree::<u64, String>("stress").unwrap();
        let mut missing = Vec::new();
        for t in 0..num_threads {
            let base = t as u64 * per_thread;
            for i in 0..per_thread {
                let key = base + i;
                match read_tree.get(&key) {
                    Ok(Some(v)) if v == format!("val_{key}") => {}
                    Ok(Some(v)) => missing.push(format!("{key}(wrong:{v})")),
                    Ok(None) => missing.push(format!("{key}")),
                    Err(e) => missing.push(format!("{key}(err:{e})")),
                }
            }
        }
        if !missing.is_empty() {
            panic!(
                "round {round}: {}/{} keys missing or wrong: {:?}",
                missing.len(),
                num_threads as u64 * per_thread,
                &missing[..missing.len().min(30)]
            );
        }

        eprintln!("concurrent_put_4_threads: round {}/{rounds} ok", round + 1);
    }
}

/// Regression: each commit attempt must read the base word and root under the
/// epoch pin. Before the fix, a writer whose root was read unpinned replayed over
/// pages that another writer's commit had freed and reused, failing with a tree
/// invariant violation in about one round in 100 with this setup. A small order
/// gives deep trees, so a reused page is likely to hold the wrong node type and
/// the stale walk fails loudly instead of building a tree the CAS then rejects.
/// The race window is short, so it is hit far more often when fsync is cheap: the
/// tree lives in the system temp dir (tmpfs on many systems), not `test_tmp`.
#[test]
fn concurrent_writers_never_walk_reclaimed_pages() {
    let (num_threads, per_thread, rounds) = (4u64, 200u64, 600);

    for round in 0..rounds {
        let dir = TempDir::new().unwrap();
        let db = Db::open(dir.path()).expect("open db");
        let tree = Arc::new(db.create_tree::<u64, String>("t", 8).expect("create tree"));
        let barrier = Arc::new(Barrier::new(num_threads as usize));

        let handles: Vec<_> = (0..num_threads)
            .map(|t| {
                let (tree, barrier) = (Arc::clone(&tree), Arc::clone(&barrier));
                thread::spawn(move || {
                    barrier.wait();
                    for key in t * per_thread..(t + 1) * per_thread {
                        let value = format!("val_{key}");
                        // Writers on one tree collide; a put that exhausts its
                        // retries is retried, as an application would.
                        loop {
                            match tree.put(&key, &value) {
                                Ok(()) => break,
                                Err(ApiError::TxnAborted) => continue,
                                Err(e) => panic!("round {round} thread {t} key {key}: {e}"),
                            }
                        }
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }

        for key in 0..num_threads * per_thread {
            assert_eq!(
                tree.get(&key).unwrap(),
                Some(format!("val_{key}")),
                "round {round} key {key}"
            );
        }
    }
}

/// `len()` must be exact under concurrent writers on one tree, and after a
/// reopen. It used to be a stored count that racing commits could corrupt:
/// each took its base count from the last metadata write, which can lag
/// behind the root it built on. It now counts the leaves of one version.
#[test]
fn concurrent_writers_keep_len_exact() {
    let (num_threads, per_thread, rounds) = (4u64, 150u64, 20);

    for round in 0..rounds {
        let dir = TempDir::new().unwrap();
        {
            let db = Db::open(dir.path()).expect("open db");
            let tree = Arc::new(db.create_tree::<u64, String>("t", 8).expect("create tree"));
            let barrier = Arc::new(Barrier::new(num_threads as usize));

            let handles: Vec<_> = (0..num_threads)
                .map(|t| {
                    let (tree, barrier) = (Arc::clone(&tree), Arc::clone(&barrier));
                    thread::spawn(move || {
                        barrier.wait();
                        let keys = t * per_thread..(t + 1) * per_thread;
                        // Inserts (+1), overwrites (0), then deletes of every
                        // third key (-1), all racing the other threads.
                        for key in keys.clone() {
                            retry(|| tree.put(&key, &format!("v{key}")));
                        }
                        for key in keys.clone().step_by(2) {
                            retry(|| tree.put(&key, &format!("w{key}")));
                        }
                        for key in keys.step_by(3) {
                            retry(|| {
                                tree.delete(&key)
                                    .map(|existed| assert!(existed, "key {key}"))
                            });
                        }
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }

            let expected = (0..num_threads * per_thread)
                .filter(|k| (k % per_thread) % 3 != 0)
                .count() as u64;
            assert_eq!(tree.len().unwrap(), expected, "round {round}");
        }
        let db = Db::open(dir.path()).expect("reopen db");
        let tree = db.open_tree::<u64, String>("t").expect("open tree");
        let expected = tree.range_from(&0).unwrap().count() as u64;
        assert_eq!(tree.len().unwrap(), expected, "round {round} after reopen");
    }
}

/// Retries `op` while it aborts on contention, as an application would.
fn retry(mut op: impl FnMut() -> Result<(), ApiError>) {
    loop {
        match op() {
            Ok(()) => return,
            Err(ApiError::TxnAborted) => continue,
            Err(e) => panic!("{e}"),
        }
    }
}
