//! Durable commit throughput as writers are added.
//!
//! Every commit waits for `fdatasync`, so this measures how the commit path
//! shares the disk: with group commit, writers that arrive while a sync runs
//! share the next one. Each writer has its own tree, so there are no CAS
//! conflicts and only the flush path is measured. Data lives under
//! `target/bench_tmp` (on the project's filesystem): on tmpfs `fdatasync`
//! does nothing and the bench would measure nothing.

use bplus_store::api::{Db, Tree};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn bench_tempdir() -> TempDir {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/bench_tmp");
    std::fs::create_dir_all(&base).unwrap();
    tempfile::tempdir_in(base).unwrap()
}

fn bench_durable_writers(c: &mut Criterion) {
    let mut group = c.benchmark_group("durable_writers");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(5));

    for writers in [1usize, 2, 4, 8] {
        let dir = bench_tempdir();
        let db = Db::open(dir.path()).expect("open db");
        let trees: Vec<Arc<Tree<u64, String>>> = (0..writers)
            .map(|t| Arc::new(db.tree(&format!("t{t}"), 64).expect("tree")))
            .collect();
        // Keys keep increasing across iterations, so every put inserts.
        let next_key = Arc::new(AtomicU64::new(0));

        // One element = one durable commit.
        group.throughput(Throughput::Elements(writers as u64));
        group.bench_function(format!("{writers} writers, one put per commit"), |b| {
            b.iter_custom(|iters| {
                let barrier = Arc::new(Barrier::new(writers + 1));
                let handles: Vec<_> = trees
                    .iter()
                    .map(|tree| {
                        let (tree, barrier, next_key) = (
                            Arc::clone(tree),
                            Arc::clone(&barrier),
                            Arc::clone(&next_key),
                        );
                        thread::spawn(move || {
                            barrier.wait();
                            for _ in 0..iters {
                                let k = next_key.fetch_add(1, Ordering::Relaxed);
                                tree.put(&k, &format!("value-{k}")).expect("put");
                            }
                        })
                    })
                    .collect();
                barrier.wait();
                let start = Instant::now();
                for h in handles {
                    h.join().unwrap();
                }
                start.elapsed()
            });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_durable_writers);
criterion_main!(benches);
