//! File-backed implementation of [`PageStorage`].

use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use crate::layout::PAGE_SIZE;
use crate::storage::PageStorage;

/// Page IDs 0–15 are reserved for internal metadata; user allocations start here.
const INITIAL_PAGE_ID: u32 = 16;

/// A [`PageStorage`] backend that reads and writes fixed-size pages to a single flat file.
///
/// # Memory ordering
///
/// `next_page_id` uses `SeqCst` for all operations.  Strictly speaking `Relaxed`
/// would suffice — uniqueness is guaranteed by `fetch_add` atomicity, and page
/// data is synchronized by `fdatasync` rather than by memory ordering — but the
/// counter is not on the hot path and `SeqCst` makes the intent unambiguous.
pub struct FilePageStorage {
    file: Arc<File>,
    /// In-memory list of freed page IDs available for reuse.
    pub freed_pages: Mutex<Vec<u64>>,
    /// Monotonically increasing counter for allocating new page IDs.
    pub next_page_id: AtomicU64,
    /// Group-commit state for [`Self::flush`]; see there.
    flush_state: Mutex<FlushState>,
    /// Signalled when a leader's `fdatasync` finishes.
    flush_done: Condvar,
    /// Called by the leader before each `fdatasync`; an `Err` is returned in
    /// place of syncing. For testing only.
    #[cfg(test)]
    sync_hook: Mutex<Option<SyncHook>>,
}

#[cfg(test)]
type SyncHook = Arc<dyn Fn() -> std::io::Result<()> + Send + Sync>;

/// State of the group-commit flush, behind `FilePageStorage::flush_state`.
#[derive(Debug, Default)]
struct FlushState {
    /// Tickets handed out; each `flush` call takes the next one after its
    /// writes are already in the page cache.
    requested: u64,
    /// Every ticket up to and including this one is durable.
    durable: u64,
    /// An `fdatasync` is in flight (its leader does not hold the mutex).
    flushing: bool,
    /// Set once an `fdatasync` fails; every later `flush` then fails too.
    /// After a failed `fdatasync` the kernel may have dropped the dirty pages
    /// and can report a later one as successful, so success can no longer be
    /// trusted for this file.
    failed: bool,
    /// `fdatasync` calls made; for tests.
    #[cfg(test)]
    syncs: u64,
}

fn earlier_failure() -> std::io::Error {
    std::io::Error::other("an earlier fdatasync on this file failed")
}

impl FilePageStorage {
    /// Makes every write that completed before the call durable
    /// (`fdatasync`, data only).
    ///
    /// Group commit: at most one `fdatasync` is in flight, and one call
    /// covers every caller waiting for it. An `fdatasync` covers the writes
    /// that reached the page cache before it started, so:
    ///
    /// 1. A caller takes a ticket (its writes are already done).
    /// 2. If no `fdatasync` is running it becomes the leader: it records
    ///    `target` = the newest ticket, releases the mutex, syncs, then marks
    ///    every ticket up to `target` durable and wakes the waiters. Reading
    ///    `target` *before* the sync is what makes this safe: a ticket taken
    ///    during the sync may belong to a write the sync missed.
    /// 3. Otherwise it waits; when the running sync ends it is either covered
    ///    or one of the waiters leads the next sync, covering all of them.
    ///
    /// Callers that arrive while a sync runs are batched into the next one,
    /// so the number of syncs per second is bounded by the device, not by the
    /// number of writers. Durability is unchanged: `flush` returns only after
    /// an `fdatasync` that started after the caller's writes.
    ///
    /// Fail-stop: a failed `fdatasync` fails every caller it was covering,
    /// and every later `flush` (see [`FlushState::failed`]).
    pub fn flush(&self) -> Result<(), std::io::Error> {
        let mut state = self.flush_state.lock().unwrap();
        state.requested += 1;
        let ticket = state.requested;
        loop {
            // Durable before failed: a ticket an earlier sync covered stays
            // `Ok` even if a later sync failed before this caller woke.
            if state.durable >= ticket {
                return Ok(());
            }
            if state.failed {
                return Err(earlier_failure());
            }
            if state.flushing {
                state = self.flush_done.wait(state).unwrap();
                continue;
            }

            state.flushing = true;
            let target = state.requested;
            drop(state);
            let result = self.sync_file();
            state = self.flush_state.lock().unwrap();
            state.flushing = false;
            #[cfg(test)]
            {
                state.syncs += 1;
            }
            match result {
                Ok(()) => state.durable = target,
                Err(_) => state.failed = true,
            }
            self.flush_done.notify_all();
            // The leader returns its own error; it is covered on success.
            result?;
        }
    }

    /// The leader's `fdatasync`.
    fn sync_file(&self) -> std::io::Result<()> {
        #[cfg(test)]
        {
            let hook = self.sync_hook.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook()?;
            }
        }
        self.file.sync_data()
    }

    /// Makes every later `flush` fail, as after a failed `fdatasync`; for
    /// testing only.
    #[cfg(any(test, feature = "testing"))]
    pub fn inject_flush_failure(&self) {
        self.flush_state.lock().unwrap().failed = true;
    }

    /// Flushes data to disk and closes the storage file.
    pub fn close(&self) -> Result<(), std::io::Error> {
        self.flush()
    }
}

impl Drop for FilePageStorage {
    fn drop(&mut self) {
        if let Err(e) = self.close() {
            eprintln!("Error closing PageStore: {}", e);
        }
    }
}

impl PageStorage for FilePageStorage {
    fn open<P: AsRef<Path>>(path: P) -> Result<Self, std::io::Error>
    where
        Self: Sized,
    {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;

        Ok(Self {
            file: Arc::new(file),
            freed_pages: Mutex::new(Vec::new()),
            next_page_id: AtomicU64::new(INITIAL_PAGE_ID as u64),
            flush_state: Mutex::new(FlushState::default()),
            flush_done: Condvar::new(),
            #[cfg(test)]
            sync_hook: Mutex::new(None),
        })
    }

    fn close(&self) -> Result<(), std::io::Error> {
        self.flush()
    }

    fn read_page(&self, page_id: u64, target: &mut [u8; PAGE_SIZE]) -> Result<(), std::io::Error> {
        let offset = page_id * PAGE_SIZE as u64;
        self.file.read_exact_at(target, offset)?;
        Ok(())
    }

    fn write_page(&self, data: &[u8]) -> Result<u64, std::io::Error> {
        assert_eq!(data.len(), PAGE_SIZE);
        let page_id = self.allocate_page()?;
        let offset = page_id * PAGE_SIZE as u64;
        self.file.write_all_at(data, offset)?;
        Ok(page_id)
    }

    fn write_page_at_offset(&self, offset: u64, data: &[u8]) -> Result<u64, std::io::Error> {
        assert_eq!(data.len(), PAGE_SIZE);
        let page_offset = offset * PAGE_SIZE as u64;
        self.file.write_all_at(data, page_offset)?;
        Ok(offset)
    }

    fn allocate_page(&self) -> Result<u64, std::io::Error> {
        let mut freed = self.freed_pages.lock().unwrap();
        if let Some(page_id) = freed.pop() {
            Ok(page_id)
        } else {
            Ok(self.next_page_id.fetch_add(1, Ordering::SeqCst))
        }
    }

    fn free_page(&self, page_id: u64) -> Result<(), std::io::Error> {
        if page_id < INITIAL_PAGE_ID.into() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Cannot free initial pages",
            ));
        }
        let mut freed = self.freed_pages.lock().unwrap();
        freed.push(page_id);
        Ok(())
    }

    fn flush(&self) -> Result<(), std::io::Error> {
        self.flush()
    }

    fn set_next_page_id(&self, next_page_id: u64) -> Result<(), std::io::Error> {
        self.next_page_id.store(next_page_id, Ordering::SeqCst);
        Ok(())
    }

    fn set_freelist(&self, freed_pages: Vec<u64>) -> Result<(), std::io::Error> {
        let mut freed = self.freed_pages.lock().unwrap();
        *freed = freed_pages;
        Ok(())
    }

    fn get_next_page_id(&self) -> u64 {
        self.next_page_id.load(Ordering::SeqCst)
    }

    fn get_freelist(&self) -> Vec<u64> {
        self.freed_pages.lock().unwrap().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    fn open_storage() -> (tempfile::TempDir, Arc<FilePageStorage>) {
        let dir = tempfile::tempdir().unwrap();
        let storage = FilePageStorage::open(dir.path().join("data")).unwrap();
        (dir, Arc::new(storage))
    }

    fn wait_until(what: &str, cond: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Holds the first sync until `release` is sent, then answers each later
    /// sync with `later` (by call number, from 2).
    fn install_gate(
        storage: &FilePageStorage,
        later: fn(u64) -> std::io::Result<()>,
    ) -> mpsc::Sender<()> {
        let (release, gate) = mpsc::channel::<()>();
        let gate = Mutex::new(gate);
        let calls = AtomicU64::new(0);
        *storage.sync_hook.lock().unwrap() = Some(Arc::new(move || {
            match calls.fetch_add(1, Ordering::SeqCst) + 1 {
                1 => {
                    gate.lock().unwrap().recv().unwrap();
                    Ok(())
                }
                n => later(n),
            }
        }));
        release
    }

    /// Starts a leader whose sync is held by the gate, then `followers`
    /// callers that queue behind it; returns once all of them hold tickets.
    fn leader_and_followers(
        storage: &Arc<FilePageStorage>,
        followers: usize,
    ) -> (
        thread::JoinHandle<std::io::Result<()>>,
        Vec<thread::JoinHandle<std::io::Result<()>>>,
    ) {
        let s = Arc::clone(storage);
        let leader = thread::spawn(move || s.flush());
        wait_until("the leader's sync", || {
            storage.flush_state.lock().unwrap().flushing
        });
        let waiters = (0..followers)
            .map(|_| {
                let s = Arc::clone(storage);
                thread::spawn(move || s.flush())
            })
            .collect();
        wait_until("every follower's ticket", || {
            storage.flush_state.lock().unwrap().requested == 1 + followers as u64
        });
        (leader, waiters)
    }

    #[test]
    fn a_lone_flush_syncs_once() {
        let (_dir, storage) = open_storage();
        storage.flush().unwrap();
        storage.flush().unwrap();
        assert_eq!(storage.flush_state.lock().unwrap().syncs, 2);
    }

    /// Callers that arrive while a sync runs are not covered by it (their
    /// writes may have missed it) and share one sync after it.
    #[test]
    fn callers_arriving_during_a_sync_share_the_next_one() {
        let (_dir, storage) = open_storage();
        let release = install_gate(&storage, |_| Ok(()));
        let (leader, followers) = leader_and_followers(&storage, 4);
        assert_eq!(storage.flush_state.lock().unwrap().durable, 0);

        release.send(()).unwrap();
        leader.join().unwrap().unwrap();
        for f in followers {
            f.join().unwrap().unwrap();
        }
        let state = storage.flush_state.lock().unwrap();
        assert_eq!(state.syncs, 2, "one sync for the leader, one for the batch");
        assert_eq!(state.durable, 5);
    }

    /// A failed sync fails every caller it covered and every later flush; a
    /// caller covered by an earlier successful sync is not affected.
    #[test]
    fn a_failed_sync_fails_its_whole_batch_and_every_later_flush() {
        let (_dir, storage) = open_storage();
        let release = install_gate(&storage, |_| Err(std::io::Error::other("injected EIO")));
        let (leader, followers) = leader_and_followers(&storage, 3);

        release.send(()).unwrap();
        leader.join().unwrap().unwrap();
        for f in followers {
            assert!(f.join().unwrap().is_err());
        }
        assert!(storage.flush().is_err());
        assert_eq!(storage.flush_state.lock().unwrap().syncs, 2);
    }

    #[test]
    fn concurrent_flushes_all_return_durable() {
        const THREADS: usize = 8;
        const FLUSHES: usize = 100;
        let (_dir, storage) = open_storage();
        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                let s = Arc::clone(&storage);
                thread::spawn(move || {
                    for _ in 0..FLUSHES {
                        s.write_page(&[7u8; PAGE_SIZE]).unwrap();
                        s.flush().unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let state = storage.flush_state.lock().unwrap();
        assert_eq!(state.durable, (THREADS * FLUSHES) as u64);
    }
}
