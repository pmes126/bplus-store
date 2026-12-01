//! Write gate: lets a database close while handles to it still exist.
//!
//! `Tree` handles can outlive the `Db` they came from. Once the database is
//! closed they must stop working, and the freelist snapshot written at close
//! must not be made stale by a write that was already running. The gate
//! provides both: every write enters it for its duration, and [`close`]
//! refuses new writes, then waits until the in-flight ones have left.
//!
//! Reads only check [`is_closed`]: they never allocate pages, so they cannot
//! make the snapshot stale, and the database's file lock is held until the
//! last handle is dropped, so a read already in progress stays safe.
//!
//! [`close`]: WriteGate::close
//! [`is_closed`]: WriteGate::is_closed

use std::fs::File;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

/// Top bit of `state`: set once the gate is closed.
const CLOSED: u64 = 1 << 63;

/// Returned when an operation is attempted after the gate has closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Closed;

/// The database's lifetime, shared by the `Database` and every `Tree` handle.
///
/// Holds the write gate and the exclusive `db.lock` file. Handles keep an
/// `Arc` to this rather than to the whole `Database`: they need only to know
/// whether the database is open, and to keep the lock held while they exist.
/// The lock is released when the last owner (the `Database` or a handle)
/// drops it.
#[derive(Debug)]
pub struct Lifecycle {
    writes: WriteGate,
    /// Exclusive `flock` on `db.lock`, released when this `File` is dropped.
    _lock_file: File,
}

impl Lifecycle {
    /// Creates an open lifecycle holding the already-acquired lock file.
    pub fn new(lock_file: File) -> Self {
        Self {
            writes: WriteGate::new(),
            _lock_file: lock_file,
        }
    }

    /// Enters the gate for one write; hold the guard until it has committed.
    pub fn begin_write(&self) -> Result<WriteGuard<'_>, Closed> {
        self.writes.enter()
    }

    /// Fails once the database is closed; called at the start of reads.
    pub fn check_open(&self) -> Result<(), Closed> {
        if self.writes.is_closed() {
            Err(Closed)
        } else {
            Ok(())
        }
    }

    /// Refuses further operations and waits for writes already in progress.
    /// Idempotent.
    pub fn close(&self) {
        self.writes.close();
    }
}

/// Counts in-flight writes and blocks new ones once closed.
#[derive(Debug, Default)]
pub struct WriteGate {
    /// `CLOSED` bit plus the number of writes currently inside the gate.
    state: AtomicU64,
    /// Paired with `drained`; held only while closing or signalling.
    lock: Mutex<()>,
    /// Signalled when the last in-flight write leaves a closed gate.
    drained: Condvar,
}

impl WriteGate {
    /// Creates an open gate with no writes in flight.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enters the gate for one write. Fails if the gate is closed; otherwise
    /// the write may proceed until the returned guard is dropped.
    pub fn enter(&self) -> Result<WriteGuard<'_>, Closed> {
        let prev = self.state.fetch_add(1, Ordering::AcqRel);
        if prev & CLOSED != 0 {
            // Closed before we got in: undo the increment, waking the closer
            // if we were the last one it is waiting for.
            self.leave();
            return Err(Closed);
        }
        Ok(WriteGuard { gate: self })
    }

    /// Returns whether the gate has been closed.
    pub fn is_closed(&self) -> bool {
        self.state.load(Ordering::Acquire) & CLOSED != 0
    }

    /// Closes the gate and blocks until every write that entered before the
    /// close has left. Idempotent.
    ///
    /// Must not be called by a thread that holds a [`WriteGuard`] on this
    /// gate, or it waits for itself. Writes hold their guard only inside a
    /// single library call, so user code cannot be in that position.
    pub fn close(&self) {
        self.state.fetch_or(CLOSED, Ordering::AcqRel);
        let mut held = self.lock.lock().unwrap();
        while self.state.load(Ordering::Acquire) & !CLOSED != 0 {
            held = self.drained.wait(held).unwrap();
        }
    }

    /// Decrements the in-flight count, waking a waiting closer when the last
    /// write leaves a closed gate.
    fn leave(&self) {
        let prev = self.state.fetch_sub(1, Ordering::AcqRel);
        if prev == CLOSED | 1 {
            // Take the lock before notifying so the wakeup cannot slip in
            // between the closer's count check and its wait.
            let _held = self.lock.lock().unwrap();
            self.drained.notify_all();
        }
    }
}

/// Marks one write as in flight; leaving the gate on drop.
#[derive(Debug)]
pub struct WriteGuard<'a> {
    gate: &'a WriteGate,
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        self.gate.leave();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    #[test]
    fn enter_fails_after_close() {
        let gate = WriteGate::new();
        drop(gate.enter().unwrap());
        assert!(!gate.is_closed());
        gate.close();
        assert!(gate.is_closed());
        assert_eq!(gate.enter().unwrap_err(), Closed);
        gate.close(); // idempotent
    }

    #[test]
    fn close_waits_for_in_flight_writes() {
        let gate = Arc::new(WriteGate::new());
        let guard = gate.enter().unwrap();
        let closed = Arc::new(AtomicBool::new(false));

        let closer = {
            let (gate, closed) = (Arc::clone(&gate), Arc::clone(&closed));
            std::thread::spawn(move || {
                gate.close();
                closed.store(true, Ordering::SeqCst);
            })
        };

        // The closer has marked the gate closed but must still be waiting.
        while !gate.is_closed() {
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            !closed.load(Ordering::SeqCst),
            "close returned while a write was in flight"
        );
        assert_eq!(
            gate.enter().unwrap_err(),
            Closed,
            "no new writes once closing"
        );

        drop(guard);
        closer.join().unwrap();
        assert!(closed.load(Ordering::SeqCst));
    }

    #[test]
    fn many_writers_racing_a_close() {
        let gate = Arc::new(WriteGate::new());
        let writers: Vec<_> = (0..8)
            .map(|_| {
                let gate = Arc::clone(&gate);
                std::thread::spawn(move || {
                    let mut entered = 0u32;
                    while let Ok(guard) = gate.enter() {
                        entered += 1;
                        drop(guard);
                    }
                    entered
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(20));
        gate.close();
        for w in writers {
            w.join().unwrap();
        }
        // Rejected entries increment and decrement transiently, so the count
        // is only meaningful once every writer has stopped.
        assert_eq!(
            gate.state.load(Ordering::SeqCst),
            CLOSED,
            "no write left inside"
        );
    }
}
