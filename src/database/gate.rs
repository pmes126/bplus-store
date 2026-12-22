//! Write gate: refuses new writes to a tree and waits for the in-flight ones.
//!
//! Every write to a tree enters the tree's gate for its duration. `drop_tree`
//! closes the gate, which refuses new writes and waits until the in-flight
//! ones have left, so no handle can write to the tree's pages afterwards.
//! `Db::poison` closes every tree's gate the same way. Reads only check
//! [`is_closed`].
//!
//! [`is_closed`]: WriteGate::is_closed

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

/// Top bit of `state`: set once the gate is closed.
const CLOSED: u64 = 1 << 63;

/// Returned when an operation is attempted after the gate has closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Closed;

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

        let close_thread = {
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
        close_thread.join().unwrap();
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
