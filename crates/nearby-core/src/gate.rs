//! Counts connections that have not yet proven who they are, and decides which to drop when
//! there are too many.
//!
//! Slots are counted per source address. One address can hold only a few, and when the total is
//! full the slot dropped comes from the address holding the most. So a flood from one computer
//! can only ever push out its own connections, and a paired computer elsewhere gets through.

use std::collections::VecDeque;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::Notify;

/// How many unproven connections there can be at once.
pub(crate) const MAX_UNPROVEN: usize = 32;
/// How many of those one source address can hold.
pub(crate) const MAX_PER_SOURCE: usize = 8;

pub(crate) struct Gate {
    next: AtomicU64,
    max: usize,
    max_per_source: usize,
    /// Oldest first.
    waiting: Mutex<VecDeque<Waiting>>,
}

struct Waiting {
    id: u64,
    source: IpAddr,
    dropped: Arc<Notify>,
}

pub(crate) struct Slot<'a> {
    gate: &'a Gate,
    id: u64,
    dropped: Arc<Notify>,
}

impl Gate {
    pub(crate) fn new() -> Gate {
        Gate::with_limits(MAX_UNPROVEN, MAX_PER_SOURCE)
    }

    pub(crate) fn with_limits(max: usize, max_per_source: usize) -> Gate {
        Gate {
            next: AtomicU64::new(0),
            max,
            max_per_source,
            waiting: Mutex::new(VecDeque::new()),
        }
    }

    fn waiting(&self) -> MutexGuard<'_, VecDeque<Waiting>> {
        self.waiting
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Counts a new connection from `source`, dropping the oldest of the right source if there
    /// is no room.
    pub(crate) fn enter(&self, source: IpAddr) -> Slot<'_> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let dropped = Arc::new(Notify::new());
        let mut waiting = self.waiting();
        let held = waiting.iter().filter(|w| w.source == source).count();
        let victim = if held >= self.max_per_source {
            Some(source)
        } else if waiting.len() >= self.max {
            heaviest_source(&waiting)
        } else {
            None
        };
        if let Some(victim) = victim
            && let Some(position) = waiting.iter().position(|w| w.source == victim)
            && let Some(oldest) = waiting.remove(position)
        {
            oldest.dropped.notify_one();
        }
        waiting.push_back(Waiting {
            id,
            source,
            dropped: dropped.clone(),
        });
        Slot {
            gate: self,
            id,
            dropped,
        }
    }

    #[cfg(test)]
    fn held_by(&self, source: IpAddr) -> usize {
        self.waiting().iter().filter(|w| w.source == source).count()
    }
}

/// The source address holding the most slots.
fn heaviest_source(waiting: &VecDeque<Waiting>) -> Option<IpAddr> {
    let mut counts: Vec<(IpAddr, usize)> = Vec::new();
    for w in waiting {
        match counts.iter_mut().find(|(source, _)| *source == w.source) {
            Some((_, count)) => *count += 1,
            None => counts.push((w.source, 1)),
        }
    }
    counts
        .into_iter()
        .max_by_key(|(_, count)| *count)
        .map(|(source, _)| source)
}

impl Slot<'_> {
    /// Stops counting this connection. Safe to call more than once.
    pub(crate) fn release(&self) {
        self.gate.waiting().retain(|w| w.id != self.id);
    }

    pub(crate) async fn evicted(&self) {
        self.dropped.notified().await;
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(last: u8) -> IpAddr {
        IpAddr::from([10, 0, 0, last])
    }

    #[test]
    fn one_source_can_only_push_out_its_own() {
        let gate = Gate::with_limits(32, 8);
        let paired: Vec<_> = (0..3).map(|_| gate.enter(ip(1))).collect();
        let flood: Vec<_> = (0..500).map(|_| gate.enter(ip(2))).collect();
        assert_eq!(gate.held_by(ip(2)), 8);
        assert_eq!(gate.held_by(ip(1)), 3);
        // The oldest of the flood were dropped; the paired computer's were not.
        for slot in &paired {
            assert!(slot.dropped.try_notified_is_clear());
        }
        drop(flood);
    }

    #[test]
    fn when_full_the_heaviest_source_gives_way() {
        let gate = Gate::with_limits(12, 8);
        let a: Vec<_> = (0..8).map(|_| gate.enter(ip(1))).collect();
        let b: Vec<_> = (0..4).map(|_| gate.enter(ip(2))).collect();
        // Full. A newcomer from a third address displaces the heaviest source, not the newest.
        let _c = gate.enter(ip(3));
        assert_eq!(gate.held_by(ip(1)), 7);
        assert_eq!(gate.held_by(ip(2)), 4);
        assert_eq!(gate.held_by(ip(3)), 1);
        drop((a, b));
    }

    trait Clear {
        fn try_notified_is_clear(&self) -> bool;
    }

    impl Clear for Arc<Notify> {
        /// A stored notification would make this wait return at once.
        fn try_notified_is_clear(&self) -> bool {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            rt.block_on(async {
                tokio::time::timeout(std::time::Duration::from_millis(5), self.notified())
                    .await
                    .is_err()
            })
        }
    }
}
