use crate::model::DocId;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

/// Thin broadcast event: does not embed `T`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TreeChange {
    pub change_type: ChangeType,
    pub id: DocId,
    pub timestamp: DateTime<Utc>,
    pub version: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeType {
    Stash,
    Toss,
    Squabble,
}

/// Buffers events and delivers them in batches.
pub struct BufferedSubscription {
    inner: super::tree::Subscription,
    buffer_size: usize,
}

impl BufferedSubscription {
    pub fn new(sub: super::tree::Subscription, buffer_size: usize) -> Self {
        Self {
            inner: sub,
            buffer_size,
        }
    }

    /// Collect up to `buffer_size` events, returning immediately if none
    /// are available after collecting at least one.
    pub fn recv_batch(&self) -> Vec<TreeChange> {
        let mut batch = Vec::new();
        // Block for first event.
        if let Ok(ev) = self.inner.recv() {
            batch.push(ev);
        } else {
            return batch;
        }
        // Try to fill remaining buffer without blocking.
        while batch.len() < self.buffer_size {
            match self.inner.try_recv() {
                Some(ev) => batch.push(ev),
                None => break,
            }
        }
        batch
    }
}

/// Throttles events to at most one per interval.
pub struct ThrottledSubscription {
    inner: super::tree::Subscription,
    interval: Duration,
    last_emit: parking_lot::Mutex<Option<Instant>>,
}

impl ThrottledSubscription {
    pub fn new(sub: super::tree::Subscription, interval: Duration) -> Self {
        Self {
            inner: sub,
            interval,
            last_emit: parking_lot::Mutex::new(None),
        }
    }

    /// Receive the next event, dropping events that arrive too quickly.
    /// Blocks until an event passes the throttle.
    pub fn recv(&self) -> crate::error::Result<TreeChange> {
        loop {
            let ev = self.inner.recv()?;
            let mut last = self.last_emit.lock();
            let now = Instant::now();
            match *last {
                Some(t) if now.duration_since(t) < self.interval => {
                    // Drop this event, too soon.
                    continue;
                }
                _ => {
                    *last = Some(now);
                    return Ok(ev);
                }
            }
        }
    }

    /// Non-blocking variant: try to receive a throttled event.
    pub fn try_recv(&self) -> Option<TreeChange> {
        loop {
            let ev = self.inner.try_recv()?;
            let mut last = self.last_emit.lock();
            let now = Instant::now();
            match *last {
                Some(t) if now.duration_since(t) < self.interval => {
                    // Drop this event, too soon -- try the next queued one.
                    continue;
                }
                _ => {
                    *last = Some(now);
                    return Some(ev);
                }
            }
        }
    }
}

/// Samples events at a given rate (1 in N).
pub struct SampledSubscription {
    inner: super::tree::Subscription,
    sample_rate: usize,
    counter: std::sync::atomic::AtomicUsize,
}

impl SampledSubscription {
    pub fn new(sub: super::tree::Subscription, sample_rate: usize) -> Self {
        Self {
            inner: sub,
            sample_rate: sample_rate.max(1),
            counter: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Receive the next sampled event (every Nth event).
    pub fn recv(&self) -> crate::error::Result<TreeChange> {
        loop {
            let ev = self.inner.recv()?;
            let n = self
                .counter
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if n.is_multiple_of(self.sample_rate) {
                return Ok(ev);
            }
        }
    }
}

/// Filters events by a user-supplied predicate.
pub struct FilteredSubscription {
    inner: super::tree::Subscription,
    predicate: Box<dyn Fn(&TreeChange) -> bool + Send + Sync>,
}

impl FilteredSubscription {
    pub fn new(
        sub: super::tree::Subscription,
        predicate: impl Fn(&TreeChange) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner: sub,
            predicate: Box::new(predicate),
        }
    }

    /// Receive the next event that passes the predicate. Blocks until one matches.
    pub fn recv(&self) -> crate::error::Result<TreeChange> {
        loop {
            let ev = self.inner.recv()?;
            if (self.predicate)(&ev) {
                return Ok(ev);
            }
        }
    }

    /// Non-blocking: returns the next queued event that matches, or None.
    pub fn try_recv(&self) -> Option<TreeChange> {
        loop {
            let ev = self.inner.try_recv()?;
            if (self.predicate)(&ev) {
                return Some(ev);
            }
        }
    }
}
