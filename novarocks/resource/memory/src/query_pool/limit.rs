// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#[cfg(loom)]
use crate::sync::LoomTryUpdate as _;
use crate::sync::{AtomicI64, AtomicU32, AtomicU64, Ordering};

const OPEN: u32 = 0;
const PUBLISHING: u32 = 1;
const READY: u32 = 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExceededMemoryLimit {
    pub limit_bytes: u64,
    pub allocated_bytes: i64,
    pub delta_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryLimitStatus {
    Open,
    Exceeded(ExceededMemoryLimit),
}

/// The first qualifying report that claims this attempt owns its snapshot.
#[derive(Debug, Default)]
pub struct AttemptMemoryLimit {
    state: AtomicU32,
    limit: AtomicU64,
    allocated: AtomicI64,
    delta: AtomicU64,
}

impl AttemptMemoryLimit {
    pub fn new() -> Self {
        Self::default()
    }

    fn record(&self, failure: ExceededMemoryLimit) {
        if self.claim() {
            self.publish(failure);
        }
    }

    fn claim(&self) -> bool {
        self.state
            .compare_exchange(OPEN, PUBLISHING, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    fn publish(&self, failure: ExceededMemoryLimit) {
        self.limit.store(failure.limit_bytes, Ordering::Relaxed);
        self.allocated
            .store(failure.allocated_bytes, Ordering::Relaxed);
        self.delta.store(failure.delta_bytes, Ordering::Relaxed);
        self.state.store(READY, Ordering::Release);
    }

    pub fn status(&self) -> MemoryLimitStatus {
        self.read_status(|| {})
    }

    fn read_status(&self, observed_writer: impl FnOnce()) -> MemoryLimitStatus {
        let mut state = self.state.load(Ordering::Acquire);
        if state == OPEN {
            return MemoryLimitStatus::Open;
        }
        if state == PUBLISHING {
            observed_writer();
            // The writer performs only four atomic stores after claiming the slot.
            #[cfg(not(loom))]
            std::hint::spin_loop();
            state = self.state.load(Ordering::Acquire);
            while state == PUBLISHING {
                #[cfg(loom)]
                loom::thread::yield_now();
                #[cfg(not(loom))]
                std::thread::yield_now();
                state = self.state.load(Ordering::Acquire);
            }
        }
        debug_assert_eq!(state, READY);
        MemoryLimitStatus::Exceeded(ExceededMemoryLimit {
            limit_bytes: self.limit.load(Ordering::Relaxed),
            allocated_bytes: self.allocated.load(Ordering::Relaxed),
            delta_bytes: self.delta.load(Ordering::Relaxed),
        })
    }
}

#[derive(Debug)]
pub(super) struct QueryBytes {
    limit: u64,
    accounted: AtomicI64,
    peak: AtomicU64,
}

impl QueryBytes {
    pub(super) fn new(limit: u64) -> Self {
        Self {
            limit,
            accounted: AtomicI64::new(0),
            peak: AtomicU64::new(0),
        }
    }

    pub(super) fn limit(&self) -> u64 {
        self.limit
    }

    pub(super) fn accounted(&self) -> i64 {
        self.accounted.load(Ordering::Acquire)
    }

    pub(super) fn peak(&self) -> u64 {
        self.peak.load(Ordering::Acquire)
    }

    fn observe_peak(&self, after: i64) {
        if after > 0 {
            self.peak.fetch_max(after as u64, Ordering::Release);
        }
    }

    pub(super) fn try_credit(&self, delta: i64) -> Result<(), i64> {
        let before = self
            .accounted
            .try_update(Ordering::AcqRel, Ordering::Acquire, |before| {
                before
                    .checked_add(delta)
                    .filter(|after| i128::from(*after) <= i128::from(self.limit))
            })?;
        self.observe_peak(before + delta);
        Ok(())
    }

    pub(super) fn report(&self, attempt: Option<&AttemptMemoryLimit>, delta: i64) {
        if let Some(failure) = self.apply(delta)
            && let Some(attempt) = attempt
        {
            attempt.record(failure);
        }
    }

    fn apply(&self, delta: i64) -> Option<ExceededMemoryLimit> {
        if delta == 0 {
            return None;
        }
        let before = self.accounted.fetch_add(delta, Ordering::AcqRel);
        let after = before + delta;
        self.observe_peak(after);
        (delta > 0 && i128::from(after) > i128::from(self.limit)).then_some(ExceededMemoryLimit {
            limit_bytes: self.limit,
            allocated_bytes: before,
            delta_bytes: delta as u64,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn checks_first_successful_registration() {
        let query = QueryBytes::new(100);
        let attempt = AttemptMemoryLimit::new();
        assert!(query.apply(90).is_none());
        let first = query.apply(20).unwrap();
        assert_eq!(first.allocated_bytes, 90);
        // A is preempted here before claiming the attempt.
        assert!(query.apply(-25).is_none());
        query.report(Some(&attempt), 40);
        attempt.record(first);
        assert_eq!(
            attempt.status(),
            MemoryLimitStatus::Exceeded(ExceededMemoryLimit {
                limit_bytes: 100,
                allocated_bytes: 85,
                delta_bytes: 40,
            })
        );
        assert_eq!(query.accounted(), 125);
        assert_eq!(query.peak(), 125);
    }

    #[test]
    fn a_delayed_report_does_not_overwrite_the_first_claim() {
        #[cfg(not(loom))]
        checks_first_successful_registration();
        #[cfg(loom)]
        loom::model(checks_first_successful_registration);
    }

    #[cfg(not(loom))]
    #[test]
    fn a_reader_waits_for_the_claim_but_a_competing_report_does_not() {
        let query = QueryBytes::new(100);
        let attempt = AttemptMemoryLimit::new();
        let first = query.apply(110).unwrap();
        assert!(attempt.claim());
        attempt.limit.store(first.limit_bytes, Ordering::Relaxed);
        std::thread::scope(|threads| {
            let (tx, rx) = std::sync::mpsc::channel();
            let source = &attempt;
            let reader = threads.spawn(move || source.read_status(|| tx.send(()).unwrap()));
            rx.recv().unwrap();
            query.report(Some(&attempt), 10);
            query.report(Some(&attempt), -120);
            attempt.publish(first);
            assert_eq!(reader.join().unwrap(), MemoryLimitStatus::Exceeded(first));
        });
        assert_eq!(attempt.status(), MemoryLimitStatus::Exceeded(first));
    }

    #[cfg(loom)]
    #[test]
    fn a_concurrent_reader_observes_only_a_complete_claim() {
        loom::model(|| {
            let attempt = loom::sync::Arc::new(AttemptMemoryLimit::new());
            let failure = ExceededMemoryLimit {
                limit_bytes: 100,
                allocated_bytes: 85,
                delta_bytes: 40,
            };
            let writer = {
                let attempt = attempt.clone();
                loom::thread::spawn(move || attempt.record(failure))
            };
            if let MemoryLimitStatus::Exceeded(observed) = attempt.status() {
                assert_eq!(observed, failure);
            }
            writer.join().unwrap();
            assert_eq!(attempt.status(), MemoryLimitStatus::Exceeded(failure));
        });
    }
}
