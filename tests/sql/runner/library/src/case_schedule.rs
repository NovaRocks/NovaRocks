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

use rayon::ThreadPool;
use serde::Serialize;
use std::sync::Mutex;
use std::time::Instant;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct CaseKey {
    pub suite: String,
    pub stem: String,
}

impl CaseKey {
    pub(crate) fn new(suite: &str, stem: &str) -> Self {
        Self {
            suite: suite.to_owned(),
            stem: stem.to_owned(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum ScheduleSegment {
    Ordinary,
    Exclusive,
}

#[derive(Debug, Default)]
pub(crate) struct CaseSchedule {
    cases: Vec<(ScheduleSegment, CaseKey)>,
}

impl CaseSchedule {
    pub(crate) fn new(cases: impl IntoIterator<Item = (CaseKey, bool)>) -> Self {
        let mut cases = cases
            .into_iter()
            .map(|(key, exclusive)| {
                let segment = if exclusive {
                    ScheduleSegment::Exclusive
                } else {
                    ScheduleSegment::Ordinary
                };
                (segment, key)
            })
            .collect::<Vec<_>>();
        cases.sort();
        Self { cases }
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &CaseKey> {
        self.cases.iter().map(|(_, key)| key)
    }

    /// The ordinary queue grants places in key order. The callbacks and their
    /// cleanup settle before the caller can dispatch any exclusive case.
    pub(crate) fn run<T: Send>(
        &self,
        pool: &ThreadPool,
        can_start: impl Fn() -> bool + Sync,
        execute: impl Fn(&CaseKey, Dispatch) -> T + Sync,
    ) -> Vec<(CaseKey, T)> {
        let origin = Instant::now();
        let ordinary_end = self
            .cases
            .partition_point(|(segment, _)| *segment == ScheduleSegment::Ordinary);
        let queue = Mutex::new(self.cases[..ordinary_end].iter().enumerate());
        let ordinary_results = pool.broadcast(|_| {
            let mut completed = Vec::new();
            loop {
                let picked = {
                    let mut queue = queue.lock().expect("case schedule queue");
                    if !can_start() {
                        break;
                    }
                    queue.next().map(|(index, (segment, key))| {
                        (index, key, Dispatch::started(origin, *segment))
                    })
                };
                let Some((index, key, dispatch)) = picked else {
                    break;
                };
                completed.push((index, execute(key, dispatch)));
            }
            completed
        });
        let mut ordinary_results = ordinary_results.into_iter().flatten().collect::<Vec<_>>();
        ordinary_results.sort_by_key(|(index, _)| *index);
        let mut ordinary_results = ordinary_results.into_iter().peekable();

        self.cases
            .iter()
            .enumerate()
            .map(|(index, (segment, key))| {
                let result = if ordinary_results
                    .peek()
                    .is_some_and(|(done, _)| *done == index)
                {
                    ordinary_results.next().expect("observed ordinary result").1
                } else {
                    let dispatch = if *segment == ScheduleSegment::Exclusive && can_start() {
                        Dispatch::started(origin, *segment)
                    } else {
                        Dispatch {
                            origin,
                            segment: *segment,
                            started: None,
                        }
                    };
                    execute(key, dispatch)
                };
                (key.clone(), result)
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Dispatch {
    origin: Instant,
    segment: ScheduleSegment,
    pub started: Option<Instant>,
}

impl Dispatch {
    pub(crate) fn started(origin: Instant, segment: ScheduleSegment) -> Self {
        Self {
            origin,
            segment,
            started: Some(Instant::now()),
        }
    }

    pub(crate) fn complete(self, finished: Option<Instant>) -> ScheduleEvidence {
        let nanos = |instant: Instant| instant.saturating_duration_since(self.origin).as_nanos();
        ScheduleEvidence {
            segment: self.segment,
            queued_ns: 0,
            started_ns: self.started.map(nanos),
            finished_ns: finished.map(nanos),
            settled_ns: self.started.map(|_| nanos(Instant::now())),
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct ScheduleEvidence {
    segment: ScheduleSegment,
    queued_ns: u64,
    started_ns: Option<u128>,
    finished_ns: Option<u128>,
    settled_ns: Option<u128>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[test]
    fn ordinary_cases_overlap_and_exclusive_cases_wait_for_cleanup() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let schedule = CaseSchedule::new([
            (CaseKey::new("a", "drain-two"), true),
            (CaseKey::new("a", "write"), false),
            (CaseKey::new("b", "drain-one"), true),
            (CaseKey::new("b", "write"), false),
        ]);
        let barrier = Barrier::new(2);
        let cleaned = AtomicUsize::new(0);
        let exclusive_active = AtomicBool::new(false);

        let results = schedule.run(
            &pool,
            || true,
            |key, dispatch| {
                assert!(dispatch.started.is_some());
                if key.stem == "write" {
                    barrier.wait();
                    assert!(!exclusive_active.load(Ordering::SeqCst));
                    cleaned.fetch_add(1, Ordering::SeqCst);
                } else {
                    assert_eq!(cleaned.load(Ordering::SeqCst), 2);
                    assert!(!exclusive_active.swap(true, Ordering::SeqCst));
                    exclusive_active.store(false, Ordering::SeqCst);
                }
                dispatch.complete(Some(Instant::now()))
            },
        );
        assert_eq!(
            results
                .iter()
                .map(|(key, _)| (key.suite.as_str(), key.stem.as_str()))
                .collect::<Vec<_>>(),
            [
                ("a", "write"),
                ("b", "write"),
                ("a", "drain-two"),
                ("b", "drain-one")
            ],
        );
        let ordinary_exit = results[..2]
            .iter()
            .map(|(_, e)| e.settled_ns.unwrap())
            .max()
            .unwrap();
        let first = &results[2].1;
        let second = &results[3].1;
        assert!(ordinary_exit <= first.started_ns.unwrap());
        assert!(first.settled_ns.unwrap() <= second.started_ns.unwrap());
    }

    #[test]
    fn cancellation_leaves_undispatched_cases_unstarted_and_drains_workers() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let schedule = CaseSchedule::new([
            (CaseKey::new("a", "first"), false),
            (CaseKey::new("a", "second"), false),
            (CaseKey::new("a", "third"), false),
            (CaseKey::new("b", "exclusive"), true),
        ]);
        let start = Barrier::new(2);
        let cancelled = AtomicBool::new(false);
        let workers_exited = AtomicUsize::new(0);
        let results = schedule.run(
            &pool,
            || !cancelled.load(Ordering::SeqCst),
            |key, dispatch| {
                if dispatch.started.is_some() {
                    start.wait();
                    cancelled.store(true, Ordering::SeqCst);
                    workers_exited.fetch_add(1, Ordering::SeqCst);
                    assert!(matches!(key.stem.as_str(), "first" | "second"));
                    dispatch.complete(Some(Instant::now()))
                } else {
                    assert_eq!(workers_exited.load(Ordering::SeqCst), 2);
                    dispatch.complete(None)
                }
            },
        );
        assert!(
            results[..2]
                .iter()
                .all(|(_, result)| result.settled_ns.is_some())
        );
        assert!(
            results[2..]
                .iter()
                .all(|(_, result)| result.started_ns.is_none())
        );
    }
}
