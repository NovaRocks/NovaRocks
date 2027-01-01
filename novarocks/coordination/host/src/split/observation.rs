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
//! What a statement may show about supplying splits to each scan.
//!
//! The writer and the runtime filter feedback publish transitions here. A
//! reader derives durations from them on the same clock, so an open wait keeps
//! growing while the writer sleeps. No key, predicate or path gets in.

use super::{ScanNodeKey, supply::ScopePresence};
use novarocks_coordination_types::{MonotonicClock, MonotonicInstant};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

/// What the source of one scan is doing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceProgress {
    Unopened,
    Opening,
    /// Open, with no call in progress.
    Idle,
    Fetching,
    /// The connector had nothing ready and will wake the scan.
    NotReady,
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SupplyProgress {
    pub source: SourceProgress,
    /// Enumerated splits wait because every window is full.
    pub unplaced: bool,
    /// The source gave its last split and closed.
    pub enumerated: bool,
    /// Tasks that still have to confirm the end of the scan.
    pub unsealed_tasks: u32,
}

/// What a runtime filter came to, without its contents.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterOutcome {
    Exact,
    Empty,
    Range,
    /// It ended without a constraint for this column.
    Unconstrained,
    Unavailable,
}

/// A runtime filter that reports to the coordinator.
#[derive(Debug)]
pub struct FilterChannel {
    pub channel: u32,
    /// False if its build needs one of its scans first.
    pub waitable: bool,
    /// The scans it reaches, with the binding of each.
    pub scans: Box<[(ScanNodeKey, u32)]>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WaitState {
    /// There was nothing to wait for.
    None,
    Waiting,
    Finished,
    TimedOut,
    /// The scan or its execution ended first.
    Stopped,
    /// The facts that decide it are not known yet.
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScanWait {
    pub state: WaitState,
    /// Counted from when the execution first allowed splits.
    pub duration: Option<Duration>,
}

impl ScanWait {
    const UNKNOWN: Self = Self {
        state: WaitState::Unknown,
        duration: None,
    };
    const NONE: Self = Self {
        state: WaitState::None,
        duration: Some(Duration::ZERO),
    };
}

/// Why the first batch of a scan waits for a filter, or why it does not.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterUse {
    Awaited,
    /// The source does not prune by this column.
    NotTarget,
    /// The build of the filter needs this scan first.
    Cycle,
    /// The connector asked for no wait.
    NoWait,
    /// The source has not opened yet.
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScanFilterSnapshot {
    pub channel: u32,
    pub binding: u32,
    pub usage: FilterUse,
    /// How long this filter alone held the first batch back.
    pub wait: ScanWait,
    /// `None` while the first wait is still open. Then, `Some(None)` if the
    /// filter was not accepted in time.
    pub at_first_wait: Option<Option<FilterOutcome>>,
    pub latest: Option<FilterOutcome>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScanSnapshot {
    pub scan: ScanNodeKey,
    /// The build scans that still hold it back.
    pub builds: Box<[ScanNodeKey]>,
    pub build_wait: ScanWait,
    pub filter_wait: ScanWait,
    /// Only for a scan that may turn out to have nothing to read. The inner
    /// value is missing until that is known.
    pub required_scope: Option<Option<ScopePresence>>,
    pub supply: SupplyProgress,
    pub filters: Box<[ScanFilterSnapshot]>,
}

struct FirstWait {
    limit: Duration,
    targets: BTreeSet<u32>,
}

struct ScanFacts {
    builds: BTreeSet<ScanNodeKey>,
    has_builds: bool,
    released_at: Option<MonotonicInstant>,
    required_scope: Option<Option<ScopePresence>>,
    /// Known once the source is open.
    first_wait: Option<FirstWait>,
    supply: SupplyProgress,
    closed_at: Option<MonotonicInstant>,
}

struct FilterFacts {
    channel: FilterChannel,
    ended: Option<(MonotonicInstant, FilterOutcome)>,
}

#[derive(Default)]
struct Facts {
    since: Option<MonotonicInstant>,
    stopped: Option<MonotonicInstant>,
    scans: BTreeMap<ScanNodeKey, ScanFacts>,
    filters: Vec<FilterFacts>,
}

/// The facts of one execution. They stay readable after its writer is gone.
pub struct ScanObservation {
    clock: Arc<dyn MonotonicClock>,
    facts: Mutex<Facts>,
}

impl std::fmt::Debug for ScanObservation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ScanObservation")
            .finish_non_exhaustive()
    }
}

impl ScanObservation {
    pub fn new(clock: Arc<dyn MonotonicClock>) -> Self {
        Self {
            clock,
            facts: Mutex::default(),
        }
    }

    pub fn declare_filters(&self, channels: impl IntoIterator<Item = FilterChannel>) {
        self.facts.lock().unwrap().filters = channels
            .into_iter()
            .map(|channel| FilterFacts {
                channel,
                ended: None,
            })
            .collect();
    }

    /// The first accepted outcome of a filter. It never changes afterwards.
    pub fn filter_ended(&self, channel: u32, at: MonotonicInstant, outcome: FilterOutcome) {
        let mut facts = self.facts.lock().unwrap();
        if let Some(filter) = facts
            .filters
            .iter_mut()
            .find(|filter| filter.channel.channel == channel)
        {
            filter.ended.get_or_insert((at, outcome));
        }
    }

    /// The memory these facts keep, for the budget of the statement's details.
    pub fn retained_bytes(&self) -> u64 {
        let facts = self.facts.lock().unwrap();
        let bindings: usize = facts
            .filters
            .iter()
            .map(|filter| filter.channel.scans.len())
            .sum();
        let builds: usize = facts.scans.values().map(|scan| scan.builds.len()).sum();
        // Every binding can become a target of its scan.
        let bytes = size_of::<Self>()
            + facts.scans.len() * (size_of::<ScanNodeKey>() + size_of::<ScanFacts>())
            + facts.filters.len() * size_of::<FilterFacts>()
            + bindings * (size_of::<(ScanNodeKey, u32)>() + size_of::<u32>())
            + builds * size_of::<ScanNodeKey>();
        bytes as u64
    }

    pub fn snapshot(&self) -> Vec<ScanSnapshot> {
        self.snapshot_at(self.clock.now())
    }

    pub fn snapshot_at(&self, now: MonotonicInstant) -> Vec<ScanSnapshot> {
        let facts = self.facts.lock().unwrap();
        facts
            .scans
            .iter()
            .map(|(scan, state)| facts.describe(*scan, state, now))
            .collect()
    }
}

impl Facts {
    fn describe(
        &self,
        scan: ScanNodeKey,
        state: &ScanFacts,
        now: MonotonicInstant,
    ) -> ScanSnapshot {
        let reaching = || {
            self.filters.iter().flat_map(move |filter| {
                let scans = filter.channel.scans.iter();
                scans
                    .filter(move |(reached, _)| *reached == scan)
                    .map(move |(_, binding)| (filter, *binding))
            })
        };
        let window = self.since.map(|since| Window {
            since,
            now,
            cut: [self.stopped, state.closed_at].into_iter().flatten().min(),
        });
        let build_wait = match (state.has_builds, &window) {
            (false, _) => ScanWait::NONE,
            (true, None) => ScanWait::UNKNOWN,
            (true, Some(window)) => window.wait(state.released_at, None),
        };
        let usage = |filter: &FilterFacts, binding: u32| match &state.first_wait {
            None => FilterUse::Unknown,
            Some(first) if !first.targets.contains(&binding) => FilterUse::NotTarget,
            Some(_) if !filter.channel.waitable => FilterUse::Cycle,
            Some(first) if first.limit.is_zero() => FilterUse::NoWait,
            Some(_) => FilterUse::Awaited,
        };
        let wait_for = |ended: Option<MonotonicInstant>| match (&window, &state.first_wait) {
            (Some(window), Some(first)) => {
                window.wait(ended, Some(window.since.saturating_add(first.limit)))
            }
            _ => ScanWait::UNKNOWN,
        };
        let awaited: Vec<_> = reaching()
            .filter(|(filter, binding)| usage(filter, *binding) == FilterUse::Awaited)
            .map(|(filter, _)| filter.ended.map(|(at, _)| at))
            .collect();
        let filter_wait = if reaching().next().is_none() {
            ScanWait::NONE
        } else if state.first_wait.is_none() {
            ScanWait::UNKNOWN
        } else if awaited.is_empty() {
            ScanWait::NONE
        } else {
            // Missing as long as one of them is.
            let last = awaited.into_iter().collect::<Option<Vec<_>>>();
            wait_for(last.and_then(|ended| ended.into_iter().max()))
        };
        let first_wait_end = match (filter_wait.state, &window) {
            (WaitState::Waiting | WaitState::Unknown, _) | (_, None) => None,
            (_, Some(window)) => Some(
                window
                    .since
                    .saturating_add(filter_wait.duration.unwrap_or_default()),
            ),
        };
        let filters = reaching()
            .map(|(filter, binding)| {
                let usage = usage(filter, binding);
                let ended = filter.ended;
                ScanFilterSnapshot {
                    channel: filter.channel.channel,
                    binding,
                    usage,
                    wait: match usage {
                        FilterUse::Awaited => wait_for(ended.map(|(at, _)| at)),
                        FilterUse::Unknown => ScanWait::UNKNOWN,
                        _ => ScanWait::NONE,
                    },
                    at_first_wait: first_wait_end.map(|end| {
                        ended
                            .filter(|(at, _)| match filter_wait.state {
                                // One accepted at the deadline came too late.
                                WaitState::TimedOut | WaitState::Stopped => *at < end,
                                _ => *at <= end,
                            })
                            .map(|(_, outcome)| outcome)
                    }),
                    latest: ended.map(|(_, outcome)| outcome),
                }
            })
            .collect();
        ScanSnapshot {
            scan,
            builds: state.builds.iter().copied().collect(),
            build_wait,
            filter_wait,
            required_scope: state.required_scope,
            supply: state.supply,
            filters,
        }
    }
}

struct Window {
    since: MonotonicInstant,
    now: MonotonicInstant,
    /// Nothing waits any longer once the scan or the execution ended.
    cut: Option<MonotonicInstant>,
}

impl Window {
    fn wait(
        &self,
        ended: Option<MonotonicInstant>,
        deadline: Option<MonotonicInstant>,
    ) -> ScanWait {
        let in_time = ended.filter(|at| deadline.is_none_or(|deadline| *at < deadline));
        let resolved = match (in_time, deadline) {
            (Some(at), _) => Some((at, WaitState::Finished)),
            (None, Some(deadline)) if self.now.has_reached(deadline) => {
                Some((deadline, WaitState::TimedOut))
            }
            _ => None,
        };
        let (end, state) = match (resolved, self.cut) {
            (Some((at, state)), cut) if cut.is_none_or(|cut| at <= cut) => (at, state),
            (_, Some(cut)) => (cut, WaitState::Stopped),
            _ => (self.now, WaitState::Waiting),
        };
        ScanWait {
            state,
            duration: Some(end.saturating_duration_since(self.since)),
        }
    }
}

/// The writer's end. Only transitions take the lock. Losing it ends every
/// open wait, however the writer went away.
pub(super) struct SupplyReporter {
    observation: Arc<ScanObservation>,
    last: BTreeMap<ScanNodeKey, SupplyProgress>,
}

impl SupplyReporter {
    pub(super) fn new(
        observation: Arc<ScanObservation>,
        scans: impl IntoIterator<Item = ScanNodeKey>,
        builds: &BTreeMap<ScanNodeKey, BTreeSet<ScanNodeKey>>,
    ) -> Self {
        let supply = SupplyProgress {
            source: SourceProgress::Unopened,
            unplaced: false,
            enumerated: false,
            unsealed_tasks: 0,
        };
        let last: BTreeMap<_, _> = scans.into_iter().map(|scan| (scan, supply)).collect();
        observation.facts.lock().unwrap().scans = last
            .keys()
            .map(|scan| {
                let builds = builds.get(scan).cloned().unwrap_or_default();
                let facts = ScanFacts {
                    has_builds: !builds.is_empty(),
                    builds,
                    released_at: None,
                    required_scope: None,
                    first_wait: None,
                    supply,
                    closed_at: None,
                };
                (*scan, facts)
            })
            .collect();
        Self { observation, last }
    }

    fn scan(&self, scan: ScanNodeKey, update: impl FnOnce(&mut ScanFacts)) {
        let mut facts = self.observation.facts.lock().unwrap();
        update(facts.scans.get_mut(&scan).expect("an observed scan"));
    }

    pub(super) fn started(&self, at: MonotonicInstant) {
        self.observation.facts.lock().unwrap().since = Some(at);
    }

    pub(super) fn stopped(&self) {
        let now = self.observation.clock.now();
        let mut facts = self.observation.facts.lock().unwrap();
        facts.stopped.get_or_insert(now);
    }

    pub(super) fn required_scope(&self, scan: ScanNodeKey, presence: Option<ScopePresence>) {
        self.scan(scan, |facts| facts.required_scope = Some(presence));
    }

    pub(super) fn opened(&self, scan: ScanNodeKey, limit: Duration, targets: BTreeSet<u32>) {
        self.scan(scan, |facts| {
            facts.first_wait = Some(FirstWait { limit, targets });
        });
    }

    pub(super) fn builds(
        &self,
        scan: ScanNodeKey,
        builds: &BTreeSet<ScanNodeKey>,
        now: MonotonicInstant,
    ) {
        self.scan(scan, |facts| {
            facts.builds.clone_from(builds);
            if builds.is_empty() {
                facts.released_at = Some(now);
            }
        });
    }

    pub(super) fn progress(
        &mut self,
        scan: ScanNodeKey,
        progress: SupplyProgress,
        now: MonotonicInstant,
    ) {
        let last = self.last.get_mut(&scan).expect("an observed scan");
        if *last == progress {
            return;
        }
        *last = progress;
        self.scan(scan, |facts| {
            facts.supply = progress;
            if progress.source == SourceProgress::Closed {
                facts.closed_at.get_or_insert(now);
            }
        });
    }
}

impl Drop for SupplyReporter {
    fn drop(&mut self) {
        self.stopped();
    }
}

#[cfg(test)]
mod tests;
