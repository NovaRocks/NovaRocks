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

use super::*;
use WaitState::{Finished, Stopped, TimedOut, Unknown, Waiting};

const PROBE: ScanNodeKey = ScanNodeKey::new(0, 7);
const BUILD: ScanNodeKey = ScanNodeKey::new(1, 8);
const START: u64 = 5_000;

/// Milliseconds since the execution allowed splits.
#[derive(Debug, Default)]
struct Clock(Mutex<u64>);

impl Clock {
    fn set(&self, at: u64) {
        *self.0.lock().unwrap() = at;
    }
}

impl MonotonicClock for Clock {
    fn now(&self) -> MonotonicInstant {
        at(*self.0.lock().unwrap())
    }
}

fn at(millis: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_millis(START + millis))
}

struct Observed {
    clock: Arc<Clock>,
    observation: Arc<ScanObservation>,
    reporter: SupplyReporter,
}

impl Observed {
    /// A probe behind one build scan and two filters, A and B.
    fn new(limit: u64) -> Self {
        let clock = Arc::new(Clock::default());
        let observation = Arc::new(ScanObservation::new(clock.clone()));
        observation.declare_filters([1, 2].map(|channel| FilterChannel {
            channel,
            waitable: true,
            scans: [(PROBE, channel * 10)].into(),
        }));
        let builds = [(PROBE, [BUILD].into())].into();
        let reporter = SupplyReporter::new(observation.clone(), [PROBE, BUILD], &builds);
        reporter.opened(PROBE, Duration::from_millis(limit), [10, 20].into());
        reporter.opened(BUILD, Duration::ZERO, BTreeSet::new());
        reporter.started(at(0));
        Self {
            clock,
            observation,
            reporter,
        }
    }

    fn filter(&self, channel: u32, millis: u64) {
        self.observation
            .filter_ended(channel, at(millis), FilterOutcome::Exact);
    }

    fn release(&self, millis: u64) {
        self.reporter.builds(PROBE, &BTreeSet::new(), at(millis));
    }

    fn close(&mut self, scan: ScanNodeKey, millis: u64) {
        let closed = SupplyProgress {
            source: SourceProgress::Closed,
            unplaced: false,
            enumerated: true,
            unsealed_tasks: 1,
        };
        self.reporter.progress(scan, closed, at(millis));
    }

    fn probe(&self, millis: u64) -> ScanSnapshot {
        self.clock.set(millis);
        let mut scans = self.observation.snapshot();
        assert_eq!(scans.len(), 2, "one row for each scan");
        scans.swap_remove(0)
    }
}

fn wait(state: WaitState, millis: u64) -> ScanWait {
    ScanWait {
        state,
        duration: Some(Duration::from_millis(millis)),
    }
}

#[test]
fn both_waits_start_together_and_a_late_filter_rewrites_neither() {
    let observed = Observed::new(1_000);
    // Nobody wakes the writer between these two readings.
    for now in [100, 150] {
        let probe = observed.probe(now);
        assert_eq!(probe.build_wait, wait(Waiting, now));
        assert_eq!(probe.filter_wait, wait(Waiting, now));
        assert_eq!(*probe.builds, [BUILD]);
        assert!(
            probe
                .filters
                .iter()
                .all(|filter| filter.at_first_wait.is_none())
        );
    }
    observed.filter(1, 200);
    observed.release(600);
    let probe = observed.probe(900);
    assert_eq!(probe.build_wait, wait(Finished, 600));
    assert_eq!(probe.filter_wait, wait(Waiting, 900));
    assert_eq!(probe.filters[0].wait, wait(Finished, 200));

    observed.filter(2, 1_350);
    let probe = observed.probe(2_000);
    assert!(probe.builds.is_empty());
    assert_eq!(probe.build_wait, wait(Finished, 600));
    assert_eq!(probe.filter_wait, wait(TimedOut, 1_000));
    let [a, b] = &*probe.filters else {
        panic!("two filters");
    };
    assert_eq!(a.at_first_wait, Some(Some(FilterOutcome::Exact)));
    assert_eq!(b.at_first_wait, Some(None));
    assert_eq!(b.wait, wait(TimedOut, 1_000));
    assert_eq!(b.latest, Some(FilterOutcome::Exact));
}

#[test]
fn a_scan_held_past_its_filters_reports_when_they_ended() {
    let observed = Observed::new(1_000);
    observed.filter(1, 200);
    observed.filter(2, 400);
    observed.release(1_500);
    let probe = observed.probe(1_600);
    assert_eq!(probe.build_wait, wait(Finished, 1_500));
    assert_eq!(probe.filter_wait, wait(Finished, 400));
    let exact = Some(Some(FilterOutcome::Exact));
    assert!(
        probe
            .filters
            .iter()
            .all(|filter| filter.at_first_wait == exact)
    );
}

#[test]
fn a_filter_accepted_at_the_deadline_came_too_late() {
    let observed = Observed::new(1_000);
    observed.filter(1, 200);
    observed.filter(2, 1_000);
    let probe = observed.probe(1_000);
    assert_eq!(probe.filter_wait, wait(TimedOut, 1_000));
    assert_eq!(probe.filters[1].at_first_wait, Some(None));
    assert_eq!(probe.filters[1].latest, Some(FilterOutcome::Exact));
}

#[test]
fn a_scan_that_waits_for_nothing_reports_zero() {
    let mut observed = Observed::new(0);
    let probe = observed.probe(300);
    assert_eq!(probe.filter_wait, ScanWait::NONE);
    assert!(
        probe
            .filters
            .iter()
            .all(|filter| filter.usage == FilterUse::NoWait)
    );
    let build = observed.observation.snapshot().pop().unwrap();
    assert_eq!(
        (build.build_wait, build.filter_wait),
        (ScanWait::NONE, ScanWait::NONE)
    );
    // Its end says nothing about waits it never had.
    observed.close(BUILD, 400);
    let build = observed.observation.snapshot().pop().unwrap();
    assert_eq!(build.build_wait, ScanWait::NONE);
    assert_eq!(build.supply.source, SourceProgress::Closed);
}

#[test]
fn an_open_wait_ends_with_its_scan_or_its_execution() {
    let mut withdrawn = Observed::new(1_000);
    withdrawn.filter(1, 200);
    withdrawn.close(PROBE, 300);
    let probe = withdrawn.probe(5_000);
    assert_eq!(probe.build_wait, wait(Stopped, 300));
    assert_eq!(probe.filter_wait, wait(Stopped, 300));
    withdrawn.filter(2, 700);
    let probe = withdrawn.probe(5_000);
    assert_eq!(probe.filter_wait, wait(Stopped, 300));
    assert_eq!(probe.filters[1].at_first_wait, Some(None));
    assert_eq!(probe.filters[1].latest, Some(FilterOutcome::Exact));

    // The writer may disappear without stopping its split assignment.
    let lost = Observed::new(1_000);
    lost.clock.set(250);
    let observation = lost.observation.clone();
    let clock = lost.clock.clone();
    drop(lost);
    clock.set(9_000);
    let probe = observation.snapshot().swap_remove(0);
    assert_eq!(probe.build_wait, wait(Stopped, 250));
    assert_eq!(probe.filter_wait, wait(Stopped, 250));
}

#[test]
fn what_is_not_known_yet_is_not_reported_as_zero() {
    let clock = Arc::new(Clock::default());
    let observation = Arc::new(ScanObservation::new(clock.clone()));
    observation.declare_filters([FilterChannel {
        channel: 1,
        waitable: false,
        scans: [(PROBE, 10), (PROBE, 11)].into(),
    }]);
    let builds = [(PROBE, [BUILD].into())].into();
    let reporter = SupplyReporter::new(observation.clone(), [PROBE], &builds);
    reporter.required_scope(PROBE, None);
    let unknown = observation.snapshot().pop().unwrap();
    assert_eq!(unknown.build_wait.state, Unknown);
    assert_eq!(unknown.filter_wait.duration, None);
    assert_eq!(unknown.required_scope, Some(None));

    reporter.started(at(0));
    clock.set(50);
    let unopened = observation.snapshot().pop().unwrap();
    assert_eq!(unopened.build_wait, wait(Waiting, 50));
    assert_eq!(unopened.filter_wait.state, Unknown);
    assert_eq!(unopened.filters[0].usage, FilterUse::Unknown);

    reporter.required_scope(PROBE, Some(ScopePresence::Present));
    reporter.opened(PROBE, Duration::from_secs(1), [10].into());
    let opened = observation.snapshot().pop().unwrap();
    assert_eq!(opened.filter_wait, ScanWait::NONE);
    assert_eq!(opened.filters[0].usage, FilterUse::Cycle);
    assert_eq!(opened.filters[1].usage, FilterUse::NotTarget);
}
