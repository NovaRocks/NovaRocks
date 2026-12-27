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

//! These tests observe the VM's private first span, capture history,
//! alternative restoration count, and storage lifetime across a refusal.

use super::super::{RegexpSearch, next_match_start};
use super::{
    EvaluationCheckpoints, JoniProgram, JoniRegexpSearch, KernelFailure, RegexpPhase, match_backref,
};
use crate::regexp::f10::program::Program;
use novarocks_functions::testkit::invocation::{Control, Host};
use novarocks_functions::{KernelEvaluationControl, MAX_UNOBSERVED_KERNEL_WORK};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn with_search(
    pattern: &str,
    f: impl FnOnce(&mut JoniRegexpSearch<'_>, &mut EvaluationCheckpoints<'_>),
) {
    let host = Host::with_limit(16 << 20);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let program = JoniProgram::compile(pattern, None, host.clone(), &mut work)
        .unwrap()
        .unwrap_or_else(|_| panic!("pinned 484 accepts {pattern:?}"));
    let mut search = JoniRegexpSearch::try_new(&program, host.clone(), &mut work).unwrap();
    f(&mut search, &mut work);
    work.finish().unwrap();
    drop(search);
    drop(program);
    host.released();
}

#[test]
fn regexp_joni_search_and_linear_search_choose_the_same_first_span_on_a_slice() {
    let padded = "!!海éé字??";
    let source = &padded[2..padded.len() - 2];
    for (pattern, expected) in [
        ("(é|é+)", 3..5),
        ("(é+|é)", 3..7),
        ("(é+?)", 3..5),
        ("(é+字|é)", 3..10),
    ] {
        with_search(pattern, |vm, work| {
            let host = Host::with_limit(1 << 20);
            let program = Program::compile(pattern, None, host.clone(), work)
                .unwrap()
                .unwrap();
            let mut linear = RegexpSearch::try_new(&program, host.clone(), work).unwrap();
            let span = linear.find(source, 3, work).unwrap().unwrap().span();
            assert_eq!(span, expected, "{pattern}");
            assert_eq!(
                vm.find(source, 3, work).unwrap(),
                Some(expected),
                "{pattern}"
            );
            drop(linear);
            drop(program);
            host.released();
        });
    }
}

#[test]
fn regexp_joni_search_matches_nullable_capture_history_and_the_first_span() {
    for (pattern, source, expected) in [
        (r"(?:()|())*\2", "", Some(0..0)),
        (r"(?:()|())*\2", "a", Some(0..0)),
        (r"(?<=(a))\1", "aa", Some(1..2)),
        (r"(?<=a|(a))\1", "aa", Some(1..2)),
        (r"(?=(a|ab))\1c", "abc", None),
        (r"(?<!a|bc)x", "axbcxzx", Some(6..7)),
        (r"(?>a|ab)c", "abc", None),
        (r"(?:a|ab)c", "abc", Some(0..3)),
        (r"a++a", "aaa", None),
        (r"a{2,4}?a", "aaaaa", Some(0..3)),
        (r"(?i)(a)\1", "Aa", Some(0..2)),
        (r"(?i)(k)\1", "kK", Some(0..4)),
        (r"(?i)(k)\1", "Kk", None),
        (r"(?i)(ß)\1", "ßSS", None),
        (r"(?i)(ß)\1", "SSss", Some(0..4)),
        (r"(?i)(?<=ss)b", "ßb", None),
        (r"(?i)(?<=ß)b", "ssb", None),
        (r"(?i)(?<=ß)b", "ßb", Some(2..3)),
        (r"(?i)[ß]", "zSSz", Some(1..3)),
        (r"(?m)^", "a\n", Some(0..0)),
        (r"^*", "a", Some(0..0)),
        (r"(?=a)*", "a", Some(0..0)),
        (r"(a\1)", "aa", None),
    ] {
        with_search(pattern, |search, work| {
            assert_eq!(
                search.find(source, 0, work).unwrap(),
                expected,
                "{pattern:?} on {source:?}"
            );
        });
    }
}

#[test]
fn regexp_joni_search_keeps_nonzero_origins_slice_boundaries_and_terminal_anchors() {
    with_search(r"\G.", |search, work| {
        assert_eq!(search.find("海📘字", 3, work).unwrap(), Some(3..7));
        assert_eq!(search.find("海📘字", 7, work).unwrap(), Some(7..10));
    });
    with_search(r"^|$", |search, work| {
        assert_eq!(search.find("abc\n", 1, work).unwrap(), Some(3..3));
        assert_eq!(search.find("abc\n", 4, work).unwrap(), Some(4..4));
        assert_eq!(search.find(&"!!海??"[2..5], 0, work).unwrap(), Some(0..0));
    });
    with_search(r"\Gx|(?<=海)字", |search, work| {
        assert_eq!(search.find("海字x", 0, work).unwrap(), Some(3..6));
        assert_eq!(search.find("海字x", 6, work).unwrap(), Some(6..7));
    });
}

#[test]
fn regexp_joni_search_returns_the_first_host_refusal_when_choices_grow() {
    let host = Host::with_limit(1 << 22);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let program = JoniProgram::compile(r"(a|aa)+(?!a)\1", None, host.clone(), &mut work)
        .unwrap()
        .unwrap();
    let mut search = JoniRegexpSearch::try_new(&program, host.clone(), &mut work).unwrap();
    host.arm_allocation(4, KernelFailure::DeadlineExceeded);
    let source = "a".repeat(512);
    assert!(matches!(
        search.find(&source, 0, &mut work),
        Err(KernelFailure::DeadlineExceeded)
    ));
    drop(search);
    drop(program);
    host.released();
}

#[test]
fn regexp_joni_search_restarts_at_original_boundaries_after_empty_matches() {
    with_search(r"(?:a?|b)*", |search, work| {
        let mut start = Some(0);
        for expected in [0..1, 1..1, 2..2] {
            let span = search.find("ab", start.unwrap(), work).unwrap().unwrap();
            assert_eq!(span, expected);
            start = next_match_start(span, "ab");
        }
        assert_eq!(start, None);
    });
    // Each find starts with fresh capture slots even when a previous match
    // left alternatives and a nonempty capture in this same VM.
    with_search(r"(a)b|\1", |search, work| {
        assert_eq!(search.find("aba", 0, work).unwrap(), Some(0..2));
        assert_eq!(search.find("aba", 2, work).unwrap(), None);
    });
}

#[test]
fn regexp_joni_search_observes_work_inside_long_backrefs() {
    // Bypass the source group so only the reference can reach a checkpoint.
    let source = "海".repeat(1200);
    for ignore_case in [false, true] {
        let control = Control {
            refusal: Some((0, KernelFailure::DeadlineExceeded)),
            ..Control::default()
        };
        let mut work = EvaluationCheckpoints::new(&control);
        let half = source.len() / 2;
        assert!(matches!(
            match_backref(&source, half, 0..half, ignore_case, &mut work),
            Err(KernelFailure::DeadlineExceeded)
        ));
        assert!(matches!(
            work.finish(),
            Err(KernelFailure::DeadlineExceeded)
        ));
        assert_eq!(*control.trace.lock().unwrap(), [MAX_UNOBSERVED_KERNEL_WORK]);
    }
}

#[derive(Default)]
struct BacktrackObserver {
    refuse: bool,
    progress: AtomicUsize,
    stopped: AtomicUsize,
}

impl KernelEvaluationControl for BacktrackObserver {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
        if self.refuse {
            assert_eq!(
                self.progress.load(Ordering::Relaxed),
                0,
                "work after refusal"
            );
        }
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("search cannot wait")
    }

    fn regexp_progress(&self, phase: RegexpPhase, restored: usize) -> Result<(), KernelFailure> {
        assert_eq!(phase, RegexpPhase::Backtrack);
        assert_eq!(restored, 256);
        self.progress.fetch_add(1, Ordering::Relaxed);
        if self.refuse {
            return Err(KernelFailure::DeadlineExceeded);
        }
        Ok(())
    }

    fn regexp_stopped(&self, phase: RegexpPhase, restored: usize) {
        assert_eq!(phase, RegexpPhase::Backtrack);
        assert_eq!(self.stopped.swap(restored, Ordering::Relaxed), 0);
    }
}

#[test]
fn regexp_joni_search_reports_only_restored_choices_once_per_find() {
    // Each 'a' restores the second alternative. The byte count always
    // exceeds the observation point, even with only 255 restorations.
    with_search(r"(?:x|a){512}", |search, _| {
        let control = BacktrackObserver::default();
        let mut work = EvaluationCheckpoints::new(&control);
        for (count, reports) in [(255, 0), (256, 1), (512, 2), (255, 2)] {
            let source = "x".repeat(512 - count) + &"a".repeat(count);
            assert_eq!(search.find(&source, 0, &mut work).unwrap(), Some(0..512));
            assert_eq!(control.progress.load(Ordering::Relaxed), reports);
        }
        work.finish().unwrap();
    });
    // Committing a choice discards it without resuming it.
    with_search(r"(?>(?:a|b){512})", |search, _| {
        let control = BacktrackObserver::default();
        let mut work = EvaluationCheckpoints::new(&control);
        assert_eq!(
            search.find(&"a".repeat(512), 0, &mut work).unwrap(),
            Some(0..512)
        );
        assert_eq!(control.progress.load(Ordering::Relaxed), 0);
        work.finish().unwrap();
    });
}

#[test]
fn regexp_joni_search_releases_choices_and_captures_after_backtrack_stop() {
    with_search(r"^(a|aa)+(?=b)", |search, _| {
        let control = BacktrackObserver {
            refuse: true,
            ..BacktrackObserver::default()
        };
        let mut work = EvaluationCheckpoints::new(&control);
        // Less than one checkpoint interval of input, many more alternatives.
        assert!(matches!(
            search.find("aaaaaaaaaaaaaaaa", 0, &mut work),
            Err(KernelFailure::DeadlineExceeded)
        ));
        assert_eq!(control.progress.load(Ordering::Relaxed), 1);
        assert_eq!(control.stopped.load(Ordering::Relaxed), 256);
        assert!(matches!(
            work.finish(),
            Err(KernelFailure::DeadlineExceeded)
        ));
    });
}

#[test]
fn regexp_joni_search_keeps_nonempty_capture_history_under_the_host_limit() {
    with_search(r"(?:(?=(a)))*\1", |search, work| {
        assert_eq!(search.find("a", 0, work).unwrap(), Some(0..1));
    });
    // Adding an outer empty group enables Joni's capture-sensitive check.
    // The assertion writes a nonempty span on every empty iteration.
    let host = Host::with_limit(1 << 16);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let program = JoniProgram::compile(r"(?:(?=(a))())*\1", None, host.clone(), &mut work)
        .unwrap()
        .unwrap();
    let mut search = JoniRegexpSearch::try_new(&program, host.clone(), &mut work).unwrap();
    assert!(matches!(
        search.find("a", 0, &mut work),
        Err(KernelFailure::ResourceExhausted)
    ));
    drop(search);
    drop(program);
    host.released();
}
