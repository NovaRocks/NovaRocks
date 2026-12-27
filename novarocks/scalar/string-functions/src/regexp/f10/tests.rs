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

use super::program::Program;
use super::rows::{RegexpValueFailure, SpanSearch};
use super::search::RegexpSearch;
use super::{CompiledPattern, PatternDomain, PatternPrograms, PatternRejection};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::testkit::invocation::Host;
use novarocks_functions::{KernelEvaluationControl, KernelFailure, MAX_UNOBSERVED_KERNEL_WORK};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Default)]
pub(super) struct Control {
    observations: AtomicUsize,
    stop: Option<usize>,
}

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, work: u32) -> Result<(), KernelFailure> {
        assert!(work <= MAX_UNOBSERVED_KERNEL_WORK);
        let count = self.observations.fetch_add(1, Ordering::Relaxed) + 1;
        if self.stop == Some(count) {
            Err(KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("regexp search must not wait");
    }
}

fn with_search(
    pattern: &str,
    f: impl FnOnce(&mut RegexpSearch<'_, '_>, &mut EvaluationCheckpoints<'_>),
) {
    let host = Host::with_limit(1 << 20);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let mut programs = PatternPrograms::try_new(host.clone()).unwrap();
    let CompiledPattern::Linear(program) = programs.get(pattern, &mut work).unwrap().unwrap()
    else {
        panic!("expected F10 program")
    };
    let mut search = RegexpSearch::try_new(program, host.clone(), &mut work).unwrap();
    f(&mut search, &mut work);
    drop(search);
    drop(programs);
    work.finish().unwrap();
    host.released();
}

#[test]
fn regexp_f10_search_uses_original_source_and_match_priority() {
    with_search("^b", |search, work| {
        assert_eq!(search.position("ab", 2, 1, work).unwrap(), -1);
        assert_eq!(search.position("b", 1, 1, work).unwrap(), 1);
    });
    with_search(r"\z", |search, work| {
        assert_eq!(search.position("é中", 2, 1, work).unwrap(), 3);
        assert_eq!(search.position("é中", 3, 1, work).unwrap(), -1);
    });
    with_search("中", |search, work| {
        assert_eq!(search.position("é中a中", 2, 2, work).unwrap(), 4);
        assert_eq!(search.position("é中a中", 5, 1, work).unwrap(), -1);
        assert!(matches!(
            search.position("é中a中", 1, 0, work),
            Err(RegexpValueFailure::Data(_))
        ));
    });
    for (pattern, expected) in [("(a+|a)", "aaa"), ("(a|a+)", "a"), ("(a+?)", "a")] {
        with_search(pattern, |search, work| {
            assert_eq!(search.extract("baaa", 1, work).unwrap(), Some(expected));
        });
    }
    with_search("(?:a?b)*", |search, work| {
        assert_eq!(search.extract("abbX", 0, work).unwrap(), Some("abb"));
    });
}

#[test]
fn regexp_f10_search_preserves_empty_and_optional_captures() {
    with_search("", |search, work| {
        assert_eq!(search.count("é中", work).unwrap(), 3);
        assert_eq!(search.count("", work).unwrap(), 1);
        assert_eq!(search.position("", 1, 1, work).unwrap(), -1);
    });
    with_search("(x)?a", |search, work| {
        let mut captures = Vec::new();
        search
            .extract_all("abxa", 1, work, |capture, _| {
                captures.push(capture);
                Ok(())
            })
            .unwrap();
        assert_eq!(captures, [None, Some("x")]);
        assert_eq!(search.extract("b", 1, work).unwrap(), None);
        assert!(matches!(
            search.extract("b", 2, work),
            Err(RegexpValueFailure::Data(_))
        ));
    });
    for (pattern, expected) in [("(a?)?", Some("")), ("(a?)??", None)] {
        with_search(pattern, |search, work| {
            assert_eq!(search.extract("", 1, work).unwrap(), expected);
        });
    }
    with_search("(a(b)?)+", |search, work| {
        assert_eq!(search.extract("aba", 2, work).unwrap(), Some("b"));
    });
    with_search("((a)b)|a", |search, work| {
        assert_eq!(search.extract("a", 2, work).unwrap(), None);
    });
}

#[test]
fn regexp_f10_replacement_checks_references_only_on_a_match() {
    with_search(".*", |search, work| {
        let mut result = Vec::<u8>::new();
        search
            .replace("abcd", "xx", work, |bytes, _| {
                result.extend(bytes.as_bytes());
                Ok(())
            })
            .unwrap();
        assert_eq!(result, b"xxxx");
    });
    with_search("(?<letter>a)(b)?", |search, work| {
        let mut result = Vec::<u8>::new();
        search
            .replace("ac", r"${letter}  \\\$ $10 $2", work, |bytes, _| {
                result.extend(bytes.as_bytes());
                Ok(())
            })
            .unwrap();
        assert_eq!(result, b"a  \\$ a0 c");
        result.clear();
        search
            .replace("z", "$3", work, |bytes, _| {
                result.extend(bytes.as_bytes());
                Ok(())
            })
            .unwrap();
        assert_eq!(result, b"z");
        let error = search.replace("a", "$3", work, |_, _| Ok(())).unwrap_err();
        assert!(matches!(
            error,
            RegexpValueFailure::Data("unknown group in regexp replacement")
        ));
    });
}

#[test]
fn regexp_f10_controls_observe_inside_a_single_search() {
    let host = Host::with_limit(1 << 20);
    let control = Control::default();
    let mut prepare_work = EvaluationCheckpoints::new(&control);
    let program = Program::compile("a+z", None, host.clone(), &mut prepare_work)
        .unwrap()
        .unwrap();
    let mut search = RegexpSearch::try_new(&program, host.clone(), &mut prepare_work).unwrap();
    prepare_work.finish().unwrap();

    let source = "a".repeat(10_000);
    let stop = Control {
        stop: Some(2),
        ..Control::default()
    };
    let mut work = EvaluationCheckpoints::new(&stop);
    assert!(matches!(
        search.extract(&source, 0, &mut work),
        Err(RegexpValueFailure::Kernel(KernelFailure::Cancelled))
    ));
    assert_eq!(stop.observations.load(Ordering::Relaxed), 2);
    drop(search);
    drop(program);
    host.released();
}

#[test]
fn regexp_f10_search_scratch_refusal_releases_previously_admitted_backing() {
    let host = Host::with_limit(1 << 20);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let program = Program::compile("(a+)z", None, host.clone(), &mut work)
        .unwrap()
        .unwrap();
    host.arm_allocation(3, KernelFailure::DeadlineExceeded);
    assert!(matches!(
        RegexpSearch::try_new(&program, host.clone(), &mut work),
        Err(KernelFailure::DeadlineExceeded)
    ));
    drop(program);
    host.released();
}

#[test]
fn regexp_f10_default_progress_callback_preserves_real_search_results() {
    with_search("a+z", |search, work| {
        let mut source = "a".repeat(MAX_UNOBSERVED_KERNEL_WORK as usize + 1);
        assert_eq!(search.count(&source, work).unwrap(), 0);
        source.push('z');
        assert_eq!(search.count(&source, work).unwrap(), 1);
    });
}

#[test]
fn regexp_split_keeps_unconsumed_bytes_after_zero_width_matches() {
    for (pattern, source, expected) in [
        ("", "😀é", &["", "😀", "é", ""][..]),
        ("", "", &["", ""]),
        ("x", "", &[""]),
        ("a*", "aa", &["", "", ""]),
        ("a?", "ab", &["", "", "b", ""]),
        ("(,)", ",a,,", &["", "a", "", ""]),
        ("a|ab", "ab", &["", "b"]),
        ("^", "xy", &["", "xy"]),
        (r"\z", "xy", &["xy", ""]),
        ("z", "xy", &["xy"]),
    ] {
        with_search(pattern, |search, work| {
            let mut fields = Vec::new();
            search
                .split(source, work, |span, _| {
                    fields.push(&source[span]);
                    Ok(())
                })
                .unwrap();
            assert_eq!(fields, expected, "{pattern:?} on {source:?}");
        });
    }
}

#[test]
fn regexp_char_padding_is_part_of_the_pattern_before_parsing() {
    let host = Host::with_limit(1 << 20);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let mut programs = PatternPrograms::new(host.clone(), Some(2), PatternDomain::F10).unwrap();
    for (pattern, source) in [("😀", "😀 "), ("a", "a "), ("", "  ")] {
        let CompiledPattern::Linear(program) = programs.get(pattern, &mut work).unwrap().unwrap()
        else {
            panic!("expected F10 program")
        };
        let mut search = RegexpSearch::try_new(program, host.clone(), &mut work).unwrap();
        assert_eq!(search.count(source, &mut work).unwrap(), 1);
        assert_eq!(search.count(source.trim_end(), &mut work).unwrap(), 0);
    }
    // A trailing backslash consumes the virtual space. F10 defers this
    // escape, whereas a genuinely dangling backslash is a syntax error.
    let mut varchar = PatternPrograms::try_new(host.clone()).unwrap();
    let padded = programs.get("\\", &mut work).unwrap().err();
    assert!(matches!(padded, Some(PatternRejection::Capability(_))));
    assert_eq!(padded, varchar.get("\\ ", &mut work).unwrap().err());
    assert!(matches!(
        varchar.get("\\", &mut work).unwrap(),
        Err(PatternRejection::Data(_))
    ));
    drop(varchar);
    drop(programs);
    work.finish().unwrap();
    host.released();
}

#[test]
fn regexp_joni_linear_subset_preserves_bounded_work_on_nested_nonempty_loops() {
    let host = Host::with_limit(1 << 20);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let mut programs = PatternPrograms::new(host.clone(), None, PatternDomain::Joni484).unwrap();
    let CompiledPattern::Linear(program) = programs.get("(a+)+b", &mut work).unwrap().unwrap()
    else {
        panic!("nonempty loops must keep ordered state deduplication");
    };
    let mut search = RegexpSearch::try_new(program, host.clone(), &mut work).unwrap();
    let mut observations = Vec::new();
    for len in [512, 1024] {
        let before = control.observations.load(Ordering::Relaxed);
        assert!(
            search
                .find(&"a".repeat(len), 0, &mut work)
                .unwrap()
                .is_none()
        );
        work.flush().unwrap();
        observations.push(control.observations.load(Ordering::Relaxed) - before);
    }
    assert!(observations[0] > 0 && observations[1] <= 2 * observations[0] + 1);
    drop(search);
    drop(programs);
    work.finish().unwrap();
    host.released();
}

#[test]
fn regexp_joni_and_subset_memos_keep_diagnostics_and_programs_separate_in_both_orders() {
    use super::search::joni::JoniRegexpSearch;
    let host = Host::with_limit(1 << 20);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    for first in [0, 1] {
        let mut domains = [
            PatternPrograms::new(host.clone(), None, PatternDomain::F10).unwrap(),
            PatternPrograms::new(host.clone(), None, PatternDomain::Joni484).unwrap(),
        ];
        for i in [first, 1 - first, first, 1 - first] {
            let outcome = domains[i].get("a{2,4}", &mut work).unwrap();
            if i == 0 {
                assert!(matches!(outcome, Err(PatternRejection::Capability(_))));
            } else {
                let CompiledPattern::Joni(program) = outcome.unwrap() else {
                    panic!("expected counted repeat")
                };
                let mut search =
                    JoniRegexpSearch::try_new(program, host.clone(), &mut work).unwrap();
                assert_eq!(search.find("aaab", 0, &mut work).unwrap(), Some(0..3));
                let mut spans = Vec::new();
                search
                    .split("aaab", &mut work, |range, _| {
                        spans.push(range);
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(spans, [0..0, 3..4]);
            }
            assert!(matches!(
                domains[i].get("a{2,1}", &mut work).unwrap(),
                Err(PatternRejection::Data(_))
            ));
        }
    }
    work.finish().unwrap();
    host.released();
}

#[test]
fn regexp_joni_char_escapes_consume_padding_only_with_fixed_width() {
    use super::search::joni::JoniRegexpSearch;
    let host = Host::with_limit(1 << 20);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    for (width, pattern) in [(Some(2), "\\"), (None, "\\ "), (None, "\\")] {
        let mut programs =
            PatternPrograms::new(host.clone(), width, PatternDomain::Joni484).unwrap();
        let outcome = programs.get(pattern, &mut work).unwrap();
        if width.is_none() && pattern.len() == 1 {
            assert!(matches!(outcome, Err(PatternRejection::Data(_))));
        } else {
            let CompiledPattern::Joni(program) = outcome.unwrap() else {
                panic!("expected escaped space")
            };
            let mut search = JoniRegexpSearch::try_new(program, host.clone(), &mut work).unwrap();
            assert_eq!(search.find("😀 x", 0, &mut work).unwrap(), Some(4..5));
        }
    }
    work.finish().unwrap();
    host.released();
}

#[test]
fn regexp_joni_reduces_laziness_and_preserves_class_range_state() {
    let host = Host::with_limit(1 << 20);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    for (pattern, source, expected) in [
        ("(?:a+?)*", "aaa", Some(0..1)),
        ("(?:a+?)+", "aaa", Some(0..1)),
        ("a+?+", "aaa", Some(0..1)),
        (r"[\d-a]", "Z", Some(0..1)),
        (r"[a-b-d]", "cd", Some(1..2)),
        (r"[[a]-b]", "Z-", Some(1..2)),
        (r"\xC3", "é", Some(0..1)),
        (r"\xC3[^x]", "é", Some(0..2)),
        (r"\xC3[\xA9]", "é", Some(0..2)),
        (r"\xC3\p{So}", "é", None),
        (r"\xC3\W", "é", Some(0..2)),
        (r"\xC3\xA9{2}", "éé", None),
        (r"\xC3\xA9+", "éé", Some(0..2)),
        (r"(?i)\xC3\xA9", "É", None),
        (r"(\xC3)\xA9", "é", Some(0..2)),
    ] {
        let CompiledPattern::Joni(program) = PatternDomain::Joni484
            .compile(pattern, None, host.clone(), &mut work)
            .unwrap()
            .unwrap()
        else {
            panic!("expected extended syntax for {pattern}");
        };
        let mut search =
            super::search::joni::JoniRegexpSearch::try_new(&program, host.clone(), &mut work)
                .unwrap();
        assert_eq!(
            search.find(source, 0, &mut work).unwrap(),
            expected,
            "{pattern}"
        );
    }
    work.finish().unwrap();
    host.released();
}
