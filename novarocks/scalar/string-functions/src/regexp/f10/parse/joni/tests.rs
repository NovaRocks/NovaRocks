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
use novarocks_functions::KernelEvaluationControl;
use novarocks_functions::testkit::invocation::Host;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Default)]
struct Control {
    refuse_at: Option<usize>,
    progress: AtomicUsize,
    stopped: AtomicUsize,
}

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, work: u32) -> Result<(), KernelFailure> {
        assert!(work <= MAX_UNOBSERVED_KERNEL_WORK);
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("regexp compilation must not wait");
    }

    fn regexp_progress(&self, phase: RegexpPhase, node: usize) -> Result<(), KernelFailure> {
        assert_eq!(phase, RegexpPhase::Compile);
        assert_eq!(self.progress.swap(node, Ordering::Relaxed), 0);
        if self.refuse_at == Some(node) {
            return Err(KernelFailure::DeadlineExceeded);
        }
        Ok(())
    }

    fn regexp_stopped(&self, phase: RegexpPhase, node: usize) {
        assert_eq!(phase, RegexpPhase::Compile);
        self.stopped.store(node, Ordering::Relaxed);
    }
}

fn with_program(pattern: &str, inspect: impl FnOnce(JoniProgram, &mut EvaluationCheckpoints<'_>)) {
    let host = Host::with_limit(1 << 20);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let program = JoniProgram::compile(pattern, None, host.clone(), &mut work)
        .unwrap()
        .unwrap();
    inspect(program, &mut work);
    work.finish().unwrap();
    host.released();
}

#[test]
fn joni_program_keeps_ordered_alternatives_captures_and_lookbehind_geometry() {
    with_program(
        r"(?<=a|bb)(?<name>.)(?=\k<name>)(?:a{2,4}?|)+",
        |program, _| {
            assert_eq!(program.capture_count, 2);
            assert_eq!(
                program
                    .lookbehind
                    .iter()
                    .map(|branch| branch.characters)
                    .collect::<Vec<_>>(),
                [1, 2]
            );
            assert!(
                program
                    .instructions
                    .iter()
                    .any(|node| matches!(node, I::Capture { group: 1, .. }))
            );
            assert!(
                program
                    .instructions
                    .iter()
                    .any(|node| matches!(node, I::Backref { group: 1, .. }))
            );
            assert!(program.instructions.iter().any(|node| matches!(
                node,
                I::Repeat {
                    min: 2,
                    max: Some(4),
                    greedy: false,
                    ..
                }
            )));
        },
    );
}

#[test]
fn joni_program_tracks_class_backing_and_uses_exact_unicode_sets() {
    use super::super::super::program::joni::JoniClassScratch;
    with_program(r"[\p{L}&&[^aβ]]", |program, work| {
        let I::Class(root) = program.instructions[program.root] else {
            panic!("expected class");
        };
        let allocator = program.instructions.allocator();
        let mut scratch = JoniClassScratch::new(allocator);
        for (ch, expected) in [('a', false), ('β', false), ('漢', true), ('1', false)] {
            assert_eq!(
                program.matches_class(root, ch, &mut scratch, work).unwrap(),
                expected
            );
        }
    });
    with_program("(?i)[ſß]", |program, work| {
        let I::Sequence { left, .. } = program.instructions[program.root] else {
            panic!("expected option scope");
        };
        let I::Alternative { first, second } = program.instructions[left] else {
            panic!("expected class fork");
        };
        assert!(matches!(
            program.instructions[second],
            I::FoldedLiteral { .. }
        ));
        let class = match program.instructions[first] {
            I::Alternative { first, .. } => first,
            I::Class(_) => first,
            other => panic!("unexpected class fork {other:?}"),
        };
        let I::Class(root) = program.instructions[class] else {
            panic!("expected class");
        };
        let mut scratch = JoniClassScratch::new(program.instructions.allocator());
        assert!(
            program
                .matches_class(root, 'S', &mut scratch, work)
                .unwrap()
        );
    });
}

#[test]
fn joni_compile_refusal_remains_the_original_cause_and_refunds_allocations() {
    let host = Host::with_limit(1 << 22);
    let control = Control {
        refuse_at: Some(256),
        ..Control::default()
    };
    let mut work = EvaluationCheckpoints::new(&control);
    let long = "a".repeat(512);
    assert!(matches!(
        JoniProgram::compile(&long, None, host.clone(), &mut work),
        Err(KernelFailure::DeadlineExceeded)
    ));
    assert_eq!(control.progress.load(Ordering::Relaxed), 256);
    assert_eq!(control.stopped.load(Ordering::Relaxed), 256);
    assert!(matches!(
        work.finish(),
        Err(KernelFailure::DeadlineExceeded)
    ));
    host.released();
}

#[test]
fn joni_byte_escapes_only_combine_inside_classes() {
    use super::super::super::program::joni::JoniClassScratch;
    for pattern in [r"\xC3\xA9", r"\303\251"] {
        with_program(pattern, |program, _| {
            let I::Sequence { left, right } = program.instructions[program.root] else {
                panic!("expected two byte instructions");
            };
            assert_eq!(program.instructions[left], I::RawByte(0xc3));
            assert_eq!(program.instructions[right], I::RawByte(0xa9));
        });
    }
    with_program(r"\u00E9", |program, _| {
        assert_eq!(
            program.instructions[program.root],
            I::Literal {
                ch: 'é',
                ignore_case: false
            }
        );
    });
    with_program(r"\xE9", |program, _| {
        assert_eq!(program.instructions[program.root], I::RawByte(0xe9))
    });
    with_program(r"[\xC3\xA9a-b-c]", |program, work| {
        let I::Class(root) = program.instructions[program.root] else {
            panic!("expected character class");
        };
        let mut scratch = JoniClassScratch::new(program.instructions.allocator());
        for (ch, accepted) in [
            ('é', true),
            ('a', true),
            ('b', true),
            ('c', true),
            ('-', false),
        ] {
            assert_eq!(
                program.matches_class(root, ch, &mut scratch, work).unwrap(),
                accepted
            );
        }
    });
}

#[test]
fn joni_compiler_refuses_unadmitted_backing_before_publication() {
    let host = Host::with_limit(1 << 10);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let long = "a".repeat(256);
    assert!(matches!(
        JoniProgram::compile(&long, None, host.clone(), &mut work),
        Err(KernelFailure::ResourceExhausted)
    ));
    host.released();
}

#[test]
fn joni_class_raw_ranges_and_unbraced_properties_follow_484() {
    use super::super::super::program::joni::JoniClassScratch;
    for (pattern, expected) in [
        (r"[a-\x80]", [true, false, false]),
        (r"[a-\xFF]", [true, true, true]),
        (r"[\x80-é]", [false, true, false]),
        (r"[\pL]", [false, false, false]),
    ] {
        with_program(pattern, |program, work| {
            let I::Class(root) = program.instructions[program.root] else {
                panic!("expected character class");
            };
            let mut scratch = JoniClassScratch::new(program.instructions.allocator());
            for (ch, accepted) in ['z', 'é', '漢'].into_iter().zip(expected) {
                assert_eq!(
                    program.matches_class(root, ch, &mut scratch, work).unwrap(),
                    accepted,
                    "{pattern} on {ch}"
                );
            }
        });
    }
}

#[test]
fn joni_compile_frozen_484_pattern_acceptance() {
    let host = Host::with_limit(1 << 22);
    for (accepted, patterns) in [
        (
            true,
            &[
                r"a{,2}",
                r"(?<=a(?<!b))b",
                r"^*",
                r"(?=a)*",
                r"(?<x>a)\k<1>",
                r"(a)(b)\k<-1>",
                r"(?<x>a)\k<x+1>",
                r"(a)\k<1+0>",
                r"\1(a)",
                r"\k<1>(a)",
                r"\pL",
                r"[a-b-c]",
                r"\x{110000}",
                r"(?#ok)a",
                r"a{100000}",
                r"a++?",
                r"a**",
                r"(?x: a )",
                r"(?<=a|bb)c",
                r"(?<=a{2})b",
                r"\Q\E*",
                r"(?<β>x)",
                r"(?<a.b>x)",
                r"\x{",
                r"\u0",
            ][..],
        ),
        (
            false,
            &[
                r"(?<=(?>a))b",
                r"(?<!(a))b",
                r"(a)\k<-2>",
                r"\1",
                r"(?d)a",
                r"(?u)a",
                r"(?<x>a)(?<x>b)",
                r"\p{^N}",
                r"\p{Old_Italic}",
                r"(?<=a+)b",
                r"(?<=a(?=b))b",
                r"(?<=(?i:a))b",
                r"(?<=^*)a",
                r"a{100001}",
                r"a{100001",
                r"a{2,1}",
                r"(?<1>x)",
                r"[a-\d]",
                r"[a--b]",
                r"[[:foo:]]",
                r"\p",
                r"\c",
                r"\k<x>(?<x>a)",
                r"\k<+1>",
                r"\k<>",
                r"(?<x>a)\k<x+999999999999>",
            ][..],
        ),
    ] {
        for &pattern in patterns {
            let control = Control::default();
            let mut work = EvaluationCheckpoints::new(&control);
            let result = JoniProgram::compile(pattern, None, host.clone(), &mut work).unwrap();
            if accepted {
                assert!(result.is_ok(), "{pattern:?}: {:?}", result.as_ref().err());
            } else {
                assert!(
                    matches!(result, Err(PatternRejection::Data(_))),
                    "{pattern:?}"
                );
            }
            drop(result);
            work.finish().unwrap();
            host.released();
        }
    }
}

#[test]
fn joni_char_padding_survives_cursor_rewinds_and_trailing_escapes() {
    let host = Host::with_limit(1 << 22);
    for (pattern, width, expected) in [(r"é\", 3, "é "), (r"é{2", 4, "é{2 "), (r"\x{", 4, "x{ ")]
    {
        let control = Control::default();
        let mut work = EvaluationCheckpoints::new(&control);
        let program = JoniProgram::compile(pattern, Some(width), host.clone(), &mut work)
            .unwrap()
            .unwrap();
        let actual = program
            .instructions
            .iter()
            .filter_map(|node| match node {
                I::Literal { ch, .. } => Some(*ch),
                _ => None,
            })
            .collect::<String>();
        assert_eq!(actual, expected);
        drop(program);
        work.finish().unwrap();
        host.released();
    }
}

#[test]
fn joni_long_pattern_observes_one_compile_boundary() {
    let host = Host::with_limit(1 << 22);
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let pattern = format!("{}a{}", "(?:".repeat(2048), "){2,3}".repeat(2048));
    let program = JoniProgram::compile(&pattern, None, host.clone(), &mut work)
        .unwrap()
        .unwrap();
    assert_eq!(program.instructions.len(), 2049);
    assert_eq!(control.progress.load(Ordering::Relaxed), 256);
    assert_eq!(control.stopped.load(Ordering::Relaxed), 0);
    drop(program);
    work.finish().unwrap();
    host.released();
}

#[test]
fn joni_fold_expansion_keeps_original_scalar_and_token_boundaries() {
    use super::super::super::search::joni::JoniRegexpSearch;
    let host = Host::with_limit(1 << 20);
    for (pattern, source, expected) in [
        ("(?i)sß", "ßs", false),
        ("(?i)ßs", "sß", true),
        ("(?i)abcsß", "abcßs", true),
        ("(?i)ss{1}", "ß", true),
        ("(?i)s{1}s", "ß", false),
        ("(?i)(?:s)s", "ß", false),
        (r"(?i)s\x73", "ß", false),
        (r"(?i)\u0073s", "ß", false),
        (r"(?i)s\Qs\E", "ß", false),
        (r"(?i)\Qss\E", "ß", true),
        (r"(?i)\Qss\E+", "ß", false),
        (r"(?i)\Qss\E{1}", "ß", true),
        (r"(?i)\Qss\E(?#skip)+", "SSS", true),
        (r"(?i)s(?#skip)s", "ß", true),
        (r"(?i)s\ſ", "ß", true),
        (r"(?i)s\x73+", "SSS", true),
        ("(?i)ss[ß]", "ßss", true),
        ("(?i)ss[ß]", "ß", false),
        ("(?i)fﬁ", "ﬃ", false),
        ("(?i)ﬀi", "ﬃ", false),
        ("(?i)ﬃ", "ﬀi", true),
        ("(?i)ffi", "ﬃ", true),
        ("(?i)[a&&A]", "a", false),
        (r"(?i)[\w]", "ſ", true),
        (r"(?i)\w", "ſ", false),
        (r"(?i)\p{Lu}", "a", false),
        (r"(?i)[\p{Lu}]", "a", true),
        ("x(?i)y|a", "a", false),
    ] {
        let control = Control::default();
        let mut work = EvaluationCheckpoints::new(&control);
        {
            let program = JoniProgram::compile(pattern, None, host.clone(), &mut work)
                .unwrap()
                .unwrap();
            let mut search = JoniRegexpSearch::try_new(&program, host.clone(), &mut work).unwrap();
            assert_eq!(
                search.find(source, 0, &mut work).unwrap(),
                expected.then_some(0..source.len()),
                "{pattern:?} on {source:?}"
            );
        }
        work.finish().unwrap();
        host.released();
    }
}
