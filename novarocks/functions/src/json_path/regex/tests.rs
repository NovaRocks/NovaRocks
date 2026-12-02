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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::{JsonRegexCompileError, PreparedJsonRegex};
use crate::json_value::JsonWork;
use crate::{AggregateStateAllocator, KernelFailure, UnaccountedAggregateStateAllocator};
use novarocks_function_contract::json_path::JsonPathRegexFlags;
use novarocks_type_contract::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

#[derive(Default)]
struct Ledger {
    live: AtomicUsize,
    admitted: AtomicUsize,
    refunded: AtomicUsize,
    denied_live: AtomicUsize,
    limit: AtomicUsize,
}

impl Ledger {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit: AtomicUsize::new(limit),
            ..Self::default()
        })
    }

    fn reserve(&self, bytes: usize) -> Result<(), KernelFailure> {
        let start = self.live.load(Relaxed);
        let end = start + bytes;
        if end > self.limit.load(Relaxed) {
            self.denied_live.store(start, Relaxed);
            return Err(KernelFailure::ResourceExhausted);
        }
        self.live.store(end, Relaxed);
        self.admitted.fetch_add(bytes, Relaxed);
        Ok(())
    }

    fn refund(&self, bytes: usize) {
        assert!(self.live.fetch_sub(bytes, Relaxed) >= bytes);
        self.refunded.fetch_add(bytes, Relaxed);
    }

    fn assert_clean(&self) {
        assert_eq!(self.live.load(Relaxed), 0);
        assert_ne!(self.admitted.load(Relaxed), 0);
        assert_eq!(self.admitted.load(Relaxed), self.refunded.load(Relaxed));
    }
}

impl AggregateStateAllocator for Ledger {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        self.reserve(layout.size())?;
        UnaccountedAggregateStateAllocator
            .allocate(layout)
            .inspect_err(|_| {
                self.refund(layout.size());
            })
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        // SAFETY: this retains the exact originally successful block and layout.
        unsafe { UnaccountedAggregateStateAllocator.release(block, layout) }
        self.refund(layout.size());
    }
}

struct Reservation {
    ledger: Arc<Ledger>,
    bytes: usize,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.ledger.refund(self.bytes);
    }
}

struct PrepareControl {
    consumed: AtomicUsize,
    stop_after: usize,
}

impl PrepareControl {
    fn new(stop_after: usize) -> Self {
        Self {
            consumed: AtomicUsize::new(0),
            stop_after,
        }
    }
}

impl PureCompileControl for PrepareControl {
    fn checkpoint(&self, phase: CompilePhase, work: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::FunctionSpecialization);
        let old = self.consumed.fetch_add(work as usize, Relaxed);
        if old + work as usize >= self.stop_after {
            return Err(CompileControlError::Cancelled);
        }
        Ok(())
    }
}

struct RowWork {
    ledger: Arc<Ledger>,
    consumed: usize,
    stop_after: usize,
}

impl RowWork {
    fn new(ledger: Arc<Ledger>, stop_after: usize) -> Self {
        Self {
            ledger,
            consumed: 0,
            stop_after,
        }
    }
}

impl JsonWork for RowWork {
    type Reservation = Reservation;

    fn step(&mut self) -> Result<(), KernelFailure> {
        self.consumed += 1;
        if self.consumed >= self.stop_after {
            return Err(KernelFailure::Cancelled);
        }
        Ok(())
    }

    fn reserve(&mut self, bytes: usize) -> Result<Self::Reservation, KernelFailure> {
        self.ledger.reserve(bytes)?;
        Ok(Reservation {
            ledger: Arc::clone(&self.ledger),
            bytes,
        })
    }

    fn reserve_output(&mut self, _bytes: usize) -> Result<(), KernelFailure> {
        unreachable!("a regular-expression predicate does not construct JSON output")
    }
}

fn compile(
    pattern: &str,
    flags: JsonPathRegexFlags,
    ledger: Arc<Ledger>,
    control: &PrepareControl,
) -> Result<PreparedJsonRegex, JsonRegexCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
    PreparedJsonRegex::compile(pattern, flags, &mut work, ledger)
}

fn flags(flags: &str) -> JsonPathRegexFlags {
    JsonPathRegexFlags {
        case_insensitive: flags.contains('i'),
        multi_line: flags.contains('m'),
        dot_all: flags.contains('s'),
        extended: flags.contains('x'),
    }
}

#[test]
fn json_path_regex_reference_484() {
    let control = PrepareControl::new(usize::MAX);
    let mut differences = Vec::new();
    for &(name, pattern, text, modes, expected) in CASES {
        let ledger = Ledger::new(usize::MAX);
        match compile(pattern, flags(modes), Arc::clone(&ledger), &control) {
            Ok(prepared) => {
                let actual = prepared
                    .is_match(text, &mut RowWork::new(Arc::clone(&ledger), usize::MAX))
                    .unwrap();
                if Some(actual) != expected {
                    differences.push(format!("{name}: got {actual}, expected {expected:?}"));
                }
            }
            Err(JsonRegexCompileError::Invalid(message)) if expected.is_some() => {
                differences.push(format!(
                    "{name}: rejected {message:?}, expected {expected:?}"
                ));
            }
            Err(JsonRegexCompileError::Invalid(_)) => {}
            Err(other) => differences.push(format!("{name}: unexpected {other:?}")),
        }
        ledger.assert_clean();
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

#[test]
fn json_path_regex_unicode_bracket_property_uses_the_complete_property() {
    // XML Schema Unicode category membership applies to the whole property.
    // Trino 484's Joni lexer can retain a previous greedy quantifier's token
    // flag and read only L here. This case uses the approved standards result.
    let control = PrepareControl::new(usize::MAX);
    for (pattern, lower, upper) in [(r"x+|[\P{Lu}]", true, false), (r"x+|[\p{Lu}]", false, true)] {
        let ledger = Ledger::new(usize::MAX);
        let prepared = compile(pattern, flags(""), Arc::clone(&ledger), &control).unwrap();
        for (text, expected) in [("a", lower), ("A", upper)] {
            let mut work = RowWork::new(Arc::clone(&ledger), usize::MAX);
            assert_eq!(
                prepared.is_match(text, &mut work),
                Ok(expected),
                "{pattern} on {text}"
            );
        }
        drop(prepared);
        ledger.assert_clean();
    }
}

#[test]
fn json_path_regex_cancels_and_refunds_in_pure_preparation() {
    let pattern = "abc".repeat(16_384);
    let control = PrepareControl::new(pattern.len() + 2_048);
    let ledger = Ledger::new(usize::MAX);
    let result = compile(&pattern, flags(""), Arc::clone(&ledger), &control);
    assert!(matches!(
        result,
        Err(JsonRegexCompileError::Control(
            CompileControlError::Cancelled
        ))
    ));
    assert!(control.consumed.load(Relaxed) >= pattern.len() + 2_048);
    ledger.assert_clean();
}

#[test]
fn json_path_regex_cancels_in_a_backreference_comparison() {
    let ledger = Ledger::new(usize::MAX);
    let pattern = compile(
        r"^([ab]{16384})\1$",
        flags(""),
        Ledger::new(usize::MAX),
        &PrepareControl::new(usize::MAX),
    )
    .unwrap();
    let text = "ab".repeat(16_384);
    let mut finished = RowWork::new(Arc::clone(&ledger), usize::MAX);
    assert!(pattern.is_match(&text, &mut finished).unwrap());
    ledger.assert_clean();
    // The remainder is shorter than the known backreference comparison.
    let mut interrupted = RowWork::new(Arc::clone(&ledger), finished.consumed - 8_192);
    assert_eq!(
        pattern.is_match(&text, &mut interrupted),
        Err(KernelFailure::Cancelled)
    );
    assert_eq!(interrupted.consumed, interrupted.stop_after);
    ledger.assert_clean();
}

#[test]
fn json_path_regex_original_memory_refusal_refunds_temporary_generations() {
    let mut row = RowWork::new(Ledger::new(1024), usize::MAX);
    let compiled = compile(
        "^(a*)b$",
        flags(""),
        Ledger::new(usize::MAX),
        &PrepareControl::new(usize::MAX),
    )
    .unwrap();
    assert_eq!(
        compiled.is_match(&"a".repeat(4096), &mut row),
        Err(KernelFailure::ResourceExhausted)
    );
    assert!(row.ledger.denied_live.load(Relaxed) > 0);
    row.ledger.assert_clean();

    let ledger = Ledger::new(1024);
    let result = compile(
        &"a".repeat(4096),
        flags(""),
        Arc::clone(&ledger),
        &PrepareControl::new(usize::MAX),
    );
    assert!(matches!(
        result,
        Err(JsonRegexCompileError::Host(
            KernelFailure::ResourceExhausted
        ))
    ));
    assert!(ledger.denied_live.load(Relaxed) > 0);
    ledger.assert_clean();
}

// Named 484 reference outcomes. The SQL analyzer owns flag rejection and
// the predicate owner handles the non-string UNKNOWN branch.
type ReferenceCase = (
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    Option<bool>,
);

const CASES: &[ReferenceCase] = &[
    ("i-case-fold", "foo", "Foobar", "i", Some(true)),
    ("i-case-fold-unicode", "Ä", "ä", "i", Some(true)),
    ("i-full-fold", "STRASSE", "straße", "i", Some(true)),
    ("i-case-fold-kelvin", "k", "K", "i", Some(true)),
    ("m-multiline-lf", "^a$", "x\na\nx", "m", Some(true)),
    ("m-multiline-cr", "^a$", "x\ra\rx", "m", Some(false)),
    ("plain-no-multiline-lf", "^a$", "x\na\nx", "", Some(false)),
    ("plain-final-lf-anchor", "^a$", "a\n", "", Some(true)),
    ("s-dotall-lf", "^a.b$", "a\nb", "s", Some(true)),
    ("dotall-control", "^a.b$", "a\nb", "", Some(false)),
    (
        "x-spacing-comment",
        "a b # ignore c here\n c",
        "abc",
        "x",
        Some(true),
    ),
    ("x-class-space", "[ a]", " ", "x", Some(true)),
    ("x-escaped-space", "\\ ", " ", "x", Some(true)),
    (
        "combined-imxs",
        "^ a b . c $",
        "x\nAb\nc\nx",
        "xsim",
        Some(true),
    ),
    ("empty-flags", "foo", "foo", "", Some(true)),
    ("counted-bounded-good", "^a{2,3}$", "aaa", "", Some(true)),
    ("counted-bounded-bad", "^a{2,3}$", "aaaa", "", Some(false)),
    ("counted-open", "^a{2,}$", "aaaa", "", Some(true)),
    ("counted-limit", "a{100001}", "a", "", None),
    ("counted-reverse", "a{3,2}", "aaa", "", None),
    (
        "counted-malformed-treated-literal",
        "^a{3,z}$",
        "a{3,z}",
        "",
        Some(true),
    ),
    (
        "unicode-supplementary-literal",
        "^🐱$",
        "🐱",
        "",
        Some(true),
    ),
    ("unicode-supplementary-dot", "^.$", "🐱", "", Some(true)),
    (
        "unicode-hex-codepoint",
        "^\\x{1F431}$",
        "🐱",
        "",
        Some(true),
    ),
    ("unicode-lu", "^\\p{Lu}$", "Ω", "", Some(true)),
    ("unicode-letter", "^\\p{L}$", "你", "", Some(true)),
    ("unicode-is-greek", "^\\p{IsGreek}$", "Ω", "", None),
    ("unicode-greek", "^\\p{Greek}$", "Ω", "", Some(true)),
    ("unicode-negated-property", "^\\P{L}$", "6", "", Some(true)),
    ("adoc-ascii-digit", "^\\d$", "٥", "", Some(false)),
    ("adoc-ascii-word", "^\\w$", "ä", "", Some(false)),
    ("adoc-ascii-space", "^\\s$", " ", "", Some(false)),
    ("unicode-word-boundary", "^\\bä\\b$", "ä", "", Some(true)),
    ("nullable-termination", "^(?:a?|b)*$", "ab", "", Some(true)),
    ("nullable-no-progress", "^(?:a?)+$", "", "", Some(true)),
    (
        "nullable-greedy-backtrack",
        "^(?:a?|b)*aa$",
        "aabaa",
        "",
        Some(true),
    ),
    ("nullable-counted", "^(?:a?){3}$", "a", "", Some(true)),
    ("ordinary-backreference", "^(a)\\1$", "aa", "", Some(true)),
    ("different-backreference", "^(a)\\1$", "ab", "", Some(false)),
    ("invalid-backreference", "^a\\1$", "a", "", None),
    (
        "backreference-after-capture-branch",
        "^(a|b)+\\1$",
        "abb",
        "",
        Some(true),
    ),
    ("backreference-case-fold", "^(a)\\1$", "aA", "i", Some(true)),
    (
        "quoted-named-group",
        "^(?'word'a)\\k<word>$",
        "aa",
        "",
        Some(true),
    ),
    (
        "angle-named-group-rejected",
        "^(?<word>a)\\k<word>$",
        "aa",
        "",
        None,
    ),
    (
        "nested-class-intersection-good",
        "^[a-z&&[^aeiou]]$",
        "b",
        "",
        Some(true),
    ),
    (
        "nested-class-intersection-bad",
        "^[a-z&&[^aeiou]]$",
        "a",
        "",
        Some(false),
    ),
    (
        "xquery-class-subtraction-a",
        "^[a-z-[aeiou]]$",
        "a",
        "",
        Some(true),
    ),
    (
        "xquery-class-subtraction-b",
        "^[a-z-[aeiou]]$",
        "b",
        "",
        Some(true),
    ),
    (
        "comment-group-accepted",
        "^(?#comment)a$",
        "a",
        "",
        Some(true),
    ),
    ("invalid-bracket", "[", "a", "", None),
    ("invalid-escape-u", "\\u0061", "a", "", None),
    ("invalid-escape-x", "\\x61", "a", "", None),
    ("invalid-escape-i-actual-joni", "^\\i$", "i", "", Some(true)),
    (
        "invalid-escape-c-actual-joni",
        "^\\c$",
        "a",
        "",
        Some(false),
    ),
    ("escape-a-bell", "^\\a$", "\u{7}", "", Some(true)),
    ("escaped-octal", "^\\0141$", "a", "", Some(false)),
    ("absolute-anchor-A-z", "\\Aa\\z", "a\n", "", Some(false)),
    ("anchor-capital-Z", "\\Aa\\Z", "a\n", "", Some(true)),
    ("inline-i-rejected", "(?i)a", "A", "", None),
    ("inline-scope-i-rejected", "(?i:a)", "A", "", None),
    ("lookahead-rejected", "(?=a)a", "a", "", None),
    ("lookbehind-rejected", "(?<=a)a", "aa", "", None),
    ("possessive-rejected", "a++", "a", "", None),
    ("posix-rejected", "[[:alpha:]]", "a", "", None),
    ("atomic-rejected", "(?>a)", "a", "", None),
    ("conditional-rejected", "(a)?(?(1)a|b)", "a", "", None),
    ("lazy-dotall-accepted", "^A.*?C$", "AxB\nC", "s", Some(true)),
    (
        "backref-ambiguous-abab",
        "^(a|ab)\\1$",
        "abab",
        "",
        Some(true),
    ),
    (
        "backref-priority-distinct-captures",
        "^([ab]+?)[ab]*\\1$",
        "abab",
        "",
        Some(true),
    ),
    (
        "backref-priority-ambiguous-no-match",
        "^([ab]+?)[ab]*\\1$",
        "abbb",
        "",
        Some(false),
    ),
    ("unicode-full-fold-in-class", "^[ß]$", "ss", "i", Some(true)),
    (
        "unicode-full-fold-group-split",
        "^(s)(s)$",
        "ß",
        "i",
        Some(false),
    ),
    (
        "unicode-full-fold-optional-combine",
        "^ss?$",
        "ß",
        "i",
        Some(false),
    ),
    ("counted-limit-100000", "a{100000}", "a", "", Some(false)),
    (
        "ascii-word-with-unicode-boundary",
        "\\ba\\b",
        "äa",
        "",
        Some(false),
    ),
    ("group-boundary-fold", "^s(?:s)$", "ß", "i", Some(false)),
    ("noncapturing-fold", "^(?:ss)$", "ß", "i", Some(true)),
    ("three-letters-first-fold", "^sss$", "ßs", "i", Some(true)),
    ("three-letters-second-fold", "^sss$", "sß", "i", Some(true)),
    ("long-fold-1", "^abssd$", "aBßd", "i", Some(true)),
    ("long-fold-2", "^ässﬂ$", "äßfl", "i", Some(true)),
    ("multi-class-negated", "^[^ß]$", "ss", "i", Some(false)),
    ("multi-class-negated-single", "^[^s]$", "ß", "i", Some(true)),
    ("class-a-b-c", "^[a-b-c]$", "c", "", Some(true)),
    ("class-nested-union", "^[a[b]]$", "b", "", Some(true)),
    ("class-reversed", "^[d-a]$", "c", "", None),
    (
        "class-empty-intersection-left",
        "^[&&a]$",
        "a",
        "",
        Some(false),
    ),
    (
        "class-empty-intersection-right",
        "^[a&&]$",
        "a",
        "",
        Some(false),
    ),
    ("class-range-property-end", "^[a-\\d]$", "a", "", None),
    (
        "class-perl-horizontal",
        "^\\p{PerlHorizontalWhitespace}$",
        " ",
        "",
        Some(true),
    ),
    (
        "class-java-vintage",
        "^\\p{javaJavaIdentifierPart}$",
        "A",
        "",
        Some(true),
    ),
    ("quote-bank", "^\\Qab\\E+$", "abb", "", Some(true)),
    (
        "nullable-store-different-branches",
        "^(?:()|())*\\2$",
        "",
        "",
        Some(true),
    ),
    (
        "nullable-two-captures-before-exit",
        "^(?:()|())*\\1\\2$",
        "",
        "",
        Some(true),
    ),
    (
        "nullable-repeat-lazy-capture",
        "^(?:()|())*?\\2$",
        "",
        "",
        Some(true),
    ),
    (
        "nullable-repeated-self-reference",
        "^(()\\2)*$",
        "",
        "",
        Some(true),
    ),
    (
        "repeat-lower-abbreviation",
        "^a{,2}$",
        "aa",
        "",
        Some(false),
    ),
    (
        "repeat-lower-abbreviation-over",
        "^a{,2}$",
        "aaa",
        "",
        Some(false),
    ),
    ("repeat-double-quantifier", "^(?:a?)?*$", "", "", Some(true)),
    ("repeat-anchor", "^^*$", "", "", Some(true)),
    ("repeat-flag-x-spaced-lazy", "^a* ?$", "a", "x", Some(true)),
    ("repeat-double-star", "^a**$", "aa", "", Some(true)),
    (
        "named-degree-one",
        "^(?'n'a)\\k<n+1>$",
        "aa",
        "",
        Some(false),
    ),
    (
        "named-degree-zero",
        "^(?'n'a)\\k<n+0>$",
        "aa",
        "",
        Some(true),
    ),
    (
        "named-relative-negative-one",
        "^(a)\\k<-1>$",
        "aa",
        "",
        Some(true),
    ),
    (
        "named-relative-positive-one",
        "^(a)\\k<1>$",
        "aa",
        "",
        Some(true),
    ),
    (
        "named-duplicate",
        "^(?'n'a)(?'n'b+)\\k<n>$",
        "abbb",
        "",
        None,
    ),
    ("named-mixed-number", "^(?'n'a)\\1$", "aa", "", Some(true)),
    (
        "named-empty-repetition",
        "^(?'n')+\\k<n>$",
        "",
        "",
        Some(true),
    ),
    ("forward-reference-unset", "^\\1(a)$", "a", "", Some(false)),
    ("hex-braces-too-long", "^\\x{0000000061}$", "a", "", None),
    (
        "hex-braces-unknown-token",
        "^\\x{g}$",
        "x{g}",
        "",
        Some(true),
    ),
    ("hex-braces-empty-token", "^\\x{}$", "x{}", "", Some(true)),
    ("hex-utf8-surrogate", "^\\x{d800}$", "a", "", Some(false)),
    ("hex-outside-unicode", "^\\x{110000}$", "a", "", Some(false)),
    ("ascii-raw-octal", "^\\141$", "a", "", Some(true)),
    (
        "unicode-word-boundary-accent",
        "^\\bé\\b$",
        "é",
        "",
        Some(true),
    ),
    ("line-end-before-only-linefeed", "^$", "\n", "", Some(true)),
    ("line-end-after-form-feed", "^a$", "a\u{c}", "", Some(false)),
    ("absolute-anchor-G-first", "\\Ga", "ab", "", Some(true)),
    ("absolute-anchor-G-later", "\\Gb", "ab", "", Some(false)),
    ("phase-before-comment", "^a # (?i)\n$", "a", "x", None),
    ("class-fold-ASCII-shorthand", "^\\w$", "K", "i", Some(false)),
    (
        "fold-backref-different-byte-length",
        "^(K)\\1$",
        "KK",
        "i",
        Some(true),
    ),
    (
        "fold-backref-insufficient-byte-length",
        "^(K)\\1$",
        "KK",
        "i",
        Some(false),
    ),
    (
        "property-outside-brackets-retains-set",
        r"^\P{Lu}$",
        "ä",
        "i",
        Some(true),
    ),
    (
        "property-bracket-complement-folds-members",
        r"^[\P{Lu}]$",
        "Ω",
        "i",
        Some(true),
    ),
    (
        "complemented-bracket-shorthand-full-fold",
        r"^[\D]$",
        "ss",
        "i",
        Some(true),
    ),
    (
        "signed-wide-hexadecimal-overflow",
        r"^\x{80000000}$",
        "a",
        "",
        None,
    ),
    (
        "unicode-interval-scans-digits-as-reference",
        "^a{٢}$",
        "a{٢}",
        "",
        Some(false),
    ),
    (
        "empty-group-rejects-exact-repeat",
        "^(?:){2}$",
        "",
        "",
        None,
    ),
    (
        "empty-group-variable-repeat",
        "^(?:){2,3}$",
        "",
        "",
        Some(true),
    ),
    (
        "empty-quoted-text-exact-repeat",
        r"^\Q\E{2}$",
        "",
        "",
        Some(true),
    ),
];
