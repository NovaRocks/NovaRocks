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

//! Joni expands a prefix of a case-insensitive string and folds the remainder
//! as a unit. Folding the entire string would also let the first "s" in "sß"
//! absorb half a source "ß". Keep each expanded scalar on its own boundary.

use super::{I, ParseResult, Parser, Width, case_fold, push_observed};
use novarocks_functions::joni_unicode::{Fold, equivalents};

// Analyser.THRESHOLD_CASE_FOLD_ALT_FOR_EXPANSION in io.airlift:joni 2.1.5.3.
const EXPANSION_LIMIT: usize = 8;

#[derive(Clone, Copy)]
pub(super) struct Pending {
    node: usize,
    start: usize,
    fold: Fold,
}

impl Parser<'_, '_, '_> {
    pub(super) fn queue_literal(&mut self, node: usize, ch: char) -> ParseResult<()> {
        let fold = case_fold(ch);
        let start = self.program.folded_literals.len();
        for &value in fold.codes() {
            push_observed(&mut self.program.folded_literals, value, self.work)?;
        }
        push_observed(&mut self.literals, Pending { node, start, fold }, self.work)?;
        Ok(())
    }

    pub(super) fn flush_folded(&mut self) -> ParseResult<()> {
        if self.literals.is_empty() {
            return Ok(());
        }
        let node = self.compile_run()?;
        self.append_sequence(node)
    }

    // A unit quantifier retains the preceding string but ends its lexical
    // run. Thus ss{1} can match ß while s{1}s cannot.
    pub(super) fn finish_unit(&mut self, body: usize) -> ParseResult<usize> {
        if let I::Literal {
            ch,
            ignore_case: true,
        } = self.program.instructions[body]
        {
            self.queue_literal(body, ch)?;
            self.compile_run()
        } else {
            Ok(body)
        }
    }

    fn compile_run(&mut self) -> ParseResult<usize> {
        // A completed one-scalar run remains a lexical unit even when a
        // non-capturing group returns its body directly to the parent.
        if self.literals.len() == 1 {
            let node = self.folded_tail(0)?.expect("one pending scalar");
            self.literals.clear();
            return Ok(node);
        }
        let mut variants = 1;
        let mut boundary = self.literals.len();
        for (index, entry) in self.literals.iter().enumerate() {
            self.work.step()?;
            let mut count = equivalents(entry.fold).count();
            if entry.fold.codes().len() == 1 {
                for (_, joined) in contractions(&self.literals[index..]) {
                    count += equivalents(joined).count();
                }
            } else {
                // Each code of an expansion can independently take any
                // simple case variant, in addition to the original scalar.
                count += entry
                    .fold
                    .codes()
                    .iter()
                    .map(|&code| {
                        let ch = char::from_u32(code).expect("generated case mapping");
                        equivalents(case_fold(ch)).count()
                    })
                    .product::<usize>();
            }
            variants *= count;
            if variants > EXPANSION_LIMIT {
                boundary = index;
                break;
            }
        }

        let mut rest = self.folded_tail(boundary)?;
        for index in (0..boundary).rev() {
            self.work.step()?;
            let entry = self.literals[index];
            let ordinary = if entry.fold.codes().len() == 1 {
                entry.node
            } else {
                self.emit(
                    I::FoldedLiteral {
                        start: entry.start,
                        end: entry.start + entry.fold.codes().len(),
                    },
                    Width::ONE,
                )?
            };
            let mut branch = self.with_suffix(ordinary, rest)?;
            // A contraction consumes two or three pattern characters as
            // one source scalar. Its suffix is always folded as a unit.
            for (consumed, joined) in contractions(&self.literals[index..]) {
                if let Some(ch) = equivalents(joined).next() {
                    let atom = self.emit(
                        I::Literal {
                            ch,
                            ignore_case: true,
                        },
                        Width {
                            fixed: Some(consumed),
                            negative: true,
                        },
                    )?;
                    let suffix = self.folded_tail(index + consumed)?;
                    let alternate = self.with_suffix(atom, suffix)?;
                    branch = self.alternative(branch, alternate)?;
                }
            }
            rest = Some(branch);
        }
        self.literals.clear();
        Ok(rest.expect("nonempty literal run"))
    }

    fn folded_tail(&mut self, index: usize) -> ParseResult<Option<usize>> {
        let Some(entry) = self.literals.get(index) else {
            return Ok(None);
        };
        self.emit(
            I::FoldedLiteral {
                start: entry.start,
                end: self.program.folded_literals.len(),
            },
            Width {
                fixed: Some(self.literals.len() - index),
                negative: true,
            },
        )
        .map(Some)
    }

    fn with_suffix(&mut self, left: usize, suffix: Option<usize>) -> ParseResult<usize> {
        let Some(right) = suffix else {
            return Ok(left);
        };
        let fixed = self.widths[left]
            .fixed
            .zip(self.widths[right].fixed)
            .map(|(a, b)| a + b);
        self.emit(
            I::Sequence { left, right },
            Width {
                fixed,
                negative: true,
            },
        )
    }
}

// JCodings combines up to three adjacent simple mappings. A character
// whose own fold has multiple codes cannot join a preceding character.
fn contractions(entries: &[Pending]) -> impl Iterator<Item = (usize, Fold)> + use<> {
    let mut joined = entries[0].fold;
    let mut candidates = [None; 2];
    if joined.codes().len() == 1 {
        for (slot, entry) in entries.iter().skip(1).take(2).enumerate() {
            if entry.fold.codes().len() != 1 || !joined.extend(entry.fold) {
                break;
            }
            candidates[slot] = Some((slot + 2, joined));
        }
    }
    candidates.into_iter().flatten()
}
