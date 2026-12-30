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

//! Carrier-neutral row pattern vocabulary. Labels are ordinals into the
//! pattern's own label table; a read names an input column at the phase that
//! owns it: a planner column, a checked value or a runtime channel.

/// Ordinal of one primary pattern variable in its pattern's label table.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RowPatternLabel(u32);

impl RowPatternLabel {
    pub const fn new(ordinal: u32) -> Self {
        Self(ordinal)
    }
    pub const fn get(self) -> u32 {
        self.0
    }
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

/// One step of a pattern in postfix order. A combining step consumes the
/// operands that the steps before it left.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowPatternTerm {
    Label(RowPatternLabel),
    /// Matches without a row.
    Empty,
    /// Matches without a row, before the first row of the partition.
    PartitionStart,
    /// Matches without a row, after the last row of the partition.
    PartitionEnd,
    /// Matches this many operands one after another, in their written order.
    Concatenation(u32),
    /// Matches one of this many operands. An earlier one is preferred.
    Alternation(u32),
    /// Matches this many operands in any order. Orders are preferred
    /// lexicographically, by the written position of their operands.
    Permutation(u32),
    /// Repeats one operand.
    Quantified(RowPatternQuantifier),
}

impl RowPatternTerm {
    /// The number of operands a combining step takes.
    pub const fn operands(self) -> u32 {
        match self {
            Self::Label(_) | Self::Empty | Self::PartitionStart | Self::PartitionEnd => 0,
            Self::Concatenation(count) | Self::Alternation(count) | Self::Permutation(count) => {
                count
            }
            Self::Quantified(_) => 1,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RowPatternQuantifier {
    pub at_least: u32,
    /// `None` repeats without a limit.
    pub at_most: Option<u32>,
    /// Prefers another repetition over going on.
    pub greedy: bool,
}

/// Where the search continues after a match that has rows.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RowPatternSkip {
    /// After the last row of the match.
    PastLastRow,
    /// After the first row of the match.
    ToNextRow,
    /// At the first row with one of these ascending labels.
    ToFirst(Box<[RowPatternLabel]>),
    /// At the last row with one of these ascending labels.
    ToLast(Box<[RowPatternLabel]>),
}

impl RowPatternSkip {
    /// Labels of the target row. Empty when the target needs none.
    pub fn labels(&self) -> &[RowPatternLabel] {
        match self {
            Self::PastLastRow | Self::ToNextRow => &[],
            Self::ToFirst(labels) | Self::ToLast(labels) => labels,
        }
    }
}

/// A complete pattern. Postfix steps keep every consumer free of recursion
/// over the depth of the written pattern.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowPattern(Box<[RowPatternTerm]>);

impl RowPattern {
    /// `None` unless the steps combine into exactly one pattern.
    pub fn try_new(terms: Box<[RowPatternTerm]>) -> Option<Self> {
        let mut operands = 0_usize;
        for term in &terms {
            match term {
                RowPatternTerm::Concatenation(0)
                | RowPatternTerm::Alternation(0)
                | RowPatternTerm::Permutation(0) => return None,
                RowPatternTerm::Quantified(quantifier)
                    if quantifier
                        .at_most
                        .is_some_and(|most| most == 0 || most < quantifier.at_least) =>
                {
                    return None;
                }
                _ => {}
            }
            operands = operands.checked_sub(usize::try_from(term.operands()).ok()?)? + 1;
        }
        (operands == 1).then_some(Self(terms))
    }

    pub fn terms(&self) -> &[RowPatternTerm] {
        &self.0
    }

    /// The fewest rows that a match can have.
    pub fn least_rows(&self) -> u64 {
        let mut operands = Vec::<u64>::new();
        for term in &self.0 {
            let start = operands.len() - term.operands() as usize;
            let rows = operands.split_off(start).into_iter();
            operands.push(match term {
                RowPatternTerm::Label(_) => 1,
                RowPatternTerm::Empty
                | RowPatternTerm::PartitionStart
                | RowPatternTerm::PartitionEnd => 0,
                RowPatternTerm::Concatenation(_) | RowPatternTerm::Permutation(_) => {
                    rows.fold(0, u64::saturating_add)
                }
                RowPatternTerm::Alternation(_) => rows.min().unwrap_or_default(),
                RowPatternTerm::Quantified(quantifier) => rows
                    .fold(0, u64::saturating_add)
                    .saturating_mul(quantifier.at_least.into()),
            });
        }
        operands.pop().unwrap_or_default()
    }

    /// Every variable occurrence from left to right.
    pub fn labels(&self) -> impl Iterator<Item = RowPatternLabel> + '_ {
        self.0.iter().filter_map(|term| match term {
            RowPatternTerm::Label(label) => Some(*label),
            _ => None,
        })
    }
}

/// Selects one row among the rows matched so far, or none. The row being
/// tested already carries its tentative label.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowPatternNavigation {
    /// Ascending labels whose rows are considered. Empty means every row.
    pub labels: Box<[RowPatternLabel]>,
}

impl RowPatternNavigation {
    /// The last matched row, whatever its label is. While a condition runs it
    /// is the row being tested, so the read does not depend on the match.
    pub fn current() -> Self {
        Self {
            labels: Box::default(),
        }
    }

    pub fn is_current(&self) -> bool {
        self.labels.is_empty()
    }
}

/// One navigated input value and the name that carries it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowPatternRead<Source, Output> {
    pub source: Source,
    pub navigation: RowPatternNavigation,
    pub output: Output,
}
