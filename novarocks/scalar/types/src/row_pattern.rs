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
    /// Matches this many operands one after another, in their written order.
    Concatenation(u32),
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
            operands = match term {
                RowPatternTerm::Label(_) => operands,
                RowPatternTerm::Concatenation(0) => return None,
                RowPatternTerm::Concatenation(count) => {
                    operands.checked_sub(usize::try_from(*count).ok()?)?
                }
            } + 1;
        }
        (operands == 1).then_some(Self(terms))
    }

    pub fn terms(&self) -> &[RowPatternTerm] {
        &self.0
    }

    /// Every variable occurrence from left to right.
    pub fn labels(&self) -> impl Iterator<Item = RowPatternLabel> + '_ {
        self.0.iter().filter_map(|term| match term {
            RowPatternTerm::Label(label) => Some(*label),
            RowPatternTerm::Concatenation(_) => None,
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
