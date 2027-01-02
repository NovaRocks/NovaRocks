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
//! Grow connected ordinary inputs and attach complete matches as they become ready.

use std::collections::BTreeSet;

use novarocks_scalar_types::CompileCheckpoints;

use super::region::MatchEdge;
use crate::compiler::SqlCompileError;

fn bits(set: u64) -> impl Iterator<Item = usize> {
    std::iter::successors(Some(set), |rest| Some(rest & rest.wrapping_sub(1)))
        .take_while(|rest| *rest != 0)
        .map(|rest| rest.trailing_zeros() as usize)
}

pub(super) struct Split<'a> {
    pub left: u64,
    pub right: u64,
    /// None for an ordinary inner join. A match always owns its right child.
    pub edge: Option<&'a MatchEdge>,
}

pub(super) struct JoinSets<'a> {
    neighbors: &'a [u64],
    matches: &'a [MatchEdge],
    pub ordinary: u64,
}

impl<'a> JoinSets<'a> {
    pub fn new(neighbors: &'a [u64], matches: &'a [MatchEdge]) -> Self {
        let whole = (1u64 << neighbors.len()) - 1;
        let ordinary = matches
            .iter()
            .fold(whole, |set, edge| set & !(1 << edge.right));
        Self {
            neighbors,
            matches,
            ordinary,
        }
    }

    fn adjacent(&self, set: u64) -> u64 {
        bits(set & self.ordinary).fold(0, |all, input| all | self.neighbors[input]) & !set
    }

    fn grow(&self, set: u64) -> u64 {
        let mut next = self.adjacent(set);
        for edge in self.matches {
            if edge.required_left & !set == 0 {
                next |= 1 << edge.right;
            }
        }
        next & !set
    }

    /// A match input by itself can only be used on the right.
    pub fn seeds(&self) -> Vec<u64> {
        bits(self.ordinary).map(|input| 1 << input).collect()
    }

    /// Only extend subsets whose splits were registered in the last round.
    pub fn next_level(
        &self,
        level: &[u64],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<BTreeSet<u64>, SqlCompileError> {
        let mut larger = BTreeSet::new();
        for &set in level {
            for input in bits(self.grow(set)) {
                work.step()?;
                larger.insert(set | 1 << input);
            }
        }
        Ok(larger)
    }

    /// Try each possible last match separately. For inner joins, keep the
    /// lowest ordinary input on the left to visit each unordered split once.
    pub fn splits(
        &self,
        subset: u64,
        ready: impl Fn(u64) -> bool,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Vec<Split<'a>>, SqlCompileError> {
        let mut found = Vec::new();
        for edge in self.matches {
            work.step()?;
            let right = 1 << edge.right;
            let left = subset & !right;
            if subset & right != 0 && edge.required_left & !left == 0 && ready(left) {
                found.push(Split {
                    left,
                    right,
                    edge: Some(edge),
                });
            }
        }

        // The stack grows the left side along edges. Earlier entries cover
        // every combination containing an excluded input.
        let mut stack = vec![((subset & self.ordinary).isolate_lowest_one(), 0)];
        while let Some((left, mut excluded)) = stack.pop() {
            work.step()?;
            let right = subset & !left;
            if right & self.ordinary == 0 {
                continue;
            }
            let extensions = self.grow(left) & subset;
            if extensions & self.ordinary != 0 && ready(left) && ready(right) {
                found.push(Split {
                    left,
                    right,
                    edge: None,
                });
            }
            for input in bits(extensions & !excluded) {
                stack.push((left | 1 << input, excluded));
                excluded |= 1 << input;
            }
        }
        Ok(found)
    }
}
