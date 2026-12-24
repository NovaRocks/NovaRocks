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
//! Connected subsets of a join graph and the ways to split them.
//!
//! Inputs are bit positions and `neighbors[i]` are the inputs that share an
//! edge with input `i`.

use std::collections::BTreeSet;

use novarocks_scalar_types::CompileCheckpoints;

use crate::compiler::SqlCompileError;

fn bits(set: u64) -> impl Iterator<Item = usize> {
    std::iter::successors(Some(set), |rest| Some(rest & rest.wrapping_sub(1)))
        .take_while(|rest| *rest != 0)
        .map(|rest| rest.trailing_zeros() as usize)
}

fn adjacent(neighbors: &[u64], set: u64) -> u64 {
    bits(set).fold(0, |all, input| all | neighbors[input]) & !set
}

fn is_connected(neighbors: &[u64], set: u64) -> bool {
    let mut reached = set & set.wrapping_neg();
    loop {
        let next = reached | adjacent(neighbors, reached) & set;
        if next == reached {
            return reached == set;
        }
        reached = next;
    }
}

/// Connected subsets of two or more inputs, smaller ones first. They grow along
/// the edges, so a long chain does not visit its disconnected subsets.
pub(super) fn connected_subsets(
    neighbors: &[u64],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<u64>, SqlCompileError> {
    let mut all = Vec::new();
    let mut level: BTreeSet<u64> = (0..neighbors.len()).map(|input| 1 << input).collect();
    while !level.is_empty() {
        let mut larger = BTreeSet::new();
        for &set in &level {
            for input in bits(adjacent(neighbors, set)) {
                work.step()?;
                larger.insert(set | 1 << input);
            }
        }
        all.extend(&larger);
        level = larger;
    }
    Ok(all)
}

/// Left sides of the splits of a connected subset into two connected parts.
/// The left side always holds the first input, so each split appears once.
pub(super) fn splits(
    neighbors: &[u64],
    subset: u64,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<u64>, SqlCompileError> {
    let mut found = Vec::new();
    // Each entry is a connected set and the inputs that must stay out of it,
    // because an earlier entry already covers the sets that contain them.
    let mut stack = vec![(subset & subset.wrapping_neg(), 0)];
    while let Some((left, mut excluded)) = stack.pop() {
        work.step()?;
        let right = subset & !left;
        if right == 0 {
            continue;
        }
        if is_connected(neighbors, right) {
            found.push(left);
        }
        for input in bits(adjacent(neighbors, left) & subset & !excluded) {
            stack.push((left | 1 << input, excluded));
            excluded |= 1 << input;
        }
    }
    Ok(found)
}
