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

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

macro_rules! id {
    ($name:ident, $raw:ty) => {
        #[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name($raw);

        impl $name {
            pub const fn new(raw: $raw) -> Self {
                Self(raw)
            }

#[allow(dead_code, reason = "Retained for staged backend runtime-filter domain and materialization integration.")]
            pub const fn get(self) -> $raw {
                self.0
            }
        }
    };
}

id!(BackendCoverageWitnessId, u32);

/// Composites name distinct, strictly increasing children that precede
/// their parent in the original node table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackendCoverageNode {
    Witness(BackendCoverageWitnessId),
    AllOf(Box<[u32]>),
    AnyOf(Box<[u32]>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendCoverage {
    arena: Arc<BackendCoverageArena>,
}

#[derive(Debug, Eq, PartialEq)]
struct BackendCoverageArena {
    nodes: Box<[BackendCoverageNode]>,
    root: u32,
    witnesses: Box<[(BackendCoverageWitnessId, usize)]>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendCoverageError {
    InvalidRoot,
    InvalidChildOrder,
    EmptyComposite,
    InvalidWitness,
    DuplicateWitness,
    InvalidReachability,
    ResourceExhausted,
}

impl fmt::Display for BackendCoverageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "invalid Backend runtime-filter coverage: {self:?}"
        )
    }
}

impl std::error::Error for BackendCoverageError {}

impl BackendCoverage {
    /// A single local fixture witness, already minted by its producer.
    pub fn witness(witness: BackendCoverageWitnessId) -> Self {
        Self::try_new(Box::from([BackendCoverageNode::Witness(witness)]), 0)
            .expect("a fixture witness must carry a nonzero identity")
    }

    pub fn try_new(
        nodes: Box<[BackendCoverageNode]>,
        root: u32,
    ) -> Result<Self, BackendCoverageError> {
        let root_index = root as usize;
        if root_index >= nodes.len() {
            return Err(BackendCoverageError::InvalidRoot);
        }
        if root_index != nodes.len() - 1 {
            return Err(BackendCoverageError::InvalidReachability);
        }
        let mut parents = Vec::new();
        parents
            .try_reserve_exact(nodes.len())
            .map_err(|_| BackendCoverageError::ResourceExhausted)?;
        parents.resize(nodes.len(), false);
        let leaf_count = nodes
            .iter()
            .filter(|node| matches!(node, BackendCoverageNode::Witness(_)))
            .count();
        let mut witnesses = Vec::new();
        witnesses
            .try_reserve_exact(leaf_count)
            .map_err(|_| BackendCoverageError::ResourceExhausted)?;
        for (index, node) in nodes.iter().enumerate() {
            let children = match node {
                BackendCoverageNode::Witness(witness) => {
                    if witness.get() == 0 {
                        return Err(BackendCoverageError::InvalidWitness);
                    }
                    witnesses.push((*witness, index));
                    continue;
                }
                BackendCoverageNode::AllOf(children) | BackendCoverageNode::AnyOf(children) => {
                    children
                }
            };
            if children.is_empty() {
                return Err(BackendCoverageError::EmptyComposite);
            }
            let mut previous = None;
            for &child in children {
                if child as usize >= index || previous.is_some_and(|prior| prior >= child) {
                    return Err(BackendCoverageError::InvalidChildOrder);
                }
                previous = Some(child);
                // A second use of a nonempty subtree would reach at least
                // one of its witnesses along two paths from the root.
                if std::mem::replace(&mut parents[child as usize], true) {
                    return Err(BackendCoverageError::DuplicateWitness);
                }
            }
        }
        // Parent indices strictly increase. Each non-root having one parent
        // proves that every node leads to the last node, the sole root.
        if parents[..root_index].iter().any(|parent| !parent) {
            return Err(BackendCoverageError::InvalidReachability);
        }
        witnesses.sort_unstable_by_key(|&(witness, _)| witness);
        if witnesses.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(BackendCoverageError::DuplicateWitness);
        }
        Ok(Self {
            arena: Arc::new(BackendCoverageArena {
                nodes,
                root,
                witnesses: witnesses.into_boxed_slice(),
            }),
        })
    }

    pub fn witnesses(&self) -> BTreeSet<BackendCoverageWitnessId> {
        self.arena
            .witnesses
            .iter()
            .map(|&(witness, _)| witness)
            .collect()
    }

    pub fn single_all_of_witness(&self) -> Option<BackendCoverageWitnessId> {
        let BackendCoverageNode::AllOf(children) = &self.arena.nodes[self.arena.root as usize]
        else {
            return None;
        };
        let &[child] = children.as_ref() else {
            return None;
        };
        match self.arena.nodes[child as usize] {
            BackendCoverageNode::Witness(witness) => Some(witness),
            BackendCoverageNode::AllOf(_) | BackendCoverageNode::AnyOf(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendCoverageProgress {
    Pending,
    Satisfied,
    Impossible,
}

/// Reuse the evaluation buffer for the lifetime of one installed coverage.
/// A terminal witness is recorded once, so replay cannot regress progress.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendCoverageState {
    coverage: BackendCoverage,
    progress: Vec<BackendCoverageProgress>,
}

impl BackendCoverageState {
    pub fn new(coverage: &BackendCoverage) -> Result<Self, BackendCoverageError> {
        let mut progress = Vec::new();
        progress
            .try_reserve_exact(coverage.arena.nodes.len())
            .map_err(|_| BackendCoverageError::ResourceExhausted)?;
        progress.resize(coverage.arena.nodes.len(), BackendCoverageProgress::Pending);
        Ok(Self {
            coverage: coverage.clone(),
            progress,
        })
    }

    pub fn mark_satisfied(&mut self, witness: BackendCoverageWitnessId) -> bool {
        self.advance(witness, BackendCoverageProgress::Satisfied)
    }

    pub fn mark_impossible(&mut self, witness: BackendCoverageWitnessId) -> bool {
        self.advance(witness, BackendCoverageProgress::Impossible)
    }

    pub fn progress(&mut self) -> BackendCoverageProgress {
        use BackendCoverageProgress::{Impossible, Pending, Satisfied};

        for (index, node) in self.coverage.arena.nodes.iter().enumerate() {
            self.progress[index] = match node {
                BackendCoverageNode::Witness(_) => continue,
                BackendCoverageNode::AllOf(children) => {
                    let mut result = Satisfied;
                    for &child in children {
                        match self.progress[child as usize] {
                            Impossible => {
                                result = Impossible;
                                break;
                            }
                            Pending => result = Pending,
                            Satisfied => {}
                        }
                    }
                    result
                }
                BackendCoverageNode::AnyOf(children) => {
                    let mut result = Impossible;
                    for &child in children {
                        match self.progress[child as usize] {
                            Satisfied => {
                                result = Satisfied;
                                break;
                            }
                            Pending => result = Pending,
                            Impossible => {}
                        }
                    }
                    result
                }
            };
        }
        self.progress[self.coverage.arena.root as usize]
    }

    fn advance(
        &mut self,
        witness: BackendCoverageWitnessId,
        next: BackendCoverageProgress,
    ) -> bool {
        let witnesses = &self.coverage.arena.witnesses;
        let Ok(witness_index) = witnesses.binary_search_by_key(&witness, |&(id, _)| id) else {
            return false;
        };
        let progress = &mut self.progress[witnesses[witness_index].1];
        if *progress != BackendCoverageProgress::Pending {
            return false;
        }
        *progress = next;
        true
    }
}
