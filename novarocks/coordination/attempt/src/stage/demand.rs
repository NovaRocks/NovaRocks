// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Current consumer proof for one bounded stage-demand traversal. Every
//! checked consumer is updated by its original Stage count mutation. Unrelated
//! changes neither restart the proof nor append an unbounded change journal.

use crate::{error::TaskExecutionError, graph::TaskGraph};
use novarocks_execution_types::StageRef;
use novarocks_execution_types::{QueryExecutionId, StageId};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[derive(Clone, Copy, Debug)]
struct Consumer {
    stage: StageId,
    ordinal: usize,
}
#[derive(Debug)]
pub(crate) struct FrozenStageDemand {
    consumers: BTreeMap<StageId, Arc<[Consumer]>>,
    stages: BTreeSet<StageId>,
    execution: QueryExecutionId,
}
impl FrozenStageDemand {
    pub(crate) fn new(graph: &TaskGraph) -> Self {
        let ordinals = graph
            .stages()
            .enumerate()
            .map(|(ordinal, stage)| (stage.stage_id(), ordinal))
            .collect::<BTreeMap<_, _>>();
        let mut consumers = BTreeMap::<StageId, BTreeSet<StageId>>::new();
        for edge in graph.edges() {
            consumers
                .entry(edge.producer_stage())
                .or_default()
                .insert(edge.consumer_stage());
        }
        Self {
            stages: ordinals.keys().copied().collect(),
            execution: graph.execution_id(),
            consumers: consumers
                .into_iter()
                .map(|(producer, consumers)| {
                    (
                        producer,
                        consumers
                            .into_iter()
                            .map(|stage| Consumer {
                                stage,
                                ordinal: ordinals[&stage],
                            })
                            .collect::<Vec<_>>()
                            .into(),
                    )
                })
                .collect(),
        }
    }
}
#[derive(Clone, Copy, Debug, Default)]
struct Checked {
    epoch: u128,
    released: bool,
}
#[derive(Debug)]
struct Proof {
    #[cfg(test)]
    producer: StageId,
    consumers: Arc<[Consumer]>,
    position: usize,
    unreleased: usize,
    epoch: u128,
}
#[derive(Debug)]
struct State {
    next_epoch: u128,
    checked: Box<[Checked]>,
    proof: Option<Proof>,
    pending: BTreeSet<StageId>,
}
/// All mutation borrows are private and end before returning a Copy value.
/// No Ref/RefMut escapes to a Task guard, budget port or authorizing operation.
/// This is passive derived state, never a Source, grant, callback, or queue of
/// executable work. At most one coalesced stage entry exists per frozen Stage.
#[derive(Debug)]
pub(crate) struct StageDemandObservations {
    frozen: FrozenStageDemand,
    state: RefCell<State>,
}
impl StageDemandObservations {
    pub(crate) fn new(graph: &TaskGraph) -> Self {
        let frozen = FrozenStageDemand::new(graph);
        let checked = vec![Checked::default(); frozen.stages.len()].into_boxed_slice();
        Self {
            frozen,
            state: RefCell::new(State {
                next_epoch: 0,
                checked,
                proof: None,
                pending: BTreeSet::new(),
            }),
        }
    }
    pub(crate) fn binds_stage(&self, stage: StageRef) -> bool {
        stage.query_execution_id() == self.frozen.execution
            && self.frozen.stages.contains(&stage.stage_id())
    }
    pub(crate) fn begin(&self, producer: StageId) -> Result<(), TaskExecutionError> {
        let consumers = self
            .frozen
            .consumers
            .get(&producer)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        let mut state = self.state.borrow_mut();
        if state.proof.is_some() {
            return Err(TaskExecutionError::Schedule(
                "an active stage consumer proof must be finished before replacement".into(),
            ));
        }
        state.next_epoch = state.next_epoch.checked_add(1).ok_or_else(|| {
            TaskExecutionError::Schedule("stage proof generation exhausted".into())
        })?;
        state.proof = Some(Proof {
            #[cfg(test)]
            producer,
            consumers: Arc::clone(consumers),
            position: 0,
            unreleased: 0,
            epoch: state.next_epoch,
        });
        Ok(())
    }
    pub(crate) fn finish(&self) {
        self.state.borrow_mut().proof = None;
    }
    #[cfg(test)]
    pub(crate) fn producer(&self) -> Option<StageId> {
        self.state
            .borrow()
            .proof
            .as_ref()
            .map(|proof| proof.producer)
    }
    pub(crate) fn next_consumer(&self) -> Option<StageId> {
        let state = self.state.borrow();
        let proof = state.proof.as_ref()?;
        proof
            .consumers
            .get(proof.position)
            .map(|consumer| consumer.stage)
    }
    /// Caller reads this original Stage's current predicate on the same pure
    /// serial owner. Charging happens before borrowing any observation state.
    pub(crate) fn check_next(
        &self,
        stage: StageId,
        released: bool,
    ) -> Result<bool, TaskExecutionError> {
        if self.next_consumer() != Some(stage) {
            return Err(TaskExecutionError::UnknownOperation);
        }
        let mut state = self.state.borrow_mut();
        let State { checked, proof, .. } = &mut *state;
        let proof = proof.as_mut().expect("same original proof");
        let consumer = proof.consumers[proof.position];
        debug_assert_eq!(consumer.stage, stage);
        checked[consumer.ordinal] = Checked {
            epoch: proof.epoch,
            released,
        };
        proof.unreleased += usize::from(!released);
        proof.position += 1;
        Ok(true)
    }
    pub(crate) fn all_consumers_released(&self) -> Option<bool> {
        let state = self.state.borrow();
        let proof = state.proof.as_ref()?;
        (proof.position == proof.consumers.len()).then_some(proof.unreleased == 0)
    }
    /// Only a real current Stage released predicate change arrives here.
    /// Each primary Stage mutation updates at most one already checked row.
    pub(crate) fn stage_changed(&self, stage: StageId, released: bool) {
        let mut state = self.state.borrow_mut();
        if released {
            state.pending.insert(stage);
        } else {
            state.pending.remove(&stage);
        }
        let State { checked, proof, .. } = &mut *state;
        let Some(proof) = proof else {
            return;
        };
        let Ok(position) = proof
            .consumers
            .binary_search_by_key(&stage, |consumer| consumer.stage)
        else {
            return;
        };
        let row = &mut checked[proof.consumers[position].ordinal];
        if row.epoch != proof.epoch || row.released == released {
            return;
        }
        if released {
            proof.unreleased -= 1;
        } else {
            proof.unreleased += 1;
        }
        row.released = released;
    }

    pub(crate) fn consumers_released(
        &self,
        producer: StageId,
        released: impl Fn(StageId) -> bool,
    ) -> Result<bool, TaskExecutionError> {
        self.begin(producer)?;
        while let Some(stage) = self.next_consumer() {
            self.check_next(stage, released(stage))?;
        }
        let result = self
            .all_consumers_released()
            .expect("complete demand proof");
        self.finish();
        Ok(result)
    }
    pub(crate) fn next_parent(&self) -> Option<StageId> {
        self.state.borrow_mut().pending.pop_first()
    }
    #[cfg(test)]
    pub(crate) fn has_pending_parents(&self) -> bool {
        !self.state.borrow().pending.is_empty()
    }
}

#[cfg(test)]
pub(crate) mod tests;
