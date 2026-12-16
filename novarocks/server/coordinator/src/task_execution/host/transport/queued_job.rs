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

//! The original queued-input job has one gate and one paid result leg.
use super::{
    queue_input::{OriginalQueuedInput, SendKey},
    source_ports::{BodyOutcome, TransportLeg},
};
use crate::task_execution::{
    creation::{CreateTaskIntent, PricedTaskCreation},
    error::TaskExecutionError,
};
use novarocks_control_runtime::exit_work::{GatedOutcome, GatedWork};
use novarocks_control_runtime_core::identity::Generation;
use novarocks_execution_types::OperationEnvelope;
use std::sync::{Arc, Mutex};

pub(super) type CreationSeed = Arc<Mutex<Option<PricedTaskCreation>>>;

pub(super) struct CreationAdmission {
    pub(super) envelope: OperationEnvelope,
    pub(super) seed: CreationSeed,
}
/// The same Source prepaid its canonical input/result cells before publishing
/// a passive request. The neutral kernel issues no author from identities.
pub(crate) struct BoundQueue {
    pub(crate) key: SendKey,
    pub(crate) scope_generation: Generation,
    pub(crate) control: bool,
    pub(crate) preflight: Result<usize, TaskExecutionError>,
    pub(super) creation: Option<CreationAdmission>,
}
pub(crate) struct QueueJob {
    pub(crate) leg: TransportLeg,
    pub(crate) bound: Box<BoundQueue>,
}
async fn prepare_input(
    key: SendKey,
    control: bool,
    preflight: Result<usize, TaskExecutionError>,
) -> Result<Option<OriginalQueuedInput>, BodyOutcome> {
    preflight.map_err(BodyOutcome::CreationFailed)?;
    Ok((!control).then_some(OriginalQueuedInput(key)))
}
pub(crate) fn run(job: QueueJob) -> impl std::future::Future<Output = ()> {
    let QueueJob { leg, bound } = job;
    let TransportLeg {
        exit,
        handoff,
        panic,
        result,
    } = leg;
    let BoundQueue {
        key,
        scope_generation,
        control,
        preflight,
        creation,
    } = *bound;
    let pre = prepare_input(key, control, preflight);
    let body = return_input;
    let running = GatedWork::new(exit, creation, handoff, panic).run(scope_generation, pre, body);
    async move {
        let outcome = match running.await {
            Ok(GatedOutcome::Completed(outcome)) => outcome,
            Ok(GatedOutcome::NotStarted(reason)) => BodyOutcome::Unused(reason),
            Err(error) => BodyOutcome::RawFailure(Box::new(error)),
        };
        result.body_finished(outcome);
    }
}

async fn return_input(
    creation: Option<CreationAdmission>,
    prepared: Result<Option<OriginalQueuedInput>, BodyOutcome>,
) -> BodyOutcome {
    let input = match prepared {
        Ok(Some(input)) => input,
        Ok(None) => return BodyOutcome::ControlPrepared,
        Err(outcome) => return outcome,
    };
    let creation = if let Some(CreationAdmission { envelope, seed }) = creation {
        let original = seed
            .lock()
            .unwrap()
            .take()
            .expect("same first creation seed");
        let identity = original.seed.identity();
        let parts = match original.seed.freeze(original.sizing.lengths) {
            Ok(parts) => parts,
            Err(error) => return BodyOutcome::CreationFailed(error),
        };
        Some(CreateTaskIntent::new(envelope, identity, parts))
    } else {
        None
    };
    BodyOutcome::InputAdmitted { creation, input }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task_execution::error::CapacityBound;
    use novarocks_attempt::input::SendGeneration;
    use novarocks_coordination_types::AttemptActionId;
    use std::num::NonZeroU64;

    #[tokio::test]
    async fn invalid_method_length_is_refused_before_freezing_input() {
        let key = SendKey {
            operation: novarocks_execution_types::testkit::task_operation_id(),
            generation: SendGeneration::new(AttemptActionId::new(NonZeroU64::MIN)),
        };
        let bound = CapacityBound::OperationBytes {
            limit: 1024,
            actual: 1025,
        };
        let result = prepare_input(key, false, Err(TaskExecutionError::Capacity(bound))).await;
        assert!(
            matches!(result, Err(BodyOutcome::CreationFailed(TaskExecutionError::Capacity(actual))) if actual == bound)
        );
    }
}
