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
    queue_input::{AdmitQueuedInput, OriginalQueuedInput, SendKey},
    source_ports::{BodyOutcome, TransportLeg},
};
use crate::task_execution::{
    creation::{CreateTaskIntent, PricedTaskCreation},
    error::TaskExecutionError,
};
use novarocks_control_runtime::exit_work::{GatedOutcome, GatedWork};
use novarocks_control_runtime_core::identity::Generation;
use novarocks_execution_types::OperationEnvelope;
use novarocks_workload_control::joint_admission::{RpcAsyncActionAuthority, RpcQueuedInputQuote};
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
    pub(crate) quote: Option<RpcQueuedInputQuote>,
    pub(crate) preflight: Result<usize, TaskExecutionError>,
    pub(crate) authority: RpcAsyncActionAuthority,
    pub(super) creation: Option<CreationAdmission>,
}
pub(crate) struct QueueJob {
    pub(crate) leg: TransportLeg,
    pub(crate) bound: Box<BoundQueue>,
}
pub(crate) fn future_layout() -> std::alloc::Layout {
    fn of<F: std::future::Future<Output = ()>>(_: fn(QueueJob) -> F) -> std::alloc::Layout {
        std::alloc::Layout::new::<F>()
    }
    of(run)
}
/// Actual generic GatedWork allocations plus this queue's one WC wait F.
/// Its inline values are included in the outer factory and tuple layouts.
pub(crate) fn owned_preparation_layouts() -> [std::alloc::Layout; 5] {
    type Prepare<P> = fn(
        SendKey,
        RpcAsyncActionAuthority,
        bool,
        Option<RpcQueuedInputQuote>,
        Result<usize, TaskExecutionError>,
    ) -> P;
    fn of<P, F>(
        _: Prepare<P>,
        body: fn(Option<CreationAdmission>, P::Output) -> F,
    ) -> [std::alloc::Layout; 4]
    where
        P: std::future::Future,
        F: std::future::Future,
    {
        GatedWork::<Option<CreationAdmission>>::backing_layouts::<P, F>(body)
    }
    let gated = of(prepare_input, return_input);
    [
        gated[0],
        gated[1],
        gated[2],
        gated[3],
        super::proposal_wait::ProposalWait::owned_future_layout(),
    ]
}
async fn prepare_input(
    key: SendKey,
    authority: RpcAsyncActionAuthority,
    control: bool,
    quote: Option<RpcQueuedInputQuote>,
    preflight: Result<usize, TaskExecutionError>,
) -> Result<Option<OriginalQueuedInput>, BodyOutcome> {
    preflight.map_err(BodyOutcome::CreationFailed)?;
    assert_eq!(control, quote.is_none());
    let Some(quote) = quote else { return Ok(None) };
    let admitted = match AdmitQueuedInput::new(key, &authority, quote) {
        Ok(pre) => pre.await,
        Err(error) => Err(error),
    };
    admitted.map(Some).map_err(|error| {
        if super::queue_input::is_local_rpc_refusal(&error) {
            BodyOutcome::LocalFailure(error)
        } else {
            BodyOutcome::RawFailure(Box::new(error))
        }
    })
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
        quote,
        preflight,
        authority,
        creation,
    } = *bound;
    let pre = prepare_input(key, authority, control, quote, preflight);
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
        let pin = match input.retain_payload() {
            Ok(pin) => pin,
            Err(error) => return BodyOutcome::RawFailure(Box::new((error, input))),
        };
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
        Some(CreateTaskIntent::new(envelope, identity, parts, Some(pin)))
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
    async fn original_binding_adjustment_refuses_only_the_ordinary_input() {
        let mut wc = super::super::queue_input::tests::Governed::new();
        let key = SendKey {
            operation: novarocks_execution_types::testkit::task_operation_id(),
            generation: SendGeneration::new(AttemptActionId::new(NonZeroU64::MIN)),
        };
        let quote =
            super::super::queued_input_quote(0, super::super::SourceLayouts { original: &[] })
                .unwrap();
        let authority = wc.authority();
        let pending = wc.pending_rebinding();
        let prepared = prepare_input(key, authority, false, Some(quote), Ok(0)).await;
        assert!(matches!(
            return_input(None, prepared).await,
            BodyOutcome::LocalFailure(novarocks_workload_control::WorkError::RpcAdmissionConflict)
        ));
        wc.install_rebinding(pending);
        drop(wc.admit(key, 0));
        assert!(wc.finish());
    }

    #[tokio::test]
    async fn invalid_method_length_is_refused_before_wc_input_admission() {
        let wc = super::super::queue_input::tests::Governed::new();
        let key = SendKey {
            operation: novarocks_execution_types::testkit::task_operation_id(),
            generation: SendGeneration::new(AttemptActionId::new(NonZeroU64::MIN)),
        };
        let quote =
            super::super::queued_input_quote(0, super::super::SourceLayouts { original: &[] })
                .unwrap();
        let bound = CapacityBound::OperationBytes {
            limit: 1024,
            actual: 1025,
        };
        let result = prepare_input(
            key,
            wc.authority(),
            false,
            Some(quote),
            Err(TaskExecutionError::Capacity(bound)),
        )
        .await;
        assert!(
            matches!(result, Err(BodyOutcome::CreationFailed(TaskExecutionError::Capacity(actual))) if actual == bound)
        );
        assert!(
            wc.finish(),
            "a refused request creates no WC proposal or queue grant"
        );
    }
}
