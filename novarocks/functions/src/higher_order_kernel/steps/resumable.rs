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

//! Selected invocations that return their exact body request to the host.

use std::{cell::RefCell, sync::Arc};

use allocator_api2::vec::Vec as HostVec;
use arrow_array::ArrayRef;

use super::super::{HigherOrderCallInput, HigherOrderEvaluationInstance, validate_output};
use super::{
    HigherOrderStep, LambdaBodyBatch, LambdaBodyBatchOutput, LambdaBodyDemand, empty_output,
    reserve_batch_storage, validate_retained_bound,
};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::higher_order_call::validate_body_output;
use crate::kernel_control::invalid;
use crate::kernel_input::EvaluationCheckpoints;
use crate::{
    AggregateStateAllocator, EvaluatedArgument, KernelEvaluationControl, KernelFailure,
    LambdaBodyContract, LambdaElementRowMap, RowDataError, SelectedValues, Selection,
};

/// Kernel state whose next step borrows the original outer rows and optional
/// body completion. It cannot keep either borrow across steps.
pub trait ResumableHigherOrderCall: Send {
    fn advance<'input>(
        &mut self,
        selection: Selection<'input>,
        completed: Option<LambdaBodyBatchOutput<'input>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<HigherOrderStep<'input>, KernelFailure>;

    fn instance_retained_bytes(&self) -> usize;
}

enum OwnedSelection {
    Dense(usize),
    EmptySparse(usize),
    Sparse {
        batch_rows: usize,
        rows: HostVec<usize, HostAggregateAllocator>,
    },
}

impl OwnedSelection {
    fn try_copy(
        selection: Selection<'_>,
        origin: Option<&HostAggregateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        if selection.is_all() {
            return Ok(Self::Dense(selection.batch_rows()));
        }
        if selection.is_empty() {
            return Ok(Self::EmptySparse(selection.batch_rows()));
        }
        let origin = origin.expect("a nonempty invocation has an allocation identity");
        let mut rows = reserve_batch_storage(selection.len(), origin)?;
        let mut work = EvaluationCheckpoints::new(control);
        for row in selection.iter() {
            work.step()?;
            rows.push(row);
        }
        work.finish()?;
        Ok(Self::Sparse {
            batch_rows: selection.batch_rows(),
            rows,
        })
    }

    fn selection(&self) -> Selection<'_> {
        match self {
            Self::Dense(batch_rows) => Selection::all(*batch_rows),
            Self::EmptySparse(batch_rows) => Selection::reborrow_validated_sparse(*batch_rows, &[]),
            Self::Sparse { batch_rows, rows } => {
                Selection::reborrow_validated_sparse(*batch_rows, rows)
            }
        }
    }
}

enum DemandStatus {
    Unopened,
    Open,
    Failed(KernelFailure),
}

/// The only outstanding request of a selected invocation. Its backing can
/// move to the frame that evaluates the exact lexical body.
#[must_use = "the lambda body request must be completed to continue the invocation"]
pub struct OwnedLambdaBodyRequestObligation {
    batch: LambdaBodyBatch,
    outer: OwnedSelection,
    status: RefCell<DemandStatus>,
    kernel: ResumableKernel,
}

impl OwnedLambdaBodyRequestObligation {
    pub fn batch(&self) -> &LambdaBodyBatch {
        &self.batch
    }

    pub fn row_map(&self) -> LambdaElementRowMap<'_> {
        LambdaElementRowMap::from_validated(self.outer.selection(), &self.batch.parents)
    }

    pub fn demand(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<LambdaBodyDemand<'_>, KernelFailure> {
        let mut status = self.status.borrow_mut();
        match &*status {
            DemandStatus::Unopened => {
                if let Err(cause) = control.checkpoint(0) {
                    *status = DemandStatus::Failed(cause.clone());
                    return Err(cause);
                }
                *status = DemandStatus::Open;
            }
            DemandStatus::Open => {}
            DemandStatus::Failed(cause) => return Err(cause.clone()),
        }
        Ok(LambdaBodyDemand {
            body: &self.kernel.instance.body,
            batch: self.batch(),
            row_map: self.row_map(),
        })
    }

    pub fn complete(
        self,
        body: &Arc<LambdaBodyContract>,
        values: ArrayRef,
        errors: Box<[RowDataError]>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<OwnedLambdaBodyResponse, KernelFailure> {
        match &*self.status.borrow() {
            DemandStatus::Unopened => return Err(invalid("lambda body request was never opened")),
            DemandStatus::Open => {}
            DemandStatus::Failed(cause) => return Err(cause.clone()),
        }
        if !Arc::ptr_eq(body, &self.kernel.instance.body) {
            return Err(invalid(
                "lambda evaluator belongs to a different compiled body",
            ));
        }
        let selection = Selection::all(self.batch.parents.len());
        let mut work = EvaluationCheckpoints::new(control);
        let output = SelectedValues::try_new_observed(
            selection,
            body.result_type().data_type(),
            values,
            errors,
            || work.step(),
        )?;
        work.finish()?;
        validate_body_output(body, selection, &output, control)?;
        control.checkpoint(0)?;
        let (_, values, errors) = output.into_parts();
        Ok(OwnedLambdaBodyResponse {
            request: self,
            values,
            errors,
        })
    }
}

/// A checked body completion. Only the invocation that issued its batch can
/// consume it, and advancing the kernel moves it into the original reduction.
#[must_use = "the body completion must be resumed in its issuing invocation"]
pub struct OwnedLambdaBodyResponse {
    values: ArrayRef,
    errors: Box<[RowDataError]>,
    request: OwnedLambdaBodyRequestObligation,
}

enum ResumableContinuation {
    Start {
        kernel: ResumableKernel,
        outer: OwnedSelection,
    },
    Awaiting {
        batch_origin: HostAggregateAllocator,
        body: Arc<LambdaBodyContract>,
    },
    Body(OwnedLambdaBodyResponse),
    Closed,
}

struct ResumableKernel {
    call: Option<Box<dyn ResumableHigherOrderCall>>,
    origin: Option<HostAggregateAllocator>,
    instance: HigherOrderEvaluationInstance,
}

pub enum ResumableHigherOrderStep {
    Request(OwnedLambdaBodyRequestObligation),
    Complete(OwnedHigherOrderOutput),
}

/// One selected invocation. A failed step consumes the private call and leaves
/// this wrapper closed. Dropping it abandons every part it still owns.
pub struct ResumableHigherOrderInvocation {
    continuation: ResumableContinuation,
}

pub struct OwnedHigherOrderOutput {
    instance: HigherOrderEvaluationInstance,
    values: ArrayRef,
    errors: Box<[RowDataError]>,
}

impl OwnedHigherOrderOutput {
    pub fn into_parts(self) -> (HigherOrderEvaluationInstance, ArrayRef, Box<[RowDataError]>) {
        (self.instance, self.values, self.errors)
    }
}

impl ResumableHigherOrderInvocation {
    pub fn advance(
        &mut self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ResumableHigherOrderStep, KernelFailure> {
        let (mut kernel, outer, response) =
            match std::mem::replace(&mut self.continuation, ResumableContinuation::Closed) {
                ResumableContinuation::Start { kernel, outer } => (kernel, outer, None),
                ResumableContinuation::Body(OwnedLambdaBodyResponse {
                    request:
                        OwnedLambdaBodyRequestObligation {
                            kernel,
                            batch,
                            outer,
                            ..
                        },
                    values,
                    errors,
                }) => (kernel, outer, Some((batch, values, errors))),
                ResumableContinuation::Awaiting { .. } | ResumableContinuation::Closed => {
                    return Err(KernelFailure::InstanceFailed);
                }
            };
        control.checkpoint(0)?;
        let instance = &mut kernel.instance;
        let Some(call) = &mut kernel.call else {
            let output = empty_output(outer.selection(), &instance.contract)?;
            let (_, values, errors) = output.into_parts();
            instance.failed = false;
            return Ok(ResumableHigherOrderStep::Complete(OwnedHigherOrderOutput {
                values,
                errors,
                instance: kernel.instance,
            }));
        };
        let selection = outer.selection();
        let origin = kernel
            .origin
            .as_ref()
            .expect("a live invocation has an allocation identity");
        let completed = response.map(|(batch, values, errors)| LambdaBodyBatchOutput {
            body: Arc::clone(&instance.body),
            batch,
            outer: selection,
            origin: origin.clone(),
            values,
            errors,
        });
        let observed = crate::KernelControlObservation::new(control);
        let step = observed.finish(call.advance(selection, completed, &observed))?;
        instance.validate_metadata()?;
        validate_retained_bound(call.instance_retained_bytes(), instance.retained_bound)?;
        control.checkpoint(0)?;
        match step {
            HigherOrderStep::Request(batch) => {
                batch.validate(&instance.body, selection, control)?;
                self.continuation = ResumableContinuation::Awaiting {
                    batch_origin: batch.parents.allocator().clone(),
                    body: Arc::clone(&instance.body),
                };
                Ok(ResumableHigherOrderStep::Request(
                    OwnedLambdaBodyRequestObligation {
                        batch,
                        outer,
                        status: RefCell::new(DemandStatus::Unopened),
                        kernel,
                    },
                ))
            }
            HigherOrderStep::Complete(output) => {
                validate_output(
                    &instance.contract,
                    &instance.body,
                    selection,
                    &output,
                    Some(origin),
                    control,
                )?;
                let (_, values, errors) = output.values.into_parts();
                kernel.call = None;
                instance.failed = false;
                Ok(ResumableHigherOrderStep::Complete(OwnedHigherOrderOutput {
                    instance: kernel.instance,
                    values,
                    errors,
                }))
            }
        }
    }

    pub fn resume(
        &mut self,
        response: OwnedLambdaBodyResponse,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let ResumableContinuation::Awaiting { batch_origin, body } =
            std::mem::replace(&mut self.continuation, ResumableContinuation::Closed)
        else {
            return Err(KernelFailure::InstanceFailed);
        };
        if !batch_origin.same_allocation(response.request.batch.parents.allocator())
            || !Arc::ptr_eq(&body, &response.request.kernel.instance.body)
        {
            return Err(invalid(
                "lambda completion belongs to a different body batch",
            ));
        }
        control.checkpoint(0)?;
        self.continuation = ResumableContinuation::Body(response);
        Ok(())
    }
}

impl HigherOrderEvaluationInstance {
    pub fn begin_resumable(
        mut self,
        selection: Selection<'_>,
        arguments: &[EvaluatedArgument<'_>],
        allocator: &Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ResumableHigherOrderInvocation, KernelFailure> {
        self.prepare_invocation(selection, arguments, control)?;
        let (call, origin) = if selection.is_empty() {
            (None, None)
        } else {
            let origin = HostAggregateAllocator::try_new(Arc::clone(allocator))?;
            let input = HigherOrderCallInput {
                contract: &self.contract,
                selection,
                arguments,
                #[cfg(test)]
                captures: &[],
            };
            let observed = crate::KernelControlObservation::new(control);
            let call =
                observed.finish(self.instance.begin_resumable(input, allocator, &observed))?;
            self.validate_metadata()?;
            validate_retained_bound(call.instance_retained_bytes(), self.retained_bound)?;
            control.checkpoint(0)?;
            (Some(call), Some(origin))
        };
        let outer = OwnedSelection::try_copy(selection, origin.as_ref(), control)?;
        Ok(ResumableHigherOrderInvocation {
            continuation: ResumableContinuation::Start {
                kernel: ResumableKernel {
                    call,
                    origin,
                    instance: self,
                },
                outer,
            },
        })
    }
}
