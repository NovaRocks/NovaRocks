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

#[cfg(test)]
use crate::exec::chunk::Chunk;
use crate::exec::pipeline::operator::OperatorLifecycle;
#[cfg(test)]
use crate::exec::pipeline::schedule::observer::Observable;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::{AcceptedInput, InputPreparationFailure, RawInput},
    operator::{ConstructionFailure, InputConstructionFactory, InputEncodingPolicy, Operator},
    operator_factory::OperatorFactory,
    shape::{
        HydrateInput, InputPreparation, PreparationStep, ReceiverPreparation, ReceiverSlot,
        StepOperator,
    },
    step::{AdmissionNext, InputResult, NextStep, StepResult, WaitFact, WaitReason},
};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use crate::runtime::{
    mem_tracker::MemTracker,
    task::io::{
        ResultInputMetadata, ResultWriteAdmission, ResultWriteCredit, ResultWriteFailure,
        TaskResultSession,
    },
};
use arrow::datatypes::DataType;
use novarocks_local_program::SlotId;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};

#[derive(Debug)]
struct ResultBufferSinkShared {
    remaining_drivers: AtomicI32,
}
impl ResultBufferSinkShared {
    fn new() -> Self {
        Self {
            remaining_drivers: AtomicI32::new(-1),
        }
    }
    fn init_driver_count(&self, dop: i32) -> bool {
        if dop <= 0 {
            return false;
        }
        match self
            .remaining_drivers
            .compare_exchange(-1, dop, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => true,
            Err(actual) => actual == dop,
        }
    }
}

pub struct ResultBufferSinkFactory {
    name: String,
    session: Arc<dyn TaskResultSession>,
    shared: Arc<ResultBufferSinkShared>,
}
impl ResultBufferSinkFactory {
    pub fn new(session: Arc<dyn TaskResultSession>, plan_node_id: Option<i32>) -> Self {
        let plan_node_id = plan_node_id.filter(|id| *id >= 0).unwrap_or(-1);
        Self {
            name: format!("RESULT_BUFFER_SINK (plan_node_id={plan_node_id})"),
            session,
            shared: Arc::new(ResultBufferSinkShared::new()),
        }
    }
}
impl OperatorFactory for ResultBufferSinkFactory {
    fn name(&self) -> &str {
        &self.name
    }
    fn create(&self, dop: i32, _: i32) -> Box<dyn Operator> {
        Box::new(ResultBufferSinkOperator {
            name: self.name.clone(),
            session: self.session.clone(),
            shared: self.shared.clone(),
            receiver: ReceiverSlot::new(ResultPreparation::default()),
            next: NextStep::NeedInput,
            finishing: false,
            contributed: false,
            construction_factory: None,
            prepared: false,
            valid_dop: self.shared.init_driver_count(dop),
            failure: None,
        })
    }
    fn is_sink(&self) -> bool {
        true
    }
}

struct ResultEncoding;
impl InputEncodingPolicy for ResultEncoding {
    fn retains_encoded_column(&self, _: SlotId, data_type: &DataType) -> bool {
        matches!(data_type, DataType::Dictionary(key, value)
            if key.as_ref() == &DataType::Int32 && matches!(value.as_ref(), DataType::Utf8 | DataType::LargeUtf8))
    }
}
#[derive(Default)]
struct ResultPreparation {
    reserved: Option<ResultWriteCredit>,
    blocked: Option<(usize, WaitFact)>,
    hydrate: HydrateInput,
}
impl InputPreparation<ResultEncoding> for ResultPreparation {
    fn admission(
        &mut self,
        _: &mut DriverStep<'_>,
        input: &RawInput,
        _: &ResultEncoding,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        HydrateInput::validate_uncovered(input)?;
        Ok(None)
    }
    fn accept(&mut self, input: RawInput) -> AcceptedInput {
        self.hydrate.accept_raw(input)
    }
    fn prepare(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: AcceptedInput,
        encoding: &ResultEncoding,
    ) -> Result<PreparationStep, InputPreparationFailure> {
        self.hydrate.prepare_accepted(ctx, input, encoding)
    }
    fn set_mem_tracker(&mut self, tracker: Arc<MemTracker>) {
        self.hydrate.install_tracker(tracker);
    }
    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.hydrate.install_factory(factory);
    }
}
impl ResultPreparation {
    fn reserve(
        &mut self,
        input: ResultInputMetadata,
        session: &dyn TaskResultSession,
    ) -> ExecutionResult<Option<WaitFact>> {
        if input.rows() == 0 {
            return Ok(None);
        }
        let bytes = session.reservation_bytes(input)?;
        if let Some((previous, wait)) = &self.blocked {
            let current = session
                .writable_observable()
                .ok_or_else(|| fault(ResultReceiverFailure::NoReadiness))?;
            if !Arc::ptr_eq(&current, &wait.observable) {
                return Err(fault(ResultReceiverFailure::ChangedReadiness));
            }
            if *previous == bytes && !wait.is_ready() {
                return Ok(Some(wait.clone()));
            }
        }
        let observable = session.writable_observable();
        let generation = observable.as_ref().map(|event| event.generation());
        match session.try_acquire(bytes)? {
            ResultWriteAdmission::Granted(credit) => {
                if credit.bytes() != bytes {
                    return Err(fault(ResultReceiverFailure::WrongCredit {
                        expected: bytes,
                        actual: credit.bytes(),
                    }));
                }
                self.blocked = None;
                self.reserved = Some(credit);
                Ok(None)
            }
            ResultWriteAdmission::Blocked => {
                let observable =
                    observable.ok_or_else(|| fault(ResultReceiverFailure::NoReadiness))?;
                let current = session
                    .writable_observable()
                    .ok_or_else(|| fault(ResultReceiverFailure::NoReadiness))?;
                if !Arc::ptr_eq(&current, &observable) {
                    return Err(fault(ResultReceiverFailure::ChangedReadiness));
                }
                let wait = WaitFact {
                    reason: WaitReason::Output,
                    observable,
                    observed_generation: generation.expect("observed before acquisition"),
                    deadline: None,
                };
                self.blocked = Some((bytes, wait.clone()));
                Ok(Some(wait))
            }
        }
    }
}
struct ResultBufferSinkOperator {
    // Accepted storage exits before its reserved credit and private bindings.
    receiver: ReceiverSlot<ResultPreparation>,
    name: String,
    session: Arc<dyn TaskResultSession>,
    shared: Arc<ResultBufferSinkShared>,
    construction_factory: Option<Arc<dyn InputConstructionFactory>>,
    next: NextStep,
    failure: Option<ExecutionFailure>,
    prepared: bool,
    valid_dop: bool,
    finishing: bool,
    contributed: bool,
}
#[derive(Debug)]
enum ResultReceiverFailure {
    Closed,
    MissingCredit,
    WrongCredit { expected: usize, actual: usize },
    NoReadiness,
    ChangedReadiness,
    DriverUnderflow,
    InvalidDop,
}
impl std::fmt::Display for ResultReceiverFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("result input reached a closed receiver"),
            Self::MissingCredit => f.write_str("result input has no reserved byte credit"),
            Self::WrongCredit { expected, actual } => write!(
                f,
                "result input requires {expected} bytes but owns {actual} bytes of credit"
            ),
            Self::NoReadiness => f.write_str("blocked result credit has no readiness observable"),
            Self::ChangedReadiness => {
                f.write_str("result credit changed its installed readiness observable")
            }
            Self::DriverUnderflow => f.write_str("result driver finish count underflow"),
            Self::InvalidDop => f.write_str("result factory and prepared driver DOP disagree"),
        }
    }
}
impl std::error::Error for ResultReceiverFailure {}
impl novarocks_failure_types::FailureProjection for ResultReceiverFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        let code = match self {
            Self::Closed => 80,
            Self::MissingCredit => 81,
            Self::WrongCredit { .. } => 82,
            Self::NoReadiness => 83,
            Self::ChangedReadiness => 84,
            Self::DriverUnderflow => 85,
            Self::InvalidDop => 86,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::RESULT, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
fn fault(reason: ResultReceiverFailure) -> ExecutionFailure {
    ExecutionFailure::from_domain(reason)
}
impl ResultBufferSinkOperator {
    fn prepared_factory(&self) -> ExecutionResult<&dyn InputConstructionFactory> {
        if !self.prepared {
            return Err(ConstructionFailure::MissingOwner.into());
        }
        self.construction_factory
            .as_deref()
            .ok_or_else(|| ConstructionFailure::MissingOwner.into())
    }
    fn fail(&mut self, ctx: &DriverStep<'_>, error: ExecutionFailure) -> ExecutionFailure {
        ctx.report_failure(error.clone());
        self.failure.get_or_insert(error).clone()
    }
    fn discard(&mut self) {
        self.receiver.discard();
        let preparation = self.receiver.preparation_mut();
        drop(preparation.reserved.take());
        preparation.blocked = None;
    }
    fn advance(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        match self.receiver.prepare(ctx, &ResultEncoding)? {
            ReceiverPreparation::Pending(next) => return Ok(StepResult::new(None, next, 0)),
            ReceiverPreparation::Ready(prepared) => {
                let rows = prepared.chunk().len() as u64;
                if rows > 0 {
                    let bytes = self
                        .session
                        .reservation_bytes(prepared.chunk().into())
                        .map_err(|error| {
                            let failure: ExecutionFailure = error.into();
                            ctx.report_failure(failure.clone());
                            failure
                        })?;
                    let credit =
                        self.receiver
                            .preparation_mut()
                            .reserved
                            .take()
                            .ok_or_else(|| {
                                let failure = fault(ResultReceiverFailure::MissingCredit);
                                ctx.report_failure(failure.clone());
                                failure
                            })?;
                    if credit.bytes() != bytes {
                        let error = fault(ResultReceiverFailure::WrongCredit {
                            expected: bytes,
                            actual: credit.bytes(),
                        });
                        ctx.report_failure(error.clone());
                        drop(prepared);
                        drop(credit);
                        return Err(error);
                    }
                    let control = ctx.kernel_control();
                    self.session
                        .write_with_credit(
                            prepared.into_uncovered_chunk()?,
                            credit,
                            self.prepared_factory()?,
                            &control,
                        )
                        .map_err(ResultWriteFailure::into_execution)?;
                }
                let next = if self.finishing {
                    NextStep::Runnable
                } else {
                    NextStep::NeedInput
                };
                return Ok(StepResult::new(None, next, rows));
            }
            ReceiverPreparation::Empty => {}
        }
        if self.finishing {
            if !self.contributed {
                let previous = self
                    .shared
                    .remaining_drivers
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |previous| {
                        previous.checked_sub(1).filter(|next| *next >= 0)
                    })
                    .map_err(|_| fault(ResultReceiverFailure::DriverUnderflow))?;
                self.contributed = true;
                if previous == 1 {
                    self.session.finish()?;
                }
            }
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        }
        Ok(StepResult::new(None, NextStep::NeedInput, 0))
    }
}
impl OperatorLifecycle for ResultBufferSinkOperator {
    fn name(&self) -> &str {
        &self.name
    }
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_mem_tracker(&mut self, tracker: Arc<MemTracker>) {
        self.receiver
            .preparation_mut()
            .hydrate
            .install_tracker(tracker);
    }
    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.receiver
            .preparation_mut()
            .hydrate
            .install_factory(factory.clone());
        self.construction_factory = Some(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if let Some(failure) = &self.failure {
            return Err(failure.clone());
        }
        let result = if !self.valid_dop {
            Err(fault(ResultReceiverFailure::InvalidDop))
        } else {
            self.construction_factory
                .as_ref()
                .map(|_| ())
                .ok_or_else(|| ConstructionFailure::MissingOwner.into())
        };
        if let Err(failure) = &result {
            self.failure = Some(failure.clone());
        } else {
            self.prepared = true;
        }
        result
    }

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.discard();
        self.next = NextStep::Finished;
        Ok(())
    }
    fn close(&mut self) -> ExecutionResult<()> {
        self.begin_exit()
    }
    fn cancel(&mut self) {
        self.discard();
        self.next = NextStep::Finished;
    }
}
impl StepOperator for ResultBufferSinkOperator {
    fn initial_step(&self) -> NextStep {
        self.next.clone()
    }
    fn try_push(&mut self, ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        if let Some(failure) = self.failure.clone().or_else(|| ctx.checkpoint().err()) {
            return InputResult::Rejected { input, failure };
        }
        if let Err(error) = self.prepared_factory() {
            let failure = self.fail(ctx, error);
            return InputResult::Rejected { input, failure };
        }
        if self.finishing || matches!(self.next, NextStep::Finished) {
            let failure = self.fail(ctx, fault(ResultReceiverFailure::Closed));
            return InputResult::Rejected { input, failure };
        }
        if self.receiver.is_occupied() {
            return InputResult::Deferred {
                input,
                next: AdmissionNext::ResumeExisting,
            };
        }
        if let Err(error) = HydrateInput::validate_uncovered(&input) {
            let failure = self.fail(ctx, error);
            return InputResult::Rejected { input, failure };
        }
        match self
            .receiver
            .preparation_mut()
            .reserve(input.result_metadata(), self.session.as_ref())
        {
            Err(error) => {
                let failure = self.fail(ctx, error);
                InputResult::Rejected { input, failure }
            }
            Ok(Some(wait)) => InputResult::Deferred {
                input,
                next: AdmissionNext::Wait(wait),
            },
            Ok(None) => {
                let result = self.receiver.try_accept(ctx, input, &ResultEncoding);
                if matches!(&result, InputResult::Accepted(_)) {
                    self.next = NextStep::Runnable;
                }
                result
            }
        }
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let Some(failure) = &self.failure {
            return Err(failure.clone());
        }
        ctx.checkpoint()?;
        if let Err(error) = self.prepared_factory() {
            return Err(self.fail(ctx, error));
        }
        if matches!(self.next, NextStep::Finished) {
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        }
        let result = self.advance(ctx);
        match result {
            Ok(step) => {
                self.next = step.next.clone();
                Ok(step)
            }
            Err(error) => Err(self.fail(ctx, error)),
        }
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<()> {
        if let Some(failure) = &self.failure {
            return Err(failure.clone());
        }
        ctx.checkpoint()?;
        if let Err(error) = self.prepared_factory() {
            return Err(self.fail(ctx, error));
        }
        self.finishing = true;
        if !matches!(self.next, NextStep::Finished) {
            self.next = NextStep::Runnable;
        }
        Ok(())
    }
}
impl Drop for ResultBufferSinkOperator {
    fn drop(&mut self) {
        self.discard();
    }
}

#[cfg(test)]
mod tests;
