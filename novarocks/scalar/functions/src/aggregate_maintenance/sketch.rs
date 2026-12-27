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

use super::{
    AggregateMaintenanceContract, AggregateMaintenanceEncoding, AggregateMaintenanceError,
    AggregateMaintenanceUpdate, AggregateMaintenanceValue, AggregateStateInconsistency, Operation,
};
use crate::{
    AggregateStateAllocator, KernelEvaluationControl, KernelFailure,
    aggregate_scalar::{BinaryResultBuilder, ScalarWork},
    aggregate_values::approx_distinct_kernel::{ApproxDistinctState, ApproxProfile},
    kernel_control::{compile_failure, invalid},
};
use arrow_array::BinaryArray;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::sync::Arc;

/// One group's bounded sketch, allocated by the original aggregate state
/// host. NULL or absent old state starts with the exact overload's empty
/// representation; a supplied durable payload must decode under that layout.
pub struct AggregateSketchState {
    program: AggregateSketchProgram,
    state: ApproxDistinctState,
    needs_recompute: bool,
    failed: bool,
}

pub struct AggregateSketchResult {
    pub encoded: BinaryArray,
    pub estimate: i64,
}

/// Immutable selected hash recipe. Prepare it once per exact call and share
/// the prepared profile with every group state.
#[derive(Clone, Debug)]
pub struct AggregateSketchProgram {
    contract: AggregateMaintenanceContract,
    profile: ApproxProfile,
    precision: u8,
}

impl AggregateMaintenanceContract {
    pub fn sketch_program(
        &self,
        prepare: &dyn PureCompileControl,
    ) -> Result<AggregateSketchProgram, KernelFailure> {
        let Operation::ApproximateDistinct(AggregateMaintenanceEncoding::Sketch {
            precision, ..
        }) = self.0.operation
        else {
            return Err(invalid("aggregate has no sketch state"));
        };
        let mut work = CompileCheckpoints::try_new(prepare, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let value_type = self
            .input()
            .expect("sketch contract binds a value argument");
        let profile = ApproxProfile::prepare(value_type, &mut work)
            .map_err(compile_failure)?
            .ok_or_else(|| invalid("sketch state has a foreign argument domain"))?;
        work.finish().map_err(compile_failure)?;
        Ok(AggregateSketchProgram {
            contract: self.clone(),
            profile,
            precision,
        })
    }
}

impl AggregateSketchProgram {
    /// Use the same input domain as the ordinary approx_distinct aggregate.
    pub fn admits_input(
        value: &crate::FunctionValueType,
        work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
    ) -> Result<bool, novarocks_scalar_types::CompileControlError> {
        crate::aggregate_values::approx_distinct_kernel::ApproxProfile::admits(value, work)
    }

    /// Maximum bytes of one durable Trino sketch for this original selected
    /// domain and precision. This is a payload bound, not a memory grant.
    pub fn maximum_trino_payload_bytes(&self) -> Option<usize> {
        self.profile.maximum_encoded_bytes(self.precision)
    }

    pub fn estimate_encoded(
        &self,
        payload: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<i64, AggregateMaintenanceError> {
        super::observed(control, |work| {
            self.profile
                .estimate_encoded(
                    payload,
                    self.contract.0.arity as u8,
                    self.precision,
                    &mut ScalarWork::new(Some(work)),
                )
                .map_err(trino_state_failure)
        })
    }

    pub fn create_state(
        &self,
        allocator: Arc<dyn AggregateStateAllocator>,
        old: Option<&[u8]>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<AggregateSketchState, AggregateMaintenanceError> {
        let mut state = super::observed(control, |work| {
            work.flush()?;
            Ok(AggregateSketchState {
                program: self.clone(),
                state: self.profile.create_state(allocator)?,
                needs_recompute: false,
                failed: false,
            })
        })?;
        if let Some(old) = old {
            state.merge_insertions(old, control)?;
        }
        Ok(state)
    }
}

impl AggregateSketchState {
    /// The caller has already cancelled equal contributions in the selected
    /// input domain. A non-NULL retraction sends the entire group to recompute.
    pub fn add(
        &mut self,
        input: AggregateMaintenanceValue<'_>,
        weight: i64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), AggregateMaintenanceError> {
        if self.failed {
            return Err(KernelFailure::InstanceFailed.into());
        }
        let result = super::observed(control, |work| {
            let Some(value) = self.program.contract.checked_input(Some(input))? else {
                return Ok(false);
            };
            if weight <= 0 {
                return Ok(weight < 0);
            }
            self.program.profile.add_non_null(
                &mut self.state,
                value.array.as_ref(),
                value.row,
                &mut ScalarWork::new(Some(work)),
                || Ok(self.program.precision),
            )?;
            Ok(false)
        });
        match result {
            Ok(retraction) => {
                self.needs_recompute |= retraction;
                Ok(())
            }
            Err(error) => {
                self.failed = true;
                Err(error)
            }
        }
    }

    /// Merge a positive-only partial or the exact prior snapshot's sketch.
    /// Each payload retains its own encoding check and profile qualification.
    pub fn merge_insertions(
        &mut self,
        encoded: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), AggregateMaintenanceError> {
        if self.failed {
            return Err(KernelFailure::InstanceFailed.into());
        }
        let result = super::observed(control, |work| {
            self.program
                .profile
                .merge_state(
                    &mut self.state,
                    encoded,
                    self.program.contract.0.arity as u8,
                    self.program.precision,
                    &mut ScalarWork::new(Some(work)),
                )
                .map_err(trino_state_failure)
        });
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub fn retained_bytes(&self) -> usize {
        self.state.retained_bytes()
    }

    pub fn append_encoded(
        &self,
        output: &mut BinaryResultBuilder,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), AggregateMaintenanceError> {
        if self.failed {
            return Err(KernelFailure::InstanceFailed.into());
        }
        if self.needs_recompute {
            return Err(invalid("MV sketch contains an unresolved retraction").into());
        }
        super::observed(control, |work| self.encode_into(output, work))
    }

    pub fn append_signed_insertions(
        &self,
        output: &mut BinaryResultBuilder,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, AggregateMaintenanceError> {
        if self.failed {
            return Err(KernelFailure::InstanceFailed.into());
        }
        super::observed(control, |work| self.encode_into(output, work))?;
        Ok(self.needs_recompute)
    }

    pub fn merge_signed_insertions(
        &mut self,
        bytes: &[u8],
        needs_recompute: bool,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), AggregateMaintenanceError> {
        self.merge_insertions(bytes, control)?;
        self.needs_recompute |= needs_recompute;
        Ok(())
    }

    fn encode_into(
        &self,
        output: &mut BinaryResultBuilder,
        work: &mut crate::EvaluationCheckpoints<'_>,
    ) -> Result<(), AggregateMaintenanceError> {
        self.program.profile.encode_state(
            &self.state,
            self.program.contract.0.arity as u8,
            self.program.precision,
            output,
            &mut ScalarWork::new(Some(work)),
        )?;
        Ok(())
    }

    pub fn finish(
        self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<AggregateMaintenanceUpdate<AggregateSketchResult>, AggregateMaintenanceError> {
        if self.failed {
            return Err(KernelFailure::InstanceFailed.into());
        }
        super::observed(control, |work| {
            if self.needs_recompute {
                return Ok(AggregateMaintenanceUpdate::NeedsRecompute);
            }
            let mut builder = BinaryResultBuilder::new();
            self.encode_into(&mut builder, work)?;
            let estimate = self
                .program
                .profile
                .estimate_state(&self.state, &mut ScalarWork::new(Some(work)))?;
            Ok(AggregateMaintenanceUpdate::Ready(AggregateSketchResult {
                encoded: builder.finish()?,
                estimate,
            }))
        })
    }
}

fn trino_state_failure(error: KernelFailure) -> AggregateMaintenanceError {
    match error {
        KernelFailure::InvalidProgram(_) => AggregateStateInconsistency::IncompatibleSketch.into(),
        other => other.into(),
    }
}
