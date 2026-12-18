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
    aggregate_host_allocator::HostAggregateAllocator,
    aggregate_scalar::{BinaryResultBuilder, ScalarWork},
    aggregate_values::{
        aggregate_hll_core::{self as legacy, HllPayloadRecipe, HllRawState, HllWork},
        approx_distinct_kernel::{ApproxDistinctState, ApproxProfile},
    },
    kernel_control::{compile_failure, invalid},
};
use arrow_array::BinaryArray;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::sync::Arc;

enum Sketch {
    Trino {
        profile: ApproxProfile,
        state: ApproxDistinctState,
        arity: u8,
        precision: u8,
    },
    Legacy(HllRawState<HostAggregateAllocator>),
}

/// One group's bounded sketch, allocated by the original aggregate state
/// host. NULL or absent old state starts with the exact overload's empty
/// representation; a supplied durable payload must decode under that layout.
pub struct AggregateSketchState {
    contract: AggregateMaintenanceContract,
    sketch: Sketch,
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
    profile: Option<(ApproxProfile, u8)>,
}

impl AggregateMaintenanceContract {
    pub fn sketch_program(
        &self,
        prepare: &dyn PureCompileControl,
    ) -> Result<AggregateSketchProgram, KernelFailure> {
        let profile = match self.0.operation {
            Operation::ApproximateDistinct => {
                let AggregateMaintenanceEncoding::Sketch { precision, .. } =
                    self.components()[0].encoding
                else {
                    return Err(invalid(
                        "approx_distinct is missing its durable sketch precision",
                    ));
                };
                let mut work =
                    CompileCheckpoints::try_new(prepare, CompilePhase::FunctionSpecialization)
                        .map_err(compile_failure)?;
                let value_type = self
                    .input()
                    .expect("sketch contract binds a value argument");
                let profile = ApproxProfile::prepare(value_type, &mut work)
                    .map_err(compile_failure)?
                    .ok_or_else(|| invalid("sketch state has a foreign argument domain"))?;
                work.finish().map_err(compile_failure)?;
                Some((profile, precision))
            }
            Operation::LegacyNdv => None,
            _ => return Err(invalid("aggregate has no sketch state")),
        };
        Ok(AggregateSketchProgram {
            contract: self.clone(),
            profile,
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
        let (profile, precision) = self.profile.as_ref()?;
        profile.maximum_encoded_bytes(*precision)
    }

    pub fn estimate_encoded(
        &self,
        payload: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<i64, AggregateMaintenanceError> {
        let Some((profile, precision)) = &self.profile else {
            return Err(
                invalid("borrowed sketch finalization requires Trino approx_distinct").into(),
            );
        };
        super::observed(control, |work| {
            profile
                .estimate_encoded(
                    payload,
                    self.contract.0.arity as u8,
                    *precision,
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
            let sketch = match &self.profile {
                Some((profile, precision)) => {
                    let state = profile.create_state(allocator)?;
                    Sketch::Trino {
                        profile: profile.clone(),
                        state,
                        arity: self.contract.0.arity as u8,
                        precision: *precision,
                    }
                }
                None => Sketch::Legacy(HllRawState::new(HostAggregateAllocator::try_new(
                    allocator,
                )?)),
            };
            Ok(AggregateSketchState {
                contract: self.contract.clone(),
                sketch,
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
            let Some(value) = self.contract.checked_input(Some(input))? else {
                return Ok(false);
            };
            if weight <= 0 {
                return Ok(weight < 0);
            }
            match &mut self.sketch {
                Sketch::Trino {
                    profile,
                    state,
                    precision,
                    ..
                } => profile.add_non_null(
                    state,
                    value.array.as_ref(),
                    value.row,
                    &mut ScalarWork::new(Some(work)),
                    || Ok(*precision),
                )?,
                Sketch::Legacy(state) => {
                    let mut work = HllWork::new(Some(work));
                    let hash = legacy::hash_array_value_for_hll_observed(
                        value.array,
                        value.row,
                        &mut work,
                    )?
                    .ok_or_else(|| invalid("NDV contribution is unexpectedly NULL"))?;
                    state.has_value = true;
                    legacy::update_state_register_from_hash(state, hash, &mut work)?;
                }
            }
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
            match &mut self.sketch {
                Sketch::Trino {
                    profile,
                    state,
                    arity,
                    precision,
                } => profile
                    .merge_state(
                        state,
                        encoded,
                        *arity,
                        *precision,
                        &mut ScalarWork::new(Some(work)),
                    )
                    .map_err(trino_state_failure)?,
                Sketch::Legacy(state) => {
                    verify_legacy_encoding(encoded, work)?;
                    legacy::merge_hll_bytes_with_failure(
                        state,
                        encoded,
                        &mut HllWork::new(Some(work)),
                        |_| {
                            AggregateMaintenanceError::from(
                                AggregateStateInconsistency::IncompatibleSketch,
                            )
                        },
                        AggregateMaintenanceError::from,
                    )?;
                }
            }
            Ok(())
        });
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub fn retained_bytes(&self) -> usize {
        match &self.sketch {
            Sketch::Trino { state, .. } => state.retained_bytes(),
            Sketch::Legacy(state) => {
                state.allocator.metadata_bytes()
                    + state
                        .registers
                        .as_ref()
                        .map_or(0, |_| legacy::HLL_REGISTERS_COUNT)
            }
        }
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
        match &self.sketch {
            Sketch::Trino {
                profile,
                state,
                arity,
                precision,
            } => {
                profile.encode_state(
                    state,
                    *arity,
                    *precision,
                    output,
                    &mut ScalarWork::new(Some(work)),
                )?;
            }
            Sketch::Legacy(state) => {
                let payload = legacy::serialize_hll_state(state, &mut HllWork::new(Some(work)))?;
                output.append_value(payload.as_deref().unwrap_or(&[crate::hll::HLL_DATA_EMPTY]))?;
            }
        }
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
            let estimate = match &self.sketch {
                Sketch::Trino { profile, state, .. } => {
                    profile.estimate_state(state, &mut ScalarWork::new(Some(work)))?
                }
                Sketch::Legacy(state) => {
                    legacy::estimate_cardinality(state, &mut HllWork::new(Some(work)))?
                }
            };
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

/// Durable NDV state is always encoded by this owner. The ordinary HLL SQL
/// merge accepts additional external payloads as values and hashes them as
/// opaque bytes; persisted maintenance state cannot use that conversion.
fn verify_legacy_encoding(
    bytes: &[u8],
    work: &mut crate::EvaluationCheckpoints<'_>,
) -> Result<(), AggregateMaintenanceError> {
    let incompatible = || AggregateStateInconsistency::IncompatibleSketch;
    // The original register index and rho calculation permit this maximum.
    let max_rank = (u64::BITS - legacy::HLL_REGISTERS_COUNT.trailing_zeros() + 1) as u8;
    match legacy::hll_payload_recipe(bytes).map_err(|_| incompatible())? {
        HllPayloadRecipe::Empty if bytes.len() == 1 => Ok(()),
        HllPayloadRecipe::Sparse(_) => {
            let mut previous = None;
            let (entries, []) = bytes[5..].as_chunks::<3>() else {
                return Err(incompatible().into());
            };
            for entry in entries {
                let index = u16::from_le_bytes([entry[0], entry[1]]);
                if usize::from(index) >= legacy::HLL_REGISTERS_COUNT
                    || previous.is_some_and(|previous| previous >= index)
                    || !(1..=max_rank).contains(&entry[2])
                {
                    return Err(incompatible().into());
                }
                previous = Some(index);
                work.step()?;
            }
            Ok(())
        }
        HllPayloadRecipe::Full => {
            for rank in &bytes[1..] {
                if *rank > max_rank {
                    return Err(incompatible().into());
                }
                work.step()?;
            }
            Ok(())
        }
        _ => Err(incompatible().into()),
    }
}
