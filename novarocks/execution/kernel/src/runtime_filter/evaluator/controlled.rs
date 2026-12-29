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

//! The installed controlled-query policy over the original scalar decoder
//! and row loop. Public work and retained mask stock have separate lifetimes.

use super::*;
use crate::exec::arrow_operation_budget::{ArrowOperationBudget, ArrowOperationShape};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use novarocks_functions::opaque_memory::OpaqueRetainedCharge;
use novarocks_functions::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelDiagnostic, KernelEvaluationControl,
    KernelFailure, source_custody_prefix_facts,
};
use std::sync::Arc;

/// The mask must be destroyed before its retained fee. Callers only borrow
/// its outcome during synchronous application; there is no naked take API.
pub(crate) struct ControlledRowOutcome {
    outcome: RuntimeFilterRowOutcome,
    _mask_stock: Option<OpaqueRetainedCharge>,
}
impl std::fmt::Debug for ControlledRowOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.outcome.fmt(f)
    }
}
impl ControlledRowOutcome {
    pub(crate) fn outcome(&self) -> &RuntimeFilterRowOutcome {
        &self.outcome
    }
    pub(crate) fn effect_controlled(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<RuntimeFilterRowEffect>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        let effect = self.outcome.effect_observed(|| work.step())?;
        work.finish()?;
        Ok(effect)
    }
}

struct ControlledQueryPolicy<'a> {
    query: &'a dyn RuntimeFilterControlledScalarQuery,
    control: &'a dyn KernelEvaluationControl,
    work: EvaluationCheckpoints<'a>,
}
fn split_query_verdict(
    result: Result<bool, RuntimeFilterControlledQueryError>,
) -> ExecutionResult<Result<bool, RuntimeFilterArtifactQueryError>> {
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(RuntimeFilterControlledQueryError::Artifact(cause)) => Ok(Err(cause)),
        Err(RuntimeFilterControlledQueryError::Kernel(cause)) => Err(cause.into()),
    }
}
impl RowQueryPolicy for ControlledQueryPolicy<'_> {
    type Error = ExecutionFailure;
    fn before_row(&mut self) -> ExecutionResult<()> {
        Ok(self.work.step()?)
    }
    fn matches_null(
        &mut self,
        _: &dyn RuntimeFilterOrderedQuery,
    ) -> ExecutionResult<Result<bool, RuntimeFilterArtifactQueryError>> {
        split_query_verdict(self.query.matches_null_controlled(self.control))
    }
    fn non_null_value_may_match(
        &mut self,
        _: &dyn RuntimeFilterOrderedQuery,
        value: RuntimeFilterScalarRef<'_>,
    ) -> ExecutionResult<Result<bool, RuntimeFilterArtifactQueryError>> {
        split_query_verdict(
            self.query
                .non_null_value_may_match_controlled(value, self.control),
        )
    }
}

pub(crate) fn evaluate_rows_controlled(
    binding_id: RuntimeFilterBindingId,
    logical_version: LogicalVersion,
    artifact: &dyn RuntimeFilterOrderedQuery,
    input: &ArrayRef,
    host: Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<ControlledRowOutcome> {
    if !row_carrier_matches(artifact.data_type(), input.data_type()) {
        return Err(violation(
            "runtime-filter row input type differs from the immutable artifact type",
        )
        .into());
    }
    let query = artifact.controlled_scalar_query().ok_or_else(|| {
        KernelFailure::InvalidProgram(KernelDiagnostic::new(
            "compiled ordered runtime-filter artifact has no controlled scalar query",
        ))
    })?;
    let mut policy = ControlledQueryPolicy {
        query,
        control,
        work: EvaluationCheckpoints::new(control),
    };

    with_controlled_mask(host, input, control, || {
        let result = evaluate_rows_with(&mut policy, binding_id, logical_version, artifact, input)?;
        policy.work.finish()?;
        Ok(result)
    })
}

/// Both evaluation modes hold the same operation budget and mask charge.
pub(super) fn with_controlled_mask(
    host: Arc<dyn AggregateStateAllocator>,
    input: &ArrayRef,
    control: &dyn KernelEvaluationControl,
    evaluate: impl FnOnce() -> ExecutionResult<RuntimeFilterRowOutcome>,
) -> ExecutionResult<ControlledRowOutcome> {
    let authority = OpaqueRetainedCharge::try_new(Arc::clone(&host))?;
    let _prefix = authority.reserve_operation(source_custody_prefix_facts().requests().bytes())?;
    control.checkpoint(0)?;
    let _public_work = ArrowOperationBudget::admit(
        Arc::clone(&host),
        ArrowOperationShape {
            rows: input.len(),
            cells: input.len(),
            payload_bytes: input.get_array_memory_size(),
            fields: 1,
            buffers: 3,
        },
    )?;
    let mut result = ControlledRowOutcome {
        outcome: evaluate()?,
        _mask_stock: None,
    };
    if let RuntimeFilterRowEvaluation::Evaluated { mask, .. } = &result.outcome.evaluation {
        let mut charge = OpaqueRetainedCharge::try_new(host)?;
        let bytes = mask.values().inner().capacity();
        let mut reservation = charge.reserve_operation(bytes)?;
        charge.reconcile_under_reservation(bytes, &mut reservation)?;
        drop(reservation);
        result._mask_stock = Some(charge);
    }
    control.checkpoint(0)?;
    Ok(result)
}

#[cfg(test)]
mod tests;
