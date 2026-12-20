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

//! Use the same runtime, input construction and root grant on both test paths.

use super::*;
use crate::exec::pipeline::driver_step::{DriverTurn, WorkPages};
use crate::exec::pipeline::input::derived_raw_input;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::io::{
    ResultWriteCredit, RootInputAdmission, RootInputAuthority, RootResultWriteSpec,
};
use novarocks_execution_types::{
    AttemptId, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
};
use novarocks_result_types::{
    FrozenRootOutput, InternalResultDomain, RootOutputContract, RootProfileId,
};

pub(super) fn with_context<T>(
    state: &RuntimeState,
    action: impl FnOnce(&mut DriverStep<'_>) -> ExecutionResult<T>,
) -> ExecutionResult<T> {
    let control = state.error_state();
    let mut work = DriverTurn::with_pages(std::num::NonZeroU64::MIN, WorkPages::ENGINE);
    action(&mut DriverStep::new(
        &control,
        &mut work,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}

pub(super) fn push(
    step: &mut dyn StepOperator,
    state: &RuntimeState,
    chunk: Chunk,
) -> ExecutionResult<()> {
    with_context(state, |ctx| {
        match step.try_push(ctx, derived_raw_input(chunk)) {
            InputResult::Accepted(result) => result.map(|_| ()),
            InputResult::Rejected { failure, .. } => Err(failure),
            InputResult::Deferred { .. } => panic!("fixture receiver has a live continuation"),
        }
    })
}

pub(super) fn finish(step: &mut dyn StepOperator, state: &RuntimeState) -> ExecutionResult<()> {
    with_context(state, |ctx| step.finish(ctx))
}

pub(super) fn covered(
    step: &mut dyn StepOperator,
    state: &RuntimeState,
    permit: &RootInputPermit,
) -> ExecutionResult<RootStep> {
    with_context(state, |ctx| step.drive_with_root_input(ctx, permit))
}

pub(super) fn permit() -> RootInputPermit {
    let spec = RootResultWriteSpec {
        task: TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        contract: Arc::new(RootOutputContract::new(
            RootProfileId::V1,
            FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1),
        )),
    };
    let authority = RootInputAuthority::new(
        &spec,
        Arc::new(crate::runtime::execution_health::ExecutionHealth::new()),
    );
    let crate::runtime::task::io::RootInputReservationAdmission::Granted(mut reservation) =
        authority.try_reserve().unwrap()
    else {
        panic!("one original reservation");
    };
    let mut credit = Some(ResultWriteCredit::new(reservation.required_bytes(), |_| {}));
    let RootInputAdmission::Granted(permit) = reservation.try_bind(&mut credit).unwrap() else {
        panic!("one original grant");
    };
    permit
}

pub(super) fn actual_factory(
    tracker: &Arc<crate::runtime::layout_probe::LayoutProbe>,
    error: &Arc<crate::runtime::runtime_state::RuntimeErrorState>,
) -> Arc<dyn InputConstructionFactory> {
    crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        tracker.clone(),
        error.clone(),
    )
    .unwrap()
}

/// The final aggregate port is an independent input to the actual materializer.
/// The caller owns the permit across continuations and through output inspection.
#[cfg(novarocks_dev_controls)]
pub struct StatisticsMaterializerForTest {
    operator: Box<dyn Operator>,
    state: RuntimeState,
    batch_target_bytes: usize,
}

#[cfg(novarocks_dev_controls)]
impl StatisticsMaterializerForTest {
    pub fn try_new(
        local: Arc<novarocks_local_program::LocalProgram>,
        arrays: Vec<ArrayRef>,
    ) -> ExecutionResult<Self> {
        use novarocks_local_program::{ProgramNodeKind, UnpivotConstant as CompiledConstant};

        let root = &local.graph().nodes()[local.graph().root().index()];
        let ProgramNodeKind::Unpivot {
            input,
            passthrough_columns,
            value_output_slot_id,
            literal_output_slot_ids,
            value_mappings,
            max_output_rows,
            max_output_bytes,
        } = root.kind()
        else {
            return Err(statistics_contract("expected a compiled Unpivot root"));
        };
        let input = local.graph().nodes()[input.index()].output_layout();
        let mappings = value_mappings
            .iter()
            .map(|mapping| {
                let constants = mapping
                    .constants
                    .iter()
                    .map(|literal| match literal {
                        CompiledConstant::Scalar { expr_id, nullable } => UnpivotConstant::Scalar {
                            expr_id: *expr_id,
                            nullable: *nullable,
                        },
                        CompiledConstant::Int32List(values) => {
                            UnpivotConstant::Int32List(values.clone())
                        }
                        CompiledConstant::Utf8Map(entries) => UnpivotConstant::Utf8Map(
                            entries
                                .iter()
                                .map(|(key, value)| (key.to_string(), value.to_string()))
                                .collect(),
                        ),
                    })
                    .collect();
                UnpivotValueMapping {
                    input_value_slot_id: mapping.input_value_slot_id,
                    constants,
                }
            })
            .collect();

        let state = RuntimeState::default();
        let tracker = crate::runtime::layout_probe::LayoutProbe::new("statistics mappings");
        let construction = actual_factory(&tracker, &state.error_state());
        let schema = construction.create_compiled_chunk_schema(input)?;
        let batch = RecordBatch::try_new(schema.arrow_schema_ref(), arrays)
            .map_err(|source| statistics_arrow("statistics input batch", source))?;
        let chunk = Chunk::try_new_with_chunk_schema(batch, schema)?;
        let factory = StatisticsMaterializerOperatorFactory::try_new_compiled(
            Arc::clone(&local),
            *value_output_slot_id,
            literal_output_slot_ids.clone(),
            mappings,
            input.slots(),
            root.output_layout().clone(),
            passthrough_columns.len(),
            *max_output_rows,
            *max_output_bytes,
        )?;
        let mut operator = factory.create(0, 0);
        operator.set_construction_factory(construction);
        operator.prepare()?;
        push(operator.as_mut(), &state, chunk)?;
        finish(operator.as_mut(), &state)?;
        Ok(Self {
            operator,
            state,
            batch_target_bytes: factory.0.batch_target_bytes,
        })
    }

    pub fn batch_target_bytes(&self) -> usize {
        self.batch_target_bytes
    }

    pub fn permit() -> RootInputPermit {
        permit()
    }

    pub fn drive(&mut self, permit: &RootInputPermit) -> ExecutionResult<RootStep> {
        covered(self.operator.as_mut(), &self.state, permit)
    }
}
