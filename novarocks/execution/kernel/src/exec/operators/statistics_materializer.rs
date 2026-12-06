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

//! Final StatisticsArtifactV1 source. Only the frozen root purpose selects it.
//! Its immutable plan facts remain with preparation's owner; every new batch
//! backing is preflighted before growth under the original last-edge permit.

use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::runtime::task::{ExecutionFailure, ExecutionReason, ExecutionResult};

#[cfg(test)]
use crate::runtime::runtime_state::RuntimeState;
use std::mem::size_of;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, Int32Array, ListArray, MapArray, StringArray, StructArray,
};
use arrow::buffer::{Buffer, MutableBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use novarocks_result_types::RootProfileV1;
use novarocks_spi::connector::{
    MAX_CONNECTOR_STATISTICS_ARTIFACT_BODY_BYTES, MAX_CONNECTOR_STATISTICS_COLUMNS,
    MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES, MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES,
};
use novarocks_types::SlotId;

use crate::exec::chunk::{
    Chunk, ChunkSchemaRef, RootArrayStorageLimits, borrowed_root_chunk_schema_storage,
};
use crate::exec::node::unpivot::{UnpivotConstant, UnpivotValueMapping};
use crate::exec::pipeline::operator::{
    ConstructionFailure, InputConstructionFactory, InputEncodingPolicy, Operator,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::{AcceptedInput, InputPreparationFailure, RawInput},
    shape::{
        HydrateInput, InputPreparation, PreparationStep, ReceiverPreparation, ReceiverSlot,
        StepOperator,
    },
    step::{AdmissionNext, InputResult, NextStep, RootPending, RootStep, StepResult},
};
use crate::runtime::task::io::RootInputPermit;
use novarocks_local_program::StaticLayout;
use novarocks_type_contract::ValueKind;

const NAME: &str = "BOUNDED_STATISTICS_MATERIALIZER";
// Finalization validates four offset vectors and fixed canonical carriers.
// Keep even their scalar loads/comparisons within a separate 1024-work turn.
const BATCH_ROWS: usize = 32;
const BYTE_QUANTUM: usize = RootProfileV1::EMIT_BYTES_PER_TURN;
const WORK_QUANTUM: usize = RootProfileV1::CELLS_PER_TURN;

enum StatisticsConstantSource {
    Compiled(Arc<novarocks_local_program::LocalProgram>),
}
impl StatisticsConstantSource {
    fn blob(&self, expr: novarocks_local_program::ProgramRootRef) -> Option<&str> {
        match self {
            Self::Compiled(program) => {
                let unit = program.unit(expr.unit)?;
                let root = unit.root(expr.root)?;
                match unit.definitions().node(root.definition)?.kind() {
                    novarocks_expression::StaticExprKind::Constant(value) => {
                        Self::constant_blob(value)
                    }
                    _ => None,
                }
            }
        }
    }
    fn constant_blob(value: &novarocks_functions::ConstantValue) -> Option<&str> {
        // The frozen constant retains its complete declaration. Read its
        // actual ordinal through the one constant reader.
        if value.pool().array().data_type() != &DataType::Utf8
            || value.value_type().nullable()
            || !matches!(value.value_type().value_type().kind(), ValueKind::String)
        {
            return None;
        }
        value.try_utf8().ok().flatten()
    }
}
/// Compiled execution retains its original immutable declaration until the
/// actual BE preparation owner creates a runtime schema. Unit fixtures retain
/// their independently authored schema without an expression evaluator.
enum StatisticsSchemaPreparation {
    #[cfg(test)]
    Fixture {
        schema: ChunkSchemaRef,
        fixed_capacity: usize,
    },
    Compiled(StaticLayout),
}
impl StatisticsSchemaPreparation {
    fn arrow_schema(&self) -> arrow::datatypes::SchemaRef {
        match self {
            #[cfg(test)]
            Self::Fixture { schema, .. } => schema.arrow_schema_ref(),
            Self::Compiled(layout) => layout.schema().clone(),
        }
    }
    fn slots(&self) -> &[SlotId] {
        match self {
            #[cfg(test)]
            Self::Fixture { schema, .. } => schema.slot_ids(),
            Self::Compiled(layout) => layout.slots(),
        }
    }
    fn fixture_schema(&self) -> Option<&ChunkSchemaRef> {
        match self {
            #[cfg(test)]
            Self::Fixture { schema, .. } => Some(schema),
            Self::Compiled(_) => None,
        }
    }
}
struct Definition {
    source: StatisticsConstantSource,
    mappings: Vec<UnpivotValueMapping>,
    input_slots: Vec<SlotId>,
    input_ordinals: Vec<usize>,
    schema: StatisticsSchemaPreparation,
    batch_rows: usize,
}

pub(crate) struct StatisticsMaterializerFactory(Arc<Definition>);
impl StatisticsMaterializerFactory {
    #[cfg(test)]
    fn from_test_facts(
        program: Arc<novarocks_local_program::LocalProgram>,
        value_slot: SlotId,
        literal_slots: Vec<SlotId>,
        mappings: Vec<UnpivotValueMapping>,
        input_slots: &[SlotId],
        schema: ChunkSchemaRef,
        passthrough_count: usize,
        max_rows: usize,
        max_bytes: usize,
    ) -> ExecutionResult<Self> {
        Self::try_new_from_source(
            StatisticsConstantSource::Compiled(program),
            value_slot,
            literal_slots,
            mappings,
            input_slots,
            StatisticsSchemaPreparation::Fixture {
                fixed_capacity: 0,
                schema,
            },
            passthrough_count,
            max_rows,
            max_bytes,
        )
    }
    pub(crate) fn try_new_compiled(
        program: Arc<novarocks_local_program::LocalProgram>,
        value_slot: SlotId,
        literal_slots: Vec<SlotId>,
        mappings: Vec<UnpivotValueMapping>,
        input_slots: &[SlotId],
        output_layout: StaticLayout,
        passthrough_count: usize,
        max_rows: usize,
        max_bytes: usize,
    ) -> ExecutionResult<Self> {
        Self::try_new_from_source(
            StatisticsConstantSource::Compiled(program),
            value_slot,
            literal_slots,
            mappings,
            input_slots,
            StatisticsSchemaPreparation::Compiled(output_layout),
            passthrough_count,
            max_rows,
            max_bytes,
        )
    }
    fn try_new_from_source(
        source: StatisticsConstantSource,
        value_slot: SlotId,
        literal_slots: Vec<SlotId>,
        mappings: Vec<UnpivotValueMapping>,
        input_slots: &[SlotId],
        schema: StatisticsSchemaPreparation,
        passthrough_count: usize,
        max_rows: usize,
        max_bytes: usize,
    ) -> ExecutionResult<Self> {
        let arrow_schema = schema.arrow_schema();
        let fields = arrow_schema.fields();
        let slots = schema.slots();
        if fields.len() != 4
            || slots.len() != 4
            || passthrough_count != 0
            || value_slot != slots[2]
            || literal_slots.as_slice() != [slots[0], slots[1], slots[3]]
            || max_rows == 0
            || max_bytes != MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES
            || mappings.is_empty()
        {
            return Err(statistics_contract(
                "statistics materializer roles or bounds differ from its frozen domain",
            ));
        }
        if !schema.arrow_schema().metadata().is_empty() {
            return Err(statistics_contract(
                "statistics schema metadata must be empty",
            ));
        }
        let names = ["input_fields", "blob_type", "body", "properties"];
        if fields
            .iter()
            .zip(names)
            .any(|(field, name)| field.name() != name || !field.metadata().is_empty())
            || [0, 1, 3].iter().any(|&i| fields[i].is_nullable())
            || !matches!(fields[1].data_type(), DataType::Utf8)
            || !matches!(fields[2].data_type(), DataType::Binary)
        {
            return Err(statistics_contract(
                "statistics materializer output schema differs from its frozen domain",
            ));
        }
        let DataType::List(item) = fields[0].data_type() else {
            return Err(statistics_contract(
                "statistics input_fields must be List<Int32>",
            ));
        };
        if item.name() != "item"
            || item.is_nullable()
            || !item.metadata().is_empty()
            || !matches!(item.data_type(), DataType::Int32)
        {
            return Err(statistics_contract(
                "statistics field IDs have an invalid item schema",
            ));
        }
        let DataType::Map(entries, false) = fields[3].data_type() else {
            return Err(statistics_contract(
                "statistics properties must be an unordered Map",
            ));
        };
        let DataType::Struct(children) = entries.data_type() else {
            return Err(statistics_contract("statistics map entries must be Struct"));
        };
        if entries.name() != "entries"
            || entries.is_nullable()
            || !entries.metadata().is_empty()
            || children.len() != 2
            || children.iter().zip(["key", "value"]).any(|(f, name)| {
                f.name() != name
                    || f.is_nullable()
                    || !f.metadata().is_empty()
                    || !matches!(f.data_type(), DataType::Utf8)
            })
        {
            return Err(statistics_contract(
                "statistics properties have an invalid entries schema",
            ));
        }
        let layout = match &schema {
            StatisticsSchemaPreparation::Compiled(layout) => Some(layout),
            #[cfg(test)]
            StatisticsSchemaPreparation::Fixture { .. } => None,
        };
        if let Some(layout) = layout {
            if !layout.is_typed() || layout.slots().len() != 4 {
                return Err(statistics_contract(
                    "compiled statistics require their complete frozen layout",
                ));
            }
            let binding = |ordinal: usize| {
                layout
                    .value_binding(layout.slots()[ordinal])
                    .ok_or_else(|| {
                        statistics_contract("compiled statistics value binding is absent")
                    })
            };
            if !matches!(binding(0)?.value_type().kind(), ValueKind::List(item) if matches!(item.kind(), ValueKind::Scalar(DataType::Int32)))
                || !matches!(binding(1)?.value_type().kind(), ValueKind::String)
                || !matches!(binding(2)?.value_type().kind(), ValueKind::Binary)
                || !matches!(binding(3)?.value_type().kind(), ValueKind::Map { key, value } if matches!(key.kind(), ValueKind::String) && matches!(value.kind(), ValueKind::String))
            {
                return Err(statistics_contract(
                    "compiled statistics declarations differ from the fixed artifact protocol",
                ));
            }
        }
        for mapping in &mappings {
            let [
                UnpivotConstant::Int32List(ids),
                UnpivotConstant::Scalar {
                    expr_id,
                    nullable: false,
                },
                UnpivotConstant::Utf8Map(properties),
            ] = mapping.constants.as_slice()
            else {
                return Err(statistics_contract(
                    "statistics constants differ from the frozen roles",
                ));
            };
            let Some(blob) = source.blob(*expr_id) else {
                return Err(statistics_contract(
                    "statistics blob_type must be an exact UTF8 literal",
                ));
            };
            if ids.is_empty()
                || ids.len() > MAX_CONNECTOR_STATISTICS_COLUMNS
                || blob.is_empty()
                || blob.len() > MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES
                || !properties.is_empty()
            {
                return Err(statistics_contract(
                    "statistics literal exceeds its domain limits",
                ));
            }
            let mut sorted = [0i32; MAX_CONNECTOR_STATISTICS_COLUMNS];
            sorted[..ids.len()].copy_from_slice(ids);
            sorted[..ids.len()].sort_unstable();
            if sorted[0] <= 0
                || sorted[..ids.len()]
                    .windows(2)
                    .any(|pair| pair[0] == pair[1])
            {
                return Err(statistics_contract(
                    "statistics field IDs must be positive and unique",
                ));
            }
        }
        // Resolve exact frozen input positions once under preparation's owner.
        // CPU continuations never perform data-dependent hash-table probes.
        let input_ordinals = mappings
            .iter()
            .map(|mapping| {
                input_slots
                    .iter()
                    .position(|slot| *slot == mapping.input_value_slot_id)
                    .ok_or_else(|| {
                        statistics_contract("statistics body is absent from the frozen input port")
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        #[cfg(test)]
        let mut schema = schema;
        #[cfg(test)]
        if let StatisticsSchemaPreparation::Fixture {
            schema,
            fixed_capacity,
        } = &mut schema
        {
            *fixed_capacity = statistics_fixed_capacity(schema)?;
        }
        Ok(Self(Arc::new(Definition {
            source,
            mappings,
            input_slots: input_slots.to_vec(),
            input_ordinals,
            schema,
            batch_rows: max_rows.min(BATCH_ROWS),
        })))
    }
}
/// The original root grant's fixed-backing calculation. Compiled execution
/// calls it after actual schema preparation; numeric limits and coefficients
/// are the same as the explicit legacy source adapter.
fn statistics_fixed_capacity(schema: &ChunkSchemaRef) -> ExecutionResult<usize> {
    let metadata = borrowed_root_chunk_schema_storage(
        schema,
        RootArrayStorageLimits {
            bytes: MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES,
            nodes: 2 * RootProfileV1::SCHEMA_TYPE_NODES,
            depth: RootProfileV1::MAX_DEPTH,
        },
    )
    .map_err(ExecutionFailure::from_domain)?;
    // One extra full metadata copy conservatively covers each actual
    // List/Map/inline Struct DataType alias inspected by the input oracle.
    // Object allowance mirrors that oracle, including inline Map entries.
    let objects = size_of::<ListArray>()
        + size_of::<Int32Array>()
        + 3 * size_of::<StringArray>()
        + size_of::<BinaryArray>()
        + size_of::<MapArray>()
        + size_of::<StructArray>()
        + 8 * 4 * size_of::<usize>();
    let buffers = crate::exec::chunk::ARROW_BUFFER_OWNER_METADATA_BOUND;
    let fixed_capacity = metadata
        .checked_mul(2)
        .and_then(|n| n.checked_add(objects))
        .and_then(|n| n.checked_add(11 * buffers))
        .and_then(|n| n.checked_add(6 * size_of::<ArrayRef>()))
        .and_then(|n| {
            n.checked_add(size_of::<Chunk>() + size_of::<RecordBatch>() + size_of::<Workspace>())
        })
        .filter(|&n| n < MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES)
        .ok_or_else(|| statistics_contract("statistics fixed backing exceeds its batch profile"))?;
    Ok(fixed_capacity)
}
impl OperatorFactory for StatisticsMaterializerFactory {
    fn name(&self) -> &str {
        NAME
    }
    fn create(&self, _: i32, _: i32) -> Box<dyn Operator> {
        Box::new(StatisticsMaterializer {
            receiver: ReceiverSlot::new(StatisticsPreparation::default()),
            next: NextStep::NeedInput,
            failure: None,
            definition: self.0.clone(),
            output: self.0.schema.fixture_schema().cloned(),
            fixed_capacity: match &self.0.schema {
                #[cfg(test)]
                StatisticsSchemaPreparation::Fixture { fixed_capacity, .. } => *fixed_capacity,
                StatisticsSchemaPreparation::Compiled(_) => 0,
            },
            construction: None,
            input: None,
            workspace: None,
            cursor: 0,
            metadata_bytes: 0,
            finishing: false,
        })
    }
}
struct StatisticsMaterializer {
    receiver: ReceiverSlot<StatisticsPreparation>,
    next: NextStep,
    failure: Option<crate::runtime::task::ExecutionFailure>,
    definition: Arc<Definition>,
    output: Option<ChunkSchemaRef>,
    fixed_capacity: usize,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    input: Option<Chunk>,
    workspace: Option<Workspace>,
    cursor: usize,
    metadata_bytes: usize,
    finishing: bool,
}
impl OperatorLifecycle for StatisticsMaterializer {
    fn creates_typed_storage(&self) -> bool {
        matches!(
            &self.definition.schema,
            StatisticsSchemaPreparation::Compiled(_)
        )
    }
    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.receiver
            .preparation_mut()
            .hydrate
            .install_factory(factory.clone());
        self.construction = Some(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if self.output.is_some() {
            return Ok(());
        }
        #[cfg(test)]
        let layout = match &self.definition.schema {
            StatisticsSchemaPreparation::Compiled(layout) => layout,
            StatisticsSchemaPreparation::Fixture {
                schema,
                fixed_capacity,
            } => {
                self.output = Some(Arc::clone(schema));
                self.fixed_capacity = *fixed_capacity;
                return Ok(());
            }
        };
        #[cfg(not(test))]
        let StatisticsSchemaPreparation::Compiled(layout) = &self.definition.schema;
        let factory = self
            .construction
            .as_ref()
            .ok_or_else(|| ConstructionFailure::MissingOwner)?;
        let schema = factory.create_compiled_chunk_schema(layout)?;
        let fixed_capacity = statistics_fixed_capacity(&schema)?;
        self.fixed_capacity = fixed_capacity;
        self.output = Some(schema);
        Ok(())
    }
    fn name(&self) -> &str {
        NAME
    }

    fn set_mem_tracker(&mut self, tracker: Arc<crate::runtime::mem_tracker::MemTracker>) {
        self.receiver
            .preparation_mut()
            .hydrate
            .install_tracker(tracker);
    }
    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.cancel();
        Ok(())
    }
    fn cancel(&mut self) {
        self.receiver.discard();
        drop(self.workspace.take());
        drop(self.input.take());
        self.next = NextStep::Finished;
    }
    fn close(&mut self) -> ExecutionResult<()> {
        self.begin_exit()
    }
}
#[derive(Default)]
struct StatisticsPreparation {
    hydrate: HydrateInput,
}
struct StatisticsInputPolicy;
impl InputEncodingPolicy for StatisticsInputPolicy {}
impl InputPreparation<StatisticsInputPolicy> for StatisticsPreparation {
    fn admission(
        &mut self,
        _: &mut DriverStep<'_>,
        input: &RawInput,
        _: &StatisticsInputPolicy,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        HydrateInput::validate_uncovered(input)?;
        Ok(None)
    }
    fn accept(&mut self, raw: RawInput) -> AcceptedInput {
        self.hydrate.accept_raw(raw)
    }
    fn prepare(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: AcceptedInput,
        policy: &StatisticsInputPolicy,
    ) -> Result<PreparationStep, InputPreparationFailure> {
        self.hydrate.prepare_accepted(ctx, input, policy)
    }
}
#[derive(Debug)]
enum StatisticsStepFailure {
    InputAfterFinish,
    MissingRootGrant,
}
impl std::fmt::Display for StatisticsStepFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InputAfterFinish => "statistics input reached a finished receiver",
            Self::MissingRootGrant => {
                "statistics materialization requires the original root input grant"
            }
        })
    }
}
impl std::error::Error for StatisticsStepFailure {}
impl novarocks_failure_types::FailureProjection for StatisticsStepFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{FailureClass, FailureFact};
        let reason = match self {
            Self::InputAfterFinish => ExecutionReason::StatisticsInputAfterFinish,
            Self::MissingRootGrant => ExecutionReason::StatisticsMissingRootGrant,
        };
        FailureFact::new(FailureClass::Invariant, reason.reason())
    }
}
impl StatisticsMaterializer {
    fn data_next(&self) -> NextStep {
        if self.input.is_some() || self.receiver.is_occupied() {
            NextStep::Runnable
        } else if self.finishing {
            NextStep::Finished
        } else {
            NextStep::NeedInput
        }
    }
    fn fail(
        &mut self,
        ctx: &DriverStep<'_>,
        error: crate::runtime::task::ExecutionFailure,
    ) -> crate::runtime::task::ExecutionFailure {
        ctx.report_failure(error.clone());
        self.failure.get_or_insert(error).clone()
    }
    fn validate_input(&self, chunk: &Chunk) -> ExecutionResult<()> {
        if self.output.is_none() {
            return Err(ConstructionFailure::MissingOwner.into());
        }
        (|| -> ExecutionResult<()> {
            if self.input.is_some() {
                return Err(statistics_contract("statistics input position is full"));
            }
            chunk
                .len()
                .checked_mul(self.definition.mappings.len())
                .ok_or_else(|| statistics_contract("statistics expanded row count overflow"))?;
            if chunk.chunk_schema_ref().slot_ids() != self.definition.input_slots {
                return Err(statistics_contract(
                    "statistics input order differs from its frozen port",
                ));
            }
            for &ordinal in &self.definition.input_ordinals {
                let array = body_array(chunk, ordinal)?;
                if array.len() != chunk.len() {
                    return Err(statistics_contract(
                        "statistics body row count differs from input",
                    ));
                }
            }
            Ok(())
        })()
    }
    fn materialize_root(&mut self, permit: &RootInputPermit) -> ExecutionResult<RootStep> {
        (|| -> ExecutionResult<RootStep> {
            let Some(input) = self.input.as_ref() else {
                return Ok(RootStep::Complete(StepResult::new(
                    None,
                    self.data_next(),
                    0,
                )));
            };
            if self.workspace.is_none() {
                let total = input.len() * self.definition.mappings.len();
                let mut sizes = Sizes::default();
                let mut rows = 0;
                for flat in self.cursor..total.min(self.cursor + self.definition.batch_rows) {
                    let (ids, blob, body) = record(input, &self.definition, flat)?;
                    if body.len() > MAX_CONNECTOR_STATISTICS_ARTIFACT_BODY_BYTES {
                        return Err(statistics_extent(
                            "statistics artifact body",
                            body.len() as u128,
                            MAX_CONNECTOR_STATISTICS_ARTIFACT_BODY_BYTES,
                        ));
                    }
                    let next = sizes.add(ids.len(), blob.len(), body.len())?;
                    if self
                        .metadata_bytes
                        .checked_add(next.metadata(rows + 1)?)
                        .is_none_or(|n| n > 16 * 1024 * 1024)
                    {
                        return Err(statistics_limit(
                            "statistics result metadata",
                            novarocks_failure_types::ResourceDimension::Bytes,
                            self.metadata_bytes as u128 + next.metadata(rows + 1)? as u128,
                            16 * 1024 * 1024,
                        ));
                    }
                    let backing = next.capacity(rows + 1, self.fixed_capacity)?;
                    if backing > MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES
                        || backing > permit.retained_bytes()
                    {
                        if rows == 0 {
                            return Err(statistics_extent(
                                "statistics artifact backing",
                                backing as u128,
                                MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES
                                    .min(permit.retained_bytes()),
                            ));
                        }
                        break;
                    }
                    sizes = next;
                    rows += 1;
                }
                // Every capacity, fixed owner and simultaneous temporary is known
                // before any MutableBuffer can grow. No candidate/probe batch.
                self.workspace = Some(Workspace::new(
                    self.cursor,
                    rows,
                    sizes,
                    permit.generation(),
                ));
                return Ok(RootStep::Pending(RootPending::Runnable));
            }
            let workspace = self.workspace.as_mut().unwrap();
            if workspace.generation != permit.generation() {
                return Err(statistics_contract(
                    "statistics continuation changed its original grant",
                ));
            }
            if workspace.row < workspace.rows {
                let (examined, work) = workspace.advance(input, &self.definition)?;
                debug_assert!(examined <= BYTE_QUANTUM && work <= WORK_QUANTUM);
                // Final offset/array validation gets its own bounded step, even
                // when this copy used the entire byte quantum.
                return Ok(RootStep::Pending(RootPending::Runnable));
            }
            let workspace = self.workspace.take().unwrap();
            let rows = workspace.rows;
            let metadata = workspace.sizes.metadata(rows)?;
            let chunk = workspace.finish(self.output.as_ref().ok_or_else(|| {
                statistics_contract("statistics output schema has not been prepared")
            })?)?;
            self.cursor += rows;
            self.metadata_bytes += metadata;
            if self.cursor == input.len() * self.definition.mappings.len() {
                drop(self.input.take());
                self.cursor = 0;
            }
            Ok(RootStep::Complete(StepResult::new(
                Some(chunk),
                self.data_next(),
                rows as u64,
            )))
        })()
    }
}
impl StepOperator for StatisticsMaterializer {
    fn initial_step(&self) -> NextStep {
        self.next.clone()
    }
    fn try_push(&mut self, ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        if let Some(failure) = self.failure.clone().or_else(|| ctx.checkpoint().err()) {
            return InputResult::Rejected { input, failure };
        }
        if self.finishing || matches!(self.next, NextStep::Finished) {
            return InputResult::Rejected {
                input,
                failure: crate::runtime::task::ExecutionFailure::from_domain(
                    StatisticsStepFailure::InputAfterFinish,
                ),
            };
        }
        if !matches!(self.next, NextStep::NeedInput) {
            return InputResult::Deferred {
                input,
                next: AdmissionNext::ResumeExisting,
            };
        }
        let result = self.receiver.try_accept(ctx, input, &StatisticsInputPolicy);
        if matches!(result, InputResult::Accepted(_)) {
            self.next = NextStep::Runnable;
        }
        result
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        ctx.checkpoint()?;
        if self.input.is_none() && !self.receiver.is_occupied() {
            self.next = self.data_next();
            return Ok(StepResult::new(None, self.next.clone(), 0));
        }
        Err(self.fail(
            ctx,
            crate::runtime::task::ExecutionFailure::from_domain(
                StatisticsStepFailure::MissingRootGrant,
            ),
        ))
    }
    fn drive_with_root_input(
        &mut self,
        ctx: &mut DriverStep<'_>,
        permit: &RootInputPermit,
    ) -> ExecutionResult<RootStep> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        ctx.checkpoint()?;
        match self.receiver.prepare(ctx, &StatisticsInputPolicy) {
            Ok(ReceiverPreparation::Ready(input)) => {
                // Validation borrows the prepared payload; a returned failure is
                // reported while this owner still retains that payload.
                if let Err(error) = ctx
                    .perform(crate::runtime::task::PipelineOperation::Push, |_| {
                        self.validate_input(input.chunk())
                    })
                {
                    return Err(self.fail(ctx, error));
                }
                let chunk = input.into_uncovered_chunk()?;
                self.cursor = 0;
                if !chunk.is_empty() {
                    self.input = Some(chunk);
                }
            }
            Ok(ReceiverPreparation::Pending(next)) => {
                self.next = next.clone();
                return Ok(RootStep::Pending(match next {
                    NextStep::Wait(wait) => RootPending::Wait(wait),
                    NextStep::Yield => RootPending::Yield,
                    _ => RootPending::Runnable,
                }));
            }
            Err(error) => return Err(self.fail(ctx, error)),
            Ok(ReceiverPreparation::Empty) => {}
        }
        let result = ctx.perform(crate::runtime::task::PipelineOperation::Pull, |_| {
            self.materialize_root(permit)
        });
        match result {
            Ok(step) => {
                self.next = match &step {
                    RootStep::Complete(step) => step.next.clone(),
                    RootStep::Pending(pending) => pending.next(),
                };
                Ok(step)
            }
            Err(error) => Err(self.fail(ctx, error)),
        }
    }
    fn release_root_workspace(&mut self) {
        drop(self.workspace.take());
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<()> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        ctx.checkpoint()?;
        self.finishing = true;
        if matches!(self.next, NextStep::NeedInput) {
            self.next = NextStep::Runnable;
        }
        Ok(())
    }
}

fn body_array(input: &Chunk, index: usize) -> ExecutionResult<&BinaryArray> {
    input
        .record_batch()
        .columns()
        .get(index)
        .ok_or_else(|| statistics_contract("statistics body ordinal is absent"))?
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| {
            statistics_contract("statistics aggregate must produce an exact BinaryArray")
        })
}
fn record<'a>(
    input: &'a Chunk,
    definition: &'a Definition,
    flat: usize,
) -> ExecutionResult<(&'a [i32], &'a str, &'a [u8])> {
    let mapping = &definition.mappings[flat / input.len()];
    let row = flat % input.len();
    let array = body_array(input, definition.input_ordinals[flat / input.len()])?;
    if array.is_null(row) {
        return Err(statistics_contract(
            "statistics aggregate produced a null body",
        ));
    }
    let UnpivotConstant::Int32List(ids) = &mapping.constants[0] else {
        unreachable!()
    };
    let UnpivotConstant::Scalar { expr_id, .. } = mapping.constants[1] else {
        unreachable!()
    };
    let Some(blob) = definition.source.blob(expr_id) else {
        unreachable!()
    };
    Ok((ids, blob, array.value(row)))
}
#[derive(Clone, Copy, Default)]
struct Sizes {
    ids: usize,
    blob: usize,
    body: usize,
}
impl Sizes {
    fn metadata(self, rows: usize) -> ExecutionResult<usize> {
        rows.checked_mul(24)
            .and_then(|n| n.checked_add(self.ids.checked_mul(4)?))
            .and_then(|n| n.checked_add(self.blob))
            .ok_or_else(|| statistics_contract("statistics metadata size overflow"))
    }
    fn add(self, ids: usize, blob: usize, body: usize) -> ExecutionResult<Self> {
        Ok(Self {
            ids: self
                .ids
                .checked_add(ids)
                .ok_or_else(|| statistics_contract("statistics ID size overflow"))?,
            blob: self
                .blob
                .checked_add(blob)
                .ok_or_else(|| statistics_contract("statistics label size overflow"))?,
            body: self
                .body
                .checked_add(body)
                .ok_or_else(|| statistics_contract("statistics body size overflow"))?,
        })
    }
    fn capacity(self, rows: usize, fixed: usize) -> ExecutionResult<usize> {
        let offsets = round64(
            (rows + 1)
                .checked_mul(4)
                .ok_or_else(|| statistics_contract("statistics offset overflow"))?,
        )?;
        fixed
            .checked_add(
                offsets
                    .checked_mul(4)
                    .ok_or_else(|| statistics_contract("statistics offsets capacity overflow"))?,
            )
            .and_then(|n| n.checked_add(round64(self.ids.checked_mul(4)?).ok()?))
            .and_then(|n| n.checked_add(round64(self.blob).ok()?))
            .and_then(|n| n.checked_add(round64(self.body).ok()?))
            .and_then(|n| n.checked_add(2 * 64))
            .ok_or_else(|| statistics_contract("statistics backing capacity overflow"))
    }
}
fn round64(bytes: usize) -> ExecutionResult<usize> {
    bytes
        .checked_add(63)
        .map(|n| n & !63)
        .ok_or_else(|| statistics_contract("statistics alignment capacity overflow"))
}
struct Workspace {
    start: usize,
    rows: usize,
    sizes: Sizes,
    generation: u64,
    row: usize,
    phase: u8,
    offset: usize,
    ids_offsets: MutableBuffer,
    ids: MutableBuffer,
    blob_offsets: MutableBuffer,
    blob: MutableBuffer,
    body_offsets: MutableBuffer,
    body: MutableBuffer,
    map_offsets: MutableBuffer,
}
impl Workspace {
    fn new(start: usize, rows: usize, sizes: Sizes, generation: u64) -> Self {
        let offsets = || {
            let mut b = MutableBuffer::with_capacity(4 * (rows + 1));
            b.push(0i32);
            b
        };
        Self {
            start,
            rows,
            sizes,
            generation,
            row: 0,
            phase: 0,
            offset: 0,
            ids_offsets: offsets(),
            ids: MutableBuffer::with_capacity(4 * sizes.ids),
            blob_offsets: offsets(),
            blob: MutableBuffer::with_capacity(sizes.blob),
            body_offsets: offsets(),
            body: MutableBuffer::with_capacity(sizes.body),
            map_offsets: offsets(),
        }
    }
    fn advance(
        &mut self,
        input: &Chunk,
        definition: &Definition,
    ) -> ExecutionResult<(usize, usize)> {
        let mut examined = 0;
        let mut work = 0;
        // 64 bytes cover record lookup/source offsets and four output offsets;
        // eight work units cover fixed carrier/slot/constant lookups and writes.
        while self.row < self.rows && work + 8 <= WORK_QUANTUM && examined + 64 <= BYTE_QUANTUM {
            let (ids, blob, body) = record(input, definition, self.start + self.row)?;
            work += 8;
            examined += 64;
            let left = (BYTE_QUANTUM - examined) / 2;
            let copied = match self.phase {
                0 => {
                    let count = (left / 4).min(ids.len() - self.offset);
                    self.ids
                        .extend_from_slice(&ids[self.offset..self.offset + count]);
                    self.offset += count;
                    count * 4
                }
                1 => {
                    let count = left.min(blob.len() - self.offset);
                    self.blob
                        .extend_from_slice(&blob.as_bytes()[self.offset..self.offset + count]);
                    self.offset += count;
                    count
                }
                2 => {
                    let count = left.min(body.len() - self.offset);
                    self.body
                        .extend_from_slice(&body[self.offset..self.offset + count]);
                    self.offset += count;
                    count
                }
                _ => unreachable!(),
            };
            examined += 2 * copied;
            let len = match self.phase {
                0 => ids.len(),
                1 => blob.len(),
                _ => body.len(),
            };
            if self.offset == len {
                self.phase += 1;
                self.offset = 0;
                if self.phase == 3 {
                    self.ids_offsets.push((self.ids.len() / 4) as i32);
                    self.blob_offsets.push(self.blob.len() as i32);
                    self.body_offsets.push(self.body.len() as i32);
                    self.map_offsets.push(0i32);
                    self.row += 1;
                    self.phase = 0;
                }
            }
            if copied == 0 && self.offset != len {
                break;
            }
        }
        Ok((examined, work))
    }
    fn finish(self, schema: &ChunkSchemaRef) -> ExecutionResult<Chunk> {
        let offsets = |b: MutableBuffer| OffsetBuffer::new(ScalarBuffer::from(Buffer::from(b)));
        let DataType::List(item) = schema.slots()[0].field().data_type() else {
            unreachable!()
        };
        let DataType::Map(entries_field, false) = schema.slots()[3].field().data_type() else {
            unreachable!()
        };
        let DataType::Struct(entry_fields) = entries_field.data_type() else {
            unreachable!()
        };
        let ids: ArrayRef = Arc::new(Int32Array::new(
            ScalarBuffer::from(Buffer::from(self.ids)),
            None,
        ));
        let fields: ArrayRef = Arc::new(
            ListArray::try_new(item.clone(), offsets(self.ids_offsets), ids, None)
                .map_err(|source| statistics_arrow("statistics input_fields list", source))?,
        );
        // SAFETY: each source is an immutable Rust str; its bytes are copied
        // unchanged. Offsets are appended only after that whole str, start at
        // zero, are monotone, and end exactly at this preallocated buffer len.
        // Revalidating the entire concatenation would defeat CPU continuation.
        let labels: ArrayRef = Arc::new(unsafe {
            StringArray::new_unchecked(offsets(self.blob_offsets), Buffer::from(self.blob), None)
        });
        let body: ArrayRef = Arc::new(BinaryArray::new(
            offsets(self.body_offsets),
            Buffer::from(self.body),
            None,
        ));
        let empty_utf8 = || {
            let mut zero = MutableBuffer::with_capacity(4);
            zero.push(0i32);
            Arc::new(StringArray::new(
                offsets(zero),
                Buffer::from(MutableBuffer::with_capacity(0)),
                None,
            )) as ArrayRef
        };
        let entries =
            StructArray::try_new(entry_fields.clone(), vec![empty_utf8(), empty_utf8()], None)
                .map_err(|source| statistics_arrow("statistics properties entries", source))?;
        let properties: ArrayRef = Arc::new(
            MapArray::try_new(
                entries_field.clone(),
                offsets(self.map_offsets),
                entries,
                None,
                false,
            )
            .map_err(|source| statistics_arrow("statistics properties map", source))?,
        );
        let batch = RecordBatch::try_new(
            schema.arrow_schema_ref(),
            vec![fields, labels, body, properties],
        )
        .map_err(crate::exec::chunk::ChunkConstructionFailure::record_batch)?;
        Ok(Chunk::try_new_with_chunk_schema(batch, schema.clone())?)
    }
}

#[derive(Debug)]
enum StatisticsFailure {
    Arrow {
        operation: &'static str,
        source: arrow::error::ArrowError,
    },
    Contract(novarocks_failure_types::BoundedDetail),
    Limit {
        label: &'static str,
        dimension: novarocks_failure_types::ResourceDimension,
        requested: u128,
        limit: usize,
    },
    ArtifactExtent {
        label: &'static str,
        required: u128,
        limit: usize,
    },
}
impl std::fmt::Display for StatisticsFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Arrow { operation, source } => write!(f, "{operation}: {source}"),
            Self::Contract(detail) => detail.fmt(f),
            Self::Limit {
                label,
                requested,
                limit,
                ..
            } => write!(
                f,
                "{label} requested extent {requested} exceeds its limit {limit}"
            ),
            Self::ArtifactExtent {
                label,
                required,
                limit,
            } => write!(
                f,
                "{label} extent {required} exceeds its minimum-unit limit {limit}"
            ),
        }
    }
}
impl std::error::Error for StatisticsFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Arrow { source, .. } => Some(source),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for StatisticsFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::*;
        match self {
            Self::Arrow { source, .. } => {
                let (class, reason) = if matches!(source, arrow::error::ArrowError::MemoryError(_))
                {
                    (
                        FailureClass::Resource,
                        ExecutionReason::StatisticsArrowAllocation,
                    )
                } else {
                    (
                        FailureClass::Invariant,
                        ExecutionReason::StatisticsArrowContract,
                    )
                };
                FailureFact::new(class, reason.reason())
            }
            Self::Contract(_) => FailureFact::new(
                FailureClass::Invariant,
                ExecutionReason::StatisticsContract.reason(),
            ),
            Self::Limit {
                dimension,
                requested,
                limit,
                ..
            } => FailureFact::new(
                FailureClass::Resource,
                ExecutionReason::StatisticsResultLimit.reason(),
            )
            .with_resource(ResourceFacts {
                request_scope: Some(ResourceScope::Operator),
                constraint_scope: Some(ResourceScope::Operator),
                dimension: *dimension,
                requested: u64::try_from(*requested).ok(),
                required_growth: None,
                limit: u64::try_from(*limit).ok(),
                live: None,
                committed: None,
            }),
            Self::ArtifactExtent {
                required, limit, ..
            } => FailureFact::new(
                FailureClass::Representation,
                ExecutionReason::StatisticsArtifactExtent.reason(),
            )
            .with_representation(RepresentationFacts {
                boundary: RepresentationBoundary::MinimumUnit,
                layout: RepresentationLayout {
                    domain: domain::EXECUTION,
                    code: ExecutionReason::StatisticsArtifactExtent.code(),
                },
                required: u64::try_from(*required).ok(),
                extent_limit: u64::try_from(*limit).ok(),
                representable_prefix: None,
            }),
        }
    }
}
fn statistics_arrow(operation: &'static str, source: arrow::error::ArrowError) -> ExecutionFailure {
    ExecutionFailure::from_domain(StatisticsFailure::Arrow { operation, source })
}
fn statistics_contract(detail: impl std::fmt::Display) -> ExecutionFailure {
    ExecutionFailure::from_domain(StatisticsFailure::Contract(
        novarocks_failure_types::BoundedDetail::truncating_display(detail),
    ))
}
fn statistics_limit(
    label: &'static str,
    dimension: novarocks_failure_types::ResourceDimension,
    requested: u128,
    limit: usize,
) -> ExecutionFailure {
    ExecutionFailure::from_domain(StatisticsFailure::Limit {
        label,
        dimension,
        requested,
        limit,
    })
}
fn statistics_extent(label: &'static str, required: u128, limit: usize) -> ExecutionFailure {
    ExecutionFailure::from_domain(StatisticsFailure::ArtifactExtent {
        label,
        required,
        limit,
    })
}
#[cfg(test)]
mod tests;
