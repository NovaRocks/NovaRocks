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
//! Preparation-bound exchange units. Task identity and delivery remain with
//! the original registry, stream owner and unit-ingress claim.

use super::*;
use crate::exec::pipeline::operator::{
    ConstructionFailure, InputConstructionFactory, InputConstructionOwner,
};
use novarocks_arrow_batch_codec::record_geometry::{GeometryError, GeometryProfile, GeometryWork};
use novarocks_arrow_batch_codec::{
    BatchRecipe, CodecError, DecodeKind, NominalBinaryCellObserver, NominalBinaryValue,
    RecipeField, RepresentationPolicy, UnitObserver, visit_nominal_binary_cells,
};
use novarocks_type_contract::{
    CompileControlError, FunctionValueType, NumberRef, ValueSchemaCreation,
    ValueTypeStorageLifetime, dictionary_value_layout,
};
use std::alloc::Layout;

use crate::runtime::work_backing_retirement::WorkBackingRetirementPublisher;

#[path = "unit_funding.rs"]
mod funding;
#[path = "ipc_body_retirement.rs"]
mod ipc_body_retirement;
#[path = "fixed_decode_bound.rs"]
mod read_ahead_bound;
#[path = "online_window.rs"]
mod window;

#[cfg(test)]
#[path = "online_unit_tests.rs"]
mod tests;

use ipc_body_retirement::IpcBodyRetirement;

pub(crate) use funding::{
    ExchangeConstructionFunding, ExchangeConstructionRefinement, ExchangeFundingUnavailable,
    ExchangeSplitBudget, ExchangeSplitFunding, ExchangeStreamFunding, ExchangeWireFunding,
    RetainedExchangeUnit,
};

pub(crate) struct ExchangeRecipe {
    pub(super) value: BatchRecipe,
    storage: ValueTypeStorageLifetime,
    declarations: Vec<FunctionValueType>,
    read_ahead: Option<read_ahead_bound::ReadAheadBound>,
}

impl ExchangeRecipe {
    /// Optional decode funding derived without reading
    /// wire contents. Unknown layouts keep the ordinary first-unit path.
    #[cfg(test)]
    pub(crate) fn decode_bound_for_test(&self, wire_bytes: u64) -> Option<usize> {
        Some(
            self.read_ahead?
                .decode_peaks(self.value.schema(), wire_bytes)?
                .maximum,
        )
    }

    pub(crate) fn proves_ordered_prefix(&self) -> bool {
        self.read_ahead
            .is_some_and(read_ahead_bound::ReadAheadBound::proves_ordered_prefix)
    }

    pub(crate) fn read_ahead(
        &self,
        wire_bytes: u64,
        policy: novarocks_spi::connector::ScanOutputPolicy,
    ) -> Option<(usize, ExchangeSplitBudget)> {
        let bound = self.read_ahead?;
        let peaks = bound.decode_peaks(self.value.schema(), wire_bytes)?;
        let mut split = bound.split_budget(wire_bytes, policy)?;
        split.dictionary_sizing_overlap = peaks
            .dictionary
            .map(|dictionary| (peaks.maximum - dictionary).min(split.sizing_bytes));
        Some((peaks.maximum, split))
    }

    pub(super) fn aligned_view_peak(&self, prefix: &[u8], wire_bytes: usize) -> Option<usize> {
        let body = novarocks_arrow_batch_codec::aligned_flat_view_body_bytes(
            &self.value,
            prefix,
            wire_bytes,
        )?;
        self.read_ahead?
            .aligned_view_peak(self.value.schema(), body)
    }

    #[cfg(test)]
    fn can_deliver_as_complete_chunk(
        &self,
        wire_bytes: u64,
        policy: novarocks_spi::connector::ScanOutputPolicy,
    ) -> bool {
        self.read_ahead(wire_bytes, policy)
            .is_some_and(|(_, split)| split.windows == 0)
    }
}

impl NominalBinaryCellObserver for UnitConstruction<'_> {
    type Error = ExchangeFailure;

    fn step(&mut self) -> Result<(), Self::Error> {
        UnitObserver::checkpoint(self)
    }

    fn value(&mut self, value: NominalBinaryValue<'_>) -> Result<(), Self::Error> {
        match value {
            NominalBinaryValue::Json(bytes) => {
                novarocks_functions::json_value::Node::from_root(bytes)
                    .map(|_| ())
                    .map_err(|cause| failure::metadata("decode JSON value", cause))
            }
            NominalBinaryValue::Number(bytes) => NumberRef::decode(bytes)
                .map(|_| ())
                .map_err(|cause| failure::metadata("decode NUMBER value", cause)),
        }
    }
}

fn codec_error(
    error: CodecError<ExchangeFailure>,
    operation: failure::ArrowOperation,
) -> ExchangeFailure {
    match error {
        CodecError::Observer(error) => error,
        CodecError::Invalid(detail) => {
            tracing::warn!(
                operation = ?operation,
                detail,
                "exchange Arrow unit rejected"
            );
            failure::payload(detail)
        }
        CodecError::ValueType(error) => error.into(),
        CodecError::Arrow(error) => failure::arrow(operation, error),
        CodecError::Metadata(error) => failure::metadata("verify Arrow unit message", error),
        CodecError::Allocation(error) => failure::allocation(error),
        CodecError::Layout(error) => error.into(),
        CodecError::Carrier(error) => {
            ExchangeFailure::Execution(novarocks_functions::KernelFailure::from(error).into())
        }
        CodecError::Construction(novarocks_type_contract::ControlResourceError::Control(error)) => {
            error.into()
        }
        CodecError::Construction(novarocks_type_contract::ControlResourceError::SourceModel(
            detail,
        )) => ConstructionFailure::InvalidSource(detail.into()).into(),
    }
}

impl From<GeometryError> for ExchangeFailure {
    fn from(error: GeometryError) -> Self {
        match error {
            GeometryError::InvalidShape(detail) => {
                tracing::warn!(
                    operation = "decode_geometry",
                    detail,
                    "exchange Arrow unit rejected"
                );
                failure::payload(detail)
            }
            GeometryError::ResourceExhausted => {
                ConstructionFailure::Control(CompileControlError::ResourceExhausted).into()
            }
        }
    }
}
impl From<CompileControlError> for ExchangeFailure {
    fn from(error: CompileControlError) -> Self {
        ConstructionFailure::Control(error).into()
    }
}

fn construction_error(
    error: novarocks_functions::arrow_ipc_construction::IpcConstructionError<ConstructionFailure>,
) -> ExchangeFailure {
    use novarocks_functions::arrow_ipc_construction::{IpcConstructionError, IpcGeometryError};
    match error {
        IpcConstructionError::Creator(error) => error.into(),
        IpcConstructionError::Control(error) => ExchangeFailure::Execution(error.into()),
        IpcConstructionError::Shape(error) => error.into(),
        IpcConstructionError::Geometry(IpcGeometryError::Overflow)
        | IpcConstructionError::HashMap(
            novarocks_type_contract::owned_resources::hashmap::HashMapResourceError::Arithmetic(_),
        ) => {
            novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic.into()
        }
        IpcConstructionError::Geometry(IpcGeometryError::SourceModel) => {
            ConstructionFailure::InvalidSource(
                "exchange Arrow unit construction source model differs".into(),
            )
            .into()
        }
        IpcConstructionError::HashMap(
            novarocks_type_contract::owned_resources::hashmap::HashMapResourceError::SourceModel(
                detail,
            ),
        ) => ConstructionFailure::InvalidSource(detail.into()).into(),
    }
}

struct GeometryObserver<'a>(&'a dyn InputConstructionOwner);
impl GeometryWork for GeometryObserver<'_> {
    type Error = ExchangeFailure;
    fn has_admission(&self) -> bool {
        true
    }
    fn step(&mut self) -> Result<(), Self::Error> {
        observe_work(self.0)
    }
    fn flush(&mut self) -> Result<(), Self::Error> {
        observe_work(self.0)
    }
    fn geometry_request(&mut self, layout: Layout, construction: bool) -> Result<(), Self::Error> {
        if construction {
            self.0.request(layout)?;
        }
        Ok(())
    }
    fn source_work(&mut self) -> Result<(), Self::Error> {
        observe_work(self.0)
    }
    fn validate_root(&mut self, field: &arrow::datatypes::Field) -> Result<(), Self::Error> {
        observe_work(self.0)?;
        novarocks_type_contract::validate_arrow_layout_structure_with_profile_observed(
            field.data_type(),
            novarocks_type_contract::ArrowTypeProfile::Value,
            |_| observe_work(self.0),
        )?;
        Ok(())
    }
}
fn observe_work(owner: &dyn InputConstructionOwner) -> Result<(), ExchangeFailure> {
    owner.observe(
        0,
        &[],
        crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork { units: 1 },
    )?;
    Ok(())
}

/// The original constructor still owns resource observations. This wrapper
/// supplies the consuming driver's stop check during the same operations.
struct DecodeConstruction<'a> {
    owner: Box<dyn InputConstructionOwner>,
    control: Option<&'a dyn novarocks_functions::KernelEvaluationControl>,
}

impl DecodeConstruction<'_> {
    fn checkpoint(&self) -> Result<(), ConstructionFailure> {
        if let Some(control) = self.control {
            control
                .checkpoint(0)
                .map_err(crate::runtime::task::ExecutionFailure::from)?;
        }
        Ok(())
    }
}

impl InputConstructionOwner for DecodeConstruction<'_> {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        self.owner.storage_lifetime()
    }

    fn request(&self, layout: Layout) -> Result<(), ConstructionFailure> {
        self.checkpoint()?;
        self.owner.request(layout)
    }

    fn observe_opaque_upper_bound(&self, bytes: usize) -> Result<(), ConstructionFailure> {
        self.checkpoint()?;
        self.owner.observe_opaque_upper_bound(bytes)
    }

    fn observe(
        &self,
        occurrence: usize,
        path: &[crate::exec::chunk::ArrayPathStep],
        step: crate::exec::chunk::ArrayNormalizationStep<'_>,
    ) -> Result<(), ConstructionFailure> {
        self.checkpoint()?;
        self.owner.observe(occurrence, path, step)
    }
}

struct UnitConstruction<'a> {
    schema: &'a dyn InputConstructionOwner,
    constructing_schema: bool,
    retained: &'a dyn InputConstructionOwner,
    temporary: &'a dyn InputConstructionOwner,
    control: Option<&'a dyn novarocks_functions::KernelEvaluationControl>,
    ordinary_work: Option<&'a novarocks_memory::Account>,
    body_retirement: Option<IpcBodyRetirement<'a>>,
    #[cfg(novarocks_dev_controls)]
    body_copied_bytes: usize,
}

impl UnitConstruction<'_> {
    fn observe_arrow_arrays(
        &self,
        describe: impl FnOnce(
            &mut novarocks_arrow_batch_codec::construction::ReaderArrayStructureObserver<
                '_,
                ExchangeFailure,
            >,
        ) -> Result<
            (),
            novarocks_arrow_batch_codec::construction::ReaderStructureFailure<ExchangeFailure>,
        >,
    ) -> Result<(), ExchangeFailure> {
        use novarocks_arrow_batch_codec::construction::{
            ReaderArrayHeaderClass, ReaderArrayStructureObserver,
        };
        let mut request = |layout, class| -> Result<(), ExchangeFailure> {
            match class {
                ReaderArrayHeaderClass::Retained => self.retained.request(layout)?,
                ReaderArrayHeaderClass::Temporary => self.temporary.request(layout)?,
            }
            Ok(())
        };
        let mut opaque = |bytes, class| -> Result<(), ExchangeFailure> {
            match class {
                ReaderArrayHeaderClass::Retained => {
                    self.retained.observe_opaque_upper_bound(bytes)?
                }
                ReaderArrayHeaderClass::Temporary => {
                    self.temporary.observe_opaque_upper_bound(bytes)?
                }
            }
            Ok(())
        };
        let mut work = || observe_work(self.temporary);
        describe(&mut ReaderArrayStructureObserver {
            request: &mut request,
            opaque: &mut opaque,
            work: &mut work,
        })
        .map_err(super::reader_structure::model_error)
    }

    fn check_actual_backing(&self) -> Result<(), ExchangeFailure> {
        if let Some(work) = self.ordinary_work {
            work.check_work_publication()
                .map_err(funding::capacity_failure)?;
        }
        Ok(())
    }

    fn copy_body_with_prefix(
        &mut self,
        body: &[u8],
        prefix: usize,
    ) -> Result<arrow::buffer::Buffer, ExchangeFailure> {
        use novarocks_type_contract::owned_resources::layout::LayoutResourceError;
        let length = body
            .len()
            .checked_add(prefix)
            .ok_or(LayoutResourceError::Arithmetic)?;
        let rounded = length
            .checked_next_multiple_of(64)
            .ok_or(LayoutResourceError::Arithmetic)?;
        if rounded != 0 {
            self.retained
                .request(Layout::from_size_align(rounded, arrow::alloc::ALIGNMENT).map_err(
                    |_| {
                        novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic
                    },
                )?)?;
        }
        self.retained.observe_opaque_upper_bound(
            novarocks_arrow_batch_codec::construction::original_reader_buffer_header_upper_bound()?,
        )?;
        // This is the same aligned payload allocation as from_slice_ref,
        // with the allocation refusal kept on the original Resource path.
        let mut output =
            arrow::buffer::MutableBuffer::try_with_capacity(length).map_err(|cause| {
                failure::arrow(
                    failure::ArrowOperation::Decode,
                    arrow::error::ArrowError::MemoryError(cause.to_string()),
                )
            })?;
        output.resize(prefix, 0);
        output.extend_from_slice(body);
        #[cfg(novarocks_dev_controls)]
        {
            self.body_copied_bytes += body.len();
        }
        let output: arrow::buffer::Buffer = match self
            .body_retirement
            .and_then(|custody| custody.for_capacity(rounded))
        {
            Some(custody) => {
                self.retained
                    .request(ipc_body_retirement::retirement_header_layout()?)?;
                self.retained.observe_opaque_upper_bound(
                    novarocks_arrow_batch_codec::construction::original_reader_buffer_header_upper_bound()?,
                )?;
                custody.retain(output)
            }
            None => output.into(),
        };
        self.checkpoint()?;
        self.check_actual_backing()?;
        Ok(output.slice(prefix))
    }
}
impl UnitObserver for UnitConstruction<'_> {
    type Error = ExchangeFailure;
    fn checkpoint(&mut self) -> Result<(), Self::Error> {
        if let Some(control) = self.control {
            control
                .checkpoint(0)
                .map_err(|error| ExchangeFailure::Execution(error.into()))?;
        }
        observe_work(self.temporary)
    }
    fn before_allocation(&mut self, layout: Layout) -> Result<(), Self::Error> {
        if self.constructing_schema {
            self.schema.request(layout)?;
        } else {
            self.retained.request(layout)?;
        }
        Ok(())
    }
    fn before_metadata_verification(&mut self, metadata: &[u8]) -> Result<(), Self::Error> {
        self.constructing_schema = false;
        self.temporary.observe(
            0,
            &[],
            crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork {
                units: metadata.len(),
            },
        )?;
        self.checkpoint()?;
        self.check_actual_backing()
    }
    fn copy_body(&mut self, body: &[u8]) -> Result<arrow::buffer::Buffer, Self::Error> {
        self.copy_body_with_prefix(body, 0)
    }
    fn copy_verified_body(
        &mut self,
        body: &[u8],
        schema: &Schema,
        batch: arrow::ipc::RecordBatch<'_>,
        kind: DecodeKind,
    ) -> Result<arrow::buffer::Buffer, Self::Error> {
        let prefix = novarocks_arrow_batch_codec::construction::flat_int64_utf8_body_prefix(
            schema, batch, kind,
        )?;
        self.copy_body_with_prefix(body, prefix)
    }
    fn before_recipe(&mut self, fields: &[RecipeField<'_>]) -> Result<(), Self::Error> {
        self.constructing_schema = true;
        for _ in fields {
            self.checkpoint()?;
        }
        Ok(())
    }
    fn before_unit_recipe(
        &mut self,
        _recipe: &BatchRecipe,
        tags: &[u8],
    ) -> Result<(), Self::Error> {
        self.constructing_schema = true;
        for _ in tags {
            self.checkpoint()?;
        }
        Ok(())
    }
    fn project_carrier(
        &mut self,
        ordinal: usize,
        source: &ArrayRef,
        target: &DataType,
    ) -> Result<ArrayRef, Self::Error> {
        self.constructing_schema = false;
        self.checkpoint()?;
        novarocks_functions::array_projection::rebuild_array_observed(
            source,
            target,
            &mut |step: crate::exec::chunk::ArrayNormalizationStep<'_>| {
                let path = match step {
                    crate::exec::chunk::ArrayNormalizationStep::RebuildArray { path, .. }
                    | crate::exec::chunk::ArrayNormalizationStep::ValueStructure { path, .. } => {
                        path
                    }
                    _ => &[],
                };
                self.retained
                    .observe(ordinal, path, step)
                    .map_err(ExchangeFailure::from)
            },
        )
    }
    fn before_encode_batch(
        &mut self,
        _recipe: &BatchRecipe,
        batch: &RecordBatch,
    ) -> Result<(), Self::Error> {
        self.constructing_schema = false;
        let mut request = |layout| self.retained.request(layout);
        let mut opaque = |bytes| self.retained.observe_opaque_upper_bound(bytes);
        let mut creation =
            ValueSchemaCreation::new(self.retained.storage_lifetime(), &mut request, &mut opaque);
        novarocks_functions::arrow_ipc_construction::observe_unit_batch_construction(
            batch,
            &mut creation,
            self.control.ok_or_else(|| {
                failure::contract("decode-only exchange constructor cannot encode an Arrow unit")
            })?,
        )
        .map_err(construction_error)?;
        Ok(())
    }
    fn before_decode_message(
        &mut self,
        schema: &Schema,
        batch: arrow::ipc::RecordBatch<'_>,
        body: &[u8],
    ) -> Result<(), Self::Error> {
        self.temporary.request(
            Layout::array::<&arrow::datatypes::Field>(schema.fields().len()).map_err(|_| {
                novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic
            })?,
        )?;
        let fields = schema
            .fields()
            .iter()
            .map(|field| field.as_ref())
            .collect::<Vec<_>>();
        let checked = novarocks_arrow_batch_codec::record_geometry::preflight_record_batch(
            batch,
            body,
            &fields,
            None,
            GeometryProfile::Online,
            &mut GeometryObserver(self.temporary),
        )?;
        self.check_actual_backing()?;
        drop(checked);
        Ok(())
    }
    fn before_arrow_decode(
        &mut self,
        schema: &Schema,
        batch: arrow::ipc::RecordBatch<'_>,
        body: &arrow::buffer::Buffer,
        dictionaries: &HashMap<i64, ArrayRef>,
        kind: DecodeKind,
    ) -> Result<(), Self::Error> {
        use novarocks_arrow_batch_codec::construction::ReaderArrayHeaderClass;
        if let DecodeKind::Dictionary { id } = kind
            && !dictionaries.contains_key(&id)
        {
            let bytes = novarocks_type_contract::owned_resources::hashmap::next_insert_allocation_upper_bound_observed::<i64, ArrayRef, ExchangeFailure>(
                dictionaries.len(), dictionaries.capacity(), || observe_work(self.temporary),
            )?;
            if bytes != 0 {
                self.temporary.observe_opaque_upper_bound(bytes)?;
            }
        }
        self.observe_arrow_arrays(|model| match kind {
            DecodeKind::Dictionary { id } => {
                model.dictionary_batch_with_repair_payload(schema, id, batch, body.as_slice())
            }
            DecodeKind::RecordBatch => model.record_batch_with_repair_payload(
                schema,
                batch,
                body.as_slice(),
                ReaderArrayHeaderClass::Retained,
                |id| {
                    observe_work(self.temporary)?;
                    Ok(dictionaries.contains_key(&id))
                },
            ),
        })
    }

    fn before_flat_view_remap(&mut self, schema: &Schema) -> Result<bool, Self::Error> {
        self.observe_arrow_arrays(|model| model.remapped_flat_int64_utf8_view_headers(schema))?;
        Ok(true)
    }
}

pub(crate) fn prepare_recipe(
    schema: &ChunkSchemaRef,
    output_columns: &[SlotId],
    factory: &dyn InputConstructionFactory,
) -> Result<Arc<ExchangeRecipe>, ExchangeFailure> {
    prepare_recipe_with_local_layout(schema, output_columns, schema, factory)
}

pub(super) fn prepare_receiver_recipe(
    wire: &ChunkSchemaRef,
    local: &ChunkSchemaRef,
    factory: &dyn InputConstructionFactory,
) -> Result<Arc<ExchangeRecipe>, ExchangeFailure> {
    prepare_recipe_with_local_layout(wire, &[], local, factory)
}

fn prepare_recipe_with_local_layout(
    schema: &ChunkSchemaRef,
    output_columns: &[SlotId],
    local: &ChunkSchemaRef,
    factory: &dyn InputConstructionFactory,
) -> Result<Arc<ExchangeRecipe>, ExchangeFailure> {
    if !schema.is_typed() {
        return Err(failure::contract(
            "exchange recipe requires the complete frozen value declaration",
        ));
    }
    let owner = factory.begin_typed_construction(schema)?;
    let temporary = factory.begin_typed_construction(schema)?;
    let mut observer = UnitConstruction {
        schema: owner.as_ref(),
        constructing_schema: true,
        retained: owner.as_ref(),
        temporary: temporary.as_ref(),
        control: None,
        ordinary_work: None,
        body_retirement: None,
        #[cfg(novarocks_dev_controls)]
        body_copied_bytes: 0,
    };
    let count = if output_columns.is_empty() {
        schema.slots().len()
    } else {
        output_columns.len()
    };
    observer.before_allocation(Layout::array::<usize>(count).map_err(|_| {
        novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic
    })?)?;
    let mut indices = Vec::with_capacity(count);
    if output_columns.is_empty() {
        indices.extend(0..count);
    } else {
        for id in output_columns {
            observer.checkpoint()?;
            let index = schema
                .slots()
                .iter()
                .position(|slot| slot.slot_id() == *id)
                .ok_or_else(|| {
                    failure::contract("exchange recipe output names an absent frozen slot")
                })?;
            indices.push(index);
        }
    }
    observer.before_allocation(Layout::array::<FunctionValueType>(count).map_err(|_| {
        novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic
    })?)?;
    let mut values = Vec::with_capacity(count);
    for index in &indices {
        let binding = schema.slots()[*index]
            .typed_binding()
            .clone_observed(|| observer.checkpoint())?;
        values.push(FunctionValueType::try_from_typed_binding(binding)?);
    }
    let arrow_schema = schema.arrow_schema_ref();
    observer.before_allocation(Layout::array::<RecipeField<'_>>(count).map_err(|_| {
        novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic
    })?)?;
    let mut fields = Vec::with_capacity(count);
    for (index, value_type) in indices.iter().zip(&values) {
        let field = &arrow_schema.fields()[*index];
        let representation = if dictionary_value_layout(field.data_type()).is_some() {
            RepresentationPolicy::CanonicalOrInt32Utf8Dictionary
        } else {
            RepresentationPolicy::Exact
        };
        fields.push(RecipeField {
            field,
            value_type,
            representation,
            nullability: novarocks_type_contract::CarrierNullabilityPolicy::Permissive,
        });
    }
    let value = BatchRecipe::try_new(&fields, &mut observer)
        .map_err(|error| codec_error(error, failure::ArrowOperation::Construct))?;
    let read_ahead = read_ahead_bound::ReadAheadBound::prepare(&value, local);
    let storage = owner
        .storage_lifetime()
        .retaining_observed(&schema.storage_lifetime(), |layout| owner.request(layout))?;
    owner.request(
        novarocks_type_contract::owned_resources::layout::arc_layout(
            Layout::new::<ExchangeRecipe>(),
        )?,
    )?;
    Ok(Arc::new(ExchangeRecipe {
        value,
        storage,
        declarations: values,
        read_ahead,
    }))
}

pub(crate) fn encode(
    recipe: &ExchangeRecipe,
    chunk: &Chunk,
    factory: &dyn InputConstructionFactory,
    control: &dyn novarocks_functions::KernelEvaluationControl,
) -> Result<Vec<u8>, ExchangeFailure> {
    let retained = factory.begin_input_construction(chunk)?;
    let temporary = factory.begin_input_construction(chunk)?;
    let mut observer = UnitConstruction {
        schema: temporary.as_ref(),
        constructing_schema: false,
        retained: retained.as_ref(),
        temporary: temporary.as_ref(),
        control: Some(control),
        ordinary_work: None,
        body_retirement: None,
        #[cfg(novarocks_dev_controls)]
        body_copied_bytes: 0,
    };
    if recipe.declarations.len() != chunk.chunk_schema().slots().len() {
        return Err(failure::contract(
            "exchange input differs from its prepared output declaration",
        ));
    }
    for (expected, actual) in recipe.declarations.iter().zip(chunk.chunk_schema().slots()) {
        if !expected
            .typed_binding()
            .borrowed()
            .exactly_equals_observed(actual.typed_binding().borrowed(), || observer.checkpoint())?
        {
            return Err(failure::contract(
                "exchange input value declaration differs from its prepared recipe",
            ));
        }
    }
    let projected = window::project_unit_window(
        &recipe.value,
        chunk.record_batch(),
        retained.as_ref(),
        temporary.as_ref(),
        control,
    )?;
    let batch = projected.as_ref().unwrap_or_else(|| chunk.record_batch());
    novarocks_arrow_batch_codec::encode_unit(&recipe.value, batch, &mut observer)
        .map_err(|error| codec_error(error, failure::ArrowOperation::Encode))
}

#[cfg(test)]
pub(crate) fn decode(
    recipe: &ExchangeRecipe,
    bytes: &[u8],
    expected: &ChunkSchemaRef,
    factory: &dyn InputConstructionFactory,
) -> Result<Vec<Chunk>, ExchangeFailure> {
    let chunk = decode_chunk(
        recipe,
        bytes,
        expected,
        factory,
        None,
        DecodeBacking {
            storage: &ValueTypeStorageLifetime::pure(),
            ordinary: None,
            body_retirement: None,
        },
    )?;
    Ok(vec![chunk.chunk])
}

#[derive(Debug)]
pub(super) struct DecodedExchangeUnit {
    pub(super) chunk: Chunk,
    pub(super) split: Option<ExchangeSplitFunding>,
    /// Bytes actually copied into aligned IPC bodies. Arrow repair allocations
    /// and later output construction have separate owners.
    #[cfg(novarocks_dev_controls)]
    pub(super) body_copied_bytes: usize,
}

#[derive(Default)]
pub(super) struct DecoderWork<'a> {
    pub(super) ordinary: Option<&'a novarocks_memory::Account>,
    pub(super) retirement: Option<&'a WorkBackingRetirementPublisher>,
}

struct DecodeBacking<'a> {
    storage: &'a ValueTypeStorageLifetime,
    ordinary: Option<&'a novarocks_memory::Account>,
    body_retirement: Option<IpcBodyRetirement<'a>>,
}

pub(super) fn decode_retained(
    recipe: &ExchangeRecipe,
    wire: &RetainedExchangeUnit,
    expected: &ChunkSchemaRef,
    factory: &dyn InputConstructionFactory,
    control: &dyn novarocks_functions::KernelEvaluationControl,
    funding: Option<ExchangeConstructionFunding>,
    work: DecoderWork<'_>,
) -> Result<DecodedExchangeUnit, ExchangeFailure> {
    if !wire.accepts_decode_funding(funding.as_ref()) {
        return Err(failure::contract(
            "exchange Unit received different construction funding",
        ));
    }
    match funding {
        Some(funding) => {
            let (mut decoded, split) = funding.run(|backing, funded| {
                decode_chunk(
                    recipe,
                    wire.as_slice(),
                    expected,
                    factory,
                    Some(control),
                    DecodeBacking {
                        storage: &backing,
                        ordinary: None,
                        body_retirement: work.retirement.map(|publisher| IpcBodyRetirement {
                            publisher,
                            funded: Some(funded),
                        }),
                    },
                )
            })?;
            decoded.split = split.and_then(|funding| {
                funding.for_decoded_carrier(|| {
                    decoded.chunk.columns().iter().any(|column| {
                        matches!(
                            column.data_type(),
                            arrow::datatypes::DataType::Dictionary(..)
                        )
                    })
                })
            });
            Ok(decoded)
        }
        None => decode_chunk(
            recipe,
            wire.as_slice(),
            expected,
            factory,
            Some(control),
            DecodeBacking {
                storage: &ValueTypeStorageLifetime::pure(),
                ordinary: work.ordinary,
                body_retirement: work.retirement.map(|publisher| IpcBodyRetirement {
                    publisher,
                    funded: None,
                }),
            },
        ),
    }
}

fn decode_chunk(
    recipe: &ExchangeRecipe,
    bytes: &[u8],
    expected: &ChunkSchemaRef,
    factory: &dyn InputConstructionFactory,
    control: Option<&dyn novarocks_functions::KernelEvaluationControl>,
    backing: DecodeBacking<'_>,
) -> Result<DecodedExchangeUnit, ExchangeFailure> {
    let begin = || -> Result<_, ExchangeFailure> {
        if let Some(control) = control {
            control
                .checkpoint(0)
                .map_err(crate::runtime::task::ExecutionFailure::from)?;
        }
        Ok(DecodeConstruction {
            owner: factory.begin_typed_construction(expected)?,
            control,
        })
    };
    let schema = begin()?;
    let retained = begin()?;
    let output = begin()?;
    let temporary = begin()?;
    let mut observer = UnitConstruction {
        schema: &schema,
        constructing_schema: true,
        retained: &retained,
        temporary: &temporary,
        // All owned decode scopes above observe the driver, including
        // nested geometry work and retained array backing traversal.
        control: None,
        ordinary_work: backing.ordinary,
        body_retirement: backing.body_retirement,
        #[cfg(novarocks_dev_controls)]
        body_copied_bytes: 0,
    };
    let batch = novarocks_arrow_batch_codec::decode_unit(&recipe.value, bytes, &mut observer)
        .map_err(|error| codec_error(error, failure::ArrowOperation::Decode))?;
    observer.check_actual_backing()?;
    for (column, declaration) in batch.columns().iter().zip(&recipe.declarations) {
        visit_nominal_binary_cells(column.as_ref(), declaration.value_type(), &mut observer)
            .map_err(|error| codec_error(error, failure::ArrowOperation::Decode))?;
    }
    let body_storage = retained
        .storage_lifetime()
        .retaining_observed(&schema.storage_lifetime(), |layout| {
            retained.request(layout)
        })?
        .retaining_observed(&recipe.storage, |layout| retained.request(layout))?
        .retaining_observed(backing.storage, |layout| retained.request(layout))?;
    // Adopt every actual decoder-produced array before publication. This
    // includes newly aligned/synthetic buffers, not only original body slices.
    output.request(Layout::array::<ArrayRef>(batch.num_columns()).map_err(|_| {
        novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic
    })?)?;
    let mut columns = Vec::with_capacity(batch.num_columns());
    for array in batch.columns() {
        observer.checkpoint()?;
        columns.push(factory.retain_decoded_source(
            Arc::clone(array),
            body_storage.clone(),
            &temporary,
        )?);
        observer.check_actual_backing()?;
    }
    let batch = RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|source| failure::arrow(failure::ArrowOperation::Construct, source))?;
    output.request(
        Layout::array::<SlotId>(expected.slots().len()).map_err(|_| {
            novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic
        })?,
    )?;
    let wire = ExchangeWireMeta {
        slot_ids_by_index: expected.slots().iter().map(|slot| slot.slot_id()).collect(),
    };
    let source = schema
        .storage_lifetime()
        .retaining_observed(&recipe.storage, |layout| schema.request(layout))?;
    let source = source
        .retaining_observed(&output.storage_lifetime(), |layout| schema.request(layout))?
        .retaining_observed(backing.storage, |layout| schema.request(layout))?;
    let chunk = materialize_chunk_for_wire_meta(
        expected,
        batch,
        &wire,
        false,
        DecodeCarrierContract::Exchange,
        &ExchangeHeaderCreation::RuntimeWithSource {
            owner: &output,
            storage: source.clone(),
        },
    )?;
    let chunk = if expected.slots().is_empty() {
        // Count-only output carries rows without retaining a dead array group.
        chunk
    } else {
        chunk.retaining_array_type_storage_observed::<ExchangeFailure>(
            &retained.storage_lifetime(),
            |layout| Ok(output.request(layout)?),
        )?
    };
    observer.checkpoint()?;
    observer.check_actual_backing()?;
    if control.is_none() {
        // The legacy fixture projection still creates a one-item Vec.
        output.request(Layout::new::<Chunk>())?;
    }
    Ok(DecodedExchangeUnit {
        chunk,
        split: None,
        #[cfg(novarocks_dev_controls)]
        body_copied_bytes: observer.body_copied_bytes,
    })
}
