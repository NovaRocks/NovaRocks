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
//! Declared projection materialization shared by the compiled expression owner.
//! Complete bindings, encoding provenance and construction storage stay explicit.

use crate::exec::chunk::{Chunk, ChunkSchema, ChunkSchemaRef, ChunkSlotSchema};
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::task::ExecutionResult;
use arrow::array::{Array, ArrayRef, NullArray};
use arrow::datatypes::DataType;
use novarocks_local_program::SlotId;
use std::sync::Arc;

#[cfg(test)]
fn projected_slot_schema(
    existing: &ChunkSlotSchema,
    slot_id: SlotId,
    data_type: &DataType,
    actual_nullable: bool,
) -> ExecutionResult<ChunkSlotSchema> {
    let derived = if existing.metadata_origins().is_some()
        && crate::exec::chunk::type_compatibility::check_exact(existing.data_type(), data_type)
            .is_ok()
    {
        existing.reconcile_to_carrier(data_type, actual_nullable)?
    } else {
        existing
            .with_type_and_nullable(data_type.clone(), existing.nullable() || actual_nullable)?
    };
    Ok(derived.with_slot_id(slot_id)?)
}

#[cfg(test)]
fn projected_chunk_schema(
    slots: Vec<ChunkSlotSchema>,
    declared: &ChunkSchema,
) -> ExecutionResult<ChunkSchemaRef> {
    let schema = if let Some(source) = declared.schema_metadata_origin() {
        ChunkSchema::try_new_with_derived_schema_metadata(slots, source)?
    } else if let Some(source) = declared.metadata_materializations() {
        ChunkSchema::try_new_with_original_schema_metadata(slots, source)?
    } else {
        ChunkSchema::try_new_with_schema_metadata(
            slots,
            declared.arrow_schema_ref().metadata().clone(),
        )?
    };
    Ok(Arc::new(schema))
}

// Final result identity layouts retain both supported string carriers.
fn is_final_result_string_dictionary(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Dictionary(key, value)
        if key.as_ref() == &DataType::Int32
            && matches!(value.as_ref(), DataType::Utf8 | DataType::LargeUtf8))
}

/// Typed failure retained by the actual compiled final-result validator.
#[derive(Debug)]
struct IdentityInputFailure(novarocks_failure_types::BoundedDetail);
impl std::fmt::Display for IdentityInputFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0.as_str())
    }
}
impl std::error::Error for IdentityInputFailure {}
impl novarocks_failure_types::FailureProjection for IdentityInputFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            crate::runtime::task::ExecutionReason::FinalIdentityInput.reason(),
        )
    }
}
fn identity_input_failure(
    detail: impl std::fmt::Display,
) -> crate::runtime::task::ExecutionFailure {
    crate::runtime::task::ExecutionFailure::from_domain(IdentityInputFailure(
        novarocks_failure_types::BoundedDetail::truncating_display(detail),
    ))
}

pub(crate) fn validate_final_result_identity_input_source(
    chunk: &Chunk,
    output: &ChunkSchema,
    identity_layout: bool,
    pair_count: usize,
    pairs: impl Iterator<Item = ExecutionResult<(SlotId, SlotId)>>,
) -> ExecutionResult<()> {
    use novarocks_scalar_types::NR_LOGICAL_TYPE_KEY;
    use novarocks_scalar_types::ValueLogicalType;

    fn marker(field: &arrow::datatypes::Field) -> ExecutionResult<Option<ValueLogicalType>> {
        let Some(value) = field.metadata().get(NR_LOGICAL_TYPE_KEY) else {
            return Ok(None);
        };
        let value = value.trim();
        for domain in [
            ValueLogicalType::Json,
            ValueLogicalType::Object,
            ValueLogicalType::Percentile,
        ] {
            if value.eq_ignore_ascii_case(domain.metadata_value().expect("nominal domain")) {
                return Ok(Some(domain));
            }
        }
        Err(identity_input_failure(
            "final result input contains an unknown logical domain marker",
        ))
    }

    fn check_field(
        source: &arrow::datatypes::Field,
        target: &arrow::datatypes::Field,
    ) -> ExecutionResult<()> {
        let actual = marker(source)?;
        let expected = marker(target)?;
        if actual.is_some() && actual != expected {
            return Err(identity_input_failure(
                "final result input logical domain differs from output domain",
            ));
        }
        check_type(source.data_type(), target.data_type())
    }

    fn check_type(source: &DataType, target: &DataType) -> ExecutionResult<()> {
        use DataType as D;
        match (source, target) {
            (D::Dictionary(_, values), D::Utf8View)
                if is_final_result_string_dictionary(source) && values.as_ref() == &D::Utf8 =>
            {
                Ok(())
            }
            (D::Dictionary(_, values), D::Utf8 | D::LargeUtf8)
                if is_final_result_string_dictionary(source) && values.as_ref() == target =>
            {
                Ok(())
            }
            (D::List(source), D::List(target)) | (D::LargeList(source), D::LargeList(target)) => {
                check_field(source, target)
            }
            (D::FixedSizeList(source, sw), D::FixedSizeList(target, tw)) if sw == tw => {
                check_field(source, target)
            }
            (D::Map(source, so), D::Map(target, to)) if so == to => check_field(source, target),
            (D::Struct(source), D::Struct(target)) if source.len() == target.len() => {
                for (source, target) in source.iter().zip(target) {
                    check_field(source, target)?;
                }
                Ok(())
            }
            (
                D::List(_) | D::LargeList(_) | D::FixedSizeList(_, _) | D::Map(_, _) | D::Struct(_),
                _,
            )
            | (
                _,
                D::List(_) | D::LargeList(_) | D::FixedSizeList(_, _) | D::Map(_, _) | D::Struct(_),
            ) => Err(identity_input_failure(
                "final result input carrier differs from output carrier",
            )),
            // result descriptors do not admit these opaque recursive carriers.
            (D::Union(_, _) | D::RunEndEncoded(_, _), _)
            | (_, D::Union(_, _) | D::RunEndEncoded(_, _)) => Err(identity_input_failure(
                "final result input carrier differs from output carrier",
            )),
            _ if source == target => Ok(()),
            _ => Err(identity_input_failure(
                "final result input carrier differs from output carrier",
            )),
        }
    }

    fn check_cached(
        source: &novarocks_scalar_types::ValueTypeRef,
        target: &arrow::datatypes::Field,
    ) -> ExecutionResult<()> {
        let actual = source.domain();
        if actual.is_some() && actual != marker(target)? {
            return Err(identity_input_failure(
                "final result input logical domain differs from output domain",
            ));
        }
        if source.child_count() == 0 {
            return Ok(());
        }
        let children: &[std::sync::Arc<arrow::datatypes::Field>] = match target.data_type() {
            DataType::List(child)
            | DataType::LargeList(child)
            | DataType::FixedSizeList(child, _)
                if source.child_count() == 1 =>
            {
                return check_cached(source.child_type_at(0).expect("checked child"), child);
            }
            DataType::Struct(children) if children.len() == source.child_count() => children,
            DataType::Map(entries, _) => {
                let DataType::Struct(children) = entries.data_type() else {
                    return Err(identity_input_failure(
                        "final result input semantic shape differs from output shape",
                    ));
                };
                if children.len() != 2 || source.child_count() != 2 {
                    return Err(identity_input_failure(
                        "final result input semantic shape differs from output shape",
                    ));
                }
                children
            }
            _ => {
                return Err(identity_input_failure(
                    "final result input semantic shape differs from output shape",
                ));
            }
        };
        for (index, target) in children.iter().enumerate() {
            check_cached(source.child_type_at(index).expect("checked child"), target)?;
        }
        Ok(())
    }

    if !identity_layout || pair_count != output.slots().len() {
        return Err(identity_input_failure(
            "final result input validation requires an identity output layout",
        ));
    }
    let batch_schema = chunk.record_batch().schema();
    for (pair, target) in pairs.zip(output.slots()) {
        let (source_slot, output_slot) = pair?;
        if output_slot != target.slot_id() || source_slot != output_slot {
            return Err(identity_input_failure(
                "final result input validation requires exact identity slots",
            ));
        }
        let expected = if target.is_typed() {
            target.field_schema().logical_type()
        } else {
            marker(target.field())?
        };
        if target.field_schema().logical_type() != expected {
            return Err(identity_input_failure(
                "final result output contains conflicting logical domain facts",
            ));
        }
        let index = chunk
            .slot_id_to_index()
            .get(&source_slot)
            .copied()
            .ok_or_else(|| identity_input_failure("final result input source slot is missing"))?;
        let actual_field = batch_schema
            .fields()
            .get(index)
            .ok_or_else(|| identity_input_failure("final result input batch field is missing"))?;
        let actual_slot = chunk
            .chunk_schema()
            .slot(source_slot)
            .ok_or_else(|| identity_input_failure("final result input slot field is missing"))?;
        if target.is_typed() {
            if !actual_slot.is_typed() {
                return Err(identity_input_failure(
                    "typed final result input requires its explicit typed source binding",
                ));
            }
            let actual = novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                actual_slot.typed_binding().clone(),
            )
            .map_err(crate::runtime::task::ExecutionFailure::from_domain)?;
            let expected = novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                target.typed_binding().clone(),
            )
            .map_err(crate::runtime::task::ExecutionFailure::from_domain)?;
            if !actual.fits_value_type(&expected) {
                return Err(identity_input_failure(
                    "typed final result input semantics differ from output semantics",
                ));
            }
            check_type(actual_field.data_type(), target.data_type())?;
            check_type(actual_slot.data_type(), target.data_type())?;
        } else {
            check_field(actual_field, target.field())?;
            check_field(actual_slot.field(), target.field())?;
            check_cached(actual_slot.field_schema().value_type(), target.field())?;
        }
        let array = chunk
            .columns()
            .get(index)
            .ok_or_else(|| identity_input_failure("final result input array is missing"))?;
        check_type(array.data_type(), target.data_type())?;
    }
    Ok(())
}

// Test-only metadata materialization has exact, already produced carriers.
// It does not author a conversion or claim typed compiled input semantics.
#[cfg(test)]
pub(crate) fn materialize_project_output(
    final_columns: Vec<ArrayRef>,
    output_chunk_schema: &ChunkSchema,
    _validate_final_result_input: bool,
) -> ExecutionResult<Chunk> {
    if output_chunk_schema.slot_ids().len() != final_columns.len() {
        return Err(identity_input_failure(format_args!(
            "project output slots mismatch: slots={} columns={}",
            output_chunk_schema.slot_ids().len(),
            final_columns.len()
        )));
    }
    let mut output_columns = Vec::with_capacity(final_columns.len());
    let mut slots = Vec::with_capacity(final_columns.len());
    for (array, slot_id) in final_columns.iter().zip(output_chunk_schema.slot_ids()) {
        let declared = output_chunk_schema.slot(*slot_id).ok_or_else(|| {
            identity_input_failure(format_args!("project output slot {slot_id} is missing"))
        })?;
        if array.data_type() != declared.data_type() {
            return Err(identity_input_failure(
                "metadata project requires its exact declared carrier",
            ));
        }
        slots.push(projected_slot_schema(
            declared,
            *slot_id,
            array.data_type(),
            array.null_count() > 0,
        )?);
        output_columns.push(array.clone());
    }
    let output_chunk_schema = projected_chunk_schema(slots, output_chunk_schema)?;
    Ok(Chunk::try_new_with_columns(
        output_chunk_schema,
        output_columns,
    )?)
}

/// Encoding provenance is signed by the actual producing operation. An array
/// alone cannot establish an original dictionary's occurrence facts.
#[derive(Clone, Copy)]
pub(crate) enum ProjectEncodingSource<'a> {
    Plain,
    ComputedStringDictionary,
    OriginalField(&'a arrow::datatypes::Field),
    FinalResultField(&'a arrow::datatypes::Field),
}

pub(crate) fn project_reserve<T>(
    count: usize,
    owner: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
) -> Result<Vec<T>, crate::exec::pipeline::operator::ConstructionFailure> {
    use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;
    if count != 0 {
        owner.request(
            std::alloc::Layout::array::<T>(count).map_err(|_| LayoutResourceError::Arithmetic)?,
        )?;
    }
    Ok(Vec::with_capacity(count))
}

pub(crate) fn project_field_owned(
    actor: &arrow::datatypes::Field,
    carrier: &DataType,
    name: &str,
    nullable: bool,
    owner: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
) -> Result<arrow::datatypes::FieldRef, crate::exec::pipeline::operator::ConstructionFailure> {
    use crate::exec::pipeline::operator::ConstructionFailure;
    owner.observe(
        0,
        &[],
        crate::exec::chunk::ArrayNormalizationStep::RebuildField {
            source: actor,
            target: carrier,
            name,
        },
    )?;
    #[allow(deprecated)]
    let field = if matches!(carrier, DataType::Dictionary(..)) {
        arrow::datatypes::Field::new_dict(
            name,
            carrier.clone(),
            nullable,
            actor.dict_id().ok_or_else(|| {
                ConstructionFailure::InvalidSource(
                    "project dictionary lacks its actual occurrence ID".into(),
                )
            })?,
            actor.dict_is_ordered().ok_or_else(|| {
                ConstructionFailure::InvalidSource(
                    "project dictionary lacks its actual order declaration".into(),
                )
            })?,
        )
    } else {
        arrow::datatypes::Field::new(name, carrier.clone(), nullable)
    };
    Ok(Arc::new(field))
}

pub(crate) fn project_schema_owned(
    slots: Vec<ChunkSlotSchema>,
    storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    owner: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
) -> Result<ChunkSchemaRef, crate::exec::pipeline::operator::ConstructionFailure> {
    use crate::exec::pipeline::operator::ConstructionFailure;
    use novarocks_scalar_types::owned_resources::layout::arc_layout;
    let schema = ChunkSchema::try_new_typed_observed::<ConstructionFailure>(
        slots,
        storage,
        |layout| owner.request(layout),
        |units| {
            owner.observe(
                0,
                &[],
                crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork { units },
            )
        },
    )?;
    owner.request(arc_layout(std::alloc::Layout::new::<ChunkSchema>())?)?;
    Ok(Arc::new(schema))
}

fn project_binding_fits(
    source: &novarocks_scalar_types::TypedValueBinding,
    target: &novarocks_scalar_types::TypedValueBinding,
    ordinal: usize,
    owner: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
) -> Result<bool, crate::exec::pipeline::operator::ConstructionFailure> {
    use crate::exec::pipeline::operator::ConstructionFailure;
    let work = || {
        owner.observe(
            ordinal,
            &[],
            crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork { units: 1 },
        )
    };
    work()?;
    // Reusing both already validated immutable handles needs no shared-tree
    // walk. Independent owners still receive the complete structural check.
    if source.value_type().shares_storage(target.value_type())
        && source.layout().shares_storage(target.layout())
    {
        return Ok(true);
    }
    let source = novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
        source.clone_observed(work)?,
    )
    .map_err(|source| {
        ConstructionFailure::Source(crate::runtime::task::SharedDomainFailure::new(source))
    })?;
    let target = novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
        target.clone_observed(work)?,
    )
    .map_err(|source| {
        ConstructionFailure::Source(crate::runtime::task::SharedDomainFailure::new(source))
    })?;
    source.fits_physical_binding_observed(&target, work)
}

/// Construct only an explicitly declared port. NULL values never widen its
/// declaration, and representation changes cannot erase nominal children.
pub(crate) fn materialize_project_output_owned<'a>(
    mut columns: Vec<ArrayRef>,
    row_count: usize,
    declared: ChunkSchemaRef,
    mut source_type_at: impl FnMut(
        usize,
    ) -> Result<
        &'a novarocks_scalar_types::TypedValueBinding,
        crate::exec::pipeline::operator::ConstructionFailure,
    >,
    mut encoding_at: impl FnMut(
        usize,
    ) -> Result<
        ProjectEncodingSource<'a>,
        crate::exec::pipeline::operator::ConstructionFailure,
    >,
    storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    owner: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
) -> ExecutionResult<Chunk> {
    use crate::exec::pipeline::operator::ConstructionFailure;
    if !declared.is_typed() || columns.len() != declared.slots().len() {
        return Err(ConstructionFailure::InvalidSource(
            "project requires its complete declared output port".into(),
        )
        .into());
    }
    // Normalization shares clean immutable representations and observes every
    // actual wrapper rebuild. The input Vec itself was covered by its author.
    let mut changed = false;
    for (ordinal, column) in columns.iter_mut().enumerate() {
        if !project_binding_fits(
            source_type_at(ordinal)?,
            declared.slots()[ordinal].typed_binding(),
            ordinal,
            owner,
        )? {
            return Err(ConstructionFailure::InvalidSource(
                "project expression's complete binding differs from its declared output".into(),
            )
            .into());
        }
        *column = crate::exec::chunk::normalize_execution_array_observed::<ConstructionFailure, _>(
            column,
            |step| owner.observe(ordinal, &[], step),
        )?;
        if column.data_type() == &DataType::Null
            && declared.slots()[ordinal].data_type() == &DataType::Null
            && matches!(
                encoding_at(ordinal)?,
                ProjectEncodingSource::Plain | ProjectEncodingSource::FinalResultField(_)
            )
        {
            let value = column.as_any().downcast_ref::<NullArray>().ok_or_else(|| {
                ConstructionFailure::InvalidSource(
                    "project UNKNOWN result has no standard NullArray value".into(),
                )
            })?;
            if value.len() != row_count || column.len() != row_count {
                return Err(ConstructionFailure::InvalidSource(
                    "project UNKNOWN result differs from the declared row count".into(),
                )
                .into());
            }
            let original = column.as_ref();
            if std::ptr::from_ref(original).cast::<()>() != std::ptr::from_ref(value).cast::<()>()
                || std::mem::size_of_val(original) != std::mem::size_of::<NullArray>()
            {
                // UNKNOWN has no payload or nested metadata. Materialize its
                // length under this Project's construction owner before
                // releasing the expression's bufferless custody wrapper.
                use novarocks_scalar_types::owned_resources::layout::arc_layout;
                owner.request(
                    arc_layout(std::alloc::Layout::new::<NullArray>())
                        .map_err(ConstructionFailure::from)?,
                )?;
                *column = Arc::new(NullArray::new(row_count));
                owner.observe(
                    ordinal,
                    &[],
                    crate::exec::chunk::ArrayNormalizationStep::OpaqueOperationFinished,
                )?;
            }
        }
        if column.data_type() != declared.slots()[ordinal].data_type()
            && matches!(encoding_at(ordinal)?, ProjectEncodingSource::Plain)
        {
            *column = novarocks_functions::array_projection::rebuild_array_observed::<
                ConstructionFailure,
                _,
            >(column, declared.slots()[ordinal].data_type(), &mut |step| {
                owner.observe(ordinal, &[], step)
            })?;
        }
        changed |= column.data_type() != declared.slots()[ordinal].data_type();
    }
    let output = if changed {
        let mut slots = project_reserve(columns.len(), owner)?;
        for (ordinal, column) in columns.iter().enumerate() {
            let target = &declared.slots()[ordinal];
            if column.data_type() == target.data_type() {
                slots.push(target.with_slot_id_typed_observed(target.slot_id(), || {
                    owner.observe(
                        ordinal,
                        &[],
                        crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork {
                            units: 1,
                        },
                    )
                })?);
                continue;
            }
            let field = match encoding_at(ordinal)? {
                ProjectEncodingSource::OriginalField(actor)
                | ProjectEncodingSource::FinalResultField(actor) => {
                    if actor.data_type() != column.data_type() {
                        return Err(ConstructionFailure::InvalidSource(
                            "project encoding producer differs from the declared actual field"
                                .into(),
                        )
                        .into());
                    }
                    project_field_owned(
                        actor,
                        column.data_type(),
                        target.name(),
                        target.nullable(),
                        owner,
                    )?
                }
                ProjectEncodingSource::ComputedStringDictionary
                    if is_final_result_string_dictionary(column.data_type()) =>
                {
                    owner.observe(
                        ordinal,
                        &[],
                        crate::exec::chunk::ArrayNormalizationStep::RebuildField {
                            source: target.field(),
                            target: column.data_type(),
                            name: target.name(),
                        },
                    )?;
                    #[allow(deprecated)]
                    let field = arrow::datatypes::Field::new_dict(
                        target.name(),
                        column.data_type().clone(),
                        target.nullable(),
                        i64::from(target.slot_id().0),
                        false,
                    );
                    Arc::new(field)
                }
                ProjectEncodingSource::ComputedStringDictionary => {
                    return Err(ConstructionFailure::InvalidSource(
                        "computed Project dictionary has an unsupported carrier".into(),
                    )
                    .into());
                }
                ProjectEncodingSource::Plain => {
                    return Err(ConstructionFailure::InvalidSource(
                        "project representation change has no explicit encoding producer".into(),
                    )
                    .into());
                }
            };
            slots.push(ChunkSlotSchema::try_new_typed_observed::<
                ConstructionFailure,
                _,
            >(
                target.slot_id(),
                field,
                target.typed_binding().clone(),
                target.unique_id(),
                storage.clone(),
                |step| owner.observe(ordinal, &[], step),
            )?);
        }
        project_schema_owned(slots, storage.clone(), owner)?
    } else {
        declared
    };
    Ok(Chunk::try_new_typed_with_columns_owned_observed::<
        ConstructionFailure,
        _,
    >(output, columns, row_count, storage, |step| {
        owner.observe(0, &[], step)
    })?)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod owned_project_tests {
    use super::*;
    use crate::exec::pipeline::operator::{ConstructionFailure, InputConstructionOwner};
    use arrow::array::{DictionaryArray, Int32Array, StringArray};
    use arrow::datatypes::{Field, Int32Type};
    use novarocks_scalar_types::{
        FunctionValueType, TypedValueBinding, ValueField, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageHold, ValueTypeStorageLifetime,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Release(Arc<AtomicUsize>);
    impl ValueTypeStorageHold for Release {}
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct Owner {
        storage: ValueTypeStorageLifetime,
        requests: AtomicUsize,
        work: AtomicUsize,
        opaque: AtomicUsize,
        work_at_refusal: AtomicUsize,
        refuse: bool,
    }
    impl InputConstructionOwner for Owner {
        fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
            self.storage.clone()
        }
        fn request(&self, _layout: std::alloc::Layout) -> Result<(), ConstructionFailure> {
            self.requests.fetch_add(1, Ordering::SeqCst);
            if self.refuse {
                self.work_at_refusal
                    .store(self.work.load(Ordering::SeqCst), Ordering::SeqCst);
                return Err(ConstructionFailure::from(
                    crate::runtime::task::ExecutionFailure::from(
                        novarocks_functions::KernelFailure::DeadlineExceeded,
                    ),
                ));
            }
            Ok(())
        }
        fn observe_opaque_upper_bound(&self, bytes: usize) -> Result<(), ConstructionFailure> {
            self.opaque.fetch_add(bytes, Ordering::SeqCst);
            Ok(())
        }
        fn observe(
            &self,
            _ordinal: usize,
            _path: &[crate::exec::chunk::ArrayPathStep],
            step: crate::exec::chunk::ArrayNormalizationStep<'_>,
        ) -> Result<(), ConstructionFailure> {
            novarocks_functions::array_projection::observe_array_normalization_construction(
                step,
                &mut |layout| self.request(layout),
                &mut |bound| self.observe_opaque_upper_bound(bound.bytes_upper),
                &mut |units| {
                    self.work.fetch_add(units, Ordering::SeqCst);
                    Ok(())
                },
            )
        }
    }
    fn owner(storage: ValueTypeStorageLifetime, refuse: bool) -> Owner {
        Owner {
            storage,
            requests: AtomicUsize::new(0),
            work: AtomicUsize::new(0),
            opaque: AtomicUsize::new(0),
            work_at_refusal: AtomicUsize::new(0),
            refuse,
        }
    }
    fn string_binding(nullable: bool, storage: ValueTypeStorageLifetime) -> TypedValueBinding {
        TypedValueBinding::try_new(
            ValueTypeRef::try_new(ValueKind::String, nullable, storage.clone()).unwrap(),
            ValueLayout::try_new(&DataType::Utf8, storage).unwrap(),
        )
        .unwrap()
    }
    fn declared(binding: &TypedValueBinding) -> ChunkSchemaRef {
        Arc::new(
            ChunkSchema::try_new_typed(
                vec![
                    ChunkSlotSchema::try_new_typed(
                        SlotId::new(9),
                        Arc::new(Field::new(
                            "alias",
                            binding.data_type().clone(),
                            binding.nullable(),
                        )),
                        binding.clone(),
                        None,
                        ValueTypeStorageLifetime::pure(),
                    )
                    .unwrap(),
                ],
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
        )
    }
    #[allow(deprecated)]
    fn dictionary_source(keys: Int32Array, values: ArrayRef, binding: &TypedValueBinding) -> Chunk {
        let array: ArrayRef =
            Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).unwrap());
        let slot = ChunkSlotSchema::try_new_typed(
            SlotId::new(7),
            Arc::new(Field::new_dict(
                "source",
                array.data_type().clone(),
                binding.nullable(),
                17,
                true,
            )),
            binding.clone(),
            None,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        Chunk::try_new_typed_with_columns_owned_observed::<
            crate::runtime::task::ExecutionFailure,
            _,
        >(
            Arc::new(
                ChunkSchema::try_new_typed(vec![slot], ValueTypeStorageLifetime::pure()).unwrap(),
            ),
            vec![array],
            3,
            ValueTypeStorageLifetime::pure(),
            |_| Ok(()),
        )
        .unwrap()
    }
    #[test]
    fn project_owned_first_creator_refusal_preserves_nominal_cause() {
        let binding = string_binding(true, ValueTypeStorageLifetime::pure());
        let source = dictionary_source(
            Int32Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(StringArray::from(vec!["A", "B"])),
            &binding,
        );
        let owner = owner(ValueTypeStorageLifetime::pure(), true);
        let failure = materialize_project_output_owned(
            vec![source.columns()[0].clone()],
            3,
            declared(&binding),
            |_| Ok(&binding),
            |_| {
                Ok(ProjectEncodingSource::OriginalField(
                    source.chunk_schema().slots()[0].field(),
                ))
            },
            owner.storage_lifetime(),
            &owner,
        )
        .unwrap_err();
        assert_eq!(
            failure.cause(),
            &crate::runtime::task::ExecutionFailureCause::Kernel(
                novarocks_functions::KernelFailure::DeadlineExceeded
            )
        );
        assert_eq!(owner.requests.load(Ordering::SeqCst), 1);
        assert_eq!(
            owner.work.load(Ordering::SeqCst),
            owner.work_at_refusal.load(Ordering::SeqCst)
        );
    }

    #[test]
    #[allow(deprecated)]
    fn project_owned_independent_slot_keeps_original_and_new_creator_until_last_reference() {
        let old_released = Arc::new(AtomicUsize::new(0));
        let new_released = Arc::new(AtomicUsize::new(0));
        let binding = string_binding(
            true,
            ValueTypeStorageLifetime::held(Arc::new(Release(old_released.clone()))),
        );
        let source = dictionary_source(
            Int32Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(StringArray::from(vec!["A", "B"])),
            &binding,
        );
        let owner = owner(
            ValueTypeStorageLifetime::held(Arc::new(Release(new_released.clone()))),
            false,
        );
        let storage = source
            .source_storage_lifetime_observed(owner.storage_lifetime(), |layout| {
                owner.request(layout)
            })
            .unwrap();
        let output = materialize_project_output_owned(
            vec![source.columns()[0].clone()],
            3,
            declared(&binding),
            |_| Ok(&binding),
            |_| {
                Ok(ProjectEncodingSource::OriginalField(
                    source.chunk_schema().slots()[0].field(),
                ))
            },
            storage,
            &owner,
        )
        .unwrap();
        let independent_slot = output.chunk_schema().slots()[0].clone();
        assert_eq!(independent_slot.name(), "alias");
        assert_eq!(independent_slot.field().dict_id(), Some(17));
        assert_eq!(independent_slot.field().dict_is_ordered(), Some(true));
        assert!(Arc::ptr_eq(&output.columns()[0], &source.columns()[0]));
        drop(output);
        drop(source);
        drop(binding);
        drop(owner);
        assert_eq!(old_released.load(Ordering::SeqCst), 0);
        assert_eq!(new_released.load(Ordering::SeqCst), 0);
        drop(independent_slot);
        assert_eq!(old_released.load(Ordering::SeqCst), 1);
        assert_eq!(new_released.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn project_owned_rejects_nested_nominal_erasure_before_reconstruction() {
        let storage = ValueTypeStorageLifetime::pure();
        let json = ValueTypeRef::try_new(
            ValueKind::Nominal(novarocks_scalar_types::ValueLogicalType::Json),
            true,
            storage.clone(),
        )
        .unwrap();
        let binary = ValueTypeRef::try_new(ValueKind::Binary, true, storage.clone()).unwrap();
        let layout = DataType::Struct(
            vec![Arc::new(Field::new("member", DataType::LargeBinary, true))].into(),
        );
        let author = |member| {
            FunctionValueType::try_from_value(
                ValueTypeRef::try_new(
                    ValueKind::Struct(
                        vec![ValueField::new("member", member, storage.clone())].into(),
                    ),
                    true,
                    storage.clone(),
                )
                .unwrap(),
                ValueLayout::try_new(&layout, storage.clone()).unwrap(),
            )
            .unwrap()
        };
        let source = author(json);
        let target = author(binary);
        let column: ArrayRef = Arc::new(arrow::array::StructArray::new(
            match &layout {
                DataType::Struct(fields) => fields.clone(),
                _ => unreachable!(),
            },
            vec![Arc::new(arrow::array::LargeBinaryArray::from(vec![
                b"\x02\x60\x01\x00".as_slice(),
            ]))],
            None,
        ));
        let owner = owner(storage.clone(), false);
        assert!(
            materialize_project_output_owned(
                vec![column],
                1,
                declared(target.typed_binding()),
                |_| Ok(source.typed_binding()),
                |_| Ok(ProjectEncodingSource::Plain),
                storage,
                &owner
            )
            .is_err()
        );
        assert_eq!(owner.requests.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn project_owned_required_values_never_late_widen_on_actual_null() {
        let binding = string_binding(false, ValueTypeStorageLifetime::pure());
        let column: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>]));
        let owner = owner(ValueTypeStorageLifetime::pure(), false);
        assert!(
            materialize_project_output_owned(
                vec![column],
                1,
                declared(&binding),
                |_| Ok(&binding),
                |_| Ok(ProjectEncodingSource::Plain),
                owner.storage_lifetime(),
                &owner
            )
            .is_err()
        );
    }
    #[test]
    fn project_encoded_input_unused_null_hydration_and_signed_keys() {
        let required = string_binding(false, ValueTypeStorageLifetime::pure());
        let nullable = string_binding(true, ValueTypeStorageLifetime::pure());
        let owner = owner(ValueTypeStorageLifetime::pure(), false);
        let unused_null = dictionary_source(
            Int32Array::from(vec![0, 2, 0]),
            Arc::new(StringArray::from(vec![Some("PAID"), None, Some("New")])),
            &required,
        );
        let hydrate = |source: &Chunk| {
            crate::exec::chunk::hydrate_dictionary_columns_owned_observed::<
                ConstructionFailure,
                _,
                _,
                _,
                _,
            >(
                source,
                owner.storage_lifetime(),
                &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
                |_, _, _, _| false,
                |ordinal, path, step| owner.observe(ordinal, path, step),
                |layout| owner.request(layout),
                |_| Ok(()),
            )
            .unwrap()
        };
        let hydrated = hydrate(&unused_null);
        assert_eq!(
            hydrated.columns()[0]
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap(),
            &StringArray::from(vec![Some("PAID"), Some("New"), Some("PAID")])
        );
        let keys = Int32Array::new(
            arrow::buffer::ScalarBuffer::from(vec![1, 2, -1, 0]),
            Some(arrow::buffer::NullBuffer::from(vec![
                true, true, false, true,
            ])),
        )
        .slice(1, 3);
        let signed = dictionary_source(
            keys,
            Arc::new(StringArray::from(vec!["PAID", "Other", "New"])),
            &nullable,
        );
        let hydrated = hydrate(&signed);
        assert_eq!(
            hydrated.columns()[0]
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap(),
            &StringArray::from(vec![Some("New"), None, Some("PAID")])
        );
        // Hydration requests the public output layouts directly.
        assert!(owner.requests.load(Ordering::SeqCst) > 0);
        assert_eq!(owner.opaque.load(Ordering::SeqCst), 0);
        assert!(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![-1]),
                Arc::new(StringArray::from(vec!["A"])) as ArrayRef
            )
            .is_err()
        );
    }
}
