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

//! Typed selection over original physical pages. Page coordinates only select
//! sources; all value copying stays with the existing selected-copy author.

use super::*;
use crate::exec::chunk::output_batch::{OutputExtent, fixed_width, output_row_bytes};
use crate::exec::operators::row_gather::{check_rows, copy_column, copy_error, project_source};
use crate::exec::{
    chunk::{ChunkSchema, ChunkSchemaRef, ChunkSlotSchema},
    operators::hashjoin::{
        build_pages::{B3RunId, BuildPageAddress, BuildPageProjection, BuildRowId, BuildRows},
        join_completion::{funded_shared, funded_vec},
    },
};
use crate::runtime::task::ExecutionResult;
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_expression::CompiledExpressionInstance;
use novarocks_expression::InputColumnProjection;
use novarocks_functions::{KernelEvaluationControl, selected_copy};
use novarocks_local_program::JoinOutputSource as Column;
use novarocks_scalar_types::ValueSchemaCreation;

#[derive(Clone, Copy)]
pub(crate) struct JoinPairRow {
    pub(crate) probe: Option<usize>,
    pub(crate) build: Option<BuildRowId>,
}
struct PairSelection {
    addresses: Vec<Option<BuildPageAddress>>,
    keys: Vec<(usize, usize)>,
    has_probe: bool,
    needs_probe_null: bool,
    needs_build_null: bool,
}

pub(crate) struct PagedJoinGather {
    fixed_bytes: Option<u128>,
    schema: ChunkSchemaRef,
    columns: Vec<Column>,
    needs_build: bool,
    _storage: ValueTypeStorageLifetime,
}
pub(crate) struct ProjectedJoinGather {
    declared: ChunkSchemaRef,
    projection: Arc<InputColumnProjection>,
    gather: PagedJoinGather,
}
struct OutputCreator {
    _storage: ValueTypeStorageLifetime,
}

fn binding(
    source: &ChunkSlotSchema,
    target: &ChunkSlotSchema,
    owner: &dyn InputConstructionOwner,
) -> Result<(), JoinGatherError> {
    if !source.is_typed()
        || !target.is_typed()
        || source.nullable() && !target.nullable()
        || !source
            .typed_binding()
            .borrowed()
            .same_physical_binding_ignoring_root_nullability_observed(
                target.typed_binding().borrowed(),
                || work(owner, 1),
            )?
    {
        return Err(
            gather_contract("paged join source differs from its original signed column").into(),
        );
    }
    Ok(())
}

/// Fill the addresses of one side. A pair without a row on that side reads the
/// appended null source.
fn side_choices(
    pairs: usize,
    null_source: usize,
    mut address: impl FnMut(usize) -> Option<(usize, usize)>,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> Result<Vec<(usize, usize)>, JoinGatherError> {
    let mut choices = funded_vec(owner, pairs)?;
    for ordinal in 0..pairs {
        control.checkpoint(1).map_err(JoinGatherError::Kernel)?;
        choices.push(address(ordinal).unwrap_or((null_source, 0)));
    }
    Ok(choices)
}

fn null_source(
    target: &ChunkSlotSchema,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> Result<ArrayRef, JoinGatherError> {
    if !target.nullable() {
        return Err(gather_contract("join null extension has no nullable frozen target").into());
    }
    let mut request = |layout| owner.request(layout);
    let mut opaque = |bytes| owner.observe_opaque_upper_bound(bytes);
    let mut creation =
        ValueSchemaCreation::new(owner.storage_lifetime(), &mut request, &mut opaque);
    selected_copy::preflight_null_construction(
        target.typed_binding().layout(),
        1,
        &mut creation,
        control,
    )
    .map_err(copy_error)?;
    control.checkpoint(0).map_err(JoinGatherError::Kernel)?;
    let result = arrow::array::new_null_array(target.data_type(), 1);
    control.checkpoint(0).map_err(JoinGatherError::Kernel)?;
    Ok(result)
}

fn fixed_output_bytes(schema: &ChunkSchema) -> ExecutionResult<Option<u128>> {
    let mut bytes = 0;
    for target in schema.slots() {
        let Some(width) = fixed_width(target.data_type())? else {
            return Ok(None);
        };
        bytes += width as u128;
    }
    Ok(Some(bytes))
}

impl PagedJoinGather {
    /// Read offsets from the same physical columns used by the gather. Null
    /// extension has no variable payload. Repeated pairs pay on each copy.
    pub(crate) fn pair_bytes(
        &self,
        probe: Option<&Chunk>,
        build: &BuildRows,
        pair: JoinPairRow,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<u128> {
        if let Some(bytes) = self.fixed_bytes {
            return Ok(bytes);
        }
        let mut bytes = 0;
        let mut page = None;
        for (column, slot) in self.columns.iter().zip(self.schema.slots()) {
            let target = slot.data_type();
            if let Some(width) = fixed_width(target)? {
                bytes += width as u128;
                continue;
            }
            match *column {
                Column::Probe(index) => {
                    if let Some(row) = pair.probe {
                        let source = probe
                            .ok_or_else(|| gather_contract("missing join probe for pair sizing"))?;
                        bytes += output_row_bytes(&source.columns()[index], target, row, control)?;
                    }
                }
                Column::Build(index) => {
                    if let Some(id) = pair.build {
                        if page.is_none() {
                            let address = build.locate(id)?;
                            page = Some((
                                build.page(address.run(), address.page())?,
                                address.row_in_page(),
                            ));
                        }
                        let (page, row) = page.as_ref().expect("located build row");
                        let payload = page.payload().ok_or_else(|| {
                            gather_contract("selected join build page has no payload")
                        })?;
                        bytes +=
                            output_row_bytes(payload.column(index)?.array, target, *row, control)?;
                    }
                }
                Column::Mark => unreachable!("mark is fixed-width Boolean"),
            }
        }
        Ok(bytes)
    }

    pub(crate) fn prefix_rows(
        &self,
        probe: Option<&Chunk>,
        build: &BuildRows,
        rows: &[JoinPairRow],
        policy: ScanOutputPolicy,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<usize> {
        let mut extent = OutputExtent::default();
        if let Some(width) = self.fixed_bytes {
            return Ok(extent.push_repeated(width, rows.len(), policy));
        }
        for &row in rows {
            if !extent.try_push(self.pair_bytes(probe, build, row, control)?, policy) {
                break;
            }
        }
        Ok(extent.rows)
    }

    /// Bind fresh output slots by position, independently of key and
    /// predicate inputs. The probe and the build tail share this mapping.
    pub(crate) fn from_sources(
        schema: ChunkSchemaRef,
        probe: &ChunkSchema,
        build: &ChunkSchema,
        sources: impl IntoIterator<Item = Column>,
        owner: &dyn InputConstructionOwner,
    ) -> Result<Self, JoinGatherError> {
        let mut sources = sources.into_iter();
        let mut columns = funded_vec(owner, schema.slots().len())?;
        let mut needs_build = false;
        for target in schema.slots() {
            work(owner, 1)?;
            let column = sources
                .next()
                .ok_or_else(|| gather_contract("missing join output source"))?;
            let source = match column {
                Column::Probe(index) => probe.slots().get(index),
                Column::Build(index) => {
                    needs_build = true;
                    build.slots().get(index)
                }
                Column::Mark => {
                    if target.data_type() != &arrow::datatypes::DataType::Boolean {
                        return Err(gather_contract("left mark output must be Boolean").into());
                    }
                    columns.push(column);
                    continue;
                }
            };
            binding(
                source.ok_or_else(|| gather_contract("join output exceeds its input layout"))?,
                target,
                owner,
            )?;
            columns.push(column);
        }
        if sources.next().is_some() {
            return Err(gather_contract("extra join output source").into());
        }
        Ok(Self {
            fixed_bytes: fixed_output_bytes(&schema)?,
            schema,
            columns,
            needs_build,
            _storage: owner.storage_lifetime(),
        })
    }
    /// A predicate projection retains the original input slots.
    pub(crate) fn new(
        schema: ChunkSchemaRef,
        probe: &ChunkSchema,
        build: &ChunkSchema,
        owner: &dyn InputConstructionOwner,
    ) -> Result<Self, JoinGatherError> {
        let mut columns = funded_vec(owner, schema.slots().len())?;
        let mut needs_build = false;
        for target in schema.slots() {
            work(owner, 1)?;
            let column = match (
                probe.index_of(target.slot_id()),
                build.index_of(target.slot_id()),
            ) {
                (Some(column), None) => {
                    binding(&probe.slots()[column], target, owner)?;
                    Column::Probe(column)
                }
                (None, Some(column)) => {
                    binding(&build.slots()[column], target, owner)?;
                    needs_build = true;
                    Column::Build(column)
                }
                _ => {
                    return Err(gather_contract(
                        "paged join output has no unique original source column",
                    )
                    .into());
                }
            };
            columns.push(column);
        }
        Ok(Self {
            fixed_bytes: fixed_output_bytes(&schema)?,
            schema,
            columns,
            needs_build,
            _storage: owner.storage_lifetime(),
        })
    }
    // Both sides still participate in matching, even when no output value
    // needs a build page. Validate row IDs without resolving unused pages.
    fn resolve_pairs(
        &self,
        probe: Option<&Chunk>,
        build: &BuildRows,
        pairs: &[JoinPairRow],
        owner: &dyn InputConstructionOwner,
        control: &dyn KernelEvaluationControl,
    ) -> Result<PairSelection, JoinGatherError> {
        let address_count = if self.needs_build { pairs.len() } else { 0 };
        let mut addresses = funded_vec(owner, address_count)?;
        let mut keys = funded_vec(owner, address_count)?;
        let mut has_probe = false;
        let mut needs_probe_null = false;
        let mut needs_build_null = false;
        for pair in pairs {
            control.checkpoint(1).map_err(JoinGatherError::Kernel)?;
            if pair.probe.is_none() && pair.build.is_none() {
                return Err(gather_contract("join pair has no original physical side").into());
            }
            if let Some(row) = pair.probe
                && probe.is_none_or(|probe| row >= probe.len())
            {
                return Err(
                    gather_contract("join probe selection is outside its original batch").into(),
                );
            }
            has_probe |= pair.probe.is_some();
            needs_probe_null |= pair.probe.is_none();
            needs_build_null |= pair.build.is_none();
            if self.needs_build {
                let address = pair.build.map(|row| build.locate(row)).transpose()?;
                if let Some(address) = address {
                    let key = (address.run().index(), address.page());
                    if keys.last() != Some(&key) {
                        keys.push(key);
                    }
                }
                addresses.push(address);
            } else if let Some(row) = pair.build {
                build.row(row.index())?;
            }
        }
        control.checkpoint(0).map_err(JoinGatherError::Kernel)?;
        keys.sort_unstable();
        keys.dedup();
        control.checkpoint(0).map_err(JoinGatherError::Kernel)?;
        Ok(PairSelection {
            addresses,
            keys,
            has_probe,
            needs_probe_null,
            needs_build_null,
        })
    }

    /// Pairs are an already evaluated selection. No condition/key work occurs
    /// here. Output extent follows usize page coordinates, without a global
    /// UInt32 take index or a concatenated build batch.
    pub(crate) fn gather(
        &self,
        probe: Option<&Chunk>,
        build: &BuildRows,
        pairs: &[JoinPairRow],
        owner: &dyn InputConstructionOwner,
        host: &Arc<dyn novarocks_functions::AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<TypedJoinBatch, JoinGatherError> {
        self.gather_with_marks(probe, build, pairs, None, owner, host, control)
    }
    /// A mark is a value authored by the join's complete reduction, rather
    /// than a physical input column or NULL extension of that column.
    pub(crate) fn gather_with_marks(
        &self,
        probe: Option<&Chunk>,
        build: &BuildRows,
        pairs: &[JoinPairRow],
        marks: Option<&[Option<bool>]>,
        owner: &dyn InputConstructionOwner,
        host: &Arc<dyn novarocks_functions::AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<TypedJoinBatch, JoinGatherError> {
        if self
            .columns
            .iter()
            .any(|column| matches!(column, Column::Mark))
            && marks.is_none_or(|marks| marks.len() != pairs.len())
        {
            return Err(gather_contract("left mark output lacks its complete row states").into());
        }
        let needs_probe = self
            .columns
            .iter()
            .any(|column| matches!(column, Column::Probe(_)));
        let PairSelection {
            addresses,
            keys,
            has_probe,
            needs_probe_null,
            needs_build_null,
        } = self.resolve_pairs(probe, build, pairs, owner, control)?;
        let mut pages: Vec<BuildPageProjection> = funded_vec(owner, keys.len())?;
        let mut storage = owner
            .storage_lifetime()
            .retaining_observed(&self.schema.storage_lifetime(), |layout| {
                owner.request(layout)
            })?;
        if needs_probe && has_probe {
            storage = probe
                .expect("validated probe selection")
                .source_storage_lifetime_observed(storage, |layout| owner.request(layout))?;
        }
        for &(run, page) in &keys {
            control.checkpoint(1).map_err(JoinGatherError::Kernel)?;
            let page = build.page(B3RunId::from_input_slot(run, build.run_count())?, page)?;
            storage = page
                .payload()
                .ok_or_else(|| gather_contract("selected join build page has no payload"))?
                .source_storage_lifetime_observed(storage, |layout| owner.request(layout))?;
            pages.push(page);
        }
        // Pin only the original finite creator/source holds, never this gather
        // or a build artifact. The original custody author pays its actual
        // wrappers through the supplied host; storage grants no capacity.
        let mut source_work = novarocks_functions::EvaluationCheckpoints::new(control);
        let creator = novarocks_functions::SourceBackingOwner::try_from_owned_direct(
            OutputCreator {
                _storage: storage.clone(),
            },
            Arc::clone(host),
            &mut source_work,
        )
        .map_err(JoinGatherError::Kernel)?;
        source_work.finish().map_err(JoinGatherError::Kernel)?;
        let mut output = funded_vec(owner, self.columns.len())?;
        // Every column of one side reads the same source rows.
        let mut probe_rows = funded_vec(owner, 2)?;
        probe_rows.extend(probe.map(|probe| probe.len()));
        let mut build_rows = funded_vec(
            owner,
            pages
                .len()
                .checked_add(1)
                .ok_or_else(|| gather_contract("join source table overflows usize"))?,
        )?;
        build_rows.extend(pages.iter().map(|page| page.rows()));
        let probe_choices = if needs_probe {
            side_choices(
                pairs.len(),
                probe_rows.len(),
                |ordinal| pairs[ordinal].probe.map(|row| (0, row)),
                owner,
                control,
            )?
        } else {
            Vec::new()
        };
        let build_choices = if self.needs_build {
            side_choices(
                pairs.len(),
                build_rows.len(),
                |ordinal| {
                    addresses[ordinal].map(|address| {
                        let source = keys
                            .binary_search(&(address.run().index(), address.page()))
                            .expect("resolved source page");
                        (source, address.row_in_page())
                    })
                },
                owner,
                control,
            )?
        } else {
            Vec::new()
        };
        if needs_probe_null {
            probe_rows.push(1);
        }
        if needs_build_null {
            build_rows.push(1);
        }
        let probe_side = check_rows(&probe_choices, &probe_rows, control)?;
        let build_side = check_rows(&build_choices, &build_rows, control)?;
        for (column, target) in self.columns.iter().zip(self.schema.slots()) {
            let mut sources = funded_vec(
                owner,
                match column {
                    Column::Probe(_) => 2,
                    Column::Mark => 1,
                    Column::Build(_) => pages.len() + 1,
                },
            )?;
            match column {
                Column::Mark => {
                    let mut request = |layout| owner.request(layout);
                    let mut opaque = |bytes| owner.observe_opaque_upper_bound(bytes);
                    let mut creation = ValueSchemaCreation::new(
                        owner.storage_lifetime(),
                        &mut request,
                        &mut opaque,
                    );
                    // EXISTS uses two values and never selects a null slot.
                    let choices = 2 + usize::from(target.nullable());
                    selected_copy::preflight_null_construction(
                        target.typed_binding().layout(),
                        choices,
                        &mut creation,
                        control,
                    )
                    .map_err(copy_error)?;
                    let mut builder = arrow::array::BooleanBuilder::with_capacity(choices);
                    builder.append_value(false);
                    builder.append_value(true);
                    if target.nullable() {
                        builder.append_null();
                    }
                    sources.push(Arc::new(builder.finish()) as ArrayRef);
                }
                Column::Probe(column) => {
                    if let Some(probe) = probe {
                        let slot = probe
                            .chunk_schema()
                            .slots()
                            .get(*column)
                            .ok_or_else(|| gather_contract("join probe column is absent"))?;
                        binding(slot, target, owner)?;
                        sources.push(project_source(
                            &probe.columns()[*column],
                            target,
                            &storage,
                            owner,
                            control,
                        )?);
                    }
                }
                Column::Build(column) => {
                    for page in &pages {
                        let payload = page.payload().expect("validated original payload");
                        let source = payload.column(*column)?;
                        binding(source.slot, target, owner)?;
                        sources.push(project_source(
                            source.array,
                            target,
                            &storage,
                            owner,
                            control,
                        )?);
                    }
                }
            }
            let nulls = match column {
                Column::Probe(_) => needs_probe_null,
                Column::Mark => false,
                Column::Build(_) => needs_build_null,
            };
            if nulls {
                sources.push(null_source(target, owner, control)?);
            }
            let mark_choices;
            let mark_rows;
            let rows = match column {
                Column::Probe(_) => probe_side,
                Column::Build(_) => build_side,
                Column::Mark => {
                    let marks = marks.expect("validated complete marks");
                    mark_choices = side_choices(
                        pairs.len(),
                        0,
                        |ordinal| {
                            Some((
                                0,
                                match marks[ordinal] {
                                    Some(false) => 0,
                                    Some(true) => 1,
                                    None => 2,
                                },
                            ))
                        },
                        owner,
                        control,
                    )?;
                    mark_rows = [2 + usize::from(target.nullable())];
                    check_rows(&mark_choices, &mark_rows, control)?
                }
            };
            let array = copy_column(&sources, rows, target, owner, control, gather_kernel)?;
            output.push(
                novarocks_functions::retain_source_backing(array, &creator, control)
                    .map_err(JoinGatherError::Kernel)?,
            );
        }
        Ok(TypedJoinBatch {
            batch: strict_record_batch(&self.schema, output, pairs.len())?,
            schema: Arc::clone(&self.schema),
            storage,
        })
    }
}

impl ProjectedJoinGather {
    pub(crate) fn projection_gather(&self) -> &PagedJoinGather {
        &self.gather
    }

    pub(crate) fn new(
        declared: ChunkSchemaRef,
        probe: &ChunkSchema,
        build: &ChunkSchema,
        instance: &CompiledExpressionInstance,
        owner: &dyn InputConstructionOwner,
    ) -> Result<Self, JoinGatherError> {
        let mut ordinals = funded_vec(owner, instance.required_input_columns().count())?;
        for ordinal in instance.required_input_columns() {
            work(owner, 1)?;
            ordinals.push(ordinal);
        }
        let storage = owner
            .storage_lifetime()
            .retaining_observed(&declared.storage_lifetime(), |layout| owner.request(layout))?;
        let mut slots = funded_vec(owner, ordinals.len())?;
        for &ordinal in &ordinals {
            let slot = declared.slots().get(ordinal).ok_or_else(|| {
                gather_contract("residual column is outside its original frozen scope")
            })?;
            slots.push(
                ChunkSlotSchema::try_new_typed_observed::<JoinGatherError, _>(
                    slot.slot_id(),
                    Arc::clone(slot.field_ref()),
                    slot.typed_binding().clone(),
                    slot.unique_id(),
                    slot.storage_lifetime(),
                    |step| owner.observe(ordinal, &[], step).map_err(Into::into),
                )?,
            );
        }
        let compact = ChunkSchema::try_new_typed_observed::<JoinGatherError>(
            slots,
            storage.clone(),
            |layout| owner.request(layout).map_err(Into::into),
            |units| work(owner, units),
        )?;
        let compact = funded_shared(owner, compact)?;
        let projection =
            funded_shared(owner, InputColumnProjection::from_owned(ordinals, storage))?;
        let gather = PagedJoinGather::new(compact, probe, build, owner)?;
        Ok(Self {
            declared,
            projection,
            gather,
        })
    }
    pub(crate) fn declared(&self) -> &ChunkSchema {
        &self.declared
    }
    pub(crate) fn projection(&self) -> &Arc<InputColumnProjection> {
        &self.projection
    }
    pub(crate) fn gather(
        &self,
        probe: &Chunk,
        build: &BuildRows,
        pairs: &[JoinPairRow],
        owner: &dyn InputConstructionOwner,
        host: &Arc<dyn novarocks_functions::AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Chunk, JoinGatherError> {
        self.gather
            .gather(Some(probe), build, pairs, owner, host, control)?
            .into_chunk(owner)
    }
}

#[cfg(test)]
mod tests;
