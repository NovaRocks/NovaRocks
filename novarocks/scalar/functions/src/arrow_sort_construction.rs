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
//! Lexsort construction over the admitted key arrays.
use crate::selected_copy::{CopyConstructionError, CopyError};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray};
use arrow_ord::sort::SortColumn;
use arrow_schema::DataType;
use novarocks_scalar_types::{ValueSchemaCreation, owned_resources::layout::LayoutResourceError};
use std::alloc::Layout;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LexsortStructureFacts {
    pub comparator_nodes: usize,
}
fn arithmetic<H>() -> CopyConstructionError<H> {
    LayoutResourceError::Arithmetic.into()
}
fn add<H>(a: usize, b: usize) -> Result<usize, CopyConstructionError<H>> {
    a.checked_add(b).ok_or_else(arithmetic)
}

fn request_vector<T, H>(
    creation: &mut ValueSchemaCreation<'_, H>,
    count: usize,
) -> Result<(), CopyConstructionError<H>> {
    if count != 0 {
        let layout = Layout::array::<T>(count).map_err(|_| arithmetic())?;
        creation
            .request_layout(layout)
            .map_err(CopyConstructionError::Creator)?;
    }
    Ok(())
}

struct Walk<'a, 'port, H, W> {
    temporary: &'a mut ValueSchemaCreation<'port, H>,
    work: &'a mut W,
    facts: LexsortStructureFacts,
    // Only the original Run take entry bypasses the lexsort ingress profile.
    raw_take: bool,
}
impl<H, W: FnMut(bool) -> Result<(), H>> Walk<'_, '_, H, W> {
    fn visit(&mut self) -> Result<(), CopyConstructionError<H>> {
        (self.work)(false).map_err(CopyConstructionError::Creator)
    }
    fn opaque(&mut self, bytes: usize) -> Result<(), CopyConstructionError<H>> {
        if bytes == 0 {
            return Ok(());
        }
        self.temporary
            .observe_opaque_upper_bound(bytes)
            .map_err(CopyConstructionError::Creator)?;
        Ok(())
    }
    fn view_partition(&mut self, array: &dyn Array) -> Result<(), CopyConstructionError<H>> {
        let nulls = array.null_count();
        let valid = array.len() - nulls;
        request_vector::<u32, H>(self.temporary, valid)?;
        if nulls > 0 {
            request_vector::<u32, H>(self.temporary, nulls)?;
            let bits = array.nulls().ok_or_else(arithmetic)?.inner();
            // partition_validity_scan inverts the active bitmap. Arrow takes
            // the word-aligned source window even when the parent is sliced.
            let words = add(bits.offset() % 64, bits.len())?.div_ceil(64);
            request_vector::<u64, H>(self.temporary, words)?;
            (self.work)(true).map_err(CopyConstructionError::Creator)?;
        }
        Ok(())
    }
    fn view_rank(&mut self, array: &dyn Array) -> Result<(), CopyConstructionError<H>> {
        self.visit()?;
        request_vector::<u32, H>(self.temporary, array.len())
    }
    fn logical_bitmap(&mut self, rows: usize) -> Result<(), CopyConstructionError<H>> {
        self.opaque(rows.div_ceil(8))?;
        (self.work)(true).map_err(CopyConstructionError::Creator)
    }
    fn logical_nulls(&mut self, array: &dyn Array) -> Result<(), CopyConstructionError<H>> {
        self.visit()?;
        match array.data_type() {
            DataType::Dictionary(_, _) => {
                let values = array
                    .as_any_dictionary_opt()
                    .ok_or_else(arithmetic)?
                    .values();
                self.logical_nulls(values.as_ref())?;
                self.logical_bitmap(array.len())?;
            }
            DataType::RunEndEncoded(ends, _) => {
                let values = match ends.data_type() {
                    DataType::Int16 => array.as_run::<Int16Type>().values(),
                    DataType::Int32 => array.as_run::<Int32Type>().values(),
                    DataType::Int64 => array.as_run::<Int64Type>().values(),
                    _ => return Ok(()),
                };
                self.logical_nulls(values.as_ref())?;
                self.logical_bitmap(array.len())?;
            }
            DataType::Union(fields, _) if !fields.is_empty() => {
                let union = array
                    .as_any()
                    .downcast_ref::<arrow_array::UnionArray>()
                    .ok_or_else(arithmetic)?;
                for (id, _) in fields.iter() {
                    self.logical_nulls(union.child(id).as_ref())?;
                }
                self.logical_bitmap(array.len())?;
            }
            _ => {} // ordinary Array::logical_nulls clones its borrowed validity
        }
        Ok(())
    }
    fn comparator(&mut self, array: &dyn Array) -> Result<(), CopyConstructionError<H>> {
        self.visit()?;
        self.facts.comparator_nodes = add(self.facts.comparator_nodes, 1)?;
        if self.raw_take && *array.data_type() != DataType::Null {
            self.logical_nulls(array)?;
        }
        match array.data_type() {
            ty if ty.is_primitive() => {}
            DataType::Null
            | DataType::Boolean
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
            | DataType::Utf8View
            | DataType::BinaryView => {}
            DataType::List(_) => {
                let a = array
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(arithmetic)?;
                self.comparator(a.values().as_ref())?;
            }
            DataType::LargeList(_) => {
                let a = array
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or_else(arithmetic)?;
                self.comparator(a.values().as_ref())?;
            }
            DataType::FixedSizeList(_, _) => {
                let a = array
                    .as_any()
                    .downcast_ref::<FixedSizeListArray>()
                    .ok_or_else(arithmetic)?;
                self.comparator(a.values().as_ref())?;
            }
            DataType::Struct(_) => {
                let a = array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(arithmetic)?;
                for child in a.columns() {
                    self.comparator(child.as_ref())?;
                }
            }
            DataType::Map(_, _) => {
                let a = array
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .ok_or_else(arithmetic)?;
                self.comparator(a.entries())?;
            }
            DataType::Dictionary(key, value)
                if !self.raw_take
                    && **key == DataType::Int32
                    && matches!(value.as_ref(), DataType::Utf8 | DataType::LargeUtf8) =>
            {
                let a = array
                    .as_any()
                    .downcast_ref::<arrow_array::DictionaryArray<Int32Type>>()
                    .ok_or_else(arithmetic)?;
                self.comparator(a.values().as_ref())?;
                if a.values().is_nullable() {
                    (self.work)(true).map_err(CopyConstructionError::Creator)?;
                }
            }
            DataType::ListView(_) | DataType::LargeListView(_) if self.raw_take => {
                let child = if matches!(array.data_type(), DataType::ListView(_)) {
                    array
                        .as_any()
                        .downcast_ref::<arrow_array::ListViewArray>()
                        .ok_or_else(arithmetic)?
                        .values()
                } else {
                    array
                        .as_any()
                        .downcast_ref::<arrow_array::LargeListViewArray>()
                        .ok_or_else(arithmetic)?
                        .values()
                };
                self.comparator(child.as_ref())?;
            }
            DataType::RunEndEncoded(ends, _) if self.raw_take => {
                let values = match ends.data_type() {
                    DataType::Int16 => array.as_run::<Int16Type>().values(),
                    DataType::Int32 => array.as_run::<Int32Type>().values(),
                    DataType::Int64 => array.as_run::<Int64Type>().values(),
                    _ => return Ok(()), // original SDK owns invalid-carrier failure
                };
                self.comparator(values.as_ref())?;
            }
            DataType::Union(fields, _) if self.raw_take => {
                let union = array
                    .as_any()
                    .downcast_ref::<arrow_array::UnionArray>()
                    .ok_or_else(arithmetic)?;
                for (id, _) in fields.iter() {
                    self.comparator(union.child(id).as_ref())?;
                }
            }
            DataType::Dictionary(_, _) if self.raw_take => {
                let dictionary = array.as_any_dictionary_opt().ok_or_else(arithmetic)?;
                let values = dictionary.values();
                if !matches!(
                    values.data_type(),
                    DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Binary
                        | DataType::LargeBinary
                        | DataType::FixedSizeBinary(_)
                ) {
                    self.comparator(values.as_ref())?;
                }
            }
            // These Arrow grammars are supported upstream but excluded by
            // the current execution key ingress. Coverage is explicit,
            // never a false assertion that Arrow has no ordering support.
            DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::RunEndEncoded(_, _)
            | DataType::Union(_, _)
            | DataType::Dictionary(_, _) => return Err(LayoutResourceError::SourceModel.into()),
            _ => return Err(CopyError::unsupported(array.data_type()).into()),
        }
        Ok(())
    }
}
/// Visit the original run values and estimate logical validity scratch.
/// Comparator captures and internal tables have no caller-specified layout.
pub(crate) fn original_take_comparator_upper_observed<E: From<CopyError>>(
    array: &dyn Array,
    work: &mut impl FnMut(bool) -> Result<(), E>,
) -> Result<usize, E> {
    let (mut exact_bytes, mut opaque_bytes) = (0usize, 0usize);
    let mut exact = |layout: Layout| {
        exact_bytes = exact_bytes
            .checked_add(layout.size())
            .ok_or_else(|| E::from(CopyError::arithmetic(None)))?;
        Ok(())
    };
    let mut opaque = |bytes| {
        opaque_bytes = opaque_bytes
            .checked_add(bytes)
            .ok_or_else(|| E::from(CopyError::arithmetic(None)))?;
        Ok(())
    };
    let mut temporary = ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut exact,
        &mut opaque,
    );
    let result = Walk {
        temporary: &mut temporary,
        work,
        facts: LexsortStructureFacts::default(),
        raw_take: true,
    }
    .comparator(array);
    match result {
        Ok(()) => exact_bytes
            .checked_add(opaque_bytes)
            .ok_or_else(|| E::from(CopyError::arithmetic(None))),
        Err(CopyConstructionError::Creator(cause)) => Err(cause),
        Err(CopyConstructionError::Copy(cause)) => Err(cause.into()),
        Err(CopyConstructionError::Resource(cause)) => {
            Err(CopyError::Control(crate::KernelFailure::from_domain(cause)).into())
        }
    }
}

fn can_rank(ty: &DataType) -> bool {
    ty.is_primitive()
        || matches!(
            ty,
            DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::Utf8View
                | DataType::BinaryView
        )
}
fn nonlexical(ty: &DataType) -> bool {
    ty.is_primitive()
        || matches!(
            ty,
            DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::Utf8View
                | DataType::BinaryView
                | DataType::FixedSizeBinary(_)
        )
        || match ty {
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                can_rank(f.data_type())
            }
            DataType::Dictionary(_, value) => can_rank(value),
            _ => false,
        }
}

fn is_byte_view(ty: &DataType) -> bool {
    matches!(ty, DataType::Utf8View | DataType::BinaryView)
}

fn ranked_view_child<H>(array: &dyn Array) -> Result<Option<&dyn Array>, CopyConstructionError<H>> {
    let child = match array.data_type() {
        DataType::List(field) if is_byte_view(field.data_type()) => array
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(arithmetic)?
            .values(),
        DataType::LargeList(field) if is_byte_view(field.data_type()) => array
            .as_any()
            .downcast_ref::<LargeListArray>()
            .ok_or_else(arithmetic)?
            .values(),
        DataType::FixedSizeList(field, _) if is_byte_view(field.data_type()) => array
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .ok_or_else(arithmetic)?
            .values(),
        _ => return Ok(None),
    };
    Ok(Some(child.as_ref()))
}

fn source_coverage<H>(
    array: &dyn Array,
    work: &mut impl FnMut(bool) -> Result<(), H>,
) -> Result<(), CopyConstructionError<H>> {
    work(false).map_err(CopyConstructionError::Creator)?;
    match array.data_type() {
        ty if ty.is_primitive() => Ok(()),
        DataType::Null
        | DataType::Boolean
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::Utf8View
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => Ok(()),
        DataType::List(_) => source_coverage(
            array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(arithmetic)?
                .values()
                .as_ref(),
            work,
        ),
        DataType::LargeList(_) => source_coverage(
            array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(arithmetic)?
                .values()
                .as_ref(),
            work,
        ),
        DataType::FixedSizeList(_, _) => source_coverage(
            array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(arithmetic)?
                .values()
                .as_ref(),
            work,
        ),
        DataType::Struct(_) => {
            for child in array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(arithmetic)?
                .columns()
            {
                source_coverage(child.as_ref(), work)?;
            }
            Ok(())
        }
        DataType::Map(_, _) => source_coverage(
            array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(arithmetic)?
                .entries(),
            work,
        ),
        DataType::Dictionary(key, value)
            if **key == DataType::Int32
                && matches!(value.as_ref(), DataType::Utf8 | DataType::LargeUtf8) =>
        {
            Ok(())
        }
        DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::RunEndEncoded(_, _)
        | DataType::Union(_, _)
        | DataType::Dictionary(_, _) => Err(LayoutResourceError::SourceModel.into()),
        _ => Err(CopyError::unsupported(array.data_type()).into()),
    }
}
/// Preflight structures of ONE original Arrow lexsort_to_indices call. Caller
/// must retain temporary through the real kernel, and retained through the
/// independent UInt32 indices' last use. It checkpoints before/after the opaque
/// original operation; this model claims no cooperation inside that operation.
/// Existing offset and lexical paths retain their row-stock policy. Single
/// View and List<View> additionally admit their upstream fast-path stock.
pub fn preflight_lexsort_structure_construction<H>(
    columns: &[SortColumn],
    limit: Option<usize>,
    temporary: &mut ValueSchemaCreation<'_, H>,
    retained: &mut ValueSchemaCreation<'_, H>,
    work: &mut impl FnMut(bool) -> Result<(), H>,
) -> Result<LexsortStructureFacts, CopyConstructionError<H>> {
    work(true).map_err(CopyConstructionError::Creator)?;
    if columns.is_empty() {
        return Err(CopyError::Invalid("Sort requires at least one column").into());
    }
    for column in columns {
        source_coverage(column.values.as_ref(), work)?;
    }
    let mut walk = Walk {
        temporary,
        work,
        facts: LexsortStructureFacts::default(),
        raw_take: false,
    };
    let mut view_output_capacity = 0;
    let values = columns[0].values.as_ref();
    let rows = values.len();
    if columns.len() == 1 && nonlexical(values.data_type()) {
        // sort_to_indices visits no bitmap or rank when it emits no rows.
        walk.visit()?;
        if rows != 0 && limit != Some(0) {
            if is_byte_view(values.data_type()) {
                walk.view_partition(values)?;
                view_output_capacity = rows;
            } else if let Some(child) = ranked_view_child(values)? {
                walk.view_partition(values)?;
                walk.view_rank(child)?;
                view_output_capacity = rows;
            } else if values.null_count() > 0 {
                (walk.work)(true).map_err(CopyConstructionError::Creator)?;
            }
        }
    } else {
        for column in columns {
            walk.visit()?;
            if column.values.len() != rows {
                return Err(
                    CopyError::Invalid("lexical sort columns have different row counts").into(),
                );
            }
        }
        if rows != 0 && limit != Some(0) {
            for column in columns {
                walk.comparator(column.values.as_ref())?;
            }
        }
    }
    (walk.work)(true).map_err(CopyConstructionError::Creator)?;
    // The caller publishes an Arc around the indices. The View fast
    // paths reserve their full output even when limit truncates.
    request_vector::<u32, H>(retained, view_output_capacity)?;
    (walk.work)(true).map_err(CopyConstructionError::Creator)?;
    let layout = novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<
        arrow_array::UInt32Array,
    >())?;
    retained
        .request_layout(layout)
        .map_err(CopyConstructionError::Creator)?;
    Ok(walk.facts)
}

#[cfg(test)]
mod tests;
