// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with it.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Borrowed construction access for the original sort bodies. The installed
//! application owns admission; independently emitted wrappers retain only
//! finite creation and shared type storage, never this access or an operator.

use super::operation_failure::{self as failure, Operation};
use crate::exec::chunk::Chunk;
use crate::exec::pipeline::operator::{
    ConstructionFailure, InputConstructionFactory, InputConstructionOwner,
};
use crate::runtime::task::ExecutionResult;
use arrow::record_batch::{RecordBatch, RecordBatchOptions};

enum ComparisonFailure {
    Creator(ConstructionFailure),
    Value(novarocks_scalar_types::ValueTypeError),
}
impl From<novarocks_scalar_types::ValueTypeError> for ComparisonFailure {
    fn from(value: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Value(value)
    }
}
impl ComparisonFailure {
    fn into_execution(self) -> crate::runtime::task::ExecutionFailure {
        match self {
            Self::Creator(cause) => cause.into(),
            Self::Value(cause) => crate::runtime::task::ExecutionFailure::from_domain(cause),
        }
    }
}

pub(crate) struct CreatedSortColumns {
    columns: Vec<arrow::array::ArrayRef>,
    type_storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    _array_storage: novarocks_scalar_types::ValueTypeStorageLifetime,
}
impl CreatedSortColumns {
    pub(crate) fn new(
        columns: Vec<arrow::array::ArrayRef>,
        type_storage: novarocks_scalar_types::ValueTypeStorageLifetime,
        array_storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    ) -> Self {
        Self {
            columns,
            type_storage,
            _array_storage: array_storage,
        }
    }
    pub(crate) fn storage_lifetime(&self) -> novarocks_scalar_types::ValueTypeStorageLifetime {
        self.type_storage.clone()
    }
    pub(crate) fn array_storage_lifetime(
        &self,
    ) -> novarocks_scalar_types::ValueTypeStorageLifetime {
        self._array_storage.clone()
    }
    pub(crate) fn columns(&self) -> &[arrow::array::ArrayRef] {
        &self.columns
    }
}
impl std::ops::Deref for CreatedSortColumns {
    type Target = [arrow::array::ArrayRef];
    fn deref(&self) -> &Self::Target {
        self.columns()
    }
}

pub(crate) struct CreatedSortArray {
    array: arrow::array::ArrayRef,
    _storage: novarocks_scalar_types::ValueTypeStorageLifetime,
}
impl CreatedSortArray {
    pub(crate) fn new(
        array: arrow::array::ArrayRef,
        storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    ) -> Self {
        Self {
            array,
            _storage: storage,
        }
    }
    pub(crate) fn array(&self) -> &arrow::array::ArrayRef {
        &self.array
    }
}

/// The original converter owns its codec/type structures. The finite marker
/// also loans only the source type backing shared by its SortField clones.
/// Data drops before its responsibility; input arrays and factory are absent.
pub(crate) struct CreatedSortConverter {
    converter: arrow::row::RowConverter,
    _storage: novarocks_scalar_types::ValueTypeStorageLifetime,
}
impl CreatedSortConverter {
    pub(crate) fn converter(&self) -> &arrow::row::RowConverter {
        &self.converter
    }
    pub(crate) fn storage_lifetime(&self) -> novarocks_scalar_types::ValueTypeStorageLifetime {
        self._storage.clone()
    }
}
impl std::ops::Deref for CreatedSortConverter {
    type Target = arrow::row::RowConverter;
    fn deref(&self) -> &Self::Target {
        &self.converter
    }
}
impl std::ops::DerefMut for CreatedSortConverter {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.converter
    }
}

/// Encoded normalized keys keep the converter's finite type storage.
/// Row bytes and offsets retain their caller's original payload policy.
pub(crate) struct CreatedSortRows {
    rows: arrow::row::Rows,
    storage: novarocks_scalar_types::ValueTypeStorageLifetime,
}
impl CreatedSortRows {
    pub(crate) fn storage_lifetime(&self) -> novarocks_scalar_types::ValueTypeStorageLifetime {
        self.storage.clone()
    }
}
impl std::ops::Deref for CreatedSortRows {
    type Target = arrow::row::Rows;
    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}

pub(crate) fn encoding_failure(
    source: arrow::error::ArrowError,
) -> crate::runtime::task::ExecutionFailure {
    failure::arrow(Operation::RowConverter, source)
}

pub(crate) struct SortCreation<'a> {
    factory: &'a dyn InputConstructionFactory,
    output: &'a crate::exec::chunk::ChunkSchemaRef,
}
impl<'a> SortCreation<'a> {
    pub(crate) fn new(
        factory: &'a dyn InputConstructionFactory,
        output: &'a crate::exec::chunk::ChunkSchemaRef,
    ) -> Self {
        Self { factory, output }
    }

    pub(crate) fn encode_keys(
        &self,
        converter: &mut Option<CreatedSortConverter>,
        keys: &[arrow::array::ArrayRef],
        type_storage: novarocks_scalar_types::ValueTypeStorageLifetime,
        map_error: impl FnOnce(arrow::error::ArrowError) -> crate::runtime::task::ExecutionFailure,
    ) -> ExecutionResult<CreatedSortRows> {
        if converter.is_none() {
            *converter = Some(self.row_converter(
                keys,
                type_storage,
                std::iter::repeat_n(arrow::compute::SortOptions::default(), keys.len()),
            )?);
        }
        let converter = converter.as_ref().expect("converter was created");
        let rows = converter
            .converter()
            .convert_columns(keys)
            .map_err(map_error)?;
        Ok(CreatedSortRows {
            rows,
            storage: converter.storage_lifetime(),
        })
    }

    pub(crate) fn observe_work(&self, units: usize) -> ExecutionResult<()> {
        Ok(self.factory.observe_input_work(units)?)
    }

    pub(crate) fn row_converter<I>(
        &self,
        key_columns: &[arrow::array::ArrayRef],
        type_storage: novarocks_scalar_types::ValueTypeStorageLifetime,
        options: I,
    ) -> ExecutionResult<CreatedSortConverter>
    where
        I: Clone + ExactSizeIterator<Item = arrow::compute::SortOptions>,
    {
        if key_columns.len() != options.len() {
            return Err(ConstructionFailure::InvalidSource(
                "sort converter key and option counts differ".into(),
            )
            .into());
        }
        let temporary = self.factory.begin_typed_construction(self.output)?;
        let retained = self.factory.begin_typed_construction(self.output)?;
        let mut temporary_request = |layout| temporary.request(layout);
        let mut temporary_opaque = |bytes| temporary.observe_opaque_upper_bound(bytes);
        let mut retained_request = |layout| retained.request(layout);
        let mut retained_opaque = |bytes| retained.observe_opaque_upper_bound(bytes);
        let mut temporary_creation = novarocks_scalar_types::ValueSchemaCreation::new(
            temporary.storage_lifetime(),
            &mut temporary_request,
            &mut temporary_opaque,
        );
        let mut retained_creation = novarocks_scalar_types::ValueSchemaCreation::new(
            retained.storage_lifetime(),
            &mut retained_request,
            &mut retained_opaque,
        );
        novarocks_functions::selected_copy::preflight_row_converter_structure(
            key_columns.iter().map(|column| column.data_type()),
            &mut temporary_creation,
            &mut retained_creation,
            &mut |_boundary| self.factory.observe_input_work(1),
        )
        .map_err(|failure| match failure {
            novarocks_functions::selected_copy::RowConversionStructureFailure::Construction(
                cause,
            ) => copy_failure(cause),
            novarocks_functions::selected_copy::RowConversionStructureFailure::ValueType(cause) => {
                crate::runtime::task::ExecutionFailure::from_domain(cause)
            }
            novarocks_functions::selected_copy::RowConversionStructureFailure::Unsupported(
                cause,
            ) => ConstructionFailure::InvalidSource(cause.into()).into(),
        })?;
        // Any composite holder is observed before it is created; only finite
        // source TYPE storage is retained, not key arrays or their payload hold.
        let storage = retained
            .storage_lifetime()
            .retaining_observed::<ConstructionFailure>(&type_storage, |layout| {
                retained.request(layout)
            })?;
        // The sole preflight includes this exact-size SortField Vec and its
        // actual type clones. Keep temporary alive through ONE pinned new.
        let fields = key_columns
            .iter()
            .zip(options)
            .map(|(column, options)| {
                arrow::row::SortField::new_with_options(column.data_type().clone(), options)
            })
            .collect::<Vec<_>>();
        let converter = arrow::row::RowConverter::new(fields)
            .map_err(|source| failure::arrow(Operation::RowConverter, source))?;
        Ok(CreatedSortConverter {
            converter,
            _storage: storage,
        })
    }

    pub(crate) fn verify_chunks(&self, chunks: &[Chunk]) -> ExecutionResult<()> {
        let first = chunks.first().ok_or_else(|| {
            ConstructionFailure::InvalidSource("sort requires an explicit input declaration".into())
        })?;
        if !first.chunk_schema().is_typed() {
            return Err(ConstructionFailure::InvalidSource(
                "sort input lacks its complete declaration".into(),
            )
            .into());
        }
        for chunk in chunks {
            self.factory.observe_input_work(1)?;
            let expected = self.output.slots();
            let actual = chunk.chunk_schema().slots();
            if !chunk.chunk_schema().is_typed() || expected.len() != actual.len() {
                return Err(ConstructionFailure::InvalidSource(
                    "sort input changes its declared channel count".into(),
                )
                .into());
            }
            for (expected, actual) in expected.iter().zip(actual) {
                self.factory.observe_input_work(
                    expected
                        .name()
                        .len()
                        .max(actual.name().len())
                        .saturating_add(1),
                )?;
                if expected.slot_id() != actual.slot_id() || expected.name() != actual.name() {
                    return Err(ConstructionFailure::InvalidSource(
                        "sort input changes its declared channel occurrence".into(),
                    )
                    .into());
                }
                let actual = novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                    actual.typed_binding().clone(),
                )
                .map_err(crate::runtime::task::ExecutionFailure::from_domain)?;
                let expected = novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                    expected.typed_binding().clone(),
                )
                .map_err(crate::runtime::task::ExecutionFailure::from_domain)?;
                let same = actual
                    .fits_physical_binding_observed::<ComparisonFailure>(&expected, || {
                        self.factory
                            .observe_input_work(1)
                            .map_err(ComparisonFailure::Creator)
                    })
                    .map_err(ComparisonFailure::into_execution)?;
                if !same {
                    return Err(ConstructionFailure::InvalidSource(
                        "sort input changes its complete value semantics or layout".into(),
                    )
                    .into());
                }
            }
        }
        Ok(())
    }

    pub(crate) fn slice(
        &self,
        source: &Chunk,
        offset: usize,
        length: usize,
    ) -> ExecutionResult<Chunk> {
        let owner = self.factory.begin_input_construction(source)?;
        Ok(source.slice_typed_observed::<ConstructionFailure, _>(
            offset,
            length,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        )?)
    }

    pub(crate) fn vector<T>(
        &self,
        count: usize,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<Vec<T>> {
        owner.request(std::alloc::Layout::array::<T>(count).map_err(|_| {
            ConstructionFailure::Resource(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
            )
        })?)?;
        Ok(Vec::with_capacity(count))
    }

    pub(crate) fn buffer_adoption(
        &self,
        owner: &dyn InputConstructionOwner,
    ) -> Result<(), ConstructionFailure> {
        let mut request = |layout| owner.request(layout);
        let mut opaque = |bytes| owner.observe_opaque_upper_bound(bytes);
        let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
            owner.storage_lifetime(),
            &mut request,
            &mut opaque,
        );
        novarocks_functions::preflight_buffer_adoption_structure(&mut creation, &mut |_boundary| {
            self.factory.observe_input_work(0)
        })
        .map_err(|error| match error {
            novarocks_functions::selected_copy::CopyConstructionError::Creator(cause) => cause,
            novarocks_functions::selected_copy::CopyConstructionError::Resource(cause) => {
                ConstructionFailure::Resource(cause)
            }
            other => ConstructionFailure::Caller(Box::new(copy_failure(other))),
        })
    }

    pub(crate) fn lexsort(
        &self,
        columns: &[arrow::compute::SortColumn],
        limit: Option<usize>,
        source: &Chunk,
    ) -> ExecutionResult<CreatedSortArray> {
        let temporary = self.begin(source)?;
        let retained = self.begin(source)?;
        let mut temporary_request = |layout| temporary.request(layout);
        let mut temporary_opaque = |bytes| temporary.observe_opaque_upper_bound(bytes);
        let mut retained_request = |layout| retained.request(layout);
        let mut retained_opaque = |bytes| retained.observe_opaque_upper_bound(bytes);
        let mut temporary_creation = novarocks_scalar_types::ValueSchemaCreation::new(
            temporary.storage_lifetime(),
            &mut temporary_request,
            &mut temporary_opaque,
        );
        let mut retained_creation = novarocks_scalar_types::ValueSchemaCreation::new(
            retained.storage_lifetime(),
            &mut retained_request,
            &mut retained_opaque,
        );
        novarocks_functions::arrow_sort_construction::preflight_lexsort_structure_construction(
            columns,
            limit,
            &mut temporary_creation,
            &mut retained_creation,
            &mut |_boundary| self.factory.observe_input_work(1),
        )
        .map_err(copy_failure)?;
        let indices = arrow::compute::lexsort_to_indices(columns, limit)
            .map_err(|source| failure::arrow(Operation::Lexsort, source))?;
        // The shared result header bound includes this ONE public Array Arc.
        let array = std::sync::Arc::new(indices) as arrow::array::ArrayRef;
        Ok(CreatedSortArray::new(array, retained.storage_lifetime()))
    }

    pub(crate) fn stable_index(
        &self,
        columns: &mut Vec<arrow::compute::SortColumn>,
        rows: usize,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<()> {
        super::append_stable_row_index_sort_column_observed(
            columns,
            rows,
            &mut |event| match event {
                super::StableIndexConstruction::ArrayHeader => {
                    owner.request(novarocks_scalar_types::owned_resources::layout::arc_layout(
                        std::alloc::Layout::new::<arrow::array::UInt64Array>(),
                    )?)
                }
                super::StableIndexConstruction::ColumnGrowth(layout) => owner.request(layout),
                super::StableIndexConstruction::BufferAdoption => self.buffer_adoption(owner),
            },
        )?;
        Ok(())
    }

    /// Selected payload and computed keys form one retention domain. A body
    /// allocation shared by their views is copied once across that domain.
    pub(crate) fn compact_selected(
        &self,
        batch: RecordBatch,
        keys: &mut [arrow::array::ArrayRef],
        mode: super::super::retained_views::Retention,
        source: &Chunk,
        owner: &dyn InputConstructionOwner,
        control: &super::super::compiled_expression::RuntimeKernelControl,
    ) -> ExecutionResult<(RecordBatch, bool)> {
        use super::super::retained_views::{compact_selected_views, contains_views};
        use novarocks_value_arrays::storage::OwnerFacts;
        if !batch
            .columns()
            .iter()
            .chain(keys.iter())
            .any(|array| contains_views(array.data_type()))
        {
            return Ok((batch, false));
        }
        let temporary = self.begin(source)?;
        let count = batch.num_columns().checked_add(keys.len()).ok_or_else(|| {
            ConstructionFailure::from(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
            )
        })?;
        let mut combined = self.vector(count, temporary.as_ref())?;
        combined.extend(batch.columns().iter().chain(keys.iter()).cloned());
        compact_selected_views(
            &mut combined,
            mode,
            |_| OwnerFacts::default(),
            owner,
            temporary.as_ref(),
            control,
        )?;
        let host = control
            .allocator()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let backing = novarocks_functions::SourceBackingOwner::try_from_owned(
            owner.storage_lifetime(),
            host,
            control,
        )?;
        for column in &mut combined {
            if contains_views(column.data_type()) {
                *column =
                    novarocks_functions::retain_source_backing(column.clone(), &backing, control)?;
            }
        }
        let (schema, mut columns, rows) = batch.into_parts();
        for (target, value) in columns.iter_mut().chain(keys).zip(combined) {
            *target = value;
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = RecordBatch::try_new_with_options(schema, columns, &options)
            .map_err(|source| failure::arrow(Operation::Batch, source))?;
        Ok((batch, true))
    }

    pub(crate) fn retain_chunk_range(
        &self,
        source: &Chunk,
        offset: usize,
        len: usize,
        control: &super::super::compiled_expression::RuntimeKernelControl,
    ) -> ExecutionResult<Chunk> {
        use super::super::retained_views::{Retention, contains_views};
        if !source
            .columns()
            .iter()
            .any(|array| contains_views(array.data_type()))
        {
            return self.slice(source, offset, len);
        }
        let scratch = self.begin(source)?;
        let kept = self.begin(source)?;
        let indices = self.range_indices(offset, len, scratch.as_ref())?;
        let batch = self.take_batch(source.record_batch(), &indices, source, kept.as_ref())?;
        let (batch, _) = self.compact_selected(
            batch,
            &mut [],
            Retention::Complete,
            source,
            kept.as_ref(),
            control,
        )?;
        self.publish_with_storage(batch, source, kept.storage_lifetime(), kept.as_ref())
    }

    pub(crate) fn range_indices(
        &self,
        start: usize,
        len: usize,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<arrow::array::UInt64Array> {
        let mut indices = self.vector(len, owner)?;
        for row in start..start + len {
            self.observe_work(1)?;
            indices.push(row as u64);
        }
        self.buffer_adoption(owner)?;
        Ok(arrow::array::UInt64Array::from(indices))
    }

    pub(crate) fn take_batch(
        &self,
        batch: &RecordBatch,
        indices: &dyn arrow::array::Array,
        source: &Chunk,
        retained: &dyn InputConstructionOwner,
    ) -> ExecutionResult<RecordBatch> {
        use novarocks_functions::selected_copy::{
            CopyIndexView, preflight_take_structure_construction,
        };
        let selection = if let Some(indices) =
            indices.as_any().downcast_ref::<arrow::array::UInt32Array>()
        {
            CopyIndexView::UInt32(indices)
        } else if let Some(indices) = indices.as_any().downcast_ref::<arrow::array::UInt64Array>() {
            CopyIndexView::UInt64(indices)
        } else {
            return Err(ConstructionFailure::InvalidSource(
                "sort original selection has an unsupported index carrier".into(),
            )
            .into());
        };
        let temporary = self.begin(source)?;
        retained.request(std::alloc::Layout::array::<arrow::array::ArrayRef>(batch.num_columns()).map_err(|_| ConstructionFailure::Resource(novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic))?)?;
        let mut columns = Vec::with_capacity(batch.num_columns());
        for column in batch.columns() {
            let mut temporary_request = |layout| temporary.request(layout);
            let mut temporary_opaque = |bytes| temporary.observe_opaque_upper_bound(bytes);
            let mut retained_request = |layout| retained.request(layout);
            let mut retained_opaque = |bytes| retained.observe_opaque_upper_bound(bytes);
            let mut temporary_creation = novarocks_scalar_types::ValueSchemaCreation::new(
                temporary.storage_lifetime(),
                &mut temporary_request,
                &mut temporary_opaque,
            );
            let mut retained_creation = novarocks_scalar_types::ValueSchemaCreation::new(
                retained.storage_lifetime(),
                &mut retained_request,
                &mut retained_opaque,
            );
            preflight_take_structure_construction(
                column.as_ref(),
                selection,
                &mut temporary_creation,
                &mut retained_creation,
                &mut |_boundary| self.factory.observe_input_work(1),
            )
            .map_err(copy_failure)?;
            columns.push(
                arrow::compute::take(column.as_ref(), indices, None)
                    .map_err(|source| failure::arrow(Operation::Take, source))?,
            );
        }
        let options = RecordBatchOptions::new().with_row_count(Some(indices.len()));
        RecordBatch::try_new_with_options(batch.schema(), columns, &options)
            .map_err(|source| failure::arrow(Operation::Batch, source))
    }

    pub(crate) fn normalize_key(
        &self,
        values: &arrow::array::ArrayRef,
        declared: &novarocks_scalar_types::ValueTypeRef,
        nan_first: Option<bool>,
        owner: &dyn InputConstructionOwner,
        types: &dyn InputConstructionOwner,
    ) -> ExecutionResult<arrow::array::ArrayRef> {
        use super::SortKeyConstruction;
        use arrow::array::{
            Decimal128Array, FixedSizeBinaryArray, FixedSizeListArray, Float32Array, Float64Array,
            Int8Array, LargeListArray, ListArray, MapArray, StructArray,
        };
        use arrow::datatypes::DataType;
        use novarocks_scalar_types::owned_resources::layout::{LayoutResourceError, arc_layout};
        let result = super::normalize_sort_key_array_observed::<ConstructionFailure>(
            values,
            Some(declared),
            nan_first,
            &mut |event| {
                match event {
                SortKeyConstruction::Field { source, target } => types.observe(
                    0,
                    &[],
                    crate::exec::chunk::ArrayNormalizationStep::RebuildField {
                        source,
                        target,
                        name: source.name(),
                    },
                ),
                SortKeyConstruction::ArrayTable(count) => owner.request(
                    std::alloc::Layout::array::<arrow::array::ArrayRef>(count).map_err(|_| {
                        ConstructionFailure::Resource(LayoutResourceError::Arithmetic)
                    })?,
                ),
                SortKeyConstruction::FieldTable(count) => types.request(
                    std::alloc::Layout::array::<arrow::datatypes::FieldRef>(count).map_err(
                        |_| ConstructionFailure::Resource(LayoutResourceError::Arithmetic),
                    )?,
                ),
                SortKeyConstruction::SharedFields(count) => types.request(arc_layout(
                    std::alloc::Layout::array::<arrow::datatypes::FieldRef>(count).map_err(
                        |_| ConstructionFailure::Resource(LayoutResourceError::Arithmetic),
                    )?,
                )?),
                SortKeyConstruction::BufferAdoption => self.buffer_adoption(owner),
                SortKeyConstruction::ValueBuffer(bytes) => owner.request(std::alloc::Layout::array::<u8>(bytes).map_err(|_| {
                    novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic
                })?),
                SortKeyConstruction::Work(units) => self.factory.observe_input_work(units),
                SortKeyConstruction::ArrayHeader(ty) => {
                    let layout = match ty {
                        DataType::Int8 => std::alloc::Layout::new::<Int8Array>(),
                        DataType::Float32 => std::alloc::Layout::new::<Float32Array>(),
                        DataType::Float64 => std::alloc::Layout::new::<Float64Array>(),
                        DataType::Decimal128(_, _) => std::alloc::Layout::new::<Decimal128Array>(),
                        DataType::FixedSizeBinary(_) => std::alloc::Layout::new::<FixedSizeBinaryArray>(),
                        DataType::List(_) => std::alloc::Layout::new::<ListArray>(),
                        DataType::LargeList(_) => std::alloc::Layout::new::<LargeListArray>(),
                        DataType::FixedSizeList(_, _) => {
                            std::alloc::Layout::new::<FixedSizeListArray>()
                        }
                        DataType::Struct(_) => std::alloc::Layout::new::<StructArray>(),
                        DataType::Map(_, _) => std::alloc::Layout::new::<MapArray>(),
                        _ => {
                            return Err(ConstructionFailure::InvalidSource(
                                "sort key header constructor has an unsupported source".into(),
                            ));
                        }
                    };
                    owner.request(arc_layout(layout)?)
                }
            }
            },
        )?;
        Ok(result)
    }

    /// The original array concat entry uses the same neutral constructor body
    /// as payload concat. Its temporary source/index structures exit with this
    /// call; only the supplied result scope is retained by the caller.
    pub(crate) fn concat_array(
        &self,
        parts: &[&arrow::array::ArrayRef],
        source: &Chunk,
        retained: &dyn InputConstructionOwner,
    ) -> ExecutionResult<arrow::array::ArrayRef> {
        let temporary = self.begin(source)?;
        let mut temporary_request = |layout| temporary.request(layout);
        let mut temporary_opaque = |bytes| temporary.observe_opaque_upper_bound(bytes);
        let mut retained_request = |layout| retained.request(layout);
        let mut retained_opaque = |bytes| retained.observe_opaque_upper_bound(bytes);
        let mut temporary_creation = novarocks_scalar_types::ValueSchemaCreation::new(
            temporary.storage_lifetime(),
            &mut temporary_request,
            &mut temporary_opaque,
        );
        let mut retained_creation = novarocks_scalar_types::ValueSchemaCreation::new(
            retained.storage_lifetime(),
            &mut retained_request,
            &mut retained_opaque,
        );
        novarocks_functions::selected_copy::preflight_concat_structure_construction(
            parts,
            &mut temporary_creation,
            &mut retained_creation,
            &mut |boundary| self.factory.observe_input_work(usize::from(!boundary)),
        )
        .map_err(concat_failure)?;
        let mut sources =
            self.vector::<&dyn arrow::array::Array>(parts.len(), temporary.as_ref())?;
        sources.extend(parts.iter().map(|array| array.as_ref()));
        self.factory.observe_input_work(0)?;
        let result = arrow::compute::concat(&sources)
            .map_err(|source| failure::arrow(Operation::Concat, source))?;
        self.factory.observe_input_work(0)?;
        Ok(result)
    }

    /// Raw internal sort keys keep their already declared value semantics;
    /// this operation only describes and executes the original Arrow take.
    pub(crate) fn take_array(
        &self,
        array: &arrow::array::ArrayRef,
        indices: &dyn arrow::array::Array,
        source: &Chunk,
        retained: &dyn InputConstructionOwner,
    ) -> ExecutionResult<arrow::array::ArrayRef> {
        use novarocks_functions::selected_copy::{
            CopyIndexView, preflight_take_structure_construction,
        };
        let selection = if let Some(indices) =
            indices.as_any().downcast_ref::<arrow::array::UInt32Array>()
        {
            CopyIndexView::UInt32(indices)
        } else if let Some(indices) = indices.as_any().downcast_ref::<arrow::array::UInt64Array>() {
            CopyIndexView::UInt64(indices)
        } else {
            return Err(ConstructionFailure::InvalidSource(
                "sort original selection has an unsupported index carrier".into(),
            )
            .into());
        };
        let temporary = self.begin(source)?;
        let mut temporary_request = |layout| temporary.request(layout);
        let mut temporary_opaque = |bytes| temporary.observe_opaque_upper_bound(bytes);
        let mut retained_request = |layout| retained.request(layout);
        let mut retained_opaque = |bytes| retained.observe_opaque_upper_bound(bytes);
        let mut temporary_creation = novarocks_scalar_types::ValueSchemaCreation::new(
            temporary.storage_lifetime(),
            &mut temporary_request,
            &mut temporary_opaque,
        );
        let mut retained_creation = novarocks_scalar_types::ValueSchemaCreation::new(
            retained.storage_lifetime(),
            &mut retained_request,
            &mut retained_opaque,
        );
        preflight_take_structure_construction(
            array.as_ref(),
            selection,
            &mut temporary_creation,
            &mut retained_creation,
            &mut |boundary| self.factory.observe_input_work(usize::from(!boundary)),
        )
        .map_err(copy_failure)?;
        self.factory.observe_input_work(0)?;
        let result = arrow::compute::take(array.as_ref(), indices, None)
            .map_err(|source| failure::arrow(Operation::Take, source))?;
        self.factory.observe_input_work(0)?;
        Ok(result)
    }

    pub(crate) fn concat(
        &self,
        chunks: &[Chunk],
        retained: &dyn InputConstructionOwner,
    ) -> ExecutionResult<RecordBatch> {
        self.verify_chunks(chunks)?;
        let first = &chunks[0];
        let temporary = self.begin(first)?;
        let schema = self.concat_schema(chunks, retained)?;
        use std::borrow::Cow;
        let mut needs_projection = false;
        for chunk in chunks {
            needs_projection |= !self.batch_matches_schema(chunk.record_batch(), &schema)?;
        }
        if !needs_projection {
            return self.concat_batch_sequence(
                &schema,
                chunks.iter().map(Chunk::record_batch),
                retained,
                temporary.as_ref(),
            );
        }
        // Only a batch whose actual carrier changes creates new wrappers.
        // Payload buffers and complete signed bindings are unchanged.
        let mut batches = self.vector::<Cow<'_, RecordBatch>>(chunks.len(), temporary.as_ref())?;
        for chunk in chunks {
            if self.batch_matches_schema(chunk.record_batch(), &schema)? {
                batches.push(Cow::Borrowed(chunk.record_batch()));
                continue;
            }
            let mut columns =
                self.vector::<arrow::array::ArrayRef>(schema.fields().len(), temporary.as_ref())?;
            for (ordinal, (array, field)) in chunk
                .record_batch()
                .columns()
                .iter()
                .zip(schema.fields())
                .enumerate()
            {
                let array = if array.data_type() == field.data_type() {
                    array.clone()
                } else {
                    novarocks_functions::array_projection::rebuild_array_observed::<
                        ConstructionFailure,
                        _,
                    >(array, field.data_type(), &mut |step| {
                        retained.observe(ordinal, &[], step)
                    })?
                };
                columns.push(array);
            }
            batches.push(Cow::Owned(
                RecordBatch::try_new_with_options(
                    schema.clone(),
                    columns,
                    &arrow::record_batch::RecordBatchOptions::new()
                        .with_row_count(Some(chunk.len())),
                )
                .map_err(|source| failure::arrow(Operation::Batch, source))?,
            ));
        }
        self.concat_batch_sequence(
            &schema,
            batches.iter().map(Cow::as_ref),
            retained,
            temporary.as_ref(),
        )
    }

    fn concat_batch_sequence<'b, I>(
        &self,
        schema: &arrow::datatypes::SchemaRef,
        batches: I,
        retained: &dyn InputConstructionOwner,
        temporary: &dyn InputConstructionOwner,
    ) -> ExecutionResult<RecordBatch>
    where
        I: Clone + ExactSizeIterator<Item = &'b RecordBatch>,
    {
        let batch_count = batches.len();
        // The original concat_batches container and kernel construction author.
        if !schema.fields().is_empty() {
            temporary.request(std::alloc::Layout::array::<&RecordBatch>(batch_count)
                .map_err(|_| ConstructionFailure::Resource(novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic))?)?;
            retained.request(std::alloc::Layout::array::<arrow::array::ArrayRef>(schema.fields().len())
                .map_err(|_| ConstructionFailure::Resource(novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic))?)?;
        }
        for column in 0..schema.fields().len() {
            temporary.request(std::alloc::Layout::array::<&dyn arrow::array::Array>(batch_count)
                .map_err(|_| ConstructionFailure::Resource(novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic))?)?;
            let mut sources = self.vector::<&arrow::array::ArrayRef>(batch_count, temporary)?;
            sources.extend(batches.clone().map(|batch| batch.column(column)));
            let mut temporary_request = |layout| temporary.request(layout);
            let mut temporary_opaque = |bytes| temporary.observe_opaque_upper_bound(bytes);
            let mut result_request = |layout| retained.request(layout);
            let mut result_opaque = |bytes| retained.observe_opaque_upper_bound(bytes);
            let mut temporary_creation = novarocks_scalar_types::ValueSchemaCreation::new(
                temporary.storage_lifetime(),
                &mut temporary_request,
                &mut temporary_opaque,
            );
            let mut result_creation = novarocks_scalar_types::ValueSchemaCreation::new(
                retained.storage_lifetime(),
                &mut result_request,
                &mut result_opaque,
            );
            novarocks_functions::selected_copy::preflight_concat_structure_construction(
                &sources,
                &mut temporary_creation,
                &mut result_creation,
                &mut |_boundary| self.factory.observe_input_work(1),
            )
            .map_err(concat_failure)?;
        }
        arrow::compute::concat_batches(schema, batches)
            .map_err(|source| failure::arrow(Operation::ConcatBatches, source))
    }

    fn batch_matches_schema(
        &self,
        batch: &RecordBatch,
        schema: &arrow::datatypes::SchemaRef,
    ) -> ExecutionResult<bool> {
        let mut matches = batch.num_columns() == schema.fields().len();
        for (field, actual) in schema.fields().iter().zip(batch.columns()) {
            matches &= novarocks_scalar_types::arrow_data_types_exact_with_profile_observed::<
                ComparisonFailure,
            >(
                field.data_type(),
                actual.data_type(),
                novarocks_scalar_types::ArrowTypeProfile::Value,
                || {
                    self.factory
                        .observe_input_work(1)
                        .map_err(ComparisonFailure::Creator)
                },
            )
            .map_err(ComparisonFailure::into_execution)?;
        }
        Ok(matches)
    }

    fn concat_schema(
        &self,
        chunks: &[Chunk],
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<arrow::datatypes::SchemaRef> {
        use crate::exec::chunk::ChunkSlotSchema;
        use crate::exec::operators::project_processor::{
            project_field_owned, project_reserve, project_schema_owned,
        };
        use std::borrow::Cow;
        let mut unchanged = true;
        for chunk in chunks {
            for (declared, actual) in self
                .output
                .slots()
                .iter()
                .zip(chunk.record_batch().columns())
            {
                unchanged &=
                    novarocks_scalar_types::arrow_data_types_exact_with_profile_observed::<
                        ComparisonFailure,
                    >(
                        declared.data_type(),
                        actual.data_type(),
                        novarocks_scalar_types::ArrowTypeProfile::Value,
                        || {
                            self.factory
                                .observe_input_work(1)
                                .map_err(ComparisonFailure::Creator)
                        },
                    )
                    .map_err(ComparisonFailure::into_execution)?;
            }
        }
        if unchanged {
            return Ok(self.output.arrow_schema_ref());
        }
        let first = &chunks[0];
        let mut slots = project_reserve(self.output.slots().len(), owner)?;
        for (ordinal, declared) in self.output.slots().iter().enumerate() {
            let mut carrier = Cow::Borrowed(first.record_batch().column(ordinal).data_type());
            for chunk in &chunks[1..] {
                let merged =
                    match novarocks_functions::array_projection::merge_execution_carriers_observed::<
                        ConstructionFailure,
                        _,
                    >(
                        carrier.as_ref(),
                        chunk.record_batch().column(ordinal).data_type(),
                        &mut |step| owner.observe(ordinal, &[], step),
                    )? {
                        Cow::Owned(merged) => Some(merged),
                        Cow::Borrowed(_) => None,
                    };
                if let Some(merged) = merged {
                    carrier = Cow::Owned(merged);
                }
            }
            let field = project_field_owned(
                first.chunk_schema().slots()[ordinal].field(),
                carrier.as_ref(),
                declared.name(),
                declared.nullable(),
                owner,
            )?;
            slots.push(ChunkSlotSchema::try_new_typed_observed::<
                ConstructionFailure,
                _,
            >(
                declared.slot_id(),
                field,
                declared.typed_binding().clone(),
                declared.unique_id(),
                owner.storage_lifetime(),
                |step| owner.observe(ordinal, &[], step),
            )?);
        }
        Ok(project_schema_owned(slots, owner.storage_lifetime(), owner)?.arrow_schema_ref())
    }

    pub(crate) fn source_type_storage(
        &self,
        source: &Chunk,
        types: &dyn InputConstructionOwner,
    ) -> ExecutionResult<novarocks_scalar_types::ValueTypeStorageLifetime> {
        let mut storage = types.storage_lifetime();
        for slot in source.chunk_schema().slots() {
            self.factory.observe_input_work(1)?;
            storage = storage.retaining_observed::<ConstructionFailure>(
                &slot
                    .typed_binding()
                    .layout()
                    .arrow_backing_storage_lifetime(),
                |layout| types.request(layout),
            )?;
        }
        Ok(storage)
    }

    pub(crate) fn begin(&self, source: &Chunk) -> ExecutionResult<Box<dyn InputConstructionOwner>> {
        Ok(self.factory.begin_input_construction(source)?)
    }

    // The original Arrow operation has already authored the payload. This
    // method governs only the actual Chunk columns and RecordBatch wrapper;
    // the operation's own array/header construction is a separate preflight.
    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn publish(
        &self,
        batch: RecordBatch,
        source: &Chunk,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<Chunk> {
        let storage = owner
            .storage_lifetime()
            .retaining_observed(&source.array_type_storage_lifetime(), |layout| {
                owner.request(layout)
            })?;
        self.publish_with_storage(batch, source, storage, owner)
    }

    pub(crate) fn publish_with_storage(
        &self,
        batch: RecordBatch,
        source: &Chunk,
        storage: novarocks_scalar_types::ValueTypeStorageLifetime,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<Chunk> {
        use crate::exec::operators::project_processor::{
            ProjectEncodingSource, materialize_project_output_owned,
        };
        if self.batch_matches_schema(&batch, &self.output.arrow_schema_ref())? {
            let (_, columns, rows) = batch.into_parts();
            return Ok(Chunk::try_new_typed_with_columns_owned_observed::<
                ConstructionFailure,
                _,
            >(
                self.output.clone(),
                columns,
                rows,
                storage,
                |step| owner.observe(0, &[], step),
            )?);
        }
        let (schema, columns, rows) = batch.into_parts();
        materialize_project_output_owned(
            columns,
            rows,
            self.output.clone(),
            |ordinal| Ok(source.chunk_schema().slots()[ordinal].typed_binding()),
            |ordinal| {
                Ok(ProjectEncodingSource::OriginalField(
                    &schema.fields()[ordinal],
                ))
            },
            storage,
            owner,
        )
    }
}

fn copy_failure(
    error: novarocks_functions::selected_copy::CopyConstructionError<ConstructionFailure>,
) -> crate::runtime::task::ExecutionFailure {
    use novarocks_functions::selected_copy::CopyConstructionError;
    match error {
        CopyConstructionError::Creator(cause) => cause.into(),
        CopyConstructionError::Resource(cause) => ConstructionFailure::Resource(cause).into(),
        CopyConstructionError::Copy(cause) => cause.into_kernel().into(),
    }
}

fn concat_failure(
    error: novarocks_functions::selected_copy::ConcatStructureFailure<ConstructionFailure>,
) -> crate::runtime::task::ExecutionFailure {
    match error {
        novarocks_functions::selected_copy::ConcatStructureFailure::Construction(cause) => {
            copy_failure(cause)
        }
        novarocks_functions::selected_copy::ConcatStructureFailure::ValueType(cause) => {
            crate::runtime::task::ExecutionFailure::from_domain(cause)
        }
        novarocks_functions::selected_copy::ConcatStructureFailure::Source(cause) => {
            ConstructionFailure::from(cause).into()
        }
    }
}

#[cfg(novarocks_dev_controls)]
pub mod test_support;

#[cfg(test)]
mod tests;
