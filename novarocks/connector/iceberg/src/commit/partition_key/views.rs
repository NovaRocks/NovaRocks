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

//! Scoped Arrow offsets input for Iceberg partition transforms.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StructArray, UInt64Array, new_null_array};
use arrow::compute::take_record_batch;
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema as ArrowSchema};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_connector_api::connector::ConnectorExecutionResources;
use novarocks_value_arrays::{
    ByteLayout, ValueError,
    build::{ValueBuilder, WriteFailure},
    control::{global_growth, uncontrolled},
};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::iceberg::arrow::{
    PROJECTED_PARTITION_VALUE_COLUMN, PartitionValueCalculator, RecordBatchPartitionSplitter,
    type_to_arrow_type,
};
use crate::iceberg::spec::{
    PartitionKey, PartitionSpec, PartitionSpecRef, Schema, SchemaRef, StructType, Transform, Type,
    UnboundPartitionSpec,
};

use super::sdk_layout_error;

pub(super) struct PartitionValues {
    calculator: PartitionValueCalculator,
    sources: BTreeSet<i32>,
    with_void: Option<FullPartition>,
}

struct FullPartition {
    logical: StructType,
    fields: Fields,
    transformed: Vec<bool>,
}

type ProjectedFields = (Vec<FieldRef>, Vec<ArrayRef>);

enum ProjectionError {
    Failure(ConnectorError),
    Full,
}

impl From<ConnectorError> for ProjectionError {
    fn from(error: ConnectorError) -> Self {
        Self::Failure(error)
    }
}

fn internal(error: impl ToString) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Internal, error.to_string())
}

fn value_error(error: ValueError) -> ConnectorError {
    let kind = match error {
        ValueError::Allocation { .. } => ConnectorErrorKind::ResourceExhausted,
        ValueError::Representation(_) => ConnectorErrorKind::InvalidRequest,
        _ => ConnectorErrorKind::Internal,
    };
    ConnectorError::from_domain(kind, error)
}

impl PartitionValues {
    pub(super) fn new(spec: &PartitionSpec, schema: &Schema) -> Result<Self, ConnectorError> {
        let transformed = spec
            .fields()
            .iter()
            .map(|field| field.transform != Transform::Void)
            .collect::<Vec<_>>();
        let active_fields = || {
            spec.fields()
                .iter()
                .zip(&transformed)
                .filter_map(|(field, &active)| active.then_some(field))
        };
        let sources = active_fields().map(|field| field.source_id).collect();
        if transformed.iter().all(|&active| active) {
            let calculator =
                PartitionValueCalculator::try_new(spec, schema).map_err(sdk_layout_error)?;
            return Ok(Self {
                calculator,
                sources,
                with_void: None,
            });
        }
        // Void slots depend only on the original partition declaration. Their
        // source may contain nested views or be read by another transform.
        let logical = spec.partition_type(schema).map_err(sdk_layout_error)?;
        let DataType::Struct(fields) =
            type_to_arrow_type(&Type::Struct(logical.clone())).map_err(sdk_layout_error)?
        else {
            return Err(internal("Iceberg partition layout is not a struct"));
        };
        let active = UnboundPartitionSpec::builder()
            .with_spec_id(spec.spec_id())
            .add_partition_fields(active_fields().cloned().map(|field| field.into_unbound()))
            .map_err(sdk_layout_error)?
            .build()
            .bind(Arc::new(schema.clone()))
            .map_err(sdk_layout_error)?;
        let calculator =
            PartitionValueCalculator::try_new(&active, schema).map_err(sdk_layout_error)?;
        Ok(Self {
            calculator,
            sources,
            with_void: Some(FullPartition {
                logical,
                fields,
                transformed,
            }),
        })
    }

    pub(super) fn uses_source(&self, id: i32) -> bool {
        self.sources.contains(&id)
    }

    pub(super) fn literal_type(&self) -> &StructType {
        self.with_void
            .as_ref()
            .map_or_else(|| self.calculator.partition_type(), |full| &full.logical)
    }

    fn finish_values(&self, values: ArrayRef) -> Result<ArrayRef, ConnectorError> {
        let Some(full) = self.with_void.as_ref() else {
            return Ok(values);
        };
        let values = values
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| internal("Iceberg computed partition values are not a StructArray"))?;
        let mut computed = values.columns().iter();
        let mut columns = Vec::with_capacity(full.fields.len());
        for (field, &active) in full.fields.iter().zip(&full.transformed) {
            let column = if active {
                computed
                    .next()
                    .ok_or_else(|| internal("Iceberg partition transform omitted its field"))?
                    .clone()
            } else {
                new_null_array(field.data_type(), values.len())
            };
            columns.push(column);
        }
        Ok(Arc::new(
            StructArray::try_new_with_length(full.fields.clone(), columns, None, values.len())
                .map_err(internal)?,
        ))
    }

    pub(super) fn visit(
        &self,
        batch: &RecordBatch,
        visit: &mut impl FnMut(&RecordBatch, ArrayRef) -> Result<(), ConnectorError>,
    ) -> Result<(), ConnectorError> {
        match self.project(batch) {
            Ok(projected) => {
                let values = self
                    .calculator
                    .calculate(projected.as_ref().unwrap_or(batch))
                    .map_err(sdk_layout_error)?;
                drop(projected);
                visit(batch, self.finish_values(values)?)
            }
            Err(ProjectionError::Failure(error)) => Err(error),
            Err(ProjectionError::Full) => {
                // Arrow offsets belong to this temporary partition projection.
                // Recalculate two complete row windows within the same original
                // data batch when the offset domain cannot hold their union.
                let midpoint = batch.num_rows() / 2;
                if midpoint == 0 {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "Iceberg partition source value exceeds its offset layout",
                    ));
                }
                self.visit(&batch.slice(0, midpoint), visit)?;
                self.visit(&batch.slice(midpoint, batch.num_rows() - midpoint), visit)
            }
        }
    }

    fn project(&self, batch: &RecordBatch) -> Result<Option<RecordBatch>, ProjectionError> {
        let schema = batch.schema_ref();
        let projected = self.project_fields(schema.fields(), batch.columns(), &|_| false)?;
        let Some((fields, arrays)) = projected else {
            return Ok(None);
        };
        RecordBatch::try_new_with_options(
            Arc::new(ArrowSchema::new_with_metadata(
                fields,
                schema.metadata().clone(),
            )),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map(Some)
        .map_err(|error| internal(error).into())
    }

    fn project_fields(
        &self,
        fields: &[FieldRef],
        arrays: &[ArrayRef],
        inactive: &dyn Fn(usize) -> bool,
    ) -> Result<Option<ProjectedFields>, ProjectionError> {
        let mut projected: Option<ProjectedFields> = None;
        for (index, (field, array)) in fields.iter().zip(arrays).enumerate() {
            let changed = self.project_field(field, array, inactive)?;
            if let Some((field, array)) = changed {
                let (new_fields, new_arrays) = projected.get_or_insert_with(|| {
                    let mut new_fields = Vec::with_capacity(fields.len());
                    let mut new_arrays = Vec::with_capacity(arrays.len());
                    new_fields.extend(fields[..index].iter().cloned());
                    new_arrays.extend(arrays[..index].iter().cloned());
                    (new_fields, new_arrays)
                });
                new_fields.push(field);
                new_arrays.push(array);
            } else if let Some((new_fields, new_arrays)) = projected.as_mut() {
                new_fields.push(field.clone());
                new_arrays.push(array.clone());
            }
        }
        Ok(projected)
    }

    fn project_field(
        &self,
        field: &FieldRef,
        array: &ArrayRef,
        inactive: &dyn Fn(usize) -> bool,
    ) -> Result<Option<(FieldRef, ArrayRef)>, ProjectionError> {
        if let DataType::Struct(fields) = field.data_type() {
            let source = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| internal("Iceberg partition source is not a StructArray"))?;
            let inactive = |row| source.is_null(row) || inactive(row);
            let Some((fields, columns)) =
                self.project_fields(fields, source.columns(), &inactive)?
            else {
                return Ok(None);
            };
            let array: ArrayRef = Arc::new(
                StructArray::try_new_with_length(
                    fields.into(),
                    columns,
                    source.nulls().cloned(),
                    source.len(),
                )
                .map_err(internal)?,
            );
            return Ok(Some((
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(array.data_type().clone()),
                ),
                array,
            )));
        }
        let layout = match field.data_type() {
            DataType::Utf8View => ByteLayout::Utf8,
            DataType::BinaryView => ByteLayout::LargeBinary,
            _ => return Ok(None),
        };
        let id = field
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .and_then(|id| id.parse::<i32>().ok())
            .ok_or_else(|| {
                internal("Iceberg partition input field is missing its original field ID")
            })?;
        if !self.uses_source(id) {
            return Ok(None);
        }
        let mut output = ValueBuilder::new(layout);
        for row in 0..array.len() {
            let append = if inactive(row) {
                output.append_null(&mut global_growth, &mut uncontrolled)
            } else {
                output.append_array_value(
                    array.as_ref(),
                    row,
                    &mut global_growth,
                    &mut uncontrolled,
                )
            };
            match append {
                Ok(()) => (),
                Err(WriteFailure::Full) => return Err(ProjectionError::Full),
                Err(WriteFailure::Failure(error)) => {
                    return Err(value_error(error.into_error()).into());
                }
            }
        }
        let array = output.finish().map_err(value_error)?.array;
        let field = field
            .as_ref()
            .clone()
            .with_data_type(layout.data_type())
            .with_nullable(field.is_nullable() || array.null_count() != 0);
        Ok(Some((Arc::new(field), array)))
    }
}

/// Feed the SDK only its partition values and row coordinates. Selecting those
/// coordinates against the original batch keeps every payload column, including
/// a user column named `_partition`, on its original Arrow layout.
pub(in crate::commit) struct PartitionRows {
    projection: PartitionValues,
    grouping: RecordBatchPartitionSplitter,
    resources: Option<ConnectorExecutionResources>,
}

impl PartitionRows {
    pub(in crate::commit) fn new(
        schema: SchemaRef,
        spec: PartitionSpecRef,
    ) -> Result<Self, ConnectorError> {
        let projection = PartitionValues::new(&spec, &schema)?;
        let grouping = RecordBatchPartitionSplitter::try_new_with_precomputed_values(schema, spec)
            .map_err(sdk_layout_error)?;
        Ok(Self {
            projection,
            grouping,
            resources: None,
        })
    }

    pub(in crate::commit) fn install_resources(&mut self, resources: ConnectorExecutionResources) {
        self.resources = Some(resources);
    }

    pub(in crate::commit) fn split(
        &self,
        batch: &RecordBatch,
    ) -> Result<Vec<(PartitionKey, RecordBatch)>, ConnectorError> {
        let mut output = Vec::new();
        self.projection.visit(batch, &mut |original, partition| {
            let fields = [
                Field::new("row_index", DataType::UInt64, false),
                Field::new(
                    PROJECTED_PARTITION_VALUE_COLUMN,
                    partition.data_type().clone(),
                    false,
                ),
            ];
            let count = original.num_rows();
            let layout = std::alloc::Layout::array::<u64>(count).map_err(|_| {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "Iceberg partition row-index layout exceeds address space",
                )
            })?;
            let mut indices = Vec::new();
            let mut allocate = || {
                indices.try_reserve_exact(count).map_err(|error| {
                    ConnectorError::new(ConnectorErrorKind::ResourceExhausted, error.to_string())
                })
            };
            match &self.resources {
                Some(resources) => resources.allocate_exact(layout, allocate)?,
                None => allocate()?,
            }
            indices.extend((0..count).map(|row| row as u64));
            let indices = UInt64Array::from(indices);
            let grouping_input = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(fields.to_vec())),
                vec![Arc::new(indices), partition],
            )
            .map_err(internal)?;
            let partitioned = self
                .grouping
                .split(&grouping_input)
                .map_err(sdk_layout_error)?;
            for (key, row_indices) in partitioned {
                let selected = take_record_batch(original, row_indices.column(0).as_ref())
                    .map_err(internal)?;
                output.push((key, selected));
            }
            Ok(())
        })?;
        Ok(output)
    }
}
