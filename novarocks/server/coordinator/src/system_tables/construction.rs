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

//! Snapshot data inside the original planning CPU body. This is retained input,
//! not a task owner: the existing CPU source owns execution, close and health.
use super::source::{MaterializedSystemTableBatch, SystemTableRow, SystemValue, SystemValueRef};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::statement_error::StatementError;
use novarocks_query::system_tables::{SystemTableError, SystemTableSnapshot};
use novarocks_query_results::{ResultPayloadBytes, ResultWindowAlias};
use novarocks_scalar_types::owned_resources::layout::{LayoutResourceError, arc_layout};
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, CompilePhase};
use novarocks_sql::{compiler::SqlCompileControl, system_table::SystemTableDeclaration};
use std::{alloc::Layout, fmt, sync::Arc};

pub(crate) fn control_error(cause: CompileControlError) -> SystemTableError {
    let kind = match cause.failure_fact().class() {
        FailureClass::Resource => ConnectorErrorKind::ResourceExhausted,
        FailureClass::Control => ConnectorErrorKind::Interrupted,
        FailureClass::Data | FailureClass::Representation => ConnectorErrorKind::CorruptData,
        FailureClass::Dependency => ConnectorErrorKind::Unavailable,
        FailureClass::Unsupported => ConnectorErrorKind::Unsupported,
        FailureClass::Invariant | FailureClass::Unexpected => ConnectorErrorKind::Internal,
    };
    ConnectorError::from_domain_static(kind, cause, "System table construction refused").into()
}
pub(super) fn work_error(error: StatementError) -> SystemTableError {
    control_error(CompileControlError::Source(
        novarocks_failure_types::SharedFailureCause::new(error),
    ))
}
fn overflow() -> SystemTableError {
    work_error(StatementError::ArithmeticOverflow)
}
pub(crate) fn array_layout<T>(count: usize) -> Result<Layout, SystemTableError> {
    Layout::array::<T>(count).map_err(|_| overflow())
}
pub(crate) fn layout_error(error: LayoutResourceError) -> SystemTableError {
    control_error(CompileControlError::from_domain(error))
}
fn reserve(bytes: &mut ResultPayloadBytes, additional: usize) -> Result<(), SystemTableError> {
    bytes
        .try_grow(u64::try_from(additional).map_err(|_| overflow())?)
        .map_err(|e| work_error(e.into()))
}
fn release(bytes: &mut ResultPayloadBytes, destroyed: usize) {
    bytes
        .release_destroyed(u64::try_from(destroyed).expect("previously admitted input extent"))
        .expect("original system table input receipt");
}
fn extent_add(a: usize, b: usize) -> Result<usize, SystemTableError> {
    a.checked_add(b).ok_or_else(overflow)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RowStage {
    Staged,
    FlushRequired,
}

pub(super) fn validate_value(
    value: SystemValueRef<'_>,
    ty: &arrow::datatypes::DataType,
    nullable: bool,
) -> Result<(), SystemTableError> {
    use arrow::datatypes::{DataType, TimeUnit};
    let valid = match value {
        SystemValueRef::Null => nullable,
        SystemValueRef::Utf8(_) | SystemValueRef::FormattedText(_) => {
            matches!(ty, DataType::Utf8 | DataType::Utf8View)
        }
        SystemValueRef::Int64(_) => *ty == DataType::Int64,
        SystemValueRef::Float64(_) => *ty == DataType::Float64,
        SystemValueRef::Boolean(_) => *ty == DataType::Boolean,
        SystemValueRef::TimestampNanos(_) => {
            matches!(ty, DataType::Timestamp(TimeUnit::Nanosecond, _))
        }
        SystemValueRef::TimestampMillis(_) => {
            matches!(ty, DataType::Timestamp(TimeUnit::Millisecond, _))
        }
        SystemValueRef::ZonedTimestamp(_) => *ty == DataType::FixedSizeBinary(14),
        SystemValueRef::Utf8List(_) => {
            matches!(ty, DataType::List(child) if matches!(child.data_type(), DataType::Utf8 | DataType::Utf8View) && !child.is_nullable())
        }
        SystemValueRef::Float64Map(_) => {
            matches!(ty, DataType::Map(entries, _) if matches!(entries.data_type(), DataType::Struct(fields) if fields.iter().all(|field| *field.data_type() == DataType::Float64)))
        }
    };
    if valid {
        Ok(())
    } else {
        Err(SystemTableError::Internal(
            "system-table value violates its declared type or nullability".into(),
        ))
    }
}
fn value_extent(value: SystemValueRef<'_>) -> Result<(usize, usize, usize), SystemTableError> {
    match value {
        SystemValueRef::Utf8(value) => Ok((value.len(), 0, value.len())),
        SystemValueRef::FormattedText(value) => {
            let len = formatted_extent(value)?;
            Ok((len, 0, len))
        }
        SystemValueRef::Utf8List(values) => {
            let payload = values
                .iter()
                .try_fold(0usize, |n, value| extent_add(n, value.len()))?;
            Ok((
                payload,
                values.len(),
                extent_add(array_layout::<String>(values.len())?.size(), payload)?,
            ))
        }
        SystemValueRef::Float64Map(entries) => Ok((
            0,
            entries.len(),
            array_layout::<(f64, f64)>(entries.len())?.size(),
        )),
        _ => Ok((0, 0, 0)),
    }
}
struct TextExtent(Option<usize>);

impl fmt::Write for TextExtent {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.0 = self.0.and_then(|len| len.checked_add(text.len()));
        self.0.ok_or(fmt::Error).map(|_| ())
    }
}

fn formatted_extent(value: &dyn fmt::Display) -> Result<usize, SystemTableError> {
    let mut extent = TextExtent(Some(0));
    let result = fmt::write(&mut extent, format_args!("{value}"));
    let len = extent.0.ok_or_else(overflow)?;
    result.map_err(|_| metadata_format_error())?;
    Ok(len)
}

fn metadata_format_error() -> SystemTableError {
    SystemTableError::Internal("system-table metadata value has no valid rendering".into())
}

struct ExactTextWriter<'a> {
    output: &'a mut String,
    limit: usize,
}

impl fmt::Write for ExactTextWriter<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if text.len() > self.limit - self.output.len() {
            return Err(fmt::Error);
        }
        self.output.push_str(text);
        Ok(())
    }
}

fn copy_formatted(value: &dyn fmt::Display) -> Result<String, SystemTableError> {
    let extent = formatted_extent(value)?;
    let mut output = String::new();
    output
        .try_reserve_exact(extent)
        .map_err(|_| control_error(CompileControlError::ResourceExhausted))?;
    let mut writer = ExactTextWriter {
        output: &mut output,
        limit: extent,
    };
    fmt::write(&mut writer, format_args!("{value}")).map_err(|_| metadata_format_error())?;
    if output.len() != extent {
        return Err(metadata_format_error());
    }
    Ok(output)
}

fn copy_text(value: &str) -> Result<String, SystemTableError> {
    let mut owned = String::new();
    owned
        .try_reserve_exact(value.len())
        .map_err(|_| control_error(CompileControlError::ResourceExhausted))?;
    owned.push_str(value);
    Ok(owned)
}
pub(super) fn copy_value(value: SystemValueRef<'_>) -> Result<SystemValue, SystemTableError> {
    Ok(match value {
        SystemValueRef::Null => SystemValue::Null,
        SystemValueRef::Utf8(value) => SystemValue::Utf8(copy_text(value)?),
        SystemValueRef::FormattedText(value) => SystemValue::Utf8(copy_formatted(value)?),
        SystemValueRef::Int64(value) => SystemValue::Int64(value),
        SystemValueRef::Float64(value) => SystemValue::Float64(value),
        SystemValueRef::Boolean(value) => SystemValue::Boolean(value),
        SystemValueRef::TimestampMillis(value) => SystemValue::TimestampMillis(value),
        SystemValueRef::TimestampNanos(value) => SystemValue::TimestampNanos(value),
        SystemValueRef::ZonedTimestamp(value) => SystemValue::ZonedTimestamp(value),
        SystemValueRef::Utf8List(values) => {
            let mut copied = Vec::new();
            copied
                .try_reserve_exact(values.len())
                .map_err(|_| control_error(CompileControlError::ResourceExhausted))?;
            for value in values {
                copied.push(copy_text(value)?);
            }
            SystemValue::Utf8List(copied)
        }
        SystemValueRef::Float64Map(entries) => {
            let mut copied = Vec::new();
            copied
                .try_reserve_exact(entries.len())
                .map_err(|_| control_error(CompileControlError::ResourceExhausted))?;
            copied.extend_from_slice(entries);
            SystemValue::Float64Map(copied)
        }
    })
}
pub(crate) struct SystemTableCpuStaging {
    // Destruction order matters: real containers die before the input receipt.
    rows: Vec<SystemTableRow>,
    batches: Vec<MaterializedSystemTableBatch>,
    required_columns: Vec<usize>,
    column_bytes: Vec<(usize, usize)>,
    input_bytes: ResultPayloadBytes,
    live_row_bytes: usize,
    declaration: Arc<SystemTableDeclaration>,
    root: StatementContext,
    window: ResultWindowAlias,
    control: SqlCompileControl,
}
impl SystemTableCpuStaging {
    pub(crate) fn new(
        declaration: Arc<SystemTableDeclaration>,
        required: &[usize],
        root: StatementContext,
        window: ResultWindowAlias,
        control: SqlCompileControl,
    ) -> Result<Self, SystemTableError> {
        if !window.belongs_to(root.results()) {
            return Err(work_error(StatementError::Conflict));
        }
        root.check().map_err(work_error)?;
        novarocks_scalar_types::PureCompileControl::checkpoint(
            &control,
            CompilePhase::LowerProgram,
            0,
        )
        .map_err(control_error)?;
        if required
            .iter()
            .any(|ordinal| *ordinal >= declaration.columns.len())
        {
            return Err(SystemTableError::InvalidRequest(
                "system table projection ordinal is outside declaration".into(),
            ));
        }
        let mut input_bytes = window
            .track_snapshot_bytes(0)
            .map_err(|e| work_error(e.into()))?;
        reserve(
            &mut input_bytes,
            extent_add(
                array_layout::<usize>(required.len())?.size(),
                array_layout::<(usize, usize)>(required.len())?.size(),
            )?,
        )?;
        let mut required_columns = Vec::new();
        required_columns
            .try_reserve_exact(required.len())
            .map_err(|_| control_error(CompileControlError::ResourceExhausted))?;
        required_columns.extend_from_slice(required);
        let mut column_bytes = Vec::new();
        column_bytes
            .try_reserve_exact(required.len())
            .map_err(|_| control_error(CompileControlError::ResourceExhausted))?;
        column_bytes.resize(required.len(), (0, 0));
        Ok(Self {
            rows: Vec::new(),
            batches: Vec::new(),
            required_columns,
            column_bytes,
            input_bytes,
            live_row_bytes: 0,
            declaration,
            root,
            window,
            control,
        })
    }
    pub(crate) fn stage_row(
        &mut self,
        values: &[SystemValueRef<'_>],
    ) -> Result<RowStage, SystemTableError> {
        self.root.check().map_err(work_error)?;
        novarocks_scalar_types::PureCompileControl::checkpoint(
            &self.control,
            CompilePhase::LowerProgram,
            0,
        )
        .map_err(control_error)?;
        let mut row_bytes = array_layout::<SystemValue>(self.required_columns.len())?.size();
        for (column, &ordinal) in self.required_columns.iter().enumerate() {
            let value = values.get(ordinal).ok_or_else(|| {
                SystemTableError::InvalidRequest(
                    "system table row is narrower than its declaration".into(),
                )
            })?;
            let declared = &self.declaration.columns[ordinal].value_type;
            validate_value(*value, declared.data_type(), declared.nullable())?;
            let (payload, items, owned_bytes) = value_extent(*value)?;
            let (old_payload, old_items) = self.column_bytes[column];
            let total_payload = extent_add(old_payload, payload)?;
            let value_extent = match declared.data_type() {
                arrow::datatypes::DataType::Utf8View => payload,
                arrow::datatypes::DataType::List(child)
                    if *child.data_type() == arrow::datatypes::DataType::Utf8View =>
                {
                    match value {
                        SystemValueRef::Utf8List(values) => {
                            values.iter().map(|value| value.len()).max().unwrap_or(0)
                        }
                        _ => 0,
                    }
                }
                _ => total_payload,
            };
            if value_extent > i32::MAX as usize || extent_add(old_items, items)? > i32::MAX as usize
            {
                if !self.rows.is_empty() {
                    return Ok(RowStage::FlushRequired);
                }
                return Err(SystemTableError::InvalidRequest(
                    "system table value exceeds Arrow offset width".into(),
                ));
            }
            row_bytes = extent_add(row_bytes, owned_bytes)?;
        }
        let old_capacity = self.rows.capacity();
        let grow = self.rows.len() == old_capacity;
        let next_capacity = if grow {
            old_capacity.max(1).checked_mul(2).ok_or_else(overflow)?
        } else {
            old_capacity
        };
        let top_bytes = if grow {
            array_layout::<SystemTableRow>(next_capacity)?.size()
        } else {
            0
        };
        let requested = extent_add(row_bytes, top_bytes)?;
        reserve(&mut self.input_bytes, requested).inspect_err(|_| {
            tracing::debug!(
                schema = %self.declaration.schema,
                table = %self.declaration.table,
                requested_bytes = requested,
                retained_bytes = self.window.retained_payload_bytes(),
                "System-table row staging refused by the original window"
            );
        })?;
        if grow {
            self.rows
                .try_reserve_exact(next_capacity - self.rows.len())
                .map_err(|_| control_error(CompileControlError::ResourceExhausted))?;
            release(
                &mut self.input_bytes,
                array_layout::<SystemTableRow>(old_capacity)?.size(),
            );
        }
        let mut row = Vec::new();
        row.try_reserve_exact(self.required_columns.len())
            .map_err(|_| control_error(CompileControlError::ResourceExhausted))?;
        for &ordinal in &self.required_columns {
            row.push(copy_value(values[ordinal])?);
        }
        for (column, value) in row.iter().enumerate() {
            let (payload, items, _) = value_extent(value.as_ref())?;
            self.column_bytes[column].0 += payload;
            self.column_bytes[column].1 += items;
        }
        self.live_row_bytes = extent_add(self.live_row_bytes, row_bytes)?;
        self.rows.push(row);
        Ok(RowStage::Staged)
    }
    pub(crate) fn flush(&mut self) -> Result<(), SystemTableError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let old_capacity = self.batches.capacity();
        if self.batches.len() == old_capacity {
            let count = old_capacity.max(1).checked_mul(2).ok_or_else(overflow)?;
            reserve(
                &mut self.input_bytes,
                array_layout::<MaterializedSystemTableBatch>(count)?.size(),
            )?;
            self.batches
                .try_reserve_exact(count - self.batches.len())
                .map_err(|_| control_error(CompileControlError::ResourceExhausted))?;
            release(
                &mut self.input_bytes,
                array_layout::<MaterializedSystemTableBatch>(old_capacity)?.size(),
            );
        }
        let batch = crate::query_execution::required_constant_eval::with_root_value_creation(
            &self.root,
            &self.window,
            &self.control,
            |creation| {
                super::batch::build_system_table_batch(
                    &self.declaration,
                    &self.required_columns,
                    &self.rows,
                    creation,
                    &self.control,
                )
                .inspect_err(|_| {
                    tracing::debug!(
                        schema = %self.declaration.schema,
                        table = %self.declaration.table,
                        rows = self.rows.len(),
                        staged_row_bytes = self.live_row_bytes,
                        retained_bytes = self.window.retained_payload_bytes(),
                        "System-table Arrow batch construction refused"
                    );
                })
                .map(|batch| MaterializedSystemTableBatch {
                    batch,
                    storage: creation.storage_lifetime(),
                })
            },
        )
        .map_err(control_error)??;
        tracing::debug!(
            schema = %self.declaration.schema,
            table = %self.declaration.table,
            rows = self.rows.len(),
            staged_row_bytes = self.live_row_bytes,
            retained_bytes = self.window.retained_payload_bytes(),
            "System-table batch and staged rows coexist in the original window"
        );
        self.batches.push(batch);
        self.rows.clear();
        release(&mut self.input_bytes, self.live_row_bytes);
        self.live_row_bytes = 0;
        self.column_bytes.fill((0, 0));
        Ok(())
    }
    #[cfg(test)]
    fn stage_text_row<const N: usize>(
        &mut self,
        values: &[Option<&str>; N],
    ) -> Result<RowStage, SystemTableError> {
        self.stage_row(&values.map(SystemValueRef::from))
    }
    #[cfg(test)]
    pub(crate) fn first_field_for_test(&self) -> Option<std::sync::Weak<arrow::datatypes::Field>> {
        self.batches
            .first()
            .and_then(|batch| batch.batch.schema().fields().first().map(Arc::downgrade))
    }
    pub(crate) fn finish(mut self) -> Result<SystemTableSnapshot, SystemTableError> {
        self.flush()?;
        crate::query_execution::required_constant_eval::with_root_value_creation(
            &self.root,
            &self.window,
            &self.control,
            |creation| {
                let count = self.batches.len();
                creation
                    .request_layout(array_layout::<arrow::record_batch::RecordBatch>(count)?)
                    .map_err(control_error)?;
                creation
                    .request_layout(
                        arc_layout(array_layout::<arrow::record_batch::RecordBatch>(count)?)
                            .map_err(layout_error)?,
                    )
                    .map_err(control_error)?;
                let mut work =
                    CompileCheckpoints::try_new(&self.control, CompilePhase::LowerProgram)
                        .map_err(control_error)?;
                let storage = creation
                    .storage_lifetime()
                    .retaining_flat_observed(
                        self.batches
                            .iter()
                            .map(|batch| Ok::<_, StorageRefusal>(&batch.storage)),
                        |layout| creation.request_layout(layout).map_err(StorageRefusal),
                        &mut work,
                    )
                    .map_err(|error| control_error(error.0))?;
                let mut batches = Vec::new();
                batches
                    .try_reserve_exact(count)
                    .map_err(|_| control_error(CompileControlError::ResourceExhausted))?;
                for batch in self.batches.drain(..) {
                    batches.push(batch.batch);
                }
                let batches: Arc<[arrow::record_batch::RecordBatch]> = batches.into();
                work.finish().map_err(control_error)?;
                SystemTableSnapshot::try_new(batches, storage)
            },
        )
        .map_err(control_error)?
    }
}
struct StorageRefusal(CompileControlError);
impl From<CompileControlError> for StorageRefusal {
    fn from(error: CompileControlError) -> Self {
        Self(error)
    }
}
impl From<LayoutResourceError> for StorageRefusal {
    fn from(error: LayoutResourceError) -> Self {
        Self(CompileControlError::from_domain(error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_query::system_tables::{SystemTableLookup, SystemTableRegistry};
    use novarocks_sql::system_table::SystemTableBinding;
    fn declaration() -> Arc<SystemTableDeclaration> {
        let registry = SystemTableRegistry::try_new([]).unwrap();
        let SystemTableLookup::Declared(declaration) = registry.declare(
            &SystemTableBinding::Catalog("ice".into()),
            "information_schema",
            "tables",
        ) else {
            panic!("table declaration");
        };
        declaration
    }
    #[test]
    fn original_window_funds_projected_batches_and_is_retained_by_snapshot_aliases() {
        let (_control, root, capacity, _positions) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let window = capacity.try_window_alias().unwrap();
        assert_eq!(window.retained_payload_bytes(), 0);
        let mut staging = SystemTableCpuStaging::new(
            declaration(),
            &[3, 1],
            root.statement.clone(),
            window.clone(),
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        for _ in 0..3 {
            staging
                .stage_text_row(&[Some("ice"), Some("db"), Some("orders"), Some("BASE TABLE")])
                .unwrap();
        }
        staging.flush().unwrap();
        staging
            .stage_text_row(&[Some("ice"), Some("other"), Some("orders"), Some("VIEW")])
            .unwrap();
        let snapshot = staging.finish().unwrap();
        assert_eq!(
            snapshot
                .batches
                .iter()
                .map(|b| b.num_rows())
                .collect::<Vec<_>>(),
            [3, 1]
        );
        assert_eq!(snapshot.batches[0].schema().field(0).name(), "table_type");
        assert_eq!(snapshot.batches[0].schema().field(1).name(), "table_schema");
        let first = snapshot.batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StringViewArray>()
            .unwrap();
        assert_eq!(first.value(0), "BASE TABLE");
        let retained = window.retained_payload_bytes();
        assert!(retained > 0);
        let alias = snapshot.clone();
        drop(snapshot);
        assert_eq!(window.retained_payload_bytes(), retained);
        assert_eq!(alias.batches[1].num_rows(), 1);
        drop(alias);
        assert_eq!(window.retained_payload_bytes(), 0);
    }
    #[test]
    fn view_snapshot_funds_text_and_nested_views_for_the_last_alias() {
        use arrow::array::{Array, ListArray, StringViewArray};
        use arrow::datatypes::{DataType, Field};
        use novarocks_scalar_types::FunctionValueType;

        let (_control, root, capacity, _positions) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let window = capacity.try_window_alias().unwrap();
        let mut explicit = (*declaration()).clone();
        let declarations = Arc::make_mut(&mut explicit.columns);
        declarations[0].value_type = FunctionValueType::new(DataType::Utf8View, true);
        declarations[1].value_type = FunctionValueType::new(
            DataType::List(Arc::new(Field::new("item", DataType::Utf8View, false))),
            true,
        );
        let mut staging = SystemTableCpuStaging::new(
            Arc::new(explicit),
            &[0, 1],
            root.statement.clone(),
            window.clone(),
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let nested_values = vec!["Björk Harbour".into(), "東京".into()];
        staging
            .stage_row(&[
                SystemValueRef::Utf8("Brighton Marina"),
                SystemValueRef::Utf8List(&nested_values),
            ])
            .unwrap();
        staging
            .stage_row(&[SystemValueRef::Null, SystemValueRef::Null])
            .unwrap();
        let snapshot = staging.finish().unwrap();
        let batch = &snapshot.batches[0];
        let text = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            text.iter().collect::<Vec<_>>(),
            [Some("Brighton Marina"), None]
        );
        let list = batch
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert!(list.is_null(1));
        let child = list.value(0);
        let values = child.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            [Some("Björk Harbour"), Some("東京")]
        );
        let alias = snapshot.clone();
        let retained = window.retained_payload_bytes();
        assert!(retained > 0);
        drop(child);
        drop(snapshot);
        assert_eq!(window.retained_payload_bytes(), retained);
        drop(alias);
        assert_eq!(window.retained_payload_bytes(), 0);
    }

    #[test]
    fn doubles_and_double_maps_are_funded_and_keep_every_value() {
        use arrow::array::{Array, Float64Array, MapArray};
        use arrow::datatypes::DataType;

        let registry = SystemTableRegistry::try_new([]).unwrap();
        let SystemTableLookup::Declared(declaration) = registry.declare(
            &SystemTableBinding::System,
            "runtime",
            "optimizer_rule_stats",
        ) else {
            panic!("table declaration");
        };
        let (_control, root, capacity, _positions) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let window = capacity.try_window_alias().unwrap();
        let mut staging = SystemTableCpuStaging::new(
            declaration.clone(),
            &[4, 5],
            root.statement.clone(),
            window.clone(),
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let entries = [(0.0, 1.5), (0.5, f64::NAN), (0.99, f64::INFINITY)];
        let rows = [
            (
                SystemValueRef::Float64(57.7),
                SystemValueRef::Float64Map(&entries),
            ),
            (SystemValueRef::Null, SystemValueRef::Null),
            (
                SystemValueRef::Float64(f64::NAN),
                SystemValueRef::Float64Map(&[]),
            ),
            (
                SystemValueRef::Float64(-0.0),
                SystemValueRef::Float64Map(&entries[1..]),
            ),
        ];
        let null = SystemValueRef::Null;
        for (double, map) in rows {
            staging
                .stage_row(&[null, null, null, null, double, map])
                .unwrap();
        }
        assert!(window.retained_payload_bytes() >= 5 * size_of::<(f64, f64)>() as u64);
        let snapshot = staging.finish().unwrap();
        let batch = &snapshot.batches[0];
        for (field, column) in batch.schema().fields().iter().zip([4, 5]) {
            let declared = &declaration.columns[column];
            assert_eq!(field.data_type(), declared.value_type.data_type());
        }
        let bits = |array: &dyn Array| -> Vec<Option<u64>> {
            let array = array.as_any().downcast_ref::<Float64Array>().unwrap();
            array.iter().map(|value| value.map(f64::to_bits)).collect()
        };
        let doubles = [Some(57.7), None, Some(f64::NAN), Some(-0.0)];
        assert_eq!(
            bits(batch.column(0)),
            doubles.map(|value| value.map(f64::to_bits))
        );
        let map = batch.column(1).as_any().downcast_ref::<MapArray>().unwrap();
        for (row, (_, expected)) in rows.iter().enumerate() {
            let SystemValueRef::Float64Map(expected) = expected else {
                assert!(map.is_null(row));
                continue;
            };
            let actual = map.value(row);
            let side = |side: fn(&(f64, f64)) -> f64| -> Vec<Option<u64>> {
                expected
                    .iter()
                    .map(|entry| Some(side(entry).to_bits()))
                    .collect()
            };
            assert!(map.is_valid(row));
            assert_eq!(bits(actual.column(0)), side(|entry| entry.0));
            assert_eq!(bits(actual.column(1)), side(|entry| entry.1));
        }
        assert!(window.retained_payload_bytes() > 0);
        drop(snapshot);
        assert_eq!(window.retained_payload_bytes(), 0);

        for mismatch in [SystemValueRef::Int64(1), SystemValueRef::Utf8List(&[])] {
            for ty in [
                DataType::Float64,
                declaration.columns[5].value_type.data_type().clone(),
            ] {
                assert!(validate_value(mismatch, &ty, true).is_err());
            }
        }
    }

    #[test]
    fn empty_projection_keeps_cardinality_and_original_backing_lifetime() {
        let (_control, root, capacity, _positions) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let window = capacity.try_window_alias().unwrap();
        let mut staging = SystemTableCpuStaging::new(
            declaration(),
            &[],
            root.statement.clone(),
            window.clone(),
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        for _ in 0..7 {
            staging.stage_text_row(&[]).unwrap();
        }
        let snapshot = staging.finish().unwrap();
        assert_eq!(snapshot.batches.len(), 1);
        assert_eq!(snapshot.batches[0].num_columns(), 0);
        assert_eq!(snapshot.batches[0].num_rows(), 7);
        assert!(window.retained_payload_bytes() > 0);
        drop(snapshot);
        assert_eq!(window.retained_payload_bytes(), 0);
    }
    #[test]
    fn snapshot_preserves_full_staged_data_across_batch_release() {
        let (_control, root, capacity, _positions) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let window = capacity.try_window_alias().unwrap();
        let mut staging = SystemTableCpuStaging::new(
            declaration(),
            &[2],
            root.statement.clone(),
            window.clone(),
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        staging
            .stage_text_row(&[
                Some("ice"),
                Some("db"),
                Some("original"),
                Some("BASE TABLE"),
            ])
            .unwrap();
        assert!(window.retained_payload_bytes() > 0);
        staging.flush().unwrap();
        staging
            .stage_text_row(&[Some("ice"), Some("db"), Some("second"), Some("VIEW")])
            .unwrap();
        let snapshot = staging.finish().unwrap();
        assert_eq!(snapshot.batches.len(), 2);
        for (batch, expected) in snapshot.batches.iter().zip(["original", "second"]) {
            assert_eq!(batch.num_rows(), 1);
            let text = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringViewArray>()
                .unwrap();
            assert_eq!(text.value(0), expected);
        }
        drop(snapshot);
        assert_eq!(window.retained_payload_bytes(), 0);
    }
    fn state_declaration() -> Arc<SystemTableDeclaration> {
        let registry = novarocks_query::system_tables::SystemTableRegistry::try_new([
            crate::system_tables::materialized_view_states_registration(),
        ])
        .unwrap();
        let novarocks_query::system_tables::SystemTableLookup::Declared(declaration) = registry
            .declare(
                &novarocks_sql::system_table::SystemTableBinding::System,
                "runtime",
                "materialized_view_states",
            )
        else {
            panic!("state table declaration")
        };
        declaration
    }
    #[test]
    fn typed_batches_keep_values_child_nullability_and_original_window_until_alias_exit() {
        use arrow::array::{
            Array, Int64Array, ListArray, StringViewArray, TimestampMillisecondArray,
        };
        let (_control, root, capacity, _positions) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let window = capacity.try_window_alias().unwrap();
        let mut staging = SystemTableCpuStaging::new(
            state_declaration(),
            &[4, 5, 3, 6, 7, 8],
            root.statement.clone(),
            window.clone(),
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let names = vec!["ice.db.base".into(), "ice.db.other".into()];
        let values = [
            SystemValueRef::Null,
            SystemValueRef::Null,
            SystemValueRef::Null,
            SystemValueRef::TimestampMillis(1234),
            SystemValueRef::Int64(60000),
            SystemValueRef::Utf8("MANAGEABLE"),
            SystemValueRef::Null,
            SystemValueRef::Utf8List(&names),
            SystemValueRef::Null,
            SystemValueRef::Null,
            SystemValueRef::Null,
            SystemValueRef::Null,
        ];
        staging.stage_row(&values).unwrap();
        assert!(
            window.retained_payload_bytes() > names.iter().map(String::len).sum::<usize>() as u64
        );
        let snapshot = staging.finish().unwrap();
        let batch = &snapshot.batches[0];
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            60000
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .value(0),
            "MANAGEABLE"
        );
        assert_eq!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap()
                .value(0),
            1234
        );
        assert!(batch.column(3).is_null(0));
        assert!(batch.column(5).is_null(0));
        let array = batch
            .column(4)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let child = array.value(0);
        let child = child.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(
            child.iter().collect::<Vec<_>>(),
            [Some("ice.db.base"), Some("ice.db.other")]
        );
        let alias = snapshot.clone();
        let retained = window.retained_payload_bytes();
        drop(snapshot);
        assert_eq!(window.retained_payload_bytes(), retained);
        drop(alias);
        assert_eq!(window.retained_payload_bytes(), 0);
    }
    #[test]
    fn typed_input_rejects_wrong_types_and_nullability_before_copy_and_flushes_list_geometry() {
        let (_control, root, capacity, _positions) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let window = capacity.try_window_alias().unwrap();
        let mut staging = SystemTableCpuStaging::new(
            state_declaration(),
            &[7],
            root.statement.clone(),
            window.clone(),
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let mut values = [SystemValueRef::Null; 12];
        assert!(staging.stage_row(&values).is_err());
        values[7] = SystemValueRef::Utf8("not an array");
        assert!(staging.stage_row(&values).is_err());
        let names = vec!["x".into()];
        values[7] = SystemValueRef::Utf8List(&names);
        staging.stage_row(&values).unwrap();
        staging.column_bytes[0].1 = i32::MAX as usize;
        assert_eq!(staging.stage_row(&values).unwrap(), RowStage::FlushRequired);
        assert_eq!(staging.rows.len(), 1);
        staging.column_bytes[0].1 = 1;
        staging.flush().unwrap();
        assert_eq!(staging.stage_row(&values).unwrap(), RowStage::Staged);
        drop(staging);
        assert_eq!(window.retained_payload_bytes(), 0);
    }
}
