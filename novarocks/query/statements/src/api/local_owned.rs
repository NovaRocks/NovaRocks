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

//! Closed ownership of a Local result graph and its pure render cursor.

use super::{LocalResultBuffer, LocalUtf8Column, QueryResult, ResultField};
use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use novarocks_failure_types::SharedFailureCause;
use novarocks_result_render::{
    BoundedClientRowEncoder, ClientRowEncoder, RenderError, RenderTurn, RenderTurnStatus,
};
use novarocks_result_types::{
    ClientPresentationFamily, ClientRenderSchema, RenderColumn, RootProfileV1,
};
use novarocks_workload_control::{
    ResultPayloadBytes, ResultWindowAlias, ResultWindowClass, WorkError, WorkScope,
};
use std::{alloc::Layout, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalColumnKind {
    Utf8,
    Boolean,
    Int32,
    Int64,
    Float64,
}

/// Borrowed metadata cannot publish an Arrow/schema/ResultField alias.
#[derive(Clone, Copy, Debug)]
pub struct LocalColumnView<'a> {
    pub name: &'a str,
    pub nullable: bool,
    pub kind: LocalColumnKind,
}

/// Authorizes allocation and delivery against one admitted result window.
/// Each allocated backing needs a receipt tied to its actual owner.
pub struct LocalResultProducer {
    scope: WorkScope,
    window: ResultWindowAlias,
    family: ClientPresentationFamily,
}
impl LocalResultProducer {
    pub fn try_new(
        scope: &WorkScope,
        window: ResultWindowAlias,
        family: ClientPresentationFamily,
    ) -> Result<Self, String> {
        Self::try_new_with_error(scope, window, family).map_err(|error| error.to_string())
    }

    pub fn try_new_with_error(
        scope: &WorkScope,
        window: ResultWindowAlias,
        family: ClientPresentationFamily,
    ) -> Result<Self, QueryServiceError> {
        if !window.is_for_scope(scope)
            || !matches!(
                window.class(),
                ResultWindowClass::Local | ResultWindowClass::Internal
            )
        {
            return Err(local_error(
                "Local producer requires its exact Local or Internal window",
            ));
        }
        scope.check().map_err(local_work_error)?;
        Ok(Self {
            scope: scope.clone(),
            window,
            family,
        })
    }
    /// Adopt a closed result from an existing application source.
    pub fn produce(
        self,
        source: impl FnOnce() -> Result<QueryResult, String>,
    ) -> Result<OwnedLocalResult, String> {
        let result = source()?;
        OwnedLocalResult::seal_exclusive(result, self.window, self.family)
    }

    pub fn check(&self) -> Result<(), QueryServiceError> {
        self.scope.check().map_err(local_work_error)
    }

    /// Reserve against the producer's original capacity before a source allocates.
    pub fn reserve(&self, bytes: usize) -> Result<ResultPayloadBytes, QueryServiceError> {
        self.check()?;
        reserve_local(&self.window, bytes)
    }

    pub(super) fn owns_backing(&self, backing: &ResultPayloadBytes) -> bool {
        backing.belongs_to(&self.window)
    }

    pub fn reserve_result_layout(
        &self,
        columns: &[(&str, Layout)],
    ) -> Result<ResultPayloadBytes, QueryServiceError> {
        self.reserve_result_columns(columns.iter().copied())
    }

    fn reserve_result_columns<'a>(
        &self,
        columns: impl Iterator<Item = (&'a str, Layout)>,
    ) -> Result<ResultPayloadBytes, QueryServiceError> {
        use novarocks_type_contract::owned_resources::layout::arc_layout;
        let overflow = || local_work_error(WorkError::ArithmeticOverflow);
        let header = arc_layout(Layout::new::<Schema>())
            .map_err(|_| overflow())?
            .size();
        let field = arc_layout(Layout::new::<Field>())
            .map_err(|_| overflow())?
            .size();
        let per_column = size_of::<ResultField>() + size_of::<ArrayRef>() + size_of::<Arc<Field>>();
        let mut bytes = header + size_of::<RecordBatch>();
        for (name, array) in columns {
            let name_arc = arc_layout(Layout::array::<u8>(name.len()).map_err(|_| overflow())?)
                .map_err(|_| overflow())?
                .size();
            let array_arc = arc_layout(array).map_err(|_| overflow())?.size();
            bytes = bytes
                .checked_add(per_column + name_arc + name.len() + field + array_arc)
                .ok_or_else(overflow)?;
        }
        self.reserve(bytes)
    }

    pub fn text_row(self, columns: &[(&str, &str)]) -> Result<OwnedLocalResult, QueryServiceError> {
        self.text_row_columns(
            columns
                .iter()
                .map(|&(name, value)| (name, false, Some(value))),
        )
    }

    pub fn nullable_text_row(
        self,
        columns: &[(&str, bool, Option<&str>)],
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        self.text_row_columns(columns.iter().copied())
    }

    fn text_row_columns<'a>(
        self,
        columns: impl ExactSizeIterator<Item = (&'a str, bool, Option<&'a str>)> + Clone,
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        let metadata = self.reserve_result_columns(
            columns
                .clone()
                .map(|(name, _, _)| (name, Layout::new::<StringArray>())),
        )?;
        let mut fields = Vec::with_capacity(columns.len());
        let mut arrays = Vec::with_capacity(columns.len());
        for (name, nullable, value) in columns {
            let mut column = LocalUtf8Column::new(&self, 1, nullable)?;
            column.reserve_values(&self, value.map_or(0, str::len))?;
            column.push(&self, value)?;
            let array = column.finish(&self)?;
            fields.push(ResultField::new(
                name,
                novarocks_type_contract::FunctionValueType::new(DataType::Utf8, nullable),
            ));
            arrays.push(Arc::new(array) as ArrayRef);
        }
        self.finish_arrays(fields, arrays, metadata)
    }

    /// Publish the original ordered text values as a Local result. Source
    /// strings are borrowed while the destination buffers are pre-admitted.
    pub fn string_result(
        self,
        name: &str,
        rows: &[String],
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        let metadata = self.reserve_result_layout(&[(name, Layout::new::<StringArray>())])?;
        let bytes = rows
            .iter()
            .try_fold(0usize, |bytes, row| bytes.checked_add(row.len()))
            .ok_or_else(|| local_work_error(WorkError::ArithmeticOverflow))?;
        i32::try_from(bytes).map_err(|_| local_error("Local UTF-8 offset overflows"))?;
        let mut column = LocalUtf8Column::new(&self, rows.len(), false)?;
        column.reserve_values(&self, bytes)?;
        for row in rows {
            column.push(&self, Some(row))?;
        }
        let array = column.finish(&self)?;
        let field = ResultField::new(
            name,
            novarocks_type_contract::FunctionValueType::new(DataType::Utf8, false),
        );
        self.finish_arrays(vec![field], vec![Arc::new(array)], metadata)
    }

    pub fn counted_result(
        self,
        name: &str,
        count: Option<i64>,
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        let metadata = self.reserve_result_layout(&[(name, Layout::new::<Int64Array>())])?;
        let mut values = LocalResultBuffer::<i64>::new();
        values.reserve_exact(&self, 1)?;
        values.extend(&self, &[count.unwrap_or_default()])?;
        let nulls = if count.is_none() {
            let mut bitmap = LocalResultBuffer::<u8>::new();
            bitmap.reserve_exact(&self, 1)?;
            bitmap.extend(&self, &[0])?;
            Some(arrow::buffer::NullBuffer::new(
                arrow::buffer::BooleanBuffer::new(bitmap.into_arrow(&self)?, 0, 1),
            ))
        } else {
            None
        };
        let field = ResultField::new(
            name,
            novarocks_type_contract::FunctionValueType::new(DataType::Int64, true),
        );
        let array = Int64Array::new(ScalarBuffer::from(values.into_arrow(&self)?), nulls);
        self.finish_arrays(vec![field], vec![Arc::new(array)], metadata)
    }

    pub fn finish_arrays(
        self,
        columns: Vec<ResultField>,
        arrays: Vec<ArrayRef>,
        backing: ResultPayloadBytes,
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        let result =
            super::build_arrow_query_result_unbounded(columns, arrays).map_err(local_error)?;
        self.finish_prepaid(result, backing)
    }

    /// Prepare the Arrow schema, client declaration and cursor scratch before
    /// the operation can create its external effect. The later arrays use this
    /// already-paid declaration together with their own source receipts.
    pub fn prepare_arrays(
        self,
        columns: Vec<ResultField>,
        backing: ResultPayloadBytes,
    ) -> Result<PreparedLocalArrays, QueryServiceError> {
        self.check()?;
        if !self.owns_backing(&backing) {
            return Err(local_error(
                "Local result backing belongs to another budget",
            ));
        }
        let bytes = local_render_schema_bytes(&columns)?;
        let render = prepare_local_render(&columns, self.family, &self.window, bytes)?;
        let arrow_schema = super::result::immediate_result_arrow_schema(&columns);
        Ok(PreparedLocalArrays {
            columns,
            arrow_schema,
            render,
            backing,
            producer: self,
        })
    }

    /// Take custody of a closed graph with the receipt held during construction.
    pub fn finish_prepaid(
        self,
        result: QueryResult,
        backing: ResultPayloadBytes,
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        self.check()?;
        if !self.owns_backing(&backing) {
            return Err(local_error(
                "Local result backing belongs to another budget",
            ));
        }
        OwnedLocalResult::seal(result, self.window, self.family, Some(backing))
    }
}

/// Fully funded, fixed Local declaration awaiting its result arrays.
pub struct PreparedLocalArrays {
    columns: Vec<ResultField>,
    arrow_schema: arrow::datatypes::SchemaRef,
    render: PreparedLocalRender,
    backing: ResultPayloadBytes,
    producer: LocalResultProducer,
}

impl PreparedLocalArrays {
    pub fn producer(&self) -> &LocalResultProducer {
        &self.producer
    }

    pub fn finish(self, arrays: Vec<ArrayRef>) -> Result<OwnedLocalResult, QueryServiceError> {
        self.producer.check()?;
        let Self {
            columns,
            arrow_schema,
            render,
            backing,
            producer,
        } = self;
        let result =
            super::result::build_arrow_query_result_with_schema(columns, arrays, arrow_schema)
                .map_err(local_error)?;
        let buffers = local_batch_buffer_bytes(&result)?;
        OwnedLocalResult::from_prepared(
            LocalSourceInput {
                result,
                source_backing: Some(backing),
                window: producer.window,
            },
            render,
            buffers,
        )
    }
}

pub(super) fn local_error(message: impl Into<String>) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, message)
}

pub(super) fn local_work_error(error: WorkError) -> QueryServiceError {
    QueryServiceError::from_failure_cause(SharedFailureCause::new(error))
}

fn reserve_local(
    window: &ResultWindowAlias,
    bytes: usize,
) -> Result<ResultPayloadBytes, QueryServiceError> {
    let bytes =
        u64::try_from(bytes).map_err(|_| local_work_error(WorkError::ArithmeticOverflow))?;
    window
        .reserve_payload_bytes(bytes)
        .map_err(local_work_error)
}

/// No Clone, raw-batch getter or graph extraction is provided. All copies made
/// by rendering stay inside the same guarded graph.
///
/// ```compile_fail
/// use novarocks_query::api::OwnedLocalResult;
/// fn escape(result: OwnedLocalResult) { let _ = result.into_batches(); }
/// ```
pub struct OwnedLocalResult {
    result: QueryResult,
    schema: Arc<ClientRenderSchema>,
    retained_backing_bytes: u64,
    // Every graph owner precedes its receipt in drop order.
    source_backing: ResultPayloadBytes,
    render_backing: ResultPayloadBytes,
    window: ResultWindowAlias,
}
struct LocalSourceInput {
    result: QueryResult,
    source_backing: Option<ResultPayloadBytes>,
    window: ResultWindowAlias,
}
struct PreparedLocalRender {
    schema: Arc<ClientRenderSchema>,
    backing: ResultPayloadBytes,
    scratch: usize,
}

fn local_render_schema_bytes(fields: &[ResultField]) -> Result<usize, QueryServiceError> {
    if fields.is_empty() || fields.len() > RootProfileV1::MAX_COLUMNS {
        return Err(local_error(
            "Local result requires a bounded nonempty schema",
        ));
    }
    let mut backing = size_of::<ClientRenderSchema>() + fields.len() * size_of::<RenderColumn>();
    let mut wire = 0usize;
    for field in fields {
        match field.value_type().value_type().kind() {
            novarocks_type_contract::ValueKind::String
            | novarocks_type_contract::ValueKind::BoundedCharacter(_) => {}
            novarocks_type_contract::ValueKind::Scalar(
                arrow::datatypes::DataType::Boolean
                | arrow::datatypes::DataType::Int32
                | arrow::datatypes::DataType::Int64
                | arrow::datatypes::DataType::Float64,
            ) => {}
            _ => {
                return Err(local_error(
                    "Local result field is outside its closed value contract",
                ));
            }
        }
        kind(field.data_type(), false).map_err(local_error)?;
        if field.name().is_empty() || field.name().len() > RootProfileV1::MAX_NAME_BYTES {
            return Err(local_error("Local result name exceeds its schema bound"));
        }
        backing = backing
            .checked_add(field.name().len())
            .ok_or_else(|| local_work_error(WorkError::ArithmeticOverflow))?;
        wire = wire
            .checked_add(field.name().len())
            .and_then(|n| n.checked_add(48))
            .ok_or_else(|| local_work_error(WorkError::ArithmeticOverflow))?;
    }
    if backing > RootProfileV1::SCHEMA_BACKING_BYTES || wire > RootProfileV1::SCHEMA_WIRE_BYTES {
        return Err(local_error(
            "Local render schema exceeds its backing/wire bound",
        ));
    }
    Ok(backing)
}

fn local_batch_buffer_bytes(result: &QueryResult) -> Result<usize, QueryServiceError> {
    let fields = &result.columns;
    let mut buffers = 0usize;
    for batch in &result.batches {
        if batch.num_columns() != fields.len() {
            return Err(local_error(
                "Local result batch differs from its declared schema",
            ));
        }
        for (array, (arrow_field, field)) in batch
            .columns()
            .iter()
            .zip(batch.schema_ref().fields().iter().zip(fields))
        {
            if array.data_type() != field.data_type()
                || arrow_field.data_type() != field.data_type()
                || arrow_field.is_nullable() != field.nullable()
            {
                return Err(local_error(
                    "Local result batch differs from its declared schema",
                ));
            }
            buffers = buffers
                .checked_add(array.get_buffer_memory_size())
                .ok_or_else(|| local_work_error(WorkError::ArithmeticOverflow))?;
        }
    }
    Ok(buffers)
}

fn prepare_local_render(
    fields: &[ResultField],
    family: ClientPresentationFamily,
    window: &ResultWindowAlias,
    backing: usize,
) -> Result<PreparedLocalRender, QueryServiceError> {
    let mut render_backing = reserve_local(window, backing)?;
    let columns = fields
        .iter()
        .enumerate()
        .map(|(ordinal, field)| {
            Ok(RenderColumn {
                source_ordinal: ordinal as u32,
                source_slot: None,
                name: field.name().to_owned(),
                field: novarocks_sql::compiler::render_field_for_declaration(field.value_type())
                    .map_err(local_error)?,
            })
        })
        .collect::<Result<Vec<_>, QueryServiceError>>()?;
    let schema = Arc::new(
        ClientRenderSchema::try_new(family, columns, fields.len())
            .map_err(|error| local_error(error.to_string()))?,
    );
    let scratch = ClientRowEncoder::scratch_capacity_bound_for_schema(&schema);
    render_backing
        .try_grow(
            u64::try_from(scratch).map_err(|_| local_work_error(WorkError::ArithmeticOverflow))?,
        )
        .map_err(local_work_error)?;
    Ok(PreparedLocalRender {
        schema,
        backing: render_backing,
        scratch,
    })
}

impl OwnedLocalResult {
    /// Pure identity observation; no alias or capacity is created.
    pub fn is_for_scope(&self, scope: &WorkScope) -> bool {
        self.window.is_for_scope(scope)
    }

    pub(crate) fn seal_exclusive(
        result: QueryResult,
        window: ResultWindowAlias,
        family: ClientPresentationFamily,
    ) -> Result<Self, String> {
        Self::seal(result, window, family, None).map_err(|error| error.to_string())
    }

    fn seal(
        result: QueryResult,
        window: ResultWindowAlias,
        family: ClientPresentationFamily,
        source_backing: Option<ResultPayloadBytes>,
    ) -> Result<Self, QueryServiceError> {
        let input = LocalSourceInput {
            result,
            source_backing,
            window,
        };
        if !matches!(
            input.window.class(),
            ResultWindowClass::Local | ResultWindowClass::Internal
        ) {
            return Err(local_error(
                "Local graph requires a Local or Internal window",
            ));
        }
        let fields = &input.result.columns;
        let bytes = local_render_schema_bytes(fields)?;
        let buffers = local_batch_buffer_bytes(&input.result)?;
        let render = prepare_local_render(fields, family, &input.window, bytes)?;
        Self::from_prepared(input, render, buffers)
    }

    fn from_prepared(
        input: LocalSourceInput,
        render: PreparedLocalRender,
        buffers: usize,
    ) -> Result<Self, QueryServiceError> {
        let PreparedLocalRender {
            schema,
            backing: render_backing,
            scratch,
        } = render;
        let retained_backing_bytes = buffers
            .checked_add(schema.backing_bytes())
            .and_then(|bytes| bytes.checked_add(scratch))
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| local_work_error(WorkError::ArithmeticOverflow))?;
        let LocalSourceInput {
            result,
            source_backing,
            window,
        } = input;
        let source_backing = match source_backing {
            Some(backing) => backing,
            None => reserve_local(&window, buffers)?,
        };
        Ok(Self {
            result,
            schema,
            retained_backing_bytes,
            source_backing,
            render_backing,
            window,
        })
    }
    /// Borrow the exact pure declaration sealed with this owned graph.
    pub fn client_render(&self) -> &ClientRenderSchema {
        &self.schema
    }
    pub fn row_count(&self) -> usize {
        self.result.row_count()
    }
    pub fn columns(&self) -> impl ExactSizeIterator<Item = LocalColumnView<'_>> {
        self.result.columns.iter().map(|field| LocalColumnView {
            name: field.name(),
            nullable: field.nullable(),
            kind: kind(field.data_type(), false).expect("sealed Local column kind"),
        })
    }
    pub fn into_cursor(self) -> LocalRenderCursor {
        let Self {
            result,
            schema,
            retained_backing_bytes,
            source_backing,
            render_backing,
            window,
        } = self;
        let scratch_bytes = ClientRowEncoder::scratch_capacity_bound_for_schema(&schema) as u64;
        LocalRenderCursor {
            encoder: None,
            remaining: result.batches.into_iter(),
            schema,
            terminal_error: None,
            retained_backing_bytes,
            source_backing: Some(source_backing),
            render_backing,
            scratch_bytes,
            _window: window,
        }
    }
}
fn kind(data_type: &DataType, has_logical_type: bool) -> Result<LocalColumnKind, String> {
    if has_logical_type {
        return Err("Local result has an unsupported logical domain".into());
    }
    match data_type {
        DataType::Utf8 => Ok(LocalColumnKind::Utf8),
        DataType::Boolean => Ok(LocalColumnKind::Boolean),
        DataType::Int32 => Ok(LocalColumnKind::Int32),
        DataType::Int64 => Ok(LocalColumnKind::Int64),
        DataType::Float64 => Ok(LocalColumnKind::Float64),
        _ => Err("Local result has an unsupported declared type".into()),
    }
}

/// A move-only cursor that exposes only encoded bytes. Its private renderer,
/// remaining batches, schema and scratch all exit before the final guard.
pub struct LocalRenderCursor {
    encoder: Option<ClientRowEncoder>,
    remaining: std::vec::IntoIter<RecordBatch>,
    schema: Arc<ClientRenderSchema>,
    terminal_error: Option<RenderError>,
    retained_backing_bytes: u64,
    source_backing: Option<ResultPayloadBytes>,
    render_backing: ResultPayloadBytes,
    scratch_bytes: u64,
    _window: ResultWindowAlias,
}
impl LocalRenderCursor {
    /// The original buffer-capacity sum, immutable render schema and maximum
    /// future encoder scratch coexist with delivery. Keep the frozen observation
    /// through actual cursor exit, including after cancellation or batch release.
    pub fn retained_backing_bytes(&self) -> u64 {
        self.retained_backing_bytes
    }
    pub fn client_render(&self) -> &ClientRenderSchema {
        &self.schema
    }
    pub fn step(&mut self, output: &mut [u8]) -> Result<RenderTurn, RenderError> {
        if let Some(error) = self.terminal_error {
            return Err(error);
        }
        let outcome = self.step_live(output);
        if let Err(error) = outcome {
            self.terminal_error = Some(error);
        }
        outcome
    }
    fn step_live(&mut self, output: &mut [u8]) -> Result<RenderTurn, RenderError> {
        if self.encoder.is_none() {
            let Some(batch) = self.remaining.next() else {
                self.release_drained_backing();
                return Ok(RenderTurn {
                    emitted_bytes: 0,
                    examined_bytes: 0,
                    visited_cells: 0,
                    completed_rows: 0,
                    status: RenderTurnStatus::InputComplete,
                });
            };
            self.encoder = Some(ClientRowEncoder::try_new(Arc::clone(&self.schema), batch)?);
        }
        let mut turn = self
            .encoder
            .as_mut()
            .expect("installed Local encoder")
            .step(output)?;
        if turn.status == RenderTurnStatus::InputComplete {
            self.encoder = None;
            if !self.remaining.as_slice().is_empty() {
                turn.status = RenderTurnStatus::Yielded;
            } else {
                self.release_drained_backing();
            }
        }
        Ok(turn)
    }
    fn release_drained_backing(&mut self) {
        self.remaining = Vec::new().into_iter();
        drop(self.source_backing.take());
        let scratch = std::mem::take(&mut self.scratch_bytes);
        self.render_backing
            .release_destroyed(scratch)
            .expect("render scratch is included in the original receipt");
    }
    pub fn retain_physical_guard(&self) -> ResultWindowAlias {
        self._window.clone()
    }
    pub fn cancel(&mut self) {
        if self.terminal_error.is_none() {
            self.terminal_error = Some(RenderError {
                kind: novarocks_result_render::RenderErrorKind::Cancelled,
                output_ordinal: None,
                required: None,
            });
        }
        if let Some(encoder) = &mut self.encoder {
            encoder.cancel();
        }
    }
    pub fn scratch_capacity_bytes(&self) -> usize {
        self.encoder
            .as_ref()
            .map_or(0, BoundedClientRowEncoder::scratch_capacity_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_result_types::{RenderPresentation, RenderType};
    use novarocks_workload_control::{
        ResourceConfig, ResultCapacityConfig, WorkClass, WorkRequest, WorkloadConfig,
        WorkloadControl,
    };

    fn fixture() -> (
        WorkloadControl,
        novarocks_workload_control::ResultCapacityHandle,
    ) {
        fixture_with_capacity(ResultCapacityConfig::V1)
    }

    fn fixture_with_capacity(
        configured: ResultCapacityConfig,
    ) -> (
        WorkloadControl,
        novarocks_workload_control::ResultCapacityHandle,
    ) {
        let host = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1024 * 1024,
                control_bytes: 1024,
                per_scope_bytes: 1024 * 1024 - 1024,
            },
        )
        .unwrap();
        let capacity = host.configure_result_capacity(configured).unwrap();
        host.mark_ready().unwrap();
        (host, capacity)
    }

    #[test]
    fn narrow_local_rows_use_actual_layout_in_both_result_windows() {
        const ROWS: usize = 65_537;
        let texts = (0..ROWS).map(|row| format!("r{row}")).collect::<Vec<_>>();
        let mut config = ResultCapacityConfig::V1;
        config.all_objects_bytes[1] = 2 * 1024 * 1024;
        config.all_objects_bytes[2] = 2 * 1024 * 1024;
        for class in [ResultWindowClass::Local, ResultWindowClass::Internal] {
            let (host, _) = fixture_with_capacity(config);
            let (root, window) = host
                .root_admission()
                .try_begin_root_with_result(WorkRequest::new(WorkClass::Management), class)
                .unwrap();
            let window = window.retain_alias();
            let producer = LocalResultProducer::try_new_with_error(
                &root.owner.scope(),
                window.clone(),
                ClientPresentationFamily::TrinoJson(Default::default()),
            )
            .unwrap();
            let result = producer.string_result("value", &texts).unwrap();
            assert_eq!(result.row_count(), ROWS);
            let batch = &result.result.batches[0];
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(values.value(0), "r0");
            assert_eq!(values.value(65_536), "r65536");
            assert!(window.retained_payload_bytes() > 0);
            drop(result);
            assert_eq!(window.retained_payload_bytes(), 0);
            root.owner.complete();
            root.business.release();
        }
    }

    #[test]
    fn independent_local_budget_in_the_same_root_requires_funded_destination_storage() {
        let mut config = ResultCapacityConfig::V1;
        config.all_objects_bytes[1] = 4096;
        let (host, _) = fixture_with_capacity(config);
        let (root, window) = host
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let local = window.retain_alias();
        let original = ResultWindowAlias::from_root_owner(&root.owner).unwrap();
        assert!(original.is_for_scope(&root.owner.scope()));
        assert!(!original.shares_capacity_with(&local));
        let family = ClientPresentationFamily::TrinoJson(Default::default());
        let source =
            LocalResultProducer::try_new_with_error(&root.owner.scope(), original.clone(), family)
                .unwrap();
        let source = source.string_result("value", &["a".repeat(8192)]).unwrap();
        let old_bytes = original.retained_payload_bytes();
        let producer =
            LocalResultProducer::try_new_with_error(&root.owner.scope(), local.clone(), family)
                .unwrap();
        let values = source.result.batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let Err(error) = producer.text_row(&[("value", values.value(0))]) else {
            panic!("the destination cannot afford an independent backing");
        };
        assert!(matches!(
            error
                .failure_cause()
                .and_then(|cause| cause.downcast_ref::<WorkError>()),
            Some(WorkError::Capacity(_))
        ));
        assert_eq!(original.retained_payload_bytes(), old_bytes);
        assert_eq!(local.retained_payload_bytes(), 0);
        drop(source);
        assert_eq!(original.retained_payload_bytes(), 0);
        root.owner.complete();
        root.business.release();
    }
    fn produce_text(host: &WorkloadControl, text: &str) -> OwnedLocalResult {
        produce_text_for_family(
            host,
            text,
            ClientPresentationFamily::TrinoJson(novarocks_result_types::TrinoJsonFacts {
                parametric_datetime: true,
                parametric_interval: false,
                variant: true,
                variant_binary: true,
                number: false,
            }),
        )
    }
    fn produce_text_for_family(
        host: &WorkloadControl,
        text: &str,
        family: ClientPresentationFamily,
    ) -> OwnedLocalResult {
        let (root, window) = host
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let source =
            LocalResultProducer::try_new(&root.owner.scope(), window.retain_alias(), family)
                .unwrap();
        let result = source
            .produce(|| super::super::build_string_query_result("value", vec![text.to_owned()]))
            .unwrap();
        root.owner.complete();
        root.business.release();
        drop(window);
        result
    }
    #[test]
    fn opaque_graph_cursor_and_last_payload_guard_share_one_position() {
        let (host, capacity) = fixture();
        let result = produce_text(&host, "hello");
        assert_eq!(result.row_count(), 1);
        let column = result.columns().next().unwrap();
        assert_eq!(column.name, "value");
        assert_eq!(column.kind, LocalColumnKind::Utf8);
        let mut cursor = result.into_cursor();
        let physical = cursor.retain_physical_guard();
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        let mut bytes = [0; 256];
        let turn = cursor.step(&mut bytes).unwrap();
        assert_eq!(turn.status, RenderTurnStatus::InputComplete);
        assert_eq!(&bytes[..turn.emitted_bytes], b"\x09\0\0\0[\"hello\"]");
        drop(cursor);
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        drop(physical);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        assert_eq!(host.snapshot().root_responsibilities, 0);
    }
    #[test]
    fn cancellation_latches_before_first_encoder_and_after_a_counting_turn() {
        for after_count in [false, true] {
            let family = ClientPresentationFamily::TrinoJson(Default::default());
            let (host, capacity) = fixture();
            let result = produce_text_for_family(&host, &"x".repeat(128 * 1024), family);
            let mut cursor = result.into_cursor();
            let retained = cursor.retained_backing_bytes();
            let scratch =
                ClientRowEncoder::scratch_capacity_bound_for_schema(cursor.client_render());
            assert!(retained >= scratch as u64);
            assert_eq!(cursor.scratch_capacity_bytes(), 0);
            let mut output = [0xab; 128];
            if after_count {
                let turn = cursor.step(&mut output).unwrap();
                assert!(turn.examined_bytes <= RootProfileV1::EMIT_BYTES_PER_TURN);
                assert_eq!(turn.emitted_bytes, 0);
                assert_eq!(cursor.scratch_capacity_bytes(), scratch);
                assert_eq!(cursor.retained_backing_bytes(), retained);
            }
            cursor.cancel();
            assert_eq!(cursor.retained_backing_bytes(), retained);
            for _ in 0..2 {
                assert_eq!(
                    cursor.step(&mut output).unwrap_err().kind,
                    novarocks_result_render::RenderErrorKind::Cancelled
                );
            }
            assert!(output.iter().all(|byte| *byte == 0xab));
            assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
            drop(cursor);
            assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        }
    }
    #[test]
    fn delivery_backing_counts_spare_buffers_near_collector_for_both_window_classes() {
        use super::super::{ResultField, build_arrow_query_result};
        use arrow::array::{Array, StringArray};
        use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};

        for class in [ResultWindowClass::Local, ResultWindowClass::Internal] {
            {
                let family = ClientPresentationFamily::TrinoJson(Default::default());
                let (host, capacity) = fixture();
                let (root, window) = host
                    .root_admission()
                    .try_begin_root_with_result(WorkRequest::new(WorkClass::Management), class)
                    .unwrap();
                let source = LocalResultProducer::try_new(
                    &root.owner.scope(),
                    window.retain_alias(),
                    family,
                )
                .unwrap();
                let measured = std::cell::Cell::new(0usize);
                let result = source
                    .produce(|| {
                        let mut values = Vec::with_capacity(32 * 1024 * 1024 - 4096);
                        values.push(b'v');
                        let array = StringArray::new(
                            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1])),
                            Buffer::from(values),
                            None,
                        );
                        measured.set(array.get_buffer_memory_size());
                        build_arrow_query_result(
                            vec![ResultField::new(
                                "value",
                                novarocks_type_contract::FunctionValueType::new(
                                    DataType::Utf8,
                                    false,
                                ),
                            )],
                            vec![Arc::new(array)],
                        )
                    })
                    .unwrap();
                assert!(measured.get() > 32 * 1024 * 1024 - 8192);
                let expected = measured.get()
                    + result.client_render().backing_bytes()
                    + ClientRowEncoder::scratch_capacity_bound_for_schema(result.client_render());
                root.owner.complete();
                root.business.release();
                drop(window);

                let mut cursor = result.into_cursor();
                assert_eq!(cursor.client_render().family(), &family);
                assert_eq!(cursor.retained_backing_bytes(), expected as u64);
                assert_eq!(cursor.scratch_capacity_bytes(), 0);
                let mut output = [0; 256];
                let turn = cursor.step(&mut output).unwrap();
                assert_eq!(turn.status, RenderTurnStatus::InputComplete);
                let expected_bytes: &[u8] = b"\x05\0\0\0[\"v\"]";
                assert_eq!(&output[..turn.emitted_bytes], expected_bytes);
                assert_eq!(cursor.retained_backing_bytes(), expected as u64);
                cursor.cancel();
                assert_eq!(cursor.retained_backing_bytes(), expected as u64);
                let index = match class {
                    ResultWindowClass::Local => 1,
                    ResultWindowClass::Internal => 2,
                    _ => unreachable!(),
                };
                assert_eq!(capacity.snapshot().held_positions[index], 1);
                drop(cursor);
                assert_eq!(capacity.snapshot().held_positions, [0; 4]);
            }
        }
    }

    #[test]
    fn empty_local_graph_keeps_schema_and_future_scratch_observation_until_exit() {
        use super::super::ResultField;
        let (host, capacity) = fixture();
        let (root, window) = host
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let result = LocalResultProducer::try_new(
            &root.owner.scope(),
            window.retain_alias(),
            ClientPresentationFamily::TrinoJson(Default::default()),
        )
        .unwrap()
        .produce(|| {
            Ok(QueryResult {
                columns: vec![ResultField::new(
                    "value",
                    novarocks_type_contract::FunctionValueType::new(DataType::Utf8, false),
                )],
                batches: Vec::new(),
            })
        })
        .unwrap();
        let expected = result.client_render().backing_bytes()
            + ClientRowEncoder::scratch_capacity_bound_for_schema(result.client_render());
        root.owner.complete();
        root.business.release();
        drop(window);

        let mut cursor = result.into_cursor();
        assert_eq!(cursor.retained_backing_bytes(), expected as u64);
        assert_eq!(cursor.scratch_capacity_bytes(), 0);
        let turn = cursor.step(&mut [0; 32]).unwrap();
        assert_eq!(turn.status, RenderTurnStatus::InputComplete);
        assert_eq!(turn.emitted_bytes, 0);
        assert_eq!(cursor.retained_backing_bytes(), expected as u64);
        cursor.cancel();
        assert_eq!(cursor.retained_backing_bytes(), expected as u64);
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        drop(cursor);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }
    #[test]
    fn foreign_same_number_scope_and_client_class_refuse_before_source() {
        let (first, _) = fixture();
        let (second, _) = fixture();
        let (root, window) = first
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let other = second
            .try_begin_root(WorkRequest::new(WorkClass::Management))
            .unwrap();
        assert_eq!(root.owner.scope().id(), other.owner.scope().id());
        assert!(
            LocalResultProducer::try_new(
                &other.owner.scope(),
                window.retain_alias(),
                ClientPresentationFamily::TrinoJson(novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                })
            )
            .is_err()
        );
        let (client_root, client_window) = first
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Client,
            )
            .unwrap();
        assert!(
            LocalResultProducer::try_new(
                &client_root.owner.scope(),
                client_window.retain_alias(),
                ClientPresentationFamily::TrinoJson(novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                })
            )
            .is_err()
        );
        root.owner.complete();
        root.business.release();
        drop(window);
        other.owner.complete();
        other.business.release();
        client_root.owner.complete();
        client_root.business.release();
        drop(client_window);
    }
    #[test]
    fn declared_local_primitives_keep_exact_metadata_and_shared_render_bytes() {
        use super::super::{ResultField, build_arrow_query_result};
        use arrow::array::{BooleanArray, Int32Array, Int64Array, StringArray};
        let (host, capacity) = fixture();
        let (root, window) = host
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let result = LocalResultProducer::try_new(
            &root.owner.scope(),
            window.retain_alias(),
            ClientPresentationFamily::TrinoJson(novarocks_result_types::TrinoJsonFacts {
                parametric_datetime: true,
                parametric_interval: false,
                variant: true,
                variant_binary: true,
                number: false,
            }),
        )
        .unwrap()
        .produce(|| {
            build_arrow_query_result(
                vec![
                    ResultField::new(
                        "active",
                        novarocks_type_contract::FunctionValueType::new(DataType::Boolean, false),
                    ),
                    ResultField::new(
                        "small",
                        novarocks_type_contract::FunctionValueType::new(DataType::Int32, false),
                    ),
                    ResultField::new(
                        "large",
                        novarocks_type_contract::FunctionValueType::new(DataType::Int64, false),
                    ),
                    ResultField::new(
                        "text",
                        novarocks_type_contract::FunctionValueType::new(DataType::Utf8, true),
                    ),
                ],
                vec![
                    Arc::new(BooleanArray::from(vec![true])),
                    Arc::new(Int32Array::from(vec![-2])),
                    Arc::new(Int64Array::from(vec![7])),
                    Arc::new(StringArray::from(vec![None::<&str>])),
                ],
            )
        })
        .unwrap();
        assert_eq!(
            result
                .columns()
                .map(|column| column.kind)
                .collect::<Vec<_>>(),
            vec![
                LocalColumnKind::Boolean,
                LocalColumnKind::Int32,
                LocalColumnKind::Int64,
                LocalColumnKind::Utf8
            ]
        );
        root.owner.complete();
        root.business.release();
        drop(window);
        let mut cursor = result.into_cursor();
        let mut bytes = [0; 256];
        let turn = cursor.step(&mut bytes).unwrap();
        assert_eq!(turn.completed_rows, 1);
        assert_eq!(
            &bytes[..turn.emitted_bytes],
            &[&[16, 0, 0, 0][..], b"[true,-2,7,null]"].concat()
        );
        drop(cursor);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }
    #[test]
    fn trino_local_primitives_freeze_family_and_render_json_rows() {
        use super::super::{ResultField, build_arrow_query_result};
        use arrow::array::{BooleanArray, Float64Array, Int32Array, Int64Array, StringArray};
        use novarocks_result_types::TrinoJsonFacts;
        let (host, capacity) = fixture();
        let (root, window) = host
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let family = ClientPresentationFamily::TrinoJson(TrinoJsonFacts {
            parametric_datetime: true,
            parametric_interval: false,
            variant: false,
            variant_binary: false,
            number: false,
        });
        let result =
            LocalResultProducer::try_new(&root.owner.scope(), window.retain_alias(), family)
                .unwrap()
                .produce(|| {
                    build_arrow_query_result(
                        vec![
                            ResultField::new(
                                "active",
                                novarocks_type_contract::FunctionValueType::new(
                                    DataType::Boolean,
                                    false,
                                ),
                            ),
                            ResultField::new(
                                "small",
                                novarocks_type_contract::FunctionValueType::new(
                                    DataType::Int32,
                                    false,
                                ),
                            ),
                            ResultField::new(
                                "large",
                                novarocks_type_contract::FunctionValueType::new(
                                    DataType::Int64,
                                    false,
                                ),
                            ),
                            ResultField::new(
                                "nulls_fraction",
                                novarocks_type_contract::FunctionValueType::new(
                                    DataType::Float64,
                                    true,
                                ),
                            ),
                            ResultField::new(
                                "text",
                                novarocks_type_contract::FunctionValueType::new(
                                    DataType::Utf8,
                                    true,
                                ),
                            ),
                        ],
                        vec![
                            Arc::new(BooleanArray::from(vec![true, false])),
                            Arc::new(Int32Array::from(vec![-2, i32::MIN])),
                            Arc::new(Int64Array::from(vec![i64::MAX, 7])),
                            Arc::new(Float64Array::from(vec![Some(1.0 / 3.0), None])),
                            Arc::new(StringArray::from(vec![None, Some("a\"\n")])),
                        ],
                    )
                })
                .unwrap();
        assert_eq!(result.schema.family(), &family);
        assert!(
            result
                .schema
                .columns()
                .iter()
                .all(|column| column.field.presentation == RenderPresentation::TrinoValue)
        );
        assert_eq!(
            result
                .schema
                .columns()
                .iter()
                .map(|column| &column.field.render_type)
                .collect::<Vec<_>>(),
            vec![
                &RenderType::Boolean,
                &RenderType::SignedInteger(32),
                &RenderType::SignedInteger(64),
                &RenderType::Float64,
                &RenderType::String
            ],
        );
        root.owner.complete();
        root.business.release();
        drop(window);
        let mut cursor = result.into_cursor();
        let mut body = Vec::new();
        let mut rows = 0;
        for _ in 0..256 {
            let mut output = [0; 7];
            let turn = cursor.step(&mut output).unwrap();
            assert!(turn.emitted_bytes <= output.len());
            assert!(turn.examined_bytes <= RootProfileV1::EMIT_BYTES_PER_TURN);
            rows += turn.completed_rows;
            body.extend_from_slice(&output[..turn.emitted_bytes]);
            if turn.status == RenderTurnStatus::InputComplete {
                break;
            }
        }
        let mut expected = Vec::new();
        for payload in [
            br#"[true,-2,9223372036854775807,0.3333333333333333,null]"#.as_slice(),
            br#"[false,-2147483648,7,null,"a\"\n"]"#.as_slice(),
        ] {
            expected.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            expected.extend_from_slice(payload);
        }
        assert_eq!(rows, 2);
        assert_eq!(body, expected);
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        drop(cursor);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[test]
    fn empty_input_batch_yields_before_the_following_batch_without_false_end() {
        let (host, _) = fixture();
        let (root, window) = host
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let result = LocalResultProducer::try_new(
            &root.owner.scope(),
            window.retain_alias(),
            ClientPresentationFamily::TrinoJson(novarocks_result_types::TrinoJsonFacts {
                parametric_datetime: true,
                parametric_interval: false,
                variant: true,
                variant_binary: true,
                number: false,
            }),
        )
        .unwrap()
        .produce(|| {
            let mut empty = super::super::build_string_query_result("value", vec![])?;
            let mut next = super::super::build_string_query_result("value", vec!["a".into()])?;
            empty.batches.append(&mut next.batches);
            Ok(empty)
        })
        .unwrap();
        let expected = result
            .result
            .batches
            .iter()
            .flat_map(|batch| batch.columns())
            .map(|array| array.get_buffer_memory_size())
            .sum::<usize>()
            + result.client_render().backing_bytes()
            + ClientRowEncoder::scratch_capacity_bound_for_schema(result.client_render());
        root.owner.complete();
        root.business.release();
        drop(window);
        let mut cursor = result.into_cursor();
        assert_eq!(cursor.retained_backing_bytes(), expected as u64);
        let mut bytes = [0; 256];
        assert_eq!(
            cursor.step(&mut bytes).unwrap().status,
            RenderTurnStatus::Yielded
        );
        assert_eq!(cursor.retained_backing_bytes(), expected as u64);
        let turn = cursor.step(&mut bytes).unwrap();
        assert_eq!(turn.status, RenderTurnStatus::InputComplete);
        assert_eq!(&bytes[..turn.emitted_bytes], b"\x05\0\0\0[\"a\"]");
        assert_eq!(cursor.retained_backing_bytes(), expected as u64);
        cursor.cancel();
        assert_eq!(cursor.retained_backing_bytes(), expected as u64);
    }

    #[test]
    fn inconsistent_batch_and_unknown_local_type_fail_without_guessing() {
        use super::super::{ResultField, build_arrow_query_result};
        use arrow::array::{Int16Array, Int64Array};
        let (host, capacity) = fixture();
        for mismatch in [false, true] {
            let (root, window) = host
                .root_admission()
                .try_begin_root_with_result(
                    WorkRequest::new(WorkClass::Management),
                    ResultWindowClass::Local,
                )
                .unwrap();
            let source = LocalResultProducer::try_new(
                &root.owner.scope(),
                window.retain_alias(),
                ClientPresentationFamily::TrinoJson(novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                }),
            )
            .unwrap();
            let result = source.produce(|| {
                if mismatch {
                    let mut result = build_arrow_query_result(
                        vec![ResultField::new(
                            "value",
                            novarocks_type_contract::FunctionValueType::new(DataType::Int64, false),
                        )],
                        vec![Arc::new(Int64Array::from(vec![1]))],
                    )?;
                    result.columns = vec![ResultField::new(
                        "value",
                        novarocks_type_contract::FunctionValueType::new(DataType::Utf8, false),
                    )];
                    Ok(result)
                } else {
                    build_arrow_query_result(
                        vec![ResultField::new(
                            "value",
                            novarocks_type_contract::FunctionValueType::new(DataType::Int16, false),
                        )],
                        vec![Arc::new(Int16Array::from(vec![1]))],
                    )
                }
            });
            assert!(result.is_err());
            root.owner.complete();
            root.business.release();
            drop(window);
            assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        }
    }
}
