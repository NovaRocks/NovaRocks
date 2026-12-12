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

//! Coordinator ownership for ordinary distributed statistics execution.
//!
//! Connector control freezes the exact scan inputs, aggregate functions, and
//! artifact identities. SQL then plans only ordinary scan/aggregate/exchange/
//! unpivot/result operators. This module retains the frozen expectations and
//! validates the Root result stream before the provider session may finish.

pub(crate) mod completion;
pub(crate) mod preparation;

use novarocks_native_adapter::root_record_assembly::{
    RootRecordAssembly, RootRecordAssemblyError, RootRecordDomain,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[cfg(test)]
use arrow::array::{Array, BinaryArray, Int32Array, ListArray, MapArray, StringArray};
use arrow::datatypes::Schema;
#[cfg(test)]
use arrow::datatypes::{DataType, Field, Fields};
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorPayloadRetentionGuard, StatisticsArtifactDraft,
};
use novarocks_connector_api::connector::{
    StatisticsArtifactIdentity, StatisticsRequiredAggregation,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorReadSelector};

use crate::query_execution::contract::{DistributedQueryError, DistributedQueryErrorKind};

/// Rejection from the original statistics decoder. Typed producers retain
/// their concrete source; local contract diagnostics have no invented fact.
#[derive(Debug)]
pub enum StatisticsDecodeFailure {
    Connector(novarocks_connector_types::ConnectorError),
    // Includes the codec author's cumulative body and row budget refusals.
    Record(novarocks_native_adapter::root_statistics_codec::StatisticsCodecError),
    Framing(novarocks_native_adapter::root_record_assembly::RootRecordFramingError),
    Contract(String),
}
impl From<novarocks_connector_types::ConnectorError> for StatisticsDecodeFailure {
    fn from(error: novarocks_connector_types::ConnectorError) -> Self {
        Self::Connector(error)
    }
}
impl From<novarocks_native_adapter::root_record_assembly::RootRecordFramingError>
    for StatisticsDecodeFailure
{
    fn from(error: novarocks_native_adapter::root_record_assembly::RootRecordFramingError) -> Self {
        Self::Framing(error)
    }
}
impl From<novarocks_native_adapter::root_record_assembly::RootRecordAssemblyError<Self>>
    for StatisticsDecodeFailure
{
    fn from(
        error: novarocks_native_adapter::root_record_assembly::RootRecordAssemblyError<Self>,
    ) -> Self {
        match error {
            novarocks_native_adapter::root_record_assembly::RootRecordAssemblyError::Framing(
                error,
            ) => Self::Framing(error),
            novarocks_native_adapter::root_record_assembly::RootRecordAssemblyError::Sink(
                error,
            ) => error,
        }
    }
}
impl From<String> for StatisticsDecodeFailure {
    fn from(detail: String) -> Self {
        Self::Contract(detail)
    }
}
impl From<&str> for StatisticsDecodeFailure {
    fn from(detail: &str) -> Self {
        Self::Contract(detail.to_owned())
    }
}
impl std::fmt::Display for StatisticsDecodeFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connector(error) => std::fmt::Display::fmt(error, formatter),
            Self::Record(error) => write!(formatter, "statistics Root record: {error}"),
            Self::Framing(error) => std::fmt::Display::fmt(error, formatter),
            Self::Contract(detail) => formatter.write_str(detail),
        }
    }
}
impl std::error::Error for StatisticsDecodeFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Connector(error) => Some(error),
            Self::Record(error) => Some(error),
            Self::Framing(error) => Some(error),
            Self::Contract(_) => None,
        }
    }
}

#[cfg(test)]
fn artifact_input_fields_type() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Int32, false)))
}

#[cfg(test)]
fn artifact_properties_type() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, false),
            ])),
            false,
        )),
        false,
    )
}

/// Move-only execution contract retained by the FE coordinator until Root EOF
/// and every required execution terminal have both been observed.
pub struct StatisticsCollectionProgram {
    table: novarocks_connector_types::ConnectorTableHandle,
    read_version_ordinal: i64,
    required: Vec<StatisticsRequiredAggregation>,
}

impl StatisticsCollectionProgram {
    pub fn try_new(
        table: novarocks_connector_types::ConnectorTableHandle,
        read_version_ordinal: Option<i64>,
        required: Vec<StatisticsRequiredAggregation>,
    ) -> Result<Self, DistributedQueryError> {
        if required.is_empty() {
            return Err(contract_violation(
                "empty statistics requirements must bypass distributed execution",
            ));
        }
        let read_version_ordinal = read_version_ordinal.ok_or_else(|| {
            contract_violation("statistics execution has no exact read version ordinal")
        })?;
        let identities = required
            .iter()
            .map(StatisticsRequiredAggregation::artifact)
            .collect::<BTreeSet<_>>();
        if identities.len() != required.len() {
            return Err(contract_violation(
                "statistics requirements contain duplicate artifact identities",
            ));
        }
        let mut inputs =
            BTreeMap::<usize, (&str, &novarocks_scalar_types::FunctionValueType)>::new();
        for requirement in &required {
            let input = requirement.input();
            if let Some((name, value_type)) =
                inputs.insert(input.ordinal(), (input.name(), input.value_type()))
                && (name != input.name() || value_type != input.value_type())
            {
                return Err(contract_violation(
                    "statistics requirements disagree on a scan column ordinal",
                ));
            }
        }
        Ok(Self {
            table,
            read_version_ordinal,
            required,
        })
    }

    pub fn table(&self) -> &novarocks_connector_types::ConnectorTableHandle {
        &self.table
    }

    pub const fn read_version_ordinal(&self) -> i64 {
        self.read_version_ordinal
    }

    pub fn required_aggregations(&self) -> &[StatisticsRequiredAggregation] {
        &self.required
    }

    pub fn scan_columns(&self) -> Vec<novarocks_connector_types::StatisticsScanColumn> {
        let mut columns = self
            .required
            .iter()
            .map(|requirement| requirement.input().clone())
            .collect::<Vec<_>>();
        columns.sort_by_key(|column| column.ordinal());
        columns.dedup_by_key(|column| column.ordinal());
        columns
    }

    pub(crate) fn result_decoder_with_capacity(
        &self,
        binding: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    ) -> Result<StatisticsRootResultDecoder, StatisticsDecodeFailure> {
        let retention =
            crate::query_execution::internal_result_cpu::InternalResultRetention::try_new(binding)?;
        let count = self.required.len();
        let expected_bytes = self.required.iter().try_fold(
            count
                .checked_mul(size_of::<StatisticsArtifactIdentity>() + size_of::<bool>())
                .ok_or_else(statistics_size_overflow)?,
            |total, requirement| {
                total
                    .checked_add(std::mem::size_of_val(requirement.artifact().input_fields()))
                    .ok_or_else(statistics_size_overflow)
            },
        )?;
        let author = retention.spi_guard();
        let (mut decoder, expectations) = author
            .allocate_owned(expected_bytes, || {
                StatisticsRootResultDecoder::new(
                    self.required.iter().map(|item| item.artifact().clone()),
                )
            })?
            .into_parts();
        decoder._expectations = Some(expectations);
        decoder.prepare_output(&author)?;
        decoder.retention = Some(retention);
        Ok(decoder)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatisticsRelationIdentity {
    catalog: String,
    namespace: String,
    table: String,
}

impl StatisticsRelationIdentity {
    pub fn try_new(
        catalog: impl Into<String>,
        namespace: impl Into<String>,
        table: impl Into<String>,
    ) -> Result<Self, DistributedQueryError> {
        let identity = Self {
            catalog: catalog.into(),
            namespace: namespace.into(),
            table: table.into(),
        };
        if identity.catalog.is_empty() || identity.namespace.is_empty() || identity.table.is_empty()
        {
            return Err(contract_violation(
                "statistics collection relation identity is incomplete",
            ));
        }
        Ok(identity)
    }

    fn fqn(&self) -> String {
        format!("{}.{}.{}", self.catalog, self.namespace, self.table)
    }
}

/// How much one collection's scan may return in a batch.
///
/// A collection has no session to lower this, so it states the contract's own
/// maximum, which means "unconstrained" rather than a number someone chose.
fn admit_statistics_scan_binding(
    bindings: &crate::catalog_application::query_bindings::QueryTableBindingStore,
    identity: &StatisticsRelationIdentity,
    program: &StatisticsCollectionProgram,
    planning_pin: ConnectorControlPlanningPin,
) -> Result<novarocks_sql::binding::SqlTableBindingId, DistributedQueryError> {
    let input_schema = Arc::new(Schema::new(
        program
            .scan_columns()
            .iter()
            .map(|column| {
                column
                    .value_type()
                    .try_to_field(column.name())
                    .map_err(|error| contract_violation(error.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?,
    ));
    let scan_identity =
        novarocks_sql::planning::query_execution::FrozenConnectorScanIdentity::try_new(
            identity.catalog.as_str(),
            identity.namespace.as_str(),
            identity.table.as_str(),
        )
        .map_err(contract_violation)?;
    let version_ordinal = program.read_version_ordinal();
    let key = crate::catalog_application::query_bindings::QueryTableBindingKey::snapshot(
        &identity.catalog,
        &identity.namespace,
        &identity.table,
        version_ordinal,
    );
    bindings
        .resolve_or_insert_with_id(key, |binding| {
            Ok(crate::catalog_application::query_bindings::QueryTableBinding {
                resolved: novarocks_sql::planning::query_execution::pinned_version_resolved_analyzer_table(
                    &scan_identity,
                    input_schema.clone(),
                    binding,
                    version_ordinal,
                ),
                statistics_pin: None,
                admission: crate::catalog_application::query_bindings::QueryTableBindingAdmission::Exact(
                    planning_pin.clone(),
                ),
                source_metadata: None,
                // A collection measures one snapshot, so the binding offers
                // exactly that one. Offering it as the current read as well
                // would let a freeze resolve to whatever is current by then,
                // which is a different table from the one the evidence will
                // be stamped with.
                scan_materialization: None,
                mv_target_read: None,
                write_target_admission: None,
                frozen_cohort_read: None,
                frozen_snapshot_materializations: BTreeMap::from([(
                    version_ordinal,
                    crate::catalog_application::query_bindings::QueryScanMaterialization {
                        table: program.table().clone(),
                        selector: ConnectorReadSelector::SnapshotId(version_ordinal),
                        mv_partition_selection: None,
                        planning_pin: planning_pin.clone(),
                    },
                )]),
                prepared_source_reads: BTreeMap::new(),
            })
        })
        .map_err(contract_violation)
}

/// Streaming decoder for the ordinary Root Result relation.
///
/// Identity and body are data-plane values. Properties are intentionally empty
/// for ANALYZE; the provider session validates the compact body and derives
/// provider metadata while consuming `finish`.
pub struct StatisticsRootResultDecoder {
    relay_assembly: RootRecordAssembly,
    relayed_record_count: u64,
    expected: Vec<StatisticsArtifactIdentity>,
    seen: Vec<bool>,
    observed: StatisticsArtifactList,
    _expectations: Option<ConnectorPayloadRetentionGuard>,
    root_eof: bool,
    execution_succeeded: bool,
    #[cfg(test)]
    local_assembly: bool,
    retention: Option<crate::query_execution::internal_result_cpu::InternalResultRetention>,
}

#[derive(Debug, Default)]
pub struct StatisticsArtifactList {
    artifacts: Vec<StatisticsArtifactDraft>,
    index: Option<ConnectorPayloadRetentionGuard>,
}

impl StatisticsArtifactList {
    pub(crate) fn into_parts(
        self,
    ) -> (
        Vec<StatisticsArtifactDraft>,
        Option<ConnectorPayloadRetentionGuard>,
    ) {
        (self.artifacts, self.index)
    }
}

impl std::ops::Deref for StatisticsArtifactList {
    type Target = [StatisticsArtifactDraft];

    fn deref(&self) -> &Self::Target {
        &self.artifacts
    }
}

#[cfg(test)]
impl From<Vec<StatisticsArtifactDraft>> for StatisticsArtifactList {
    fn from(artifacts: Vec<StatisticsArtifactDraft>) -> Self {
        Self {
            artifacts,
            index: None,
        }
    }
}

fn statistics_size_overflow() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "statistics result backing size overflows",
    )
}

impl StatisticsRootResultDecoder {
    #[cfg(test)]
    pub(crate) fn for_test_with_capacity(
        expected: impl IntoIterator<Item = StatisticsArtifactIdentity>,
        binding: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    ) -> Self {
        let retention =
            crate::query_execution::internal_result_cpu::InternalResultRetention::try_new(binding)
                .unwrap();
        let mut decoder = Self::new(expected);
        decoder.prepare_output(&retention.spi_guard()).unwrap();
        decoder.retention = Some(retention);
        decoder
    }
    #[cfg(test)]
    fn for_test_local(expected: impl IntoIterator<Item = StatisticsArtifactIdentity>) -> Self {
        let mut decoder = Self::new(expected);
        decoder.local_assembly = true;
        decoder
    }

    fn new(expected: impl IntoIterator<Item = StatisticsArtifactIdentity>) -> Self {
        let mut expected: Vec<_> = expected.into_iter().collect();
        expected.sort_unstable();
        expected.dedup();
        Self {
            relayed_record_count: 0,
            relay_assembly: RootRecordAssembly::new(RootRecordDomain::Statistics),
            seen: vec![false; expected.len()],
            expected,
            observed: StatisticsArtifactList::default(),
            _expectations: None,
            root_eof: false,
            execution_succeeded: false,
            retention: None,
            #[cfg(test)]
            local_assembly: false,
        }
    }

    fn prepare_output(
        &mut self,
        author: &ConnectorPayloadRetentionGuard,
    ) -> Result<(), StatisticsDecodeFailure> {
        let count = self.expected.len();
        if count == 0 {
            return Ok(());
        }
        let layout = std::alloc::Layout::array::<StatisticsArtifactDraft>(count)
            .map_err(|_| statistics_size_overflow())?;
        let (artifacts, index) = author
            .allocate_owned(layout.size(), || Vec::with_capacity(count))?
            .into_parts();
        self.observed = StatisticsArtifactList {
            artifacts,
            index: Some(index),
        };
        Ok(())
    }

    #[cfg(test)]
    pub fn apply_chunk(
        &mut self,
        chunk: &novarocks_execution::exec::chunk::Chunk,
    ) -> Result<(), StatisticsDecodeFailure> {
        if self.root_eof {
            return Err("statistics Root emitted a trailing batch after EOF".into());
        }
        let batch = &chunk.record_batch();
        let schema = batch.schema();
        // The Root relation is these four columns in this order. Only the
        // body's nullability is left to the plan: it is whatever the
        // aggregates the provider asked for return, and an aggregate that
        // cannot return null produces a column that says so. A null body is
        // refused per row below either way, so the plan is free to state the
        // stronger fact without the decoder having to predict it.
        let expected_schema = Schema::new(vec![
            Field::new("input_fields", artifact_input_fields_type(), false),
            Field::new("blob_type", DataType::Utf8, false),
            Field::new(
                "body",
                DataType::Binary,
                schema
                    .fields()
                    .get(2)
                    .is_some_and(|field| field.is_nullable()),
            ),
            Field::new("properties", artifact_properties_type(), false),
        ]);
        if schema.as_ref() != &expected_schema {
            return Err(format!(
                "statistics Root schema mismatch: expected {expected_schema:?}, received {schema:?}"
            )
            .into());
        }
        let input_fields = batch
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| "statistics Root input_fields is not List<Int32>".to_string())?;
        let blob_types = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| "statistics Root blob_type is not Utf8".to_string())?;
        let bodies = batch
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| "statistics Root body is not Binary".to_string())?;
        let properties = batch
            .column(3)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or_else(|| "statistics Root properties is not Map<Utf8, Utf8>".to_string())?;
        for row in 0..batch.num_rows() {
            if input_fields.is_null(row)
                || blob_types.is_null(row)
                || bodies.is_null(row)
                || properties.is_null(row)
            {
                return Err("statistics Root artifact row contains a null value".into());
            }
            let fields = input_fields.value(row);
            let fields = fields
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| "statistics Root input_fields item is not Int32".to_string())?;
            if fields.null_count() != 0 {
                return Err("statistics Root input_fields contains a null item".into());
            }
            let property_offsets = properties.value_offsets();
            let property_count = usize::try_from(property_offsets[row + 1] - property_offsets[row])
                .map_err(|_| "statistics Root properties offset is invalid".to_string())?;
            if property_count != 0 {
                return Err("ANALYZE statistics Root properties must be empty".into());
            }
            self.apply_artifact(
                fields.values().iter().copied(),
                blob_types.value(row),
                bodies.value(row),
            )?;
        }
        Ok(())
    }

    /// Apply one complete StatisticsArtifactV1 record relayed from the
    /// Backend, under the same identity, membership and body rules.
    /// Validate complete local domain consumption before the coordinator
    /// records End. This count is relation rows, not affected write rows.
    pub(crate) fn check_relay_end(&self, output_rows: u64) -> Result<(), StatisticsDecodeFailure> {
        self.relay_assembly.finish()?;
        if output_rows != self.relayed_record_count {
            return Err("internal root End differs from decoded record count".into());
        }
        Ok(())
    }

    /// Reserve partial record backing against the original result byte budget.
    /// A complete borrowed record needs no assembly copy.
    pub(crate) fn apply_relay_body(&mut self, body: &[u8]) -> Result<(), StatisticsDecodeFailure> {
        if self.root_eof {
            return Err("statistics Root emitted a trailing body after EOF".into());
        }
        #[cfg(test)]
        let explicit_local = self.local_assembly;
        #[cfg(not(test))]
        let explicit_local = false;
        let author = self
            .retention
            .as_ref()
            .map(
                crate::query_execution::internal_result_cpu::InternalResultRetention::try_spi_guard,
            )
            .transpose()
            .map_err(|error| {
                StatisticsDecodeFailure::Connector(
                    novarocks_connector_types::ConnectorError::from_domain(
                        novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                        error,
                    ),
                )
            })?;
        let mut assembly = std::mem::replace(
            &mut self.relay_assembly,
            RootRecordAssembly::new(RootRecordDomain::Statistics),
        );
        let consume = |record: &[u8]| -> Result<(), StatisticsDecodeFailure> {
            self.apply_record(record)?;
            self.relayed_record_count = self
                .relayed_record_count
                .checked_add(1)
                .ok_or("internal root record count overflow")?;
            Ok(())
        };
        let result = match author {
            Some(author) => assembly.push_budgeted(
                body,
                |bytes| {
                    author
                        .reserve_owned_bytes(bytes)
                        .map_err(StatisticsDecodeFailure::Connector)
                },
                consume,
            ),
            None if explicit_local => assembly.push(body, consume),
            None => {
                let error = novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                    "statistics Root assembly requires its original byte-budget author",
                );
                Err(RootRecordAssemblyError::Sink(
                    StatisticsDecodeFailure::Connector(error),
                ))
            }
        };
        self.relay_assembly = assembly;
        result.map_err(StatisticsDecodeFailure::from)
    }

    pub fn apply_record(&mut self, record: &[u8]) -> Result<(), StatisticsDecodeFailure> {
        if self.root_eof {
            return Err("statistics Root emitted a trailing record after EOF".into());
        }
        let view =
            novarocks_native_adapter::root_statistics_codec::StatisticsArtifactRecordView::parse(
                record,
            )
            .map_err(StatisticsDecodeFailure::Record)?;
        self.apply_artifact(view.field_ids(), view.blob_type(), view.body())
    }

    fn apply_artifact(
        &mut self,
        field_ids: impl ExactSizeIterator<Item = i32> + Clone,
        blob_type: &str,
        body: &[u8],
    ) -> Result<(), StatisticsDecodeFailure> {
        StatisticsArtifactIdentity::validate_borrowed(field_ids.clone(), blob_type)?;
        let index = self
            .expected
            .binary_search_by(|expected| {
                expected
                    .input_fields()
                    .iter()
                    .copied()
                    .cmp(field_ids.clone())
                    .then_with(|| expected.blob_type().cmp(blob_type))
            })
            .map_err(|_| "statistics Root emitted unexpected artifact identity")?;
        let expected = &self.expected[index];
        if self.seen[index] {
            return Err(format!(
                "statistics Root emitted duplicate artifact identity {expected:?}"
            )
            .into());
        }
        let copy_body = || bytes::Bytes::copy_from_slice(body);
        let draft = match &self.retention {
            Some(retention) => {
                let author = retention.spi_guard();
                let identity = author
                    .allocate_owned(std::mem::size_of_val(expected.input_fields()), || {
                        expected.clone()
                    })?;
                let bytes = StatisticsArtifactDraft::copied_body_bytes(body.len())
                    .ok_or_else(statistics_size_overflow)?;
                let body = author.allocate_owned(bytes, copy_body)?;
                StatisticsArtifactDraft::from_retained_parts(identity, body, None)?
            }
            None => StatisticsArtifactDraft::from_identity(
                expected.clone(),
                copy_body(),
                BTreeMap::new(),
            )?,
        };
        self.observed.artifacts.push(draft);
        self.seen[index] = true;
        Ok(())
    }

    pub fn observe_root_eof(&mut self) -> Result<(), StatisticsDecodeFailure> {
        self.relay_assembly.finish()?;
        if std::mem::replace(&mut self.root_eof, true) {
            return Err("statistics Root emitted duplicate EOF".into());
        }
        Ok(())
    }

    pub fn observe_execution_success(&mut self) -> Result<(), StatisticsDecodeFailure> {
        if std::mem::replace(&mut self.execution_succeeded, true) {
            return Err("statistics execution success was observed twice".into());
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<StatisticsArtifactList, StatisticsDecodeFailure> {
        if !self.root_eof {
            return Err("statistics Root EOF was not observed".into());
        }
        if !self.execution_succeeded {
            return Err("statistics execution did not reach all-success".into());
        }
        if self.observed.len() != self.expected.len() {
            let missing = self
                .expected
                .iter()
                .zip(&self.seen)
                .find(|(_, seen)| !**seen);
            return Err(format!(
                "statistics Root artifact membership is incomplete; first missing {missing:?}"
            )
            .into());
        }
        self.observed
            .artifacts
            .sort_unstable_by(|left, right| left.identity().cmp(right.identity()));
        Ok(self.observed)
    }
}

fn contract_violation(message: impl Into<String>) -> DistributedQueryError {
    DistributedQueryError::new(DistributedQueryErrorKind::ContractViolation, message)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, BinaryArray, Int32Builder, ListBuilder, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use novarocks_connector_api::connector::StatisticsArtifactIdentity;
    use novarocks_execution::exec::chunk::Chunk;
    use novarocks_local_program::SlotId;

    use super::{StatisticsDecodeFailure, StatisticsRootResultDecoder};

    fn identity(field_id: i32, blob_type: &str) -> StatisticsArtifactIdentity {
        StatisticsArtifactIdentity::try_new(vec![field_id], Arc::<str>::from(blob_type))
            .expect("identity")
    }

    fn collection_requirement(
        value_type: novarocks_scalar_types::FunctionValueType,
        field_id: i32,
    ) -> novarocks_connector_api::connector::StatisticsRequiredAggregation {
        novarocks_connector_api::connector::StatisticsRequiredAggregation::try_new(
            novarocks_connector_types::StatisticsScanColumn::try_new(0, "v", value_type)
                .expect("checked scan column"),
            "$test_stat",
            identity(field_id, "test/blob"),
        )
        .expect("checked statistics requirement")
    }

    fn collection_program(
        required: Vec<novarocks_connector_api::connector::StatisticsRequiredAggregation>,
    ) -> Result<super::StatisticsCollectionProgram, super::DistributedQueryError> {
        use bytes::Bytes;
        use novarocks_connector_types::{ConnectorInstanceId, ConnectorTableHandle};

        super::StatisticsCollectionProgram::try_new(
            ConnectorTableHandle::try_new(
                ConnectorInstanceId::parse("statistics_value_type_test").expect("instance id"),
                Bytes::from_static(b"table"),
            )
            .expect("checked table handle"),
            Some(7),
            required,
        )
    }

    #[test]
    fn statistics_program_keeps_exact_tagged_scan_columns() {
        use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};

        for (carrier, logical) in [
            (DataType::FixedSizeBinary(16), ValueLogicalType::Uuid),
            (DataType::LargeBinary, ValueLogicalType::Variant),
        ] {
            let authored = FunctionValueType::try_with_logical_type(carrier, true, logical)
                .expect("authored source type");
            let field = authored.try_to_field("v").expect("tagged source field");
            let source = FunctionValueType::try_from_field(&field).expect("exact field projection");
            assert_eq!(source, authored);
            let program = collection_program(vec![
                collection_requirement(source.clone(), 1),
                collection_requirement(source.clone(), 2),
            ])
            .expect("same ordinal and exact type can serve distinct artifacts");
            assert_eq!(program.required_aggregations().len(), 2);
            assert_eq!(program.read_version_ordinal(), 7);
            let columns = program.scan_columns();
            assert_eq!(columns.len(), 1);
            assert_eq!(columns[0].ordinal(), 0);
            assert_eq!(columns[0].value_type(), &source);
            assert_eq!(
                columns[0]
                    .value_type()
                    .try_to_field("v")
                    .expect("scan schema"),
                field
            );
        }
    }

    #[test]
    fn statistics_program_rejects_same_ordinal_with_a_different_root_domain() {
        use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};

        for (carrier, logical) in [
            (DataType::FixedSizeBinary(16), ValueLogicalType::Uuid),
            (DataType::LargeBinary, ValueLogicalType::Variant),
        ] {
            let semantic = FunctionValueType::try_with_logical_type(carrier.clone(), true, logical)
                .expect("authored semantic source");
            let physical = FunctionValueType::new(carrier, true);
            for (first, second) in [(semantic.clone(), physical.clone()), (physical, semantic)] {
                let error = collection_program(vec![
                    collection_requirement(first, 1),
                    collection_requirement(second, 2),
                ])
                .err()
                .expect("same carrier and nullability cannot hide a root conflict");
                assert_eq!(
                    error.kind(),
                    super::DistributedQueryErrorKind::ContractViolation
                );
                assert_eq!(
                    error.message(),
                    "statistics requirements disagree on a scan column ordinal"
                );
            }
        }
    }

    #[test]
    fn statistics_scan_field_admission_rejects_unknown_and_wrong_tags() {
        use novarocks_scalar_types::{
            FunctionValueType, NR_LOGICAL_TYPE_KEY, ValueLogicalType, ValueTypeError,
        };

        for (carrier, tag, expected) in [
            (
                DataType::FixedSizeBinary(16),
                "unknown",
                ValueTypeError::UnknownLogicalMetadata,
            ),
            (
                DataType::LargeBinary,
                "uuid",
                ValueTypeError::InvalidLogicalCarrier(ValueLogicalType::Uuid),
            ),
            (
                DataType::FixedSizeBinary(16),
                "variant",
                ValueTypeError::InvalidLogicalCarrier(ValueLogicalType::Variant),
            ),
        ] {
            let field = Field::new("v", carrier, true).with_metadata(std::collections::HashMap::<
                String,
                String,
            >::from([(
                NR_LOGICAL_TYPE_KEY.to_owned(),
                tag.to_owned(),
            )]));
            assert_eq!(FunctionValueType::try_from_field(&field), Err(expected));
        }
    }

    type StatisticsArtifactTestRow<'a> = (&'a [i32], &'a str, &'a [u8], &'a [(&'a str, &'a str)]);

    fn chunk(rows: &[StatisticsArtifactTestRow<'_>]) -> Chunk {
        let schema = Arc::new(Schema::new(vec![
            Field::new("input_fields", super::artifact_input_fields_type(), false),
            Field::new("blob_type", DataType::Utf8, false),
            Field::new("body", DataType::Binary, true),
            Field::new("properties", super::artifact_properties_type(), false),
        ]));
        let mut fields = ListBuilder::new(Int32Builder::new()).with_field(Arc::new(Field::new(
            "item",
            DataType::Int32,
            false,
        )));
        for (field_ids, _, _, _) in rows {
            for field_id in *field_ids {
                fields.values().append_value(*field_id);
            }
            fields.append(true);
        }
        let fields = Arc::new(fields.finish()) as ArrayRef;
        let types = Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(_, blob_type, _, _)| *blob_type),
        )) as ArrayRef;
        let bodies = Arc::new(BinaryArray::from_iter_values(
            rows.iter().map(|(_, _, body, _)| *body),
        )) as ArrayRef;
        let mut properties = arrow::array::MapBuilder::new(
            Some(arrow::array::MapFieldNames {
                entry: "entries".to_string(),
                key: "key".to_string(),
                value: "value".to_string(),
            }),
            arrow::array::StringBuilder::new(),
            arrow::array::StringBuilder::new(),
        )
        .with_keys_field(Arc::new(Field::new("key", DataType::Utf8, false)))
        .with_values_field(Arc::new(Field::new("value", DataType::Utf8, false)));
        for (_, _, _, row_properties) in rows {
            for (key, value) in *row_properties {
                properties.keys().append_value(*key);
                properties.values().append_value(*value);
            }
            properties.append(true).expect("empty properties row");
        }
        let properties = Arc::new(properties.finish()) as ArrayRef;
        let slot_ids = [
            SlotId::new(1),
            SlotId::new(2),
            SlotId::new(3),
            SlotId::new(4),
        ];
        let chunk_schema =
            novarocks_execution::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
                schema.as_ref(),
                &slot_ids,
            )
            .expect("chunk schema");
        Chunk::try_new_with_chunk_schema(
            RecordBatch::try_new(schema, vec![fields, types, bodies, properties]).expect("batch"),
            chunk_schema,
        )
        .expect("chunk")
    }

    /// The Backend statistics encoder's records for `chunk`, cut into tiny
    /// bodies and reassembled.
    fn statistics_records(chunk: &Chunk) -> Vec<Vec<u8>> {
        use novarocks_native_adapter::root_record_assembly::{
            RootRecordAssembly, RootRecordDomain,
        };
        use novarocks_native_adapter::root_statistics_codec::{
            StatisticsArtifactEncoder, StatisticsCodecStatus, StatisticsCodecTotals,
        };
        let mut encoder = StatisticsArtifactEncoder::try_new(
            chunk.record_batch().clone(),
            StatisticsCodecTotals::default(),
        )
        .expect("statistics relation");
        let mut stream = Vec::new();
        let mut output = vec![0_u8; 9];
        loop {
            let turn = encoder.step(&mut output).expect("encodable artifacts");
            stream.extend_from_slice(&output[..turn.emitted_bytes]);
            if turn.status == StatisticsCodecStatus::InputComplete {
                break;
            }
        }
        let mut assembly = RootRecordAssembly::new(RootRecordDomain::Statistics);
        let mut records = Vec::new();
        for body in stream.chunks(4) {
            assembly
                .push(body, |record| {
                    records.push(record.to_vec());
                    Ok::<(), std::convert::Infallible>(())
                })
                .unwrap();
        }
        assembly.finish().unwrap();
        records
    }

    #[test]
    fn production_statistics_decoder_without_author_is_refused_even_in_tests() {
        let mut decoder = StatisticsRootResultDecoder::new([identity(1, "theta-v1")]);
        let record = statistics_records(&chunk(&[(&[1], "theta-v1", b"one", &[])])).remove(0);
        let error = decoder.apply_relay_body(&record).unwrap_err();
        let StatisticsDecodeFailure::Connector(error) = error else {
            panic!("missing original author must be a typed connector rejection");
        };
        assert_eq!(
            error.kind(),
            novarocks_connector_types::ConnectorErrorKind::InvalidRequest
        );
        assert_eq!(decoder.relay_assembly.retained_bytes(), 0);
        assert!(decoder.observed.is_empty());
    }

    #[test]
    fn last_artifact_body_clone_retains_window_after_decoder_and_artifacts_exit() {
        let (_control, root, binding, capacity) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let mut decoder = StatisticsRootResultDecoder::for_test_with_capacity(
            [identity(1, "theta-v1")],
            &binding,
        );
        for record in statistics_records(&chunk(&[(&[1], "theta-v1", b"one", &[])])) {
            decoder.apply_relay_body(&record).unwrap();
        }
        decoder.observe_root_eof().unwrap();
        decoder.observe_execution_success().unwrap();
        let artifacts = decoder.finish().unwrap();
        let body = artifacts[0].body().clone();
        drop(binding);
        root.owner.complete();
        root.business.release();
        drop(artifacts);
        assert_eq!(body.as_ref(), b"one");
        assert_eq!(capacity.snapshot().held_positions, [0, 0, 1, 0]);
        drop(body);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[test]
    fn relayed_body_end_refuses_partial_record_and_preserves_all_success_gate() {
        let record = statistics_records(&chunk(&[(&[1], "theta-v1", b"one", &[])])).remove(0);
        let expected = StatisticsArtifactIdentity::try_new(vec![1], "theta-v1").unwrap();
        let mut decoder = StatisticsRootResultDecoder::for_test_local([expected.clone()]);
        decoder.apply_relay_body(&record[..7]).unwrap();
        assert!(
            decoder
                .observe_root_eof()
                .unwrap_err()
                .to_string()
                .contains("unfinished")
        );
        assert!(!decoder.root_eof);
        decoder.apply_relay_body(&record[7..]).unwrap();
        assert!(decoder.check_relay_end(2).is_err());
        assert!(!decoder.root_eof);
        decoder.check_relay_end(1).unwrap();
        decoder.observe_root_eof().unwrap();
        assert!(
            decoder
                .finish()
                .unwrap_err()
                .to_string()
                .contains("all-success")
        );
        let mut decoder = StatisticsRootResultDecoder::for_test_local([expected]);
        decoder.apply_relay_body(&record).unwrap();
        decoder.observe_root_eof().unwrap();
        decoder.observe_execution_success().unwrap();
        assert_eq!(decoder.finish().unwrap().len(), 1);
    }

    #[test]
    fn relayed_statistics_records_match_the_arrow_relation() {
        let rows = chunk(&[
            (&[1], "apache-datasketches-theta-v1", b"one", &[]),
            (&[2, 3], "apache-datasketches-theta-v1", b"two", &[]),
        ]);
        let expected = || {
            StatisticsRootResultDecoder::for_test_local([
                StatisticsArtifactIdentity::try_new(vec![1], "apache-datasketches-theta-v1")
                    .unwrap(),
                StatisticsArtifactIdentity::try_new(vec![2, 3], "apache-datasketches-theta-v1")
                    .unwrap(),
            ])
        };
        let mut from_chunk = expected();
        from_chunk.apply_chunk(&rows).unwrap();
        from_chunk.observe_root_eof().unwrap();
        from_chunk.observe_execution_success().unwrap();
        let mut from_records = expected();
        for record in statistics_records(&rows) {
            for body in record.chunks(3) {
                from_records.apply_relay_body(body).unwrap();
            }
        }
        from_records.observe_root_eof().unwrap();
        from_records.observe_execution_success().unwrap();
        assert_eq!(
            &*from_records.finish().unwrap(),
            &*from_chunk.finish().unwrap()
        );
        // Duplicates and unexpected identities are refused on the record path too.
        let mut duplicate = expected();
        let records = statistics_records(&rows);
        duplicate.apply_record(&records[0]).unwrap();
        assert!(duplicate.apply_record(&records[0]).is_err());
        let mut unexpected = StatisticsRootResultDecoder::for_test_local([identity(9, "x")]);
        assert!(unexpected.apply_record(&records[0]).is_err());
    }

    #[test]
    fn statistics_root_decoder_requires_eof_success_and_exact_membership() {
        let mut decoder = StatisticsRootResultDecoder::for_test_local([
            identity(1, "apache-datasketches-theta-v1"),
            identity(2, "apache-datasketches-theta-v1"),
        ]);
        decoder
            .apply_chunk(&chunk(&[(
                &[1],
                "apache-datasketches-theta-v1",
                b"one",
                &[],
            )]))
            .expect("first batch");
        decoder
            .apply_chunk(&chunk(&[(
                &[2],
                "apache-datasketches-theta-v1",
                b"two",
                &[],
            )]))
            .expect("second batch");
        assert!(decoder.finish().unwrap_err().to_string().contains("EOF"));

        let mut decoder = StatisticsRootResultDecoder::for_test_local([
            identity(1, "apache-datasketches-theta-v1"),
            identity(2, "apache-datasketches-theta-v1"),
        ]);
        decoder
            .apply_chunk(&chunk(&[
                (&[1], "apache-datasketches-theta-v1", b"one", &[]),
                (&[2], "apache-datasketches-theta-v1", b"two", &[]),
            ]))
            .expect("batch");
        decoder.observe_root_eof().expect("EOF");
        assert!(
            decoder
                .finish()
                .unwrap_err()
                .to_string()
                .contains("all-success")
        );

        let mut decoder = StatisticsRootResultDecoder::for_test_local([
            identity(1, "apache-datasketches-theta-v1"),
            identity(2, "apache-datasketches-theta-v1"),
        ]);
        decoder
            .apply_chunk(&chunk(&[
                (&[1], "apache-datasketches-theta-v1", b"one", &[]),
                (&[2], "apache-datasketches-theta-v1", b"two", &[]),
            ]))
            .expect("batch");
        decoder.observe_root_eof().expect("EOF");
        decoder.observe_execution_success().expect("all-success");
        assert_eq!(decoder.finish().expect("complete").len(), 2);
    }

    #[test]
    fn statistics_root_decoder_rejects_unknown_duplicate_missing_and_trailing() {
        let expected = identity(1, "apache-datasketches-theta-v1");

        let mut unknown = StatisticsRootResultDecoder::for_test_local([expected.clone()]);
        assert!(
            unknown
                .apply_chunk(&chunk(&[(
                    &[2],
                    "apache-datasketches-theta-v1",
                    b"body",
                    &[]
                )]))
                .unwrap_err()
                .to_string()
                .contains("unexpected")
        );

        let mut duplicate = StatisticsRootResultDecoder::for_test_local([expected.clone()]);
        duplicate
            .apply_chunk(&chunk(&[(
                &[1],
                "apache-datasketches-theta-v1",
                b"body",
                &[],
            )]))
            .expect("first");
        assert!(
            duplicate
                .apply_chunk(&chunk(&[(
                    &[1],
                    "apache-datasketches-theta-v1",
                    b"body",
                    &[]
                )]))
                .unwrap_err()
                .to_string()
                .contains("duplicate")
        );

        let mut missing = StatisticsRootResultDecoder::for_test_local([expected.clone()]);
        missing.observe_root_eof().expect("EOF");
        missing.observe_execution_success().expect("all-success");
        assert!(
            missing
                .finish()
                .unwrap_err()
                .to_string()
                .contains("incomplete")
        );

        let mut trailing = StatisticsRootResultDecoder::for_test_local([expected]);
        trailing.observe_root_eof().expect("EOF");
        assert!(
            trailing
                .apply_chunk(&chunk(&[]))
                .unwrap_err()
                .to_string()
                .contains("trailing")
        );
    }

    #[test]
    fn statistics_root_decoder_preserves_composite_identity_and_rejects_properties() {
        let composite = StatisticsArtifactIdentity::try_new(
            vec![7, 9],
            Arc::<str>::from("future-composite-v1"),
        )
        .expect("composite identity");
        let mut decoder = StatisticsRootResultDecoder::for_test_local([composite]);
        decoder
            .apply_chunk(&chunk(&[(&[7, 9], "future-composite-v1", b"body", &[])]))
            .expect("composite artifact");
        decoder.observe_root_eof().expect("EOF");
        decoder.observe_execution_success().expect("all-success");
        let drafts = decoder.finish().expect("complete");
        assert_eq!(drafts[0].identity().input_fields(), &[7, 9]);

        let mut decoder = StatisticsRootResultDecoder::for_test_local([identity(
            1,
            "apache-datasketches-theta-v1",
        )]);
        assert!(
            decoder
                .apply_chunk(&chunk(&[(
                    &[1],
                    "apache-datasketches-theta-v1",
                    b"body",
                    &[("ndv", "1")],
                )]))
                .unwrap_err()
                .to_string()
                .contains("properties must be empty")
        );
    }

    fn original_statistics_source(
        error: super::StatisticsDecodeFailure,
    ) -> novarocks_failure_types::SharedFailureCause {
        use crate::query_execution::internal_consumer::domain_state::InternalDomainFailure;
        match InternalDomainFailure::from(error) {
            InternalDomainFailure::Source(source) => source,
            InternalDomainFailure::Diagnostic(_) => panic!("an original typed source was erased"),
        }
    }

    #[test]
    fn arrow_identity_failure_retains_the_original_connector_source() {
        use novarocks_connector_types::ConnectorError;
        use novarocks_failure_types::{FailureClass, FailureProjection};
        let expected = StatisticsArtifactIdentity::try_new(vec![-1], "theta-v1").unwrap_err();
        let mut decoder = StatisticsRootResultDecoder::for_test_local([identity(1, "theta-v1")]);
        let source = original_statistics_source(
            decoder
                .apply_chunk(&chunk(&[(&[-1], "theta-v1", b"body", &[])]))
                .unwrap_err(),
        );
        assert_eq!(source.downcast_ref::<ConnectorError>(), Some(&expected));
        assert_eq!(source.failure_fact(), expected.failure_fact());
        assert_eq!(source.failure_fact().class(), FailureClass::Data);
        assert!(decoder.observed.is_empty());
    }

    #[test]
    fn relayed_inconsistent_header_preserves_original_codec_source() {
        use novarocks_failure_types::{FailureClass, FailureProjection};
        use novarocks_native_adapter::root_statistics_codec::StatisticsCodecError;
        let mut header = Vec::from(*b"STA1");
        for word in [29u32, 1, 1, 24 * 1024 * 1024, 0] {
            header.extend_from_slice(&word.to_le_bytes());
        }
        let mut decoder = StatisticsRootResultDecoder::for_test_local([identity(1, "x")]);
        let source = original_statistics_source(decoder.apply_relay_body(&header).unwrap_err());
        assert_eq!(
            source.downcast_ref::<StatisticsCodecError>(),
            Some(&StatisticsCodecError::RecordLength)
        );
        assert_eq!(
            source.failure_fact(),
            StatisticsCodecError::RecordLength.failure_fact()
        );
        assert_eq!(source.failure_fact().class(), FailureClass::Data);
        assert_eq!(decoder.relayed_record_count, 0);
        assert!(decoder.observed.is_empty());
    }

    #[test]
    fn relayed_statistics_body_larger_than_old_limit_round_trips() {
        const BODY_BYTES: usize = 24 * 1024 * 1024;
        const SEGMENT_BYTES: usize = 1024 * 1024;
        let body: Vec<u8> = (0..BODY_BYTES).map(|i| (i % 251) as u8).collect();
        let blob_type = b"theta-v1";
        let record_len = 24 + 4 + blob_type.len() + body.len();
        let mut record = Vec::with_capacity(record_len);
        record.extend_from_slice(b"STA1");
        for word in [
            record_len as u32,
            1,
            blob_type.len() as u32,
            BODY_BYTES as u32,
            0,
            1,
        ] {
            record.extend_from_slice(&word.to_le_bytes());
        }
        record.extend_from_slice(blob_type);
        record.extend_from_slice(&body);
        let (_control, root, binding, _) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let mut decoder = StatisticsRootResultDecoder::for_test_with_capacity(
            [identity(1, "theta-v1")],
            &binding,
        );
        for segment in record.chunks(SEGMENT_BYTES) {
            decoder.apply_relay_body(segment).unwrap();
        }
        decoder.observe_root_eof().unwrap();
        decoder.observe_execution_success().unwrap();
        let artifacts = decoder.finish().unwrap();
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].body().as_ref(), body.as_slice());
        drop((artifacts, binding));
        root.owner.complete();
        root.business.release();
    }

    #[test]
    fn relayed_record_sink_failure_retains_the_original_codec_data_source() {
        use novarocks_failure_types::{FailureClass, FailureProjection};
        use novarocks_native_adapter::root_statistics_codec::StatisticsCodecError;
        let mut record = Vec::from(*b"STA1");
        for word in [29u32, 1, 1, 0, 0] {
            record.extend_from_slice(&word.to_le_bytes());
        }
        record.extend_from_slice(&0i32.to_le_bytes());
        record.push(b'x');
        let mut decoder = StatisticsRootResultDecoder::for_test_local([identity(1, "x")]);
        let source = original_statistics_source(decoder.apply_relay_body(&record).unwrap_err());
        assert_eq!(
            source.downcast_ref::<StatisticsCodecError>(),
            Some(&StatisticsCodecError::FieldIds)
        );
        assert_eq!(
            source.failure_fact(),
            StatisticsCodecError::FieldIds.failure_fact()
        );
        assert_eq!(source.failure_fact().class(), FailureClass::Data);
        assert_eq!(decoder.relayed_record_count, 0);
        assert!(decoder.observed.is_empty());
    }

    #[test]
    fn statistics_root_receives_more_than_4096_expected_artifacts() {
        let count = 4097;
        let mut decoder = StatisticsRootResultDecoder::for_test_local(
            (1..=count).map(|field| identity(field, "x")),
        );
        for field in 1..=count {
            let mut record = Vec::from(*b"STA1");
            for word in [29u32, 1, 1, 0, 0] {
                record.extend_from_slice(&word.to_le_bytes());
            }
            record.extend_from_slice(&field.to_le_bytes());
            record.push(b'x');
            decoder.apply_relay_body(&record).unwrap();
        }
        assert_eq!(decoder.relayed_record_count, count as u64);
        decoder.observe_root_eof().expect("complete Root stream");
        decoder
            .observe_execution_success()
            .expect("execution success");
        assert_eq!(decoder.finish().unwrap().len(), count as usize);
    }

    #[test]
    fn actual_result_capacity_refuses_copy_before_observing_statistics_artifact() {
        use novarocks_failure_types::{FailureClass, FailureProjection};

        let (_control, root, binding, _) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let window = binding.window_alias();
        let mut decoder =
            StatisticsRootResultDecoder::for_test_with_capacity([identity(1, "x")], &binding);
        let initial = window.retained_payload_bytes();
        let body_bytes = super::StatisticsArtifactDraft::copied_body_bytes(4).unwrap() as u64;
        let required = 4 + body_bytes;
        let held = window
            .reserve_payload_bytes(window.payload_capacity_bytes() - initial - (required - 1))
            .unwrap();
        let record = statistics_records(&chunk(&[(&[1], "x", b"body", &[])])).remove(0);
        let error = original_statistics_source(decoder.apply_relay_body(&record).unwrap_err());
        assert_eq!(error.failure_fact().class(), FailureClass::Resource);
        assert_eq!(decoder.relayed_record_count, 0);
        assert!(decoder.observed.is_empty());
        assert!(!decoder.seen[0]);

        drop(held);
        decoder.apply_relay_body(&record).unwrap();
        assert_eq!(window.retained_payload_bytes(), initial + required);
        decoder.observe_root_eof().unwrap();
        decoder.observe_execution_success().unwrap();
        let list = decoder.finish().unwrap();
        let alias = list[0].body().clone();
        drop(list);
        assert_eq!(window.retained_payload_bytes(), body_bytes);
        assert_eq!(alias.as_ref(), b"body");
        drop(alias);
        assert_eq!(window.retained_payload_bytes(), 0);
        root.owner.complete();
        root.business.release();
    }

    #[test]
    fn complete_records_beyond_previous_metadata_total_reuse_expected_blob_type() {
        const COUNT: i32 = 256;
        const NAME: usize = 64 * 1024;
        let (_control, root, binding, _) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let type_name: Arc<str> = Arc::from("x".repeat(NAME));
        let mut decoder = StatisticsRootResultDecoder::for_test_with_capacity(
            (1..=COUNT).map(|id| {
                StatisticsArtifactIdentity::try_new(vec![id], Arc::clone(&type_name)).unwrap()
            }),
            &binding,
        );

        let mut record = Vec::from(*b"STA1");
        for word in [(24 + 4 + NAME + 1) as u32, 1, NAME as u32, 1, 0] {
            record.extend_from_slice(&word.to_le_bytes());
        }
        record.extend_from_slice(&0_i32.to_le_bytes());
        record.extend_from_slice(type_name.as_bytes());
        record.push(7);
        for id in (1..=COUNT).rev() {
            record[24..28].copy_from_slice(&id.to_le_bytes());
            decoder.apply_relay_body(&record).unwrap();
        }
        assert_eq!(COUNT as usize * (record.len() - 1), (16 << 20) + 7_168);
        decoder.check_relay_end(COUNT as u64).unwrap();
        decoder.observe_root_eof().unwrap();
        decoder.observe_execution_success().unwrap();
        let drafts = decoder.finish().unwrap();
        assert_eq!(drafts.len(), COUNT as usize);
        for (index, draft) in drafts.iter().enumerate() {
            assert_eq!(draft.identity().input_fields(), &[index as i32 + 1]);
            assert_eq!(draft.identity().blob_type().as_ptr(), type_name.as_ptr());
            assert_eq!(draft.body().as_ref(), &[7]);
        }
        root.owner.complete();
        root.business.release();
    }
}
