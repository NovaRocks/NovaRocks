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

//! Rebuilding the prepared write set from the root result relation.
//!
//! This is the coordinator's half of the write data plane. The root backend
//! aggregates every writer's rows and emits them through the ordinary result
//! sink; the coordinator fetches them like any other result and turns them back
//! into a complete prepared write set here.
//!
//! Two things make this different from decoding a user query result:
//!
//! * the relation is engine machinery and is never shown to a SQL client, so it
//!   is decoded by column position against the frozen write relation rather
//!   than by the statement's output columns;
//! * a set is complete or it does not exist. A prefix that arrives without an
//!   observed EOF is not "most of a write" -- it is no write at all, and the
//!   only method that can produce a complete set takes the EOF as its
//!   precondition.
//!
//! This is also a trust boundary: the same budgets the writer and the root
//! backend already charged are charged again here, because a coordinator that
//! trusted a backend's arithmetic would have no way to notice a backend that
//! got it wrong.
//!
//! Design: ADR-0136 (docs/adr/ADR-0136-ordinary-aggregate-statistics-dataflow.md)

use crate::query_execution::internal_result_cpu::InternalResultRetention;
use novarocks_native_adapter::root_record_assembly::{
    RootRecordAssembly, RootRecordAssemblyError, RootRecordDomain,
};
use novarocks_result_types::{DeleteVerificationCounts, PerKind, SummaryKind};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
use arrow::array::{
    Array, BinaryArray, FixedSizeBinaryArray, Int8Array, Int32Array, Int64Array, ListArray,
    MapArray, StringArray, StructArray,
};
use novarocks_connector_api::connector::StatisticsArtifactIdentity;
#[cfg(test)]
use novarocks_connector_api::connector::write_stack::{
    ROOT_WRITE_RESULT_BLOB_TYPE_INDEX, ROOT_WRITE_RESULT_BODY_INDEX,
    ROOT_WRITE_RESULT_FRAGMENT_INDEX, ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX,
    ROOT_WRITE_RESULT_INSUFFICIENT_FINGERPRINT_INDEX, ROOT_WRITE_RESULT_INSUFFICIENT_KEYS_INDEX,
    ROOT_WRITE_RESULT_KIND_INDEX, ROOT_WRITE_RESULT_MATCHED_INDEX,
    ROOT_WRITE_RESULT_PROPERTIES_INDEX, ROOT_WRITE_RESULT_REQUESTED_INDEX,
    ROOT_WRITE_RESULT_ROW_COUNT_INDEX, ROOT_WRITE_RESULT_TARGET_INDEX, RootWriteResultSchema,
};
use novarocks_connector_api::connector::write_stack::{
    RootRowKind, RootWriteResultMembershipValidator, RootWriteResultRowShape,
    WriteRowCountAccumulator, WriteStatisticsArtifact, row_count_from_wire,
    target_ordinal_from_wire, validate_artifact_draft_nested_values,
};
use novarocks_connector_api::connector::{ConnectorPayloadRetentionGuard, StatisticsArtifactDraft};
use novarocks_connector_types::MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES;
use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
#[cfg(test)]
use novarocks_execution::exec::chunk::Chunk;
use novarocks_native_adapter::root_write_commit_codec::WriteCommitRecordView;

/// Source-preserving rejection from the original write decoder.
#[derive(Debug)]
pub(crate) struct RootWriteDecodeFailure {
    message: String,
    source: Option<novarocks_failure_types::SharedFailureCause>,
}
impl RootWriteDecodeFailure {
    pub(crate) fn source<E>(error: E) -> Self
    where
        E: std::error::Error + novarocks_failure_types::FailureProjection + Send + Sync + 'static,
    {
        let source = novarocks_failure_types::SharedFailureCause::new(error);
        Self {
            message: source.to_string(),
            source: Some(source),
        }
    }
    pub(crate) fn context(mut self, context: &'static str) -> Self {
        self.message = format!("{context}: {}", self.message);
        self
    }
    #[cfg(test)]
    fn contains(&self, text: &str) -> bool {
        self.message.contains(text)
    }
}
impl From<String> for RootWriteDecodeFailure {
    fn from(message: String) -> Self {
        Self {
            message,
            source: None,
        }
    }
}
impl From<&str> for RootWriteDecodeFailure {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}
impl From<novarocks_native_adapter::root_record_assembly::RootRecordFramingError>
    for RootWriteDecodeFailure
{
    fn from(error: novarocks_native_adapter::root_record_assembly::RootRecordFramingError) -> Self {
        match error {
            novarocks_native_adapter::root_record_assembly::RootRecordFramingError::Write(
                error,
            ) => Self::source(error),
            other => Self::source(other),
        }
    }
}
impl
    From<
        novarocks_native_adapter::root_record_assembly::RootRecordAssemblyError<
            RootWriteDecodeFailure,
        >,
    > for RootWriteDecodeFailure
{
    fn from(
        error: novarocks_native_adapter::root_record_assembly::RootRecordAssemblyError<Self>,
    ) -> Self {
        match error {
            novarocks_native_adapter::root_record_assembly::RootRecordAssemblyError::Framing(
                error,
            ) => Self::from(error),
            novarocks_native_adapter::root_record_assembly::RootRecordAssemblyError::Sink(
                error,
            ) => error,
        }
    }
}
impl std::fmt::Display for RootWriteDecodeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.message.fmt(f)
    }
}
impl std::error::Error for RootWriteDecodeFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|source| source as &(dyn std::error::Error + 'static))
    }
}
impl RootWriteDecodeFailure {
    pub(crate) fn into_parts(
        self,
    ) -> (String, Option<novarocks_failure_types::SharedFailureCause>) {
        (self.message, self.source)
    }
    #[cfg(test)]
    pub(crate) fn into_connector_error(self) -> novarocks_connector_types::ConnectorError {
        let (message, source) = self.into_parts();
        match source {
            Some(source) => novarocks_connector_types::ConnectorError::from_domain(
                novarocks_connector_types::ConnectorErrorKind::CorruptData,
                source,
            ),
            None => novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::CorruptData,
                message,
            ),
        }
    }
}

/// Root facts after EOF. The production decoder has already handed every
/// fragment to the Provider. Test fixtures can also supply canonical fragments.
#[derive(Debug)]
pub(crate) struct DecodedPreparedWriteSet {
    pub(super) row_count: u64,
    pub(super) delete_verification: Option<DeleteVerificationCounts>,
    pub(super) fragment_count: usize,
    #[cfg(test)]
    pub(super) fragments: Vec<(WriteTargetOrdinal, Vec<u8>)>,
    pub(super) statistics: Vec<WriteStatisticsArtifact>,
    #[cfg(test)]
    local_decode: bool,
    pub(super) retention: Option<InternalResultRetention>,
    pub(super) production_execution: Option<(
        novarocks_execution_types::QueryExecutionId,
        novarocks_query::api::PlanSeal,
    )>,
}

impl DecodedPreparedWriteSet {
    /// Build a set directly, for tests that need a complete set without
    /// driving a whole root relation through the decoder. Production code has
    /// no such constructor: the only way to obtain one is to observe EOF.
    #[cfg(test)]
    pub(crate) const fn for_test(
        row_count: u64,
        fragments: Vec<(WriteTargetOrdinal, Vec<u8>)>,
    ) -> Self {
        Self {
            row_count,
            delete_verification: None,
            fragment_count: fragments.len(),
            fragments,
            statistics: Vec::new(),
            retention: None,
            local_decode: true,
            production_execution: None,
        }
    }

    #[cfg(test)]
    pub(crate) const fn for_test_with_statistics(
        row_count: u64,
        fragments: Vec<(WriteTargetOrdinal, Vec<u8>)>,
        statistics: Vec<WriteStatisticsArtifact>,
    ) -> Self {
        Self {
            row_count,
            delete_verification: None,
            fragment_count: fragments.len(),
            fragments,
            statistics,
            retention: None,
            local_decode: true,
            production_execution: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_test_delete_verification(mut self, value: DeleteVerificationCounts) -> Self {
        self.delete_verification = Some(value);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_test_capacity(
        mut self,
        binding: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    ) -> Self {
        let retention = InternalResultRetention::try_new(binding).unwrap();
        let bytes = self.fragments.iter().map(|(_, bytes)| bytes.len()).sum();
        retention.reserve_bytes(bytes).unwrap();
        self.retention = Some(retention);
        self
    }

    #[cfg(test)]
    pub(crate) const fn row_count(&self) -> u64 {
        self.row_count
    }

    #[cfg(test)]
    pub(crate) fn fragments(&self) -> &[(WriteTargetOrdinal, Vec<u8>)] {
        &self.fragments
    }

    #[cfg(test)]
    pub(crate) fn fragment_decode_author(
        &self,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
        RootWriteDecodeFailure,
    > {
        fragment_decode_author(self.retention.as_ref(), self.local_decode)
    }
}

fn fragment_decode_author(
    retention: Option<&InternalResultRetention>,
    _explicit_local: bool,
) -> Result<
    novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
    RootWriteDecodeFailure,
> {
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    if let Some(retention) = retention {
        return retention
            .try_spi_guard()
            .map_err(RootWriteDecodeFailure::source);
    }
    #[cfg(test)]
    if _explicit_local {
        use novarocks_connector_api::connector::{
            ConnectorPayloadByteBudget, ConnectorPayloadRetentionGuard,
        };

        struct LocalAuthor;
        impl ConnectorPayloadByteBudget for LocalAuthor {
            fn reserve_bytes(
                &self,
                _bytes: usize,
            ) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
                Ok(ConnectorPayloadRetentionGuard::new(()))
            }
        }
        return Ok(ConnectorPayloadRetentionGuard::from_byte_budget(
            std::sync::Arc::new(LocalAuthor),
        ));
    }
    Err(RootWriteDecodeFailure::source(ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "prepared write decoding requires its original byte-budget author",
    )))
}

/// FE-only expectations frozen from this query's TableFinish and the exact
/// write session generation. It is never reconstructed from RPC wire data.
#[derive(Clone, Debug)]
pub(crate) struct RootWriteDecodeContract {
    expected_targets: BTreeSet<WriteTargetOrdinal>,
    expected_artifacts: Vec<(WriteTargetOrdinal, StatisticsArtifactIdentity)>,
    declared_summary_kinds: PerKind<()>,
    #[cfg(test)]
    schema: RootWriteResultSchema,
}

impl RootWriteDecodeContract {
    pub(crate) fn try_new(
        query_targets: &[WriteTargetOrdinal],
        session_targets: &[novarocks_connector_api::connector::write_stack::ConnectorWriteTargetPlan],
        declared_summary_kinds: PerKind<()>,
    ) -> Result<Self, String> {
        novarocks_connector_api::connector::write_stack::validate_query_target_ordinals(
            query_targets,
        )
        .map_err(|error| format!("write Root query target set: {error}"))?;
        let expected_targets = query_targets.iter().copied().collect::<BTreeSet<_>>();
        if expected_targets.len() != query_targets.len() {
            return Err("write Root query target set contains a duplicate ordinal".into());
        }
        let by_ordinal = session_targets
            .iter()
            .map(|target| (target.ordinal(), target))
            .collect::<BTreeMap<_, _>>();
        let mut expected_artifacts = BTreeSet::new();
        for target in &expected_targets {
            let plan = by_ordinal.get(target).ok_or_else(|| {
                format!(
                    "write Root query target {} is outside the sealed write session",
                    target.get()
                )
            })?;
            for requirement in plan.statistics().requirements() {
                if !expected_artifacts.insert((*target, requirement.artifact().clone())) {
                    return Err(format!(
                        "write Root contract repeats an artifact for target {}",
                        target.get()
                    ));
                }
            }
        }
        Ok(Self {
            expected_targets,
            expected_artifacts: expected_artifacts.into_iter().collect(),
            declared_summary_kinds,
            #[cfg(test)]
            schema: RootWriteResultSchema::new(),
        })
    }

    #[cfg(test)]
    fn for_test(
        targets: impl IntoIterator<Item = WriteTargetOrdinal>,
        artifacts: impl IntoIterator<Item = (WriteTargetOrdinal, StatisticsArtifactIdentity)>,
    ) -> Self {
        Self {
            expected_targets: targets.into_iter().collect(),
            expected_artifacts: artifacts
                .into_iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            declared_summary_kinds: PerKind::empty(),
            schema: RootWriteResultSchema::new(),
        }
    }
}

/// Accumulates the root result relation across fetched batches.
/// One Root write result row, from either the Arrow relation or a relayed
/// record. Absent values are the row's nulls.
struct RootWriteRow<'a> {
    kind: RootRowKind,
    target: Option<i32>,
    count: Option<i64>,
    fragment: Option<&'a [u8]>,
    field_values: Option<Vec<Option<i32>>>,
    blob_type: Option<&'a str>,
    body: Option<&'a [u8]>,
    pairs: Option<Vec<(Option<&'a str>, Option<&'a str>)>>,
    verification: [Option<i64>; 3],
    fingerprint: Option<[u8; 16]>,
}

pub(crate) struct RootWriteResultDecoder {
    relay_assembly: RootRecordAssembly,
    relayed_record_count: u64,
    #[cfg(novarocks_dev_controls)]
    relayed_record_bytes: u64,
    #[cfg(novarocks_dev_controls)]
    relay_record_extent: (u64, usize),
    contract: RootWriteDecodeContract,
    rows: WriteRowCountAccumulator,
    delete_verification: Option<DeleteVerificationCounts>,
    fragment_count: usize,
    #[cfg(test)]
    fragments: Vec<(WriteTargetOrdinal, Vec<u8>)>,
    statistics: Vec<WriteStatisticsArtifact>,
    statistics_seen: Vec<bool>,
    _statistics_seen_receipt: Option<ConnectorPayloadRetentionGuard>,
    membership: RootWriteResultMembershipValidator,
    property_bytes: usize,
    root_eof: bool,
    retention: Option<InternalResultRetention>,
    #[cfg(test)]
    local_assembly: bool,
    production_execution: Option<(
        novarocks_execution_types::QueryExecutionId,
        novarocks_query::api::PlanSeal,
    )>,
}

impl RootWriteResultDecoder {
    pub(crate) fn new(contract: RootWriteDecodeContract) -> Self {
        let artifacts = contract.expected_artifacts.len();
        Self {
            relayed_record_count: 0,
            #[cfg(novarocks_dev_controls)]
            relayed_record_bytes: 0,
            #[cfg(novarocks_dev_controls)]
            relay_record_extent: (0, 0),
            relay_assembly: RootRecordAssembly::new(RootRecordDomain::WriteCommit),
            contract,
            rows: WriteRowCountAccumulator::new(),
            delete_verification: None,
            fragment_count: 0,
            #[cfg(test)]
            fragments: Vec::new(),
            statistics: Vec::with_capacity(artifacts),
            statistics_seen: vec![false; artifacts],
            _statistics_seen_receipt: None,
            membership: RootWriteResultMembershipValidator::default(),
            property_bytes: 0,
            root_eof: false,
            retention: None,
            #[cfg(test)]
            local_assembly: false,
            production_execution: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test_local(contract: RootWriteDecodeContract) -> Self {
        let mut decoder = Self::new(contract);
        decoder.local_assembly = true;
        decoder
    }

    pub(crate) fn new_with_capacity(
        contract: RootWriteDecodeContract,
        binding: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    ) -> Result<Self, RootWriteDecodeFailure> {
        let retention = InternalResultRetention::try_new(binding)?;
        let count = contract.expected_artifacts.len();
        let seen = if count == 0 {
            None
        } else {
            let bytes = std::alloc::Layout::array::<WriteStatisticsArtifact>(count)
                .map_err(|_| RootWriteDecodeFailure::source(write_artifact_size_overflow()))?
                .size();
            retention
                .reserve_bytes(bytes)
                .map_err(RootWriteDecodeFailure::source)?;
            Some(
                retention
                    .spi_guard()
                    .reserve_owned_bytes(count)
                    .map_err(RootWriteDecodeFailure::source)?,
            )
        };
        let mut decoder = Self::new(contract);
        decoder._statistics_seen_receipt = seen;
        decoder.retention = Some(retention);
        Ok(decoder)
    }

    /// Original attempt identity only; it grants no capacity or completeness.
    pub(crate) fn bind_production_execution(
        &mut self,
        execution: novarocks_execution_types::QueryExecutionId,
        plan: novarocks_query::api::PlanSeal,
    ) {
        self.production_execution = Some((execution, plan));
    }

    #[cfg(test)]
    pub(crate) fn apply_chunk(&mut self, chunk: &Chunk) -> Result<(), RootWriteDecodeFailure> {
        if self.root_eof {
            return Err("write Root emitted a trailing batch after EOF".into());
        }
        let schema = chunk.schema();
        if schema.as_ref() != self.contract.schema.arrow_schema().as_ref() {
            return Err(format!(
                "write Root schema mismatch: expected {:?}, received {:?}",
                self.contract.schema.arrow_schema(),
                schema
            )
            .into());
        }
        let columns = chunk.columns();
        let kinds = downcast::<Int8Array>(&columns[ROOT_WRITE_RESULT_KIND_INDEX], "kind")?;
        let targets = downcast::<Int32Array>(&columns[ROOT_WRITE_RESULT_TARGET_INDEX], "target")?;
        let counts =
            downcast::<Int64Array>(&columns[ROOT_WRITE_RESULT_ROW_COUNT_INDEX], "row count")?;
        let fragments = downcast::<BinaryArray>(
            &columns[ROOT_WRITE_RESULT_FRAGMENT_INDEX],
            "commit fragment",
        )?;
        let input_fields = downcast::<ListArray>(
            &columns[ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX],
            "input fields",
        )?;
        let blob_types =
            downcast::<StringArray>(&columns[ROOT_WRITE_RESULT_BLOB_TYPE_INDEX], "blob type")?;
        let bodies = downcast::<BinaryArray>(&columns[ROOT_WRITE_RESULT_BODY_INDEX], "body")?;
        let properties =
            downcast::<MapArray>(&columns[ROOT_WRITE_RESULT_PROPERTIES_INDEX], "properties")?;
        let requested =
            downcast::<Int64Array>(&columns[ROOT_WRITE_RESULT_REQUESTED_INDEX], "requested")?;
        let matched = downcast::<Int64Array>(&columns[ROOT_WRITE_RESULT_MATCHED_INDEX], "matched")?;
        let insufficient = downcast::<Int64Array>(
            &columns[ROOT_WRITE_RESULT_INSUFFICIENT_KEYS_INDEX],
            "insufficient keys",
        )?;
        let fingerprint = downcast::<FixedSizeBinaryArray>(
            &columns[ROOT_WRITE_RESULT_INSUFFICIENT_FINGERPRINT_INDEX],
            "insufficient fingerprint",
        )?;

        for row in 0..chunk.len() {
            if kinds.is_null(row) {
                return Err("root write result row has no kind".to_string().into());
            }
            let kind = RootRowKind::from_wire(kinds.value(row)).map_err(|error| {
                RootWriteDecodeFailure::source(error).context("root write result row kind")
            })?;
            let field_values = if input_fields.is_null(row) {
                None
            } else {
                let fields = input_fields.value(row);
                let fields = fields
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| "write Root input_fields item is not Int32".to_string())?;
                Some(
                    (0..fields.len())
                        .map(|index| (!fields.is_null(index)).then(|| fields.value(index)))
                        .collect::<Vec<_>>(),
                )
            };
            let entries = if properties.is_null(row) {
                None
            } else {
                Some(properties.value(row))
            };
            let pairs = match &entries {
                None => None,
                Some(entries) => {
                    let entries =
                        entries
                            .as_any()
                            .downcast_ref::<StructArray>()
                            .ok_or_else(|| {
                                "write Root properties entries are not Struct".to_string()
                            })?;
                    let keys = entries
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| "write Root property keys are not Utf8".to_string())?;
                    let values = entries
                        .column(1)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| "write Root property values are not Utf8".to_string())?;
                    Some(
                        (0..entries.len())
                            .map(|index| {
                                (
                                    (!keys.is_null(index)).then(|| keys.value(index)),
                                    (!values.is_null(index)).then(|| values.value(index)),
                                )
                            })
                            .collect::<Vec<_>>(),
                    )
                }
            };
            if let Some((target, fragment)) = self.apply_row(RootWriteRow {
                kind,
                target: (!targets.is_null(row)).then(|| targets.value(row)),
                count: (!counts.is_null(row)).then(|| counts.value(row)),
                fragment: (!fragments.is_null(row)).then(|| fragments.value(row)),
                field_values,
                blob_type: (!blob_types.is_null(row)).then(|| blob_types.value(row)),
                body: (!bodies.is_null(row)).then(|| bodies.value(row)),
                pairs,
                verification: [requested, matched, insufficient]
                    .map(|values| (!values.is_null(row)).then(|| values.value(row))),
                fingerprint: (!fingerprint.is_null(row)).then(|| {
                    fingerprint
                        .value(row)
                        .try_into()
                        .expect("validated fingerprint width")
                }),
            })? {
                self.record_fragment_arrival()?;
                self.retain_test_fragment(target, fragment)?;
            }
        }
        Ok(())
    }

    /// Validate complete local domain consumption before the coordinator
    /// records End. This count is relation rows, not affected write rows.
    pub(crate) fn check_relay_end(&self, output_rows: u64) -> Result<(), RootWriteDecodeFailure> {
        self.relay_assembly.finish()?;
        if output_rows != self.relayed_record_count {
            return Err("internal root End differs from decoded record count".into());
        }
        Ok(())
    }

    /// Reserve partial record backing against the original result byte budget.
    /// A complete borrowed record needs no assembly copy.
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn relay_record_extent(&self) -> (u64, usize) {
        self.relay_record_extent
    }

    pub(crate) fn apply_relay_body_with(
        &mut self,
        body: &[u8],
        mut arrive: impl FnMut(
            &mut Self,
            WriteTargetOrdinal,
            &[u8],
        ) -> Result<(), RootWriteDecodeFailure>,
    ) -> Result<(), RootWriteDecodeFailure> {
        if self.root_eof {
            return Err("write Root emitted a trailing body after EOF".into());
        }
        #[cfg(test)]
        let explicit_local = self.local_assembly;
        #[cfg(not(test))]
        let explicit_local = false;
        let author = self
            .retention
            .as_ref()
            .map(InternalResultRetention::try_spi_guard)
            .transpose()
            .map_err(RootWriteDecodeFailure::source)?;
        let mut assembly = std::mem::replace(
            &mut self.relay_assembly,
            RootRecordAssembly::new(RootRecordDomain::WriteCommit),
        );
        let consume = |record: &[u8]| {
            #[cfg(novarocks_dev_controls)]
            {
                self.relay_record_extent = (self.relayed_record_bytes, record.len());
                self.relayed_record_bytes = self
                    .relayed_record_bytes
                    .checked_add(record.len() as u64)
                    .ok_or("internal root byte observation overflows")?;
            }
            if let Some((target, bytes)) = self.parse_record(record)? {
                arrive(self, target, bytes)?;
                self.record_fragment_arrival()?;
            }
            self.relayed_record_count = self
                .relayed_record_count
                .checked_add(1)
                .ok_or("internal root record count overflow")?;
            Ok::<(), RootWriteDecodeFailure>(())
        };
        let result = match author {
            Some(author) => assembly.push_budgeted(
                body,
                |bytes| {
                    author
                        .reserve_owned_bytes(bytes)
                        .map_err(RootWriteDecodeFailure::source)
                },
                consume,
            ),
            None if explicit_local => assembly.push(body, consume),
            None => {
                let error = novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                    "write Root assembly requires its original byte-budget author",
                );
                Err(RootRecordAssemblyError::Sink(
                    RootWriteDecodeFailure::source(error),
                ))
            }
        };
        self.relay_assembly = assembly;
        result.map_err(Into::into)
    }

    pub(super) fn relay_production_execution(
        &self,
    ) -> Option<(
        novarocks_execution_types::QueryExecutionId,
        novarocks_query::api::PlanSeal,
    )> {
        self.production_execution
    }

    pub(super) fn fragment_decode_author(
        &self,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
        RootWriteDecodeFailure,
    > {
        #[cfg(test)]
        let explicit_local = self.local_assembly;
        #[cfg(not(test))]
        let explicit_local = false;
        fragment_decode_author(self.retention.as_ref(), explicit_local)
    }

    #[cfg(test)]
    pub(crate) fn apply_relay_body(&mut self, body: &[u8]) -> Result<(), RootWriteDecodeFailure> {
        self.apply_relay_body_with(body, Self::retain_test_fragment)
    }

    #[cfg(test)]
    pub(crate) fn apply_record(&mut self, record: &[u8]) -> Result<(), RootWriteDecodeFailure> {
        if let Some((target, fragment)) = self.parse_record(record)? {
            self.record_fragment_arrival()?;
            self.retain_test_fragment(target, fragment)?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn retain_test_fragment(
        &mut self,
        target: WriteTargetOrdinal,
        fragment: &[u8],
    ) -> Result<(), RootWriteDecodeFailure> {
        if let Some(retention) = &self.retention {
            retention.reserve_bytes(fragment.len()).map_err(|error| {
                RootWriteDecodeFailure::source(error).context("prepared write retained bytes")
            })?;
        }
        self.fragments.push((target, fragment.to_vec()));
        Ok(())
    }

    fn record_fragment_arrival(&mut self) -> Result<(), RootWriteDecodeFailure> {
        self.fragment_count = self.fragment_count.checked_add(1).ok_or_else(|| {
            RootWriteDecodeFailure::source(
                novarocks_workload_control::WorkError::ArithmeticOverflow,
            )
        })?;
        Ok(())
    }

    /// Parse a complete record. A fragment borrows its canonical bytes from the
    /// relay reply or partial-record assembly until its synchronous handoff.
    fn parse_record<'a>(
        &mut self,
        record: &'a [u8],
    ) -> Result<Option<(WriteTargetOrdinal, &'a [u8])>, RootWriteDecodeFailure> {
        if self.root_eof {
            return Err("write Root emitted a trailing record after EOF".into());
        }
        let view = WriteCommitRecordView::parse(record)
            .map_err(|error| RootWriteDecodeFailure::source(error).context("write Root record"))?;
        let header = view.header();
        let kind = header.kind();
        let artifact = kind == RootRowKind::ArtifactDraft;
        let _row_scratch = if artifact {
            self.retention
                .as_ref()
                .map(|retention| {
                    let fields = std::alloc::Layout::array::<Option<i32>>(header.field_count())
                        .map_err(|_| {
                            RootWriteDecodeFailure::source(write_artifact_size_overflow())
                        })?;
                    let properties = std::alloc::Layout::array::<(Option<&str>, Option<&str>)>(
                        header.property_count(),
                    )
                    .map_err(|_| RootWriteDecodeFailure::source(write_artifact_size_overflow()))?;
                    let bytes = fields
                        .size()
                        .checked_add(properties.size())
                        .ok_or_else(|| {
                            RootWriteDecodeFailure::source(write_artifact_size_overflow())
                        })?;
                    retention
                        .spi_guard()
                        .reserve_owned_bytes(bytes)
                        .map_err(RootWriteDecodeFailure::source)
                })
                .transpose()?
        } else {
            None
        };
        let verification = view.delete_verification().map(|value| value.into_wire());
        self.apply_row(RootWriteRow {
            kind,
            target: matches!(
                kind,
                RootRowKind::PreparedFragment | RootRowKind::ArtifactDraft
            )
            .then(|| header.target()),
            count: (kind == RootRowKind::RowCount)
                .then(|| i64::try_from(header.row_count()))
                .transpose()
                .map_err(|_| "write Root record row count exceeds i64".to_string())?,
            fragment: (kind == RootRowKind::PreparedFragment).then(|| view.fragment()),
            field_values: artifact.then(|| view.field_ids().map(Some).collect()),
            blob_type: artifact.then(|| view.blob_type()),
            body: artifact.then(|| view.body()),
            pairs: artifact.then(|| {
                view.properties()
                    .map(|(key, value)| (Some(key), Some(value)))
                    .collect()
            }),
            verification: verification.map_or([None; 3], |(counts, _)| counts.map(Some)),
            fingerprint: verification.map(|(_, fingerprint)| fingerprint),
        })
    }

    fn apply_row<'a>(
        &mut self,
        row: RootWriteRow<'a>,
    ) -> Result<Option<(WriteTargetOrdinal, &'a [u8])>, RootWriteDecodeFailure> {
        let RootWriteRow {
            kind,
            target,
            count,
            fragment,
            field_values,
            blob_type,
            body,
            pairs,
            verification,
            fingerprint,
        } = row;
        self.membership
            .observe(
                kind,
                RootWriteResultRowShape {
                    target,
                    row_count: count,
                    fragment_len: fragment.map(<[u8]>::len),
                    input_fields_len: field_values.as_ref().map(Vec::len),
                    blob_type_len: blob_type.map(str::len),
                    body_len: body.map(<[u8]>::len),
                    properties_len: pairs.as_ref().map(Vec::len),
                    requested: verification[0],
                    matched: verification[1],
                    insufficient_keys: verification[2],
                    insufficient_fingerprint_len: fingerprint.as_ref().map(|bytes| bytes.len()),
                },
            )
            .map_err(|error| {
                RootWriteDecodeFailure::source(error).context("write Root row shape")
            })?;

        match kind {
            RootRowKind::DeleteVerification => {
                if self
                    .contract
                    .declared_summary_kinds
                    .get(SummaryKind::DeleteVerification)
                    .is_none()
                {
                    return Err(
                        "write Root contains undeclared summary kind DeleteVerification".into(),
                    );
                }
                self.delete_verification = Some(
                    DeleteVerificationCounts::try_from_wire(
                        verification[0].expect("validated verification count"),
                        verification[1].expect("validated verification count"),
                        verification[2].expect("validated verification count"),
                        fingerprint.expect("validated fingerprint"),
                    )
                    .map_err(|error| {
                        RootWriteDecodeFailure::source(
                            novarocks_connector_types::ConnectorError::new(
                                novarocks_connector_types::ConnectorErrorKind::CorruptData,
                                error.to_string(),
                            ),
                        )
                    })?,
                );
            }
            RootRowKind::RowCount => {
                let count = count.expect("validated above");
                let count = row_count_from_wire(count).map_err(|error| {
                    RootWriteDecodeFailure::source(error).context("write Root row count")
                })?;
                self.rows.add(count).map_err(|error| {
                    RootWriteDecodeFailure::source(error).context("write Root row count")
                })?;
            }
            RootRowKind::PreparedFragment => {
                let target = target_ordinal_from_wire(target.expect("validated above")).map_err(
                    |error| {
                        RootWriteDecodeFailure::source(error).context("write Root target ordinal")
                    },
                )?;
                if !self.contract.expected_targets.contains(&target) {
                    return Err(format!(
                        "write Root names target {} outside this query's frozen set",
                        target.get()
                    )
                    .into());
                }
                return Ok(Some((target, fragment.expect("validated above"))));
            }
            RootRowKind::ArtifactDraft => {
                let target = target_ordinal_from_wire(target.expect("validated above")).map_err(
                    |error| {
                        RootWriteDecodeFailure::source(error).context("write Root artifact target")
                    },
                )?;
                if !self.contract.expected_targets.contains(&target) {
                    return Err(format!(
                        "write Root artifact names target {} outside this query's frozen set",
                        target.get()
                    )
                    .into());
                }
                let field_values = field_values.expect("validated above");
                let pairs = pairs.expect("validated above");
                let validation_receipt = self
                    .retention
                    .as_ref()
                    .map(|retention| {
                        use novarocks_scalar_types::owned_resources::hashmap::fresh_table_layout;
                        let fields =
                            fresh_table_layout::<i32, ()>(field_values.len()).map_err(|_| {
                                RootWriteDecodeFailure::source(write_artifact_size_overflow())
                            })?;
                        let keys = fresh_table_layout::<&str, ()>(pairs.len()).map_err(|_| {
                            RootWriteDecodeFailure::source(write_artifact_size_overflow())
                        })?;
                        let bytes = fields
                            .request_bytes_upper_bound
                            .checked_add(keys.request_bytes_upper_bound)
                            .ok_or_else(|| {
                                RootWriteDecodeFailure::source(write_artifact_size_overflow())
                            })?;
                        retention
                            .spi_guard()
                            .reserve_owned_bytes(bytes)
                            .map_err(RootWriteDecodeFailure::source)
                    })
                    .transpose()?;
                validate_artifact_draft_nested_values(&field_values, &pairs).map_err(|error| {
                    RootWriteDecodeFailure::source(error).context("write Root artifact values")
                })?;
                drop(validation_receipt);
                let field_ids = field_values
                    .iter()
                    .map(|field| field.expect("validated non-null field"));
                let blob_type = blob_type.expect("validated above");
                StatisticsArtifactIdentity::validate_borrowed(field_ids.clone(), blob_type)
                    .map_err(|error| {
                        RootWriteDecodeFailure::source(error)
                            .context("write Root artifact identity")
                    })?;
                let index = self
                    .contract
                    .expected_artifacts
                    .binary_search_by(|(expected_target, expected)| {
                        expected_target
                            .cmp(&target)
                            .then_with(|| {
                                expected
                                    .input_fields()
                                    .iter()
                                    .copied()
                                    .cmp(field_ids.clone())
                            })
                            .then_with(|| expected.blob_type().cmp(blob_type))
                    })
                    .map_err(|_| {
                        format!(
                            "write Root emitted an unexpected artifact for target {}",
                            target.get()
                        )
                    })?;
                let expected = &self.contract.expected_artifacts[index].1;
                if self.statistics_seen[index] {
                    return Err(format!(
                        "write Root emitted a duplicate artifact for target {}: {expected:?}",
                        target.get()
                    )
                    .into());
                }
                let body = body.expect("validated above");
                let row_property_bytes = pairs
                    .iter()
                    .try_fold(0usize, |total, (key, value)| {
                        total
                            .checked_add(key.expect("validated property key").len())?
                            .checked_add(value.expect("validated property value").len())
                    })
                    .ok_or_else(
                        || RootWriteDecodeFailure::source(write_artifact_size_overflow()),
                    )?;
                let next_property_bytes = charge_total(
                    self.property_bytes,
                    row_property_bytes,
                    MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES,
                    "write Root artifact properties",
                )?;
                let count = pairs.len();
                let copy_body = || bytes::Bytes::copy_from_slice(body);
                let copy_properties = || {
                    let mut properties = BTreeMap::new();
                    for (key, value) in pairs {
                        properties.insert(
                            key.expect("validated property key").to_owned(),
                            value.expect("validated property value").to_owned(),
                        );
                    }
                    properties
                };
                let draft = match &self.retention {
                    Some(retention) => {
                        let author = retention.spi_guard();
                        let identity = author
                            .allocate_owned(std::mem::size_of_val(expected.input_fields()), || {
                                expected.clone()
                            })
                            .map_err(RootWriteDecodeFailure::source)?;
                        let body_bytes = StatisticsArtifactDraft::copied_body_bytes(body.len())
                            .ok_or_else(|| {
                                RootWriteDecodeFailure::source(write_artifact_size_overflow())
                            })?;
                        let body = author
                            .allocate_owned(body_bytes, copy_body)
                            .map_err(RootWriteDecodeFailure::source)?;
                        let properties = if count == 0 {
                            None
                        } else {
                            let bytes =
                                novarocks_scalar_types::owned_resources::btree::node_layout::<
                                    String,
                                    String,
                                >()
                                .ok()
                                .and_then(|layout| layout.size().checked_mul(1 + (count - 1) / 5))
                                .and_then(|bytes| bytes.checked_add(row_property_bytes))
                                .ok_or_else(|| {
                                    RootWriteDecodeFailure::source(write_artifact_size_overflow())
                                })?;
                            Some(
                                author
                                    .allocate_owned(bytes, copy_properties)
                                    .map_err(RootWriteDecodeFailure::source)?,
                            )
                        };
                        StatisticsArtifactDraft::from_retained_parts(identity, body, properties)
                            .map_err(RootWriteDecodeFailure::source)?
                    }
                    None => StatisticsArtifactDraft::from_identity(
                        expected.clone(),
                        copy_body(),
                        copy_properties(),
                    )
                    .map_err(RootWriteDecodeFailure::source)?,
                };
                self.statistics
                    .push(WriteStatisticsArtifact::new(target, draft));
                self.statistics_seen[index] = true;
                self.property_bytes = next_property_bytes;
            }
        }
        Ok(None)
    }

    pub(crate) fn observe_root_eof(&mut self) -> Result<(), RootWriteDecodeFailure> {
        self.relay_assembly.finish()?;
        if std::mem::replace(&mut self.root_eof, true) {
            return Err("write Root emitted duplicate EOF".into());
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<DecodedPreparedWriteSet, RootWriteDecodeFailure> {
        if !self.root_eof {
            return Err("write Root EOF was not observed".into());
        }
        self.membership.finish().map_err(|error| {
            RootWriteDecodeFailure::source(error).context("write Root membership")
        })?;
        if self
            .contract
            .declared_summary_kinds
            .get(SummaryKind::DeleteVerification)
            .is_some()
            && self.delete_verification.is_none()
        {
            return Err("write Root is missing declared summary kind DeleteVerification".into());
        }
        if self.statistics.len() != self.contract.expected_artifacts.len() {
            let missing = self
                .contract
                .expected_artifacts
                .iter()
                .zip(&self.statistics_seen)
                .find(|(_, seen)| !**seen);
            return Err(format!(
                "write Root artifact membership is incomplete; missing {missing:?}"
            )
            .into());
        }
        self.statistics.sort_unstable_by(|left, right| {
            left.target()
                .cmp(&right.target())
                .then_with(|| left.draft().identity().cmp(right.draft().identity()))
        });
        Ok(DecodedPreparedWriteSet {
            row_count: self.rows.get(),
            delete_verification: self.delete_verification,
            fragment_count: self.fragment_count,
            #[cfg(test)]
            fragments: self.fragments,
            statistics: self.statistics,
            retention: self.retention,
            #[cfg(test)]
            local_decode: self.local_assembly,
            production_execution: self.production_execution,
        })
    }
}

fn write_artifact_size_overflow() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "write statistics result backing size overflows",
    )
}

fn charge_total(
    current: usize,
    additional: usize,
    limit: usize,
    label: &str,
) -> Result<usize, RootWriteDecodeFailure> {
    let total = current.checked_add(additional).ok_or_else(|| {
        RootWriteDecodeFailure::source(novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
            format!("{label} budget overflow"),
        ))
    })?;
    if total > limit {
        return Err(RootWriteDecodeFailure::source(
            novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                format!("{label} budget exceeded"),
            ),
        ));
    }
    Ok(total)
}

#[cfg(test)]
fn downcast<'a, T: 'static>(
    column: &'a arrow::array::ArrayRef,
    label: &str,
) -> Result<&'a T, String> {
    column
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| format!("root write result {label} column has the wrong Arrow type"))
}

#[cfg(test)]
pub(crate) mod tests;
