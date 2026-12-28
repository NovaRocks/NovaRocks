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
//! Resolve each (target, ordinal) against the manifest frozen for the
//! computation. Only complete streams with EOF can produce a prepared set.
//!
//! Design: ADR-0372 (docs/adr/ADR-0372-deliver-statistics-in-manifest-order.md)

use novarocks_query::internal_result_cpu::InternalResultRetention;
use novarocks_result_types::{DeleteVerificationCounts, PerKind, SummaryKind};
use novarocks_rpc_codec::root_record_assembly::{
    RootRecordAssembly, RootRecordAssemblyError, RootRecordFramingError,
};
use std::collections::BTreeMap;

#[cfg(any(test, feature = "test-support"))]
use arrow::array::{Array, BinaryArray, FixedSizeBinaryArray, Int8Array, Int32Array, Int64Array};
use novarocks_connector_api::connector::StatisticsArtifactIdentity;
#[cfg(any(test, feature = "test-support"))]
use novarocks_connector_api::connector::write_stack::{
    ROOT_WRITE_RESULT_FRAGMENT_INDEX, ROOT_WRITE_RESULT_INSUFFICIENT_FINGERPRINT_INDEX,
    ROOT_WRITE_RESULT_INSUFFICIENT_KEYS_INDEX, ROOT_WRITE_RESULT_KIND_INDEX,
    ROOT_WRITE_RESULT_MATCHED_INDEX, ROOT_WRITE_RESULT_PREFIX_COLUMNS,
    ROOT_WRITE_RESULT_REQUESTED_INDEX, ROOT_WRITE_RESULT_ROW_COUNT_INDEX,
    ROOT_WRITE_RESULT_TARGET_INDEX, RootWriteResultSchema,
};
use novarocks_connector_api::connector::write_stack::{
    RootRowKind, RootWriteResultMembershipValidator, RootWriteResultRowShape,
    WriteRowCountAccumulator, WriteStatisticsArtifact, row_count_from_wire,
    target_ordinal_from_wire,
};
use novarocks_connector_api::connector::{ConnectorPayloadRetentionGuard, StatisticsArtifactDraft};
use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
#[cfg(test)]
use novarocks_execution::exec::chunk::Chunk;
use novarocks_rpc_codec::root_write_commit_codec::WriteCommitRecordView;

/// Source-preserving rejection from the original write decoder.
#[derive(Debug)]
pub struct RootWriteDecodeFailure {
    message: String,
    source: Option<novarocks_failure_types::SharedFailureCause>,
}
impl RootWriteDecodeFailure {
    pub fn source<E>(error: E) -> Self
    where
        E: std::error::Error + novarocks_failure_types::FailureProjection + Send + Sync + 'static,
    {
        let source = novarocks_failure_types::SharedFailureCause::new(error);
        Self {
            message: source.to_string(),
            source: Some(source),
        }
    }
    pub fn context(mut self, context: &'static str) -> Self {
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
impl From<RootRecordFramingError> for RootWriteDecodeFailure {
    fn from(error: RootRecordFramingError) -> Self {
        match error {
            RootRecordFramingError::Write(error) => Self::source(error),
            other => Self::source(other),
        }
    }
}
impl From<RootRecordAssemblyError<Self>> for RootWriteDecodeFailure {
    fn from(error: RootRecordAssemblyError<Self>) -> Self {
        match error {
            RootRecordAssemblyError::Framing(error) => Self::from(error),
            RootRecordAssemblyError::Sink(error) => error,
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
    pub fn into_parts(self) -> (String, Option<novarocks_failure_types::SharedFailureCause>) {
        (self.message, self.source)
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn into_connector_error(self) -> novarocks_connector_types::ConnectorError {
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
/// fragment to the Connector. Test fixtures can also supply canonical fragments.
#[derive(Debug)]
pub struct DecodedPreparedWriteSet {
    pub(super) row_count: u64,
    pub(super) delete_verification: Option<DeleteVerificationCounts>,
    pub(super) fragment_count: usize,
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fragments: Vec<(WriteTargetOrdinal, Vec<u8>)>,
    pub(super) statistics: Vec<WriteStatisticsArtifact>,
    #[cfg(any(test, feature = "test-support"))]
    local_decode: bool,
    pub(super) retention: Option<InternalResultRetention>,
    pub(super) production_execution: Option<(
        novarocks_execution_types::QueryExecutionId,
        novarocks_coordination::PlanSeal,
    )>,
}

impl DecodedPreparedWriteSet {
    /// Build a set directly, for tests that need a complete set without
    /// driving a whole root relation through the decoder. Production code has
    /// no such constructor: the only way to obtain one is to observe EOF.
    #[cfg(any(test, feature = "test-support"))]
    pub const fn for_test(row_count: u64, fragments: Vec<(WriteTargetOrdinal, Vec<u8>)>) -> Self {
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

    #[cfg(any(test, feature = "test-support"))]
    pub const fn for_test_with_statistics(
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

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_test_delete_verification(mut self, value: DeleteVerificationCounts) -> Self {
        self.delete_verification = Some(value);
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_test_capacity(
        mut self,
        binding: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    ) -> Self {
        let retention = InternalResultRetention::try_new(binding).unwrap();
        let bytes = self.fragments.iter().map(|(_, bytes)| bytes.len()).sum();
        retention.reserve_bytes(bytes).unwrap();
        self.retention = Some(retention);
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    pub const fn row_count(&self) -> u64 {
        self.row_count
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fragments(&self) -> &[(WriteTargetOrdinal, Vec<u8>)] {
        &self.fragments
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fragment_decode_author(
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
    #[cfg(any(test, feature = "test-support"))]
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
pub struct RootWriteDecodeContract {
    expected_targets: BTreeMap<WriteTargetOrdinal, std::ops::Range<usize>>,
    expected_artifacts: Vec<StatisticsArtifactIdentity>,
    declared_summary_kinds: PerKind<()>,
}

impl RootWriteDecodeContract {
    pub fn try_new(
        query_targets: &[WriteTargetOrdinal],
        session_targets: &[novarocks_connector_api::connector::write_stack::ConnectorWriteTargetPlan],
        declared_summary_kinds: PerKind<()>,
    ) -> Result<Self, String> {
        novarocks_connector_api::connector::write_stack::validate_query_target_ordinals(
            query_targets,
        )
        .map_err(|error| format!("write Root query target set: {error}"))?;
        let mut expected_targets = BTreeMap::new();
        let by_ordinal = session_targets
            .iter()
            .map(|target| (target.ordinal(), target))
            .collect::<BTreeMap<_, _>>();
        let mut expected_artifacts = Vec::new();
        for target in query_targets {
            let plan = by_ordinal.get(target).ok_or_else(|| {
                format!(
                    "write Root query target {} is outside the sealed write session",
                    target.get()
                )
            })?;
            let start = expected_artifacts.len();
            // WriteStatisticsContract already established unique identities.
            expected_artifacts.extend(
                plan.statistics()
                    .requirements()
                    .iter()
                    .map(|r| r.artifact().clone()),
            );
            expected_targets.insert(*target, start..expected_artifacts.len());
        }
        Ok(Self {
            expected_targets,
            expected_artifacts,
            declared_summary_kinds,
        })
    }

    #[cfg(test)]
    fn for_test(
        targets: impl IntoIterator<Item = WriteTargetOrdinal>,
        artifacts: impl IntoIterator<Item = (WriteTargetOrdinal, StatisticsArtifactIdentity)>,
    ) -> Self {
        let mut expected_artifacts = Vec::new();
        let mut expected_targets = BTreeMap::new();
        let artifacts = artifacts.into_iter().collect::<Vec<_>>();
        for target in targets {
            let start = expected_artifacts.len();
            expected_artifacts.extend(
                artifacts
                    .iter()
                    .filter(|(t, _)| *t == target)
                    .map(|(_, id)| id.clone()),
            );
            expected_targets.insert(target, start..expected_artifacts.len());
        }
        Self {
            expected_targets,
            expected_artifacts,
            declared_summary_kinds: PerKind::empty(),
        }
    }
}

/// A single record from the relay or test Arrow input.
struct RootWriteRow<'a> {
    kind: RootRowKind,
    target: Option<i32>,
    count: Option<i64>,
    fragment: Option<&'a [u8]>,
    ordinal: usize,
    body: Option<&'a [u8]>,
    verification: [Option<i64>; 3],
    fingerprint: Option<[u8; 16]>,
}

pub struct RootWriteResultDecoder {
    relay_assembly: RootRecordAssembly<ConnectorPayloadRetentionGuard>,
    relayed_record_count: u64,
    #[cfg(novarocks_dev_controls)]
    relayed_record_bytes: u64,
    #[cfg(novarocks_dev_controls)]
    relay_record_extent: (u64, usize),
    contract: RootWriteDecodeContract,
    rows: WriteRowCountAccumulator,
    delete_verification: Option<DeleteVerificationCounts>,
    fragment_count: usize,
    #[cfg(any(test, feature = "test-support"))]
    fragments: Vec<(WriteTargetOrdinal, Vec<u8>)>,
    statistics: Vec<WriteStatisticsArtifact>,
    statistics_seen: Vec<bool>,
    _statistics_seen_receipt: Option<ConnectorPayloadRetentionGuard>,
    membership: RootWriteResultMembershipValidator,
    root_eof: bool,
    retention: Option<InternalResultRetention>,
    #[cfg(any(test, feature = "test-support"))]
    local_assembly: bool,
    production_execution: Option<(
        novarocks_execution_types::QueryExecutionId,
        novarocks_coordination::PlanSeal,
    )>,
}

impl RootWriteResultDecoder {
    pub fn new(contract: RootWriteDecodeContract) -> Self {
        let artifacts = contract.expected_artifacts.len();
        Self {
            relayed_record_count: 0,
            #[cfg(novarocks_dev_controls)]
            relayed_record_bytes: 0,
            #[cfg(novarocks_dev_controls)]
            relay_record_extent: (0, 0),
            relay_assembly: RootRecordAssembly::write_commit(),
            contract,
            rows: WriteRowCountAccumulator::new(),
            delete_verification: None,
            fragment_count: 0,
            #[cfg(any(test, feature = "test-support"))]
            fragments: Vec::new(),
            statistics: Vec::with_capacity(artifacts),
            statistics_seen: vec![false; artifacts],
            _statistics_seen_receipt: None,
            membership: RootWriteResultMembershipValidator::default(),
            root_eof: false,
            retention: None,
            #[cfg(any(test, feature = "test-support"))]
            local_assembly: false,
            production_execution: None,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test_local(contract: RootWriteDecodeContract) -> Self {
        let mut decoder = Self::new(contract);
        decoder.local_assembly = true;
        decoder
    }

    pub fn new_with_capacity(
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
    pub fn bind_production_execution(
        &mut self,
        execution: novarocks_execution_types::QueryExecutionId,
        plan: novarocks_coordination::PlanSeal,
    ) {
        self.production_execution = Some((execution, plan));
    }

    #[cfg(test)]
    pub fn apply_chunk(&mut self, chunk: &Chunk) -> Result<(), RootWriteDecodeFailure> {
        self.apply_relation(chunk.schema().as_ref(), chunk.columns(), chunk.len())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn apply_relation(
        &mut self,
        schema: &arrow::datatypes::Schema,
        columns: &[arrow::array::ArrayRef],
        row_count: usize,
    ) -> Result<(), RootWriteDecodeFailure> {
        if self.root_eof {
            return Err("write Root emitted a trailing batch after EOF".into());
        }

        let width = self
            .contract
            .expected_targets
            .values()
            .map(|range| range.len())
            .max()
            .unwrap_or(0);
        if !RootWriteResultSchema::new(width).matches_arrow_schema(schema) {
            return Err(format!("write Root schema mismatch: received {schema:?}").into());
        }

        let kinds = downcast::<Int8Array>(&columns[ROOT_WRITE_RESULT_KIND_INDEX], "kind")?;
        let targets = downcast::<Int32Array>(&columns[ROOT_WRITE_RESULT_TARGET_INDEX], "target")?;
        let counts =
            downcast::<Int64Array>(&columns[ROOT_WRITE_RESULT_ROW_COUNT_INDEX], "row count")?;
        let fragments = downcast::<BinaryArray>(
            &columns[ROOT_WRITE_RESULT_FRAGMENT_INDEX],
            "commit fragment",
        )?;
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

        for row in 0..row_count {
            if kinds.is_null(row) {
                return Err("root write result row has no kind".to_string().into());
            }
            let kind = RootRowKind::from_wire(kinds.value(row)).map_err(|error| {
                RootWriteDecodeFailure::source(error).context("root write result row kind")
            })?;
            let records = if kind == RootRowKind::ArtifactDraft {
                width
            } else {
                1
            };
            for ordinal in 0..records {
                let body = if kind == RootRowKind::ArtifactDraft {
                    let column = downcast::<BinaryArray>(
                        &columns[ROOT_WRITE_RESULT_PREFIX_COLUMNS + ordinal],
                        "statistics",
                    )?;
                    if column.is_null(row) {
                        continue;
                    }
                    Some(column.value(row))
                } else {
                    None
                };
                if let Some((target, fragment)) = self.apply_row(RootWriteRow {
                    kind,
                    target: (!targets.is_null(row)).then(|| targets.value(row)),
                    count: (!counts.is_null(row)).then(|| counts.value(row)),
                    fragment: (!fragments.is_null(row)).then(|| fragments.value(row)),
                    ordinal,
                    body,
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
        }
        Ok(())
    }

    /// Validate complete local domain consumption before the coordinator
    /// records End. Count complete records, including each individual draft.
    pub fn check_relay_end(&self, output_rows: u64) -> Result<(), RootWriteDecodeFailure> {
        self.relay_assembly.finish()?;
        if output_rows != self.relayed_record_count {
            return Err("internal root End differs from decoded record count".into());
        }
        Ok(())
    }

    /// Reserve partial record backing against the original result byte budget.
    /// A complete borrowed record needs no assembly copy.
    #[cfg(novarocks_dev_controls)]
    pub fn relay_record_extent(&self) -> (u64, usize) {
        self.relay_record_extent
    }

    pub fn apply_relay_body_with(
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
        #[cfg(any(test, feature = "test-support"))]
        let explicit_local = self.local_assembly;
        let author = self
            .retention
            .as_ref()
            .map(InternalResultRetention::try_spi_guard)
            .transpose()
            .map_err(RootWriteDecodeFailure::source)?;
        let mut assembly =
            std::mem::replace(&mut self.relay_assembly, RootRecordAssembly::write_commit());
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
            Some(author) => assembly.push(
                body,
                |bytes| {
                    author
                        .reserve_owned_bytes(bytes)
                        .map_err(RootWriteDecodeFailure::source)
                },
                consume,
            ),
            #[cfg(any(test, feature = "test-support"))]
            None if explicit_local => assembly.push(
                body,
                |_| Ok(ConnectorPayloadRetentionGuard::new(())),
                consume,
            ),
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
        novarocks_coordination::PlanSeal,
    )> {
        self.production_execution
    }

    pub(super) fn fragment_decode_author(
        &self,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
        RootWriteDecodeFailure,
    > {
        #[cfg(any(test, feature = "test-support"))]
        let explicit_local = self.local_assembly;
        #[cfg(not(any(test, feature = "test-support")))]
        let explicit_local = false;
        fragment_decode_author(self.retention.as_ref(), explicit_local)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn apply_relay_body(&mut self, body: &[u8]) -> Result<(), RootWriteDecodeFailure> {
        self.apply_relay_body_with(body, Self::retain_test_fragment)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn apply_record(&mut self, record: &[u8]) -> Result<(), RootWriteDecodeFailure> {
        if let Some((target, fragment)) = self.parse_record(record)? {
            self.record_fragment_arrival()?;
            self.retain_test_fragment(target, fragment)?;
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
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
                novarocks_query::statement_error::StatementError::ArithmeticOverflow,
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
            ordinal: header.artifact_ordinal() as usize,
            body: artifact.then(|| view.body()),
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
            ordinal,
            body,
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
                    body_len: body.map(<[u8]>::len),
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
                if !self.contract.expected_targets.contains_key(&target) {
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
                let range = self.contract.expected_targets.get(&target).ok_or_else(|| {
                    format!(
                        "write Root artifact names target {} outside this query's frozen set",
                        target.get()
                    )
                })?;
                let index = range.clone().nth(ordinal).ok_or_else(|| {
                    format!(
                        "write Root emitted an unexpected artifact ordinal {ordinal} for target {}",
                        target.get()
                    )
                })?;
                let expected = &self.contract.expected_artifacts[index];
                if self.statistics_seen[index] {
                    return Err(format!(
                        "write Root emitted a duplicate artifact for target {}: {expected:?}",
                        target.get()
                    )
                    .into());
                }
                let body = body.expect("validated above");
                let copy_body = || bytes::Bytes::copy_from_slice(body);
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
                        StatisticsArtifactDraft::from_retained_parts(identity, body, None)
                            .map_err(RootWriteDecodeFailure::source)?
                    }
                    None => StatisticsArtifactDraft::from_identity(
                        expected.clone(),
                        copy_body(),
                        BTreeMap::new(),
                    )
                    .map_err(RootWriteDecodeFailure::source)?,
                };
                self.statistics
                    .push(WriteStatisticsArtifact::new(target, draft));
                self.statistics_seen[index] = true;
            }
        }
        Ok(None)
    }

    pub fn observe_root_eof(&mut self) -> Result<(), RootWriteDecodeFailure> {
        self.relay_assembly.finish()?;
        if std::mem::replace(&mut self.root_eof, true) {
            return Err("write Root emitted duplicate EOF".into());
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<DecodedPreparedWriteSet, RootWriteDecodeFailure> {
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
        for (target, range) in &self.contract.expected_targets {
            if let Some(ordinal) = self.statistics_seen[range.clone()]
                .iter()
                .position(|seen| !*seen)
            {
                let identity = &self.contract.expected_artifacts[range.start + ordinal];
                return Err(format!("write Root artifact membership is incomplete; missing target {} ordinal {ordinal}: {identity:?}",target.get()).into());
            }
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
            #[cfg(any(test, feature = "test-support"))]
            fragments: self.fragments,
            statistics: self.statistics,
            retention: self.retention,
            #[cfg(any(test, feature = "test-support"))]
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

#[cfg(any(test, feature = "test-support"))]
fn downcast<'a, T: 'static>(
    column: &'a arrow::array::ArrayRef,
    label: &str,
) -> Result<&'a T, String> {
    column
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| format!("root write result {label} column has the wrong Arrow type"))
}

#[cfg(any(test, feature = "test-support"))]
pub mod records;
#[cfg(test)]
pub mod tests;
