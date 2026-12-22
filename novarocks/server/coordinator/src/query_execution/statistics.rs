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
//! result operators. This module retains the frozen expectations and
//! validates the Root result stream before the connector session may finish.
//!
//! Design: ADR-0367 (docs/adr/ADR-0367-deliver-statistics-in-manifest-order.md)

pub(crate) mod completion;
pub(crate) mod preparation;

use crate::query_execution::root_record_assembly::{
    RootRecordAssembly, RootRecordAssemblyError, RootRecordDomain,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::datatypes::Schema;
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
    Record(novarocks_rpc_codec::root_statistics_codec::StatisticsCodecError),
    Framing(crate::query_execution::root_record_assembly::RootRecordFramingError),
    Contract(String),
}
impl From<novarocks_connector_types::ConnectorError> for StatisticsDecodeFailure {
    fn from(error: novarocks_connector_types::ConnectorError) -> Self {
        Self::Connector(error)
    }
}
impl From<crate::query_execution::root_record_assembly::RootRecordFramingError>
    for StatisticsDecodeFailure
{
    fn from(error: crate::query_execution::root_record_assembly::RootRecordFramingError) -> Self {
        Self::Framing(error)
    }
}
impl From<crate::query_execution::root_record_assembly::RootRecordAssemblyError<Self>>
    for StatisticsDecodeFailure
{
    fn from(
        error: crate::query_execution::root_record_assembly::RootRecordAssemblyError<Self>,
    ) -> Self {
        match error {
            crate::query_execution::root_record_assembly::RootRecordAssemblyError::Framing(
                error,
            ) => Self::Framing(error),
            crate::query_execution::root_record_assembly::RootRecordAssemblyError::Sink(error) => {
                error
            }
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
/// Only ordinals and bodies cross the wire. The original manifest supplies
/// identities. The connector derives metadata from the finished drafts.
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
        let expected: Vec<_> = expected.into_iter().collect();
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

    /// Verify the number of complete records reported at End.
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
            novarocks_rpc_codec::root_statistics_codec::StatisticsArtifactRecordView::parse(record)
                .map_err(StatisticsDecodeFailure::Record)?;
        self.apply_artifact(view.ordinal(), view.body())
    }

    fn apply_artifact(&mut self, index: usize, body: &[u8]) -> Result<(), StatisticsDecodeFailure> {
        let expected = self
            .expected
            .get(index)
            .ok_or_else(|| format!("statistics Root emitted unknown artifact ordinal {index}"))?;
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
        if let Some(index) = self.seen.iter().position(|seen| !seen) {
            return Err(format!("statistics Root artifact membership is incomplete, first missing ordinal {index} ({:?})",self.expected[index]).into());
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
pub(crate) fn statistics_record(ordinal: usize, body: &[u8]) -> Vec<u8> {
    use novarocks_rpc_codec::root_statistics_codec::StatisticsArtifactHeader;
    let mut bytes = StatisticsArtifactHeader::try_new(ordinal, body.len())
        .unwrap()
        .bytes()
        .to_vec();
    bytes.extend(body);
    bytes
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::statistics_record;
    use arrow::datatypes::{DataType, Field};
    use novarocks_connector_api::connector::StatisticsArtifactIdentity;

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
        use novarocks_connector_types::{CatalogName, ConnectorTableHandle};

        super::StatisticsCollectionProgram::try_new(
            ConnectorTableHandle::try_new(
                CatalogName::parse("statistics_value_type_test").expect("catalog name"),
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

    #[test]
    fn production_statistics_decoder_without_author_is_refused_even_in_tests() {
        let mut decoder = StatisticsRootResultDecoder::new([identity(1, "theta-v1")]);
        let record = statistics_record(0, b"one");
        let error = decoder.apply_relay_body(&record).unwrap_err();
        let StatisticsDecodeFailure::Connector(error) = error else {
            panic!("missing original author must be a connector rejection");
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
        decoder
            .apply_relay_body(&statistics_record(0, b"one"))
            .unwrap();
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
        let record = statistics_record(0, b"one");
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
    fn statistics_root_uses_manifest_ordinals_and_delivers_drafts_in_identity_order() {
        let manifest = [
            identity(17, "theta"),
            identity(3, "other"),
            StatisticsArtifactIdentity::try_new(vec![8, 9], "composite").unwrap(),
        ];
        let mut decoder = StatisticsRootResultDecoder::for_test_local(manifest.clone());
        for (index, body) in [(2, b"Sc"), (0, b"Sa"), (1, b"Sb")] {
            for segment in statistics_record(index, body).chunks(3) {
                decoder.apply_relay_body(segment).unwrap();
            }
        }
        assert!(decoder.check_relay_end(2).is_err());
        assert!(decoder.check_relay_end(4).is_err());
        decoder.check_relay_end(3).unwrap();
        decoder.observe_root_eof().unwrap();
        decoder.observe_execution_success().unwrap();
        let drafts = decoder.finish().unwrap();
        assert_eq!(drafts.len(), 3);
        for (draft, (index, body)) in drafts.iter().zip([(1, b"Sb"), (2, b"Sc"), (0, b"Sa")]) {
            assert_eq!(draft.identity(), &manifest[index]);
            assert_eq!(draft.body().as_ref(), body);
            assert!(draft.properties().is_empty());
        }
    }

    #[test]
    fn statistics_root_requires_exact_membership_and_one_terminal_pair() {
        let manifest = [
            identity(17, "theta"),
            identity(3, "theta"),
            identity(8, "theta"),
        ];
        let mut decoder = StatisticsRootResultDecoder::for_test_local(manifest.clone());
        decoder.observe_execution_success().unwrap();
        assert!(decoder.observe_execution_success().is_err());
        assert!(decoder.finish().unwrap_err().to_string().contains("EOF"));
        let mut decoder = StatisticsRootResultDecoder::for_test_local(manifest);
        let record = statistics_record(1, b"Sb");
        assert!(
            decoder
                .apply_record(&statistics_record(3, b"bad"))
                .unwrap_err()
                .to_string()
                .contains("unknown")
        );
        decoder.apply_record(&record).unwrap();
        assert!(
            decoder
                .apply_record(&record)
                .unwrap_err()
                .to_string()
                .contains("duplicate")
        );
        assert_eq!(decoder.observed.len(), 1);
        decoder.observe_root_eof().unwrap();
        assert!(decoder.observe_root_eof().is_err());
        assert!(decoder.apply_record(&record).is_err());
        assert!(decoder.apply_relay_body(&record).is_err());
        decoder.observe_execution_success().unwrap();
        assert!(
            decoder
                .finish()
                .unwrap_err()
                .to_string()
                .contains("first missing ordinal 0")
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
    fn relayed_inconsistent_header_preserves_original_codec_source() {
        use novarocks_failure_types::{FailureClass, FailureProjection};
        use novarocks_rpc_codec::root_statistics_codec::StatisticsCodecError;
        let mut header = Vec::from(*b"STA1");
        for word in [11u32, 0] {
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
        let record = statistics_record(0, &body);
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
    fn statistics_root_receives_more_than_4096_expected_artifacts() {
        let count = 4097;
        let mut decoder = StatisticsRootResultDecoder::for_test_local(
            (1..=count).map(|field| identity(field, "x")),
        );
        for field in 1..=count {
            let record = statistics_record((field - 1) as usize, b"");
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
    fn byte_overflow_preserves_unobserved_statistics_and_retry_keeps_exact_body() {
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
            .track_payload_bytes(u64::MAX - initial - (required - 1))
            .unwrap();
        let record = statistics_record(0, b"body");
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
}
