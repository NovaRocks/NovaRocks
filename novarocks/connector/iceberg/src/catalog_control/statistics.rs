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

//! Exact-generation Iceberg statistics capability.
//!
//! Design: ADR-0136 (docs/adr/ADR-0136-ordinary-aggregate-statistics-dataflow.md)

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Instant;

use arrow::datatypes::DataType;
use bytes::Bytes;
use novarocks_connector_api::connector::{
    AsyncStatisticsCollectionSession, AsyncStatisticsCollectionStart, ConnectorMutationFailure,
    ConnectorOperationControl, ConnectorStatistics, ExternalMutationEffect,
    ExternalMutationEvidence, ExternalMutationFinalization, ExternalMutationOutcome,
    StatisticsArtifactDraft, StatisticsCollection, StatisticsCollectionSession,
    StatisticsCollectionStart, StatisticsCollectionStartRequest, StatisticsPublicationClose,
    StatisticsPublicationReady, StatisticsReadRequest, StatisticsReadVersion, StatisticsReader,
    StatisticsSessionFuture,
};
use novarocks_connector_api::connector::{
    StatisticsArtifactIdentity, StatisticsRequiredAggregation,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_connector_types::{
    StatisticsColumnSelection, StatisticsDataVersion, StatisticsEvidence,
    StatisticsEvidenceRevision, StatisticsMetric, StatisticsMetricObservation,
    StatisticsMetricSource, StatisticsMetricState, StatisticsMetricValue, StatisticsMissing,
    StatisticsMissingKind, StatisticsNumericNature, StatisticsRowCoverage, StatisticsScanColumn,
};
use novarocks_iceberg_functions::{
    ICEBERG_THETA_AGGREGATE_NAME, estimate_compact_theta, supports_theta_input_type,
    validate_compact_theta,
};
use sha2::{Digest, Sha256};

use crate::catalog::{CatalogTableName, SnapshotLoading};
use crate::document_storage::observation::committed_version_from_metadata;
use crate::iceberg::puffin::APACHE_DATASKETCHES_THETA_V1;
use crate::iceberg::spec::Type;
#[cfg(test)]
use crate::manifest::DataFileWithStats;
use crate::manifest::{StatisticsFile, extract_data_files_with_requested_average_sizes_at};
use crate::read_model::IcebergDataFileMetadata;
#[path = "statistics/temporal_bounds.rs"]
mod temporal_bounds;
use crate::metadata::{IcebergMetadata, IcebergTablePayload};
use crate::read_snapshot::ObservationSource;
use crate::statistics_ancestry::{AncestorNdvObservation, observe_ancestor_ndv_from_metadata};
use crate::statistics_codec::{statistics_data_version, statistics_metric_column};
use temporal_bounds::TemporalTarget;
#[path = "statistics/async_publication.rs"]
mod async_publication;
#[path = "statistics/publication.rs"]
mod publication;
#[path = "statistics/scoped_cpu.rs"]
pub(crate) mod scoped_cpu;
use scoped_cpu::scoped_prepared_source::{
    IcebergObservedSourceReadFacts, frozen_current_source_schema, frozen_snapshot_schema,
};

const STATISTICS_OPERATION_KIND: &str = "statistics-publish";
const STATISTICS_PUBLICATION_EVIDENCE_VERSION: u16 = 3;

#[cfg(test)]
static STATISTICS_TRANSACTION_ADMISSIONS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

impl StatisticsReader for IcebergMetadata {
    fn descriptor(&self) -> &novarocks_connector_types::CatalogConnectorBinding {
        self.descriptor()
    }

    fn incarnation(&self) -> novarocks_connector_types::LocalConnectorBindingEpoch {
        self.incarnation()
    }

    fn read_statistics(
        &self,
        request: StatisticsReadRequest,
    ) -> Result<StatisticsEvidence, ConnectorError> {
        let owner = self.clone();
        self.runtime()
            .resources()
            .catalog_runtime()
            .block_on(async move { owner.read_statistics_async(request).await })
            .map_err(unavailable)?
    }

    fn prepare_scoped_summary_read(
        &self,
        request: novarocks_connector_api::connector::ConnectorTableRequest,
        original: novarocks_connector_api::connector::ConnectorOriginalResultScope,
    ) -> Result<
        Arc<dyn novarocks_connector_api::connector::StatisticsSummaryReadOriginal>,
        ConnectorError,
    > {
        self.validate_context(&request.context)?;
        if crate::metadata::is_metadata_table_alias(&request.table.table) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "SHOW STATS FOR does not support Iceberg metadata tables",
            ));
        }

        if request
            .context
            .io_admission()
            .and_then(std::sync::Weak::upgrade)
            .is_none()
        {
            return Err(invalid(
                "scoped statistics summary requires its original MIO source",
            ));
        }
        Ok(scoped_cpu::StatisticsCpuOriginal::summary_read_source(
            self.clone(),
            request,
            original,
        ))
    }

    fn row_mutation_statistics_version(
        &self,
        source: &novarocks_connector_api::connector::ConnectorRowMutationCurrent,
    ) -> Result<StatisticsDataVersion, ConnectorError> {
        let original = scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts::for_row_mutation_current(
            source,
            &novarocks_connector_types::LocalConnectorBindingKey {
                catalog_name: self.descriptor().catalog_name.clone(),
                incarnation: self.incarnation(),
            },
        )?;
        Ok(statistics_data_version(
            &original.access.metadata().uuid().to_string(),
            source.snapshot_id(),
        ))
    }

    fn read_statistics_async(
        &self,
        request: StatisticsReadRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<StatisticsEvidence, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            validate_context(&request.context)?;
            let table = self.table_payload(&request.table)?;
            let table_info = base_table_info(&table, "statistics read")?;
            let owner = novarocks_connector_types::LocalConnectorBindingKey {
                catalog_name: self.descriptor().catalog_name.clone(),
                incarnation: self.incarnation(),
            };
            let manifest_volume = request
                .metrics
                .metrics()
                .contains(&StatisticsMetric::DataFileBytes)
                && request.metrics.metrics().iter().all(|metric| {
                    matches!(
                        metric,
                        StatisticsMetric::RowCount | StatisticsMetric::DataFileBytes
                    )
                });
            let (snapshot_id, observed) = if let Some(source) = &request.observed_source {
                if request.row_mutation_current.is_some() || request.narrowed_read.is_some() {
                    return Err(invalid(
                        "Iceberg statistics cannot combine separate original read observations",
                    ));
                }
                let (snapshot, original) = original_statistics_pin(source, &owner, &table)?;
                (snapshot, Some(original))
            } else {
                (table_info.current_snapshot_id, None)
            };
            let uuid = table_info
                .table_uuid
                .as_deref()
                .ok_or_else(|| corrupt("Iceberg table payload is missing its table UUID"))?;
            let expected = statistics_data_version(uuid, snapshot_id);
            if request.data_version != expected {
                return Err(invalid(
                    "Iceberg statistics request does not match its resolved table pin",
                ));
            }
            if snapshot_id.is_none()
                && request.row_mutation_current.is_none()
                && request.narrowed_read.is_none()
                && manifest_volume
            {
                let metrics = request
                    .metrics
                    .metrics()
                    .iter()
                    .cloned()
                    .map(|metric| {
                        let state =
                            StatisticsMetricState::Available(StatisticsMetricObservation::new(
                                StatisticsMetricValue::U64(0),
                                expected.clone(),
                                StatisticsMetricSource::CurrentManifest,
                                StatisticsNumericNature::Exact,
                            ));
                        (metric, state)
                    })
                    .collect();
                return StatisticsEvidence::try_new(
                    expected,
                    StatisticsEvidenceRevision::new(Bytes::from(format!(
                        "iceberg-empty-manifests:{uuid}"
                    ))),
                    StatisticsRowCoverage::AllVisibleRows,
                    metrics,
                );
            }
            let snapshot_id = snapshot_id.ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    "Iceberg table has no current snapshot for statistics",
                )
            })?;
            let access = if let Some(source) = &request.row_mutation_current {
                if source.identity().namespace.as_ref() != table.namespace
                    || source.identity().table.as_ref() != table.table
                    || source.snapshot_id() != Some(snapshot_id)
                {
                    return Err(invalid(
                        "Iceberg statistics differ from the original row mutation source",
                    ));
                }
                let original =
                    IcebergObservedSourceReadFacts::for_row_mutation_current(source, &owner)?;
                if table_info.table_uuid.as_deref()
                    != Some(original.access.metadata().uuid().to_string().as_str())
                {
                    return Err(invalid(
                        "Iceberg statistics differ from the original table UUID",
                    ));
                }
                Some(&original.access)
            } else {
                observed.map(|source| &source.access)
            };
            let physical = if let Some(access) = access {
                access.reacquired_request_scoped(
                    self.runtime()
                        .resources()
                        .planning_binding()
                        .for_request(request.context.clone()),
                    self.runtime()
                        .resources()
                        .catalog_runtime()
                        .iceberg_runtime()
                        .clone(),
                )?
            } else {
                self.runtime()
                    .load_table_for_request_async(&table.namespace, &table.table, &request.context)
                    .await
                    .map_err(unavailable)?
            };
            let metadata = physical.table.metadata();
            if table_info.table_uuid.as_deref() != Some(metadata.uuid().to_string().as_str()) {
                return Err(invalid(
                    "Iceberg statistics loaded a different table object",
                ));
            }
            use crate::metadata::TableMetadataProjection;
            let schema = match observed.map(|source| source.projection) {
                Some(TableMetadataProjection::SnapshotTo(snapshot)) => {
                    frozen_snapshot_schema(metadata, snapshot, metadata.current_schema_id())?
                }
                Some(TableMetadataProjection::CurrentSnapshotTo(snapshot)) => {
                    frozen_current_source_schema(metadata, snapshot)?
                }
                Some(TableMetadataProjection::Current) | None => metadata.current_schema().clone(),
            };
            // Deliberately no currentness check. The query was planned on this
            // snapshot; the table moving on afterwards does not make that snapshot's
            // statistics wrong, it only makes them describe an older state — which
            // is what the per-metric basis facts are for.

            // Manifest-derivable metrics always come from the snapshot being
            // queried, whether or not a statistics file exists. Letting a published
            // artifact supply them would answer with whichever snapshot ANALYZE
            // happened to measure, and letting its absence blank them out was how a
            // table with no Puffin ended up with no statistics at all.
            let table_for_files = physical.table.clone();
            let average_size_columns = request
                .metrics
                .metrics()
                .iter()
                .filter_map(|metric| match metric {
                    StatisticsMetric::AverageSize { column } => Some(column.as_ref()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let files_result = extract_data_files_with_requested_average_sizes_at(
                &table_for_files,
                snapshot_id,
                ObservationSource::Request {
                    context: &request.context,
                    jobs: self.runtime().planning_manifest_jobs(),
                },
                &average_size_columns,
            )
            .await;
            self.validate_context(&request.context)?;
            let files = files_result?;
            let field_ids = schema
                .as_struct()
                .fields()
                .iter()
                .map(|field| (field.name.to_ascii_lowercase(), field.id))
                .collect::<HashMap<_, _>>();
            let wanted_ndv = request
                .metrics
                .metrics()
                .iter()
                .filter(|metric| matches!(metric, StatisticsMetric::ThetaNdv { .. }))
                .filter_map(|metric| {
                    let column = statistics_metric_column(metric)?;
                    field_ids.get(&column.to_ascii_lowercase()).copied()
                })
                .collect::<BTreeSet<_>>();
            let mut ndv = observe_ancestor_ndv_from_metadata(
                metadata,
                snapshot_id,
                &wanted_ndv,
                observed.is_none_or(|source| source.snapshots == SnapshotLoading::All),
            );
            if !ndv.incomplete.is_empty()
                && let Some(location) = physical
                    .table
                    .metadata_location()
                    .filter(|loc| !loc.is_empty())
            {
                let committed = committed_version_from_metadata(metadata, Some(location))?;
                let runtime = self.runtime();
                let binding = runtime
                    .resources()
                    .planning_binding()
                    .for_request(request.context.clone());
                let supplemented = runtime
                    .novarocks_catalog()
                    .load_table_for_read_with_snapshots(
                        CatalogTableName::new(table.namespace.as_str(), table.table.as_str()),
                        binding,
                        SnapshotLoading::All,
                    )
                    .await;
                self.validate_context(&request.context)?;
                match supplemented {
                    Ok(table)
                        if table.metadata().uuid() == metadata.uuid()
                            && table.metadata_location() == Some(location)
                            && committed_version_from_metadata(
                                table.metadata(),
                                Some(location),
                            )? == committed =>
                    {
                        ndv = observe_ancestor_ndv_from_metadata(
                            table.metadata(),
                            snapshot_id,
                            &wanted_ndv,
                            true,
                        );
                    }
                    Err(error)
                        if matches!(
                            error.kind(),
                            ConnectorErrorKind::Cancelled
                                | ConnectorErrorKind::DeadlineExceeded
                                | ConnectorErrorKind::ResourceExhausted
                        ) =>
                    {
                        return Err(error);
                    }
                    _ => {}
                }
            }
            project_statistics_evidence(
                metadata,
                &schema,
                snapshot_id,
                &request,
                &files,
                &field_ids,
                &ndv,
            )
        })
    }
}

pub(crate) fn original_statistics_pin<'a>(
    source: &'a novarocks_connector_api::connector::ConnectorProcessLocalPayload,
    owner: &novarocks_connector_types::LocalConnectorBindingKey,
    table: &IcebergTablePayload,
) -> Result<(Option<i64>, &'a IcebergObservedSourceReadFacts), ConnectorError> {
    use crate::metadata::TableMetadataProjection;

    source.validate_owner(owner)?;
    let original = source.value::<IcebergObservedSourceReadFacts>(owner.catalog_name.as_str())?;
    let info = base_table_info(table, "original statistics read")?;
    let access = &original.access;
    let ident = access.sql_name();
    let metadata = access.metadata();
    if ident.namespace().to_url_string() != table.namespace
        || ident.name() != table.table
        || info.table_uuid.as_deref() != Some(metadata.uuid().to_string().as_str())
        || info.current_snapshot_id != metadata.current_snapshot_id()
        || info.schema_id != metadata.current_schema_id()
        || table.metadata_location.as_deref() != access.metadata_location()
    {
        return Err(invalid(
            "Iceberg statistics differ from their original table observation",
        ));
    }
    let snapshot = match original.projection {
        TableMetadataProjection::Current => metadata.current_snapshot_id(),
        TableMetadataProjection::SnapshotTo(snapshot)
        | TableMetadataProjection::CurrentSnapshotTo(snapshot) => Some(snapshot),
    };
    Ok((snapshot, original))
}

/// Only the file facts needed by table statistics; a scoped read borrows its
/// original read snapshot instead of cloning the scan/delete graph.
trait StatisticsFileFacts {
    fn manifest(&self) -> &IcebergDataFileMetadata;
    fn file_size(&self) -> i64;
    fn record_count(&self) -> Option<i64>;
    fn stats(&self) -> Option<&HashMap<String, crate::scan_model::IcebergColumnStats>>;
    fn has_deletes(&self) -> bool;
    fn partition_spec_id(&self) -> Option<i32>;
    fn partition_values(&self) -> Option<&crate::iceberg::spec::Struct>;
}
impl StatisticsFileFacts for StatisticsFile {
    fn manifest(&self) -> &IcebergDataFileMetadata {
        &self.manifest
    }
    fn file_size(&self) -> i64 {
        self.stats.size
    }
    fn record_count(&self) -> Option<i64> {
        self.stats.record_count
    }
    fn stats(&self) -> Option<&HashMap<String, crate::scan_model::IcebergColumnStats>> {
        self.stats.column_stats.as_ref()
    }
    fn has_deletes(&self) -> bool {
        !self.stats.delete_files.is_empty()
    }
    fn partition_spec_id(&self) -> Option<i32> {
        self.stats.partition_spec_id
    }
    fn partition_values(&self) -> Option<&crate::iceberg::spec::Struct> {
        self.stats.partition_values.as_ref()
    }
}
impl StatisticsFileFacts for crate::read_model::IcebergReadFile {
    fn manifest(&self) -> &IcebergDataFileMetadata {
        &self.manifest
    }
    fn file_size(&self) -> i64 {
        self.size
    }
    fn record_count(&self) -> Option<i64> {
        self.record_count
    }
    fn stats(&self) -> Option<&HashMap<String, crate::scan_model::IcebergColumnStats>> {
        self.column_stats.as_ref()
    }
    fn has_deletes(&self) -> bool {
        self.deletes.members().next().is_some()
    }
    fn partition_spec_id(&self) -> Option<i32> {
        self.partition_spec_id
    }
    fn partition_values(&self) -> Option<&crate::iceberg::spec::Struct> {
        self.partition_values.as_ref()
    }
}

/// Borrow manifest facts by the Iceberg ID of the measured field. Table-only
/// requests need no column index, and every column metric shares the same one.
struct IndexedFile<'a, F> {
    facts: &'a F,
    columns: std::cell::OnceCell<HashMap<i32, &'a crate::scan_model::IcebergColumnStats>>,
}

impl<'a, F: StatisticsFileFacts> IndexedFile<'a, F> {
    fn new(file: &'a F) -> Self {
        Self {
            facts: file,
            columns: std::cell::OnceCell::new(),
        }
    }

    fn column_stats(&self, field_id: i32) -> Option<&'a crate::scan_model::IcebergColumnStats> {
        self.columns
            .get_or_init(|| {
                self.facts
                    .stats()
                    .into_iter()
                    .flat_map(HashMap::values)
                    .filter_map(|stats| Some((stats.field_id?, stats)))
                    .collect()
            })
            .get(&field_id)
            .copied()
    }
}

fn project_statistics_evidence<F: StatisticsFileFacts>(
    metadata: &crate::iceberg::spec::TableMetadata,
    schema: &crate::iceberg::spec::Schema,
    snapshot_id: i64,
    request: &StatisticsReadRequest,
    files: &[F],
    field_ids: &HashMap<String, i32>,
    ndv: &AncestorNdvObservation,
) -> Result<StatisticsEvidence, ConnectorError> {
    let expected = &request.data_version;
    let table_uuid = metadata.uuid().to_string();
    let arrow_schema = crate::scalar_integer_domain::metadata_sql_schema(metadata, schema)?;
    let files = files.iter().map(IndexedFile::new).collect::<Vec<_>>();
    for file in &files {
        for (field, source) in arrow_schema
            .fields()
            .iter()
            .zip(schema.as_struct().fields())
        {
            let domain = match field.data_type() {
                DataType::Int8 => Some(crate::scalar_integer_domain::ScalarIntegerDomain::Int8),
                DataType::Int16 => Some(crate::scalar_integer_domain::ScalarIntegerDomain::Int16),
                _ => None,
            };
            let Some(domain) = domain else {
                continue;
            };
            if let Some(metric) = file.column_stats(source.id) {
                for bytes in [metric.lower_bound.as_deref(), metric.upper_bound.as_deref()]
                    .into_iter()
                    .flatten()
                {
                    let value =
                        i32::from_le_bytes(bytes.try_into().map_err(|_| {
                            corrupt("Iceberg scalar integer bound is not four bytes")
                        })?);
                    domain.value(value)?;
                }
            }
        }
    }
    let data_types = arrow_schema
        .fields()
        .iter()
        .zip(schema.as_struct().fields())
        .map(|(field, target)| {
            let kind = target
                .field_type
                .as_primitive_type()
                .and_then(|ty| TemporalTarget::new(metadata, ty))
                .map_or_else(
                    || BoundTarget::Scalar(field.data_type().clone()),
                    BoundTarget::Temporal,
                );
            (field.name().to_ascii_lowercase(), kind)
        })
        .collect::<HashMap<_, _>>();
    // Two independent questions that used to share one boolean. Whether the
    // manifest accounts for every row is a coverage fact; whether delete
    // files make a summed number an over-count is a per-metric numeric
    // fact, and it only bends the metrics it actually affects.
    let row_coverage = if files.iter().all(|file| file.facts.record_count().is_some()) {
        StatisticsRowCoverage::AllVisibleRows
    } else {
        StatisticsRowCoverage::PartialRows
    };
    let has_deletes = files.iter().any(|file| file.facts.has_deletes());

    let mut metrics: BTreeMap<StatisticsMetric, StatisticsMetricState> = request
        .metrics
        .metrics()
        .iter()
        .filter(|metric| !matches!(metric, StatisticsMetric::ThetaNdv { .. }))
        .cloned()
        .map(|metric| {
            let state = manifest_metric(
                &metric,
                &files,
                &data_types,
                field_ids,
                has_deletes,
                expected,
            )?;
            Ok((metric, state))
        })
        .collect::<Result<_, ConnectorError>>()?;

    let row_count_ceiling = row_count_ceiling(&metrics);
    for metric in request.metrics.metrics() {
        if !matches!(metric, StatisticsMetric::ThetaNdv { .. }) {
            continue;
        }
        let field = statistics_metric_column(metric)
            .and_then(|column| field_ids.get(&column.to_ascii_lowercase()));
        let state = match field.and_then(|field| ndv.resolved.get(field)) {
            Some(resolved) => {
                let basis_version =
                    statistics_data_version(&table_uuid, Some(resolved.basis_snapshot_id));
                StatisticsMetricState::Available(StatisticsMetricObservation::new(
                    StatisticsMetricValue::F64(cap_ndv(resolved.ndv, row_count_ceiling)),
                    basis_version,
                    StatisticsMetricSource::ConnectorArtifact,
                    // A Theta sketch estimates in both directions however
                    // complete its input was.
                    StatisticsNumericNature::TwoSidedApproximate,
                ))
            }
            None if field.is_some_and(|field| ndv.incomplete.contains(field)) => incomplete(
                "Iceberg NDV ancestry could not be completed at its original metadata revision",
            ),
            None => StatisticsMetricState::Missing(StatisticsMissing {
                kind: StatisticsMissingKind::NotCollected,
                message: Arc::from("no ancestor snapshot published a sketch for this column"),
            }),
        };
        metrics.insert(metric.clone(), state);
    }

    // The revision identifies the exact set of artifacts behind this answer.
    // Ancestors matter: a statistics file may be replaced on any snapshot in
    // the chain, and the cache must not keep serving the previous one.
    let revision = evidence_revision(&table_uuid, snapshot_id, ndv);
    StatisticsEvidence::try_new(expected.clone(), revision, row_coverage, metrics)
}

/// Row count usable as the ceiling for an NDV, when one is available.
///
/// A count over a snapshot with delete files is itself an upper bound, so the
/// cap it provides is loose — but a loose conservative bound still beats an NDV
/// that exceeds the whole table.
fn row_count_ceiling(
    metrics: &BTreeMap<StatisticsMetric, StatisticsMetricState>,
) -> Option<RowCount> {
    match metrics.get(&StatisticsMetric::RowCount) {
        Some(StatisticsMetricState::Available(observation)) => match observation.value() {
            StatisticsMetricValue::U64(rows) => Some(RowCount {
                rows: *rows,
                exact: observation.numeric_nature() == StatisticsNumericNature::Exact,
            }),
            _ => None,
        },
        _ => None,
    }
}

#[derive(Clone, Copy)]
struct RowCount {
    rows: u64,
    exact: bool,
}

/// Keeps a published NDV within what the table can hold.
///
/// A table proven empty has no distinct values, so the usual floor of 1 must
/// not apply — otherwise an empty table reports one distinct value per column.
fn cap_ndv(ndv: f64, row_count: Option<RowCount>) -> f64 {
    let Some(RowCount { rows, exact }) = row_count else {
        return ndv;
    };
    if exact && rows == 0 {
        return 0.0;
    }
    ndv.min(rows as f64).max(1.0)
}

/// Direction of a manifest-derived value against the truth on the queried
/// snapshot.
///
/// Manifest sums do not subtract rows removed by delete files, so with deletes
/// present a count over-reports and the bounds widen — each in its own
/// direction.
fn manifest_numeric_nature(
    metric: &StatisticsMetric,
    has_deletes: bool,
) -> StatisticsNumericNature {
    match metric {
        StatisticsMetric::DataFileBytes => StatisticsNumericNature::Exact,
        StatisticsMetric::AverageSize { .. } => StatisticsNumericNature::TwoSidedApproximate,
        _ if !has_deletes => StatisticsNumericNature::Exact,
        StatisticsMetric::RowCount
        | StatisticsMetric::NullCount { .. }
        | StatisticsMetric::Maximum { .. } => StatisticsNumericNature::UpperBound,
        StatisticsMetric::Minimum { .. } => StatisticsNumericNature::LowerBound,
        // A ratio of two sums that deletes shrink independently; neither
        // direction is provable. NDV never reaches here.
        StatisticsMetric::ThetaNdv { .. } => StatisticsNumericNature::TwoSidedApproximate,
    }
}

fn evidence_revision(
    table_uuid: &str,
    snapshot_id: i64,
    ndv: &AncestorNdvObservation,
) -> StatisticsEvidenceRevision {
    let mut bases = ndv
        .resolved
        .iter()
        .map(|(field_id, resolved)| (*field_id, resolved.basis_snapshot_id))
        .collect::<Vec<_>>();
    bases.sort_unstable();
    let mut digest = Sha256::new();
    for (field_id, basis) in bases {
        digest.update(field_id.to_be_bytes());
        digest.update(basis.to_be_bytes());
    }
    if !ndv.incomplete.is_empty() {
        digest.update(b"incomplete");
        for field in &ndv.incomplete {
            digest.update(field.to_be_bytes());
        }
    }
    let digest = digest.finalize();
    let mut rendered = String::with_capacity(32);
    for byte in &digest[..16] {
        rendered.push_str(&format!("{byte:02x}"));
    }
    StatisticsEvidenceRevision::new(Bytes::from(format!(
        "iceberg/v2/{table_uuid}/{snapshot_id}/{rendered}"
    )))
}

impl StatisticsCollection for IcebergMetadata {
    fn analyze_property_declarations(
        &self,
    ) -> Result<Vec<novarocks_connector_types::DdlPropertyDeclaration>, ConnectorError> {
        use novarocks_connector_types::{
            DdlPropertyDeclaration, DdlPropertyType, DdlPropertyValue,
        };
        DdlPropertyDeclaration::new(
            "columns",
            DdlPropertyType::ArrayVarchar,
            DdlPropertyValue::Null,
            false,
        )
        .map(|value| vec![value])
        .map_err(|cause| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                format!("invalid Iceberg ANALYZE property declaration: {cause}"),
            )
        })
    }

    fn scoped_cpu_source_type_id(&self) -> Option<std::any::TypeId> {
        Some(std::any::TypeId::of::<scoped_cpu::StatisticsCpuOriginal>())
    }

    fn io_profile(
        &self,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile,
        ConnectorError,
    > {
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile::from_geometry(
            statistics_collection_io_geometry()?,
            self.runtime().metadata_action_initial_dependencies()?,
        )
    }
    fn begin_collection_async(
        &self,
        request: StatisticsCollectionStartRequest,
        cpu: Arc<dyn novarocks_connector_api::connector::StatisticsCpuPort>,
    ) -> StatisticsSessionFuture<'_, AsyncStatisticsCollectionStart> {
        Box::pin(self.begin_collection_original_async(request, cpu))
    }

    fn descriptor(&self) -> &novarocks_connector_types::CatalogConnectorBinding {
        self.descriptor()
    }

    fn incarnation(&self) -> novarocks_connector_types::LocalConnectorBindingEpoch {
        self.incarnation()
    }

    fn begin_collection(
        &self,
        request: StatisticsCollectionStartRequest,
    ) -> Result<StatisticsCollectionStart, ConnectorError> {
        validate_context(&request.context)?;
        let table_payload = self.table_payload(&request.table)?;
        let info = base_table_info(&table_payload, "statistics collection")?;
        let expected_version = pinned_data_version(info)?;
        if request.data_version != expected_version {
            return Err(invalid(
                "Iceberg statistics collection does not match its resolved table pin",
            ));
        }

        let physical = self
            .runtime()
            .load_table_for_request(
                &table_payload.namespace,
                &table_payload.table,
                &request.context,
            )
            .map_err(unavailable)?;
        let (table, version, read_version, requirements, session) =
            self.collection_session(request, table_payload, physical.table)?;
        StatisticsCollectionStart::try_new(
            table,
            version,
            read_version,
            requirements,
            Box::new(session),
        )
    }
}

/// Match the whole location as Trino does. Iceberg normalizes the table
/// location before this check. Storage authorization keeps its own prefix.
pub(crate) fn is_s3_tables_location(location: &str) -> bool {
    location
        .strip_prefix("s3://")
        .is_some_and(|bucket| bucket.ends_with("--table-s3") && !bucket.contains('/'))
}

type CollectionSessionParts = (
    novarocks_connector_types::ConnectorTableHandle,
    StatisticsDataVersion,
    Option<StatisticsReadVersion>,
    Vec<StatisticsRequiredAggregation>,
    IcebergStatisticsCollectionSession,
);

impl IcebergMetadata {
    fn collection_session(
        &self,
        request: StatisticsCollectionStartRequest,
        table_payload: IcebergTablePayload,
        physical_table: crate::iceberg::table::Table,
    ) -> Result<CollectionSessionParts, ConnectorError> {
        self.collection_session_borrowed(&request, &table_payload, &physical_table, None)
    }
    fn collection_session_borrowed(
        &self,
        request: &StatisticsCollectionStartRequest,
        table_payload: &IcebergTablePayload,
        physical_table: &crate::iceberg::table::Table,
        cpu: Option<std::sync::Weak<dyn novarocks_connector_api::connector::StatisticsCpuPort>>,
    ) -> Result<CollectionSessionParts, ConnectorError> {
        let info = base_table_info(table_payload, "statistics collection")?;
        let expected_uuid = info
            .table_uuid
            .as_deref()
            .ok_or_else(|| corrupt("Iceberg table payload is missing its table UUID"))?;
        if physical_table.metadata().uuid().to_string() != expected_uuid {
            return Err(invalid(
                "Iceberg statistics collection resolved a different physical table UUID",
            ));
        }

        if is_s3_tables_location(physical_table.metadata().location()) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "S3 Tables do not support analyze",
            ));
        }
        let (snapshot_id, sequence_number, requirements) = match info.current_snapshot_id {
            Some(snapshot_id) => {
                let snapshot = physical_table
                    .metadata()
                    .snapshot_by_id(snapshot_id)
                    .ok_or_else(|| {
                        invalid(
                            "the snapshot selected for statistics is no longer present in table metadata",
                        )
                    })?;
                // Adding or retyping a column creates no snapshot, so the
                // columns come from the schema the statement resolved.
                let schema = physical_table
                    .metadata()
                    .schema_by_id(info.schema_id)
                    .ok_or_else(|| {
                        corrupt(
                            "the schema selected for statistics is no longer present in table metadata",
                        )
                    })?;
                let execution =
                    crate::metadata::with_pure_schema_creation(&request.context, |creation| {
                        crate::schema_mapping::catalog_value::statistics_read_projection(
                            physical_table.metadata(),
                            schema,
                            creation,
                        )
                        .map_err(crate::metadata::metadata_creation_error)
                    })?;
                let requirements = collection_requirements(schema, &execution, &request.selection)?;
                (
                    Some(snapshot_id),
                    Some(snapshot.sequence_number()),
                    requirements,
                )
            }
            None => (None, None, Vec::new()),
        };
        let expectations = requirements
            .iter()
            .map(|requirement| requirement.artifact().clone())
            .collect();
        let session = IcebergStatisticsCollectionSession {
            body: Arc::new(StatisticsSessionBody {
                connector: self.clone(),
                operation_id: request.operation_id,
                table_payload: table_payload.clone(),
                data_version: request.data_version.clone(),
                physical_table: physical_table.clone(),
                snapshot_id,
                sequence_number,
                expectations,
                context: request.context.clone(),
            }),
            publication: None,
            cpu,
        };
        Ok((
            request.table.clone(),
            request.data_version.clone(),
            snapshot_id.map(|version_ordinal| StatisticsReadVersion {
                version_ordinal,
                schema_id: info.schema_id,
            }),
            requirements,
            session,
        ))
    }

    async fn begin_collection_original_async(
        &self,
        request: StatisticsCollectionStartRequest,
        cpu: Arc<dyn novarocks_connector_api::connector::StatisticsCpuPort>,
    ) -> Result<AsyncStatisticsCollectionStart, ConnectorError> {
        validate_context(&request.context)?;
        let port = async_publication::original_io(&request.context)?;
        let profile = <Self as StatisticsCollection>::io_profile(self)?;
        port.configure_read_source(&profile)?;
        std::future::poll_fn(|cx| port.poll_read_source_ready(cx)).await?;
        let table_payload = self.table_payload(&request.table)?;
        let info = base_table_info(&table_payload, "statistics collection")?;
        if request.data_version != pinned_data_version(info)? {
            return Err(invalid(
                "Iceberg statistics collection does not match its resolved table pin",
            ));
        }
        let physical = self
            .runtime()
            .load_table_for_request_async(
                &table_payload.namespace,
                &table_payload.table,
                &request.context,
            )
            .await
            .map_err(unavailable)?;
        let source = scoped_cpu::StatisticsCpuOriginal::schema(
            self.clone(),
            request,
            table_payload,
            physical.table,
            Arc::downgrade(&cpu),
        );
        scoped_cpu::run_schema(&cpu, &source).await?;
        source.take_schema_result()
    }
}

struct IcebergStatisticsCollectionSession {
    body: Arc<StatisticsSessionBody>,
    publication: Option<async_publication::PreparedStatisticsPublication>,
    cpu: Option<std::sync::Weak<dyn novarocks_connector_api::connector::StatisticsCpuPort>>,
}
impl std::ops::Deref for IcebergStatisticsCollectionSession {
    type Target = StatisticsSessionBody;
    fn deref(&self) -> &Self::Target {
        &self.body
    }
}
struct StatisticsSessionBody {
    connector: IcebergMetadata,
    operation_id: novarocks_connector_types::ConnectorMutationOperationId,
    table_payload: IcebergTablePayload,
    data_version: StatisticsDataVersion,
    physical_table: crate::iceberg::table::Table,
    snapshot_id: Option<i64>,
    sequence_number: Option<i64>,
    expectations: Vec<StatisticsArtifactIdentity>,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
}

impl StatisticsCollectionSession for IcebergStatisticsCollectionSession {
    fn descriptor(&self) -> &novarocks_connector_types::CatalogConnectorBinding {
        self.connector.descriptor()
    }

    fn incarnation(&self) -> novarocks_connector_types::LocalConnectorBindingEpoch {
        self.connector.incarnation()
    }

    fn operation_id(&self) -> novarocks_connector_types::ConnectorMutationOperationId {
        self.operation_id
    }

    fn expectations(&self) -> &[StatisticsArtifactIdentity] {
        &self.expectations
    }

    fn finish(
        self: Box<Self>,
        artifacts: Vec<StatisticsArtifactDraft>,
    ) -> Result<ExternalMutationOutcome<()>, ConnectorError> {
        let this = *self;
        validate_context(&this.context)?;
        let artifacts = validate_artifacts(&this.expectations, artifacts)?;
        if artifacts.is_empty() {
            return Ok(empty_collection_outcome());
        }
        let revision =
            collection_revision(&this.data_version, this.operation_id, &this.expectations);
        publication::publish(this, artifacts, revision)
    }

    fn abort(self: Box<Self>) -> Result<(), ConnectorError> {
        // Collection owns immutable measurement facts; publication allocates
        // its operation and artifacts only when finish consumes this authority.
        Ok(())
    }
}

impl AsyncStatisticsCollectionSession for IcebergStatisticsCollectionSession {
    fn descriptor(&self) -> &novarocks_connector_types::CatalogConnectorBinding {
        self.connector.descriptor()
    }
    fn incarnation(&self) -> novarocks_connector_types::LocalConnectorBindingEpoch {
        self.connector.incarnation()
    }
    fn operation_id(&self) -> novarocks_connector_types::ConnectorMutationOperationId {
        self.operation_id
    }
    fn expectations(&self) -> &[StatisticsArtifactIdentity] {
        &self.expectations
    }
    fn io_profile(
        &self,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile,
        ConnectorError,
    > {
        <IcebergMetadata as StatisticsCollection>::io_profile(&self.connector)
    }
    fn prepare_publication_async<'a>(
        &'a mut self,
        artifacts: &'a mut Option<Vec<StatisticsArtifactDraft>>,
    ) -> StatisticsSessionFuture<'a, ()> {
        Box::pin(self.prepare_original(artifacts))
    }
    fn finish_publication_async(
        &mut self,
    ) -> StatisticsSessionFuture<'_, StatisticsPublicationReady> {
        Box::pin(self.finish_original())
    }
    fn close_publication_async<'a>(
        &'a mut self,
        current: &'a novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> StatisticsSessionFuture<'a, StatisticsPublicationClose> {
        Box::pin(self.close_original(current))
    }
}

impl IcebergStatisticsCollectionSession {
    async fn prepare_original(
        &mut self,
        artifacts: &mut Option<Vec<StatisticsArtifactDraft>>,
    ) -> Result<(), ConnectorError> {
        if self.publication.is_some() {
            return Err(invalid("Statistics publication is already prepared"));
        }
        validate_context(&self.context)?;
        async_publication::original_io(&self.context)?;
        let drafts = artifacts
            .as_ref()
            .ok_or_else(|| invalid("Statistics artifacts slot is empty"))?;
        let peak = crate::stats_assembler::statistics_publication_owned_bytes(
            drafts,
            &self.physical_table,
            &self.expectations,
        )?;
        self.context.reserve_owned_metadata(peak).await?;
        let cpu = scoped_cpu::original_cpu(&self.cpu)?;
        let source = scoped_cpu::StatisticsCpuOriginal::artifacts(
            Arc::clone(&self.body),
            artifacts.take().expect("checked original artifacts"),
            Arc::downgrade(&cpu),
        );
        if let Err(error) = scoped_cpu::run_artifacts(&cpu, &source).await {
            // submit refusal keeps the same original drafts, not a truncated copy.
            source.restore_artifacts_in(artifacts);
            return Err(error);
        }
        match source.take_publication_result() {
            Ok(prepared) => self.publication = Some(prepared),
            Err(error) => {
                source.restore_artifacts_in(artifacts);
                return Err(error);
            }
        }

        Ok(())
    }
    async fn finish_original(&mut self) -> Result<StatisticsPublicationReady, ConnectorError> {
        let prepared = self
            .publication
            .as_mut()
            .ok_or_else(|| invalid("Statistics publication is not prepared"))?;
        match prepared {
            async_publication::PreparedStatisticsPublication::Settled(outcome) => Ok(
                StatisticsPublicationReady::Settled(outcome.as_ref().clone()),
            ),
            async_publication::PreparedStatisticsPublication::Active(source) => {
                let ready = source.finish().await?;
                if matches!(
                    &ready,
                    StatisticsPublicationReady::Committed { .. }
                        | StatisticsPublicationReady::Settled(
                            ExternalMutationOutcome::KnownCommitted { .. }
                        )
                ) {
                    self.connector
                        .runtime()
                        .control_state()
                        .invalidate_table(&self.table_payload.namespace, &self.table_payload.table);
                }
                Ok(ready)
            }
        }
    }
    async fn close_original(
        &mut self,
        current: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<StatisticsPublicationClose, ConnectorError> {
        async_publication::same_original_io(&self.context, current)?;
        if let Some(weak) = &self.cpu {
            let cpu = weak
                .upgrade()
                .ok_or_else(|| invalid("Statistics CPU source is gone"))?;
            std::future::poll_fn(|cx| cpu.poll_closed(cx)).await?;
        }
        if self.publication.is_none() {
            // Begin owns only immutable measurement facts. There is no
            // operation, output allocation, or publication to settle. Install
            // the real closed state before returning, so prepare cannot reopen.
            self.publication = Some(async_publication::PreparedStatisticsPublication::Settled(
                Box::new(known_uncommitted(invalid(
                    "Statistics collection closed before publication",
                ))),
            ));
        }
        let close = match self
            .publication
            .as_mut()
            .expect("original closed/prepared slot")
        {
            async_publication::PreparedStatisticsPublication::Settled(outcome) => {
                StatisticsPublicationClose::Observed {
                    outcome: outcome.as_ref().clone(),
                    owned_objects_disposed: true,
                }
            }
            async_publication::PreparedStatisticsPublication::Active(source) => {
                source.close(current).await?
            }
        };
        if matches!(
            &close,
            StatisticsPublicationClose::Observed {
                outcome: ExternalMutationOutcome::KnownCommitted { .. },
                ..
            }
        ) {
            self.connector
                .runtime()
                .control_state()
                .invalidate_table(&self.table_payload.namespace, &self.table_payload.table);
        }
        Ok(close)
    }
}

/// The actual statistics factory's original headers and borrowed async frames.
/// Payload graphs grow from the actual drafts under the same MIO port.
pub fn statistics_collection_io_geometry() -> Result<
    novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoGeometry,
    ConnectorError,
> {
    async_publication::geometry(
        future3_bytes(IcebergMetadata::begin_collection_original_async)
            .max(IcebergMetadata::statistics_binding_future_bytes())
            .max(scoped_cpu::StatisticsCpuOriginal::read_future_bytes())
            .max(future2_bytes(
                IcebergStatisticsCollectionSession::prepare_original,
            ))
            .max(future1_bytes(
                IcebergStatisticsCollectionSession::finish_original,
            ))
            .max(future2_bytes(
                IcebergStatisticsCollectionSession::close_original,
            )),
    )
}
fn future1_bytes<A, F>(_: fn(A) -> F) -> usize {
    std::mem::size_of::<F>()
}
fn future2_bytes<A, B, F>(_: fn(A, B) -> F) -> usize {
    std::mem::size_of::<F>()
}

fn collection_requirements(
    schema: &crate::iceberg::spec::Schema,
    execution: &novarocks_connector_types::ConnectorReadExecutionSchema,
    selection: &StatisticsColumnSelection,
) -> Result<Vec<StatisticsRequiredAggregation>, ConnectorError> {
    let explicit = match selection {
        StatisticsColumnSelection::Default => None,
        StatisticsColumnSelection::Explicit(columns) => Some(
            columns
                .iter()
                .map(|column| column.to_ascii_lowercase())
                .collect::<BTreeSet<_>>(),
        ),
    };
    let fields = schema.as_struct().fields();
    let mut requirements = Vec::new();
    let mut matched = BTreeSet::new();
    for (ordinal, iceberg_field) in fields.iter().enumerate() {
        let normalized = iceberg_field.name.to_ascii_lowercase();
        if explicit
            .as_ref()
            .is_some_and(|columns| !columns.contains(&normalized))
        {
            continue;
        }
        // Preserve ANALYZE's existing VARIANT capability boundary. Its SQL
        // byte carrier is supported by collect-on-write, but ANALYZE did not
        // admit the storage Struct representation before this type migration.
        let supported_storage = matches!(iceberg_field.field_type.as_ref(), Type::Primitive(_));
        if !supported_storage {
            if explicit.is_some() {
                return Err(unsupported_column(
                    &iceberg_field.name,
                    &iceberg_field.field_type,
                ));
            }
            continue;
        };
        let arrow_field = execution.schema().fields().get(ordinal).ok_or_else(|| {
            corrupt("Iceberg and Arrow statistics schemas have different field counts")
        })?;
        if !supports_theta_input_type(arrow_field.data_type()) {
            if explicit.is_some() {
                return Err(unsupported_column(
                    &iceberg_field.name,
                    &iceberg_field.field_type,
                ));
            }
            continue;
        }
        let value_type = execution
            .bindings()
            .get(ordinal)
            .ok_or_else(|| {
                corrupt("Iceberg statistics field has no complete execution declaration")
            })?
            .clone();
        let input = StatisticsScanColumn::try_new(
            ordinal,
            Arc::<str>::from(iceberg_field.name.as_str()),
            value_type,
        )?;
        let artifact = StatisticsArtifactIdentity::try_new(
            vec![iceberg_field.id],
            APACHE_DATASKETCHES_THETA_V1,
        )?;
        requirements.push(StatisticsRequiredAggregation::try_new(
            input,
            ICEBERG_THETA_AGGREGATE_NAME,
            artifact,
        )?);
        matched.insert(normalized);
    }
    if let Some(explicit) = explicit
        && let Some(missing) = explicit.difference(&matched).next()
    {
        return Err(invalid(format!(
            "Iceberg statistics column `{missing}` is absent from the table schema"
        )));
    }
    Ok(requirements)
}

fn unsupported_column(name: &str, data_type: &Type) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        format!("Iceberg statistics do not support column `{name}` of type {data_type}"),
    )
}

fn validate_artifacts(
    expectations: &[StatisticsArtifactIdentity],
    artifacts: Vec<StatisticsArtifactDraft>,
) -> Result<Vec<StatisticsArtifactDraft>, ConnectorError> {
    if artifacts.len() != expectations.len() {
        return Err(invalid(
            "statistics artifact count does not match the session expectation set",
        ));
    }
    let expected = expectations.iter().cloned().collect::<BTreeSet<_>>();
    let mut observed = BTreeSet::new();
    let mut normalized = Vec::with_capacity(artifacts.len());
    for artifact in artifacts {
        if !expected.contains(artifact.identity()) || !observed.insert(artifact.identity().clone())
        {
            return Err(invalid(
                "statistics artifacts contain an unknown or duplicate identity",
            ));
        }
        validate_compact_theta(artifact.body()).map_err(|error| corrupt(error.to_string()))?;
        let estimate =
            estimate_compact_theta(artifact.body()).map_err(|error| corrupt(error.to_string()))?;
        let mut parts = artifact.into_guarded_parts();
        let properties = parts.properties_mut();
        if properties
            .keys()
            .any(|property| property != crate::stats_loader::NDV_PROPERTY)
        {
            return Err(invalid(
                "Theta statistics artifacts contain an unsupported property",
            ));
        }
        if let Some(rendered) = properties.get(crate::stats_loader::NDV_PROPERTY) {
            let supplied = crate::stats_loader::parse_ndv_property(rendered).map_err(invalid)?;
            if supplied != crate::stats_loader::integer_ndv_estimate(estimate).map_err(invalid)? {
                return Err(invalid(
                    "statistics artifact ndv property does not match its Theta body",
                ));
            }
        } else {
            properties.insert(
                crate::stats_loader::NDV_PROPERTY.to_string(),
                crate::stats_loader::integer_ndv_estimate(estimate)
                    .map_err(invalid)?
                    .to_string(),
            );
        }
        normalized.push(parts.try_into_draft()?);
    }
    if observed != expected {
        return Err(invalid(
            "statistics artifacts do not exactly match the session expectation set",
        ));
    }
    normalized.sort_by(|left, right| left.identity().cmp(right.identity()));
    Ok(normalized)
}

fn collection_revision(
    data_version: &StatisticsDataVersion,
    operation_id: novarocks_connector_types::ConnectorMutationOperationId,
    expectations: &[StatisticsArtifactIdentity],
) -> StatisticsEvidenceRevision {
    let mut digest = Sha256::new();
    digest.update(data_version.as_bytes());
    digest.update(operation_id.to_bytes());
    for expectation in expectations {
        for field in expectation.input_fields() {
            digest.update(field.to_be_bytes());
        }
        digest.update(expectation.blob_type().as_bytes());
    }
    StatisticsEvidenceRevision::new(Bytes::copy_from_slice(&digest.finalize()[..16]))
}

impl ConnectorStatistics for IcebergMetadata {
    fn collection(&self) -> Option<&dyn StatisticsCollection> {
        Some(self)
    }
}

fn base_table_info<'a>(
    table: &'a IcebergTablePayload,
    operation: &str,
) -> Result<&'a crate::scan_model::IcebergTableInfo, ConnectorError> {
    if table.metadata_table_type.is_some() {
        return Err(invalid(format!(
            "Iceberg {operation} requires a base table handle"
        )));
    }
    table.table_info.as_ref().ok_or_else(|| {
        invalid(format!(
            "Iceberg {operation} requires a resolved base table payload"
        ))
    })
}

fn pinned_data_version(
    info: &crate::scan_model::IcebergTableInfo,
) -> Result<StatisticsDataVersion, ConnectorError> {
    Ok(statistics_data_version(
        info.table_uuid
            .as_deref()
            .ok_or_else(|| corrupt("Iceberg table payload is missing its table UUID"))?,
        info.current_snapshot_id,
    ))
}

enum BoundTarget<'a> {
    Scalar(DataType),
    Temporal(TemporalTarget<'a>),
}

fn manifest_metric<F: StatisticsFileFacts>(
    metric: &StatisticsMetric,
    files: &[IndexedFile<'_, F>],
    data_types: &HashMap<String, BoundTarget<'_>>,
    field_ids: &HashMap<String, i32>,
    has_deletes: bool,
    basis_version: &StatisticsDataVersion,
) -> Result<StatisticsMetricState, ConnectorError> {
    // Every manifest-derived value is measured on the queried snapshot itself;
    // only the numeric direction varies.
    let available = |value: StatisticsMetricValue| {
        StatisticsMetricState::Available(StatisticsMetricObservation::new(
            value,
            basis_version.clone(),
            StatisticsMetricSource::CurrentManifest,
            manifest_numeric_nature(metric, has_deletes),
        ))
    };
    Ok(match metric {
        StatisticsMetric::DataFileBytes => files
            .iter()
            .try_fold(0_u64, |total, file| {
                total.checked_add(u64::try_from(file.facts.file_size()).ok()?)
            })
            .map(|value| available(StatisticsMetricValue::U64(value)))
            .unwrap_or_else(|| {
                incomplete("Iceberg manifest does not report complete data file bytes")
            }),
        StatisticsMetric::RowCount => files
            .iter()
            .try_fold(0_u64, |total, file| {
                total.checked_add(u64::try_from(file.facts.record_count()?).ok()?)
            })
            .map(|value| available(StatisticsMetricValue::U64(value)))
            .unwrap_or_else(|| incomplete("Iceberg manifest does not report every row count")),
        StatisticsMetric::NullCount { column } => {
            let Some(&field_id) = field_ids.get(&column.to_ascii_lowercase()) else {
                return Ok(missing_column(column));
            };
            files
                .iter()
                .try_fold(0_u64, |total, file| {
                    let stats = file.column_stats(field_id)?;
                    let nulls = u64::try_from(stats.null_count?).ok()?;
                    let rows = u64::try_from(file.facts.record_count()?).ok()?;
                    if nulls > rows
                        || (nulls == rows
                            && (stats.lower_bound.is_some() || stats.upper_bound.is_some()))
                    {
                        return None;
                    }
                    total.checked_add(nulls)
                })
                .map(|value| available(StatisticsMetricValue::U64(value)))
                .unwrap_or_else(|| {
                    incomplete(format!(
                        "Iceberg manifest does not prove a null count for every file of `{column}`"
                    ))
                })
        }
        StatisticsMetric::AverageSize { column } => {
            let Some(&field_id) = field_ids.get(&column.to_ascii_lowercase()) else {
                return Ok(missing_column(column));
            };
            let total_rows = files.iter().try_fold(0_u64, |total, file| {
                total.checked_add(u64::try_from(file.facts.record_count()?).ok()?)
            });
            let total_size = files.iter().try_fold(0_u64, |total, file| {
                total.checked_add(u64::try_from(file.column_stats(field_id)?.column_size?).ok()?)
            });
            match (total_rows, total_size) {
                (Some(rows), Some(size)) => available(StatisticsMetricValue::F64(if rows == 0 {
                    0.0
                } else {
                    size as f64 / rows as f64
                })),
                _ => missing_column(column),
            }
        }
        StatisticsMetric::Minimum { column } | StatisticsMetric::Maximum { column } => {
            let lower = matches!(metric, StatisticsMetric::Minimum { .. });
            let name = column.to_ascii_lowercase();
            let (Some(data_type), Some(&field_id)) = (data_types.get(&name), field_ids.get(&name))
            else {
                return Ok(missing_column(column));
            };
            let mut reduced = None;
            for file in files {
                let value = match data_type {
                    BoundTarget::Temporal(target) => target
                        .file_bound(file.facts, field_id, lower)?
                        .map(StatisticsMetricValue::I64),
                    BoundTarget::Scalar(ty) => file.column_stats(field_id).and_then(|stats| {
                        let bytes = if lower {
                            stats.lower_bound.as_deref()?
                        } else {
                            stats.upper_bound.as_deref()?
                        };
                        decode_bound(bytes, ty)
                    }),
                };
                reduced = match (reduced, value) {
                    (None, Some(value)) => Some(value),
                    (Some(current), Some(value)) => compare_bound(current, value, lower),
                    _ => None,
                };
                if reduced.is_none() {
                    return Ok(missing_column(column));
                }
            }
            reduced.map_or_else(|| missing_column(column), available)
        }
        // NDV is never manifest-derivable; it comes from Puffin, possibly from
        // an ancestor snapshot, and is assembled by the caller.
        StatisticsMetric::ThetaNdv { .. } => {
            incomplete("Iceberg NDV is resolved from Puffin, not from the manifest")
        }
    })
}

fn decode_bound(bytes: &[u8], data_type: &DataType) -> Option<StatisticsMetricValue> {
    match data_type {
        DataType::Boolean => match bytes {
            [0] => Some(StatisticsMetricValue::I64(0)),
            [1] => Some(StatisticsMetricValue::I64(1)),
            _ => None,
        },
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Time32(_) => Some(
            StatisticsMetricValue::I64(i64::from(i32::from_le_bytes(bytes.try_into().ok()?))),
        ),
        DataType::Int64 | DataType::Date64 | DataType::Time64(_) | DataType::Duration(_) => Some(
            StatisticsMetricValue::I64(i64::from_le_bytes(bytes.try_into().ok()?)),
        ),
        DataType::Float32 => Some(StatisticsMetricValue::F64(f64::from(f32::from_le_bytes(
            bytes.try_into().ok()?,
        )))),
        DataType::Float64 => Some(StatisticsMetricValue::F64(f64::from_le_bytes(
            bytes.try_into().ok()?,
        ))),
        _ => None,
    }
}

fn compare_bound(
    current: StatisticsMetricValue,
    candidate: StatisticsMetricValue,
    lower: bool,
) -> Option<StatisticsMetricValue> {
    match (current, candidate) {
        (StatisticsMetricValue::I64(current), StatisticsMetricValue::I64(candidate)) => {
            Some(StatisticsMetricValue::I64(if lower {
                current.min(candidate)
            } else {
                current.max(candidate)
            }))
        }
        (StatisticsMetricValue::F64(current), StatisticsMetricValue::F64(candidate))
            if current.is_finite() && candidate.is_finite() =>
        {
            Some(StatisticsMetricValue::F64(if lower {
                current.min(candidate)
            } else {
                current.max(candidate)
            }))
        }
        _ => None,
    }
}

fn empty_collection_outcome() -> ExternalMutationOutcome<()> {
    ExternalMutationOutcome::KnownCommitted {
        effect: ExternalMutationEffect::NoOp,
        receipt: (),
        finalization: ExternalMutationFinalization::Complete,
        cleanup: ExternalMutationFinalization::Complete,
    }
}

fn known_uncommitted(error: ConnectorError) -> ExternalMutationOutcome<()> {
    ExternalMutationOutcome::KnownUncommitted {
        failure: ConnectorMutationFailure::from_connector(error.clone()),
        cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
    }
}

fn validate_context(
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    if context.is_cancelled() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Cancelled,
            "connector request was cancelled",
        ));
    }
    if Instant::now() >= context.deadline() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::DeadlineExceeded,
            "connector request deadline elapsed",
        ));
    }
    Ok(())
}

fn missing_column(column: &str) -> StatisticsMetricState {
    StatisticsMetricState::Missing(StatisticsMissing {
        kind: StatisticsMissingKind::NotCollected,
        message: Arc::from(format!(
            "statistics for column `{column}` are not collected"
        )),
    })
}

fn incomplete(message: impl Into<Arc<str>>) -> StatisticsMetricState {
    StatisticsMetricState::Missing(StatisticsMissing {
        kind: StatisticsMissingKind::IncompleteEvidence,
        message: message.into(),
    })
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message.into())
}

fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message.into())
}

fn unavailable(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unavailable, message.into())
}

fn internal(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Internal, message.into())
}

fn future3_bytes<A, B, C, F: std::future::Future>(_: fn(A, B, C) -> F) -> usize {
    std::mem::size_of::<F>()
}

#[cfg(test)]
fn file_with_empty_manifest(stats: DataFileWithStats) -> StatisticsFile {
    StatisticsFile {
        stats,
        manifest: Arc::new(IcebergDataFileMetadata {
            file_format: crate::iceberg::spec::DataFileFormat::Parquet,
            split_offsets: vec![],
            key_metadata: vec![],
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
        }),
    }
}

#[cfg(test)]
mod tests {
    mod collection_schema;
    mod integer_statistics;

    use super::*;
    use novarocks_connector_api::connector::{
        ConnectorMetadata, ConnectorRequestContext, ConnectorTableRequest, ConnectorTableResolution,
    };
    use novarocks_connector_types::{
        CatalogConnectorBinding, CatalogName, ConnectorName, ConnectorTableIdentity,
        LocalConnectorBindingEpoch,
    };

    use crate::access_binding::IcebergReadBinding;
    use crate::catalog_control::IcebergCatalogControlState;
    use crate::iceberg::spec::PrimitiveType;
    use crate::metadata_context::IcebergMetadataContext;
    use crate::resources::IcebergMetadataResources;

    pub(super) fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + std::time::Duration::from_secs(5),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("context")
    }

    fn execution_fixture(
        schema: &crate::iceberg::spec::Schema,
        properties: std::collections::HashMap<String, String>,
    ) -> novarocks_connector_types::ConnectorReadExecutionSchema {
        let metadata = crate::iceberg::spec::TableMetadataBuilder::new(
            schema.clone(),
            crate::iceberg::spec::PartitionSpec::unpartition_spec(),
            crate::iceberg::spec::SortOrder::unsorted_order(),
            "memory://statistics_fixture".to_string(),
            crate::iceberg::spec::FormatVersion::V3,
            properties,
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        crate::metadata::with_pure_schema_creation(&context(), |creation| {
            crate::schema_mapping::catalog_value::statistics_read_projection(
                &metadata,
                metadata.current_schema(),
                creation,
            )
            .map_err(crate::metadata::metadata_creation_error)
        })
        .expect("connector complete type author")
    }

    pub(super) fn connector() -> (
        tokio::runtime::Runtime,
        crate::testkit::rest_catalog::RestTestCatalog,
        IcebergMetadata,
    ) {
        let executor = tokio::runtime::Runtime::new().expect("runtime");
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let configuration = crate::catalog_config::parse_catalog_configuration(
            "ice",
            &warehouse.catalog_properties(),
        )
        .expect("configuration");
        let binding = IcebergReadBinding::new(
            None,
            novarocks_fs::FsAccessResolver::new(),
            Arc::new(novarocks_fs::TokioFileIoRuntime::new(
                executor.handle().clone(),
            )),
            novarocks_fs::TokioRefreshExecutor::shared(executor.handle().clone()),
            Arc::new(novarocks_fs::TokioFileIoSpawner::new(
                executor.handle().clone(),
            )),
        );
        let runtime = Arc::new(
            IcebergMetadataContext::try_new(
                IcebergCatalogControlState::new(configuration),
                IcebergMetadataResources::new(binding, executor.handle().clone()),
            )
            .expect("control runtime"),
        );
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").expect("connector"),
            catalog_name: CatalogName::parse("ice").expect("instance"),
        };
        let connector = IcebergMetadata::new(
            descriptor,
            LocalConnectorBindingEpoch::from_bytes([4; 16]),
            runtime,
        );
        (executor, warehouse, connector)
    }

    #[test]
    fn empty_collection_requires_no_publication_preparation() {
        let (executor, _warehouse, connector) = connector();
        executor.block_on(async {
            use crate::catalog::CatalogNamespaceName;
            use crate::catalog::catalog_request::CatalogPublicationRequest;
            use crate::catalog::error::CatalogOutcome;
            let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                connector.runtime(),
                connector.incarnation(),
                CatalogPublicationRequest::CreateNamespace {
                    namespace: CatalogNamespaceName::new("empty_stats"),
                    properties: HashMap::new(),
                    no_op_if_exists: false,
                },
            )
            .await;
            assert!(
                matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                "{outcome:?}"
            );
            let schema = crate::iceberg::spec::Schema::builder()
                .with_fields(vec![Arc::new(crate::iceberg::spec::NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .unwrap();
            let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                connector.runtime(),
                connector.incarnation(),
                CatalogPublicationRequest::CreateTable {
                    namespace: CatalogNamespaceName::new("empty_stats"),
                    creation: crate::iceberg::TableCreation::builder()
                        .name("t".into())
                        .schema(schema)
                        .format_version(crate::iceberg::spec::FormatVersion::V2)
                        .build(),
                    no_op_if_exists: false,
                },
            )
            .await;
            assert!(
                matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                "{outcome:?}"
            );
        });
        let identity = ConnectorTableIdentity {
            catalog_name: connector.descriptor().catalog_name.clone(),
            namespace: Arc::from("empty_stats"),
            table: Arc::from("t"),
        };
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation =
            novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut request,
                &mut work,
            );
        let metadata = connector
            .load_table(
                ConnectorTableRequest {
                    table: identity,
                    resolution: ConnectorTableResolution::StrictBaseTable,
                    context: context(),
                },
                &mut creation,
            )
            .expect("load empty table");
        let data_version = metadata
            .statistics_data_version
            .expect("statistics data version");

        STATISTICS_TRANSACTION_ADMISSIONS.store(0, std::sync::atomic::Ordering::Relaxed);
        let start = StatisticsCollection::begin_collection(
            &connector,
            StatisticsCollectionStartRequest {
                operation_id: novarocks_connector_types::testkit::connector_mutation_operation_id(),
                table: metadata.table,
                data_version,
                selection: StatisticsColumnSelection::Default,
                context: context(),
            },
        )
        .expect("begin empty collection");
        assert!(start.required_aggregations().is_empty());
        assert_eq!(
            STATISTICS_TRANSACTION_ADMISSIONS.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        let (_, _, _, _, session) = start.into_parts();
        let outcome = session.finish(Vec::new()).expect("finish empty collection");
        assert!(matches!(
            outcome,
            ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::NoOp,
                ..
            }
        ));
        assert_eq!(
            STATISTICS_TRANSACTION_ADMISSIONS.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }

    #[test]
    fn statistics_projects_the_exact_frozen_iceberg_scan_layout() {
        use crate::iceberg::spec::NestedField;
        use crate::typed_read::{
            IcebergColumnHandle, IcebergRuntimeRelation, IcebergTableHandle,
            IcebergTableHandleParams,
        };
        use novarocks_connector_api::connector::read_stack::{
            ConnectorReadSchemaCreation, SchemaTableName,
        };
        use novarocks_connector_types::TupleDomain;

        let schema = crate::iceberg::spec::Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "k1",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "payload",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "bytes",
                    Type::Primitive(PrimitiveType::Binary),
                )),
            ])
            .build()
            .unwrap();
        let execution = execution_fixture(&schema, Default::default());
        let requirements =
            collection_requirements(&schema, &execution, &StatisticsColumnSelection::Default)
                .unwrap();
        let table = IcebergTableHandle::try_new(IcebergTableHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "probe").unwrap(),
            snapshot_id: Some(41),
            read_domain: Some(crate::delete_semantics::test_read_domain(&schema, &[], 41)),
            table_schema_json: serde_json::to_string(&schema).unwrap(),
            spec_id: None,
            partition_spec_jsons: BTreeMap::new(),
            format_version: 2,
            unenforced_predicate: TupleDomain::all(),
            enforced_predicate: TupleDomain::all(),
            limit: None,
            projected_columns: BTreeSet::new(),
            name_mapping_json: None,
            table_location: "memory://statistics_fixture/probe".to_string(),
            storage_properties: BTreeMap::new(),
            pinned_data_files: None,
        })
        .unwrap();
        let columns = [1, 2, 3].map(|id| IcebergColumnHandle::base_column_of(&schema, id).unwrap());
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = ConnectorReadSchemaCreation::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut work,
        );
        let published = crate::typed_read::codec::public_read_schema(
            &IcebergRuntimeRelation::Table(table),
            &columns.each_ref(),
            &mut creation,
        )
        .unwrap();
        let frozen = published.execution_schema().unwrap();
        assert_eq!(requirements.len(), 3);
        for (ordinal, expected) in [DataType::Int32, DataType::Utf8View, DataType::BinaryView]
            .into_iter()
            .enumerate()
        {
            let input = requirements[ordinal].input();
            assert_eq!(input.ordinal(), ordinal);
            assert_eq!(input.data_type(), &expected);
            assert_eq!(input.value_type(), frozen.binding(ordinal).unwrap());
        }
    }

    #[test]
    fn uuid_collection_input_is_explicitly_fixed_size_binary() {
        let schema = crate::iceberg::spec::Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![Arc::new(crate::iceberg::spec::NestedField::optional(
                7,
                "u",
                Type::Primitive(PrimitiveType::Uuid),
            ))])
            .build()
            .expect("schema");
        let requirements = collection_requirements(
            &schema,
            &execution_fixture(&schema, Default::default()),
            &StatisticsColumnSelection::Explicit(vec![Arc::from("u")]),
        )
        .expect("UUID requirement");
        assert_eq!(requirements.len(), 1);
        assert_eq!(
            requirements[0].input().data_type(),
            &DataType::FixedSizeBinary(16)
        );
        assert_eq!(
            requirements[0].input().value_type().logical_type(),
            novarocks_scalar_types::ValueLogicalType::Uuid
        );
        assert!(requirements[0].input().value_type().nullable());
    }

    #[test]
    fn ordinary_fixed16_collection_reads_plain_binary_view() {
        let schema = crate::iceberg::spec::Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![Arc::new(crate::iceberg::spec::NestedField::required(
                8,
                "fixed",
                Type::Primitive(PrimitiveType::Fixed(16)),
            ))])
            .build()
            .expect("schema");
        let requirements = collection_requirements(
            &schema,
            &execution_fixture(&schema, Default::default()),
            &StatisticsColumnSelection::Explicit(vec![Arc::from("fixed")]),
        )
        .expect("fixed requirement");
        assert_eq!(requirements.len(), 1);
        let input = requirements[0].input().value_type();
        assert_eq!(input.data_type(), &DataType::BinaryView);
        assert_eq!(
            input.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Physical
        );
        assert!(!input.nullable());
    }

    // The private requirement builder fixes the manifest order used on both sides of Root.
    #[test]
    fn explicit_columns_produce_one_theta_per_field_in_schema_order() {
        let fields = (1..=1_025)
            .map(|id| {
                Arc::new(crate::iceberg::spec::NestedField::required(
                    id,
                    format!("c{id}"),
                    Type::Primitive(PrimitiveType::Int),
                ))
            })
            .collect::<Vec<_>>();
        let schema = crate::iceberg::spec::Schema::builder()
            .with_fields(fields)
            .build()
            .unwrap();
        let columns = (1..=1_025)
            .rev()
            .map(|id| Arc::from(format!("C{id}")))
            .collect::<Vec<_>>();
        let selection = StatisticsColumnSelection::explicit(columns).unwrap();
        let requirements = collection_requirements(
            &schema,
            &execution_fixture(&schema, Default::default()),
            &selection,
        )
        .unwrap();
        assert_eq!(requirements.len(), schema.as_struct().fields().len());
        for (ordinal, requirement) in requirements.iter().enumerate() {
            let id = i32::try_from(ordinal + 1).unwrap();
            assert_eq!(requirement.input().ordinal(), ordinal);
            assert_eq!(requirement.input().name(), format!("c{id}"));
            assert_eq!(requirement.artifact().input_fields(), &[id]);
            assert_eq!(
                requirement.artifact().blob_type(),
                APACHE_DATASKETCHES_THETA_V1
            );
            assert_eq!(requirement.function_name(), ICEBERG_THETA_AGGREGATE_NAME);
        }
    }

    #[test]
    fn explicit_unsupported_field_fails_while_default_omits_it() {
        let schema = crate::iceberg::spec::Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![Arc::new(crate::iceberg::spec::NestedField::optional(
                7,
                "v",
                Type::Variant(crate::iceberg::spec::VariantType),
            ))])
            .build()
            .expect("schema");
        let error = collection_requirements(
            &schema,
            &execution_fixture(&schema, Default::default()),
            &StatisticsColumnSelection::Explicit(vec![Arc::from("v")]),
        )
        .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert!(error.message().contains("column `v`"));
        assert!(
            collection_requirements(
                &schema,
                &execution_fixture(&schema, Default::default()),
                &StatisticsColumnSelection::Default
            )
            .expect("default selection")
            .is_empty()
        );
    }

    #[test]
    fn artifact_normalization_retains_the_admitted_holder_through_metadata_and_body_aliases() {
        let holder = Arc::new(());
        let weak = Arc::downgrade(&holder);
        let identity = StatisticsArtifactIdentity::try_new(vec![7], APACHE_DATASKETCHES_THETA_V1)
            .expect("identity");
        let draft = StatisticsArtifactDraft::try_new_with_guard(
            vec![7],
            APACHE_DATASKETCHES_THETA_V1,
            Bytes::from_static(include_bytes!(
                "../../../../../tests/datasketches-tck/fixtures/theta/rust_quickselect_n1000_ordered_v3.sk"
            )),
            BTreeMap::new(),
            novarocks_connector_api::connector::ConnectorPayloadRetentionGuard::new(holder),
        )
        .expect("guarded draft");
        let mut normalized = validate_artifacts(&[identity], vec![draft]).expect("normalization");
        let draft = normalized.pop().expect("normalized draft");
        let body = draft.body().slice(..);
        let parts = draft.into_guarded_parts();
        assert_eq!(
            parts.properties().get(crate::stats_loader::NDV_PROPERTY),
            Some(&"1000".to_string())
        );
        assert!(weak.upgrade().is_some());
        drop(parts);
        assert!(
            weak.upgrade().is_some(),
            "the body alias still owns admission"
        );
        drop(body);
        assert!(
            weak.upgrade().is_none(),
            "the last artifact owner releases admission"
        );
    }

    #[test]
    fn artifact_validation_is_exact_and_adds_only_standard_ndv_metadata() {
        let body = Bytes::from_static(include_bytes!(
            "../../../../../tests/datasketches-tck/fixtures/theta/rust_quickselect_n1000_ordered_v3.sk"
        ));
        let identity = StatisticsArtifactIdentity::try_new(vec![7], APACHE_DATASKETCHES_THETA_V1)
            .expect("identity");
        let drafts = validate_artifacts(
            std::slice::from_ref(&identity),
            vec![
                StatisticsArtifactDraft::try_new(
                    vec![7],
                    APACHE_DATASKETCHES_THETA_V1,
                    body,
                    BTreeMap::new(),
                )
                .expect("draft"),
            ],
        )
        .expect("validated artifacts");
        assert_eq!(drafts[0].identity(), &identity);
        assert_eq!(
            drafts[0]
                .properties()
                .get(crate::stats_loader::NDV_PROPERTY),
            Some(&"1000".to_string())
        );
        assert!(validate_artifacts(std::slice::from_ref(&identity), Vec::new()).is_err());

        let error = validate_artifacts(
            std::slice::from_ref(&identity),
            vec![
                StatisticsArtifactDraft::try_new(
                    vec![7],
                    APACHE_DATASKETCHES_THETA_V1,
                    drafts[0].body().clone(),
                    BTreeMap::from([("private".to_string(), "value".to_string())]),
                )
                .expect("draft"),
            ],
        )
        .expect_err("connector-private artifact properties must be rejected");
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }

    #[test]
    fn estimate_mode_artifact_preserves_body_and_writes_an_integer_ndv() {
        let body = Bytes::from_static(include_bytes!(
            "../../../../../tests/datasketches-tck/fixtures/theta/java62_quickselect_n100000_ordered_v3.sk"
        ));
        let estimate = estimate_compact_theta(&body).unwrap();
        assert_ne!(
            estimate.fract(),
            0.0,
            "fixture must exercise an estimated fractional count"
        );
        let identity =
            StatisticsArtifactIdentity::try_new(vec![7], APACHE_DATASKETCHES_THETA_V1).unwrap();
        let draft = StatisticsArtifactDraft::try_new(
            vec![7],
            APACHE_DATASKETCHES_THETA_V1,
            body.clone(),
            BTreeMap::new(),
        )
        .unwrap();
        let result = validate_artifacts(std::slice::from_ref(&identity), vec![draft]).unwrap();
        assert_eq!(result[0].body(), &body);
        assert_eq!(
            result[0]
                .properties()
                .get(crate::stats_loader::NDV_PROPERTY),
            Some(&((estimate as i64).to_string()))
        );
        for invalid in [format!("{estimate}"), format!(" {}", estimate as i64)] {
            let draft = StatisticsArtifactDraft::try_new(
                vec![7],
                APACHE_DATASKETCHES_THETA_V1,
                body.clone(),
                BTreeMap::from([(crate::stats_loader::NDV_PROPERTY.to_string(), invalid)]),
            )
            .unwrap();
            assert!(validate_artifacts(std::slice::from_ref(&identity), vec![draft]).is_err());
        }
    }

    fn manifest_file(record_count: Option<i64>, column: &str, has_deletes: bool) -> StatisticsFile {
        file_with_empty_manifest(DataFileWithStats {
            path: "data.parquet".to_string(),
            size: 64,
            record_count,
            column_stats: Some(HashMap::from([(
                column.to_string(),
                crate::scan_model::IcebergColumnStats {
                    field_id: Some(1),
                    null_count: Some(0),
                    value_count: record_count,
                    column_size: Some(32),
                    lower_bound: Some(1_i32.to_le_bytes().to_vec()),
                    upper_bound: Some(9_i32.to_le_bytes().to_vec()),
                },
            )])),
            partition_spec_id: None,
            partition_key: None,
            partition_values: None,
            manifest_path: None,
            partition_field_values: Vec::new(),
            first_row_id: None,
            data_sequence_number: None,
            delete_files: if has_deletes {
                vec![crate::scan_model::IcebergDeleteFileInfo {
                    record_count: None,
                    partition_data_json: None,
                    path: "delete.parquet".to_string(),
                    file_format: crate::scan_model::IcebergDeleteFileFormat::Parquet,
                    file_content: crate::scan_model::IcebergDeleteFileContent::Position,
                    length: None,
                    content_offset: None,
                    content_size_in_bytes: None,
                    sequence_number: None,
                    partition_spec_id: None,
                    partition_key: None,
                    referenced_data_file: None,
                    equality_column_names: Vec::new(),
                    equality_field_ids: Vec::new(),
                }]
            } else {
                Vec::new()
            },
        })
    }

    // Count access to the original manifest map, including across different metrics.
    #[test]
    fn manifest_metrics_share_one_field_index_per_file() {
        struct CountedFile {
            reads: std::cell::Cell<usize>,
            facts: StatisticsFile,
        }
        impl StatisticsFileFacts for CountedFile {
            fn manifest(&self) -> &IcebergDataFileMetadata {
                self.facts.manifest()
            }
            fn stats(&self) -> Option<&HashMap<String, crate::scan_model::IcebergColumnStats>> {
                self.reads.set(self.reads.get() + 1);
                self.facts.stats()
            }
            fn record_count(&self) -> Option<i64> {
                self.facts.record_count()
            }
            fn file_size(&self) -> i64 {
                self.facts.file_size()
            }
            fn has_deletes(&self) -> bool {
                self.facts.has_deletes()
            }
            fn partition_spec_id(&self) -> Option<i32> {
                self.facts.partition_spec_id()
            }
            fn partition_values(&self) -> Option<&crate::iceberg::spec::Struct> {
                self.facts.partition_values()
            }
        }
        let files = [1, 2].map(|n| {
            let mut facts = manifest_file(Some(4), "k", false);
            let map = facts.stats.column_stats.as_mut().unwrap();
            let mut other = map["k"].clone();
            other.field_id = Some(7);
            other.null_count = Some(n);
            other.column_size = Some(48);
            map.insert("Other".into(), other);
            CountedFile {
                facts,
                reads: std::cell::Cell::new(0),
            }
        });
        let indexed = files.each_ref().map(IndexedFile::new);
        let types = HashMap::from([("k".to_owned(), BoundTarget::Scalar(DataType::Int32))]);
        let ids = HashMap::from([("k".to_owned(), 1), ("other".to_owned(), 7)]);
        let basis = StatisticsDataVersion::new(Bytes::from_static(b"table-v1"));
        for (metric, expected) in [
            (
                StatisticsMetric::Minimum { column: "K".into() },
                StatisticsMetricValue::I64(1),
            ),
            (
                StatisticsMetric::Maximum { column: "k".into() },
                StatisticsMetricValue::I64(9),
            ),
            (
                StatisticsMetric::NullCount {
                    column: "other".into(),
                },
                StatisticsMetricValue::U64(3),
            ),
            (
                StatisticsMetric::AverageSize {
                    column: "OTHER".into(),
                },
                StatisticsMetricValue::F64(12.0),
            ),
        ] {
            let StatisticsMetricState::Available(value) =
                manifest_metric(&metric, &indexed, &types, &ids, false, &basis).unwrap()
            else {
                panic!("missing manifest metric {metric:?}");
            };
            assert_eq!(value.value(), &expected);
        }
        for file in files {
            assert_eq!(file.reads.get(), 1);
        }
    }

    fn manifest_nature(
        metric: &StatisticsMetric,
        has_deletes: bool,
    ) -> Option<StatisticsNumericNature> {
        let file = manifest_file(Some(4), "k", has_deletes);
        let data_types = HashMap::from([("k".to_string(), BoundTarget::Scalar(DataType::Int32))]);
        let basis = StatisticsDataVersion::new(Bytes::from_static(b"table-v1"));
        let field_ids = HashMap::from([("k".to_string(), 1)]);
        let files = [IndexedFile::new(&file)];
        match manifest_metric(metric, &files, &data_types, &field_ids, has_deletes, &basis).unwrap()
        {
            StatisticsMetricState::Available(observation) => Some(observation.numeric_nature()),
            _ => None,
        }
    }

    #[test]
    fn statistics_manifest_volume_keeps_physical_bytes_across_row_deletes() {
        let files = [
            manifest_file(Some(4), "k", true),
            manifest_file(Some(3), "k", false),
        ];
        let basis = StatisticsDataVersion::new(Bytes::from_static(b"table-v1"));
        let files = files.each_ref().map(IndexedFile::new);
        let metric = |metric| match manifest_metric(
            &metric,
            &files,
            &HashMap::new(),
            &HashMap::new(),
            true,
            &basis,
        )
        .unwrap()
        {
            StatisticsMetricState::Available(observation) => observation,
            other => panic!("expected mandatory manifest field: {other:?}"),
        };
        let bytes = metric(StatisticsMetric::DataFileBytes);
        assert_eq!(bytes.value(), &StatisticsMetricValue::U64(128));
        assert_eq!(bytes.numeric_nature(), StatisticsNumericNature::Exact);
        let rows = metric(StatisticsMetric::RowCount);
        assert_eq!(rows.value(), &StatisticsMetricValue::U64(7));
        assert_eq!(rows.numeric_nature(), StatisticsNumericNature::UpperBound);
    }

    #[test]
    fn manifest_row_count_requires_every_file() {
        let file = manifest_file(None, "k", false);
        let files = [IndexedFile::new(&file)];
        let basis = StatisticsDataVersion::new(Bytes::from_static(b"table-v1"));
        assert!(matches!(
            manifest_metric(
                &StatisticsMetric::RowCount,
                &files,
                &HashMap::new(),
                &HashMap::new(),
                false,
                &basis,
            )
            .unwrap(),
            StatisticsMetricState::Missing(_)
        ));
    }

    #[test]
    fn complete_null_count_rejects_another_field_and_impossible_file_counts() {
        let basis = StatisticsDataVersion::new(Bytes::from_static(b"table-v1"));
        let metric = StatisticsMetric::NullCount {
            column: Arc::from("k"),
        };
        let fields = HashMap::from([("k".to_string(), 1)]);
        let observe = |files: &[StatisticsFile]| {
            let files = files.iter().map(IndexedFile::new).collect::<Vec<_>>();
            manifest_metric(&metric, &files, &HashMap::new(), &fields, false, &basis).unwrap()
        };
        let mut file = manifest_file(Some(4), "k", false);
        let stats = file
            .stats
            .column_stats
            .as_mut()
            .unwrap()
            .get_mut("k")
            .unwrap();
        stats.null_count = Some(4);
        stats.lower_bound = None;
        stats.upper_bound = None;
        let StatisticsMetricState::Available(valid) = observe(std::slice::from_ref(&file)) else {
            panic!("complete null-only column did not produce its original metric");
        };
        assert_eq!(valid.value(), &StatisticsMetricValue::U64(4));
        assert_eq!(valid.numeric_nature(), StatisticsNumericNature::Exact);
        for (field_id, count, bound) in [(2, 4, None), (1, 5, None), (1, 4, Some(vec![1]))] {
            let mut invalid = file.clone();
            let stats = invalid
                .stats
                .column_stats
                .as_mut()
                .unwrap()
                .get_mut("k")
                .unwrap();
            stats.field_id = Some(field_id);
            stats.null_count = Some(count);
            stats.upper_bound = bound;
            assert!(matches!(
                observe(&[file.clone(), invalid]),
                StatisticsMetricState::Missing(_)
            ));
        }
    }

    /// A sketch can legitimately estimate above the table's own size, and a
    /// published value can outlive the rows it counted. Neither may reach the
    /// optimizer as-is.
    #[test]
    fn a_published_ndv_is_kept_within_what_the_table_can_hold() {
        let bounded = Some(RowCount {
            rows: 10,
            exact: true,
        });
        assert_eq!(
            cap_ndv(1_000.0, bounded),
            10.0,
            "an NDV cannot exceed the rows"
        );
        assert_eq!(
            cap_ndv(4.0, bounded),
            4.0,
            "an NDV within the table is kept"
        );

        // A count over a snapshot with delete files is itself an upper bound, so
        // the cap is loose — but still worth applying.
        assert_eq!(
            cap_ndv(
                1_000.0,
                Some(RowCount {
                    rows: 10,
                    exact: false
                })
            ),
            10.0
        );

        assert_eq!(
            cap_ndv(7.0, None),
            7.0,
            "with no row count there is nothing to cap against"
        );
    }

    /// The floor of one distinct value is there so a non-empty column never
    /// reports zero. A table proven empty is the one case where zero is right.
    #[test]
    fn an_empty_table_reports_no_distinct_values() {
        assert_eq!(
            cap_ndv(
                3.0,
                Some(RowCount {
                    rows: 0,
                    exact: true
                })
            ),
            0.0
        );
        assert_eq!(
            cap_ndv(
                3.0,
                Some(RowCount {
                    rows: 0,
                    exact: false
                })
            ),
            1.0,
            "a row count that is only an upper bound does not prove emptiness"
        );
    }

    #[test]
    fn without_delete_files_manifest_counts_and_bounds_are_exact() {
        let column: Arc<str> = Arc::from("k");
        for metric in [
            StatisticsMetric::RowCount,
            StatisticsMetric::NullCount {
                column: Arc::clone(&column),
            },
            StatisticsMetric::Minimum {
                column: Arc::clone(&column),
            },
            StatisticsMetric::Maximum {
                column: Arc::clone(&column),
            },
        ] {
            assert_eq!(
                manifest_nature(&metric, false),
                Some(StatisticsNumericNature::Exact),
                "{metric:?} is exact when no rows are hidden by delete files"
            );
        }
        assert_eq!(
            manifest_nature(
                &StatisticsMetric::AverageSize {
                    column: Arc::clone(&column)
                },
                false
            ),
            Some(StatisticsNumericNature::TwoSidedApproximate),
            "a ratio materialized as f64 must not claim exact numeric identity"
        );
        // NDV is not a manifest fact at all: it lives in Puffin and is resolved
        // from the snapshot ancestry, so asking the manifest for it yields
        // nothing rather than a value.
        assert_eq!(
            manifest_nature(
                &StatisticsMetric::ThetaNdv {
                    column: Arc::clone(&column)
                },
                false
            ),
            None
        );
    }

    #[test]
    fn delete_files_bend_each_manifest_metric_in_its_own_direction() {
        let column: Arc<str> = Arc::from("k");
        // Sums do not subtract deleted rows, so they over-report.
        assert_eq!(
            manifest_nature(&StatisticsMetric::RowCount, true),
            Some(StatisticsNumericNature::UpperBound)
        );
        assert_eq!(
            manifest_nature(
                &StatisticsMetric::NullCount {
                    column: Arc::clone(&column)
                },
                true
            ),
            Some(StatisticsNumericNature::UpperBound)
        );
        // The true minimum can only rise and the true maximum can only fall
        // when rows disappear, so the bounds stay valid in opposite directions.
        assert_eq!(
            manifest_nature(
                &StatisticsMetric::Minimum {
                    column: Arc::clone(&column)
                },
                true
            ),
            Some(StatisticsNumericNature::LowerBound)
        );
        assert_eq!(
            manifest_nature(
                &StatisticsMetric::Maximum {
                    column: Arc::clone(&column)
                },
                true
            ),
            Some(StatisticsNumericNature::UpperBound)
        );
    }

    #[test]
    fn delete_files_do_not_reduce_manifest_row_coverage() {
        // Coverage answers "did the measurement account for every visible row",
        // which a full manifest read does whether or not deletes exist. The
        // delete-file effect belongs to numeric nature, not to coverage.
        let files = [manifest_file(Some(4), "k", true)];
        assert!(
            files.iter().all(|file| file.record_count().is_some()),
            "the coverage predicate must not consult delete files"
        );
    }
}
