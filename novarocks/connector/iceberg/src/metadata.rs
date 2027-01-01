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

//! Generation-local Iceberg control capabilities.
//!
//! This module is the connector implementation behind one coordinator control
//! binding. It owns opaque table payloads and uses only the catalog client and
//! runtime injected into that exact generation.

pub(crate) mod existing_serde_projection;

mod statement_observation;

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use arrow::datatypes::{Field, Schema, SchemaRef};
use bytes::Bytes;
use novarocks_connector_api::connector::read_stack::ConnectorReadRegistrationPin;
use novarocks_connector_api::connector::{
    ConnectorBeginScanRequest, ConnectorListNamespacesRequest, ConnectorListTablesRequest,
    ConnectorMetadata, ConnectorNamespacePageRequest, ConnectorNamespaceRequest,
    ConnectorOperationControl, ConnectorReadPurpose, ConnectorReadReferenceFactsRequest,
    ConnectorScan, ConnectorScanPlanning, ConnectorSplitPlanningMetrics,
    ConnectorSplitPlanningRequest, ConnectorSplitPlanningResult, ConnectorTableMetadata,
    ConnectorTableObjectBinding, ConnectorTableObjectCaptureRequest,
    ConnectorTableObjectRebindRequest, ConnectorTableRequest, ConnectorTableResolution,
};
use novarocks_connector_types::LocalConnectorBindingKey;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorCanonicalReadPoint, ConnectorError,
    ConnectorErrorKind, ConnectorExactSemanticRevision, ConnectorMutationOperationId,
    ConnectorNamespaceIdentity, ConnectorNamespaceListPage, ConnectorPredicateDisposition,
    ConnectorPredicateDispositionKind, ConnectorReadSelector, ConnectorScanHandle,
    ConnectorScanSelection, ConnectorSplit, ConnectorTableDefinitionFacts, ConnectorTableHandle,
    ConnectorTableIdentity, ConnectorTableObjectBindingFailure, ConnectorTableObjectId,
    ConnectorTableObjectSelector, ConnectorTablePlanningFacts, LocalConnectorBindingEpoch,
    validate_static_predicates,
};
use novarocks_connector_types::{
    ConnectorReadNamedReference, ConnectorReadReferenceFacts, ConnectorReadReferenceKind,
    ConnectorReadSnapshotLogEntry,
};
use serde::{Deserialize, Serialize};

use crate::file_reader::execution_payload::{
    ICEBERG_SPLIT_V5, IcebergFrozenScanUnitPayload, IcebergScanFactColumnV1, SplitPayload,
    canonical_split_name_mapping, materialize_local_scan_units, scan_fact_scalar_type,
};
use crate::manifest::{
    data_file_with_stats_to_iceberg_data_file_info, extract_data_files_with_stats_at_with_control,
};
use crate::metadata_batch_reader::{
    MetadataTableType, metadata_output_schema, metadata_table_output_columns,
};
use crate::metadata_context::IcebergMetadataContext;
use crate::planning_facts::{
    IcebergTablePlanningFactsInput, snapshot_source_planning_facts,
    table_planning_facts_with_write_inputs,
};
use crate::scan_model::{IcebergDataFileInfo, IcebergTableInfo};
use crate::schema_facts::{iceberg_schema_def, row_lineage_enabled};

/// Owns the coordinator-local read registration for one Iceberg generation.
///
/// The registry sees only a weak edge.  Every clone of `IcebergMetadata`
/// shares this owner, including the metadata/planning instances that cross a
/// control binding's `into_parts` boundary, so the exact registry slot lives
/// for precisely as long as this generation's control capabilities do.
struct GenerationOwner {
    registration_pin: OnceLock<Arc<dyn ConnectorReadRegistrationPin>>,
}

impl GenerationOwner {
    fn install(&self, lease: Arc<dyn ConnectorReadRegistrationPin>) -> Result<(), ConnectorError> {
        self.registration_pin.set(lease).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                "Iceberg generation read registration lease was installed twice",
            )
        })
    }
}

#[derive(Clone)]
pub struct IcebergMetadata {
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    runtime: Arc<IcebergMetadataContext>,
    generation_owner: Arc<GenerationOwner>,
}

impl IcebergMetadata {
    fn original_definition_metadata<'a>(
        &self,
        table: &'a ConnectorTableMetadata,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<&'a crate::iceberg::spec::TableMetadata, ConnectorError> {
        use crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts;

        self.ensure_owner(&table.identity.catalog_name)?;
        self.validate_context(context)?;
        let marker = table.source_read_facts().ok_or_else(|| {
            corrupt("Iceberg table definition is missing its original observation")
        })?;
        marker.validate_owner(&LocalConnectorBindingKey {
            catalog_name: self.descriptor.catalog_name.clone(),
            incarnation: self.incarnation,
        })?;
        let observed = marker
            .value::<IcebergObservedSourceReadFacts>(self.descriptor.catalog_name.as_str())?;
        let identifier = observed.access.sql_name();
        if !matches!(observed.projection, TableMetadataProjection::Current)
            || identifier.name() != table.identity.table.as_ref()
            || identifier.namespace().to_string() != table.identity.namespace.as_ref()
        {
            return Err(corrupt(
                "Iceberg table definition does not match its original current table observation",
            ));
        }
        Ok(observed.access.metadata())
    }

    pub(crate) fn new(
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        runtime: Arc<IcebergMetadataContext>,
    ) -> Self {
        runtime
            .novarocks_catalog()
            .bind_publication_generation(incarnation)
            .expect("one materialized catalog client belongs to exactly one connector generation");
        if let Some(activity) = runtime.resources().catalog_runtime().activity() {
            activity.bind_epoch(incarnation);
        }
        Self {
            descriptor,
            incarnation,
            runtime,
            generation_owner: Arc::new(GenerationOwner {
                registration_pin: OnceLock::new(),
            }),
        }
    }

    pub(crate) fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    pub(crate) fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }

    pub(crate) fn runtime(&self) -> &Arc<IcebergMetadataContext> {
        &self.runtime
    }

    /// Retain the exact coordinator registration only after the caller has
    /// assembled and validated the complete control binding.  The strong edge
    /// remains private to this connector generation; roles retain weak edges
    /// and have no authority to renew or retire it.
    pub(crate) fn install_read_registration_lease(
        &self,
        lease: Arc<dyn ConnectorReadRegistrationPin>,
    ) -> Result<(), ConnectorError> {
        self.generation_owner.install(lease)
    }

    pub(crate) fn validate_context(
        &self,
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

    fn ensure_owner(&self, catalog_name: &CatalogName) -> Result<(), ConnectorError> {
        if catalog_name != &self.descriptor.catalog_name {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg control request belongs to another catalog",
            ));
        }
        Ok(())
    }

    fn require_current_table_object_selector(
        &self,
        selector: ConnectorTableObjectSelector,
        resolution: ConnectorTableResolution,
    ) -> Result<(), ConnectorError> {
        if matches!(resolution, ConnectorTableResolution::HistoricalSnapshot(_)) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Current table object binding cannot use historical metadata",
            ));
        }
        match selector {
            ConnectorTableObjectSelector::Current => Ok(()),
            _ => Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg table object binding selector is unsupported",
            )),
        }
    }

    fn current_table_object_binding(
        &self,
        table: ConnectorTableIdentity,
        resolution: ConnectorTableResolution,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        // Physical-object capture is FE catalog preparation. It retains the
        // original stop/deadline checks, with no memory grant or byte quota.
        let mut request_observer = |_: std::alloc::Layout| pure_catalog_control(&context);
        let mut work_observer = |_: usize| pure_catalog_control(&context);
        let mut creation =
            novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut request_observer,
                &mut work_observer,
            );
        let metadata = self
            .load_table(
                ConnectorTableRequest {
                    table,
                    resolution,
                    context: context.clone(),
                },
                &mut creation,
            )
            .map_err(metadata_creation_error)?;
        self.table_object_binding_from_metadata(metadata)
    }

    pub(crate) fn table_object_binding_from_metadata(
        &self,
        metadata: ConnectorTableMetadata,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        // Design: ADR-0085 (docs/adr/ADR-0085-connector-physical-table-object-bindings.md)
        // Reuse the UUID frozen into this exact metadata observation instead of
        // issuing a second catalog lookup or deriving identity from a name.
        let table_payload = self.table_payload(&metadata.table)?;
        let table_uuid = table_payload
            .table_info
            .as_ref()
            .and_then(|table_info| table_info.table_uuid.as_deref())
            .ok_or_else(|| corrupt("Iceberg table metadata is missing its physical UUID"))?;
        let object_id =
            ConnectorTableObjectId::try_new(Bytes::copy_from_slice(table_uuid.as_bytes()))?;
        Ok(ConnectorTableObjectBinding {
            metadata,
            object_id,
        })
    }

    async fn current_table_object_binding_async(
        &self,
        table: ConnectorTableIdentity,
        resolution: ConnectorTableResolution,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        let preparation = self
            .prepare_table(ConnectorTableRequest {
                table,
                resolution,
                context: context.clone(),
            })
            .await?;
        let mut request_observer = |_: std::alloc::Layout| pure_catalog_control(&context);
        let mut work_observer = |_: usize| pure_catalog_control(&context);
        let mut creation =
            novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut request_observer,
                &mut work_observer,
            );
        let metadata = self
            .create_prepared_table(preparation, &mut creation)
            .map_err(metadata_creation_error)?;
        self.table_object_binding_from_metadata(metadata)
    }

    pub(crate) fn table_payload(
        &self,
        table: &ConnectorTableHandle,
    ) -> Result<IcebergTablePayload, ConnectorError> {
        self.ensure_owner(table.owner())?;
        decode_payload(table.payload(), "table handle")
    }

    pub(crate) fn staged_write_table_handle(
        &self,
        table: &crate::iceberg::table::Table,
        staging_operation: ConnectorMutationOperationId,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<ConnectorTableHandle, ConnectorError> {
        self.validate_context(context)?;
        let table_metadata = table.metadata();
        let data_prefix = crate::catalog_control::staged_create::staged_write_data_prefix(
            table_metadata.location(),
            staging_operation,
        );
        let metadata = crate::iceberg::spec::TableMetadataBuilder::new_from_metadata(
            table_metadata.clone(),
            None,
        )
        .set_properties(HashMap::from([(
            "write.data.path".to_string(),
            data_prefix,
        )]))
        .and_then(crate::iceberg::spec::TableMetadataBuilder::build)
        .map(|result| result.metadata)
        .map_err(|error| corrupt(format!("bind staged Iceberg data prefix: {error}")))?;
        crate::schema_capability::check_metadata_defaults(&metadata)?;
        let ident = table.identifier();
        let payload = IcebergTablePayload {
            credential_set: context.credential_set_id().map(|id| *id.as_bytes()),
            namespace: ident.namespace.to_string(),
            table: ident.name.clone(),
            metadata_location: None,
            table_info: Some(IcebergTableInfo {
                catalog: self.descriptor.catalog_name.as_str().to_string(),
                namespace: ident.namespace.to_string(),
                table: ident.name.clone(),
                table_uuid: Some(metadata.uuid().to_string()),
                current_snapshot_id: metadata.current_snapshot_id(),
                schema_id: metadata.current_schema_id(),
                location: metadata.location().to_string(),
                schema: iceberg_schema_def(metadata.current_schema()),
                serialized_metadata: Some(serde_json::to_string(&metadata).map_err(|error| {
                    corrupt(format!("serialize staged Iceberg table metadata: {error}"))
                })?),
            }),
            metadata_columns: metadata_column_names(&metadata),
            metadata_table_type: None,
            prepared_files: Vec::new(),
            explicit_files: None,
        };
        ConnectorTableHandle::try_new(
            self.descriptor.catalog_name.clone(),
            encode_payload(&payload, "staged write table handle")?,
        )
    }

    fn scan_payload(
        &self,
        scan: &ConnectorScanHandle,
    ) -> Result<IcebergScanPayload, ConnectorError> {
        self.ensure_owner(scan.owner())?;
        decode_payload(scan.payload(), "scan handle")
    }
}

fn hms_probe_name(name: &str) -> &str {
    name.rsplit_once('$').map_or(name, |(base, _)| base)
}

#[test]
fn hms_probe_includes_an_empty_base_before_a_leading_marker() {
    assert_eq!(hms_probe_name("$partitions"), "");
    assert_eq!(hms_probe_name("a$b$partitions"), "a$b");
    assert_eq!(hms_probe_name("refunds"), "refunds");
}

impl ConnectorMetadata for IcebergMetadata {
    fn redirect_table<'a>(
        &'a self,
        table: &'a novarocks_connector_types::ConnectorTableIdentity,
        context: &'a novarocks_connector_api::connector::ConnectorRequestContext,
        session: Option<&'a novarocks_connector_api::connector::read_stack::ConnectorSession>,
    ) -> futures::future::BoxFuture<'a, Result<Option<String>, ConnectorError>> {
        Box::pin(async move {
            use novarocks_connector_types::ConnectorValue;
            let config = self.runtime.control_state().configuration();
            let Some(client) = &config.hms else {
                return Ok(None);
            };
            if matches!(table.namespace.as_ref(), "sys" | "information_schema") {
                return Ok(None);
            }
            let target = match session.and_then(|s| s.property("hive_catalog_name")) {
                Some(ConnectorValue::Varchar(name)) => name.as_ref(),
                None => match config.session.hive_catalog.as_deref() {
                    Some(name) => name,
                    None => return Ok(None),
                },
                Some(_) => {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "Expected a Hive catalog name",
                    ));
                }
            };
            self.ensure_owner(&table.catalog_name)?;
            let name = hms_probe_name(&table.table);
            let Some(record) = client.table(context, &table.namespace, name).await? else {
                return Ok(None);
            };
            Ok((crate::catalog::hive::relation(&record)
                == novarocks_connector_api::connector::ListedRelationKind::ForeignTable)
                .then(|| target.to_owned()))
        })
    }

    fn prepare_table_drop(
        &self,
        request: ConnectorTableRequest,
        operation: novarocks_connector_types::ConnectorMutationOperationId,
        handle: Option<novarocks_connector_types::CatalogHandle>,
    ) -> Result<Option<novarocks_connector_api::connector::ConnectorDropPreparation>, ConnectorError>
    {
        let owner = Arc::clone(self.runtime.novarocks_catalog());
        if owner.prepared_drop().is_none() {
            return Ok(None);
        }
        self.validate_context(&request.context)?;
        self.ensure_owner(&request.table.catalog_name)?;
        let binding = self
            .runtime
            .resources()
            .planning_binding()
            .for_request(request.context.clone());
        let generation = self.incarnation;
        self.runtime
            .resources()
            .catalog_runtime()
            .block_on(async move {
                owner
                    .prepared_drop()
                    .expect("selected native catalog")
                    .prepare_drop(request, operation.to_bytes(), generation, handle, binding)
                    .await
            })
            .map_err(unavailable)?
            .map(Some)
    }

    fn table_definition_properties(
        &self,
        table: &ConnectorTableMetadata,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Vec<(String, novarocks_connector_types::DdlPropertyValue)>, ConnectorError> {
        crate::table_properties::table_definition_properties(
            self.original_definition_metadata(table, context)?,
            context,
        )
    }

    fn mv_storage_definition_properties(
        &self,
        table: &ConnectorTableMetadata,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Vec<(String, novarocks_connector_types::DdlPropertyValue)>, ConnectorError> {
        crate::table_properties::mv_storage_definition_properties(
            self.original_definition_metadata(table, context)?,
            context,
        )
    }

    fn validate_mv_storage_properties(
        &self,
        table: &ConnectorTableMetadata,
        columns: &[novarocks_connector_types::ConnectorColumnDefinition],
        output_types: &[novarocks_scalar_types::ValueTypeRef],
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(), ConnectorError> {
        crate::catalog_control::staged_create::validate_mv_storage_properties(
            self.original_definition_metadata(table, context)?,
            &table.identity,
            columns,
            output_types,
            context,
        )
    }

    fn read_planning_initial_dependencies(
        &self,
    ) -> Result<Vec<novarocks_resource_api::SharedDependency>, ConnectorError> {
        self.runtime().read_planning_initial_dependencies()
    }

    fn connector_metadata_cpu_author(
        &self,
    ) -> Option<(
        novarocks_connector_types::LocalConnectorBindingKey,
        std::any::TypeId,
    )> {
        Some((
            novarocks_connector_types::LocalConnectorBindingKey {
                catalog_name: self.descriptor.catalog_name.clone(),
                incarnation: self.incarnation,
            },
            std::any::TypeId::of::<
                crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal,
            >(),
        ))
    }

    fn admit_table_job(
        &self,
        request: novarocks_connector_api::connector::ConnectorTableJobAdmissionRequest,
    ) -> Result<(), ConnectorError> {
        use crate::catalog::admission::{
            CatalogAdmissionRequest, CatalogOperation, connector_unsupported,
        };
        use novarocks_connector_api::connector::ConnectorTableJobKind;
        if request.table.catalog_name != self.descriptor.catalog_name {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg table job has a foreign catalog",
            ));
        }
        self.validate_context(&request.context)?;
        let operation = match request.job {
            ConnectorTableJobKind::Statistics => CatalogOperation::Statistics,
        };
        self.runtime
            .novarocks_catalog()
            .admit(&CatalogAdmissionRequest::new(
                operation,
                crate::catalog::CatalogTableName::new(request.table.namespace, request.table.table),
            ))
            .map(|_| ())
            .map_err(connector_unsupported)
    }

    fn catalog_name(&self) -> &CatalogName {
        &self.descriptor.catalog_name
    }

    fn exact_semantic_revision(
        &self,
        table: &ConnectorTableHandle,
        selector: ConnectorReadSelector,
    ) -> Result<ConnectorExactSemanticRevision, ConnectorError> {
        let payload = self.table_payload(table)?;
        let table_info = payload.table_info.as_ref().ok_or_else(|| {
            corrupt("Iceberg exact semantic revision is missing its frozen table descriptor")
        })?;
        let table_uuid = table_info.table_uuid.as_deref().ok_or_else(|| {
            corrupt("Iceberg exact semantic revision is missing its physical UUID")
        })?;
        let object_id =
            ConnectorTableObjectId::try_new(Bytes::copy_from_slice(table_uuid.as_bytes()))?;
        let snapshot_id = match selector {
            ConnectorReadSelector::Current => table_info.current_snapshot_id,
            selector => {
                let serialized = table_info.serialized_metadata.as_deref().ok_or_else(|| {
                    corrupt("Iceberg exact semantic revision is missing its frozen table metadata")
                })?;
                let metadata: crate::iceberg::spec::TableMetadata =
                    crate::metadata_json::from_metadata_str(serialized).map_err(|error| {
                        corrupt(format!(
                            "decode Iceberg exact semantic revision metadata: {error}"
                        ))
                    })?;
                select_snapshot(&metadata, selector)?
            }
        };
        ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            self.descriptor.connector_name.clone(),
            &object_id,
            snapshot_id,
        )
    }

    fn proves_replace_only_source_window(
        &self,
        original: &ConnectorTableMetadata,
        from: &ConnectorExactSemanticRevision,
        to: &ConnectorExactSemanticRevision,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<bool, ConnectorError> {
        let relation = self.mv_source_window_relation(original, from, to, context)?;
        Ok(from != to
            && relation == novarocks_connector_api::connector::ConnectorMvSourceWindow::Equivalent)
    }

    fn mv_source_window_relation(
        &self,
        original: &ConnectorTableMetadata,
        from: &novarocks_connector_types::ConnectorExactSemanticRevision,
        to: &novarocks_connector_types::ConnectorExactSemanticRevision,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::ConnectorMvSourceWindow, ConnectorError> {
        self.mv_source_window_evidence(original, from, to, context)
            .map(|evidence| evidence.relation)
    }

    fn mv_source_window_evidence(
        &self,
        original: &ConnectorTableMetadata,
        from: &novarocks_connector_types::ConnectorExactSemanticRevision,
        to: &novarocks_connector_types::ConnectorExactSemanticRevision,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::ConnectorMvSourceEvidence, ConnectorError> {
        self.mv_selected_source_window_evidence(
            original,
            from,
            to,
            novarocks_connector_api::connector::ConnectorMvSourceChoice::Current,
            context,
        )
    }

    fn mv_selected_source_window_evidence(
        &self,
        original: &ConnectorTableMetadata,
        from: &ConnectorExactSemanticRevision,
        to: &ConnectorExactSemanticRevision,
        choice: novarocks_connector_api::connector::ConnectorMvSourceChoice<'_>,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::ConnectorMvSourceEvidence, ConnectorError> {
        use novarocks_connector_api::connector::{
            ConnectorMvSourceChoice as Choice, ConnectorMvSourceEvidence, ConnectorMvSourceWindow,
        };
        use novarocks_connector_types::ConnectorCanonicalReadPoint;

        let observation = self.statement_observation(original, context)?;
        let metadata = observation.access.metadata();
        let partial = observation.snapshots != crate::catalog::SnapshotLoading::All;
        let mut unproven = ConnectorMvSourceEvidence::new(ConnectorMvSourceWindow::Unproven);
        if from.object_identity() != to.object_identity()
            || from.data_version().connector() != &self.descriptor.connector_name
        {
            return Ok(unproven);
        }
        let selected = match choice {
            Choice::Current => metadata.current_snapshot_id(),
            Choice::Branch(name) | Choice::Tag(name) => metadata
                .refs()
                .get(name)
                .filter(|reference| reference.is_branch() == matches!(choice, Choice::Branch(_)))
                .map(|reference| reference.snapshot_id),
            Choice::Snapshot(id) => Some(id),
            Choice::TimestampMillis(_) if partial => {
                unproven.missing_body = true;
                return Ok(unproven);
            }
            Choice::TimestampMillis(ms) => snapshot_at_or_before(metadata, ms),
        };
        if selected.is_none() && choice != Choice::Current
            || selected.is_some_and(|id| metadata.snapshot_by_id(id).is_none())
        {
            unproven.missing_body = partial;
            return Ok(unproven);
        }
        let object = ConnectorTableObjectId::try_new(Bytes::copy_from_slice(
            metadata.uuid().to_string().as_bytes(),
        ))?;
        let expected = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            self.descriptor.connector_name.clone(),
            &object,
            selected,
        )?;
        if &expected != to {
            return Ok(unproven);
        }
        if from == to {
            return Ok(ConnectorMvSourceEvidence::new(
                ConnectorMvSourceWindow::Equivalent,
            ));
        }
        let (Some(ConnectorCanonicalReadPoint::Snapshot(from)), Some(to)) =
            (from.canonical_read_point(), selected)
        else {
            return Ok(unproven);
        };
        crate::snapshot_history::source_evidence(metadata, from, to, choice, partial, context)
    }

    fn read_selector_from_exact_revision(
        &self,
        table: &ConnectorTableHandle,
        revision: &ConnectorExactSemanticRevision,
    ) -> Result<ConnectorReadSelector, ConnectorError> {
        let payload = self.table_payload(table)?;
        if payload.metadata_table_type.is_some() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg metadata aliases cannot admit MV exact revisions",
            ));
        }
        let table_info = payload.table_info.as_ref().ok_or_else(|| {
            corrupt("Iceberg exact revision selector is missing its frozen table descriptor")
        })?;
        let table_uuid = table_info.table_uuid.as_deref().ok_or_else(|| {
            corrupt("Iceberg exact revision selector is missing its physical UUID")
        })?;
        let object_id =
            ConnectorTableObjectId::try_new(Bytes::copy_from_slice(table_uuid.as_bytes()))?;
        let Some(ConnectorCanonicalReadPoint::Snapshot(Some(snapshot_id))) =
            revision.canonical_read_point()
        else {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg exact revision names no snapshot read point",
            ));
        };
        let expected = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            self.descriptor.connector_name.clone(),
            &object_id,
            Some(snapshot_id),
        )?;
        if revision != &expected {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg exact revision does not belong to this connector and table object",
            ));
        }
        let serialized = table_info.serialized_metadata.as_deref().ok_or_else(|| {
            corrupt("Iceberg exact revision selector is missing frozen table metadata")
        })?;
        let metadata: crate::iceberg::spec::TableMetadata =
            crate::metadata_json::from_metadata_str(serialized).map_err(|error| {
                corrupt(format!(
                    "decode Iceberg exact revision selector metadata: {error}"
                ))
            })?;
        select_snapshot(&metadata, ConnectorReadSelector::SnapshotId(snapshot_id))?;
        Ok(ConnectorReadSelector::SnapshotId(snapshot_id))
    }

    fn list_namespaces(
        &self,
        request: ConnectorListNamespacesRequest,
    ) -> Result<Vec<ConnectorNamespaceIdentity>, ConnectorError> {
        self.validate_context(&request.context)?;
        self.ensure_owner(&request.catalog_name)?;
        let namespaces = self
            .runtime
            .list_namespaces_for_request(&request.context, request.page_size);
        self.validate_context(&request.context)?;
        namespaces
            .map_err(classified_control_error)?
            .into_iter()
            .map(|namespace| {
                self.validate_context(&request.context)?;
                Ok(ConnectorNamespaceIdentity {
                    catalog_name: self.descriptor.catalog_name.clone(),
                    namespace: Arc::from(namespace),
                })
            })
            .collect()
    }

    fn list_namespace_page(
        &self,
        request: ConnectorNamespacePageRequest,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorNamespaceListPage, ConnectorError>> {
        Box::pin(async move {
            let listing = request.listing;
            listing.context.check_active()?;
            self.ensure_owner(&listing.catalog_name)?;
            let catalog = self.runtime.novarocks_catalog();
            let rest = catalog.rest_view_endpoints().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "catalog cannot enumerate Iceberg namespaces for view discovery",
                )
            })?;
            let mode =
                novarocks_connector_api::connector::ConnectorListingMode::Page(request.page_token);
            let context =
                crate::rest_protocol::http::RequestContext::from_connector(&listing.context);
            let page = catalog
                .listing_admission()
                .run(
                    &listing.context,
                    rest.list_inventory_namespaces_page_in(
                        None,
                        &mode,
                        listing.page_size.get(),
                        &context,
                    ),
                )
                .await?;
            crate::catalog::rest::check_inventory_response(
                &mode,
                listing.page_size,
                page.namespaces.len(),
                page.next_page_token.as_deref(),
            )?;
            let mut seen = std::collections::HashSet::new();
            let mut namespaces = Vec::with_capacity(page.namespaces.len());
            for namespace in &page.namespaces {
                listing.context.check_active()?;
                let [name] = namespace.as_ref().as_slice() else {
                    return Err(corrupt(
                        "Iceberg root namespace listing returned a non-root namespace",
                    ));
                };
                if name.is_empty() || name.contains('\u{1f}') || !seen.insert(name) {
                    return Err(corrupt(
                        "Iceberg returned an invalid or repeated root namespace",
                    ));
                }
                if !name.starts_with('.') {
                    namespaces.push(ConnectorNamespaceIdentity {
                        catalog_name: listing.catalog_name.clone(),
                        namespace: Arc::from(name.as_str()),
                    });
                }
            }
            listing.context.check_active()?;
            Ok(ConnectorNamespaceListPage {
                namespaces,
                next_page_token: page.next_page_token.map(Arc::from),
            })
        })
    }

    fn list_namespaces_async(
        &self,
        request: ConnectorListNamespacesRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorNamespaceIdentity>, ConnectorError>>
    {
        Box::pin(async move {
            self.validate_context(&request.context)?;
            self.ensure_owner(&request.catalog_name)?;
            let namespaces = self
                .runtime
                .list_namespaces_for_request_async(&request.context, request.page_size)
                .await;
            self.validate_context(&request.context)?;
            namespaces
                .map_err(classified_control_error)?
                .into_iter()
                .map(|namespace| {
                    self.validate_context(&request.context)?;
                    Ok(ConnectorNamespaceIdentity {
                        catalog_name: self.descriptor.catalog_name.clone(),
                        namespace: Arc::from(namespace),
                    })
                })
                .collect()
        })
    }

    fn namespace_exists(&self, request: ConnectorNamespaceRequest) -> Result<bool, ConnectorError> {
        self.validate_context(&request.context)?;
        self.ensure_owner(&request.namespace.catalog_name)?;
        let result = self
            .runtime
            .namespace_exists_for_request(&request.namespace.namespace, &request.context);
        self.validate_context(&request.context)?;
        result.map_err(unavailable)
    }

    fn schema_definition(
        &self,
        request: ConnectorNamespaceRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_api::connector::ConnectorSchemaDefinition, ConnectorError>,
    > {
        Box::pin(async move {
            self.validate_context(&request.context)?;
            self.ensure_owner(&request.namespace.catalog_name)?;
            let result = self
                .runtime
                .novarocks_catalog()
                .schema_definition(&request)
                .await;
            self.validate_context(&request.context)?;
            result
        })
    }

    fn namespace_exists_async(
        &self,
        request: ConnectorNamespaceRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, ConnectorError>> + Send + '_>,
    > {
        Box::pin(async move {
            self.validate_context(&request.context)?;
            self.ensure_owner(&request.namespace.catalog_name)?;
            let result = self
                .runtime
                .namespace_exists_for_request_async(&request.namespace.namespace, &request.context)
                .await;
            self.validate_context(&request.context)?;
            result
        })
    }

    fn table_exists(&self, request: ConnectorTableRequest) -> Result<bool, ConnectorError> {
        self.validate_context(&request.context)?;
        self.ensure_owner(&request.table.catalog_name)?;
        let (table, metadata_type) =
            resolve_table_request(&request.table.table, request.resolution)?;
        if metadata_type.is_some() {
            let result = self.runtime.table_exists_for_request(
                &request.table.namespace,
                &table,
                &request.context,
            );
            self.validate_context(&request.context)?;
            return result.map_err(unavailable);
        }
        let result = self.runtime.table_exists_for_request(
            &request.table.namespace,
            &table,
            &request.context,
        );
        self.validate_context(&request.context)?;
        result.map_err(unavailable)
    }

    fn replacement_source(
        &self,
        source: &ConnectorTableMetadata,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::ConnectorReplacementTarget, ConnectorError>
    {
        let original = self.original_definition_metadata(source, context)?;
        Ok(
            novarocks_connector_api::connector::ConnectorReplacementTarget::Existing {
                uuid: original.uuid(),
                snapshot_id: original.current_snapshot_id(),
            },
        )
    }

    fn replacement_target(
        &self,
        request: ConnectorTableRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_api::connector::ConnectorReplacementTarget, ConnectorError>,
    > {
        Box::pin(async move {
            use novarocks_connector_api::connector::ConnectorReplacementTarget;
            self.validate_context(&request.context)?;
            self.ensure_owner(&request.table.catalog_name)?;
            let (table, _) = resolve_table_request(
                &request.table.table,
                ConnectorTableResolution::StrictBaseTable,
            )?;
            let observed = self
                .runtime
                .observe_table_original_for_request_with_snapshots_async(
                    &request.table.namespace,
                    &table,
                    &request.context,
                    crate::catalog::SnapshotLoading::Refs,
                )
                .await;
            self.validate_context(&request.context)?;
            let loaded = match observed {
                Ok(loaded) => loaded,
                Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
                    use novarocks_connector_api::connector::ConnectorViewMetadata;
                    if self.view_capabilities(request.context.clone()).await?.load
                        && self
                            .runtime
                            .novarocks_catalog()
                            .view_exists_for_request(
                                crate::catalog::CatalogTableName::new(
                                    request.table.namespace.clone(),
                                    request.table.table.clone(),
                                ),
                                request.context.clone(),
                            )
                            .await?
                    {
                        return Err(ConnectorError::new(
                            ConnectorErrorKind::InvalidRequest,
                            "CREATE OR REPLACE TABLE cannot replace a view",
                        ));
                    }
                    return Ok(ConnectorReplacementTarget::Absent);
                }
                Err(error) => return Err(error),
            };
            Ok(ConnectorReplacementTarget::Existing {
                uuid: loaded.table.metadata().uuid(),
                snapshot_id: loaded.table.metadata().current_snapshot_id(),
            })
        })
    }

    fn table_exists_async(
        &self,
        request: ConnectorTableRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, ConnectorError>> + Send + '_>,
    > {
        Box::pin(async move {
            self.validate_context(&request.context)?;
            self.ensure_owner(&request.table.catalog_name)?;
            let (table, metadata_type) =
                resolve_table_request(&request.table.table, request.resolution)?;
            if metadata_type.is_some() {
                let result = self
                    .runtime
                    .table_exists_for_request_async(
                        &request.table.namespace,
                        &table,
                        &request.context,
                    )
                    .await;
                self.validate_context(&request.context)?;
                return result.map_err(unavailable);
            }
            let result = self
                .runtime
                .table_exists_for_request_async(&request.table.namespace, &table, &request.context)
                .await;
            self.validate_context(&request.context)?;
            result.map_err(unavailable)
        })
    }

    fn list_tables(
        &self,
        request: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
        self.validate_context(&request.context)?;
        self.ensure_owner(&request.namespace.catalog_name)?;
        let tables = self.runtime.list_tables_for_request(
            &request.namespace.namespace,
            &request.context,
            request.page_size,
        );
        self.validate_context(&request.context)?;
        tables
            .map_err(classified_control_error)?
            .into_iter()
            .filter(|table| !novarocks_connector_api::connector::is_private_mv_table_name(table))
            .map(|table| {
                self.validate_context(&request.context)?;
                Ok(ConnectorTableIdentity {
                    catalog_name: self.descriptor.catalog_name.clone(),
                    namespace: request.namespace.namespace.clone(),
                    table: Arc::from(table),
                })
            })
            .collect()
    }

    fn list_tables_async(
        &self,
        request: ConnectorListTablesRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorTableIdentity>, ConnectorError>> {
        Box::pin(async move {
            self.validate_context(&request.context)?;
            self.ensure_owner(&request.namespace.catalog_name)?;
            let tables = self
                .runtime
                .list_tables_for_request_async(
                    &request.namespace.namespace,
                    &request.context,
                    request.page_size,
                )
                .await;
            self.validate_context(&request.context)?;
            tables
                .map_err(classified_control_error)?
                .into_iter()
                .filter(|table| {
                    !novarocks_connector_api::connector::is_private_mv_table_name(table)
                })
                .map(|table| {
                    self.validate_context(&request.context)?;
                    Ok(ConnectorTableIdentity {
                        catalog_name: self.descriptor.catalog_name.clone(),
                        namespace: request.namespace.namespace.clone(),
                        table: Arc::from(table),
                    })
                })
                .collect()
        })
    }

    fn read_reference_facts(
        &self,
        request: ConnectorReadReferenceFactsRequest,
    ) -> Result<ConnectorReadReferenceFacts, ConnectorError> {
        self.validate_context(&request.context)?;
        self.ensure_owner(&request.table.catalog_name)?;
        // A new statement must resolve a named ref against current catalog
        // metadata. Keep the request-local snapshot frozen after this load.
        self.runtime
            .control_state()
            .invalidate_table(&request.table.namespace, &request.table.table);
        let loaded = self
            .runtime
            .load_table_for_request(
                &request.table.namespace,
                &request.table.table,
                &request.context,
            )
            .map_err(unavailable)?;
        read_reference_facts(loaded.table.metadata())
    }

    fn read_reference_facts_async(
        &self,
        request: ConnectorReadReferenceFactsRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorReadReferenceFacts, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            self.validate_context(&request.context)?;
            self.ensure_owner(&request.table.catalog_name)?;
            // A new statement must resolve a named ref against current catalog
            // metadata. Keep the request-local snapshot frozen after this load.
            self.runtime
                .control_state()
                .invalidate_table(&request.table.namespace, &request.table.table);
            let loaded = self
                .runtime
                .load_table_for_request_async(
                    &request.table.namespace,
                    &request.table.table,
                    &request.context,
                )
                .await
                .map_err(unavailable)?;
            read_reference_facts(loaded.table.metadata())
        })
    }

    fn capture_table_object_binding(
        &self,
        request: ConnectorTableObjectCaptureRequest,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        self.require_current_table_object_selector(request.selector, request.resolution)?;
        self.current_table_object_binding(request.table, request.resolution, request.context)
    }

    fn capture_table_object_binding_async(
        &self,
        request: ConnectorTableObjectCaptureRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            self.require_current_table_object_selector(request.selector, request.resolution)?;
            self.current_table_object_binding_async(
                request.table,
                request.resolution,
                request.context,
            )
            .await
        })
    }

    fn rebind_table_object_binding(
        &self,
        request: ConnectorTableObjectRebindRequest,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        self.require_current_table_object_selector(request.selector, request.resolution)?;
        let expected_object_id = request.expected_object_id;
        let binding = self
            .current_table_object_binding(request.table, request.resolution, request.context)
            .map_err(|error| {
                if error.kind() == ConnectorErrorKind::NotFound {
                    ConnectorError::table_object_binding(
                        ConnectorTableObjectBindingFailure::Missing,
                        "Iceberg table no longer resolves for its durable object binding",
                    )
                } else {
                    error
                }
            })?;
        if binding.object_id != expected_object_id {
            return Err(ConnectorError::table_object_binding(
                ConnectorTableObjectBindingFailure::Replaced,
                "Iceberg table no longer matches its durable object binding",
            ));
        }
        Ok(binding)
    }

    fn rebind_table_object_binding_async(
        &self,
        request: ConnectorTableObjectRebindRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            self.require_current_table_object_selector(request.selector, request.resolution)?;
            let expected_object_id = request.expected_object_id;
            let binding = self
                .current_table_object_binding_async(
                    request.table,
                    request.resolution,
                    request.context,
                )
                .await
                .map_err(|error| {
                    if error.kind() == ConnectorErrorKind::NotFound {
                        ConnectorError::table_object_binding(
                            ConnectorTableObjectBindingFailure::Missing,
                            "Iceberg table no longer resolves for its durable object binding",
                        )
                    } else {
                        error
                    }
                })?;
            if binding.object_id != expected_object_id {
                return Err(ConnectorError::table_object_binding(
                    ConnectorTableObjectBindingFailure::Replaced,
                    "Iceberg table no longer matches its durable object binding",
                ));
            }
            Ok(binding)
        })
    }

    fn capture_table_object_with_snapshot_cpu(
        &self,
        request: ConnectorTableObjectCaptureRequest,
        cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<(ConnectorTableObjectBinding, Option<i64>), ConnectorError>,
                > + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            self.require_current_table_object_selector(request.selector, request.resolution)?;
            let preparation = self
                .prepare_table(ConnectorTableRequest {
                    table: request.table,
                    resolution: request.resolution,
                    context: request.context,
                })
                .await?;
            let facts = preparation
                .into_facts::<IcebergPreparedTableFacts>(&self.descriptor.catalog_name)?;
            self.validate_metadata_binding_generation(&facts)?;
            let source = crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal::metadata_binding(self.clone(), facts, None);
            let mut input =
                Some(novarocks_connector_api::connector::ConnectorMetadataCpuInput(source.clone()));
            cpu.submit_metadata_in(&mut input)?;
            std::future::poll_fn(|cx| cpu.poll_finished(cx)).await?;
            source.take_binding_with_snapshot_result()
        })
    }

    fn capture_table_object_with_snapshot_cpu_in<'a>(
        &'a self,
        request: ConnectorTableObjectCaptureRequest,
        cpu: &'a Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
        owner: &'a mut Option<novarocks_connector_api::connector::ConnectorProcessLocalPayload>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<(ConnectorTableObjectBinding, Option<i64>), ConnectorError>,
                > + Send
                + 'a,
        >,
    > {
        if owner.is_some() {
            return Box::pin(async {
                Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "metadata capture original owner receiver is occupied",
                ))
            });
        }
        if let Err(error) =
            self.require_current_table_object_selector(request.selector, request.resolution)
        {
            return Box::pin(async move { Err(error) });
        }
        let source = crate::catalog_control::statistics::scoped_cpu::scoped_capture::MetadataCaptureOriginal::new(
            self.clone(), request, Arc::clone(cpu),
        );
        *owner = Some(
            novarocks_connector_api::connector::ConnectorProcessLocalPayload::new(
                LocalConnectorBindingKey {
                    catalog_name: self.descriptor.catalog_name.clone(),
                    incarnation: self.incarnation,
                },
                Arc::clone(&source),
            ),
        );
        Box::pin(async move { source.drive().await })
    }

    fn capture_table_object_binding_for_statistics_async(
        &self,
        request: ConnectorTableObjectCaptureRequest,
        cpu: Arc<dyn novarocks_connector_api::connector::StatisticsCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(self.statistics_table_object_binding_original(
            request.table,
            request.resolution,
            request.selector,
            request.context,
            None,
            cpu,
        ))
    }

    fn rebind_table_object_binding_for_statistics_async(
        &self,
        request: ConnectorTableObjectRebindRequest,
        cpu: Arc<dyn novarocks_connector_api::connector::StatisticsCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(self.statistics_table_object_binding_original(
            request.table,
            request.resolution,
            request.selector,
            request.context,
            Some(request.expected_object_id),
            cpu,
        ))
    }

    fn prepare_table(
        &self,
        request: ConnectorTableRequest,
    ) -> novarocks_connector_api::connector::ConnectorTablePreparationFuture<'_> {
        Box::pin(self.prepare_table_original(request))
    }

    fn supports_table_discovery(&self) -> bool {
        true
    }

    fn can_probe_discovery_name(&self, name: &str) -> bool {
        novarocks_catalog_types::naming::normalize_identifier(name)
            .is_ok_and(|name_key| name_key == name)
    }

    fn list_relations_async(
        &self,
        schemas: Vec<ConnectorNamespaceIdentity>,
        cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
        listing: novarocks_connector_api::connector::RelationListing,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> futures::future::BoxFuture<
        '_,
        Result<Option<Vec<novarocks_connector_api::connector::ListedRelation>>, ConnectorError>,
    > {
        use novarocks_connector_api::connector::{ConnectorTablePreparation, ListedRelation};
        Box::pin(async move {
            self.validate_context(&context)?;
            for schema in &schemas {
                self.ensure_owner(&schema.catalog_name)?;
            }
            let names = schemas.into_iter().map(|s| s.namespace).collect();
            let Some(entries) = self
                .runtime
                .novarocks_catalog()
                .list_relations_for_read(names, listing, context.clone())
                .await?
            else {
                return Ok(None);
            };
            self.validate_context(&context)?;
            let allocation = cpu.discovery_allocation()?;
            let retention = Arc::clone(&allocation).retention();
            let overflow = || {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "Iceberg inventory exceeds available storage",
                )
            };
            let charge = |size| {
                allocation
                    .request(std::alloc::Layout::array::<u8>(size).map_err(|_| overflow())?)
                    .map_err(ConnectorError::compile_interruption)
            };
            charge(
                entries
                    .len()
                    .checked_mul(std::mem::size_of::<ListedRelation>())
                    .ok_or_else(overflow)?,
            )?;
            let mut listed = Vec::with_capacity(entries.len());
            for entry in entries {
                context.check_active()?;
                charge(entry.table.namespace.len() + entry.table.name.len())?;
                let identity = ConnectorTableIdentity {
                    catalog_name: self.descriptor.catalog_name.clone(),
                    namespace: entry.table.namespace,
                    table: entry.table.name,
                };
                let columns = if let Some(columns) = entry.columns {
                    charge(
                        std::mem::size_of::<ListedIcebergTable>()
                            + columns.pointer.as_ref().map_or(0, String::len),
                    )?;
                    for col in columns.cached.iter().flatten() {
                        charge(
                            std::mem::size_of_val(col)
                                + col.name.len()
                                + col.type_id.len()
                                + col.comment.as_ref().map_or(0, String::len),
                        )?;
                    }
                    Some(ConnectorTablePreparation::new(
                        self.descriptor.catalog_name.clone(),
                        ListedIcebergTable {
                            table: identity.clone(),
                            operation: context.identity().clone(),
                            columns,
                            generation: Arc::clone(&self.generation_owner),
                        },
                    ))
                } else {
                    None
                };
                listed.push(ListedRelation {
                    identity,
                    columns,
                    kind: entry.kind,
                    retention: retention.clone(),
                });
            }
            Ok(Some(listed))
        })
    }

    fn discover_listed_table_async(
        &self,
        request: ConnectorTableRequest,
        observed: novarocks_connector_api::connector::ConnectorTablePreparation,
        projection: novarocks_connector_api::connector::DiscoveryProjection,
        cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_api::connector::DiscoveredRelation, ConnectorError>,
    > {
        Box::pin(self.discover_original(request, Some(observed), projection, cpu))
    }

    fn discover_table_async(
        &self,
        request: ConnectorTableRequest,
        projection: novarocks_connector_api::connector::DiscoveryProjection,
        cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_api::connector::DiscoveredRelation, ConnectorError>,
    > {
        Box::pin(self.discover_original(request, None, projection, cpu))
    }

    fn prepare_source_table(
        &self,
        request: ConnectorTableRequest,
    ) -> novarocks_connector_api::connector::ConnectorTablePreparationFuture<'_> {
        Box::pin(self.prepare_source_table_original(request))
    }

    fn observed_read_references(
        &self,
        original: &ConnectorTableMetadata,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(ConnectorReadReferenceFacts, bool), ConnectorError> {
        self.observation_references(original, context)
    }

    fn bind_observed_input(
        &self,
        first: &ConnectorTableMetadata,
        authorized: &ConnectorTableMetadata,
        window: Option<novarocks_connector_types::ConnectorReadChangeWindow>,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        let input = self.statement_observation(first, context)?;
        let reader = self.statement_observation(authorized, context)?;
        let frozen = input.access.metadata();
        let current = reader.access.metadata();
        if first.identity != authorized.identity
            || frozen.uuid() != current.uuid()
            || match window {
                Some(window) => [window.from_snapshot_id(), window.to_snapshot_id()]
                    .into_iter()
                    .any(|id| current.snapshot_by_id(id).is_none()),
                None => frozen
                    .current_snapshot_id()
                    .is_some_and(|id| current.snapshot_by_id(id).is_none()),
            }
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                "Iceberg statement input is unavailable for the current reader",
            )
            .into());
        }
        let access = input.access.with_authorized_access(&reader.access);
        let request = ConnectorTableRequest {
            table: first.identity.clone(),
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: context.clone(),
        };
        let facts = self.statement_table_facts(request, &access, input.snapshots)?;
        self.create_table_from_observation(facts, creation)
    }

    fn complete_table_observation<'a>(
        &'a self,
        original: &'a ConnectorTableMetadata,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> novarocks_connector_api::connector::ConnectorTablePreparationFuture<'a> {
        Box::pin(self.complete_statement_observation(original, context))
    }

    fn create_observed_snapshot(
        &self,
        original: &ConnectorTableMetadata,
        snapshot_id: i64,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        self.create_statement_snapshot(original, snapshot_id, context, creation)
    }

    fn create_prepared_table(
        &self,
        preparation: novarocks_connector_api::connector::ConnectorTablePreparation,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        let facts =
            preparation.into_facts::<IcebergPreparedTableFacts>(&self.descriptor.catalog_name)?;
        if facts.incarnation != self.incarnation
            || !Arc::ptr_eq(&facts.generation_owner, &self.generation_owner)
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg table preparation belongs to another exact generation",
            )
            .into());
        }
        creation.work(1)?;
        self.validate_context(&facts.request.context)?;
        self.create_table_from_observation(facts, creation)
    }

    fn load_table(
        &self,
        request: ConnectorTableRequest,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        creation.work(1)?;
        self.validate_context(&request.context)?;
        self.ensure_owner(&request.table.catalog_name)?;
        let (table_name, metadata_table_type) =
            resolve_table_request(&request.table.table, request.resolution)?;
        // A metadata load is the Connector's observation boundary for catalog
        // truth. External engines can evolve a REST table without going
        // through this process, so a process-lifetime physical cache entry must
        // not seal an obsolete schema or snapshot into a new SQL statement.
        self.runtime
            .control_state()
            .invalidate_table(&request.table.namespace, &table_name);
        let snapshots = if metadata_table_type.is_some()
            || matches!(
                request.resolution,
                ConnectorTableResolution::HistoricalSnapshot(_)
            ) {
            crate::catalog::SnapshotLoading::All
        } else {
            crate::catalog::SnapshotLoading::Refs
        };
        let loaded = self
            .runtime
            .observe_table_classified_for_request_with_snapshots(
                &request.table.namespace,
                &table_name,
                &request.context,
                snapshots,
            )
            .map_err(classified_control_error)?;
        self.create_table_from_observation(
            IcebergPreparedTableFacts {
                request,
                loaded,
                table_name,
                metadata_table_type,
                snapshots,
                incarnation: self.incarnation,
                generation_owner: Arc::clone(&self.generation_owner),
            },
            creation,
        )
    }
}

#[derive(Clone)]
pub(crate) struct IcebergPreparedTableFacts {
    request: ConnectorTableRequest,
    loaded: crate::loaded_table::IcebergPhysicalTable,
    table_name: String,
    metadata_table_type: Option<MetadataTableType>,
    snapshots: crate::catalog::SnapshotLoading,
    incarnation: LocalConnectorBindingEpoch,
    generation_owner: Arc<GenerationOwner>,
}

struct ListedIcebergTable {
    table: ConnectorTableIdentity,
    operation: novarocks_connector_types::OperationIdentity,
    columns: crate::catalog::CatalogListedColumns,
    generation: Arc<GenerationOwner>,
}

struct DiscoveryFacts {
    request: ConnectorTableRequest,
    source: crate::catalog::ListedColumnSource,
    pointer: Option<String>,
    generation: Arc<GenerationOwner>,
}

struct IcebergPreparedViewFacts {
    request: novarocks_connector_api::connector::ConnectorViewRequest,
    metadata: crate::rest_protocol::view_metadata::ViewMetadata,
    incarnation: LocalConnectorBindingEpoch,
    generation_owner: Arc<GenerationOwner>,
}
impl IcebergMetadata {
    pub(crate) fn prepared_view_facts(
        &self,
        request: novarocks_connector_api::connector::ConnectorViewRequest,
        metadata: crate::rest_protocol::view_metadata::ViewMetadata,
    ) -> novarocks_connector_api::connector::ConnectorViewPreparation {
        novarocks_connector_api::connector::ConnectorViewPreparation::new(
            &self.descriptor,
            self.incarnation,
            IcebergPreparedViewFacts {
                request,
                metadata,
                incarnation: self.incarnation,
                generation_owner: Arc::clone(&self.generation_owner),
            },
        )
    }
    fn validated_view_preparation(
        &self,
        preparation: novarocks_connector_api::connector::ConnectorViewPreparation,
    ) -> Result<
        IcebergPreparedViewFacts,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        let facts = preparation
            .into_facts::<IcebergPreparedViewFacts>(&self.descriptor, self.incarnation)?;
        if facts.incarnation != self.incarnation
            || !Arc::ptr_eq(&facts.generation_owner, &self.generation_owner)
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "prepared view belongs to another exact Iceberg generation",
            )
            .into());
        }
        Ok(facts)
    }

    pub(crate) fn discover_prepared_view_metadata(
        &self,
        preparation: novarocks_connector_api::connector::ConnectorViewPreparation,
        projection: novarocks_connector_api::connector::DiscoveryProjection,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        novarocks_connector_api::connector::DiscoveredRelation,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        let facts = self.validated_view_preparation(preparation)?;
        self.validate_context(&facts.request.context)?;
        let result = crate::catalog_control::views::discover_view_metadata(
            facts.request.view,
            &facts.metadata,
            projection,
            creation,
        )?;
        self.validate_context(&facts.request.context)?;
        Ok(result)
    }

    pub(crate) fn create_prepared_view_metadata(
        &self,
        preparation: novarocks_connector_api::connector::ConnectorViewPreparation,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        novarocks_connector_types::ConnectorViewMetadataValue,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        let facts = self.validated_view_preparation(preparation)?;
        pure_catalog_control(&facts.request.context)
            .map_err(novarocks_connector_types::PureConnectorCompileError::Control)?;
        crate::catalog_control::views::materialize_view_metadata(
            facts.request,
            &facts.metadata,
            creation,
        )
    }
}

impl IcebergPreparedTableFacts {
    pub(crate) fn rewrite_physical_table(&self) -> &crate::iceberg::table::Table {
        &self.loaded.table
    }
}

impl IcebergMetadata {
    async fn statistics_table_object_binding_original(
        &self,
        table: ConnectorTableIdentity,
        resolution: ConnectorTableResolution,
        selector: ConnectorTableObjectSelector,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
        expected: Option<ConnectorTableObjectId>,
        cpu: Arc<dyn novarocks_connector_api::connector::StatisticsCpuPort>,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        self.require_current_table_object_selector(selector, resolution)?;
        let preparation = self
            .prepare_table(ConnectorTableRequest {
                table,
                resolution,
                context,
            })
            .await
            .map_err(|error| {
                if expected.is_some() && error.kind() == ConnectorErrorKind::NotFound {
                    ConnectorError::table_object_binding(
                        ConnectorTableObjectBindingFailure::Missing,
                        "Iceberg table no longer resolves for its durable object binding",
                    )
                } else {
                    error
                }
            })?;
        // The one physical preparation is transferred, never cloned out of
        // an opaque Any. The worker only borrows this stable typed source.
        let facts =
            preparation.into_facts::<IcebergPreparedTableFacts>(&self.descriptor.catalog_name)?;
        self.validate_metadata_binding_generation(&facts)?;
        let source =
            crate::catalog_control::statistics::scoped_cpu::StatisticsCpuOriginal::metadata_binding(
                self.clone(),
                facts,
                expected,
            );
        crate::catalog_control::statistics::scoped_cpu::run_binding(&cpu, &source).await?;
        source.take_binding_result()
    }
    fn validate_metadata_binding_generation(
        &self,
        facts: &IcebergPreparedTableFacts,
    ) -> Result<(), ConnectorError> {
        if facts.incarnation != self.incarnation
            || !Arc::ptr_eq(&facts.generation_owner, &self.generation_owner)
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Statistics table preparation belongs to another exact generation",
            ));
        }
        Ok(())
    }
    pub(crate) fn create_binding_with_snapshot_borrowed(
        &self,
        facts: &IcebergPreparedTableFacts,
        expected: &Option<ConnectorTableObjectId>,
    ) -> Result<(ConnectorTableObjectBinding, Option<i64>), ConnectorError> {
        self.validate_metadata_binding_generation(facts)?;
        let metadata = with_pure_schema_creation(&facts.request.context, |creation| {
            self.create_table_from_observation(facts.clone(), creation)
                .map_err(metadata_creation_error)
        })?;
        let binding = self.table_object_binding_from_metadata(metadata)?;
        if expected.as_ref().is_some_and(|id| id != &binding.object_id) {
            return Err(ConnectorError::table_object_binding(
                ConnectorTableObjectBindingFailure::Replaced,
                "Iceberg table no longer matches its durable object binding",
            ));
        }
        // Same immutable loaded observation, read on this SAME original CPU
        // phase. No handle-token interpretation or second Catalog observation.
        Ok((binding, facts.loaded.table.metadata().current_snapshot_id()))
    }
    async fn discover_original(
        &self,
        request: ConnectorTableRequest,
        observed: Option<novarocks_connector_api::connector::ConnectorTablePreparation>,
        projection: novarocks_connector_api::connector::DiscoveryProjection,
        cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> Result<novarocks_connector_api::connector::DiscoveredRelation, ConnectorError> {
        use crate::catalog_control::statistics::scoped_cpu::{
            DiscoveryPreparation, IcebergMetadataCpuOriginal, run_connector_metadata,
        };
        let context = request.context.clone();
        self.validate_context(&context)?;
        self.ensure_owner(&request.table.catalog_name)?;
        if request.resolution != ConnectorTableResolution::StrictBaseTable {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg discovery requires an exact current base table",
            ));
        }
        let classify = |failure| match failure {
            crate::catalog::TableLoadError::Target(original) if projection.columns.is_some() => {
                use novarocks_connector_api::connector::{
                    DiscoveryTableColumnsStage, DiscoveryTableColumnsUnavailable,
                };
                DiscoveryTableColumnsUnavailable::report(DiscoveryTableColumnsStage::Load, original)
            }
            other => ConnectorError::from(other),
        };
        let (pointer, columns) = if let Some(observed) = observed {
            let listed =
                observed.into_facts::<ListedIcebergTable>(&self.descriptor.catalog_name)?;
            if !Arc::ptr_eq(&listed.generation, &self.generation_owner)
                || &listed.operation != context.identity()
                || listed.table != request.table
            {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "Iceberg listing belongs to another observation",
                ));
            }
            let binding = self
                .runtime
                .resources()
                .planning_binding()
                .for_request(context.clone());
            let (pointer, source) = listed.columns.resolve(binding).await.map_err(classify)?;
            (Some(pointer), source)
        } else {
            let loaded = self
                .runtime
                .observe_discovery_table(&request.table.namespace, &request.table.table, &context)
                .await
                .map_err(classify)?;
            (
                loaded.table.metadata_location().map(str::to_owned),
                crate::catalog::ListedColumnSource::Metadata(loaded.table.metadata_ref()),
            )
        };
        self.validate_context(&context)?;
        let preparation = novarocks_connector_api::connector::ConnectorTablePreparation::new(
            self.descriptor.catalog_name.clone(),
            DiscoveryFacts {
                request,
                pointer,
                source: columns,
                generation: Arc::clone(&self.generation_owner),
            },
        );
        let source = IcebergMetadataCpuOriginal::discovery(
            self.clone(),
            DiscoveryPreparation::Table(preparation),
            projection,
            context,
            cpu.discovery_allocation()?,
        );
        run_connector_metadata(&cpu, &source).await?;
        source.take_discovery_result()
    }

    pub(crate) fn discover_prepared_table(
        &self,
        preparation: novarocks_connector_api::connector::ConnectorTablePreparation,
        projection: novarocks_connector_api::connector::DiscoveryProjection,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        novarocks_connector_api::connector::DiscoveredRelation,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        use novarocks_connector_api::connector::{
            DiscoveredColumn, DiscoveredRelation, DiscoveryRelationKind,
        };
        let facts = preparation.into_facts::<DiscoveryFacts>(&self.descriptor.catalog_name)?;
        if !Arc::ptr_eq(&facts.generation, &self.generation_owner) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg discovery belongs to another generation",
            )
            .into());
        }
        self.validate_context(&facts.request.context)?;
        creation.work(1)?;
        let columns = projection
            .columns
            .map(|projection| facts.source.columns(projection, creation))
            .transpose()?
            .unwrap_or_default();
        let version = facts
            .pointer
            .as_deref()
            .map(|location| DiscoveredColumn::copy_text(location, creation))
            .transpose()?;
        self.validate_context(&facts.request.context)?;
        Ok(DiscoveredRelation {
            connector_column_source: None,
            identity: facts.request.table,
            kind: DiscoveryRelationKind::Table,
            columns,
            view_definition: None,
            version,
            retention: creation.storage(),
        })
    }

    async fn prepare_table_original(
        &self,
        request: ConnectorTableRequest,
    ) -> Result<novarocks_connector_api::connector::ConnectorTablePreparation, ConnectorError> {
        self.prepare_table_observation_original(request, false)
            .await
    }
    async fn prepare_source_table_original(
        &self,
        request: ConnectorTableRequest,
    ) -> Result<novarocks_connector_api::connector::ConnectorTablePreparation, ConnectorError> {
        if !matches!(
            request.resolution,
            ConnectorTableResolution::StrictBaseTable
        ) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "source observation requires an exact base table",
            ));
        }
        self.prepare_table_observation_original(request, true).await
    }
    async fn prepare_table_observation_original(
        &self,
        request: ConnectorTableRequest,
        source_observation: bool,
    ) -> Result<novarocks_connector_api::connector::ConnectorTablePreparation, ConnectorError> {
        self.validate_context(&request.context)?;
        self.ensure_owner(&request.table.catalog_name)?;
        let (table_name, metadata_table_type) =
            resolve_table_request(&request.table.table, request.resolution)?;
        self.runtime
            .control_state()
            .invalidate_table(&request.table.namespace, &table_name);
        let snapshots = if source_observation
            || metadata_table_type.is_some()
            || matches!(
                request.resolution,
                ConnectorTableResolution::HistoricalSnapshot(_)
            ) {
            crate::catalog::SnapshotLoading::All
        } else {
            crate::catalog::SnapshotLoading::Refs
        };
        let loaded = self
            .runtime
            .observe_table_original_for_request_with_snapshots_async(
                &request.table.namespace,
                &table_name,
                &request.context,
                snapshots,
            )
            .await?;
        Ok(
            novarocks_connector_api::connector::ConnectorTablePreparation::new(
                self.descriptor.catalog_name.clone(),
                IcebergPreparedTableFacts {
                    request,
                    loaded,
                    table_name,
                    metadata_table_type,
                    snapshots,
                    incarnation: self.incarnation,
                    generation_owner: Arc::clone(&self.generation_owner),
                },
            ),
        )
    }
    /// Summary ancestry needs complete snapshot metadata from this same original
    /// observation; ordinary catalog projection may request refs only.
    pub(crate) fn prepare_statistics_summary_table(
        &self,
        request: ConnectorTableRequest,
    ) -> novarocks_connector_api::connector::ConnectorTablePreparationFuture<'_> {
        self.prepare_source_table(request)
    }
    pub(crate) fn statistics_read_preparation_bytes() -> Result<usize, ConnectorError> {
        fn bytes<A, B, F>(_: fn(A, B) -> F) -> usize {
            std::mem::size_of::<F>()
        }
        bytes(Self::prepare_source_table_original)
            .checked_add(std::mem::size_of::<IcebergPreparedTableFacts>())
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Internal,
                    "statistics preparation layout overflow",
                )
            })
    }
    pub(crate) fn statistics_read_metadata(
        &self,
        facts: &IcebergPreparedTableFacts,
    ) -> Result<ConnectorTableMetadata, ConnectorError> {
        if facts.incarnation != self.incarnation
            || !Arc::ptr_eq(&facts.generation_owner, &self.generation_owner)
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Statistics read preparation has a foreign exact generation",
            ));
        }
        with_pure_schema_creation(&facts.request.context, |creation| {
            self.create_table_from_observation(facts.clone(), creation)
                .map_err(metadata_creation_error)
        })
    }
    pub(crate) fn create_rewrite_table_borrowed(
        &self,
        facts: &IcebergPreparedTableFacts,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        if facts.incarnation != self.incarnation
            || !Arc::ptr_eq(&facts.generation_owner, &self.generation_owner)
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Rewrite preparation has a foreign exact generation",
            )
            .into());
        }
        self.create_table_from_observation(facts.clone(), creation)
    }
    pub(crate) fn statistics_read_physical(
        facts: &IcebergPreparedTableFacts,
    ) -> &crate::iceberg::table::Table {
        &facts.loaded.table
    }
    pub(crate) fn statistics_binding_future_bytes() -> usize {
        fn bytes<A, B, C, D, E, F, G, H: std::future::Future>(
            _: fn(A, B, C, D, E, F, G) -> H,
        ) -> usize {
            std::mem::size_of::<H>()
        }
        bytes(Self::statistics_table_object_binding_original)
    }
    fn create_table_from_observation(
        &self,
        facts: IcebergPreparedTableFacts,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        let IcebergPreparedTableFacts {
            request,
            loaded,
            table_name,
            metadata_table_type,
            snapshots,
            ..
        } = facts;
        let projection = match request.resolution {
            ConnectorTableResolution::HistoricalSnapshot(snapshot) => {
                TableMetadataProjection::SnapshotTo(snapshot)
            }
            ConnectorTableResolution::StrictBaseTable
            | ConnectorTableResolution::ConnectorReadAlias => TableMetadataProjection::Current,
        };
        build_table_metadata(
            TableMetadataBuildInput {
                descriptor: &self.descriptor,
                incarnation: self.incarnation,
                request,
                loaded,
                table_name,
                metadata_table_type,
                snapshots,
                projection,
            },
            creation,
        )
    }
}

/// The read projection is separate from the real metadata used by control
/// handles. Snapshot sources never supply Current write defaults, target types
/// or partition membership.
#[derive(Clone, Copy)]
pub(crate) enum TableMetadataProjection {
    Current,
    SnapshotTo(i64),
    CurrentSnapshotTo(i64),
}

pub(crate) struct TableMetadataBuildInput<'a> {
    pub(crate) descriptor: &'a CatalogConnectorBinding,
    pub(crate) incarnation: LocalConnectorBindingEpoch,
    pub(crate) request: ConnectorTableRequest,
    pub(crate) loaded: crate::loaded_table::IcebergPhysicalTable,
    pub(crate) table_name: String,
    pub(crate) metadata_table_type: Option<MetadataTableType>,
    pub(crate) snapshots: crate::catalog::SnapshotLoading,
    pub(crate) projection: TableMetadataProjection,
}

/// Project the full public metadata once in the caller's original CPU turn.
/// The opaque control payload always describes the actual observed metadata.
pub(crate) fn build_table_metadata(
    input: TableMetadataBuildInput<'_>,
    creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
) -> Result<
    ConnectorTableMetadata,
    novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
> {
    build_table_metadata_with_domains(input, creation).map(|(metadata, _)| metadata)
}

/// Keep the declarations available to a prepared source in this same observation.
pub(crate) fn build_table_metadata_with_domains(
    input: TableMetadataBuildInput<'_>,
    creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
) -> Result<
    (
        ConnectorTableMetadata,
        crate::scalar_integer_domain::ScalarIntegerDomains,
    ),
    novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
> {
    let TableMetadataBuildInput {
        descriptor,
        incarnation,
        request,
        loaded,
        table_name,
        metadata_table_type,
        snapshots,
        projection,
    } = input;
    let metadata = loaded.table.metadata();
    crate::schema_capability::check_metadata_defaults(metadata)?;
    if matches!(
        metadata_table_type,
        Some(MetadataTableType::Manifests | MetadataTableType::AllManifests)
    ) {
        crate::typed_read::system_table::require_supported_manifests_format(
            metadata.format_version(),
        )?;
    }
    let (definition_schema, projected_snapshot, snapshot_source) = match projection {
        TableMetadataProjection::Current => (
            metadata.current_schema().clone(),
            metadata.current_snapshot_id(),
            false,
        ),
        TableMetadataProjection::SnapshotTo(snapshot_id)
        | TableMetadataProjection::CurrentSnapshotTo(snapshot_id) => {
            if metadata_table_type.is_some() {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "Snapshot-source metadata requires a base table",
                )
                .into());
            }
            let schema = if matches!(projection, TableMetadataProjection::CurrentSnapshotTo(_)) {
                crate::change_planning::SourceSchema::Current.resolve(metadata, snapshot_id)?
            } else {
                crate::change_planning::resolved_window_schema(metadata, snapshot_id)?
            };
            (schema, Some(snapshot_id), true)
        }
    };
    let table_comment = metadata.properties().get("comment").cloned();
    let integer_domains = crate::schema_mapping::nominal_declaration::from_metadata(metadata)?;
    let mut base_schema = crate::scalar_integer_domain::sql_schema_from_document(
        definition_schema.as_ref(),
        &integer_domains,
    )?;
    // Carry the same frozen field facts a scan output schema carries, so the
    // admitted projection and the scan the connector later returns stay
    // field-for-field identical.
    base_schema = crate::schema_mapping::annotate_read_schema_from_scan_model(
        &base_schema,
        &iceberg_schema_def(definition_schema.as_ref()),
    )
    .map_err(corrupt)?;
    let metadata_columns = read_metadata_column_names(metadata, &definition_schema);
    let table_info = IcebergTableInfo {
        catalog: descriptor.catalog_name.as_str().to_string(),
        namespace: request.table.namespace.to_string(),
        table: table_name.clone(),
        table_uuid: Some(metadata.uuid().to_string()),
        current_snapshot_id: metadata.current_snapshot_id(),
        schema_id: metadata.current_schema_id(),
        location: metadata.location().to_string(),
        schema: iceberg_schema_def(metadata.current_schema()),
        serialized_metadata: Some(
            serde_json::to_string(metadata)
                .map_err(|error| corrupt(format!("serialize Iceberg table metadata: {error}")))?,
        ),
    };
    let payload = IcebergTablePayload {
        credential_set: loaded.credential_set_id().map(|id| *id.as_bytes()),
        namespace: request.table.namespace.to_string(),
        table: table_name.clone(),
        metadata_location: loaded.table.metadata_location().map(str::to_owned),
        table_info: Some(table_info),
        metadata_columns,
        metadata_table_type,
        prepared_files: Vec::new(),
        explicit_files: None,
    };
    let mutation_metadata = if payload.metadata_table_type.is_none() {
        mutation_metadata_schema(metadata, &definition_schema)?
    } else {
        None
    };
    let (schema, execution_schema, metadata_columns) =
        if let Some(metadata_table_type) = payload.metadata_table_type {
            let columns = metadata_table_output_columns(metadata_table_type, metadata, creation)?;
            let schema = metadata_output_schema(&columns).map_err(corrupt)?;
            let execution =
                crate::metadata_batch_reader::metadata_output_execution_schema(&columns, creation)?;
            (schema, execution, Some(columns))
        } else {
            // The table schema exposed to SQL carries the Iceberg metadata
            // pseudo-columns after the storage fields, in exactly the order
            // `projected_schema` uses for scans. Their planning facts are what
            // marks them hidden and row-lineage-owned, so omitting them here
            // would make `_file`, `_pos`, `_row_id` and
            // `_last_updated_sequence_number` unresolvable.
            let mut fields = base_schema.fields().to_vec();
            fields.extend(metadata_arrow_fields(&payload.metadata_columns)?);
            if let Some(mutation) = &mutation_metadata {
                fields.extend(mutation.arrow_fields()?);
            }
            let schema = Arc::new(Schema::new_with_metadata(
                fields,
                base_schema.metadata().clone(),
            ));
            let execution = crate::schema_mapping::catalog_value::table_with_document(
                &integer_domains,
                definition_schema.as_ref(),
                &payload.metadata_columns,
                mutation_metadata.as_ref(),
                creation,
            )?;
            (schema, execution, None)
        };
    let planning_facts = if payload.metadata_table_type.is_some() {
        ConnectorTablePlanningFacts::empty()
    } else {
        let mut metadata_columns = payload.metadata_columns.clone();
        if let Some(mutation) = &mutation_metadata {
            metadata_columns.extend([
                mutation.spec_field().name.clone(),
                mutation.partition_field().name.clone(),
            ]);
        }
        let input = IcebergTablePlanningFactsInput {
            schema: &schema,
            iceberg_schema: Some(definition_schema.as_ref()),
            metadata_columns: &metadata_columns,
            table_metadata: Some(metadata),
            namespace: &request.table.namespace,
            catalog_name: &descriptor.catalog_name,
            context: &request.context,
        };
        if snapshot_source {
            snapshot_source_planning_facts(input)?
        } else {
            let declarations =
                crate::commit::write_shared::canonical_data_write_fields_from_declaration(
                    &integer_domains,
                    metadata.current_schema(),
                    &execution_schema,
                    creation,
                )?;
            table_planning_facts_with_write_inputs(input, &declarations)?
        }
    };
    let definition_facts = if payload.metadata_table_type.is_some() {
        ConnectorTableDefinitionFacts::empty()
    } else {
        crate::table_definition::table_definition_facts(
            &definition_schema,
            &schema,
            &planning_facts,
            table_comment.as_deref(),
        )?
    };
    let statistics_data_version = crate::statistics_codec::statistics_data_version(
        &metadata.uuid().to_string(),
        projected_snapshot,
    );
    let data_projection = crate::typed_read::runtime::IcebergReadProjection::for_state_owner(
        crate::document_storage::keyed::aggregate_state::read_storage_owner(metadata)?,
    );
    let read_projection = if payload.metadata_table_type.is_none()
        && crate::schema_mapping::typed_value::contains_sql_read_projection(
            definition_schema.as_struct().fields(),
            data_projection,
            creation,
        )? {
        Some(crate::schema_mapping::catalog_value::table_read_projection(
            &integer_domains,
            &definition_schema,
            &payload.metadata_columns,
            mutation_metadata.as_ref(),
            data_projection,
            creation,
        )?)
    } else {
        None
    };
    let (execution_schema, original_schema) = match read_projection {
        Some(read) => (read, Some(execution_schema)),
        None => (execution_schema, None),
    };
    let derived_view = if payload.metadata_table_type == Some(MetadataTableType::Files) {
        Some(crate::metadata_partitions_view::definition(
            descriptor.catalog_name.as_str(),
            &request.table.namespace,
            &table_name,
            metadata,
            &execution_schema,
            creation,
        )?)
    } else {
        None
    };
    let observed_source = creation.arc(
        crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts {
            access: Arc::new(crate::loaded_table::IcebergAttemptTableAccess::freeze(loaded.clone()).bind_sql_name(&payload.namespace,&payload.table)),
            snapshots,
            projection,
        },
    )?;
    let source_facts =
        novarocks_connector_api::connector::ConnectorProcessLocalPayload::try_new_with_creation(
            LocalConnectorBindingKey {
                catalog_name: descriptor.catalog_name.clone(),
                incarnation,
            },
            observed_source,
            creation,
        )?;
    let observation = ConnectorTableMetadata::try_new_with_read_projection(
        novarocks_connector_api::connector::ConnectorTableMetadataHeader {
            identity: ConnectorTableIdentity {
                catalog_name: descriptor.catalog_name.clone(),
                namespace: request.table.namespace,
                table: Arc::from(table_name),
            },
            planning_facts,
            definition_facts,
            version: Some(Bytes::copy_from_slice(
                &definition_schema.schema_id().to_le_bytes(),
            )),
            statistics_data_version: Some(statistics_data_version),
            table: ConnectorTableHandle::try_new(
                descriptor.catalog_name.clone(),
                encode_payload(&payload, "table handle")?,
            )?,
        },
        schema,
        execution_schema,
        original_schema.as_ref(),
        creation,
        |ordinal, source, binding, creation| {
            if (metadata_columns.is_some()
                || ordinal
                    .checked_sub(definition_schema.as_struct().fields().len())
                    .and_then(|index| payload.metadata_columns.get(index))
                    .is_some_and(|name| {
                        name == crate::typed_read::IcebergMetadataColumn::FileModifiedTime
                            .column_name()
                    }))
                && crate::temporal::matches_metadata_instant(source, binding)
            {
                return Ok(true);
            }
            let declaration = if let Some(columns) = &metadata_columns {
                columns
                    .get(ordinal)
                    .and_then(|column| column.temporal_declaration())
            } else if let Some(field) = definition_schema.as_struct().fields().get(ordinal) {
                Some(field.field_type.as_ref())
            } else {
                mutation_metadata
                    .as_ref()
                    .filter(|_| {
                        ordinal + 1
                            == definition_schema.as_struct().fields().len()
                                + payload.metadata_columns.len()
                                + 2
                    })
                    .map(|mutation| mutation.partition_field().field_type.as_ref())
            };
            match declaration {
                Some(declaration) => crate::temporal::matches_projection(
                    declaration,
                    source,
                    binding.data_type(),
                    binding.value_type(),
                    &mut |units| {
                        creation
                            .work(units)
                            .map_err(CatalogTemporalLayoutError::Creation)
                    },
                )
                .map_err(CatalogTemporalLayoutError::into_failure),
                None => Ok(false),
            }
        },
    )?
    .with_source_read_facts(source_facts);
    Ok((
        if let Some(view) = derived_view {
            observation.with_derived_view(view)
        } else {
            observation
        },
        integer_domains,
    ))
}

enum CatalogTemporalLayoutError {
    Creation(novarocks_connector_types::PureConnectorCompileError<ConnectorError>),
    Layout(novarocks_scalar_types::ValueTypeError),
}

impl From<novarocks_scalar_types::ValueTypeError> for CatalogTemporalLayoutError {
    fn from(cause: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Layout(cause)
    }
}

impl CatalogTemporalLayoutError {
    fn into_failure(self) -> novarocks_connector_types::PureConnectorCompileError<ConnectorError> {
        match self {
            Self::Creation(cause) => cause,
            Self::Layout(cause) => {
                ConnectorError::new(ConnectorErrorKind::InvalidRequest, cause.to_string()).into()
            }
        }
    }
}

impl ConnectorScanPlanning for IcebergMetadata {
    fn catalog_name(&self) -> &CatalogName {
        &self.descriptor.catalog_name
    }

    fn begin_scan(
        &self,
        table: &ConnectorTableHandle,
        request: ConnectorBeginScanRequest,
    ) -> Result<ConnectorScan, ConnectorError> {
        self.validate_context(&request.context)?;
        validate_static_predicates(&request.static_predicates)?;
        let table = self.table_payload(table)?;
        let output_schema = if table.metadata_table_type.is_some() {
            projected_metadata_schema(&table, &request.projection, &request.context)?
        } else {
            projected_schema(&table, &request.projection)?
        };
        let ConnectorScanSelection::Snapshot(selector) = request.selection;
        let (snapshot_id, table_uuid) = match selector {
            ConnectorReadSelector::Current => {
                let table_info = table.table_info.as_ref().ok_or_else(|| {
                    corrupt("Iceberg current scan is missing its resolved table pin")
                })?;
                (
                    table_info.current_snapshot_id,
                    table_info.table_uuid.clone(),
                )
            }
            selector => {
                let physical = self
                    .runtime
                    .load_table_for_request(&table.namespace, &table.table, &request.context)
                    .map_err(unavailable)?;
                (
                    select_snapshot(physical.table.metadata(), selector)?,
                    Some(physical.table.metadata().uuid().to_string()),
                )
            }
        };
        let predicate_dispositions = request
            .static_predicates
            .iter()
            .map(|predicate| ConnectorPredicateDisposition {
                predicate_id: predicate.id,
                kind: ConnectorPredicateDispositionKind::Unsupported,
            })
            .collect();
        let fact_columns = if table.metadata_table_type.is_some() {
            Vec::new()
        } else {
            scan_fact_columns(&output_schema, &request.projection, &table)?
        };
        let payload = IcebergScanPayload {
            table,
            snapshot_id,
            table_uuid,
            projection: request.projection,
            limit: request.limit,
            purpose: request.purpose.into(),
            fact_columns,
            mode: IcebergScanModeV1::Snapshot,
        };
        ConnectorScan::try_new_snapshot(
            LocalConnectorBindingKey {
                catalog_name: self.descriptor.catalog_name.clone(),
                incarnation: self.incarnation,
            },
            selector,
            ConnectorScanHandle::try_new(
                self.descriptor.catalog_name.clone(),
                encode_payload(&payload, "scan handle")?,
            )?,
            output_schema,
            predicate_dispositions,
        )
    }

    fn plan_splits(
        &self,
        scan: &ConnectorScanHandle,
        request: ConnectorSplitPlanningRequest,
    ) -> Result<ConnectorSplitPlanningResult, ConnectorError> {
        self.validate_context(&request.context)?;
        let scan = self.scan_payload(scan)?;
        if scan.table.metadata_table_type.is_some() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg metadata relations read only through the typed connector split source",
            ));
        }
        let files = self.scan_files(&scan, &request.context)?;
        if !matches!(scan.purpose, IcebergReadPurposeV1::Query)
            && files.iter().any(|file| {
                file.delete_files.iter().any(|delete| {
                    delete.file_content == crate::scan_model::IcebergDeleteFileContent::Equality
                })
            })
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg MV target scan does not support equality deletes yet",
            ));
        }
        crate::planning_facts::validate_planned_files(scan.table.table_info.as_ref(), &files)?;
        let candidate_units_considered = u64::try_from(files.len()).unwrap_or(u64::MAX);
        let name_mapping = split_name_mapping(&scan.table)?;
        let mut remaining = scan.limit;
        let mut leaves = Vec::new();
        for file in files {
            if let Some(rows) = remaining.as_mut() {
                if *rows == 0 {
                    break;
                }
                if let Some(row_count) = file.row_count.and_then(|value| u64::try_from(value).ok())
                {
                    *rows = rows.saturating_sub(row_count);
                }
            }
            let estimated_bytes = u64::try_from(file.size).map_err(|_| {
                corrupt(format!(
                    "Iceberg data file {} has a negative size",
                    file.path
                ))
            })?;
            leaves.push(IcebergFrozenScanUnitPayload {
                data_file: file,
                row_groups: None,
                estimated_bytes: Some(estimated_bytes),
            });
        }
        // Footer reads are FE-side object-store I/O during candidate planning.
        // Bind this exact request before inspecting a file so a vended catalog
        // resolves only through the attempt-local capability rather than the
        // generation-scoped startup binding.
        let planning_binding = self
            .runtime
            .resources()
            .planning_binding()
            .for_request(request.context.clone());
        let leaves = materialize_local_scan_units(
            &planning_binding,
            leaves,
            false,
            &novarocks_connector_api::connector::ConnectorPrepareSplitRequest {
                context: request.context.clone(),
            },
        )?;
        let scan_units_planned = u64::try_from(leaves.len()).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "Iceberg scan unit count overflows u64",
            )
        })?;
        let total_leaf_bytes = leaves
            .iter()
            .try_fold(0_u64, |total, leaf| {
                total.checked_add(leaf.estimated_bytes.unwrap_or(0))
            })
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "Iceberg split cost overflowed",
                )
            })?;
        let target_bytes = request
            .max_split_bytes
            .map(NonZeroU64::get)
            .unwrap_or_else(|| {
                total_leaf_bytes
                    .checked_add(request.target_parallelism.get() as u64 - 1)
                    .and_then(|bytes| bytes.checked_div(request.target_parallelism.get() as u64))
                    .unwrap_or(u64::MAX)
                    .max(1)
            });
        let hard_limit = request.max_split_bytes.map(NonZeroU64::get);
        let mut splits = Vec::new();
        let mut pending = Vec::new();
        let mut pending_bytes = 0_u64;
        for leaf in leaves {
            let leaf_bytes = leaf.estimated_bytes.unwrap_or(0);
            if hard_limit.is_some_and(|limit| leaf_bytes > limit) {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    format!(
                        "Iceberg physical leaf {} exceeds split byte limit",
                        leaf.data_file.path
                    ),
                ));
            }
            let full = pending.len()
                >= novarocks_connector_api::connector::MAX_CONNECTOR_PREPARED_SCAN_UNITS_PER_SPLIT;
            let over_bytes = !pending.is_empty()
                && pending_bytes
                    .checked_add(leaf_bytes)
                    .is_none_or(|value| value > target_bytes);
            if full || over_bytes {
                push_data_split(
                    self,
                    &scan,
                    &name_mapping,
                    &mut splits,
                    std::mem::take(&mut pending),
                    pending_bytes,
                )?;
                pending_bytes = 0;
            }
            pending_bytes = pending_bytes.checked_add(leaf_bytes).ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "Iceberg split cost overflowed",
                )
            })?;
            pending.push(leaf);
        }
        if !pending.is_empty() {
            push_data_split(
                self,
                &scan,
                &name_mapping,
                &mut splits,
                pending,
                pending_bytes,
            )?;
        }
        let composite_splits_planned = u64::try_from(splits.len()).unwrap_or(u64::MAX);
        ConnectorSplitPlanningResult::try_new(
            splits,
            ConnectorSplitPlanningMetrics {
                candidate_units_considered,
                candidate_units_pruned: 0,
                composite_splits_planned,
                scan_units_planned,
            },
        )
    }
}

impl IcebergMetadata {
    /// Resolve one frozen rewrite cohort's source into the exact file set its
    /// artifact froze. The handle deliberately carries no table metadata: the
    /// artifact, not the current snapshot, is the authority for what a rewrite
    /// reads. Returns the position-delete facts when the cohort rewrites
    /// position deletes.
    fn scan_files(
        &self,
        scan: &IcebergScanPayload,
        request_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Vec<IcebergDataFileInfo>, ConnectorError> {
        match (&scan.table.explicit_files, scan.snapshot_id) {
            (Some(files), _) => Ok(files.clone()),
            (None, None) => Ok(Vec::new()),
            (None, Some(snapshot_id)) => {
                let physical = self
                    .runtime
                    .load_table_for_request(
                        &scan.table.namespace,
                        &scan.table.table,
                        request_context,
                    )
                    .map_err(unavailable)?;
                let expected_uuid = scan.table_uuid.as_deref().ok_or_else(|| {
                    corrupt("Iceberg snapshot scan is missing its table incarnation")
                })?;
                if physical.table.metadata().uuid().to_string() != expected_uuid {
                    return Err(corrupt(
                        "Iceberg scan belongs to a different table incarnation",
                    ));
                }
                let table = physical.table;
                let control = request_context.clone();
                let result = self
                    .runtime
                    .resources()
                    .catalog_runtime()
                    .block_on(async move {
                        extract_data_files_with_stats_at_with_control(
                            &table,
                            snapshot_id,
                            Some(&control as &dyn ConnectorOperationControl),
                        )
                        .await
                    });
                self.validate_context(request_context)?;
                result.map_err(unavailable)?.map(|files| {
                    files
                        .into_iter()
                        .map(data_file_with_stats_to_iceberg_data_file_info)
                        .collect()
                })
            }
        }
    }
}

/// Read back the frozen facts a staged write target carries.
///
/// This is the exact inverse of [`IcebergMetadata::staged_write_table_handle`]:
/// a staged CTAS target has no catalog entry, so the metadata a write session
/// would otherwise have loaded travels inside the handle the staged-create
/// capability minted. Decoding it here is the only way that metadata is ever
/// read back, and the handle's owner is checked first so one catalog's staged
/// target cannot be opened against another's generation.
pub(crate) fn staged_target_metadata(
    owner: &CatalogName,
    table: &ConnectorTableHandle,
) -> Result<IcebergStagedTargetMetadata, ConnectorError> {
    if table.owner() != owner {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "staged Iceberg write target belongs to another catalog",
        ));
    }
    let payload: IcebergTablePayload = decode_payload(table.payload(), "staged table handle")?;
    if payload.metadata_table_type.is_some() {
        return Err(corrupt(
            "Iceberg metadata tables cannot be staged write targets",
        ));
    }
    let table_info = payload.table_info.ok_or_else(|| {
        corrupt("staged Iceberg write target is missing its frozen table descriptor")
    })?;
    let serialized = table_info
        .serialized_metadata
        .as_deref()
        .ok_or_else(|| corrupt("staged Iceberg write target is missing frozen metadata"))?;
    let metadata: crate::iceberg::spec::TableMetadata =
        crate::metadata_json::from_metadata_str(serialized).map_err(|error| {
            corrupt(format!(
                "decode staged Iceberg write target metadata: {error}"
            ))
        })?;
    Ok(IcebergStagedTargetMetadata {
        credential_set: payload
            .credential_set
            .map(novarocks_connector_types::CredentialSetId::from_bytes),
        namespace: payload.namespace,
        table: payload.table,
        metadata,
    })
}

/// The frozen target one staged write session opens on.
///
/// A registered table is loaded from the catalog on every session; a staged one
/// cannot be, so this is what a staged handle stands in for.
pub(crate) struct IcebergStagedTargetMetadata {
    pub credential_set: Option<novarocks_connector_types::CredentialSetId>,
    pub namespace: String,
    pub table: String,
    pub metadata: crate::iceberg::spec::TableMetadata,
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct IcebergTablePayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_set: Option<[u8; 16]>,
    pub namespace: String,
    pub table: String,
    /// Exact catalog metadata pointer captured with `table_info`. Staged and
    /// synthetic handles have no committed Current generation.
    pub metadata_location: Option<String>,
    pub table_info: Option<IcebergTableInfo>,
    pub metadata_columns: Vec<String>,
    pub metadata_table_type: Option<MetadataTableType>,
    pub prepared_files: Vec<IcebergDataFileInfo>,
    pub explicit_files: Option<Vec<IcebergDataFileInfo>>,
}

#[derive(Deserialize, Serialize)]
struct IcebergScanPayload {
    table: IcebergTablePayload,
    snapshot_id: Option<i64>,
    table_uuid: Option<String>,
    projection: Vec<usize>,
    limit: Option<u64>,
    purpose: IcebergReadPurposeV1,
    fact_columns: Vec<IcebergScanFactColumnV1>,
    mode: IcebergScanModeV1,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum IcebergScanModeV1 {
    Snapshot,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
enum IcebergReadPurposeV1 {
    Query,
    MvTargetState,
    MvTargetLocator,
}

impl From<ConnectorReadPurpose> for IcebergReadPurposeV1 {
    fn from(value: ConnectorReadPurpose) -> Self {
        match value {
            ConnectorReadPurpose::Query => Self::Query,
            ConnectorReadPurpose::MvTargetState => Self::MvTargetState,
            ConnectorReadPurpose::MvTargetLocator => Self::MvTargetLocator,
        }
    }
}

pub(crate) fn projected_schema(
    table: &IcebergTablePayload,
    projection: &[usize],
) -> Result<SchemaRef, ConnectorError> {
    let serialized = table
        .table_info
        .as_ref()
        .and_then(|table| table.serialized_metadata.as_deref())
        .ok_or_else(|| corrupt("Iceberg table handle has no serialized metadata"))?;
    let metadata: crate::iceberg::spec::TableMetadata =
        crate::metadata_json::from_metadata_str(serialized)
            .map_err(|error| corrupt(format!("decode Iceberg table metadata: {error}")))?;
    projected_schema_with_metadata(table, projection, &metadata)
}

/// Project the scan schema from the already-decoded immutable metadata.
pub(crate) fn projected_schema_with_metadata(
    table: &IcebergTablePayload,
    projection: &[usize],
    metadata: &crate::iceberg::spec::TableMetadata,
) -> Result<SchemaRef, ConnectorError> {
    let table_info = table
        .table_info
        .as_ref()
        .ok_or_else(|| corrupt("Iceberg table handle has no frozen table descriptor"))?;
    let storage_schema = if table_info.schema_id != metadata.current_schema_id() {
        let snapshot_id = table_info.current_snapshot_id.ok_or_else(|| {
            corrupt("Iceberg exact table source has no snapshot for its frozen schema")
        })?;
        metadata
            .snapshot_by_id(snapshot_id)
            .ok_or_else(|| corrupt("Iceberg exact table source snapshot is absent"))?
            .schema(metadata)
            .map_err(|error| corrupt(format!("resolve exact table source schema: {error}")))?
    } else {
        metadata.current_schema().clone()
    };
    let storage = crate::scalar_integer_domain::metadata_sql_schema(metadata, &storage_schema)?;
    // Field IDs survive the Arrow conversion but initial defaults do not, so the
    // frozen schema has to re-stamp them before the scan schema leaves the
    // connector. Readers backfill a missing column from that metadata.
    let storage = match table.table_info.as_ref() {
        Some(table_info) => crate::schema_mapping::annotate_read_schema_from_scan_model(
            &storage,
            &table_info.schema,
        )
        .map_err(corrupt)?,
        None => storage,
    };
    let mut fields = storage.fields().to_vec();
    let metadata_fields = metadata_arrow_fields(&table.metadata_columns)?;
    fields.extend(metadata_fields);
    if let Some(mutation) = mutation_metadata_schema(metadata, &storage_schema)? {
        fields.extend(mutation.arrow_fields()?);
    }
    let indexes = if projection.is_empty() {
        (0..fields.len()).collect::<Vec<_>>()
    } else {
        projection.to_vec()
    };
    let projected = indexes
        .into_iter()
        .map(|index| {
            fields.get(index).cloned().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    format!("Iceberg projection index {index} is outside the table schema"),
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(Schema::new(projected)))
}

fn projected_metadata_schema(
    table: &IcebergTablePayload,
    projection: &[usize],
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<SchemaRef, ConnectorError> {
    // This is the legacy FE scan-negotiation format projection. It performs
    // pure preparation with the original cancellation/deadline control; no
    // memory grant or FE byte budget is minted by this source author.
    let mut request = |_: std::alloc::Layout| {
        if context.is_cancelled() {
            Err(novarocks_scalar_types::CompileControlError::Cancelled)
        } else if Instant::now() >= context.deadline() {
            Err(novarocks_scalar_types::CompileControlError::DeadlineExceeded)
        } else {
            Ok(())
        }
    };
    let mut work = |_: usize| {
        if context.is_cancelled() {
            Err(novarocks_scalar_types::CompileControlError::Cancelled)
        } else if Instant::now() >= context.deadline() {
            Err(novarocks_scalar_types::CompileControlError::DeadlineExceeded)
        } else {
            Ok(())
        }
    };
    let mut creation =
        novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut work,
        );
    let metadata_table_type = table.metadata_table_type.ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Iceberg metadata schema requires a metadata table type",
        )
    })?;
    let serialized = table
        .table_info
        .as_ref()
        .and_then(|table| table.serialized_metadata.as_deref())
        .ok_or_else(|| corrupt("Iceberg metadata alias has no serialized table metadata"))?;
    let metadata: crate::iceberg::spec::TableMetadata =
        crate::metadata_json::from_metadata_str(serialized)
            .map_err(|error| corrupt(format!("decode Iceberg table metadata: {error}")))?;
    let columns = metadata_table_output_columns(metadata_table_type, &metadata, &mut creation)
        .map_err(metadata_creation_error)?;
    let schema = metadata_output_schema(&columns).map_err(corrupt)?;
    if projection.is_empty() {
        return Ok(schema);
    }
    let fields = projection
        .iter()
        .map(|index| {
            schema.fields().get(*index).cloned().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    format!("metadata projection index {index} is outside the visible schema"),
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

pub(crate) fn metadata_arrow_fields(names: &[String]) -> Result<Vec<Arc<Field>>, ConnectorError> {
    use crate::typed_read::{
        ALWAYS_BOUND_METADATA_COLUMNS, IcebergMetadataColumn, ROW_LINEAGE_METADATA_COLUMNS,
    };
    names
        .iter()
        .map(|name| {
            let metadata = ALWAYS_BOUND_METADATA_COLUMNS
                .into_iter()
                .chain(ROW_LINEAGE_METADATA_COLUMNS)
                .chain(crate::typed_read::schema_binding::SQL_METADATA_COLUMNS)
                .find(|metadata| metadata.column_name() == name)
                .ok_or_else(|| corrupt(format!("unknown Iceberg metadata column `{name}`")))?;
            let data_type = match metadata {
                IcebergMetadataColumn::Path
                | IcebergMetadataColumn::FilePath
                | IcebergMetadataColumn::PartitionPath => arrow::datatypes::DataType::Utf8,
                IcebergMetadataColumn::PublicRowId | IcebergMetadataColumn::PublicSequence => {
                    arrow::datatypes::DataType::Int64
                }
                IcebergMetadataColumn::FileModifiedTime => arrow::datatypes::DataType::Timestamp(
                    arrow::datatypes::TimeUnit::Microsecond,
                    Some("UTC".into()),
                ),
                IcebergMetadataColumn::RowPosition
                | IcebergMetadataColumn::RowId
                | IcebergMetadataColumn::LastUpdatedSequenceNumber => {
                    arrow::datatypes::DataType::Int64
                }
                IcebergMetadataColumn::IsDeleted => {
                    return Err(corrupt(format!(
                        "Iceberg metadata column `{name}` is not stated to SQL"
                    )));
                }
            };
            // The NULL contract is the column's own: the read binding mints the
            // handle a frozen read publishes from the same owner, so the type a
            // scan is planned with is exactly the type its read publishes.
            Ok(Arc::new(
                Field::new(name, data_type, metadata.nullable()).with_metadata(HashMap::from([(
                    novarocks_connector_types::CONNECTOR_FIELD_HIDDEN_FROM_SQL.to_string(),
                    "true".to_string(),
                )])),
            ))
        })
        .collect()
}

fn scan_fact_columns(
    output_schema: &SchemaRef,
    projection: &[usize],
    table: &IcebergTablePayload,
) -> Result<Vec<IcebergScanFactColumnV1>, ConnectorError> {
    let Some(table_info) = table.table_info.as_ref() else {
        return Ok(Vec::new());
    };
    let indexes = if projection.is_empty() {
        (0..output_schema.fields().len()).collect::<Vec<_>>()
    } else {
        projection.to_vec()
    };
    if indexes.len() != output_schema.fields().len() {
        return Err(corrupt(
            "Iceberg output schema does not match its frozen projection",
        ));
    }
    let mut columns = indexes
        .into_iter()
        .zip(output_schema.fields())
        .filter_map(|(ordinal, field)| {
            if ordinal >= table_info.schema.fields.len()
                && field
                    .metadata()
                    .contains_key(novarocks_connector_types::CONNECTOR_FIELD_HIDDEN_FROM_SQL)
            {
                return None;
            }
            Some((ordinal, field))
        })
        .map(|(ordinal, field)| {
            let field_ordinal = u32::try_from(ordinal).map_err(|_| {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "Iceberg table-schema ordinal does not fit u32",
                )
            })?;
            let frozen = table_info.schema.fields.get(ordinal).ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    format!("Iceberg projection index {ordinal} is outside the frozen schema"),
                )
            })?;
            if !frozen.name.eq_ignore_ascii_case(field.name()) {
                return Err(corrupt(
                    "Iceberg frozen table schema disagrees with its output schema",
                ));
            }
            Ok(IcebergScanFactColumnV1 {
                field_ordinal,
                field_id: frozen.field_id,
                canonical_name: frozen.name.to_ascii_lowercase(),
                scalar_type: scan_fact_scalar_type(field.data_type()),
                nullable: field.is_nullable(),
            })
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;
    columns.sort_by_key(|column| column.field_ordinal);
    Ok(columns)
}

fn split_name_mapping(table: &IcebergTablePayload) -> Result<Option<String>, ConnectorError> {
    let Some(serialized) = table
        .table_info
        .as_ref()
        .and_then(|table| table.serialized_metadata.as_deref())
    else {
        return Ok(None);
    };
    let metadata: crate::iceberg::spec::TableMetadata =
        crate::metadata_json::from_metadata_str(serialized)
            .map_err(|error| corrupt(format!("decode Iceberg name mapping metadata: {error}")))?;
    metadata
        .properties()
        .get(crate::iceberg::spec::TableProperties::PROPERTY_DEFAULT_NAME_MAPPING)
        .map(|mapping| canonical_split_name_mapping(mapping))
        .transpose()
}

fn push_data_split(
    connector: &IcebergMetadata,
    scan: &IcebergScanPayload,
    name_mapping: &Option<String>,
    splits: &mut Vec<ConnectorSplit>,
    units: Vec<IcebergFrozenScanUnitPayload>,
    estimated_bytes: u64,
) -> Result<(), ConnectorError> {
    let payload = SplitPayload {
        version: ICEBERG_SPLIT_V5,
        owner_catalog_name: connector.descriptor.catalog_name.as_str().to_string(),
        incarnation: connector.incarnation.to_bytes(),
        namespace: scan.table.namespace.clone(),
        table: scan.table.table.clone(),
        snapshot_id: scan.snapshot_id,
        table_uuid: scan.table_uuid.clone(),
        schema_id: scan.table.table_info.as_ref().map(|table| table.schema_id),
        units,
        projection: scan.projection.clone(),
        limit: scan.limit,
        fact_columns: scan.fact_columns.clone(),
        name_mapping: name_mapping.clone(),
        metadata: None,
    };
    let payload = encode_payload(&payload, "split")?;
    let split = ConnectorSplit::try_new(
        connector.descriptor.catalog_name.clone(),
        format!(
            "{}-{}",
            scan.snapshot_id
                .map(|snapshot| snapshot.to_string())
                .unwrap_or_else(|| "explicit".to_string()),
            splits.len()
        ),
        payload,
        Some(estimated_bytes),
    )?;
    splits.push(split);
    Ok(())
}

fn snapshot_at_or_before(
    metadata: &crate::iceberg::spec::TableMetadata,
    millis: i64,
) -> Option<i64> {
    novarocks_connector_types::snapshot_at_time(
        metadata
            .history()
            .iter()
            .map(|entry| (entry.timestamp_ms(), entry.snapshot_id)),
        millis,
    )
}

fn select_snapshot(
    metadata: &crate::iceberg::spec::TableMetadata,
    selector: ConnectorReadSelector,
) -> Result<Option<i64>, ConnectorError> {
    match selector {
        ConnectorReadSelector::Current => Ok(metadata.current_snapshot_id()),
        ConnectorReadSelector::SnapshotId(snapshot_id) => metadata
            .snapshot_by_id(snapshot_id)
            .map(|_| Some(snapshot_id))
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    format!("Iceberg snapshot {snapshot_id} does not exist"),
                )
            }),
        ConnectorReadSelector::TimestampMicros(timestamp) => {
            let millis = timestamp.div_euclid(1_000);
            snapshot_at_or_before(metadata, millis)
                .map(Some)
                .ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::NotFound,
                        "no Iceberg snapshot exists at the requested timestamp",
                    )
                })
        }
    }
}

pub(crate) fn is_metadata_table_alias(requested: &str) -> bool {
    requested
        .rsplit_once('$')
        .is_some_and(|(_, suffix)| parse_metadata_table_type(suffix).is_some())
}

fn resolve_table_request(
    requested: &str,
    resolution: ConnectorTableResolution,
) -> Result<(String, Option<MetadataTableType>), ConnectorError> {
    let alias = requested.rsplit_once('$').and_then(|(table, suffix)| {
        parse_metadata_table_type(suffix).map(|metadata_type| (table.to_string(), metadata_type))
    });
    match (resolution, alias) {
        (
            ConnectorTableResolution::StrictBaseTable
            | ConnectorTableResolution::HistoricalSnapshot(_),
            Some(_),
        ) => Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "strict Iceberg table resolution does not accept metadata aliases",
        )),
        (
            ConnectorTableResolution::StrictBaseTable
            | ConnectorTableResolution::HistoricalSnapshot(_),
            None,
        ) => Ok((requested.to_string(), None)),
        (ConnectorTableResolution::ConnectorReadAlias, Some(alias)) => Ok((alias.0, Some(alias.1))),
        (ConnectorTableResolution::ConnectorReadAlias, None) => Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Iceberg connector read alias must use `<table>$<metadata-type>`",
        )),
    }
}

fn parse_metadata_table_type(value: &str) -> Option<MetadataTableType> {
    match value.trim().to_ascii_uppercase().as_str() {
        "FILES" => Some(MetadataTableType::Files),
        "MANIFESTS" => Some(MetadataTableType::Manifests),
        "ALL_ENTRIES" => Some(MetadataTableType::AllEntries),
        "ALL_MANIFESTS" => Some(MetadataTableType::AllManifests),
        "PROPERTIES" => Some(MetadataTableType::Properties),
        "METADATA_LOG_ENTRIES" => Some(MetadataTableType::MetadataLogEntries),
        "LOGICAL_ICEBERG_METADATA" | "ENTRIES" => Some(MetadataTableType::LogicalIcebergMetadata),
        "SNAPSHOTS" => Some(MetadataTableType::Snapshots),
        "HISTORY" => Some(MetadataTableType::History),
        "REFS" => Some(MetadataTableType::Refs),
        _ => None,
    }
}

fn read_reference_facts(
    metadata: &crate::iceberg::spec::TableMetadata,
) -> Result<ConnectorReadReferenceFacts, ConnectorError> {
    read_reference_facts_with_coverage(metadata, true)
}

fn read_reference_facts_with_coverage(
    metadata: &crate::iceberg::spec::TableMetadata,
    complete: bool,
) -> Result<ConnectorReadReferenceFacts, ConnectorError> {
    ConnectorReadReferenceFacts::try_new(
        metadata
            .snapshots()
            .map(|snapshot| snapshot.snapshot_id())
            .collect(),
        metadata
            .history()
            .iter()
            .filter(|entry| complete || metadata.snapshot_by_id(entry.snapshot_id).is_some())
            .map(|entry| ConnectorReadSnapshotLogEntry {
                snapshot_id: entry.snapshot_id,
                timestamp_millis: entry.timestamp_ms(),
            })
            .collect(),
        metadata
            .refs()
            .iter()
            .map(|(name, reference)| ConnectorReadNamedReference {
                name: Arc::from(name.as_str()),
                kind: if reference.is_branch() {
                    ConnectorReadReferenceKind::Branch
                } else {
                    ConnectorReadReferenceKind::Tag
                },
                snapshot_id: reference.snapshot_id,
            })
            .collect(),
        metadata.current_snapshot_id(),
    )
}

pub(crate) fn mutation_metadata_schema(
    metadata: &crate::iceberg::spec::TableMetadata,
    schema: &crate::iceberg::spec::Schema,
) -> Result<Option<crate::typed_read::schema_binding::MutationMetadataSchema>, ConnectorError> {
    (metadata.format_version() >= crate::iceberg::spec::FormatVersion::V2)
        .then(|| {
            crate::typed_read::schema_binding::MutationMetadataSchema::try_new(metadata, schema)
        })
        .transpose()
}

pub(crate) fn read_metadata_column_names(
    metadata: &crate::iceberg::spec::TableMetadata,
    schema: &crate::iceberg::spec::Schema,
) -> Vec<String> {
    let mut metadata_columns = metadata_column_names(metadata);
    metadata_columns.extend(
        crate::typed_read::IcebergMetadataColumn::public_for_schema(
            schema,
            row_lineage_enabled(metadata),
        )
        .map(|column| column.column_name().to_owned()),
    );
    metadata_columns
}

pub(crate) fn metadata_column_names(metadata: &crate::iceberg::spec::TableMetadata) -> Vec<String> {
    let mut columns = vec!["_file".to_string(), "_pos".to_string()];
    if row_lineage_enabled(metadata) {
        columns.push("_row_id".to_string());
        columns.push("_last_updated_sequence_number".to_string());
    }
    columns
}

fn encode_payload(payload: &impl Serialize, subject: &str) -> Result<Bytes, ConnectorError> {
    let payload = serde_json::to_vec(payload).map_err(|error| {
        ConnectorError::new(
            ConnectorErrorKind::Internal,
            format!("serialize Iceberg {subject}: {error}"),
        )
    })?;
    Ok(Bytes::from(payload))
}

fn decode_payload<T: for<'de> Deserialize<'de>>(
    payload: &[u8],
    subject: &str,
) -> Result<T, ConnectorError> {
    crate::metadata_json::from_slice(payload).map_err(|error| {
        ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            format!("decode Iceberg {subject}: {error}"),
        )
    })
}

fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message.into())
}

fn unavailable(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unavailable, message.into())
        .with_retryable_before_progress()
}

/// Rebuild a control-runtime error that kept its classification. Only
/// `Unavailable` is retryable before progress; a classified absence or
/// rejection is terminal for the request that raised it.
fn classified_control_error((kind, message): (ConnectorErrorKind, String)) -> ConnectorError {
    match kind {
        ConnectorErrorKind::Unavailable => unavailable(message),
        kind => ConnectorError::new(kind, message),
    }
}

pub(crate) fn metadata_creation_error(
    cause: novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
) -> ConnectorError {
    match cause {
        novarocks_connector_types::PureConnectorCompileError::Connector(cause) => cause,
        novarocks_connector_types::PureConnectorCompileError::Control(cause) => {
            ConnectorError::compile_interruption(cause)
        }
    }
}

pub(crate) fn pure_catalog_control(
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(), novarocks_scalar_types::CompileControlError> {
    if context.is_cancelled() {
        Err(novarocks_scalar_types::CompileControlError::Cancelled)
    } else if Instant::now() >= context.deadline() {
        Err(novarocks_scalar_types::CompileControlError::DeadlineExceeded)
    } else {
        Ok(())
    }
}

/// Use the original FE/connector cancellation and deadline observations. This
/// pure preparation creates no capacity authority or retained-memory invoice.
pub(crate) fn with_pure_schema_creation<T>(
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
    operation: impl FnOnce(
        &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<T, ConnectorError>,
) -> Result<T, ConnectorError> {
    let mut request = |_: std::alloc::Layout| pure_catalog_control(context);
    let mut work = |_: usize| pure_catalog_control(context);
    let mut creation =
        novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut work,
        );
    creation.work(0).map_err(metadata_creation_error)?;
    let result = operation(&mut creation)?;
    creation.work(0).map_err(metadata_creation_error)?;
    Ok(result)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod plan_splits_pruning_tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_connector_types::{CatalogName, ConnectorName};
    use novarocks_fs::{FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner};

    use super::*;
    use crate::access_binding::IcebergReadBinding;
    use crate::catalog_control::IcebergCatalogControlState;
    use crate::iceberg::spec::{
        FormatVersion, NestedField, Operation, PartitionSpec, PrimitiveType, Schema, Snapshot,
        SnapshotReference, SnapshotRetention, SortOrder, Summary, TableMetadataBuilder, Type,
    };
    use crate::resources::IcebergMetadataResources;
    pub(super) fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(30),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("request context")
    }

    pub(super) fn connector() -> (
        tokio::runtime::Runtime,
        crate::testkit::rest_catalog::RestTestCatalog,
        IcebergMetadata,
    ) {
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let origin = warehouse.uri();
        let (executor, connector) = connector_with_catalog_at(
            "rest",
            origin.strip_prefix("http://").unwrap(),
            warehouse.path(),
        );
        (executor, warehouse, connector)
    }

    pub(super) fn connector_with_catalog(
        catalog_type: &str,
        address: &str,
    ) -> (tokio::runtime::Runtime, tempfile::TempDir, IcebergMetadata) {
        let warehouse = tempfile::tempdir().expect("warehouse");
        let (executor, connector) =
            connector_with_catalog_at(catalog_type, address, warehouse.path());
        (executor, warehouse, connector)
    }

    pub(super) fn connector_with_catalog_at(
        catalog_type: &str,
        address: &str,
        warehouse: &std::path::Path,
    ) -> (tokio::runtime::Runtime, IcebergMetadata) {
        connector_with_delegation_at(
            catalog_type,
            address,
            warehouse,
            crate::catalog_runtime::RestAccessDelegationMode::Static,
        )
    }

    pub(super) fn connector_with_delegation_at(
        catalog_type: &str,
        address: &str,
        warehouse: &std::path::Path,
        delegation: crate::catalog_runtime::RestAccessDelegationMode,
    ) -> (tokio::runtime::Runtime, IcebergMetadata) {
        let executor = tokio::runtime::Runtime::new().expect("runtime");
        let mut properties = vec![
            ("iceberg.catalog.type".to_string(), catalog_type.to_string()),
            (
                "iceberg.catalog.warehouse".to_string(),
                warehouse.display().to_string(),
            ),
        ];
        if catalog_type == "hive" {
            properties.push((
                "hive.metastore.uris".to_string(),
                format!("thrift://{address}"),
            ));
        } else if catalog_type == "rest" {
            properties.push((
                "iceberg.catalog.uri".to_string(),
                format!("http://{address}"),
            ));
        }
        let configuration = crate::catalog_config::parse_catalog_configuration("ice", &properties)
            .expect("configuration");
        let binding = IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(executor.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(executor.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(executor.handle().clone())),
        );
        let resources = IcebergMetadataResources::new(binding, executor.handle().clone());
        let runtime = Arc::new(
            IcebergMetadataContext::try_new_with_rest_access_delegation(
                IcebergCatalogControlState::new(configuration),
                resources,
                delegation,
            )
            .expect("control runtime"),
        );
        let connector = IcebergMetadata::new(
            CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").expect("connector"),
                catalog_name: CatalogName::parse("ice").expect("instance"),
            },
            LocalConnectorBindingEpoch::from_bytes([7; 16]),
            runtime,
        );
        (executor, connector)
    }

    #[test]
    fn selected_source_uses_the_original_dev_observation_and_only_completes_missing_edges() {
        use crate::rest_protocol::test_server::{Reply, Script, TestServer};
        use novarocks_connector_api::connector::{
            ConnectorMvSourceChoice as Choice, ConnectorMvSourceWindow as Relation,
        };
        use serde_json::json;

        let snapshot = |id, parent: Option<i64>, sequence| {
            let mut value = json!({
                "snapshot-id": id, "timestamp-ms": 1000 + sequence, "sequence-number": sequence,
                "manifest-list": format!("file:///tmp/selected-source/list-{id}.avro"),
                "summary": {"operation": "append"}, "schema-id": 0,
            });
            if let Some(parent) = parent {
                value["parent-snapshot-id"] = json!(parent);
            }
            value
        };
        let full = json!({
            "metadata-location": "file:///tmp/selected-source/v17.json",
            "metadata": {
                "format-version": 2,
                "table-uuid": "b6f3d296-e284-415b-abbb-46411bea3ec6",
                "location": "file:///tmp/selected-source",
                "last-sequence-number": 3, "last-updated-ms": 3000,
                "last-column-id": 2,
                "schemas": [
                    {"type": "struct", "schema-id": 0, "fields": [
                        {"id": 1, "name": "old", "required": true, "type": "long"}
                    ]},
                    {"type": "struct", "schema-id": 1, "fields": [
                        {"id": 1, "name": "new", "required": true, "type": "long"}
                    ]}
                ],
                "current-schema-id": 1,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "default-spec-id": 0, "last-partition-id": 999,
                "properties": {},
                "current-snapshot-id": 101,
                "snapshots": [snapshot(101, None, 1), snapshot(105, Some(101), 2), snapshot(102, Some(105), 3)],
                "snapshot-log": [
                    {"timestamp-ms": 1001, "snapshot-id": 101},
                    {"timestamp-ms": 2000, "snapshot-id": 105},
                    {"timestamp-ms": 2000, "snapshot-id": 102},
                    {"timestamp-ms": 3000, "snapshot-id": 101}
                ],
                "refs": {
                    "main": {"snapshot-id": 101, "type": "branch"},
                    "dev": {"snapshot-id": 102, "type": "branch"},
                    "release": {"snapshot-id": 102, "type": "tag"}
                },
                "metadata-log": [],
                "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0
            }
        });
        let mut refs = full.clone();
        refs["metadata"]["snapshots"]
            .as_array_mut()
            .unwrap()
            .remove(1);
        let server = TestServer::start(
            Script::new()
                .on("GET", "/v1/config", Reply::config(&[], &[], None))
                .on_sequence(
                    "GET",
                    "/v1/namespaces/db/tables/t",
                    vec![Reply::json(200, &refs), Reply::json(200, &full)],
                ),
        );
        let uri = server.url();
        let (executor, _warehouse, connector) =
            connector_with_catalog("rest", uri.strip_prefix("http://").unwrap());
        executor.block_on(async {
            let ctx = context();
            let request = ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: connector.descriptor.catalog_name.clone(),
                    namespace: "db".into(),
                    table: "t".into(),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: ctx.clone(),
            };
            let create = |prepared| {
                with_pure_schema_creation(&ctx, |creation| {
                    connector
                        .create_prepared_table(prepared, creation)
                        .map_err(metadata_creation_error)
                })
                .unwrap()
            };
            let original = create(connector.prepare_table(request).await.unwrap());
            let projected = with_pure_schema_creation(&ctx, |creation| {
                connector
                    .create_observed_snapshot(&original, 102, &ctx, creation)
                    .map_err(metadata_creation_error)
            })
            .unwrap();
            assert!(original.schema().column_with_name("new").is_some());
            assert!(projected.schema().column_with_name("old").is_some());
            let compare = |observed: &ConnectorTableMetadata, from, to, choice| {
                let window = prepared_source_fixture_window(&connector, &original, "db", from, to);
                connector.mv_selected_source_window_evidence(
                    observed,
                    window.from_revision().unwrap(),
                    window.to_revision(),
                    choice,
                    &ctx,
                )
            };
            let dev = Choice::Branch("dev");
            assert!(compare(&projected, 101, 102, dev).is_err());
            let direct = compare(&original, 105, 102, dev).unwrap();
            assert_eq!(direct.relation, Relation::Advanced);
            assert!(!direct.missing_body);
            let partial = compare(&original, 101, 102, dev).unwrap();
            assert!(partial.missing_body && partial.observed_change);
            assert_eq!(
                server
                    .requests_to("GET", "/v1/namespaces/db/tables/t")
                    .len(),
                1
            );
            let complete = create(
                connector
                    .complete_table_observation(&original, ctx.clone())
                    .await
                    .unwrap(),
            );
            for choice in [dev, Choice::Tag("release"), Choice::Snapshot(102)] {
                let evidence = compare(&complete, 101, 102, choice).unwrap();
                assert_eq!(evidence.relation, Relation::Advanced);
                assert_eq!(
                    (evidence.first_switch_ms, evidence.first_change_ms),
                    (None, None)
                );
            }
            for choice in [
                Choice::Current,
                Choice::Branch("main"),
                Choice::Tag("dev"),
                Choice::TimestampMillis(1999),
            ] {
                assert_eq!(
                    compare(&complete, 101, 102, choice).unwrap().relation,
                    Relation::Unproven
                );
            }
            let cutoff = Choice::TimestampMillis(2000);
            assert!(compare(&original, 101, 105, cutoff).unwrap().missing_body);
            // At 2000 the log switches to 105 and then to 102. A time
            // pointer selects 105 until the rollback to 101 at 3000.
            for choice in [cutoff, Choice::TimestampMillis(2999)] {
                let observed = compare(&complete, 101, 105, choice).unwrap();
                assert_eq!(observed.relation, Relation::Advanced);
                assert_eq!(observed.first_switch_ms, Some(2000));
                assert_eq!(observed.first_change_ms, Some(2000));
                assert_eq!(
                    compare(&complete, 101, 102, choice).unwrap().relation,
                    Relation::Unproven
                );
            }
            assert_eq!(
                compare(&complete, 101, 101, Choice::TimestampMillis(3000))
                    .unwrap()
                    .relation,
                Relation::Equivalent
            );
            assert_eq!(
                compare(&complete, 102, 101, Choice::Current)
                    .unwrap()
                    .relation,
                Relation::Unproven
            );
        });
        let requests = server.requests_to("GET", "/v1/namespaces/db/tables/t");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].query(), Some("snapshots=refs"));
        assert!(requests[1].query().is_none());
    }

    #[test]
    fn rest_statement_history_supplement_requires_the_same_frozen_location() {
        use crate::rest_protocol::test_server::{Reply, Script, TestServer};
        use serde_json::json;

        let snapshot = |id, timestamp, schema| {
            json!({
                "snapshot-id": id, "timestamp-ms": timestamp, "sequence-number": id,
                "manifest-list": format!("file:///tmp/statement-observation/list-{id}.avro"),
                "summary": {"operation": "append"}, "schema-id": schema,
            })
        };
        let full = json!({
            "metadata-location": "file:///tmp/statement-observation/v17.json",
            "metadata": {
                "format-version": 2,
                "table-uuid": "b6f3d296-e284-415b-abbb-46411bea3ec6",
                "location": "file:///tmp/statement-observation",
                "last-sequence-number": 20, "last-updated-ms": 2000,
                "last-column-id": 2,
                "schemas": [
                    {"type": "struct", "schema-id": 0, "fields": [
                        {"id": 1, "name": "x", "required": true, "type": "long"}
                    ]},
                    {"type": "struct", "schema-id": 1, "fields": [
                        {"id": 1, "name": "x", "required": true, "type": "long"},
                        {"id": 2, "name": "added", "required": false, "type": "long"}
                    ]}
                ],
                "current-schema-id": 1,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "default-spec-id": 0, "last-partition-id": 999,
                "properties": {},
                "current-snapshot-id": 20,
                "snapshots": [snapshot(10, 1000, 0), snapshot(20, 2000, 1)],
                "snapshot-log": [
                    {"timestamp-ms": 1000, "snapshot-id": 10},
                    {"timestamp-ms": 2000, "snapshot-id": 20}
                ],
                "refs": {"main": {"snapshot-id": 20, "type": "branch"}},
                "metadata-log": [],
                "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0
            }
        });
        let mut refs = full.clone();
        refs["metadata"]["snapshots"] = json!([snapshot(20, 2000, 1)]);
        let mut advanced = full.clone();
        advanced["metadata-location"] = json!("file:///tmp/statement-observation/v18.json");
        let mut unproved = full.clone();
        unproved
            .as_object_mut()
            .unwrap()
            .remove("metadata-location");
        let server = TestServer::start(
            Script::new()
                .on("GET", "/v1/config", Reply::config(&[], &[], None))
                .on_sequence(
                    "GET",
                    "/v1/namespaces/db/tables/t",
                    vec![
                        Reply::json(200, &refs),
                        Reply::json(200, &advanced),
                        Reply::json(200, &unproved),
                        Reply::json(200, &full),
                    ],
                ),
        );
        let uri = server.url();
        let (executor, _warehouse, connector) =
            connector_with_catalog("rest", uri.strip_prefix("http://").unwrap());
        executor.block_on(async {
            let request = ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: connector.descriptor.catalog_name.clone(),
                    namespace: "db".into(),
                    table: "t".into(),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: context(),
            };
            let first = connector.prepare_table(request.clone()).await.unwrap();
            let original = with_pure_schema_creation(&request.context, |creation| {
                connector
                    .create_prepared_table(first, creation)
                    .map_err(metadata_creation_error)
            })
            .unwrap();
            assert!(original.schema().column_with_name("added").is_some());
            let (references, complete) = connector
                .observed_read_references(&original, &request.context)
                .unwrap();
            assert!(!complete);
            assert_eq!(references.snapshot_ids(), &[20]);
            for reason in [
                "metadata location advanced",
                "supplemental metadata location is missing",
            ] {
                let refusal = connector
                    .complete_table_observation(&original, request.context.clone())
                    .await
                    .unwrap_err();
                assert_eq!(refusal.kind(), ConnectorErrorKind::Unavailable);
                assert!(refusal.to_string().contains(reason), "{refusal}");
            }
            let supplemental = connector
                .complete_table_observation(&original, request.context.clone())
                .await
                .unwrap();
            let full = with_pure_schema_creation(&request.context, |creation| {
                connector
                    .create_prepared_table(supplemental, creation)
                    .map_err(metadata_creation_error)
            })
            .unwrap();
            let (references, complete) = connector
                .observed_read_references(&full, &request.context)
                .unwrap();
            assert!(complete);
            assert_eq!(references.snapshot_ids(), &[10, 20]);
            let historical = with_pure_schema_creation(&request.context, |creation| {
                connector
                    .create_observed_snapshot(&full, 10, &request.context, creation)
                    .map_err(metadata_creation_error)
            })
            .unwrap();
            assert!(historical.schema().column_with_name("added").is_none());
            assert!(original.schema().column_with_name("added").is_some());
        });
        let requests = server.requests_to("GET", "/v1/namespaces/db/tables/t");
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[0].query(), Some("snapshots=refs"));
        assert!(
            requests[1..]
                .iter()
                .all(|request| request.query().is_none())
        );
    }

    #[test]
    fn async_namespace_exists_preserves_real_catalog_observation_and_owner_fence() {
        use crate::catalog::{
            CatalogNamespaceName, catalog_request::CatalogPublicationRequest, error::CatalogOutcome,
        };
        let (executor, _warehouse, metadata) = connector();
        executor.block_on(async {
            let request = ConnectorNamespaceRequest {
                namespace: ConnectorNamespaceIdentity {
                    catalog_name: metadata.descriptor.catalog_name.clone(),
                    namespace: Arc::from("prepared_test"),
                },
                context: context(),
            };
            assert!(
                !metadata
                    .namespace_exists_async(request.clone())
                    .await
                    .unwrap()
            );
            let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                &metadata.runtime,
                metadata.incarnation,
                CatalogPublicationRequest::CreateNamespace {
                    namespace: CatalogNamespaceName::new("prepared_test"),
                    properties: HashMap::new(),
                    no_op_if_exists: false,
                },
            )
            .await;
            assert!(
                matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                "{outcome:?}"
            );
            assert!(
                metadata
                    .namespace_exists_async(request.clone())
                    .await
                    .unwrap()
            );
            let mut foreign = request;
            foreign.namespace.catalog_name = CatalogName::parse("foreign").unwrap();
            let error = metadata.namespace_exists_async(foreign).await.unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        });
    }

    #[test]
    fn format_v1_manifests_alias_is_rejected_at_observation() {
        use crate::catalog::CatalogNamespaceName;
        use crate::catalog::catalog_request::CatalogPublicationRequest;
        use crate::catalog::error::CatalogOutcome;
        use crate::iceberg::TableCreation;

        let (executor, _warehouse, metadata) = connector();
        executor.block_on(async {
            let namespace = CatalogNamespaceName::new("legacy_alias");
            for request in [
                CatalogPublicationRequest::CreateNamespace {
                    namespace: namespace.clone(),
                    properties: HashMap::new(),
                    no_op_if_exists: false,
                },
                CatalogPublicationRequest::CreateTable {
                    namespace,
                    creation: TableCreation::builder()
                        .name("t".into())
                        .schema(
                            Schema::builder()
                                .with_fields([Arc::new(NestedField::required(
                                    1,
                                    "id",
                                    Type::Primitive(PrimitiveType::Long),
                                ))])
                                .build()
                                .unwrap(),
                        )
                        .format_version(FormatVersion::V1)
                        .build(),
                    no_op_if_exists: false,
                },
            ] {
                let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                    &metadata.runtime,
                    metadata.incarnation,
                    request,
                )
                .await;
                assert!(
                    matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                    "{outcome:?}"
                );
            }

            for (alias, expected_column) in [
                ("t$manifests", None),
                ("t$files", Some("file_path")),
                ("t$entries", Some("data_file")),
                ("t$snapshots", Some("snapshot_id")),
            ] {
                let request = ConnectorTableRequest {
                    table: ConnectorTableIdentity {
                        catalog_name: metadata.descriptor.catalog_name.clone(),
                        namespace: "legacy_alias".into(),
                        table: alias.into(),
                    },
                    resolution: ConnectorTableResolution::ConnectorReadAlias,
                    context: context(),
                };
                let preparation = metadata.prepare_table(request.clone()).await.unwrap();
                let observed = with_pure_schema_creation(&request.context, |creation| {
                    metadata
                        .create_prepared_table(preparation, creation)
                        .map_err(metadata_creation_error)
                });
                if let Some(column) = expected_column {
                    let observed = observed.unwrap();
                    assert!(observed.schema().field_with_name(column).is_ok());
                } else {
                    let Err(error) = observed else {
                        panic!("format-v1 manifests alias is unsupported")
                    };
                    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
                    let message = error.to_string();
                    assert!(message.contains("iceberg-rust 0.11"), "{message}");
                    assert!(message.contains("B6c-2"), "{message}");
                }
            }
        });
    }

    #[test]
    fn async_object_rebind_keeps_the_real_frozen_uuid_and_typed_replacement() {
        use crate::catalog::CatalogNamespaceName;
        use crate::catalog::catalog_request::CatalogPublicationRequest;
        use crate::catalog::error::CatalogOutcome;
        use crate::iceberg::TableCreation;
        let (executor, _warehouse, metadata) = connector();
        executor.block_on(async {
            let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                &metadata.runtime,
                metadata.incarnation,
                CatalogPublicationRequest::CreateNamespace {
                    namespace: CatalogNamespaceName::new("prepared_test"),
                    properties: HashMap::new(),
                    no_op_if_exists: false,
                },
            )
            .await;
            assert!(
                matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                "{outcome:?}"
            );
            let schema = Schema::builder()
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .unwrap();
            let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                &metadata.runtime,
                metadata.incarnation,
                CatalogPublicationRequest::CreateTable {
                    namespace: CatalogNamespaceName::new("prepared_test"),
                    creation: TableCreation::builder()
                        .name("t".into())
                        .schema(schema)
                        .format_version(FormatVersion::V2)
                        .build(),
                    no_op_if_exists: false,
                },
            )
            .await;
            assert!(
                matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                "{outcome:?}"
            );
            let request = ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: metadata.descriptor.catalog_name.clone(),
                    namespace: "prepared_test".into(),
                    table: "t".into(),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: context(),
            };
            // Source capture requests complete history through its own port;
            // ordinary catalog projection retains its existing refs request.
            for (source, expected) in [(0, crate::catalog::SnapshotLoading::Refs), (1, crate::catalog::SnapshotLoading::All), (2, crate::catalog::SnapshotLoading::All)] {
                let preparation = match source {
                    0=>metadata.prepare_table(request.clone()).await,
                    1=>metadata.prepare_source_table(request.clone()).await,
                    _=>metadata.prepare_statistics_summary_table(request.clone()).await,
                }.unwrap();
                let observed = with_pure_schema_creation(&request.context, |creation| metadata.create_prepared_table(preparation, creation).map_err(metadata_creation_error)).unwrap();
                let facts = observed.source_read_facts().unwrap()
                    .value::<crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts>(metadata.descriptor.catalog_name.as_str()).unwrap();
                assert_eq!(facts.snapshots, expected);
                assert!(matches!(facts.projection, TableMetadataProjection::Current));
                assert_eq!(facts.access.identifier().name(), "t");
            }
            let mut alias = request.clone();
            alias.resolution = ConnectorTableResolution::ConnectorReadAlias;
            let Err(error) = metadata.prepare_source_table(alias).await else { panic!("source observation cannot use a catalog alias"); };
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
            let mut historical = request.clone();
            historical.resolution = ConnectorTableResolution::HistoricalSnapshot(101);
            let observed = metadata.prepare_table(historical.clone()).await.unwrap();
            let facts = observed.into_facts::<IcebergPreparedTableFacts>(&metadata.descriptor.catalog_name).unwrap();
            assert_eq!(facts.snapshots, crate::catalog::SnapshotLoading::All);
            let Err(error) = metadata.prepare_source_table(historical.clone()).await else {
                panic!("an original Current source observation cannot become Historical");
            };
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
            let Err(error) = metadata.capture_table_object_binding_async(ConnectorTableObjectCaptureRequest {
                table: historical.table, resolution: historical.resolution,
                selector: ConnectorTableObjectSelector::Current, context: historical.context,
            }).await else { panic!("a Historical schema cannot supply a Current object binding"); };
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
            let first = metadata
                .capture_table_object_binding_async(ConnectorTableObjectCaptureRequest {
                    table: request.table.clone(),
                    resolution: request.resolution,
                    selector: ConnectorTableObjectSelector::Current,
                    context: request.context.clone(),
                })
                .await
                .unwrap();
            let mut foreign = request.table.clone();
            foreign.catalog_name = CatalogName::parse("foreign").unwrap();
            let Err(error) = metadata
                .capture_table_object_binding_async(ConnectorTableObjectCaptureRequest {
                    table: foreign,
                    resolution: request.resolution,
                    selector: ConnectorTableObjectSelector::Current,
                    context: request.context.clone(),
                })
                .await
            else {
                panic!("foreign instance must not capture a physical object");
            };
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
            let mut missing = request.table.clone();
            missing.table = Arc::from("missing");
            let Err(error) = metadata
                .capture_table_object_binding_async(ConnectorTableObjectCaptureRequest {
                    table: missing,
                    resolution: request.resolution,
                    selector: ConnectorTableObjectSelector::Current,
                    context: request.context.clone(),
                })
                .await
            else {
                panic!("missing table must not capture a physical object");
            };
            assert_eq!(error.kind(), ConnectorErrorKind::NotFound);
            let retained = first.object_id.clone();
            let rebound = metadata
                .rebind_table_object_binding_async(ConnectorTableObjectRebindRequest {
                    table: request.table.clone(),
                    expected_object_id: retained.clone(),
                    resolution: request.resolution,
                    selector: ConnectorTableObjectSelector::Current,
                    context: request.context.clone(),
                })
                .await
                .unwrap();
            assert_eq!(rebound.object_id, retained);
            assert_eq!(rebound.metadata.identity, first.metadata.identity);
            let refused = metadata
                .rebind_table_object_binding_async(ConnectorTableObjectRebindRequest {
                    table: request.table,
                    expected_object_id: ConnectorTableObjectId::try_new(Bytes::from_static(
                        b"replaced",
                    ))
                    .unwrap(),
                    resolution: request.resolution,
                    selector: ConnectorTableObjectSelector::Current,
                    context: request.context,
                })
                .await;
            let Err(error) = refused else {
                panic!("foreign physical UUID must be rejected");
            };
            assert_eq!(
                error.table_object_binding_failure(),
                Some(novarocks_connector_types::ConnectorTableObjectBindingFailure::Replaced)
            );
        });
    }

    // Executes the real closed Connector CPU input after removing its original
    // catalog files. This fixture tests phase/input semantics, not thread-pool
    // capacity or the physical worker's exit protocol.
    struct CaptureAfterOriginalIo {
        path: std::path::PathBuf,
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        calls: std::sync::atomic::AtomicUsize,
    }
    impl novarocks_connector_api::connector::ConnectorMetadataCpuPort for CaptureAfterOriginalIo {
        fn submit_metadata_in(
            &self,
            input: &mut Option<novarocks_connector_api::connector::ConnectorMetadataCpuInput>,
        ) -> Result<(), ConnectorError> {
            use std::sync::atomic::Ordering;
            let original = input.as_ref().expect("original metadata input");
            assert_eq!(original.descriptor(), &self.descriptor);
            assert_eq!(original.incarnation(), self.incarnation);
            assert_eq!(
                original.original_source_type_id(),
                std::any::TypeId::of::<
                    crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal,
                >()
            );
            assert_eq!(self.calls.fetch_add(1, Ordering::SeqCst), 0);
            std::fs::remove_dir_all(&self.path).unwrap();
            input.take().unwrap().run_original_phase();
            Ok(())
        }
        fn poll_finished(
            &self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), ConnectorError>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_closed(
            &self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), ConnectorError>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
            None
        }
    }

    #[test]
    fn catalog_metadata_composes_fixed_and_temporal_projections_in_one_row() {
        use crate::iceberg::spec::StructType;
        use arrow::datatypes::DataType;
        use novarocks_scalar_types::{TemporalPrecision, TemporalType, ValueKind};

        let (_executor, _warehouse, connector) = connector();
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::optional(
                1,
                "payload",
                Type::Struct(StructType::new(vec![
                    Arc::new(NestedField::required(
                        2,
                        "raw",
                        Type::Primitive(PrimitiveType::Fixed(4)),
                    )),
                    Arc::new(NestedField::optional(
                        3,
                        "instant",
                        Type::Primitive(PrimitiveType::Timestamptz),
                    )),
                ])),
            ))])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec().into_unbound(),
            SortOrder::unsorted_order(),
            "file:///catalog-projection".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let resources = connector.runtime.resources();
        let io = crate::fs_io::build_file_io_for_location(
            metadata.location(),
            resources.planning_binding().clone(),
        );
        let table = crate::iceberg::table::Table::builder()
            .identifier(crate::iceberg::TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(Arc::new(metadata))
            .file_io(io)
            .runtime(resources.catalog_runtime().iceberg_runtime().clone())
            .build()
            .unwrap();
        let context = context();
        let published = with_pure_schema_creation(&context, |creation| {
            build_table_metadata(
                TableMetadataBuildInput {
                    descriptor: &connector.descriptor,
                    incarnation: connector.incarnation,
                    request: ConnectorTableRequest {
                        table: ConnectorTableIdentity {
                            catalog_name: connector.descriptor.catalog_name.clone(),
                            namespace: Arc::from("db"),
                            table: Arc::from("t"),
                        },
                        resolution: ConnectorTableResolution::StrictBaseTable,
                        context: context.clone(),
                    },
                    loaded: crate::loaded_table::IcebergPhysicalTable::new(table),
                    table_name: "t".to_string(),
                    metadata_table_type: None,
                    snapshots: crate::catalog::SnapshotLoading::All,
                    projection: TableMetadataProjection::Current,
                },
                creation,
            )
            .map_err(metadata_creation_error)
        })
        .unwrap();

        let input = published.planning_facts.column_facts()[0]
            .write_input()
            .unwrap();
        let DataType::Struct(storage) = input.storage_type().unwrap().data_type() else {
            panic!("expected complete writer storage row");
        };
        assert_eq!(storage[0].data_type(), &DataType::FixedSizeBinary(4));

        let binding = published.execution_schema().binding(0).unwrap();
        let ValueKind::Struct(fields) = binding.value_type().kind() else {
            panic!("expected projected read row");
        };
        assert_eq!(fields[0].value_type().kind(), &ValueKind::Binary);
        assert!(!fields[0].value_type().nullable());
        assert_eq!(
            fields[1].value_type().temporal(),
            Some(TemporalType::TimestampWithTimeZone(
                TemporalPrecision::MICROSECONDS,
            ))
        );
    }

    #[test]
    fn completed_async_observation_creates_the_original_schema_without_further_io() {
        use crate::catalog::CatalogNamespaceName;
        use crate::catalog::catalog_request::CatalogPublicationRequest;
        use crate::catalog::error::CatalogOutcome;
        use crate::iceberg::TableCreation;
        let (executor, warehouse, metadata) = connector();
        let (_other_executor, _other_warehouse, other_generation) = connector();
        let (prepared, foreign) = executor.block_on(async {
            let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                &metadata.runtime,
                metadata.incarnation,
                CatalogPublicationRequest::CreateNamespace {
                    namespace: CatalogNamespaceName::new("prepared_test"),
                    properties: HashMap::new(),
                    no_op_if_exists: false,
                },
            )
            .await;
            assert!(
                matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                "{outcome:?}"
            );
            let schema = Schema::builder()
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .unwrap();
            let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                &metadata.runtime,
                metadata.incarnation,
                CatalogPublicationRequest::CreateTable {
                    namespace: CatalogNamespaceName::new("prepared_test"),
                    creation: TableCreation::builder()
                        .name("t".into())
                        .schema(schema)
                        .format_version(FormatVersion::V2)
                        .build(),
                    no_op_if_exists: false,
                },
            )
            .await;
            assert!(
                matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                "{outcome:?}"
            );
            let request = ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: metadata.descriptor.catalog_name.clone(),
                    namespace: "prepared_test".into(),
                    table: "t".into(),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: context(),
            };
            let prepared = metadata.prepare_table(request.clone()).await.unwrap();
            let foreign = metadata.prepare_table(request.clone()).await.unwrap();
            let cpu = Arc::new(CaptureAfterOriginalIo {
                path: warehouse.path().to_path_buf(),
                descriptor: metadata.descriptor.clone(),
                incarnation: metadata.incarnation,
                calls: std::sync::atomic::AtomicUsize::new(0),
            });
            let (binding, snapshot) = metadata
                .capture_table_object_with_snapshot_cpu(
                    ConnectorTableObjectCaptureRequest {
                        table: request.table.clone(),
                        resolution: request.resolution,
                        selector: ConnectorTableObjectSelector::Current,
                        context: request.context,
                    },
                    cpu.clone(),
                )
                .await
                .unwrap();
            assert_eq!(cpu.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(binding.metadata.identity, request.table);
            assert_eq!(snapshot, None, "the real new table has no snapshot");
            assert_eq!(
                metadata
                    .table_payload(&binding.metadata.table)
                    .unwrap()
                    .table_info
                    .unwrap()
                    .current_snapshot_id,
                snapshot
            );
            (prepared, foreign)
        });
        // The actual tuple capture removed storage before its original CPU
        // phase. These earlier observations also remain usable without I/O.
        assert!(!warehouse.path().exists());
        let mut request = |_: std::alloc::Layout| Ok(());
        let mut work = |_: usize| Ok(());
        let mut creation =
            novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut request,
                &mut work,
            );
        assert!(
            other_generation
                .create_prepared_table(foreign, &mut creation)
                .is_err()
        );
        let table = metadata
            .create_prepared_table(prepared, &mut creation)
            .unwrap();
        assert_eq!(table.identity.namespace.as_ref(), "prepared_test");
        assert_eq!(table.identity.table.as_ref(), "t");
        assert_eq!(table.schema().field(0).name(), "id");
        let payload = metadata.table_payload(&table.table).unwrap();
        assert_eq!(payload.namespace, "prepared_test");
        assert_eq!(payload.table, "t");
        assert!(payload.table_info.unwrap().table_uuid.is_some());
    }

    #[test]
    fn table_job_admission_uses_the_exact_owner_without_any_external_io() {
        use novarocks_connector_api::connector::{
            ConnectorTableJobAdmissionRequest, ConnectorTableJobKind,
        };
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap().to_string();
        for catalog_type in ["hive", "rest"] {
            let (_executor, warehouse, connector) = connector_with_catalog(catalog_type, &address);
            {
                let job = ConnectorTableJobKind::Statistics;
                let answer = connector.admit_table_job(ConnectorTableJobAdmissionRequest {
                    table: ConnectorTableIdentity {
                        catalog_name: connector.descriptor.catalog_name.clone(),
                        namespace: Arc::from("db"),
                        table: Arc::from("orders"),
                    },
                    job,
                    context: context(),
                });
                match catalog_type {
                    "hive" => {
                        let error = answer.unwrap_err();
                        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
                        assert!(error.message().contains("read-only compatibility entry"));
                    }
                    "rest" => answer.unwrap(),
                    _ => unreachable!(),
                }
                assert_eq!(std::fs::read_dir(warehouse.path()).unwrap().count(), 0);
                assert_eq!(
                    listener.accept().unwrap_err().kind(),
                    std::io::ErrorKind::WouldBlock
                );
            }
        }
    }

    fn exact_revision_handle(
        connector: &IcebergMetadata,
        table_uuid: &str,
        snapshot_id: i64,
    ) -> ConnectorTableHandle {
        let payload = IcebergTablePayload {
            credential_set: None,
            namespace: "db".to_string(),
            table: "orders".to_string(),
            metadata_location: None,
            table_info: Some(IcebergTableInfo {
                catalog: "ice".to_string(),
                namespace: "db".to_string(),
                table: "orders".to_string(),
                table_uuid: Some(table_uuid.to_string()),
                current_snapshot_id: Some(snapshot_id),
                schema_id: 1,
                location: "s3://warehouse/db/orders".to_string(),
                schema: crate::scan_model::IcebergSchemaDef { fields: Vec::new() },
                serialized_metadata: None,
            }),
            metadata_columns: Vec::new(),
            metadata_table_type: None,
            prepared_files: Vec::new(),
            explicit_files: None,
        };
        ConnectorTableHandle::try_new(
            connector.descriptor.catalog_name.clone(),
            encode_payload(&payload, "test exact revision").unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn exact_semantic_revision_comes_from_the_same_frozen_handle() {
        let (_runtime, _warehouse, connector) = connector();
        let first = connector
            .exact_semantic_revision(
                &exact_revision_handle(&connector, "uuid-a", 101),
                ConnectorReadSelector::Current,
            )
            .unwrap();
        let newer = connector
            .exact_semantic_revision(
                &exact_revision_handle(&connector, "uuid-a", 102),
                ConnectorReadSelector::Current,
            )
            .unwrap();
        let replacement = connector
            .exact_semantic_revision(
                &exact_revision_handle(&connector, "uuid-b", 101),
                ConnectorReadSelector::Current,
            )
            .unwrap();
        assert_ne!(first, newer);
        assert_ne!(first, replacement);
    }

    #[test]
    fn exact_revision_selectors_reject_foreign_and_unreadable_endpoints() {
        let (_runtime, _warehouse, connector) = connector();
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let snapshot = |id| {
            Snapshot::builder()
                .with_snapshot_id(id)
                .with_sequence_number(id)
                .with_timestamp_ms(id)
                .with_manifest_list(format!("file:///exact-revision/snap-{id}.avro"))
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .build()
        };
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec().into_unbound(),
            SortOrder::unsorted_order(),
            "file:///exact-revision".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .add_snapshot(snapshot(101))
        .unwrap()
        .add_snapshot(snapshot(102))
        .unwrap()
        .set_ref(
            "main",
            SnapshotReference::new(102, SnapshotRetention::branch(None, None, None)),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table_uuid = metadata.uuid().to_string();
        let mut payload = connector
            .table_payload(&exact_revision_handle(&connector, &table_uuid, 102))
            .unwrap();
        payload.table_info.as_mut().unwrap().serialized_metadata =
            Some(serde_json::to_string(&metadata).unwrap());
        let table = ConnectorTableHandle::try_new(
            connector.descriptor.catalog_name.clone(),
            encode_payload(&payload, "test exact selector").unwrap(),
        )
        .unwrap();
        let from = connector
            .exact_semantic_revision(&table, ConnectorReadSelector::SnapshotId(101))
            .unwrap();
        let to = connector
            .exact_semantic_revision(&table, ConnectorReadSelector::Current)
            .unwrap();
        assert_eq!(
            connector
                .read_selector_from_exact_revision(&table, &from)
                .unwrap(),
            ConnectorReadSelector::SnapshotId(101)
        );
        assert_eq!(
            connector
                .read_selector_from_exact_revision(&table, &to)
                .unwrap(),
            ConnectorReadSelector::SnapshotId(102)
        );
        let object_id = ConnectorTableObjectId::try_new(Bytes::from(table_uuid)).unwrap();
        let replaced_object =
            ConnectorTableObjectId::try_new(Bytes::from_static(b"replaced-object")).unwrap();
        for revision in [
            ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                ConnectorName::parse("paimon").unwrap(),
                &object_id,
                Some(101),
            )
            .unwrap(),
            ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                connector.descriptor.connector_name.clone(),
                &replaced_object,
                Some(101),
            )
            .unwrap(),
            ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                connector.descriptor.connector_name.clone(),
                &object_id,
                Some(99),
            )
            .unwrap(),
            ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                connector.descriptor.connector_name.clone(),
                &object_id,
                None,
            )
            .unwrap(),
        ] {
            assert!(
                connector
                    .read_selector_from_exact_revision(&table, &revision)
                    .is_err()
            );
        }
    }

    pub(super) mod prepared_source_phase_support {
        use super::*;
        use crate::iceberg::spec::{DataContentType, DataFileFormat, Struct};
        use novarocks_connector_api::connector::{
            ConnectorIoAdmissionPort, ConnectorIoCleanupFuture, ConnectorIoProgressSource,
            ConnectorIoRequest, ConnectorIoRequestSource, ConnectorMetadataCpuInput,
            ConnectorMetadataCpuPort, ConnectorOriginalResultScopeCheck,
            ConnectorPayloadRetentionGuard, OriginalResultCheckError,
        };
        use novarocks_resource_api::SharedDependency;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::task::{Context, Poll, Waker};
        pub(in crate::metadata) struct OriginalScope(pub(in crate::metadata) Instant);
        impl ConnectorOriginalResultScopeCheck for OriginalScope {
            fn original_deadline(&self) -> Instant {
                self.0
            }
            fn check_active(&self) -> Result<(), OriginalResultCheckError> {
                Ok(())
            }
        }
        // Explicit SPI resource-cell fixture. It observes the real FileIO
        // requests; it does not certify a WC Root, a CPU offer or worker exit.
        pub(in crate::metadata) struct IoFixture {
            pub(in crate::metadata) in_cpu: Arc<AtomicBool>,
            pub(in crate::metadata) owned_reads: AtomicUsize,
            pub(in crate::metadata) retained: Arc<AtomicUsize>,
            pub(in crate::metadata) reads: crate::read_snapshot::change_window::ReadTrace,
        }

        struct WindowStorage(Arc<AtomicUsize>, usize);
        impl Drop for WindowStorage {
            fn drop(&mut self) {
                self.0.fetch_sub(self.1, Ordering::SeqCst);
            }
        }
        impl novarocks_connector_api::connector::ConnectorMetadataBacking for WindowStorage {
            fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError> {
                self.0.fetch_add(additional as usize, Ordering::SeqCst);
                self.1 += additional as usize;
                Ok(())
            }
            fn release_destroyed(&mut self, bytes: u64) {
                self.0.fetch_sub(bytes as usize, Ordering::SeqCst);
                self.1 -= bytes as usize;
            }
        }
        struct IoCell;
        impl ConnectorIoRequestSource for IoCell {
            fn exit_waker(&self) -> Waker {
                Waker::noop().clone()
            }
            fn reserve_stream(&self) -> Result<(), ConnectorError> {
                panic!("snapshot whole-object reads do not open streams")
            }
            fn stream_closed(&self) {
                panic!("no snapshot stream")
            }
            fn install_stream_cleanup_in(
                &self,
                _: &mut Option<ConnectorIoCleanupFuture>,
            ) -> Result<(), ConnectorError> {
                panic!("no snapshot stream cleanup")
            }
            fn stream_custody_lost(&self) {
                panic!("no snapshot stream custody")
            }
            fn record_cleanup_failure(
                &self,
                original: Box<dyn std::any::Any + Send>,
            ) -> Result<(), Box<dyn std::any::Any + Send>> {
                Err(original)
            }
            fn attach_original_progress(
                &self,
                _: Arc<dyn ConnectorIoProgressSource>,
            ) -> Result<(), ConnectorError> {
                Ok(())
            }
            fn poll_admitted(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
                Poll::Ready(Ok(()))
            }
            fn poll_include_dependency(
                &self,
                _: &SharedDependency,
                _: &mut Context<'_>,
            ) -> Poll<Result<(), ConnectorError>> {
                Poll::Ready(Ok(()))
            }
        }
        impl ConnectorIoAdmissionPort for IoFixture {
            fn reserve_metadata_backing(
                &self,
                bytes: u64,
            ) -> Result<
                Box<dyn novarocks_connector_api::connector::ConnectorMetadataBacking>,
                ConnectorError,
            > {
                self.retained.fetch_add(bytes as usize, Ordering::SeqCst);
                Ok(Box::new(WindowStorage(
                    self.retained.clone(),
                    bytes as usize,
                )))
            }
            fn request_owned(
                &self,
                _: std::num::NonZeroU64,
            ) -> Result<ConnectorIoRequest, ConnectorError> {
                assert!(
                    !self.in_cpu.load(Ordering::SeqCst),
                    "raw snapshot read must be driven outside the pure CPU phase"
                );
                self.owned_reads.fetch_add(1, Ordering::SeqCst);
                Ok(ConnectorIoRequest::from_original(Arc::new(IoCell)))
            }
            fn request(&self, _: SharedDependency) -> Result<ConnectorIoRequest, ConnectorError> {
                assert!(
                    !self.in_cpu.load(Ordering::SeqCst),
                    "selected physical I/O must not be polled by the pure CPU phase"
                );
                Ok(ConnectorIoRequest::from_original(Arc::new(IoCell)))
            }
            fn publication_obligation_started(&self) {
                panic!("scan cannot publish")
            }
            fn retain_payload(&self) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
                Ok(ConnectorPayloadRetentionGuard::new(()))
            }
        }
        pub(in crate::metadata) struct PhasePort {
            pub(in crate::metadata) in_cpu: Arc<AtomicBool>,
            pub(in crate::metadata) descriptor: CatalogConnectorBinding,
            pub(in crate::metadata) incarnation: LocalConnectorBindingEpoch,
            pub(in crate::metadata) calls: AtomicUsize,
        }
        impl ConnectorMetadataCpuPort for PhasePort {
            fn submit_metadata_in(
                &self,
                input: &mut Option<ConnectorMetadataCpuInput>,
            ) -> Result<(), ConnectorError> {
                let source = input.as_ref().unwrap();
                assert_eq!(source.descriptor(), &self.descriptor);
                assert_eq!(source.incarnation(), self.incarnation);
                assert_eq!(
                    source.original_source_type_id(),
                    std::any::TypeId::of::<
                        crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal,
                    >()
                );
                assert!(!self.in_cpu.swap(true, Ordering::SeqCst));
                self.calls.fetch_add(1, Ordering::SeqCst);
                input.take().unwrap().run_original_phase();
                self.in_cpu.store(false, Ordering::SeqCst);
                Ok(())
            }
            fn poll_finished(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
                Poll::Ready(Ok(()))
            }
            fn poll_closed(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
                Poll::Ready(Ok(()))
            }
            fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
                None
            }
        }
        pub(in crate::metadata) fn written(
            table: &crate::iceberg::table::Table,
            label: &str,
        ) -> crate::commit::WrittenFile {
            crate::commit::WrittenFile {
                path: format!("{}/data/{label}.parquet", table.metadata().location()),
                format: DataFileFormat::Parquet,
                content: DataContentType::Data,
                partition_values: Struct::empty(),
                partition_spec_id: table.metadata().default_partition_spec_id(),
                record_count: 3,
                file_size_in_bytes: 128,
                split_offsets: Vec::new(),
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                key_metadata: None,
                referenced_data_file: None,
                equality_ids: None,
                first_row_id: None,
                sort_order_id: None,
                content_offset: None,
                content_size_in_bytes: None,
                cardinality: None,
            }
        }
    }
    mod prepared_split_execution_tests;

    pub(super) fn prepared_source_fixture_control(
        connector: &IcebergMetadata,
        context: &ConnectorRequestContext,
    ) -> novarocks_connector_api::connector::read_stack::ConnectorReadRequestControl {
        use novarocks_connector_api::connector::read_stack::ConnectorReadRequestControlFactory;
        let template = Arc::new(crate::typed_boundary::IcebergTypedBoundary::new(
            novarocks_connector_types::ConnectorReadBinding::new(
                novarocks_connector_types::CatalogHandle::new(
                    connector.descriptor.catalog_name.clone(),
                    novarocks_connector_types::CatalogVersion::from_bytes([0x65; 32]),
                ),
                connector.descriptor.connector_name.clone(),
            ),
            connector.incarnation,
            crate::typed_read::HiveTransactionHandle::new(true, [0x71; 16]),
            Arc::clone(&connector.runtime),
        ));
        crate::typed_boundary::IcebergTypedRequestControlFactory::new(template)
            .for_planning(
                &novarocks_connector_api::connector::ConnectorPlanningContext::try_from_request(
                    context.clone().without_attempt_capabilities(),
                )
                .unwrap(),
            )
            .unwrap()
    }

    pub(super) async fn prepared_source_fixture_metadata(
        connector: &IcebergMetadata,
        namespace: &str,
        context: &ConnectorRequestContext,
    ) -> ConnectorTableMetadata {
        let preparation = connector
            .prepare_source_table(ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: connector.descriptor.catalog_name.clone(),
                    namespace: namespace.into(),
                    table: "t".into(),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: context.clone(),
            })
            .await
            .unwrap();
        with_pure_schema_creation(context, |creation| {
            connector
                .create_prepared_table(preparation, creation)
                .map_err(metadata_creation_error)
        })
        .unwrap()
    }

    pub(super) fn prepared_source_fixture_window(
        connector: &IcebergMetadata,
        metadata: &ConnectorTableMetadata,
        namespace: &str,
        from: i64,
        to: i64,
    ) -> novarocks_connector_api::connector::read_stack::ConnectorReadSourcePreparationRequest {
        let facts = metadata.source_read_facts().unwrap().value::<
            crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts
        >(connector.descriptor.catalog_name.as_str()).unwrap();
        let object = ConnectorTableObjectId::try_new(Bytes::from(
            facts.access.metadata().uuid().to_string(),
        ))
        .unwrap();
        let revision = |snapshot| {
            ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                connector.descriptor.connector_name.clone(),
                &object,
                Some(snapshot),
            )
            .unwrap()
        };
        novarocks_connector_api::connector::read_stack::ConnectorReadSourcePreparationRequest::change_window(
            novarocks_connector_api::connector::read_stack::SchemaTableName::try_new(namespace, "t").unwrap(),
            metadata.table.clone(),
            metadata.source_read_facts().unwrap().clone(),
            object.clone(),
            novarocks_connector_types::ConnectorReadChangeWindow::new(from, to),
            revision(from),
            revision(to),
        )
    }

    #[test]
    fn original_async_change_window_uses_loaded_exact_pin_without_cpu_catalog_io() {
        use crate::catalog::{
            CatalogNamespaceName, catalog_request::CatalogPublicationRequest, error::CatalogOutcome,
        };
        use novarocks_connector_api::connector::{
            ConnectorChangeWindowFacts, ConnectorChangeWindowNetZeroBasis,
            ConnectorChangeWindowNotIncrementalReason, ConnectorMetadataCpuInput,
            ConnectorMetadataCpuPort, ConnectorOriginalResultScope,
            ConnectorOriginalResultScopeCheck, OriginalResultCheckError,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct OriginalScope(Instant);
        impl ConnectorOriginalResultScopeCheck for OriginalScope {
            fn original_deadline(&self) -> Instant {
                self.0
            }
            fn check_active(&self) -> Result<(), OriginalResultCheckError> {
                Ok(())
            }
        }
        // Like CaptureAfterOriginalIo above, this is a real-input phase fixture,
        // not a physical CPU admission/exit oracle. The typed pure phase must
        // finish from the exact already-captured facts after the catalog is gone.
        struct LoadedPhasePort {
            path: std::path::PathBuf,
            descriptor: CatalogConnectorBinding,
            incarnation: LocalConnectorBindingEpoch,
            calls: AtomicUsize,
        }
        impl ConnectorMetadataCpuPort for LoadedPhasePort {
            fn submit_metadata_in(
                &self,
                input: &mut Option<ConnectorMetadataCpuInput>,
            ) -> Result<(), ConnectorError> {
                let original = input.as_ref().unwrap();
                assert_eq!(original.descriptor(), &self.descriptor);
                assert_eq!(original.incarnation(), self.incarnation);
                assert_eq!(
                    original.original_source_type_id(),
                    std::any::TypeId::of::<
                        crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal,
                    >()
                );
                let turn = self.calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(
                    turn, 0,
                    "resolved lineage needs one typed preparation phase"
                );
                std::fs::remove_dir_all(&self.path).unwrap();
                input.take().unwrap().run_original_phase();
                Ok(())
            }
            fn poll_finished(
                &self,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<(), ConnectorError>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn poll_closed(
                &self,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<(), ConnectorError>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
                None
            }
        }
        for missing_from in [false, true] {
            let (executor, warehouse, connector) = connector();
            executor.block_on(async {
                let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                    connector.runtime(),
                    connector.incarnation,
                    CatalogPublicationRequest::CreateNamespace {
                        namespace: CatalogNamespaceName::new("async_window"),
                        properties: HashMap::new(),
                        no_op_if_exists: false,
                    },
                )
                .await;
                assert!(
                    matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                    "{outcome:?}"
                );
                let schema = Schema::builder()
                    .with_fields(vec![Arc::new(NestedField::required(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    ))])
                    .build()
                    .unwrap();
                let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                    connector.runtime(),
                    connector.incarnation,
                    CatalogPublicationRequest::CreateTable {
                        namespace: CatalogNamespaceName::new("async_window"),
                        creation: crate::iceberg::TableCreation::builder()
                            .name("t".into())
                            .schema(schema)
                            .format_version(FormatVersion::V2)
                            .build(),
                        no_op_if_exists: false,
                    },
                )
                .await;
                assert!(
                    matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                    "{outcome:?}"
                );
                let loaded = connector
                    .runtime()
                    .load_table_for_request_async("async_window", "t", &context())
                    .await
                    .unwrap();
                let snapshot = crate::commit::run::append_snapshot_for_test(
                    connector.clone(),
                    loaded.table,
                    Vec::new(),
                    "main".into(),
                    std::collections::BTreeMap::new(),
                )
                .await
                .unwrap();
                connector
                    .runtime()
                    .control_state()
                    .invalidate_table_cache("async_window", "t");
                let request_context = context();
                let table =
                    prepared_source_fixture_metadata(&connector, "async_window", &request_context)
                        .await;
                let from = if missing_from {
                    snapshot.checked_add(1).unwrap_or(snapshot - 1)
                } else {
                    snapshot
                };
                let request = prepared_source_fixture_window(
                    &connector,
                    &table,
                    "async_window",
                    from,
                    snapshot,
                );
                let original = ConnectorOriginalResultScope::from_original(Arc::new(
                    OriginalScope(request_context.deadline()),
                ));
                let read = prepared_source_fixture_control(&connector, &request_context);
                let metadata = read.metadata();
                let session =
                    novarocks_connector_api::connector::read_stack::ConnectorSession::try_new(
                        "q",
                        "u",
                        "UTC",
                        "en_US",
                        std::time::SystemTime::UNIX_EPOCH,
                    )
                    .unwrap();
                let port = Arc::new(LoadedPhasePort {
                    path: warehouse.path().to_path_buf(),
                    descriptor: connector.descriptor.clone(),
                    incarnation: connector.incarnation,
                    calls: AtomicUsize::new(0),
                });
                let cpu: Arc<dyn ConnectorMetadataCpuPort> = port.clone();
                let mut owner = None;
                let result = metadata
                    .prepare_source_read(&session, &request, &cpu, &original, &mut owner)
                    .await
                    .unwrap();
                let key = LocalConnectorBindingKey {
                    catalog_name: connector.descriptor.catalog_name.clone(),
                    incarnation: connector.incarnation,
                };
                owner.as_ref().unwrap().validate_owner(&key).unwrap();
                let weak = Arc::downgrade(owner.as_ref().unwrap().value::<
                    crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal,
                >(connector.descriptor.catalog_name.as_str()).unwrap());
                assert!(
                    weak.upgrade().is_some(),
                    "actual Source outlives the completed Connector F"
                );
                let rejected = match metadata
                    .prepare_source_read(&session, &request, &cpu, &original, &mut owner)
                    .await
                {
                    Err(error) => error,
                    Ok(_) => panic!("same owner receiver cannot be overwritten"),
                };
                assert_eq!(rejected.kind(), ConnectorErrorKind::InvalidRequest);
                assert_eq!(
                    rejected.message(),
                    "source preparation owner slot is occupied"
                );
                assert!(weak.upgrade().is_some());
                assert_eq!(port.calls.load(Ordering::SeqCst), 1);
                assert_eq!(result.request().to_revision(), request.to_revision());
                assert_eq!(result.request().from_revision(), request.from_revision());
                let expected = if missing_from {
                    ConnectorChangeWindowFacts::NotIncremental(
                        ConnectorChangeWindowNotIncrementalReason::SnapshotAncestryBroken {
                            from_snapshot_id: from,
                        },
                    )
                } else {
                    ConnectorChangeWindowFacts::NetZero(
                        ConnectorChangeWindowNetZeroBasis::SameSnapshot,
                    )
                };
                assert_eq!(result.window_facts(), Some(&expected));
                // This fixture's port reports its explicit close. It is not a
                // physical worker exit oracle; actual Source custody stays in
                // the original receiver until the caller closes and drops it.
                std::future::poll_fn(|cx| cpu.poll_closed(cx))
                    .await
                    .unwrap();
                drop(owner.take());
                assert!(weak.upgrade().is_none());
                let schema = result.to_metadata().schema();
                assert_eq!(
                    schema
                        .fields()
                        .iter()
                        .map(|field| field.name().as_str())
                        .collect::<Vec<_>>(),
                    [
                        "id",
                        "_file",
                        "_pos",
                        "$path",
                        "$partition",
                        "$file_modified_time",
                        "_spec_id",
                        "_partition"
                    ],
                );
                assert!(!schema.field(6).is_nullable());
                assert_eq!(
                    schema.field(6).data_type(),
                    &arrow::datatypes::DataType::Int32
                );
                assert_eq!(
                    schema.field(7).data_type(),
                    &arrow::datatypes::DataType::Struct(arrow::datatypes::Fields::empty()),
                );
            });
        }
    }
    #[derive(Debug)]
    struct OriginalCaptureCatalogFailure {
        inner: Arc<dyn crate::catalog::NovaRocksCatalog>,
        failure: ConnectorError,
        reads: std::sync::atomic::AtomicUsize,
    }
    #[async_trait::async_trait]
    impl crate::catalog::NovaRocksCatalog for OriginalCaptureCatalogFailure {
        fn implementation_name(&self) -> &'static str {
            "original-capture-failure"
        }
        fn listing_admission(&self) -> Arc<crate::catalog::listing_admission::ListingAdmission> {
            self.inner.listing_admission()
        }
        async fn list_namespaces(
            &self,
            bound: novarocks_connector_api::connector::ConnectorListingPageSize,
        ) -> Result<Vec<String>, ConnectorError> {
            self.inner.list_namespaces(bound).await
        }
        async fn namespace_exists(
            &self,
            name: crate::catalog::CatalogNamespaceName,
        ) -> Result<bool, ConnectorError> {
            self.inner.namespace_exists(name).await
        }
        async fn list_tables(
            &self,
            name: crate::catalog::CatalogNamespaceName,
            bound: novarocks_connector_api::connector::ConnectorListingPageSize,
        ) -> Result<Vec<String>, ConnectorError> {
            self.inner.list_tables(name, bound).await
        }
        async fn table_exists(
            &self,
            name: crate::catalog::CatalogTableName,
        ) -> Result<bool, ConnectorError> {
            self.inner.table_exists(name).await
        }
        async fn load_table(
            &self,
            _: crate::catalog::CatalogTableName,
        ) -> Result<crate::loaded_table::IcebergLoadedTable, ConnectorError> {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(self.failure.clone())
        }
        async fn view_exists(
            &self,
            name: crate::catalog::CatalogTableName,
        ) -> Result<bool, ConnectorError> {
            self.inner.view_exists(name).await
        }
        async fn list_views(
            &self,
            name: crate::catalog::CatalogNamespaceName,
            bound: novarocks_connector_api::connector::ConnectorListingPageSize,
        ) -> Result<Vec<String>, ConnectorError> {
            self.inner.list_views(name, bound).await
        }
        async fn load_view_document(
            &self,
            name: crate::catalog::CatalogTableName,
        ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError> {
            self.inner.load_view_document(name).await
        }
        async fn anchor_written_metadata(
            &self,
            name: crate::catalog::CatalogTableName,
            location: Arc<str>,
        ) -> crate::catalog::error::CatalogOutcome<crate::catalog::CatalogTableName> {
            self.inner.anchor_written_metadata(name, location).await
        }
        fn admit_operation(
            &self,
            operation: &crate::catalog::admission::CatalogOperation,
            target: &crate::catalog::admission::CatalogAdmissionTarget,
        ) -> Result<(), crate::catalog::error::CatalogUnsupported> {
            self.inner.admit_operation(operation, target)
        }
    }

    pub(super) struct CaptureFooterPort {
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        pub(super) calls: std::sync::atomic::AtomicUsize,
        footer: std::sync::Mutex<tokio::sync::oneshot::Receiver<()>>,
        closed: std::sync::atomic::AtomicBool,
        started: tokio::sync::Notify,
    }
    struct DiscoveryFixtureStorage;
    impl novarocks_connector_api::connector::DiscoveryAllocation for DiscoveryFixtureStorage {
        fn request(
            &self,
            _: std::alloc::Layout,
        ) -> Result<(), novarocks_scalar_types::CompileControlError> {
            Ok(())
        }

        fn retention(self: Arc<Self>) -> novarocks_scalar_types::ValueTypeStorageLifetime {
            novarocks_scalar_types::ValueTypeStorageLifetime::pure()
        }
    }

    // Explicit component-only inline CPU author: the real private input runs,
    // while a separate footer gate tests handoff ordering, not physical QB exit.
    impl novarocks_connector_api::connector::ConnectorMetadataCpuPort for CaptureFooterPort {
        fn discovery_allocation(
            &self,
        ) -> Result<Arc<dyn novarocks_connector_api::connector::DiscoveryAllocation>, ConnectorError>
        {
            Ok(Arc::new(DiscoveryFixtureStorage))
        }

        fn submit_metadata_in(
            &self,
            input: &mut Option<novarocks_connector_api::connector::ConnectorMetadataCpuInput>,
        ) -> Result<(), ConnectorError> {
            use std::sync::atomic::Ordering;
            let source = input.as_ref().expect("same original capture input");
            assert_eq!(source.descriptor(), &self.descriptor);
            assert_eq!(source.incarnation(), self.incarnation);
            assert_eq!(
                source.original_source_type_id(),
                std::any::TypeId::of::<
                    crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal,
                >()
            );
            assert_eq!(self.calls.fetch_add(1, Ordering::SeqCst), 0);
            input.take().unwrap().run_original_phase();
            self.started.notify_one();
            Ok(())
        }
        fn poll_finished(
            &self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), ConnectorError>> {
            assert_eq!(self.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_closed(
            &self,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), ConnectorError>> {
            use std::sync::atomic::Ordering;
            if self.closed.load(Ordering::SeqCst) {
                return std::task::Poll::Ready(Ok(()));
            }
            let result = std::future::Future::poll(
                std::pin::Pin::new(&mut *self.footer.lock().unwrap()),
                cx,
            );
            std::task::ready!(result).expect("the original footer gate is released");
            self.closed.store(true, Ordering::SeqCst);
            std::task::Poll::Ready(Ok(()))
        }
        fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
            None
        }
    }
    pub(super) fn original_capture_request(
        connector: &IcebergMetadata,
        namespace: &str,
    ) -> ConnectorTableObjectCaptureRequest {
        ConnectorTableObjectCaptureRequest {
            table: ConnectorTableIdentity {
                catalog_name: connector.descriptor.catalog_name.clone(),
                namespace: namespace.into(),
                table: "t".into(),
            },
            resolution: ConnectorTableResolution::StrictBaseTable,
            selector: ConnectorTableObjectSelector::Current,
            context: context(),
        }
    }
    pub(super) fn footer_port(
        connector: &IcebergMetadata,
    ) -> (tokio::sync::oneshot::Sender<()>, Arc<CaptureFooterPort>) {
        let (release, footer) = tokio::sync::oneshot::channel();
        (
            release,
            Arc::new(CaptureFooterPort {
                descriptor: connector.descriptor.clone(),
                incarnation: connector.incarnation,
                calls: std::sync::atomic::AtomicUsize::new(0),
                footer: std::sync::Mutex::new(footer),
                closed: std::sync::atomic::AtomicBool::new(false),
                started: tokio::sync::Notify::new(),
            }),
        )
    }

    #[test]
    fn actual_catalog_original_failure_survives_prepare_current_and_stable_cpu_capture() {
        use novarocks_failure_types::{FailureProjection, SharedFailureCause};
        use std::error::Error;
        use std::sync::atomic::Ordering;
        let (executor, _warehouse, original) = connector();
        // The actual NovaRocksCatalog callback produces this error. It is not
        // injected into the metadata cache or disguised as CompileControl.
        let failure = ConnectorError::from_domain_static(
            ConnectorErrorKind::Unavailable,
            ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                "catalog read original refusal",
            ),
            "catalog original read failed",
        );
        let cause = failure
            .source()
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap()
            .clone();
        let fact = failure.failure_fact();
        let catalog = Arc::new(OriginalCaptureCatalogFailure {
            inner: Arc::clone(original.runtime.novarocks_catalog()),
            failure,
            reads: std::sync::atomic::AtomicUsize::new(0),
        });
        let runtime = Arc::new(IcebergMetadataContext::with_catalog_for_test(
            original.runtime.control_state().clone(),
            original.runtime.resources().clone(),
            catalog.clone(),
        ));
        let metadata =
            IcebergMetadata::new(original.descriptor.clone(), original.incarnation, runtime);
        executor.block_on(async {
            let request = original_capture_request(&metadata, "catalog_failure");
            let preparation = metadata
                .prepare_table(ConnectorTableRequest {
                    table: request.table.clone(),
                    resolution: request.resolution,
                    context: request.context.clone(),
                })
                .await
                .expect_err("actual catalog failure");
            let current = metadata
                .capture_table_object_binding_async(request.clone())
                .await
                .err()
                .expect("actual Current loader failure");
            let (_release, port) = footer_port(&metadata);
            let port: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort> = port;
            let mut owner = None;
            let capture = metadata
                .capture_table_object_with_snapshot_cpu_in(request, &port, &mut owner)
                .await
                .err()
                .expect("actual stable capture loader failure");
            assert!(
                owner.is_some(),
                "the original Source stays in caller custody on refusal"
            );
            let (_release, port) = footer_port(&metadata);
            let discovery = metadata
                .discover_table_async(
                    ConnectorTableRequest {
                        table: original_capture_request(&metadata, "catalog_failure").table,
                        resolution: ConnectorTableResolution::StrictBaseTable,
                        context: context(),
                    },
                    novarocks_connector_api::connector::DiscoveryProjection::default(),
                    port.clone(),
                )
                .await
                .unwrap_err();
            assert_eq!(port.calls.load(Ordering::SeqCst), 0);
            for error in [&preparation, &current, &capture, &discovery] {
                assert_eq!(error.failure_fact(), fact);
                assert_eq!(
                    error.source().unwrap().downcast_ref::<SharedFailureCause>(),
                    Some(&cause)
                );
                let original = cause
                    .downcast_ref::<ConnectorError>()
                    .expect("actual catalog error type");
                assert_eq!(original.kind(), ConnectorErrorKind::Unavailable);
            }
            assert_eq!(
                catalog.reads.load(Ordering::SeqCst),
                4,
                "each request reached the real catalog loader; no negative-cache shortcut"
            );
        });
    }

    #[test]
    fn stable_metadata_capture_keeps_original_owner_and_waits_for_cpu_footer() {
        use crate::catalog::catalog_request::CatalogPublicationRequest;
        use crate::catalog::error::CatalogOutcome;
        use std::sync::atomic::Ordering;
        let (executor, _warehouse, metadata) = connector();
        executor.block_on(async {
            for request in [
                CatalogPublicationRequest::CreateNamespace {
                    namespace: crate::catalog::CatalogNamespaceName::new("capture_original"),
                    properties: HashMap::new(), no_op_if_exists: false,
                },
                CatalogPublicationRequest::CreateTable {
                    namespace: crate::catalog::CatalogNamespaceName::new("capture_original"),
                    creation: crate::iceberg::TableCreation::builder().name("t".into()).schema(
                        Schema::builder().with_fields(vec![Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)))]).build().unwrap()
                    ).format_version(FormatVersion::V2).build(),
                    no_op_if_exists: false,
                },
            ] {
                let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(&metadata.runtime, metadata.incarnation, request).await;
                assert!(matches!(outcome, CatalogOutcome::KnownCommitted { .. }), "{outcome:?}");
            }
            let (release, concrete) = footer_port(&metadata);
            let port: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort> = concrete.clone();
            // The synchronous _in author installs its actual Source even if
            // the returned original F has never been polled.
            let mut unpolled_owner = None;
            let unpolled = metadata.capture_table_object_with_snapshot_cpu_in(original_capture_request(&metadata, "capture_original"), &port, &mut unpolled_owner);
            drop(unpolled);
            assert!(unpolled_owner.is_some());
            assert_eq!(concrete.calls.load(Ordering::SeqCst), 0);
            drop(unpolled_owner);
            let mut owner = None;
            let mut original = metadata.capture_table_object_with_snapshot_cpu_in(original_capture_request(&metadata, "capture_original"), &port, &mut owner);
            // Real filesystem preparation may itself yield. Wait for the actual
            // CPU submission, without assuming one loader poll completes I/O.
            let started = concrete.started.notified();
            tokio::pin!(started);
            started.as_mut().enable();
            tokio::select! {
                result = original.as_mut() => panic!("binding handed off before footer: {}", result.is_ok()),
                _ = &mut started => {},
            }
            // Retain the SAME original Future while a temporary borrower exits.
            let mut borrower = Box::pin(std::future::poll_fn(|cx| original.as_mut().poll(cx)));
            assert!(futures::poll!(&mut borrower).is_pending());
            assert_eq!(concrete.calls.load(Ordering::SeqCst), 1);
            assert!(!concrete.closed.load(Ordering::SeqCst));
            drop(borrower);
            release.send(()).unwrap();
            let (binding, snapshot) = original.await.unwrap();
            assert_eq!(binding.metadata.identity.table.as_ref(), "t");
            assert_eq!(snapshot, None);
            assert!(concrete.closed.load(Ordering::SeqCst));
            assert_eq!(concrete.calls.load(Ordering::SeqCst), 1);
            let weak = Arc::downgrade(owner.as_ref().unwrap().value::<crate::catalog_control::statistics::scoped_cpu::scoped_capture::MetadataCaptureOriginal>(metadata.descriptor.catalog_name.as_str()).unwrap());
            let rejected = metadata.capture_table_object_with_snapshot_cpu_in(original_capture_request(&metadata, "capture_original"), &port, &mut owner).await.err().expect("occupied original receiver");
            assert_eq!(rejected.kind(), ConnectorErrorKind::InvalidRequest);
            assert!(weak.upgrade().is_some());
            drop(owner);
            assert!(weak.upgrade().is_none(), "binding result does not hide the original runtime header");
        });
    }
}
