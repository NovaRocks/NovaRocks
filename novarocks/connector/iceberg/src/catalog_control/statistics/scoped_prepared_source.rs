// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! The one typed source preparation. Pure phases borrow the original CPU
//! Source; only the original async driver services request access and FileIO.
// Design: ADR-0207 (docs/adr/ADR-0207-single-prepared-change-window-and-frozen-source-endpoints.md)
use super::*;
use crate::catalog::SnapshotLoading;
use crate::change_planning::{AppendScan, ChangeWindowPlan, SourceSchema};
use crate::iceberg::spec::SchemaRef;
use crate::loaded_table::{IcebergAttemptTableAccess, IcebergPhysicalTable};
use novarocks_connector_api::connector::read_stack::ConnectorReadSourcePreparationRequest;
use novarocks_connector_api::connector::read_stack::adapter::TypedConnectorPreparedSourceRead;
use novarocks_connector_api::connector::{
    ConnectorChangeWindowFacts, ConnectorChangeWindowNetZeroBasis,
    ConnectorChangeWindowNotIncrementalReason, ConnectorMetadataCpuPort,
    ConnectorOriginalResultScope, ConnectorProcessLocalPayload, ConnectorRequestContext,
    ConnectorRowMutationCurrent, ConnectorTableMetadata,
};
use novarocks_connector_types::{
    CatalogHandle, ConnectorExactSemanticRevision, ConnectorTableObjectId, LocalConnectorBindingKey,
};
use novarocks_connector_types::{
    ConnectorExactPartitionSliceOutcome, ConnectorReadChangeWindow, ConnectorReadSourceSelection,
};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

/// Original observation coverage and access provenance. All fields are
/// immutable, process-local facts; none is a live access or resource grant.
pub(crate) struct IcebergObservedSourceReadFacts {
    pub(crate) access: Arc<IcebergAttemptTableAccess>,
    pub(crate) snapshots: crate::catalog::SnapshotLoading,
    pub(crate) projection: crate::metadata::TableMetadataProjection,
}

impl IcebergObservedSourceReadFacts {
    pub(crate) fn for_row_mutation_current<'a>(
        source: &'a ConnectorRowMutationCurrent,
        owner: &LocalConnectorBindingKey,
    ) -> Result<&'a Self, ConnectorError> {
        let identity = source.identity();
        if identity.catalog_name != owner.catalog_name {
            return Err(invalid(
                "Iceberg mutation Current read belongs to another table owner",
            ));
        }
        let observed = Self::current_all(
            source.original_source(),
            owner,
            &identity.namespace,
            &identity.table,
        )?;
        let metadata = observed.access.metadata();
        if crate::commit::write_shared::write_target_snapshot_id(
            metadata,
            source.target_ref().as_str(),
        )? != source.snapshot_id()
        {
            return Err(invalid(
                "Iceberg mutation Current read differs from its signed ref base",
            ));
        }
        Ok(observed)
    }

    pub(crate) fn current_all<'a>(
        original: &'a ConnectorProcessLocalPayload,
        owner: &LocalConnectorBindingKey,
        namespace: &str,
        table: &str,
    ) -> Result<&'a Self, ConnectorError> {
        let observed = Self::current(original, owner, namespace, table)?;
        if observed.snapshots != crate::catalog::SnapshotLoading::All {
            return Err(invalid(
                "Iceberg row mutation requires the complete original current table observation",
            ));
        }
        Ok(observed)
    }

    /// Current names and refs suffice to interpret the keyed documents
    /// carried by the observed table and its main snapshot.
    pub(crate) fn current<'a>(
        original: &'a ConnectorProcessLocalPayload,
        owner: &LocalConnectorBindingKey,
        namespace: &str,
        table: &str,
    ) -> Result<&'a Self, ConnectorError> {
        original.validate_owner(owner)?;
        let observed = original.value::<Self>(owner.catalog_name.as_str())?;
        let ident = observed.access.identifier();
        if !matches!(
            observed.projection,
            crate::metadata::TableMetadataProjection::Current
        ) || ident.namespace().to_url_string() != namespace
            || ident.name() != table
        {
            return Err(invalid(
                "Iceberg Current observation belongs to another table or selector",
            ));
        }
        Ok(observed)
    }
}

pub(crate) struct PreparedRelations {
    pub(crate) to: crate::typed_read::IcebergTableHandle,
    pub(crate) from: Option<crate::typed_read::IcebergTableHandle>,
    pub(crate) delta: Option<crate::typed_read::IcebergChangeWindowHandle>,
}

/// Immutable FE facts only. No request FileIO, live reader, CPU receipt or
/// credential response crosses from the original Source into this value.
pub struct IcebergPreparedSourceRead {
    pub(crate) owner: LocalConnectorBindingKey,
    pub(crate) catalog: CatalogHandle,
    pub(crate) request: ConnectorReadSourcePreparationRequest,
    pub(crate) access: Arc<IcebergAttemptTableAccess>,
    pub(crate) relations: PreparedRelations,
    /// An append Delta needs only the To domain at split opening.
    pub(crate) append_only: bool,
    pub(crate) window_facts: Option<ConnectorChangeWindowFacts>,
    pub(crate) window: Option<Arc<crate::typed_read::WindowFiles>>,
    pub(crate) to_metadata: Arc<ConnectorTableMetadata>,
}
impl std::fmt::Debug for IcebergPreparedSourceRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergPreparedSourceRead")
            .finish_non_exhaustive()
    }
}

enum Phase {
    Prepare,
    Bind,
    BindEndpoints,
    Finish,
}
type ReacquiredSource = (Arc<IcebergAttemptTableAccess>, IcebergPhysicalTable);
type AccessLoader = Pin<Box<dyn Future<Output = Result<ReacquiredSource, ConnectorError>> + Send>>;

struct AppendDiscovery {
    scan: AppendScan,
    domain: Arc<crate::delete_semantics::ReadDomain>,
}

pub(crate) struct Work {
    binding: novarocks_connector_types::ConnectorReadBinding,
    incarnation: novarocks_connector_types::LocalConnectorBindingEpoch,
    runtime: Arc<crate::metadata_context::IcebergMetadataContext>,
    request: ConnectorReadSourcePreparationRequest,
    context: ConnectorRequestContext,
    original: ConnectorOriginalResultScope,
    phase: Phase,
    access: Option<Arc<IcebergAttemptTableAccess>>,
    physical: Option<IcebergPhysicalTable>,
    schema: Option<SchemaRef>,
    projection: Option<SourceSchema>,
    complete_window_history: bool,
    append: Option<AppendDiscovery>,
    loader: Option<AccessLoader>,
    loaded: Option<Result<ReacquiredSource, ConnectorError>>,
    loader_foreign: bool,
    loader_exited: bool,
    snapshot: Option<Arc<IcebergMetadataCpuOriginal>>,
    domains: Option<[Arc<crate::delete_semantics::ReadDomain>; 2]>,
    live_files: Option<super::scoped_snapshot::ScopedReadSnapshot>,
    endpoint: Option<super::scoped_snapshot::ScopedReadSnapshot>,
    window: Option<Arc<crate::typed_read::WindowFiles>>,
    result: Option<Result<Arc<IcebergPreparedSourceRead>, ConnectorError>>,
}
impl Work {
    fn run_phase(&mut self) -> Result<(), ConnectorError> {
        self.original.check_active().map_err(|e| {
            super::scoped_read::checked_read(
                crate::read_snapshot::scoped_capture::ReadFailure::Original(e.into()),
            )
        })?;
        self.context.check_active()?;
        match self.phase {
            Phase::Prepare => self.prepare(),
            Phase::Bind | Phase::BindEndpoints => self.bind(),
            Phase::Finish if self.request.exact_partition_slice().is_some() => self.finish(None),
            Phase::Finish if self.append.is_some() => self.finish_append(),
            Phase::Finish => {
                let physical = self.physical.as_ref().expect("frozen source physical view");
                let domains = self
                    .domains
                    .as_ref()
                    .expect("original endpoint interpretations");
                let mut observation = self.endpoint.take().expect("original window observation");
                let [from, to] = observation.window.take().expect("original endpoint pair");
                let partition_types =
                    crate::typed_boundary::change_window_partition_types(&domains[1])?;
                let mut files = Vec::new();
                let window_facts = crate::change_planning::analyze_change_window(
                    physical.table.metadata(),
                    self.schema.as_ref().expect("frozen To schema"),
                    &from.files,
                    &to.files,
                    |file| &file.read_file,
                    &self.context,
                    |change| {
                        files.push(crate::typed_read::WindowFile::project(
                            change,
                            &partition_types,
                        )?);
                        Ok(())
                    },
                )?;
                // Both complete observations and the immutable-file checks
                // must succeed before a From-only limitation can select To.
                if from.historical_equality_key.is_some() {
                    let ConnectorReadSourceSelection::ChangeWindow(window) =
                        self.request.selection()
                    else {
                        return Err(invalid("historical equality key outside a change window"));
                    };
                    return self.finish(Some(ConnectorChangeWindowFacts::NotIncremental(
                        novarocks_connector_api::connector::ConnectorChangeWindowNotIncrementalReason::FromProjectionUnavailable {
                            from_snapshot_id: window.from_snapshot_id(),
                        },
                    )));
                }
                if !files.is_empty() {
                    let specs = [
                        from.specs.as_ref().expect("original From inventory").ids(),
                        to.specs.as_ref().expect("original To inventory").ids(),
                    ];
                    self.window = Some(crate::typed_read::WindowFiles::freeze(
                        files,
                        specs,
                        Some(&self.context),
                    )?);
                    #[cfg(test)]
                    crate::read_snapshot::change_window::record_receipt(
                        domains,
                        self.window.as_ref().unwrap(),
                    );
                }
                self.finish(Some(window_facts))
            }
        }
    }
    pub(super) fn run(&mut self) {
        if let Err(error) = self.run_phase() {
            self.result = Some(Err(error));
        }
    }
    fn prepare(&mut self) -> Result<(), ConnectorError> {
        let owner = LocalConnectorBindingKey {
            catalog_name: self.binding.catalog_handle().catalog_name().clone(),
            incarnation: self.incarnation,
        };
        self.request
            .observed_source_facts()
            .validate_owner(&owner)?;
        if self.request.observed_table().owner() != self.binding.catalog_handle().catalog_name() {
            return Err(invalid("source pin belongs to another connector instance"));
        }
        let payload: crate::metadata::IcebergTablePayload =
            crate::metadata_json::from_slice(self.request.observed_table().payload())
                .map_err(|e| invalid(format!("decode original source observation: {e}")))?;
        if payload.metadata_table_type.is_some()
            || payload.explicit_files.is_some()
            || !payload.prepared_files.is_empty()
            || payload.namespace != self.request.name().schema_name()
            || payload.table != self.request.name().table_name()
        {
            return Err(invalid("source pin does not name its exact base table"));
        }
        let info = payload
            .table_info
            .as_ref()
            .ok_or_else(|| invalid("source pin has no frozen table descriptor"))?;
        let serialized = info
            .serialized_metadata
            .as_ref()
            .ok_or_else(|| invalid("source pin has no complete frozen metadata"))?;
        let metadata: crate::iceberg::spec::TableMetadata =
            crate::metadata_json::from_metadata_str(serialized)
                .map_err(|e| invalid(format!("decode frozen source metadata: {e}")))?;
        let observed = self
            .request
            .observed_source_facts()
            .value::<IcebergObservedSourceReadFacts>(
                self.binding.catalog_handle().catalog_name().as_str(),
            )?;
        let access = Arc::clone(&observed.access);
        if crate::delete_semantics::canonical_metadata_json(&metadata)
            .map_err(|e| invalid(e.to_string()))?
            != crate::delete_semantics::canonical_metadata_json(access.metadata())
                .map_err(|e| invalid(e.to_string()))?
            || access.identifier().namespace().to_url_string() != payload.namespace
            || access.identifier().name() != payload.table
        {
            return Err(invalid(
                "source access frame differs from its original observation",
            ));
        }
        let object = ConnectorTableObjectId::try_new(Bytes::copy_from_slice(
            metadata.uuid().to_string().as_bytes(),
        ))?;
        if &object != self.request.object_id()
            || info.table_uuid.as_deref() != Some(metadata.uuid().to_string().as_str())
        {
            return Err(ConnectorError::table_object_binding(
                novarocks_connector_types::ConnectorTableObjectBindingFailure::Replaced,
                "source pin UUID differs from its original table object",
            ));
        }
        if info.schema_id != metadata.current_schema_id() {
            return Err(invalid(
                "source observation schema fallback differs from its frozen metadata",
            ));
        }
        let projection = if self.request.uses_current_schema() {
            if !matches!(
                observed.projection,
                crate::metadata::TableMetadataProjection::Current
            ) {
                return Err(invalid(
                    "Current source preparation requires an original Current observation",
                ));
            }
            SourceSchema::Current
        } else {
            SourceSchema::Snapshot(info.schema_id)
        };
        self.projection = Some(projection);
        let selection = self.request.selection();
        match selection {
            ConnectorReadSourceSelection::Snapshot(_)
            | ConnectorReadSourceSelection::CurrentAtSnapshot(_) => {
                if self.request.from_revision().is_some() {
                    return Err(invalid("snapshot source has a From revision"));
                }
            }
            ConnectorReadSourceSelection::ChangeWindow(window) => {
                check_revision(
                    &self.binding.catalog_binding(),
                    &object,
                    window.from_snapshot_id(),
                    self.request
                        .from_revision()
                        .ok_or_else(|| invalid("window source has no From revision"))?,
                )?;
            }
        }
        let to = selection.to_snapshot_id();
        if let crate::metadata::TableMetadataProjection::SnapshotTo(selected) = observed.projection
            && selected != to
        {
            return Err(invalid(
                "historical projection belongs to another upper snapshot",
            ));
        }
        check_revision(
            &self.binding.catalog_binding(),
            &object,
            to,
            self.request.to_revision(),
        )?;
        self.complete_window_history = observed.snapshots != SnapshotLoading::All
            && matches!(
                selection,
                ConnectorReadSourceSelection::ChangeWindow(window)
                    if window.from_snapshot_id() != to || metadata.snapshot_by_id(to).is_none()
            );
        if self.complete_window_history
            && let ConnectorReadSourceSelection::ChangeWindow(window) = selection
            && metadata.snapshot_by_id(to).is_some()
        {
            // Refs may already contain every required edge. The lower body
            // only matters if a signed difference is still a candidate.
            let proof = crate::snapshot_history::lineage(
                &metadata,
                Some(window.from_snapshot_id()),
                to,
                true,
                &self.context,
            )?;
            self.complete_window_history = proof.missing_body
                || (self.request.append_scan().is_none()
                    && proof.relation
                        == novarocks_connector_api::connector::ConnectorMvSourceWindow::Advanced
                    && metadata.snapshot_by_id(window.from_snapshot_id()).is_none());
        }
        if self.complete_window_history {
            // An implicit window always retains the original Current schema.
            // Missing Refs entries say nothing about the historical window.
            if self.request.uses_current_schema() || metadata.snapshot_by_id(to).is_some() {
                self.schema = Some(projection.resolve(&metadata, to)?);
            }
            self.access = Some(access);
            return Ok(());
        }
        let schema = projection.resolve(&metadata, to)?;
        let physical = access.reacquired_request_scoped(
            self.runtime
                .resources()
                .planning_binding()
                .for_request(self.context.clone()),
            self.runtime
                .resources()
                .catalog_runtime()
                .iceberg_runtime()
                .clone(),
        )?;
        self.access = Some(access);
        self.physical = Some(physical);
        self.schema = Some(schema);
        match self.request.selection() {
            ConnectorReadSourceSelection::Snapshot(_)
            | ConnectorReadSourceSelection::CurrentAtSnapshot(_)
                if self.request.exact_partition_slice().is_some() =>
            {
                Ok(())
            }
            ConnectorReadSourceSelection::Snapshot(_)
            | ConnectorReadSourceSelection::CurrentAtSnapshot(_) => self.finish(None),
            ConnectorReadSourceSelection::ChangeWindow(window) => self.prepare_window(window),
        }
    }
    fn bind(&mut self) -> Result<(), ConnectorError> {
        // The actual original access result wins over a later check.
        let (access, physical) = self
            .loaded
            .as_ref()
            .expect("original access result")
            .as_ref()
            .map_err(Clone::clone)?;
        if self.complete_window_history {
            let original = self
                .access
                .as_ref()
                .expect("original source pin")
                .metadata();
            for key in [
                "schema.name-mapping.default",
                crate::schema_mapping::nominal_declaration::PROPERTY,
            ] {
                if original.properties().get(key) != access.metadata().properties().get(key) {
                    return Err(corrupt(
                        "completed change-window read declarations differ from the original pin",
                    ));
                }
            }
        }
        self.access = Some(Arc::clone(access));
        self.physical = Some(physical.clone());
        if !self.complete_window_history {
            return Ok(());
        }

        let ConnectorReadSourceSelection::ChangeWindow(window) = self.request.selection() else {
            return Err(invalid("non-window source completed snapshot history"));
        };
        let schema = self
            .projection
            .expect("original schema choice")
            .resolve(physical.table.metadata(), window.to_snapshot_id())?;
        if self
            .schema
            .as_ref()
            .is_some_and(|original| original != &schema)
        {
            return Err(corrupt(
                "completed change-window schema differs from its original To pin",
            ));
        }
        self.schema = Some(schema);
        if matches!(self.phase, Phase::BindEndpoints) {
            self.phase = Phase::Bind;
            self.prepare_endpoints(window)
        } else {
            self.prepare_window(window)
        }
    }
    fn prepare_window(&mut self, window: ConnectorReadChangeWindow) -> Result<(), ConnectorError> {
        if let Some((_, physical_columns)) = self.request.append_scan() {
            let metadata = self
                .physical
                .as_ref()
                .expect("frozen source physical view")
                .table
                .metadata();
            let to = window.to_snapshot_id();
            let Some(scan) = crate::change_planning::append_scan(
                metadata,
                window.from_snapshot_id(),
                to,
                self.schema.as_ref().expect("frozen To schema"),
                physical_columns,
                &self.context,
            )?
            else {
                return self.append_unavailable(window);
            };
            let domain = crate::read_snapshot::mint_read_domain(
                metadata,
                to,
                self.schema.as_ref().expect("frozen To schema"),
            )
            .map_err(corrupt)?;
            let empty = scan.snapshots.is_empty();
            self.append = Some(AppendDiscovery { scan, domain });
            if empty {
                let basis = if window.from_snapshot_id() == to {
                    ConnectorChangeWindowNetZeroBasis::SameSnapshot
                } else {
                    ConnectorChangeWindowNetZeroBasis::ReplaceOnly
                };
                return self.finish(Some(ConnectorChangeWindowFacts::NetZero(basis)));
            }
            return Ok(());
        }
        self.prepare_endpoints(window)
    }

    fn append_unavailable(
        &mut self,
        window: ConnectorReadChangeWindow,
    ) -> Result<(), ConnectorError> {
        self.append = None;
        self.live_files = None;
        self.endpoint = None;
        if let Some((false, false)) = self.request.append_scan() {
            // Request the lower body only if the append proof failed and a
            // signed difference still needs it.
            let metadata = self
                .access
                .as_ref()
                .expect("original source access")
                .metadata();
            if !self.complete_window_history
                && metadata.snapshot_by_id(window.from_snapshot_id()).is_none()
                && self
                    .request
                    .observed_source_facts()
                    .value::<IcebergObservedSourceReadFacts>(
                        self.binding.catalog_handle().catalog_name().as_str(),
                    )?
                    .snapshots
                    != SnapshotLoading::All
                && crate::snapshot_history::lineage(
                    metadata,
                    Some(window.from_snapshot_id()),
                    window.to_snapshot_id(),
                    true,
                    &self.context,
                )?
                .relation
                    == novarocks_connector_api::connector::ConnectorMvSourceWindow::Advanced
            {
                self.complete_window_history = true;
                self.phase = Phase::BindEndpoints;
                return Ok(());
            }
            return self.prepare_endpoints(window);
        }
        self.finish(Some(ConnectorChangeWindowFacts::NotIncremental(
            ConnectorChangeWindowNotIncrementalReason::AppendUnavailable {
                from_snapshot_id: window.from_snapshot_id(),
            },
        )))
    }

    fn finish_append(&mut self) -> Result<(), ConnectorError> {
        let ConnectorReadSourceSelection::ChangeWindow(window) = self.request.selection() else {
            return Err(invalid("append discovery requires a change window"));
        };
        let additions = self.endpoint.take().expect("selected append files");
        if additions.missing_additions
            || (self.append.as_ref().unwrap().scan.check_live_files
                && !crate::change_planning::append_files_survive(
                    &additions.files,
                    &self.live_files.as_ref().expect("current files").files,
                    &self.context,
                )?)
        {
            return self.append_unavailable(window);
        }
        let metadata = self
            .physical
            .as_ref()
            .expect("frozen source physical view")
            .table
            .metadata();
        let domain = &self.append.as_ref().expect("append discovery").domain;
        let integers = crate::scalar_integer_domain::metadata_declarations(metadata)?;
        let projection =
            crate::typed_boundary::ChangeWindowEndpointProjection::new(domain, &integers)?;
        let partition_types = crate::typed_boundary::change_window_partition_types(domain)?;
        let planned = additions
            .files
            .into_iter()
            .map(|file| {
                self.context.check_active()?;
                projection.plan(file)
            })
            .collect::<Result<Vec<_>, ConnectorError>>()?;
        let mut files = Vec::new();
        let facts = crate::change_planning::analyze_change_window(
            metadata,
            self.schema.as_ref().expect("frozen To schema"),
            &[],
            &planned,
            |file| &file.read_file,
            &self.context,
            |change| {
                files.push(crate::typed_read::WindowFile::project(
                    change,
                    &partition_types,
                )?);
                Ok(())
            },
        )?;
        if !files.is_empty() {
            let specs = additions
                .referenced_specs
                .as_ref()
                .expect("append spec inventory")
                .ids();
            self.window = Some(crate::typed_read::WindowFiles::freeze(
                files,
                [&[], specs],
                Some(&self.context),
            )?);
        }
        self.finish(Some(facts))
    }

    fn prepare_endpoints(
        &mut self,
        window: ConnectorReadChangeWindow,
    ) -> Result<(), ConnectorError> {
        let physical = self.physical.as_ref().expect("frozen source physical view");
        match crate::change_planning::prepare_change_window_for_schema(
            physical.table.metadata(),
            window.from_snapshot_id(),
            window.to_snapshot_id(),
            self.projection.expect("original schema choice"),
            &self.context,
        )? {
            ChangeWindowPlan::Resolved(window_facts) => self.finish(Some(window_facts)),
            ChangeWindowPlan::Endpoints { schema } => {
                if self.schema.as_ref() != Some(&schema) {
                    return Err(corrupt(
                        "change-window lineage schema differs from its original To pin",
                    ));
                }
                Ok(())
            }
        }
    }
    fn finish(
        &mut self,
        window_facts: Option<ConnectorChangeWindowFacts>,
    ) -> Result<(), ConnectorError> {
        let physical = self.physical.as_ref().expect("same frozen source view");
        let selection = self.request.selection();
        let to = selection.to_snapshot_id();
        let source_schema = self.projection.expect("original schema choice");
        let projection = match source_schema {
            SourceSchema::Current => {
                crate::metadata::TableMetadataProjection::CurrentSnapshotTo(to)
            }
            SourceSchema::Snapshot(_) => crate::metadata::TableMetadataProjection::SnapshotTo(to),
        };
        let request = novarocks_connector_api::connector::ConnectorTableRequest {
            table: novarocks_connector_types::ConnectorTableIdentity {
                catalog_name: self.binding.catalog_handle().catalog_name().clone(),
                namespace: Arc::from(self.request.name().schema_name()),
                table: Arc::from(self.request.name().table_name()),
            },
            resolution:
                novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
            context: self.context.clone(),
        };
        let (to_metadata, domains) =
            crate::metadata::with_pure_schema_creation(&self.context, |creation| {
                crate::metadata::build_table_metadata_with_domains(
                    crate::metadata::TableMetadataBuildInput {
                        descriptor: &self.binding.catalog_binding(),
                        incarnation: self.incarnation,
                        request,
                        loaded: physical.clone(),
                        table_name: self.request.name().table_name().to_string(),
                        metadata_table_type: None,
                        snapshots: if self.complete_window_history {
                            SnapshotLoading::All
                        } else {
                            self.request
                                .observed_source_facts()
                                .value::<IcebergObservedSourceReadFacts>(
                                    self.binding.catalog_handle().catalog_name().as_str(),
                                )?
                                .snapshots
                        },
                        projection,
                    },
                    creation,
                )
                .map_err(crate::metadata::metadata_creation_error)
            })?;
        let mut relations = if let Some(append) = &self.append {
            let ConnectorReadSourceSelection::ChangeWindow(window) = selection else {
                return Err(invalid("append source requires a change window"));
            };
            crate::typed_boundary::frozen_append_source_relations(
                self.request.name(),
                physical.table.metadata(),
                window,
                self.schema.as_ref().expect("frozen To schema").clone(),
                append.domain.clone(),
                &domains,
            )?
        } else {
            crate::typed_boundary::frozen_prepared_source_relations(
                self.request.name(),
                physical.table.metadata(),
                self.request.selection(),
                self.schema.as_ref().expect("frozen To schema").clone(),
                source_schema,
                window_facts.as_ref(),
                self.domains.take(),
                &domains,
            )?
        };
        if let Some(predicate) = self.request.exact_partition_slice() {
            let snapshot = self
                .endpoint
                .as_ref()
                .expect("original sliced To observation");
            match crate::typed_read::exact_source_slice::IcebergExactSourcePartitionSlice::prove(
                predicate.clone(),
                physical.table.metadata(),
                &snapshot.files,
                &self.context,
            ) {
                Ok(slice) => relations.to = relations.to.with_exact_source_slice(slice),
                Err(error) if error.kind() == ConnectorErrorKind::Unsupported => {}
                Err(error) => return Err(error),
            }
        }
        self.result = Some(Ok(Arc::new(IcebergPreparedSourceRead {
            owner: LocalConnectorBindingKey {
                catalog_name: self.binding.catalog_handle().catalog_name().clone(),
                incarnation: self.incarnation,
            },
            catalog: self.binding.catalog_handle().clone(),
            request: self.request.clone(),
            access: Arc::clone(self.access.as_ref().expect("original source frame")),
            relations,
            append_only: self.append.is_some() && self.window.is_some(),
            window_facts,
            window: self.window.take(),
            to_metadata: Arc::new(to_metadata),
        })));
        Ok(())
    }
}

impl SourceSchema {
    pub(crate) fn resolve(
        self,
        metadata: &crate::iceberg::spec::TableMetadata,
        to: i64,
    ) -> Result<SchemaRef, ConnectorError> {
        match self {
            Self::Current => frozen_current_source_schema(metadata, to),
            Self::Snapshot(fallback) => frozen_snapshot_schema(metadata, to, fallback),
        }
    }
}

pub(crate) fn frozen_current_source_schema(
    metadata: &crate::iceberg::spec::TableMetadata,
    snapshot: i64,
) -> Result<SchemaRef, ConnectorError> {
    if metadata.current_snapshot_id() != Some(snapshot) {
        return Err(invalid(
            "Current source snapshot differs from its original observation",
        ));
    }
    Ok(metadata.current_schema().clone())
}

pub(crate) fn frozen_snapshot_schema(
    metadata: &crate::iceberg::spec::TableMetadata,
    snapshot: i64,
    fallback: i32,
) -> Result<SchemaRef, ConnectorError> {
    let snapshot = metadata
        .snapshot_by_id(snapshot)
        .ok_or_else(|| invalid("frozen source snapshot is absent"))?;
    metadata
        .schema_by_id(snapshot.schema_id().unwrap_or(fallback))
        .cloned()
        .ok_or_else(|| invalid("frozen source schema is absent"))
}
fn check_revision(
    descriptor: &novarocks_connector_types::CatalogConnectorBinding,
    object: &ConnectorTableObjectId,
    snapshot: i64,
    actual: &ConnectorExactSemanticRevision,
) -> Result<(), ConnectorError> {
    let expected = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
        descriptor.connector_name.clone(),
        object,
        Some(snapshot),
    )?;
    if actual != &expected {
        return Err(invalid(
            "source snapshot and exact semantic revision disagree",
        ));
    }
    Ok(())
}
impl IcebergMetadataCpuOriginal {
    pub(crate) fn prepared_source(
        binding: novarocks_connector_types::ConnectorReadBinding,
        incarnation: novarocks_connector_types::LocalConnectorBindingEpoch,
        runtime: Arc<crate::metadata_context::IcebergMetadataContext>,
        request: ConnectorReadSourcePreparationRequest,
        context: ConnectorRequestContext,
        original: ConnectorOriginalResultScope,
    ) -> Arc<Self> {
        Self::new(
            binding.catalog_binding(),
            incarnation,
            CpuBody::PreparedSource(Box::new(Work {
                binding,
                incarnation,
                runtime,
                request,
                context,
                original,
                phase: Phase::Prepare,
                access: None,
                physical: None,
                schema: None,
                projection: None,
                complete_window_history: false,
                append: None,
                loader: None,
                loaded: None,
                loader_foreign: false,
                loader_exited: false,
                snapshot: None,
                domains: None,
                live_files: None,
                endpoint: None,
                window: None,
                result: None,
            })),
        )
    }
    fn prepared_result_exists(&self) -> bool {
        let original = self.state.lock().unwrap_or_else(|p| p.into_inner());
        matches!(original.as_ref().map(|original| &original.body), Some(CpuBody::PreparedSource(body)) if body.result.is_some())
    }
    fn selected_prepared_error_exists(&self) -> bool {
        let original = self.state.lock().unwrap_or_else(|p| p.into_inner());
        matches!(original.as_ref().map(|original| &original.body), Some(CpuBody::PreparedSource(body)) if body.result.as_ref().is_some_and(Result::is_err))
    }
    fn poll_prepared_access(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        let mut loan = BodyLoan::take(self);
        let CpuBody::PreparedSource(body) = &mut loan.body.as_mut().unwrap().body else {
            return Poll::Ready(Err(invalid("foreign prepared source")));
        };
        if body.loader_foreign {
            return Poll::Ready(Err(invalid(
                "original source access poll or Drop is unproven",
            )));
        }
        if body.loader_exited {
            return Poll::Ready(Ok(()));
        }
        body.loader_foreign = true;
        match body
            .loader
            .as_mut()
            .expect("original access future")
            .as_mut()
            .poll(cx)
        {
            Poll::Pending => {
                body.loader_foreign = false;
                Poll::Pending
            }
            Poll::Ready(raw) => {
                body.loaded = Some(raw);
                drop(body.loader.take());
                body.loader_exited = true;
                body.loader_foreign = false;
                Poll::Ready(Ok(()))
            }
        }
    }
    pub(crate) async fn drive_prepared_source(
        self: &Arc<Self>,
        cpu: &Arc<dyn ConnectorMetadataCpuPort>,
    ) -> Result<(), ConnectorError> {
        let finished = super::run_connector_metadata(cpu, self).await;
        if self.selected_prepared_error_exists() {
            return Ok(());
        }
        finished?;
        if self.prepared_result_exists() {
            return Ok(());
        }
        self.bind_prepared_access(cpu).await?;
        // Missing additions can leave a signed algorithm eligible. Actual
        // discovery failures end the operation without trying another read.
        while !self.prepared_result_exists() {
            let needs_history = {
                let loan = BodyLoan::take(self);
                let CpuBody::PreparedSource(body) = &loan.body.as_ref().unwrap().body else {
                    return Err(invalid("foreign prepared source"));
                };
                matches!(body.phase, Phase::BindEndpoints)
            };
            if needs_history {
                self.bind_prepared_access(cpu).await?;
            } else {
                self.discover_prepared_files(cpu).await?;
            }
        }
        Ok(())
    }

    async fn bind_prepared_access(
        self: &Arc<Self>,
        cpu: &Arc<dyn ConnectorMetadataCpuPort>,
    ) -> Result<(), ConnectorError> {
        {
            let mut loan = BodyLoan::take(self);
            let CpuBody::PreparedSource(body) = &mut loan.body.as_mut().unwrap().body else {
                return Err(invalid("foreign prepared source"));
            };
            let runtime = Arc::clone(&body.runtime);
            let access = Arc::clone(body.access.as_ref().expect("prepared frozen frame"));
            let context = body.context.clone();
            let name = body.request.name().clone();
            let complete_window_history = body.complete_window_history;
            // Complete lineage under the retained location before reacquiring
            // its original access path.
            body.loader_exited = false;
            body.loader = Some(Box::pin(async move {
                let access = if complete_window_history {
                    Arc::new(
                        runtime
                            .complete_frozen_table_access(&access, &context)
                            .await?,
                    )
                } else {
                    access
                };
                let physical = runtime
                    .reacquire_table_access_for_request_async(
                        name.schema_name(),
                        name.table_name(),
                        &access,
                        &context,
                    )
                    .await
                    .map_err(|(kind, message)| ConnectorError::new(kind, message))?;
                Ok((access, physical))
            }));
        }
        std::future::poll_fn(|cx| self.poll_prepared_access(cx)).await?;
        {
            let mut loan = BodyLoan::take(self);
            let original = loan.body.as_mut().unwrap();
            let CpuBody::PreparedSource(body) = &mut original.body else {
                return Err(invalid("foreign prepared source"));
            };
            if !matches!(body.phase, Phase::BindEndpoints) {
                body.phase = Phase::Bind;
            }
            // Preserve an access Err before any subsequent CPU admission.
            if let Some(Err(error)) = &body.loaded {
                body.result = Some(Err(error.clone()));
            }
            original.started = false;
        }
        if self.selected_prepared_error_exists() {
            return Ok(());
        }
        let finished = super::run_connector_metadata(cpu, self).await;
        if self.selected_prepared_error_exists() {
            return Ok(());
        }
        finished
    }

    async fn discover_prepared_files(
        self: &Arc<Self>,
        cpu: &Arc<dyn ConnectorMetadataCpuPort>,
    ) -> Result<(), ConnectorError> {
        let first_endpoint = {
            let loan = BodyLoan::take(self);
            let CpuBody::PreparedSource(body) = &loan.body.as_ref().unwrap().body else {
                return Err(invalid("foreign prepared source"));
            };
            usize::from(
                !body
                    .append
                    .as_ref()
                    .is_some_and(|append| append.scan.check_live_files),
            )
        };
        for index in first_endpoint..2 {
            let (snapshot, id, sliced) = {
                let mut loan = BodyLoan::take(self);
                let CpuBody::PreparedSource(body) = &mut loan.body.as_mut().unwrap().body else {
                    return Err(invalid("foreign prepared source"));
                };
                let physical = body.physical.as_ref().expect("frozen source physical view");
                let schema = body.schema.as_ref().expect("frozen source schema");
                let sliced = body.request.exact_partition_slice().is_some();
                let (id, kind) = if let Some(append) = &body.append {
                    let domain = append.domain.clone();
                    let kind = if index == 0 {
                        super::scoped_snapshot::SnapshotReadKind::PreparedSource { domain }
                    } else {
                        super::scoped_snapshot::SnapshotReadKind::Append {
                            domain,
                            snapshots: append.scan.snapshots.clone(),
                        }
                    };
                    (body.request.selection().to_snapshot_id(), kind)
                } else if sliced {
                    let id = body.request.selection().to_snapshot_id();
                    let domain = crate::read_snapshot::mint_read_domain(
                        physical.table.metadata(),
                        id,
                        schema,
                    )
                    .map_err(corrupt)?;
                    (
                        id,
                        super::scoped_snapshot::SnapshotReadKind::PreparedSource { domain },
                    )
                } else {
                    let ConnectorReadSourceSelection::ChangeWindow(window) =
                        body.request.selection()
                    else {
                        return Err(invalid("snapshot source entered window discovery"));
                    };
                    let domain = |id| {
                        crate::read_snapshot::mint_read_domain(
                            physical.table.metadata(),
                            id,
                            schema,
                        )
                        .map_err(corrupt)
                    };
                    let domains = [
                        domain(window.from_snapshot_id())?,
                        domain(window.to_snapshot_id())?,
                    ];
                    body.domains = Some(domains.clone());
                    (
                        window.to_snapshot_id(),
                        super::scoped_snapshot::SnapshotReadKind::ChangeWindow {
                            domains,
                            // Either kind of To projection may omit an old
                            // equality key needed only for a retraction.
                            current_from: body.request.uses_current_schema()
                                || physical
                                    .table
                                    .metadata()
                                    .snapshot_by_id(window.from_snapshot_id())
                                    .and_then(|snapshot| snapshot.schema_id())
                                    != Some(schema.schema_id()),
                        },
                    )
                };
                let source = Self::read_snapshot_source_for_generation(
                    body.binding.catalog_binding(),
                    body.incarnation,
                    physical.table.clone(),
                    id,
                    body.context.clone(),
                    body.original.clone(),
                    kind,
                );
                body.snapshot = Some(Arc::clone(&source));
                (source, id, sliced)
            };
            let finished = if sliced {
                super::scoped_snapshot::drive_read_snapshot(&snapshot, cpu).await
            } else {
                super::scoped_snapshot::drive_change_window_snapshot(&snapshot, cpu, id).await
            };
            if let Some(error) = snapshot.selected_read_snapshot_error() {
                let mut loan = BodyLoan::take(self);
                let CpuBody::PreparedSource(body) = &mut loan.body.as_mut().unwrap().body else {
                    return Err(invalid("foreign prepared source"));
                };
                body.result = Some(Err(error));
                return Ok(());
            }
            finished?;
            // Store the raw endpoint before retiring its Source. At most one
            // nested snapshot Source is active/retained alongside the parent.
            let mut received = None;
            let taken = snapshot.take_read_snapshot_in(&mut received);
            {
                let mut loan = BodyLoan::take(self);
                let CpuBody::PreparedSource(body) = &mut loan.body.as_mut().unwrap().body else {
                    return Err(invalid("foreign prepared source"));
                };
                match (taken, received) {
                    (Ok(()), Some(Ok(endpoint))) if index == 0 => body.live_files = Some(endpoint),
                    (Ok(()), Some(Ok(endpoint))) => body.endpoint = Some(endpoint),
                    (Ok(()), Some(Err(error))) => body.result = Some(Err(error)),
                    (Err(error), _) => body.result = Some(Err(error)),
                    _ => {}
                }
            }
            if self.selected_prepared_error_exists() {
                return Ok(());
            }
            {
                let mut loan = BodyLoan::take(self);
                let CpuBody::PreparedSource(body) = &mut loan.body.as_mut().unwrap().body else {
                    return Err(invalid("foreign prepared source"));
                };
                drop(body.snapshot.take());
            }
            drop(snapshot);
        }
        {
            let mut loan = BodyLoan::take(self);
            let original = loan.body.as_mut().unwrap();
            let CpuBody::PreparedSource(body) = &mut original.body else {
                return Err(invalid("foreign prepared source"));
            };
            body.phase = Phase::Finish;
            original.started = false;
        }
        let finished = super::run_connector_metadata(cpu, self).await;
        if self.selected_prepared_error_exists() {
            return Ok(());
        }
        finished
    }
    pub(crate) fn take_prepared_source(
        &self,
    ) -> Result<TypedConnectorPreparedSourceRead<Arc<IcebergPreparedSourceRead>>, ConnectorError>
    {
        let mut loan = BodyLoan::take(self);
        let CpuBody::PreparedSource(body) = &mut loan.body.as_mut().unwrap().body else {
            return Err(invalid("foreign prepared source"));
        };
        let source = body
            .result
            .take()
            .ok_or_else(|| invalid("prepared source is not ready"))??;
        Ok(match source.window_facts.clone() {
            Some(window_facts) if source.append_only => {
                TypedConnectorPreparedSourceRead::append_window(
                    Arc::clone(&source),
                    window_facts,
                    Arc::clone(&source.to_metadata),
                )
            }
            Some(window_facts) => TypedConnectorPreparedSourceRead::change_window(
                Arc::clone(&source),
                window_facts,
                Arc::clone(&source.to_metadata),
            ),
            None => {
                if source.request.exact_partition_slice().is_some() {
                    let outcome = source
                        .relations
                        .to
                        .exact_source_slice()
                        .map_or(ConnectorExactPartitionSliceOutcome::NotAligned, |slice| {
                            ConnectorExactPartitionSliceOutcome::Proven(slice.volume())
                        });
                    TypedConnectorPreparedSourceRead::exact_partition_slice(
                        Arc::clone(&source),
                        Arc::clone(&source.to_metadata),
                        outcome,
                    )
                } else {
                    TypedConnectorPreparedSourceRead::snapshot(
                        Arc::clone(&source),
                        Arc::clone(&source.to_metadata),
                    )
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::spec::{
        FormatVersion, NestedField, Operation, PartitionSpec, PrimitiveType, Schema, Snapshot,
        SortOrder, Summary, TableMetadataBuilder, Type,
    };
    use novarocks_connector_api::connector::{
        ConnectorMetadataCpuInput, ConnectorOriginalResultScopeCheck, OriginalResultCheckError,
    };
    use novarocks_connector_types::{
        CatalogConnectorBinding, CatalogName, CatalogVersion, ConnectorName,
        LocalConnectorBindingEpoch,
    };
    use novarocks_fs::{FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    struct Original(Instant);
    impl ConnectorOriginalResultScopeCheck for Original {
        fn original_deadline(&self) -> Instant {
            self.0
        }
        fn check_active(&self) -> Result<(), OriginalResultCheckError> {
            Ok(())
        }
    }
    struct Cpu {
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        calls: AtomicUsize,
    }
    impl ConnectorMetadataCpuPort for Cpu {
        fn submit_metadata_in(
            &self,
            input: &mut Option<ConnectorMetadataCpuInput>,
        ) -> Result<(), ConnectorError> {
            let original = input.as_ref().unwrap();
            assert_eq!(original.descriptor(), &self.descriptor);
            assert_eq!(original.incarnation(), self.incarnation);
            assert_eq!(
                original.original_source_type_id(),
                std::any::TypeId::of::<IcebergMetadataCpuOriginal>()
            );
            self.calls.fetch_add(1, Ordering::SeqCst);
            input.take().unwrap().run_original_phase();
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

    #[test]
    fn typed_source_revision_checks_the_original_connector_object_and_numeric_endpoint() {
        use novarocks_connector_types::{CatalogConnectorBinding, CatalogName, ConnectorName};
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: CatalogName::parse("source").unwrap(),
        };
        let object = ConnectorTableObjectId::try_new(Bytes::from_static(b"object-A")).unwrap();
        let revision = |connector, object: &ConnectorTableObjectId, snapshot| {
            ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                connector, object, snapshot,
            )
            .unwrap()
        };
        // This author validates the exact named fact, without requiring From
        // to exist or To to be Current. Actual lineage has its own classifier.
        let absent_from = revision(descriptor.connector_name.clone(), &object, Some(999));
        check_revision(&descriptor, &object, 999, &absent_from).unwrap();
        let to = revision(descriptor.connector_name.clone(), &object, Some(42));
        check_revision(&descriptor, &object, 42, &to).unwrap();
        let foreign = ConnectorTableObjectId::try_new(Bytes::from_static(b"object-B")).unwrap();
        for mismatch in [
            revision(ConnectorName::parse("paimon").unwrap(), &object, Some(42)),
            revision(descriptor.connector_name.clone(), &foreign, Some(42)),
            revision(descriptor.connector_name.clone(), &object, Some(41)),
            revision(descriptor.connector_name.clone(), &object, None),
        ] {
            assert_eq!(
                check_revision(&descriptor, &object, 42, &mismatch)
                    .unwrap_err()
                    .kind(),
                ConnectorErrorKind::InvalidRequest
            );
        }
    }

    #[test]
    fn frozen_source_prepares_snapshot_and_closed_lineage_without_catalog_or_from_io() {
        let executor = tokio::runtime::Runtime::new().unwrap();
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(30),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: CatalogName::parse("ice").unwrap(),
        };
        let incarnation = novarocks_connector_types::testkit::local_connector_binding_epoch();
        let catalog = CatalogHandle::new(
            descriptor.catalog_name.clone(),
            CatalogVersion::from_bytes([1; 32]),
        );
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(executor.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(executor.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(executor.handle().clone())),
        );
        let runtime = Arc::new(
            crate::metadata_context::IcebergMetadataContext::try_new(
                crate::catalog_control::IcebergCatalogControlState::new(
                    crate::catalog_config::parse_catalog_configuration(
                        "ice",
                        &warehouse.catalog_properties(),
                    )
                    .unwrap(),
                ),
                crate::resources::IcebergMetadataResources::new(
                    binding.clone(),
                    executor.handle().clone(),
                ),
            )
            .unwrap(),
        );
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            warehouse.path().display().to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .add_snapshot(
            Snapshot::builder()
                .with_snapshot_id(42)
                // Refs lacks the intermediate body, so a request for a
                // different ancestor cannot stop at a proven lineage root.
                .with_parent_snapshot_id(Some(41))
                .with_sequence_number(2)
                .with_timestamp_ms(1_700_000_000_000)
                // Neither this nonexistent manifest nor absent From may be
                // read for the closed lineage and ordinary snapshot cases.
                .with_manifest_list("memory://never-enumerated/42.avro".to_string())
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .build(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let object = ConnectorTableObjectId::try_new(Bytes::copy_from_slice(
            metadata.uuid().to_string().as_bytes(),
        ))
        .unwrap();
        let physical = IcebergPhysicalTable::new(
            crate::iceberg::table::Table::builder()
                .identifier(crate::iceberg::TableIdent::new(
                    crate::iceberg::NamespaceIdent::new("db".to_string()),
                    "t".into(),
                ))
                .metadata(Arc::new(metadata))
                .runtime(
                    runtime
                        .resources()
                        .catalog_runtime()
                        .iceberg_runtime()
                        .clone(),
                )
                .file_io(crate::fs_io::build_file_io_for_location(
                    &warehouse.path().display().to_string(),
                    binding.for_request(context.clone()),
                ))
                .build()
                .unwrap(),
        );
        let observed = crate::metadata::with_pure_schema_creation(&context, |creation| {
            crate::metadata::build_table_metadata(
                crate::metadata::TableMetadataBuildInput {
                    descriptor: &descriptor,
                    incarnation,
                    request: novarocks_connector_api::connector::ConnectorTableRequest {
                        table: novarocks_connector_types::ConnectorTableIdentity {
                            catalog_name: descriptor.catalog_name.clone(),
                            namespace: "db".into(),
                            table: "t".into(),
                        },
                        resolution:
                            novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
                        context: context.clone(),
                    },
                    loaded: physical,
                    table_name: "t".into(),
                    metadata_table_type: None,
                    snapshots: crate::catalog::SnapshotLoading::All,
                    projection: crate::metadata::TableMetadataProjection::Current,
                },
                creation,
            )
            .map_err(crate::metadata::metadata_creation_error)
        })
        .unwrap();
        let revision = |snapshot| {
            ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                descriptor.connector_name.clone(),
                &object,
                Some(snapshot),
            )
            .unwrap()
        };
        let name =
            novarocks_connector_api::connector::read_stack::SchemaTableName::try_new("db", "t")
                .unwrap();
        let original_facts = observed
            .source_read_facts()
            .unwrap()
            .value::<IcebergObservedSourceReadFacts>(descriptor.catalog_name.as_str())
            .unwrap();
        let refs = novarocks_connector_api::connector::ConnectorProcessLocalPayload::new(
            LocalConnectorBindingKey {
                catalog_name: descriptor.catalog_name.clone(),
                incarnation,
            },
            Arc::new(IcebergObservedSourceReadFacts {
                access: Arc::clone(&original_facts.access),
                snapshots: crate::catalog::SnapshotLoading::Refs,
                projection: original_facts.projection,
            }),
        );
        let complete = observed.source_read_facts().unwrap();
        for (from, facts) in [
            (None, complete),
            (Some(42), complete),
            (Some(999), complete),
            (Some(42), &refs),
        ] {
            let request = match from {
                None => ConnectorReadSourcePreparationRequest::snapshot(
                    name.clone(),
                    observed.table.clone(),
                    facts.clone(),
                    object.clone(),
                    42,
                    revision(42),
                ),
                Some(from) => ConnectorReadSourcePreparationRequest::change_window(
                    name.clone(),
                    observed.table.clone(),
                    facts.clone(),
                    object.clone(),
                    novarocks_connector_types::ConnectorReadChangeWindow::new(from, 42),
                    revision(from),
                    revision(42),
                ),
            };
            let concrete = Arc::new(Cpu {
                descriptor: descriptor.clone(),
                incarnation,
                calls: AtomicUsize::new(0),
            });
            let cpu: Arc<dyn ConnectorMetadataCpuPort> = concrete.clone();
            let source = IcebergMetadataCpuOriginal::prepared_source(
                novarocks_connector_types::ConnectorReadBinding::new(
                    catalog.clone(),
                    descriptor.connector_name.clone(),
                ),
                incarnation,
                runtime.clone(),
                request,
                context.clone(),
                ConnectorOriginalResultScope::from_original(Arc::new(Original(context.deadline()))),
            );
            executor
                .block_on(source.drive_prepared_source(&cpu))
                .unwrap();
            let loan = BodyLoan::take(&source);
            let CpuBody::PreparedSource(body) = &loan.body.as_ref().unwrap().body else {
                panic!("original source");
            };
            let prepared = body.result.as_ref().unwrap().as_ref().unwrap();
            assert_eq!(prepared.relations.to.snapshot_id(), Some(42));
            assert!(prepared.relations.from.is_none());
            match from {
                Some(42) => {
                    let delta = prepared.relations.delta.as_ref().unwrap();
                    assert_eq!(delta.from_snapshot_id_exclusive(), 42);
                    assert_eq!(delta.to_snapshot_id_inclusive(), 42);
                }
                _ => assert!(prepared.relations.delta.is_none()),
            }
            assert_eq!(prepared.to_metadata.schema().field(0).name(), "id");
            assert_eq!(prepared.window_facts, match from {
                None => None,
                Some(42) => Some(ConnectorChangeWindowFacts::NetZero(novarocks_connector_api::connector::ConnectorChangeWindowNetZeroBasis::SameSnapshot)),
                Some(from) => Some(ConnectorChangeWindowFacts::NotIncremental(novarocks_connector_api::connector::ConnectorChangeWindowNotIncrementalReason::SnapshotAncestryBroken { from_snapshot_id: from })),
            });
            assert_eq!(
                concrete.calls.load(Ordering::SeqCst),
                1,
                "one pure preparation; no access loader or endpoint CPU"
            );
        }
        let request = ConnectorReadSourcePreparationRequest::change_window(
            name,
            observed.table.clone(),
            refs,
            object.clone(),
            novarocks_connector_types::ConnectorReadChangeWindow::new(999, 42),
            revision(999),
            revision(42),
        );
        let cpu: Arc<dyn ConnectorMetadataCpuPort> = Arc::new(Cpu {
            descriptor: descriptor.clone(),
            incarnation,
            calls: AtomicUsize::new(0),
        });
        let source = IcebergMetadataCpuOriginal::prepared_source(
            novarocks_connector_types::ConnectorReadBinding::new(
                catalog,
                descriptor.connector_name,
            ),
            incarnation,
            runtime,
            request,
            context.clone(),
            ConnectorOriginalResultScope::from_original(Arc::new(Original(context.deadline()))),
        );
        executor
            .block_on(source.drive_prepared_source(&cpu))
            .unwrap();
        let loan = BodyLoan::take(&source);
        let CpuBody::PreparedSource(body) = &loan.body.as_ref().unwrap().body else {
            panic!("original source");
        };
        let error = body.result.as_ref().unwrap().as_ref().unwrap_err();
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::Unavailable,
            "Refs absence cannot become an expired From/full rebuild fact"
        );
        assert!(
            error
                .to_string()
                .contains("the held metadata location is missing")
        );
    }
}
