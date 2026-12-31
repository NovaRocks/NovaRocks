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

//! Application catalog materialization for one admitted SQL request.
//!
//! This is intentionally outside `sql::catalog`: it owns connector-facing
//! resolution and the exact binding store used later by statistics and scan
//! preparation.  SQL sees the resulting neutral table facts solely through
//! `PlannerTableProvider`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorControlResolver, ConnectorRequestContext,
};
use novarocks_connector_types::LocalConnectorBindingKey;

use crate::query_bindings::StatementCatalog;
use crate::query_catalog::ConnectorQueryTableMaterialization;
use crate::query_catalog::QueryCatalogService;
use crate::query_catalog::catalog_application_resolution_error;
use crate::query_catalog::load_connector_table_alias_materialization_with_lease_typed;
use crate::query_catalog::load_connector_table_materialization_at_pin;
use crate::query_catalog::load_connector_table_materialization_at_pin_async;
use crate::quoted_metadata_qualification::{CatalogReadFenceError, QualifiedCatalogRead};
use novarocks_query::preparation::bindings::BindingScope;
use novarocks_query::preparation::bindings::{CatalogResolutionError, CatalogResolutionResult};
use novarocks_query::preparation::bindings::{
    QueryScanMaterialization, QueryTableBinding, QueryTableBindingAdmission, QueryTableBindingKey,
};
use novarocks_sql::binding::SqlTableBindingId;
use novarocks_sql::compiler::CatalogRelationMissingKind;
use novarocks_sql::planning::catalog::{
    IcebergMetadataTableProvider, PlannerTableProvider, ResolvedAnalyzerTable,
};

pub(crate) mod redirection;
mod relation;
pub use relation::catalog_fact_from;
mod system;

#[derive(Clone, Copy, Eq, PartialEq)]
enum CatalogAdmissionPhase {
    InitialLookup,
    VerifyObservation,
}

enum MetadataCatalogAdmission {
    Ordinary(Option<crate::CatalogRuntimeObservation>),
    Quoted(QualifiedCatalogRead),
}

fn metadata_pin_error(error: CatalogReadFenceError) -> CatalogResolutionError {
    match error {
        CatalogReadFenceError::Catalog(error) => catalog_application_resolution_error(error),
        CatalogReadFenceError::Connector(error) => CatalogResolutionError::from_connector(error),
    }
}

/// SHOW STATS holds an initial pin before starting governed I/O. Use that
/// generation for the first lookup and return only a verified terminal pin.
pub async fn redirected_statistics_pin(
    catalogs: &dyn crate::CatalogApplicationPort,
    controls: &dyn ConnectorControlResolver,
    context: &ConnectorRequestContext,
    initial: &ConnectorControlPlanningPin,
    source: &novarocks_catalog_types::naming::TableIdentity,
) -> Result<Option<ConnectorControlPlanningPin>, novarocks_sql::compiler::SqlCompileError> {
    use novarocks_sql::compiler::{CheckSubject, SqlCompileError};
    let bindings =
        BindingScope::<StatementCatalog, ()>::try_new().map_err(SqlCompileError::Compilation)?;
    let name = &initial.binding().descriptor().catalog_name;
    let facts =
        bindings.observe_catalog_qualifications(std::slice::from_ref(name), Some(catalogs))?;
    let Some(novarocks_sql::compiler::CatalogQualification::Ready { binding, .. }) =
        facts.observation(name)
    else {
        return Err(SqlCompileError::Compilation(
            "statistics catalog changed before lookup".into(),
        ));
    };
    bindings
        .catalog
        .qualified_catalog_read(binding)
        .map_err(CatalogResolutionError::into_compile)?
        .verify_pin(initial)
        .map_err(catalog_application_resolution_error)
        .map_err(CatalogResolutionError::into_compile)?;
    let Some(target) = redirection::resolve(
        &bindings,
        catalogs,
        controls,
        context,
        &CheckSubject::Statement,
        source,
    )
    .await?
    else {
        return Ok(None);
    };
    if target.binding.catalog_name == *name {
        return Ok(None);
    }
    bindings
        .catalog
        .qualified_catalog_read(&target.binding)
        .map_err(CatalogResolutionError::into_compile)?
        .acquire_for_read(|runtime| bindings.bind_catalog(runtime), catalogs, controls)
        .map(Some)
        .map_err(metadata_pin_error)
        .map_err(CatalogResolutionError::into_compile)
}

pub use crate::query_bindings::connector_query_binding_from_materialization;
/// Application materializer for connector-controlled table metadata.  The
/// interface is intentionally application-owned because it returns an exact
/// lease alongside planner facts.  It is not part of SQL's vocabulary.
pub trait QueryTableBindingLoader: Send + Sync {
    fn connector_read_context(
        &self,
    ) -> Option<(&dyn ConnectorControlResolver, &ConnectorRequestContext)> {
        None
    }

    /// Complete the original read using the pin admitted for this metadata alias.
    fn prepare_metadata_table_at_pin(
        &self,
        _pin: ConnectorControlPlanningPin,
        _namespace: &str,
        _table: &str,
        _kind: novarocks_sql::planning::catalog::MetadataTableKind,
    ) -> CatalogResolutionResult<PreparedQueryTableBinding> {
        Err(CatalogResolutionError::failed(
            "exact metadata binding loader is not injected",
        ))
    }

    fn prepare_metadata_table_at_pin_async<'a>(
        &'a self,
        _pin: ConnectorControlPlanningPin,
        _namespace: &'a str,
        _table: &'a str,
        _kind: novarocks_sql::planning::catalog::MetadataTableKind,
    ) -> futures::future::BoxFuture<'a, CatalogResolutionResult<PreparedQueryTableBinding>> {
        Box::pin(async {
            Err(CatalogResolutionError::failed(
                "asynchronous exact metadata binding loader is not injected",
            ))
        })
    }

    fn prepare_relation_async<'a>(
        &'a self,
        _need: &'a novarocks_sql::compiler::CatalogRelationNeed,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = CatalogResolutionResult<
                        crate::query_catalog::relation::ConnectorQueryRelationMaterialization,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async {
            Err(CatalogResolutionError::from_connector(
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Unsupported,
                    "asynchronous ordinary relation loader is not injected",
                ),
            ))
        })
    }

    fn load_strict_base_table(
        &self,
        catalog: &str,
        namespace: &str,
        table: &str,
        binding: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding>;

    fn load_metadata_table(
        &self,
        catalog: &str,
        namespace: &str,
        table: &str,
        metadata_table_type: novarocks_sql::planning::catalog::MetadataTableKind,
        binding: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding>;

    fn prepare_metadata_table<'a>(
        &'a self,
        catalog: &'a str,
        namespace: &'a str,
        table: &'a str,
        kind: novarocks_sql::planning::catalog::MetadataTableKind,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = CatalogResolutionResult<PreparedQueryTableBinding>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let _ = (catalog, namespace, table, kind);
            Err(CatalogResolutionError::failed(
                "asynchronous metadata binding loader is not injected",
            ))
        })
    }
}

/// Completed connector observation consumed by the original SQL binding author.
/// It carries the same planning pin and opaque handle, never a new lookup.
pub struct PreparedQueryTableBinding {
    materialization: ConnectorQueryTableMaterialization,
    catalog: String,
    namespace: String,
    table: String,
    metadata_kind: Option<novarocks_sql::planning::catalog::MetadataTableKind>,
}

impl PreparedQueryTableBinding {
    fn create(self, binding_id: SqlTableBindingId) -> CatalogResolutionResult<QueryTableBinding> {
        let Self {
            materialization,
            catalog,
            namespace,
            table,
            metadata_kind,
        } = self;
        match metadata_kind {
            None => connector_query_binding_from_materialization(
                materialization,
                &catalog,
                &namespace,
                &table,
                binding_id,
            )
            .map_err(CatalogResolutionError::failed),
            Some(kind) => metadata_query_binding_from_materialization(
                materialization,
                &catalog,
                &namespace,
                &table,
                kind,
                binding_id,
            ),
        }
    }
}

/// Application-owned catalog facade.  Its binding store is request-local and
/// retained by the caller as post-compile context; the SQL catalog trait does
/// not expose it.
pub struct CatalogServiceMaterializer<'a, M> {
    current_catalog: Option<&'a str>,
    service: &'a crate::query_catalog::QueryCatalogService,
    bindings: Arc<BindingScope<StatementCatalog, M>>,
    loader: Box<dyn QueryTableBindingLoader + 'a>,
    local_views: Option<novarocks_query::view::LocalViewSnapshot>,
    system_relations: Option<Arc<novarocks_query::system_tables::SystemTableRegistry>>,
    /// Coordinator-owned catalog admission. The loader still owns the exact
    /// connector lease; this gate preserves Absent versus Unavailable before
    /// Core can materialize an external table.
    catalog_application: Option<&'a dyn crate::CatalogApplicationPort>,
    /// Request-scoped synthetic relations used by application rewrite flows.
    /// They are intentionally kept next to the binding store instead of the
    /// shared memory catalog: SQL can only observe their projected tokenized
    /// scan after this materializer has admitted the exact connector lease.
    selected_overlays: Vec<QueryLocalTableOverlay>,
    query_local_overlays:
        HashMap<novarocks_query::read_catalog::OverlayKey, QueryLocalTableOverlay>,
}

pub use novarocks_query::read_catalog::QueryLocalTableOverlay;
/// Borrow the original statement scope for one round of relation observations.
/// The caller keeps its serialization guard across all recursive view reads.
pub struct RelationInputs<'a, M> {
    pub access:
        &'a novarocks_query::preparation::CompilationAccess<BindingScope<StatementCatalog, M>>,
    pub control: &'a crate::ConnectorControlHost,
    pub service: &'a crate::query_catalog::QueryCatalogService,
    pub overlays: &'a [QueryLocalTableOverlay],
    pub application: Option<&'a dyn crate::CatalogApplicationPort>,
    pub views: &'a Result<
        novarocks_query::view::LocalViewSnapshot,
        novarocks_sql::compiler::SqlCompileError,
    >,
    pub system: &'a Arc<novarocks_query::system_tables::SystemTableRegistry>,
}
impl<'a, M: Default + Send + Sync> RelationInputs<'a, M> {
    pub fn materializer(
        &self,
    ) -> Result<CatalogServiceMaterializer<'a, M>, novarocks_sql::compiler::SqlCompileError> {
        let loader =
            iceberg_table_binding_loader(self.control, self.access.connector_context().clone());
        Ok(CatalogServiceMaterializer::new_with_query_local_overlays(
            self.access.current_catalog(),
            self.service,
            self.access.bindings().clone(),
            loader,
            self.overlays.to_vec(),
        )
        .with_catalog_application(self.application)
        .with_local_views(self.views.clone()?)
        .with_system_relations(self.system.clone()))
    }
    pub async fn complete_view_owners(
        &self,
        facts: &mut [novarocks_sql::compiler::CatalogRelationFact],
    ) -> Result<(), novarocks_sql::compiler::SqlCompileError> {
        novarocks_query::preparation::access_checks::complete_view_owners(
            facts,
            self.access.view_owners(),
            self.control.user_groups().as_ref(),
            self.access.connector_context().stop(),
        )
        .await
    }
}

impl<'a, M: Default + Send + Sync> CatalogServiceMaterializer<'a, M> {
    pub fn bindings(&self) -> &Arc<BindingScope<StatementCatalog, M>> {
        &self.bindings
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn new(
        current_catalog: Option<&'a str>,
        service: &'a crate::query_catalog::QueryCatalogService,
        bindings: Arc<BindingScope<StatementCatalog, M>>,
        loader: Box<dyn QueryTableBindingLoader + 'a>,
    ) -> Self {
        Self::new_with_query_local_overlays(current_catalog, service, bindings, loader, Vec::new())
    }

    pub fn new_with_query_local_overlays(
        current_catalog: Option<&'a str>,
        service: &'a crate::query_catalog::QueryCatalogService,
        bindings: Arc<BindingScope<StatementCatalog, M>>,
        loader: Box<dyn QueryTableBindingLoader + 'a>,
        overlays: Vec<QueryLocalTableOverlay>,
    ) -> Self {
        Self {
            current_catalog,
            service,
            bindings,
            loader,
            local_views: None,
            system_relations: None,
            catalog_application: None,

            selected_overlays: overlays
                .iter()
                .filter(|o| o.key.mv_selection().is_some())
                .cloned()
                .collect(),
            query_local_overlays: overlays
                .into_iter()
                .filter(|o| o.key.mv_selection().is_none())
                .map(|overlay| (overlay.lookup_key(), overlay))
                .collect(),
        }
    }

    pub fn with_system_relations(
        mut self,
        source: Arc<novarocks_query::system_tables::SystemTableRegistry>,
    ) -> Self {
        self.system_relations = Some(source);
        self
    }
    pub fn with_local_views(mut self, snapshot: novarocks_query::view::LocalViewSnapshot) -> Self {
        self.local_views = Some(snapshot);
        self
    }

    pub fn with_catalog_application(
        mut self,
        catalog_application: Option<&'a dyn crate::CatalogApplicationPort>,
    ) -> Self {
        self.catalog_application = catalog_application;
        self
    }

    fn require_catalog_admission(
        &self,
        catalog: &str,
    ) -> CatalogResolutionResult<Option<crate::CatalogRuntimeObservation>> {
        let admitted = self.catalog_admission(catalog, CatalogAdmissionPhase::InitialLookup)?;
        if let Some(observation) = &admitted {
            self.bindings
                .bind_catalog(observation)
                .map_err(CatalogResolutionError::failed)?;
        }
        Ok(admitted)
    }

    fn catalog_admission(
        &self,
        catalog: &str,
        phase: CatalogAdmissionPhase,
    ) -> CatalogResolutionResult<Option<crate::CatalogRuntimeObservation>> {
        let Some(application) = self.catalog_application else {
            return Ok(None);
        };
        let catalog_name =
            novarocks_connector_types::CatalogName::parse(catalog).map_err(|error| {
                CatalogResolutionError::failed(format!(
                    "invalid catalog instance `{catalog}`: {error}"
                ))
            })?;
        let admission = application.admit_catalog(&catalog_name);
        // Only an initial authoritative absence is a SQL missing-relation fact.
        // A later absence must retain its original generation-check failure.
        if phase == CatalogAdmissionPhase::InitialLookup
            && matches!(&admission, crate::CatalogAdmission::Absent)
            && self.bindings.bound_catalog(&catalog_name).is_none()
        {
            return Err(CatalogResolutionError::missing_with_kind(
                CatalogRelationMissingKind::Catalog,
                format!("unknown catalog `{}`", catalog_name.as_str()),
            ));
        }
        admission
            .require_ready(&catalog_name)
            .map(Some)
            .map_err(catalog_application_resolution_error)
    }

    fn verify_catalog_admission(
        &self,
        catalog: &str,
        expected: Option<&crate::CatalogRuntimeObservation>,
    ) -> CatalogResolutionResult<()> {
        let Some(expected) = expected else {
            return Ok(());
        };
        let current = self
            .catalog_admission(catalog, CatalogAdmissionPhase::VerifyObservation)?
            .ok_or_else(|| {
                CatalogResolutionError::failed("catalog admission unexpectedly became legacy")
            })?;
        if &current != expected {
            return Err(CatalogResolutionError::failed(
                "catalog generation changed while acquiring its planning pin",
            ));
        }
        Ok(())
    }

    /// Publish one application-resolved table only after its scan has been
    /// projected into the SQL vocabulary with the token allocated for this
    /// request.  Connector loaders may temporarily use a legacy carrier while
    /// decoding connector metadata, but that carrier must not escape this
    /// method into analysis or the compiler.
    fn bind_for_sql(
        &self,
        key: QueryTableBindingKey,
        load: impl FnOnce(SqlTableBindingId) -> CatalogResolutionResult<QueryTableBinding>,
    ) -> CatalogResolutionResult<SqlTableBindingId> {
        self.bind_for_subject(key, &novarocks_sql::compiler::CheckSubject::Statement, load)
    }
    fn bind_for_subject(
        &self,
        key: QueryTableBindingKey,
        subject: &novarocks_sql::compiler::CheckSubject,
        load: impl FnOnce(SqlTableBindingId) -> CatalogResolutionResult<QueryTableBinding>,
    ) -> CatalogResolutionResult<SqlTableBindingId> {
        self.bindings.resolve_for(key, subject, |id| {
            project_binding_for_sql(id, load(id)?).map_err(CatalogResolutionError::failed)
        })
    }

    fn effective_catalog<'b>(&'b self, override_catalog: Option<&'b str>) -> Option<&'b str> {
        override_catalog.or(self.current_catalog)
    }

    fn query_overlay(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        reader: &novarocks_sql::compiler::CheckSubject,
    ) -> Option<QueryLocalTableOverlay> {
        self.query_local_overlays
            .get(&(
                self.effective_catalog(catalog)
                    .unwrap_or("default_catalog")
                    .to_ascii_lowercase(),
                database.to_ascii_lowercase(),
                table.to_ascii_lowercase(),
                reader.clone(),
            ))
            .cloned()
    }

    fn resolve_table_for_analysis_once(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        reader: &novarocks_sql::compiler::CheckSubject,
    ) -> CatalogResolutionResult<ResolvedAnalyzerTable> {
        match self.effective_catalog(catalog) {
            Some("default_catalog") | None => {
                if let Some(overlay) = self.query_overlay(catalog, database, table, reader) {
                    return self.resolve_query_local_overlay(overlay, database, table);
                }
                let local = self
                    .service
                    .local()
                    .read()
                    .expect("catalog service local read lock");
                let resolved = resolve_local_catalog_table_typed(&local, database, table)?;
                let key = QueryTableBindingKey::strict_base("default_catalog", database, table);
                let token = self.bind_for_sql(key, |binding| {
                    Ok(QueryTableBinding::local(resolved, binding))
                })?;
                Ok(self
                    .bindings
                    .binding(token)
                    .map_err(CatalogResolutionError::failed)?
                    .resolved
                    .clone())
            }
            Some(catalog) => {
                let observation = self.require_catalog_admission(catalog)?;
                if let Some(overlay) = self.query_overlay(Some(catalog), database, table, reader) {
                    let resolved = self.resolve_query_local_overlay(overlay, database, table)?;
                    self.verify_catalog_admission(catalog, observation.as_ref())?;
                    return Ok(resolved);
                }
                let key = QueryTableBindingKey::strict_base(catalog, database, table);
                let token = self.bind_for_sql(key, |binding_id| {
                    self.loader
                        .load_strict_base_table(catalog, database, table, binding_id)
                })?;
                self.verify_catalog_admission(catalog, observation.as_ref())?;
                Ok(self
                    .bindings
                    .binding(token)
                    .map_err(CatalogResolutionError::failed)?
                    .resolved
                    .clone())
            }
        }
    }

    /// Materialize a generated local relation through the same request store
    /// as ordinary external tables.  The factory receives the exact token it
    /// must attach to the SQL table, while frozen connector facts remain paired
    /// with that token in the returned application binding.
    fn resolve_query_local_overlay(
        &self,
        overlay: QueryLocalTableOverlay,
        database: &str,
        table: &str,
    ) -> CatalogResolutionResult<ResolvedAnalyzerTable> {
        let catalog = overlay.catalog.clone();
        let token = self.bind_for_subject(overlay.key, &overlay.reader, |binding_id| {
            (overlay.materialize)(binding_id).map_err(CatalogResolutionError::failed)
        })?;
        let resolved = self
            .bindings
            .binding(token)
            .map_err(CatalogResolutionError::failed)?
            .resolved
            .clone();
        if catalog != "default_catalog" {
            let identity =
                novarocks_sql::planning::catalog::materialization_identity_facts(&resolved);
            if !identity.catalog().eq_ignore_ascii_case(&catalog)
                || !identity.namespace().eq_ignore_ascii_case(database)
                || !identity.table().eq_ignore_ascii_case(table)
            {
                return Err(CatalogResolutionError::failed(format!(
                    "frozen relation `{}` does not match `{catalog}.{database}.{table}`",
                    identity.fqn()
                )));
            }
            return Ok(resolved);
        }
        // Only the SQL lookup is local. Its token still names the original
        // Connector binding, including the exact frozen snapshot and lease.
        novarocks_sql::planning::catalog::project_query_local_overlay_name(
            resolved, database, table,
        )
        .map_err(CatalogResolutionError::failed)
    }

    fn quoted_catalog_admission(
        &self,
        catalog: &str,
        key: &LocalConnectorBindingKey,
    ) -> CatalogResolutionResult<QualifiedCatalogRead> {
        if key.catalog_name.as_str() != catalog {
            return Err(CatalogResolutionError::failed(
                "metadata qualification names a different catalog",
            ));
        }
        self.bindings.catalog.qualified_catalog_read(key)
    }

    fn metadata_catalog_admission(
        &self,
        catalog: &str,
        quoted_key: Option<&LocalConnectorBindingKey>,
    ) -> CatalogResolutionResult<MetadataCatalogAdmission> {
        match quoted_key {
            None => self
                .require_catalog_admission(catalog)
                .map(MetadataCatalogAdmission::Ordinary),
            Some(key) => {
                // Once qualification selected an installed catalog, a later
                // disappearance is a lifecycle failure even on an earlier memo.
                self.catalog_admission(catalog, CatalogAdmissionPhase::VerifyObservation)?;
                self.quoted_catalog_admission(catalog, key)
                    .map(MetadataCatalogAdmission::Quoted)
            }
        }
    }

    fn qualification_application(
        &self,
    ) -> CatalogResolutionResult<&dyn crate::CatalogApplicationPort> {
        self.catalog_application.ok_or_else(|| {
            CatalogResolutionError::failed("quoted metadata requires original catalog admission")
        })
    }

    fn acquire_quoted_metadata_pin(
        &self,
        read: &QualifiedCatalogRead,
    ) -> CatalogResolutionResult<ConnectorControlPlanningPin> {
        let (controls, _) = self.loader.connector_read_context().ok_or_else(|| {
            CatalogResolutionError::failed("exact metadata planning controls are not injected")
        })?;
        read.acquire_for_read(
            |generation| self.bindings.bind_catalog(generation),
            self.qualification_application()?,
            controls,
        )
        .map_err(metadata_pin_error)
    }

    fn verify_quoted_metadata_binding(
        &self,
        read: &QualifiedCatalogRead,
        binding: &QueryTableBinding,
    ) -> CatalogResolutionResult<()> {
        let pin = binding
            .admission
            .exact_planning_pin()
            .map_err(CatalogResolutionError::failed)?;
        read.verify_pin(&pin)
            .map_err(catalog_application_resolution_error)?;
        read.verify_current(self.qualification_application()?)
            .map_err(catalog_application_resolution_error)
    }

    fn finish_metadata_binding(
        &self,
        catalog: &str,
        admission: MetadataCatalogAdmission,
        token: SqlTableBindingId,
    ) -> CatalogResolutionResult<ResolvedAnalyzerTable> {
        if let MetadataCatalogAdmission::Ordinary(observation) = &admission {
            self.verify_catalog_admission(catalog, observation.as_ref())?;
        }
        let binding = self
            .bindings
            .binding(token)
            .map_err(CatalogResolutionError::failed)?;
        if let MetadataCatalogAdmission::Quoted(read) = &admission {
            self.verify_quoted_metadata_binding(read, &binding)?;
        }
        Ok(binding.resolved.clone())
    }

    fn metadata_table_def(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        metadata_table_type: novarocks_sql::planning::catalog::MetadataTableKind,
        quoted_key: Option<&LocalConnectorBindingKey>,
    ) -> CatalogResolutionResult<ResolvedAnalyzerTable> {
        if metadata_table_type == novarocks_sql::planning::catalog::MetadataTableKind::Partitions {
            return Err(CatalogResolutionError::failed(
                "invariant: $partitions is a SQL view over $files",
            ));
        }
        match self.effective_catalog(catalog) {
            Some("default_catalog") | None => {
                if quoted_key.is_some() {
                    return Err(CatalogResolutionError::failed(
                        "quoted metadata qualification requires an external catalog",
                    ));
                }
                let local = self
                    .service
                    .local()
                    .read()
                    .expect("catalog service local read lock");
                resolve_local_catalog_table_typed(&local, database, table)
            }
            Some(catalog) => {
                let admission = self.metadata_catalog_admission(catalog, quoted_key)?;
                let key = QueryTableBindingKey::metadata_with_qualification(
                    catalog,
                    database,
                    table,
                    metadata_table_type,
                    quoted_key,
                );
                let token = self.bind_for_sql(key, |binding_id| match &admission {
                    MetadataCatalogAdmission::Ordinary(_) => self.loader.load_metadata_table(
                        catalog,
                        database,
                        table,
                        metadata_table_type,
                        binding_id,
                    ),
                    MetadataCatalogAdmission::Quoted(read) => self
                        .loader
                        .prepare_metadata_table_at_pin(
                            self.acquire_quoted_metadata_pin(read)?,
                            database,
                            table,
                            metadata_table_type,
                        )?
                        .create(binding_id),
                })?;
                self.finish_metadata_binding(catalog, admission, token)
            }
        }
    }

    /// Resolve an ordinary relation without erasing whether it is absent or
    /// whether its catalog generation failed. SQL completion maps only
    /// `Missing` into a `CatalogRelationFact::missing` response.
    pub fn resolve_table_for_analysis_typed(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> CatalogResolutionResult<ResolvedAnalyzerTable> {
        self.resolve_table_for_analysis_once(
            catalog,
            database,
            table,
            &novarocks_sql::compiler::CheckSubject::Statement,
        )
    }

    /// Resolve an Iceberg metadata relation with the same typed absence
    /// contract as ordinary catalog lookup.
    pub fn resolve_metadata_table_typed(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        metadata_table_type: novarocks_sql::planning::catalog::MetadataTableKind,
    ) -> CatalogResolutionResult<ResolvedAnalyzerTable> {
        self.metadata_table_def(catalog, database, table, metadata_table_type, None)
    }

    async fn resolve_metadata_table_async(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        kind: novarocks_sql::planning::catalog::MetadataTableKind,
        quoted_key: Option<&LocalConnectorBindingKey>,
    ) -> CatalogResolutionResult<ResolvedAnalyzerTable> {
        if kind == novarocks_sql::planning::catalog::MetadataTableKind::Partitions {
            return Err(CatalogResolutionError::failed(
                "invariant: $partitions is a SQL view over $files",
            ));
        }
        match self.effective_catalog(catalog) {
            Some("default_catalog") | None => {
                self.metadata_table_def(catalog, database, table, kind, quoted_key)
            }
            Some(catalog) => {
                let admission = self.metadata_catalog_admission(catalog, quoted_key)?;
                let key = QueryTableBindingKey::metadata_with_qualification(
                    catalog, database, table, kind, quoted_key,
                );
                let token = if self.bindings.resolved_lookup(&key).is_some() {
                    self.bind_for_sql(key, |_| unreachable!("completed binding must not reload"))?
                } else {
                    let observed = match &admission {
                        MetadataCatalogAdmission::Ordinary(_) => {
                            self.loader
                                .prepare_metadata_table(catalog, database, table, kind)
                                .await
                        }
                        MetadataCatalogAdmission::Quoted(read) => {
                            self.loader
                                .prepare_metadata_table_at_pin_async(
                                    self.acquire_quoted_metadata_pin(read)?,
                                    database,
                                    table,
                                    kind,
                                )
                                .await
                        }
                    };
                    self.bind_for_sql(key, |binding| {
                        observed.and_then(|facts| facts.create(binding))
                    })?
                };
                self.finish_metadata_binding(catalog, admission, token)
            }
        }
    }
}

/// A governed lookup preserves the original failure until the caller projects
/// it into its operation-specific diagnostic.
#[derive(Debug)]
pub enum OriginalCatalogError {
    Contract(String),
    Admission(crate::CatalogApplicationError),
    Connector(novarocks_connector_types::ConnectorError),
    Compile(novarocks_sql::compiler::SqlCompileError),
    Relation(CatalogResolutionError),
}
fn contract_error(message: impl Into<String>) -> OriginalCatalogError {
    OriginalCatalogError::Contract(message.into())
}
pub enum CapturedRelation {
    Completed(novarocks_sql::compiler::CatalogRelationFact),
    Observed(novarocks_sql::compiler::CatalogRelationFact),
}
/// A CPU-created lookup suspension. No Connector future is polled while this
/// value is built or completed; its exact lease is used by the named I/O gate.
pub enum OriginalCatalogLookup {
    Fact(novarocks_sql::compiler::CatalogRelationFact),
    Metadata(Box<OriginalCatalogMetadataLookup>),
}
pub struct OriginalCatalogMetadataLookup {
    need: novarocks_sql::compiler::CatalogRelationNeed,
    key: QueryTableBindingKey,
    quoted: Option<QualifiedCatalogRead>,
    pub planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    pub namespace: String,
    pub physical_table: String,
    pub resolution: novarocks_connector_api::connector::ConnectorTableResolution,
    metadata_kind: novarocks_sql::planning::catalog::MetadataTableKind,
}
impl<M: Default + Send + Sync> CatalogServiceMaterializer<'_, M> {
    fn original_catalog_admission(&self, catalog: &str) -> Result<(), OriginalCatalogError> {
        let Some(application) = self.catalog_application else {
            return Ok(());
        };
        let id = novarocks_connector_types::CatalogName::parse(catalog)
            .map_err(|error| contract_error(error.to_string()))?;
        let observation = application
            .admit_catalog(&id)
            .require_ready(&id)
            .map_err(OriginalCatalogError::Admission)?;
        self.bindings
            .bind_catalog(&observation)
            .map_err(contract_error)
    }

    /// Original SQL need, original binding store, exact catalog admission.
    /// Call only in the pure CPU turn; the returned Metadata value is a named
    /// request rather than a callback that may enter a live catalog.
    pub fn begin_original_metadata_lookup(
        &self,
        need: &novarocks_sql::compiler::CatalogRelationNeed,
        controls: &dyn ConnectorControlResolver,
    ) -> Result<OriginalCatalogLookup, OriginalCatalogError> {
        let novarocks_sql::compiler::CatalogLookupTarget::IcebergMetadata { kind } = need.target()
        else {
            return Err(contract_error(
                "original metadata-alias lookup received an ordinary relation",
            ));
        };
        let relation = need.relation();
        let catalog = relation.catalog.as_str();
        if catalog == "default_catalog" {
            return original_catalog_fact(
                need,
                self.metadata_table_def(
                    Some(catalog),
                    &relation.namespace,
                    &relation.table,
                    kind,
                    need.quoted_metadata_binding(),
                ),
            )
            .map(OriginalCatalogLookup::Fact);
        }
        self.original_catalog_admission(catalog)?;
        let quoted = need
            .quoted_metadata_binding()
            .map(|binding| self.quoted_catalog_admission(catalog, binding))
            .transpose()
            .map_err(|error| OriginalCatalogError::Compile(error.into_compile()))?;
        let key = QueryTableBindingKey::metadata_with_qualification(
            catalog,
            &relation.namespace,
            &relation.table,
            kind,
            need.quoted_metadata_binding(),
        );
        if self.bindings.resolved_lookup(&key).is_some() {
            let token = self.bind_for_sql(key, |_| {
                unreachable!("memoized original metadata alias must not reload")
            });
            let resolved = token.and_then(|token| {
                let binding = self
                    .bindings
                    .binding(token)
                    .map_err(CatalogResolutionError::failed)?;
                if let Some(read) = &quoted {
                    self.verify_quoted_metadata_binding(read, &binding)?;
                }
                Ok(binding.resolved.clone())
            });
            if quoted.is_none() {
                self.original_catalog_admission(catalog)?;
            }
            return original_catalog_fact(need, resolved).map(OriginalCatalogLookup::Fact);
        }
        let planning_pin = match &quoted {
            Some(read) => read
                .acquire_for_read(
                    |generation| self.bindings.bind_catalog(generation),
                    self.qualification_application()
                        .map_err(original_metadata_resolution_error)?,
                    controls,
                )
                .map_err(|error| match error {
                    CatalogReadFenceError::Catalog(error) => original_metadata_resolution_error(
                        catalog_application_resolution_error(error),
                    ),
                    CatalogReadFenceError::Connector(error) => {
                        OriginalCatalogError::Connector(error)
                    }
                })?,
            None => crate::connector::metadata_binding_typed(controls, catalog)
                .map_err(OriginalCatalogError::Connector)?,
        };
        let physical_table = format!(
            "{}${}",
            relation.table,
            metadata_table_alias_suffix(kind)
                .map_err(|error| contract_error(error.into_message()))?
        );
        Ok(OriginalCatalogLookup::Metadata(Box::new(
            OriginalCatalogMetadataLookup {
                need: need.clone(),
                key,
                quoted,
                planning_pin,
                namespace: relation.namespace.clone(),
                physical_table,
                resolution:
                    novarocks_connector_api::connector::ConnectorTableResolution::ConnectorReadAlias,
                metadata_kind: kind,
            },
        )))
    }

    /// Consume that exact observation on the CPU. The original projection and
    /// memoization authors install the binding once; Connector failures retain
    /// their real cause alongside the same memoized failure.
    pub fn finish_original_metadata_lookup(
        &self,
        lookup: Box<OriginalCatalogMetadataLookup>,
        observed: Result<
            novarocks_connector_api::connector::ConnectorTableMetadata,
            novarocks_connector_types::ConnectorError,
        >,
    ) -> Result<novarocks_sql::compiler::CatalogRelationFact, OriginalCatalogError> {
        let lookup = *lookup;
        let relation = lookup.need.relation();
        let materialization = match observed {
            Ok(metadata) => crate::query_catalog::connector_table_materialization_from_metadata(
                metadata,
                lookup.planning_pin,
            )
            .map_err(CatalogResolutionError::failed),
            Err(error)
                if error.kind() == novarocks_connector_types::ConnectorErrorKind::NotFound =>
            {
                let missing = CatalogResolutionError::missing(format!(
                    "unknown table: {}.{}",
                    relation.namespace, relation.table
                ));
                let cached = self
                    .bind_for_sql(lookup.key, |_| Err(missing))
                    .and_then(|_| unreachable!());
                return original_catalog_fact(&lookup.need, cached);
            }
            Err(error) => {
                let failure = CatalogResolutionError::from_connector(error);
                self.bind_for_sql(lookup.key, |_| Err(failure))
                    .map_err(original_metadata_resolution_error)?;
                unreachable!("failed original observation cannot publish a binding");
            }
        };
        let token = self
            .bind_for_sql(lookup.key, |binding| {
                let materialization = materialization?;
                PreparedQueryTableBinding {
                    materialization,
                    catalog: relation.catalog.clone(),
                    namespace: relation.namespace.clone(),
                    table: relation.table.clone(),
                    metadata_kind: Some(lookup.metadata_kind),
                }
                .create(binding)
            })
            .map_err(|error| OriginalCatalogError::Compile(error.into_compile()))?;
        if lookup.quoted.is_none() {
            self.original_catalog_admission(&relation.catalog)?;
        }
        let binding = self.bindings.binding(token).map_err(contract_error)?;
        if let Some(read) = &lookup.quoted {
            self.verify_quoted_metadata_binding(read, &binding)
                .map_err(original_metadata_resolution_error)?;
        }
        novarocks_sql::compiler::CatalogRelationFact::resolved(
            &lookup.need,
            binding.resolved.clone(),
        )
        .map_err(|error| contract_error(error.to_string()))
    }
}

fn original_metadata_resolution_error(error: CatalogResolutionError) -> OriginalCatalogError {
    if let Some((connector, _)) = error.original_connector() {
        return OriginalCatalogError::Connector(connector.clone());
    }
    OriginalCatalogError::Compile(error.into_compile())
}

fn original_catalog_fact(
    need: &novarocks_sql::compiler::CatalogRelationNeed,
    resolved: CatalogResolutionResult<ResolvedAnalyzerTable>,
) -> Result<novarocks_sql::compiler::CatalogRelationFact, OriginalCatalogError> {
    use novarocks_sql::compiler::CatalogRelationFact;
    match resolved {
        Ok(table) => CatalogRelationFact::resolved(need, table)
            .map_err(|error| contract_error(error.to_string())),
        Err(CatalogResolutionError::Missing { kind, reason }) => {
            CatalogRelationFact::missing_with_kind(need, kind, reason)
                .map_err(|error| contract_error(error.to_string()))
        }
        Err(error) => Err(original_metadata_resolution_error(error)),
    }
}

fn resolve_local_catalog_table_typed(
    local: &novarocks_sql::planning::catalog::PlannerMemoryCatalog,
    database: &str,
    table: &str,
) -> CatalogResolutionResult<ResolvedAnalyzerTable> {
    let database_exists = local
        .database_exists(database)
        .map_err(CatalogResolutionError::failed)?;
    if !database_exists {
        return Err(CatalogResolutionError::missing_with_kind(
            CatalogRelationMissingKind::Schema,
            format!("unknown database: {database}"),
        ));
    }
    let normalized_table = novarocks_catalog_types::naming::normalize_identifier(table)
        .map_err(CatalogResolutionError::failed)?;
    if !local
        .table_names_in_database(database)
        .into_iter()
        .any(|name| name == normalized_table)
    {
        return Err(CatalogResolutionError::missing(format!(
            "unknown table: {table}"
        )));
    }
    novarocks_sql::planning::catalog::resolve_local_catalog_table(local, database, table)
        .map_err(CatalogResolutionError::failed)
}

fn project_binding_for_sql(
    binding_id: SqlTableBindingId,
    binding: QueryTableBinding,
) -> Result<QueryTableBinding, String> {
    binding.validate_sql_scan_binding(binding_id)?;
    Ok(binding)
}

impl<M: Default + Send + Sync> PlannerTableProvider for CatalogServiceMaterializer<'_, M> {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.resolve_table_for_analysis_typed(catalog, database, table)
            .map_err(CatalogResolutionError::into_message)
    }

    fn iceberg_metadata_provider(&self) -> Option<&dyn IcebergMetadataTableProvider> {
        Some(self)
    }
}

impl<M: Default + Send + Sync> novarocks_sql::compiler::SqlCatalogSnapshot
    for CatalogServiceMaterializer<'_, M>
{
    fn planner_table_provider(&self) -> &dyn PlannerTableProvider {
        self
    }
}

impl<M: Default + Send + Sync> IcebergMetadataTableProvider for CatalogServiceMaterializer<'_, M> {
    fn get_iceberg_metadata_table(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        metadata_table_type: novarocks_sql::planning::catalog::MetadataTableKind,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.resolve_metadata_table_typed(catalog, database, table, metadata_table_type)
            .map_err(CatalogResolutionError::into_message)
    }
}

/// Build the application catalog facade over one statement's bindings,
/// optionally supplying generated relations that are scoped to that request.
/// These overlays are projected into SQL binding tokens before analysis and
/// never enter the shared local catalog. An external table can only be
/// materialized while its catalog is `Ready` in this process.
pub fn build_catalog_service_connector_with_bindings_and_query_local_overlays<
    'a,
    M: Default + Send + Sync,
>(
    current_catalog: Option<&'a str>,
    catalog_service: &'a QueryCatalogService,
    controls: &'a dyn ConnectorControlResolver,
    connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
    bindings: Arc<BindingScope<StatementCatalog, M>>,
    overlays: Vec<QueryLocalTableOverlay>,
    catalog_application: Option<&'a dyn crate::CatalogApplicationPort>,
) -> CatalogServiceMaterializer<'a, M> {
    let loader = iceberg_table_binding_loader(controls, connector_context);
    CatalogServiceMaterializer::new_with_query_local_overlays(
        current_catalog,
        catalog_service,
        bindings,
        loader,
        overlays,
    )
    .with_catalog_application(catalog_application)
}

/// Application adapter for the SQL catalog's connector-neutral materialization
/// seam. The resulting binding carries the exact planning pin acquired for
/// metadata; SQL itself never names the Iceberg connector.
pub fn iceberg_table_binding_loader<'a>(
    controls: &'a dyn ConnectorControlResolver,
    connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
) -> Box<dyn QueryTableBindingLoader + 'a> {
    Box::new(IcebergTableBindingLoader {
        controls,
        connector_context,
    })
}

struct IcebergTableBindingLoader<'a> {
    controls: &'a dyn ConnectorControlResolver,
    connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
}

impl QueryTableBindingLoader for IcebergTableBindingLoader<'_> {
    fn connector_read_context(
        &self,
    ) -> Option<(&dyn ConnectorControlResolver, &ConnectorRequestContext)> {
        Some((self.controls, &self.connector_context))
    }

    fn prepare_metadata_table_at_pin(
        &self,
        pin: ConnectorControlPlanningPin,
        namespace: &str,
        table: &str,
        kind: novarocks_sql::planning::catalog::MetadataTableKind,
    ) -> CatalogResolutionResult<PreparedQueryTableBinding> {
        let alias = format!("{table}${}", metadata_table_alias_suffix(kind)?);
        let catalog = pin.binding().descriptor().catalog_name.as_str().to_owned();
        let materialization = load_connector_table_materialization_at_pin(
            pin,
            self.connector_context.clone(),
            namespace,
            &alias,
            novarocks_connector_api::connector::ConnectorTableResolution::ConnectorReadAlias,
        )?;
        Ok(PreparedQueryTableBinding {
            materialization,
            catalog,
            namespace: namespace.to_owned(),
            table: table.to_owned(),
            metadata_kind: Some(kind),
        })
    }

    fn prepare_metadata_table_at_pin_async<'a>(
        &'a self,
        pin: ConnectorControlPlanningPin,
        namespace: &'a str,
        table: &'a str,
        kind: novarocks_sql::planning::catalog::MetadataTableKind,
    ) -> futures::future::BoxFuture<'a, CatalogResolutionResult<PreparedQueryTableBinding>> {
        Box::pin(async move {
            let alias = format!("{table}${}", metadata_table_alias_suffix(kind)?);
            let catalog = pin.binding().descriptor().catalog_name.as_str().to_owned();
            let materialization = load_connector_table_materialization_at_pin_async(
                pin,
                self.connector_context.clone(),
                namespace,
                &alias,
                novarocks_connector_api::connector::ConnectorTableResolution::ConnectorReadAlias,
            )
            .await?;
            Ok(PreparedQueryTableBinding {
                materialization,
                catalog,
                namespace: namespace.to_owned(),
                table: table.to_owned(),
                metadata_kind: Some(kind),
            })
        })
    }

    fn load_strict_base_table(
        &self,
        catalog: &str,
        namespace: &str,
        table: &str,
        binding_id: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        let materialization =
            crate::query_catalog::load_connector_table_materialization_with_resolution_typed(
                self.controls,
                self.connector_context.clone(),
                catalog,
                namespace,
                table,
                novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
            )?;
        connector_query_binding_from_materialization(
            materialization,
            catalog,
            namespace,
            table,
            binding_id,
        )
        .map_err(CatalogResolutionError::failed)
    }

    fn load_metadata_table(
        &self,
        catalog: &str,
        namespace: &str,
        table: &str,
        metadata_table_type: novarocks_sql::planning::catalog::MetadataTableKind,
        binding_id: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        let alias = format!(
            "{table}${}",
            metadata_table_alias_suffix(metadata_table_type)?
        );
        let materialization = load_connector_table_alias_materialization_with_lease_typed(
            self.controls,
            self.connector_context.clone(),
            catalog,
            namespace,
            &alias,
        )?;
        metadata_query_binding_from_materialization(
            materialization,
            catalog,
            namespace,
            table,
            metadata_table_type,
            binding_id,
        )
    }

    fn prepare_metadata_table<'a>(
        &'a self,
        catalog: &'a str,
        namespace: &'a str,
        table: &'a str,
        kind: novarocks_sql::planning::catalog::MetadataTableKind,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = CatalogResolutionResult<PreparedQueryTableBinding>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let alias = format!("{table}${}", metadata_table_alias_suffix(kind)?);
            let materialization = crate::query_catalog::load_connector_table_materialization_with_resolution_async(
                self.controls, self.connector_context.clone(), catalog, namespace, &alias,
                novarocks_connector_api::connector::ConnectorTableResolution::ConnectorReadAlias,
            ).await?;
            Ok(PreparedQueryTableBinding {
                materialization,
                catalog: catalog.to_string(),
                namespace: namespace.to_string(),
                table: table.to_string(),
                metadata_kind: Some(kind),
            })
        })
    }
}

fn metadata_query_binding_from_materialization(
    materialization: ConnectorQueryTableMaterialization,
    catalog: &str,
    namespace: &str,
    table: &str,
    metadata_table_type: novarocks_sql::planning::catalog::MetadataTableKind,
    binding_id: SqlTableBindingId,
) -> CatalogResolutionResult<QueryTableBinding> {
    // Files, Entries and Manifests carry the Connector's declaration in
    // the exact observation. The remaining static relations use SQL's declaration.
    let columns = frozen_metadata_columns(metadata_table_type)?.unwrap_or(materialization.columns);
    let mut resolved = novarocks_sql::planning::catalog::resolved_metadata_table(
        catalog,
        namespace,
        table,
        metadata_table_type,
        columns,
        materialization.row_lineage_metadata_columns,
        binding_id,
    );
    if let Some(view) = materialization.source_metadata.derived_view() {
        resolved =
            super::query_catalog::relation::project_derived_view(resolved, binding_id, view)?;
    }
    Ok(QueryTableBinding {
        resolved,
        statistics_pin: materialization.statistics_pin.clone(),
        admission: QueryTableBindingAdmission::Exact(materialization.planning_pin.clone()),
        source_metadata: None,
        scan_materialization: Some(QueryScanMaterialization {
            table: materialization.read_table,
            selector: materialization.read_selector,
            mv_partition_selection: None,
            planning_pin: materialization.planning_pin,
        }),
        mv_target_read: None,
        write_target_admission: None,
        frozen_cohort_read: None,
        frozen_snapshot_materializations: BTreeMap::new(),
        prepared_source_reads: BTreeMap::new(),
    })
}

/// The remaining metadata relations with SQL-owned static declarations.
/// `None` selects the declaration from the exact Connector observation.
fn frozen_metadata_columns(
    kind: novarocks_sql::planning::catalog::MetadataTableKind,
) -> CatalogResolutionResult<Option<Vec<novarocks_catalog_types::schema::ColumnDef>>> {
    use novarocks_sql::planning::catalog::MetadataTableKind;

    Ok(match kind {
        MetadataTableKind::Partitions => {
            return Err(CatalogResolutionError::failed(
                "invariant: $partitions is a SQL view over $files",
            ));
        }
        MetadataTableKind::Files
        | MetadataTableKind::Entries
        | MetadataTableKind::Manifests
        | MetadataTableKind::AllEntries
        | MetadataTableKind::AllManifests
        | MetadataTableKind::MetadataLogEntries
        | MetadataTableKind::Properties => None,
        MetadataTableKind::Snapshots | MetadataTableKind::History | MetadataTableKind::Refs => {
            Some(
                novarocks_sql::planning::catalog::metadata_table_schema(kind)
                    .into_iter()
                    .map(|column| novarocks_catalog_types::schema::ColumnDef {
                        name: column.name,
                        data_type: column.data_type,
                        nullable: column.nullable,
                        write_default: None,
                        logical_type: column.logical_type,
                    })
                    .collect(),
            )
        }
    })
}

/// Connector read-alias suffix for one metadata relation.
///
/// The suffix is the only thing that tells the connector which system relation
/// to materialize, so it must stay exactly the connector's own vocabulary. The
/// match is exhaustive on purpose: a new relation must fail to compile here
/// rather than resolve to some other relation's schema.
pub fn metadata_table_alias_suffix(
    kind: novarocks_sql::planning::catalog::MetadataTableKind,
) -> CatalogResolutionResult<&'static str> {
    use novarocks_sql::planning::catalog::MetadataTableKind;

    Ok(match kind {
        MetadataTableKind::Snapshots => "SNAPSHOTS",
        MetadataTableKind::History => "HISTORY",
        MetadataTableKind::Refs => "REFS",
        MetadataTableKind::Files => "FILES",
        MetadataTableKind::Manifests => "MANIFESTS",
        MetadataTableKind::AllEntries => "ALL_ENTRIES",
        MetadataTableKind::AllManifests => "ALL_MANIFESTS",
        MetadataTableKind::Properties => "PROPERTIES",
        MetadataTableKind::MetadataLogEntries => "METADATA_LOG_ENTRIES",
        MetadataTableKind::Partitions => {
            return Err(CatalogResolutionError::failed(
                "invariant: $partitions is a SQL view over $files",
            ));
        }
        // Was `LOGICAL_ICEBERG_METADATA`. The alias is retired; `$entries` is
        // the only spelling, and it maps to the wire's ENTRIES worker type.
        MetadataTableKind::Entries => "ENTRIES",
    })
}

#[cfg(test)]
type QueryTableBindingStore = BindingScope<StatementCatalog, ()>;
#[cfg(test)]
mod async_observation_tests;
#[cfg(test)]
mod tests;
