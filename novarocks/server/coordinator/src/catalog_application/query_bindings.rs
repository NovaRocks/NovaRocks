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

//! Catalog state for one statement, including observations of absent names.
use super::query_catalog::relation::StatementRelationObservations;
use crate::mv::bindings::MvBindings;
use novarocks_catalog::CatalogRuntimeObservation;
use novarocks_connector_api::connector::ConnectorControlPlanningPin;
use novarocks_connector_types::CatalogName;
use novarocks_query::preparation::bindings::{
    BindingScope, CatalogBindings, CatalogResolutionError, CatalogResolutionResult,
    CatalogSelection, ExternalViews,
};
use novarocks_query::preparation::bindings::{
    QueryRelationRequestKey, QueryTableBindingAdmission, QueryTableBindingKey,
};
use novarocks_sql::binding::SqlTableBindingId;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub type QueryTableBindingStore = BindingScope<StatementCatalog, MvBindings>;
pub(crate) type FrozenStatementViews = novarocks_query::preparation::bindings::FrozenStatementViews<
    <StatementRelationObservations as ExternalViews>::Snapshot,
    <MvBindings as novarocks_query::preparation::bindings::StorageViews>::Snapshot,
>;

#[derive(Clone)]
pub enum MemoizedQueryRelation {
    Table {
        binding: SqlTableBindingId,
        selection: Option<novarocks_sql::planning::catalog::SqlTimeTravelSnapshotBindingFacts>,
    },
    View(crate::catalog_application::query_catalog::relation::ConnectorQueryViewMaterialization),
    SelectionRefused(Arc<novarocks_sql::compiler::CatalogRelationFact>),
}

#[derive(Default)]
pub struct StatementCatalog {
    qualifications: Mutex<super::quoted_metadata_qualification::CatalogQualificationBook>,
    pub(crate) relations: Mutex<
        HashMap<QueryRelationRequestKey, Result<MemoizedQueryRelation, CatalogResolutionError>>,
    >,
}
impl CatalogBindings for StatementCatalog {
    type Generation = CatalogRuntimeObservation;
    type Observations = StatementRelationObservations;
    type Relation = MemoizedQueryRelation;
    fn name(observation: &Self::Generation) -> &CatalogName {
        &observation.catalog_name
    }
    fn lookup(
        &self,
        key: &QueryRelationRequestKey,
    ) -> Option<CatalogResolutionResult<Self::Relation>> {
        self.relations
            .lock()
            .expect("statement relation memo lock")
            .get(key)
            .cloned()
    }
    fn remember(
        &self,
        key: QueryRelationRequestKey,
        relation: CatalogResolutionResult<Self::Relation>,
    ) -> CatalogResolutionResult<()> {
        let mut entries = self.relations.lock().expect("statement relation memo lock");
        if entries.contains_key(&key) {
            return Err(CatalogResolutionError::failed(
                "serialized relation source attempted another observation of a completed request",
            ));
        }
        entries.insert(key, relation);
        Ok(())
    }
}
impl StatementCatalog {
    #[cfg(test)]
    pub(crate) fn has_catalog_qualification(
        &self,
        name: &novarocks_connector_types::CatalogName,
    ) -> bool {
        self.qualifications.lock().unwrap().contains(name)
    }

    pub(super) fn qualified_catalog_read(
        &self,
        binding: &novarocks_connector_types::LocalConnectorBindingKey,
    ) -> CatalogResolutionResult<super::quoted_metadata_qualification::QualifiedCatalogRead> {
        self.qualifications
            .lock()
            .map_err(|_| {
                CatalogResolutionError::failed("catalog qualification observation lock is poisoned")
            })?
            .selected_read(binding)
            .cloned()
            .map_err(super::query_catalog::catalog_application_resolution_error)
    }
}
impl CatalogSelection for StatementCatalog {
    type Source<'a> = dyn novarocks_catalog::CatalogApplicationPort + 'a;
    /// Observe only the SQL prepass's demand list, once per catalog in this
    /// binding scope. The compiler receives connector and binding identities,
    /// while the original runtime observation remains application-owned.
    fn qualify<'a>(
        &self,
        allow_observation: impl Fn() -> Result<(), String>,
        candidates: &[novarocks_connector_types::CatalogName],
        catalogs: Option<&'a Self::Source<'a>>,
    ) -> Result<
        novarocks_sql::compiler::CatalogQualifications,
        novarocks_sql::compiler::SqlCompileError,
    > {
        use super::quoted_metadata_qualification::CatalogQualificationObservation;
        use novarocks_sql::compiler::{
            CatalogQualification, CatalogQualifications, SqlCompileError,
        };

        let mut result = CatalogQualifications::default();
        if candidates.is_empty() {
            return Ok(result);
        }
        let mut original = self.qualifications.lock().map_err(|_| {
            SqlCompileError::Compilation(
                "catalog qualification observation lock is poisoned".into(),
            )
        })?;
        for instance in candidates {
            if !original.contains(instance) {
                allow_observation().map_err(SqlCompileError::Compilation)?;
            }
            let observation = original
                .observe(instance, catalogs)
                .map_err(super::query_catalog::catalog_application_resolution_error)
                .map_err(CatalogResolutionError::into_compile)?;
            let qualification = match observation {
                CatalogQualificationObservation::Absent => CatalogQualification::Absent,
                CatalogQualificationObservation::Unavailable => CatalogQualification::Unavailable,
                CatalogQualificationObservation::Ready(read) => read.sql_qualification(),
            };
            result.record(instance.clone(), qualification)?;
        }
        Ok(result)
    }

    fn acquire<'a>(
        &self,
        bind: impl FnOnce(&Self::Generation) -> Result<(), &'static str>,
        binding: &novarocks_connector_types::LocalConnectorBindingKey,
        catalogs: &'a Self::Source<'a>,
        controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    ) -> CatalogResolutionResult<ConnectorControlPlanningPin> {
        use super::quoted_metadata_qualification::CatalogReadFenceError;
        self.qualified_catalog_read(binding)?
            .acquire_for_read(bind, catalogs, controls)
            .map_err(|error| match error {
                CatalogReadFenceError::Catalog(error) => {
                    super::query_catalog::catalog_application_resolution_error(error)
                }
                CatalogReadFenceError::Connector(error) => {
                    CatalogResolutionError::from_connector(error)
                }
            })
    }

    fn verify<'a>(
        &self,
        binding: &novarocks_connector_types::LocalConnectorBindingKey,
        catalogs: &'a Self::Source<'a>,
        pin: &ConnectorControlPlanningPin,
    ) -> CatalogResolutionResult<()> {
        let selection = self.qualified_catalog_read(binding)?;
        selection
            .verify_pin(pin)
            .and_then(|()| selection.verify_current(catalogs))
            .map_err(super::query_catalog::catalog_application_resolution_error)
    }
}
/// Install the original target observation before completing ordinary Current reads.
pub(crate) fn register_row_mutation_current(
    bindings: &QueryTableBindingStore,
    original: &novarocks_connector_api::connector::ConnectorTableMetadata,
    planning_pin: &ConnectorControlPlanningPin,
    preparation: &novarocks_connector_api::connector::ConnectorRowMutationPreparation,
) -> Result<(), String> {
    let source = preparation
        .current_source(original)
        .map_err(|error| error.to_string())?;
    let control = planning_pin.binding();
    if control.descriptor().catalog_name != preparation.owner().catalog_name
        || control.incarnation() != preparation.owner().incarnation
    {
        return Err("row mutation Current read has another planning generation".into());
    }
    let identity = source.identity();
    let catalog = identity.catalog_name.as_str();
    let namespace = identity.namespace.as_ref();
    let table = identity.table.as_ref();
    let key = QueryTableBindingKey::strict_base(catalog, namespace, table);
    bindings.resolve_or_insert_with_id(key, |id| {
        let mut materialization =
            super::query_catalog::connector_table_materialization_from_metadata(
                original.clone(),
                planning_pin.clone(),
            )?;
        materialization.statistics_pin = control
            .statistics()
            .map(|statistics| {
                statistics
                    .row_mutation_statistics_version(&source)
                    .map(|data_version| {
                        novarocks_query::preparation::bindings::ResolvedTableStatisticsPin {
                            table: preparation.match_source().clone(),
                            data_version,
                        }
                    })
            })
            .transpose()
            .map_err(|error| error.to_string())?;
        let mut binding = super::query_materializer::connector_query_binding_from_materialization(
            materialization,
            catalog,
            namespace,
            table,
            id,
        )?;
        binding.admission =
            QueryTableBindingAdmission::RowMutationCurrent(planning_pin.clone(), source.clone());
        Ok(binding)
    })?;
    Ok(())
}
