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

//! Redirect only the catalog. The original schema and complete SQL table
//! name (including any suffix) are identical at every step.
use super::*;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_types::{CatalogName, ConnectorName, ConnectorTableIdentity};
use novarocks_sql::analyze_error::AnalyzeError;
use novarocks_sql::compiler::{CatalogQualification, CheckSubject, SqlCompileError};

#[derive(Clone)]
pub(crate) struct Destination {
    pub binding: LocalConnectorBindingKey,
    pub connector: ConnectorName,
}

#[derive(Default)]
pub(crate) struct Routes(
    tokio::sync::Mutex<HashMap<(TableIdentity, CheckSubject), Option<Destination>>>,
);

pub(crate) fn missing(kind: CatalogRelationMissingKind) -> SqlCompileError {
    AnalyzeError::table_redirection(match kind {
        CatalogRelationMissingKind::Catalog => "Target catalog does not exist for redirected table",
        CatalogRelationMissingKind::Schema => "Target schema does not exist for redirected table",
        CatalogRelationMissingKind::Table => "Target table does not exist for redirected table",
    })
    .into()
}

struct Path {
    current: CatalogName,
    previous: Vec<CatalogName>,
}

impl Path {
    fn advance(&mut self, target: &str) -> Result<(), SqlCompileError> {
        let next =
            CatalogName::parse(target).map_err(|_| missing(CatalogRelationMissingKind::Catalog))?;
        if self.current == next || self.previous.contains(&next) {
            return Err(AnalyzeError::table_redirection("Table redirection loop detected").into());
        }
        // Trino 484 MetadataManager includes the terminal lookup in its ten iterations.
        if self.previous.len() == 9 {
            return Err(
                AnalyzeError::table_redirection("Table redirected too many times (10)").into(),
            );
        }
        self.previous
            .push(std::mem::replace(&mut self.current, next));
        Ok(())
    }
}

pub(crate) async fn resolve<M: Default + Send + Sync>(
    bindings: &BindingScope<StatementCatalog, M>,
    catalogs: &dyn crate::CatalogApplicationPort,
    controls: &dyn ConnectorControlResolver,
    context: &ConnectorRequestContext,
    subject: &CheckSubject,
    source: &TableIdentity,
) -> Result<Option<Destination>, SqlCompileError> {
    use novarocks_catalog_types::naming::{DEFAULT_CATALOG, SYSTEM_CATALOG};
    use novarocks_query::preparation::{
        bindings::for_subject, request::context_for_planning_pin_typed,
    };
    if matches!(source.catalog.as_str(), DEFAULT_CATALOG | SYSTEM_CATALOG) {
        return Ok(None);
    }
    let key = (source.clone(), subject.clone());
    let mut routes = bindings.catalog.routes.0.lock().await;
    if let Some(cached) = routes.get(&key) {
        return Ok(cached.clone());
    }
    let Ok(current) = CatalogName::parse(&source.catalog) else {
        return Ok(None);
    };
    let mut path = Path {
        current,
        previous: Vec::new(),
    };
    let destination = loop {
        let current = &path.current;
        let qualifications = bindings
            .observe_catalog_qualifications(std::slice::from_ref(current), Some(catalogs))?;
        let (binding, connector) = match qualifications.observation(current) {
            Some(CatalogQualification::Ready { binding, connector }) => (binding, connector),
            Some(CatalogQualification::Absent | CatalogQualification::Unavailable)
                if path.previous.is_empty() =>
            {
                return Ok(None);
            }
            Some(CatalogQualification::Absent) => {
                return Err(missing(CatalogRelationMissingKind::Catalog));
            }
            Some(CatalogQualification::Unavailable) => {
                return Err(
                    CatalogResolutionError::failed("redirected catalog is unavailable")
                        .into_compile(),
                );
            }
            None => {
                return Err(SqlCompileError::Compilation(
                    "catalog qualification is absent from its response".into(),
                ));
            }
        };
        let read = bindings
            .catalog
            .qualified_catalog_read(binding)
            .map_err(CatalogResolutionError::into_compile)?;
        let destination = Destination {
            binding: binding.clone(),
            connector: connector.clone(),
        };
        if !read.can_redirect {
            break (!path.previous.is_empty()).then_some(destination);
        }
        bindings
            .require_catalog_observation_allowed()
            .map_err(SqlCompileError::Compilation)?;
        let pin = read
            .acquire_for_read(|runtime| bindings.bind_catalog(runtime), catalogs, controls)
            .map_err(metadata_pin_error)
            .map_err(CatalogResolutionError::into_compile)?;
        let ctx = context_for_planning_pin_typed(&pin, for_subject(context, subject))
            .map_err(CatalogResolutionError::from_connector)
            .map_err(CatalogResolutionError::into_compile)?;
        let session = ctx
            .metadata_session(binding, pin.control_runtime_id())
            .map_err(CatalogResolutionError::from_connector)
            .map_err(CatalogResolutionError::into_compile)?;
        let identity = ConnectorTableIdentity {
            catalog_name: current.clone(),
            namespace: source.namespace.as_str().into(),
            table: source.table.as_str().into(),
        };
        let next = pin
            .binding()
            .metadata()
            .redirect_table(&identity, &ctx, session.as_ref())
            .await
            .map_err(CatalogResolutionError::from_connector)
            .map_err(CatalogResolutionError::into_compile)?;
        read.verify_current(catalogs)
            .map_err(catalog_application_resolution_error)
            .map_err(CatalogResolutionError::into_compile)?;
        let Some(next) = next else {
            break Some(destination);
        };
        path.advance(&next)?;
    };
    routes.insert(key, destination.clone());
    Ok(destination)
}

#[cfg(test)]
mod tests;
