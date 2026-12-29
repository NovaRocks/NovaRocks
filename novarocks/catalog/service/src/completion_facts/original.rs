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

use super::*;
use crate::query_catalog::{CatalogServiceSource, catalog_service_snapshot};
use novarocks_connector_types::CatalogName;
use novarocks_query::{
    cpu::DispatchExecutor,
    read_catalog::{LogicalCatalog, OriginalCatalog, ReadCatalog, ReadScope},
    sql::session::registry::SessionPropertyInputs,
    system_tables::CoordinatorRuntimeMetadata,
    view::LocalViewSnapshot,
};
use novarocks_sql::{compiler::CatalogQualifications, planning::catalog::PlannerMemoryCatalog};
use std::sync::RwLock;
impl<V: CatalogViews> CatalogServiceSource for CompletionFactOwners<V> {
    fn catalog_service(&self) -> &Arc<QueryCatalogService> {
        &self.catalog_service
    }
}

impl<V: CatalogViews> ReadCatalog for CompletionFactOwners<V> {
    fn open(
        &self,
        requests: novarocks_query::read_catalog::ReadRequests,
    ) -> Result<Arc<dyn OriginalCatalog>, String> {
        let owners = Self {
            catalog_requests: requests,
            ..self.clone()
        };
        Ok(Arc::new(BoundCatalog::<V> {
            owners,
            bindings: Arc::new(QueryTableBindingStore::<V>::try_new()?),
        }))
    }
    fn with_runtime_metadata(
        &self,
        metadata: Option<Arc<CoordinatorRuntimeMetadata>>,
    ) -> Arc<dyn ReadCatalog> {
        Arc::new(self.clone().with_runtime_metadata(metadata))
    }
    fn blocking_io(&self) -> &ConnectorBlockingIoSupervisor {
        self.blocking_io()
    }
    fn dispatch_executor(&self) -> &DispatchExecutor {
        self.dispatch_executor()
    }
    fn local(&self) -> &Arc<RwLock<PlannerMemoryCatalog>> {
        self.catalog_service.local()
    }
}

impl<V: CatalogViews> CompletionFactOwners<V> {
    /// Attach a read source to the statement that already admitted a write target.
    pub fn open_for_write(
        &self,
        requests: novarocks_query::read_catalog::ReadRequests,
        bindings: &novarocks_query::preparation::bindings::BindingScope<
            crate::query_bindings::StatementCatalog,
            (),
        >,
    ) -> Arc<dyn OriginalCatalog> {
        Arc::new(BoundCatalog::<V> {
            owners: Self {
                catalog_requests: requests,
                ..self.clone()
            },
            bindings: Arc::new(bindings.with_storage(Default::default())),
        })
    }
}

struct BoundCatalog<V: CatalogViews> {
    owners: CompletionFactOwners<V>,
    bindings: Arc<QueryTableBindingStore<V>>,
}
impl<V: CatalogViews> BoundCatalog<V> {
    fn snapshot(&self) -> CompletionFactOwners<V> {
        self.owners
            .with_catalog_snapshot(catalog_service_snapshot(&self.owners))
    }
}
#[async_trait]
impl<V: CatalogViews> OriginalCatalog for BoundCatalog<V> {
    fn qualify(
        &self,
        candidates: &[CatalogName],
    ) -> Result<CatalogQualifications, SqlCompileError> {
        self.bindings
            .observe_catalog_qualifications(candidates, self.owners.catalog_application.as_deref())
    }
    fn install_qualification_source(&self, cpu: &CoordinatorPlanningCpuSource) {
        if let Some(application) = self.owners.catalog_application.clone() {
            let bindings = self.bindings.clone();
            cpu.install_catalog_qualification_source(move |candidates| {
                bindings.observe_catalog_qualifications(candidates, Some(application.as_ref()))
            })
        }
    }
    fn capture_local_views(&self, views: LocalViewSnapshot) -> Result<(), SqlCompileError> {
        self.bindings.capture_local_views(|| Ok(views)).map(drop)
    }
    async fn seal_catalog_observations(&self) {
        self.bindings.seal_catalog_observations().await;
    }
    fn install(
        &self,
        scope: ReadScope,
        custody: &CoordinatorCompletionCustody,
        session: ConnectorSession,
        inputs: Arc<SessionPropertyInputs>,
    ) -> Result<(), String> {
        install_coordinator_fact_source(
            custody,
            self.snapshot(),
            scope.into_original(self.bindings.clone()),
            session,
            inputs,
        )
    }
    fn logical(&self, scope: ReadScope) -> Arc<dyn LogicalCatalog> {
        Arc::new(CoordinatorCatalogFacts::new(
            self.snapshot(),
            scope.into_original(self.bindings.clone()),
        ))
    }
}
