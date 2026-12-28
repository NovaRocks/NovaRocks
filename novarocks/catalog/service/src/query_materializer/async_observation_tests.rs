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
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

struct MissingLoader {
    gate: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    calls: Arc<AtomicUsize>,
}
impl QueryTableBindingLoader for MissingLoader {
    fn load_strict_base_table(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        panic!("async resolution must not call the joining loader")
    }
    fn load_metadata_table(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: novarocks_sql::planning::catalog::MetadataTableKind,
        _: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        panic!("async resolution must not call the joining loader")
    }
    fn prepare_relation_async<'a>(
        &'a self,
        _: &'a novarocks_sql::compiler::CatalogRelationNeed,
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
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let gate = self.gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.await.expect("original observation released");
            }
            Err(CatalogResolutionError::missing("unknown table: db.orders"))
        })
    }
}

#[tokio::test]
async fn async_materialization_waits_without_a_binding_lock_and_memoizes_original_absence() {
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let (release, gate) = tokio::sync::oneshot::channel();
    let materializer = CatalogServiceMaterializer::new(
        Some("ice"),
        &service,
        Arc::clone(&bindings),
        Box::new(MissingLoader {
            gate: Mutex::new(Some(gate)),
            calls: Arc::clone(&calls),
        }),
    );
    let key = QueryTableBindingKey::strict_base("ice", "db", "orders");
    let query = novarocks_sql_parser::parser::parse_query("SELECT * FROM ice.db.orders").unwrap();
    let preparation = novarocks_sql::compiler::SqlCapturedCatalogPreparation::try_new(
        query.clone(),
        Some("ice"),
        "db",
        novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let need = &preparation.needs()[0];
    let mut waiting = Box::pin(materializer.resolve_relation_fact_async(need));
    assert!(futures::poll!(&mut waiting).is_pending());
    // This real original-store observation would deadlock if its metadata
    // mutex were retained by the suspended connector operation.
    assert!(bindings.resolved_lookup(&key).is_none());
    release.send(()).unwrap();
    let fact = waiting.await.unwrap();
    let novarocks_sql::compiler::CatalogRelationOutcome::Missing { reason, .. } = fact.outcome()
    else {
        panic!("original absence")
    };
    let repeated = materializer
        .resolve_relation_fact_async(need)
        .await
        .unwrap();
    assert!(
        matches!(repeated.outcome(), novarocks_sql::compiler::CatalogRelationOutcome::Missing { reason: next, .. } if reason == next)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(bindings.resolved_lookup(&key).is_none());
    let request =
        novarocks_query::preparation::bindings::QueryRelationRequestKey::from_need(need).unwrap();
    use novarocks_query::preparation::bindings::CatalogBindings;
    assert!(matches!(
        bindings.catalog.lookup(&request),
        Some(Err(CatalogResolutionError::Missing { .. }))
    ));
}
