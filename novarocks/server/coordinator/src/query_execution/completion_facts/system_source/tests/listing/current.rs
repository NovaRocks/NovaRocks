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

//! The statement Source borrows the original Current capture and its actual
//! metadata CPU exit. Generation selection is explicit test input; no second
//! Root, metadata runtime, result window or connector creator is installed.
use super::*;
use crate::mv::domain::staged_create::admitted_current_tests::CurrentCaptureFixture;

// Borrow the same stable I/O receiver and the statement's metadata CPU
// port used by inventory. The original operation owns the capture to exit.
async fn borrow_current(
    source: &CoordinatorSystemTableFacts,
    table: ConnectorTableIdentity,
) -> Result<bool, SystemTableError> {
    use novarocks_connector_api::connector::{
        ConnectorTableObjectCaptureRequest, ConnectorTableResolution,
    };
    use novarocks_connector_types::ConnectorTableObjectSelector;
    let pin = source.pin(table.catalog_name.as_str())?;
    let port = source.metadata_cpu(table.catalog_name.as_str(), &pin)?;
    let request = ConnectorTableObjectCaptureRequest {
        table,
        resolution: ConnectorTableResolution::StrictBaseTable,
        selector: ConnectorTableObjectSelector::Current,
        context: source.scope.access.connector_context().clone(),
    };
    source.install(Box::pin(async move {
        let capture = crate::mv::domain::staged_create::new_current_metadata_capture();
        let result = capture.capture_with_port(pin.pin(), port, request).await;
        Response::Exists(result.map(|_| true).map_err(Into::into))
    }))?;
    let Response::Exists(result) = source.receive().await else {
        panic!("original Current response");
    };
    result
}

async fn fixture(connector: &CurrentCaptureFixture, class: ResultWindowClass) -> Fixture {
    Fixture::new_with_pin(
        connector.pin(),
        class,
        Arc::new(novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap()),
        Duration::from_secs(5),
    )
    .await
}
#[tokio::test]
async fn cancelled_current_borrow_keeps_capture_and_original_connector_cause() {
    for class in [ResultWindowClass::Client, ResultWindowClass::Local] {
        let connector = CurrentCaptureFixture::with_current_target();
        let original = ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "original Current capture refusal",
        );
        let release = connector.hold_capture(original.clone());
        let fixture = fixture(&connector, class).await;
        let source = fixture.source();
        let mut borrowed = Box::pin(borrow_current(&source, connector.table()));
        assert!(futures::poll!(borrowed.as_mut()).is_pending());
        assert_eq!(connector.events(), ["async-capture"]);
        drop(borrowed);
        fixture
            .root
            .statement
            .cancel(CancellationReason::ExplicitKill {
                requester_session: 31,
            });
        for _ in 0..2 {
            let mut close = Box::pin(source.close());
            assert!(futures::poll!(close.as_mut()).is_pending());
            drop(close);
        }
        assert!(source.io.lock().unwrap().future.is_some());
        assert!(!source.io.lock().unwrap().joined);
        assert!(source.local_health_failure().is_none());
        release.send(()).unwrap();
        let Response::Exists(Err(SystemTableError::Connector(error))) = source.receive().await
        else {
            panic!("original Current error response");
        };
        assert_eq!(error, original);
        assert_eq!(connector.events(), ["async-capture"]);
        drop(source);
        fixture.finish().await;
    }
}
#[tokio::test]
async fn current_result_waits_for_actual_cpu_tail_before_source_close_and_window_retirement() {
    for class in [ResultWindowClass::Client, ResultWindowClass::Local] {
        let connector = CurrentCaptureFixture::with_current_target();
        let (tail, entered) = connector.hold_cpu_tail();
        let fixture = fixture(&connector, class).await;
        let source = fixture.source();
        let mut borrowed = Box::pin(borrow_current(&source, connector.table()));
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = &mut borrowed => panic!("Current handed off before actual CPU tail: {}", result.is_ok()),
                result = entered => result.unwrap(),
            }
        }).await.unwrap();
        assert_eq!(tail.calls(), 1);
        assert_eq!(tail.source_drops(), 0);
        drop(borrowed);
        fixture
            .root
            .statement
            .cancel(CancellationReason::ExplicitKill {
                requester_session: 37,
            });
        for _ in 0..2 {
            let mut close = Box::pin(source.close());
            assert!(futures::poll!(close.as_mut()).is_pending());
            drop(close);
        }
        assert_eq!(tail.source_drops(), 0);
        assert!(!source.io.lock().unwrap().pins.is_empty());
        assert!(!source.io.lock().unwrap().joined);
        assert!(source.local_health_failure().is_none());
        assert_eq!(
            fixture
                .control
                .results
                .snapshot()
                .held_positions
                .iter()
                .sum::<usize>(),
            1
        );
        tail.release();
        tokio::time::timeout(Duration::from_secs(5), source.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tail.calls(), 1);
        assert_eq!(tail.source_drops(), 1);
        assert!(source.io.lock().unwrap().pins.is_empty());
        assert!(source.io.lock().unwrap().joined);
        assert!(source.local_health_failure().is_none());
        drop(source);
        fixture.finish().await;
    }
}

use crate::query::mv_read_action::tests::source_projection_tests::SourceFixture;
use novarocks_connector_api::connector::ConnectorMvSourceWindow;
use novarocks_mv::freshness::MvIneligibleReason;

async fn inventory_fixture(connector: &Arc<SourceFixture>) -> Fixture {
    let host = connector.control_host();
    let pin = crate::connector::metadata_binding_typed(host.as_ref(), "ice").unwrap();
    let mut fixture = Fixture::new_with_pin(
        pin,
        ResultWindowClass::Client,
        Arc::new(novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap()),
        Duration::from_secs(5),
    )
    .await;
    let original = fixture.source.take().unwrap();
    let (constants, functions) =
        novarocks_query::preparation::required_constant_eval::test_constant_functions(&[
            &crate::fixtures::functions::Value,
        ]);
    let mut owners = original
        .owners
        .clone()
        .with_mv_view_functions(functions, crate::application::test_constant_policy());
    owners.required_constants = Arc::new(constants);
    owners.connector_control = host;
    owners.mv_storage_observation = connector.clone();
    fixture.source =
        Some(CoordinatorSystemTableFacts::new(owners, original.scope.clone()).unwrap());
    original.close().await.unwrap();
    fixture
}

// Supply the configured catalog name without needing a second catalog registry.
// All subsequent work, including the public name lookup, runs on the original cursor.
async fn inventory_row(
    source: &Arc<CoordinatorSystemTableFacts>,
    name: &str,
    freshness: bool,
    states: bool,
) -> Result<MaterializedViewFacts, SystemTableError> {
    let mut keys = SystemTableKeyConstraint::default();
    for (column, key) in [(0, "ice"), (1, "sales"), (2, name)] {
        keys.set_values(
            column,
            SystemTableKeyValues::Values([key.to_owned()].into_iter().collect()),
        );
    }
    let window = source.scope.access.capacity().try_window_alias().unwrap();
    let catalogs = MetadataNames::copy(&window, source.scope.access.connector_context(), || {
        std::iter::once("ice")
    })?;
    let inventory = LakeMvInventory {
        source: Arc::downgrade(source),
        keys,
        catalogs,
        catalog_index: 0,
        scopes: None,
        kind: InventoryKind::Public {
            freshness,
            definition: false,
            states,
        },
    };
    source.io.lock().unwrap().inventory = Some(Box::new(inventory));
    let mut rows = InventoryBorrow {
        source: source.clone(),
    };
    Ok(MaterializedViewInventory::next(&mut rows)
        .await?
        .expect("visible MV row"))
}

#[tokio::test]
async fn inventory_uses_its_fixed_publication_even_after_the_same_view_advances() {
    use crate::mv::domain::view_read::MvInventoryRead;
    use novarocks_mv::persistence::identity::DocumentRevision;
    let mut connector = SourceFixture::for_read(true);
    let fixture_source = Arc::get_mut(&mut connector).unwrap();
    let read = fixture_source.read.as_mut().unwrap();
    read.window = ConnectorMvSourceWindow::Advanced;
    read.grace = true;
    let fixture = inventory_fixture(&connector).await;
    let source = fixture.source();
    let name = connector.view_name();
    let identity = novarocks_catalog_types::naming::TableIdentity::new("ice", "sales", name);
    let mut advanced = connector.current.clone();
    advanced.scan_snapshot = Some(12);
    advanced.publication_snapshot = Some(12);
    advanced.publication_revision = Some(DocumentRevision::from_canonical_bytes(b"publication-12"));
    source
        .scope
        .access
        .bindings()
        .mv
        .mv_inventory_reads
        .lock()
        .await
        .insert(
            identity.clone(),
            MvInventoryRead::new(&advanced, MvReadFreshness::Exact),
        );
    for _ in 0..2 {
        let row = inventory_row(&source, name, true, false).await.unwrap();
        assert_eq!(row.qualified_freshness, Some("STALE"));
    }
    {
        let cache = source
            .scope
            .access
            .bindings()
            .mv
            .mv_inventory_reads
            .lock()
            .await;
        let entry = &cache[&identity];
        assert_eq!(entry.for_row(&advanced), None);
        assert!(matches!(
            entry.for_row(&connector.current),
            Some(MvReadFreshness::Stale { .. })
        ));
    }
    let read = connector.read.as_ref().unwrap();
    assert_eq!(read.completions.load(Ordering::SeqCst), 2);
    assert_eq!(read.windows.load(Ordering::SeqCst), 2);
    assert_eq!(connector.initial_observations.load(Ordering::SeqCst), 1);
    drop(source);
    fixture.finish().await;
}

#[tokio::test]
async fn inventory_classifies_missing_or_rejected_definitions_and_broken_history() {
    use MvIneligibleReason::{BindingChanged, DefinitionRejected, HistoryBroken};
    for (missing, definition, changed, reason) in [
        (true, None, false, DefinitionRejected),
        (
            false,
            Some("SELECT missing AS amount FROM ice.sales.orders"),
            false,
            DefinitionRejected,
        ),
        (
            false,
            Some("SELECT amount FROM ice.sales.orders FOR VERSION AS OF 17"),
            false,
            DefinitionRejected,
        ),
        (false, None, true, BindingChanged),
        (false, None, false, HistoryBroken),
    ] {
        let mut connector = SourceFixture::for_read(false);
        let read = Arc::get_mut(&mut connector).unwrap().read.as_mut().unwrap();
        read.missing_source = missing;
        read.definition = definition;
        read.changed_mapping.store(changed, Ordering::SeqCst);
        read.window = ConnectorMvSourceWindow::Unproven;
        let fixture = inventory_fixture(&connector).await;
        let source = fixture.source();
        let row = inventory_row(&source, connector.view_name(), true, false)
            .await
            .unwrap();
        assert_eq!(row.qualified_freshness, Some("STALE"));
        let key = novarocks_catalog_types::naming::TableIdentity::new(
            "ice",
            "sales",
            connector.view_name(),
        );
        let decision = source
            .scope
            .access
            .bindings()
            .mv
            .mv_inventory_reads
            .lock()
            .await[&key]
            .for_row(&connector.current);
        assert_eq!(decision, Some(MvReadFreshness::Ineligible(reason)));
        drop(source);
        fixture.finish().await;
    }
}

#[tokio::test]
async fn inventory_shares_mapping_and_history_and_rewrite_rechecks_the_source() {
    use novarocks_mv::rewrite_index::{Candidate, RewriteHit};
    for partial in [false, true] {
        let connector = SourceFixture::for_read(partial);
        let fixture = inventory_fixture(&connector).await;
        let source = fixture.source();
        let row = inventory_row(&source, connector.view_name(), true, false)
            .await
            .unwrap();
        assert_eq!(row.qualified_freshness, Some("FRESH"));
        let read = connector.read.as_ref().unwrap();
        assert_eq!(
            read.completions.load(Ordering::SeqCst),
            if partial { 2 } else { 0 }
        );
        assert_eq!(read.windows.load(Ordering::SeqCst), 2);
        read.changed_mapping.store(true, Ordering::SeqCst);
        let hit = RewriteHit {
            runtime: read.runtime,
            candidate: Arc::new(Candidate::from_current(&connector.current)),
        };
        let catalog = CoordinatorCatalogFacts::new(source.owners.clone(), source.scope.clone());
        let physical =
            std::collections::HashSet::from([novarocks_catalog_types::naming::TableIdentity::new(
                "ice", "sales", "orders",
            )]);
        assert!(
            catalog
                .storage()
                .qualify_indexed_view_storage(&hit, &physical)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            read.completions.load(Ordering::SeqCst),
            if partial { 3 } else { 0 }
        );
        assert_eq!(read.windows.load(Ordering::SeqCst), 2);
        drop(catalog);
        drop(source);
        fixture.finish().await;
    }
}

#[tokio::test]
async fn inventory_keeps_native_record_damage_and_provider_errors_when_freshness_is_selected() {
    for damage in [
        "missing-publication",
        "missing-standard",
        "missing-binding",
        "resource",
        "io",
    ] {
        let mut connector = SourceFixture::for_read(true);
        let fixture_source = Arc::get_mut(&mut connector).unwrap();
        let read = fixture_source.read.as_mut().unwrap();
        let resource =
            ConnectorError::new(ConnectorErrorKind::ResourceExhausted, "storage capacity");
        let io = ConnectorError::new(ConnectorErrorKind::Unavailable, "load source history");
        match damage {
            "missing-publication" => fixture_source.current.view.current_records.clear(),
            "missing-standard" => fixture_source.current.view.current_refresh_state = Ok(None),
            "missing-binding" => fixture_source.current.view.versions.clear(),
            "resource" => read.storage_error = Some(resource.clone()),
            "io" => read.completion_error = Some(io.clone()),
            _ => unreachable!(),
        }
        let fixture = inventory_fixture(&connector).await;
        let source = fixture.source();
        let row = inventory_row(&source, connector.view_name(), false, false)
            .await
            .unwrap();
        assert_eq!(row.name, connector.view_name());
        assert_eq!(connector.target_observations.load(Ordering::SeqCst), 0);
        assert_eq!(connector.initial_observations.load(Ordering::SeqCst), 0);
        let error = inventory_row(&source, connector.view_name(), true, false)
            .await
            .err()
            .expect("freshness observation must fail");
        match damage {
            "resource" => assert_eq!(error, SystemTableError::Connector(resource)),
            "io" => assert_eq!(error, SystemTableError::Connector(io)),
            _ => {
                assert!(
                    matches!(error,SystemTableError::Connector(error) if error.kind()==ConnectorErrorKind::CorruptData)
                );
                let row = inventory_row(&source, connector.view_name(), false, true)
                    .await
                    .unwrap();
                assert!(row.unavailable);
            }
        }
        drop(source);
        fixture.finish().await;
    }
}

#[tokio::test]
async fn inventory_limits_permission_and_missing_implementation_to_one_row_and_preserves_control() {
    use novarocks_catalog_types::naming::TableIdentity;
    use novarocks_functions::{FunctionBindingError, FunctionOverloadId};
    use novarocks_query::preparation::bindings::QueryRelationRequestKey;
    use novarocks_sql::analyze_error::AnalyzeError;
    use novarocks_sql::compiler::{CatalogLookupTarget, fixtures};
    use novarocks_sql::planning::catalog::TableLookupMode;

    let connector = SourceFixture::for_read(false);
    let fixture = inventory_fixture(&connector).await;
    let source = fixture.source();
    let need = fixtures::catalog_relation_need(
        1,
        TableIdentity::new("ice", "sales", "orders"),
        CatalogLookupTarget::Table {
            mode: TableLookupMode::SchemaOnly,
        },
    )
    .unwrap();
    let key = QueryRelationRequestKey::from_need(&need).unwrap();
    let inject = |error: SqlCompileError| {
        source
            .scope
            .access
            .bindings()
            .catalog
            .set_test_failure(key.clone(), Some(error.into()));
    };
    for failure in [
        SqlCompileError::Analyze(AnalyzeError::permission_denied(
            "owner access denied",
            novarocks_sql_parser::SYNTHETIC,
        )),
        SqlCompileError::from(FunctionBindingError::UnavailableImplementation(
            FunctionOverloadId::try_new("fixture/mv/inventory/missing-pure-v1").unwrap(),
        )),
    ] {
        inject(failure);
        let row = inventory_row(&source, connector.view_name(), true, false)
            .await
            .unwrap();
        assert_eq!(row.qualified_freshness, Some("UNKNOWN"));
        assert!(
            source
                .scope
                .access
                .bindings()
                .mv
                .mv_inventory_reads
                .lock()
                .await
                .is_empty()
        );
    }
    for control in [
        novarocks_scalar_types::CompileControlError::ResourceExhausted,
        novarocks_scalar_types::CompileControlError::DeadlineExceeded,
        novarocks_scalar_types::CompileControlError::Cancelled,
    ] {
        inject(SqlCompileError::Analyze(AnalyzeError::control(
            control.clone(),
        )));
        let failure = inventory_row(&source, connector.view_name(), true, false)
            .await
            .err()
            .unwrap();
        assert_eq!(sql_error(failure), SqlCompileError::from(control));
    }
    source
        .scope
        .access
        .bindings()
        .catalog
        .set_test_failure(key, None);
    let row = inventory_row(&source, connector.view_name(), true, false)
        .await
        .unwrap();
    assert_eq!(row.qualified_freshness, Some("FRESH"));
    drop(source);
    fixture.finish().await;
}

#[tokio::test]
async fn inventory_dependencies_match_both_identities_across_pages() {
    use novarocks_mv::system_tables::MaterializedViewSource;
    use std::sync::atomic::Ordering;
    let failure = ConnectorError::new(ConnectorErrorKind::Unavailable, "second view page failed");
    for (matches, error) in [(true, None), (false, None), (true, Some(failure.clone()))] {
        let (connector, binding) = SourceFixture::dependency_inventory(matches, error.clone());
        let fixture = inventory_fixture(&connector).await;
        let source = fixture.source();
        let result = source
            .upstream_materialized_views(&binding, source.scope.access.connector_context())
            .await;
        assert_eq!(connector.pages.load(Ordering::SeqCst), 2);
        let reads = connector.storage_reads.load(Ordering::SeqCst);
        if let Some(error) = error {
            assert_eq!(result.unwrap_err(), SystemTableError::Connector(error));
            assert_eq!(reads, 1);
        } else if matches {
            assert_eq!(result.unwrap(), ["ice.sales.v_alpha", "ice.sales.v_zeta"]);
            assert_eq!(reads, 3);
        } else {
            assert!(result.unwrap().is_empty());
            assert_eq!(reads, 1);
        }
        drop(source);
        fixture.finish().await;
    }
}
