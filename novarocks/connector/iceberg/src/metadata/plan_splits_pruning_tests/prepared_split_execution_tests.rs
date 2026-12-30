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

//! Real catalog callback + Avro discovery + typed split-open component tests.
//! The explicit inline CPU/MIO fixtures are not a physical QB/WC exit oracle.

use super::super::tests::fixtures::*;
use super::prepared_source_phase_support::{IoFixture, OriginalScope, PhasePort};
use super::*;
use crate::catalog::SnapshotLoading;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadDynamicFilterSnapshot, ConnectorReadSplitPreparation, ConnectorSplitOpenRequest,
};
use novarocks_connector_api::connector::{
    ConnectorMetadataCpuInput, ConnectorMetadataCpuPort, ConnectorMetadataCpuSource,
    ConnectorOriginalResultScope,
};
use novarocks_connector_types::{
    ConnectorReadSourceProjection, ConnectorTableObjectBindingFailure, TupleDomain,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

mod current_change_window;

#[test]
fn change_window_entries_emit_every_expected_range_through_the_natural_final_batch() {
    use novarocks_connector_api::connector::read_stack::{
        ConnectorReadRelationPreparationKind, ConnectorReadRelationPreparationRequest,
        SchemaTableName,
    };
    use novarocks_connector_types::ConnectorReadChangeWindow;

    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = source_fixture_with_history(&connector, false, None, true).await;
        let explicit = ConnectorReadRelationPreparationRequest::new(
            SchemaTableName::try_new("prepared_execution", "t").unwrap(),
            ConnectorReadRelationPreparationKind::Delta {
                window: ConnectorReadChangeWindow::new(fixture.from, fixture.to),
            },
        );
        // An explicit read owns its own request. The prepared scope already
        // binds this base table to its immutable occurrence inventory.
        let explicit_read = prepared_source_fixture_control(&fixture.connector, &context());
        let metadata = explicit_read.metadata();
        let explicit = metadata
            .prepare_relation(&fixture.session, &explicit)
            .await
            .unwrap()
            .unwrap();
        let (explicit, _) = metadata
            .create_prepared_relation(explicit)
            .unwrap()
            .unwrap()
            .into_parts();
        let prepared = fixture.table(ConnectorReadSourceProjection::Delta);
        let adapter = fixture.adapter();
        let expected = [
            ("add", "added.parquet", fixture.to, 4, 66),
            ("add", "added.parquet", fixture.to, 70, 58),
            ("visibility", "surviving.parquet", fixture.to, 8, 40),
            ("visibility", "surviving.parquet", fixture.to, 48, 48),
            ("visibility", "surviving.parquet", fixture.to, 96, 32),
            ("remove", "removed.parquet", fixture.from, 7, 48),
            ("remove", "removed.parquet", fixture.from, 55, 73),
        ]
        .map(|(variant, path, snapshot, start, length)| {
            (variant, path.to_owned(), snapshot, start, length)
        });
        for (use_prepared, table) in [(true, &prepared), (false, &explicit)] {
            let crate::typed_read::IcebergRuntimeRelation::ChangeWindow(window) =
                adapter.table(table).unwrap()
            else {
                panic!("both entries must freeze an exact change window");
            };
            assert_eq!(window.from_read_domain().endpoint().snapshot_id(), fixture.from);
            assert_eq!(window.to_read_domain().endpoint().snapshot_id(), fixture.to);
            let describe = |split| {
                let crate::typed_read::IcebergReadSplit::ChangeWindow(split) =
                    adapter.split(&split).unwrap()
                else {
                    panic!("change-window source must emit a change-window split");
                };
                let (variant, domain) = match &split {
                    crate::typed_read::IcebergChangeSplit::AddedRows(_) => {
                        ("add", window.to_read_domain())
                    }
                    crate::typed_read::IcebergChangeSplit::DeletedDataFileRows(_) => {
                        ("remove", window.from_read_domain())
                    }
                    crate::typed_read::IcebergChangeSplit::VisibilityDifference(_) => {
                        ("visibility", window.to_read_domain())
                    }
                };
                let data = split.data();
                (
                    variant,
                    data.path().rsplit('/').next().unwrap().to_owned(),
                    domain.endpoint().snapshot_id(),
                    data.start(),
                    data.length(),
                )
            };
            for (closed_early, predicate) in [
                (false, TupleDomain::all()),
                (false, TupleDomain::none()),
                (true, TupleDomain::none()),
            ] {
                let filter = ConnectorReadDynamicFilterSnapshot::new(predicate, true);
                let mut owner = None;
                let mut source = if use_prepared {
                    fixture
                        .opening(
                            ConnectorReadSourceProjection::Delta,
                            fixture.cpu.clone(),
                            &mut owner,
                        )
                        .await
                        .unwrap()
                } else {
                    use novarocks_connector_api::connector::read_stack::ConnectorReadConstraint;
                    explicit_read
                        .splits()
                        .get_splits(
                            ConnectorSplitOpenRequest::new(
                                fixture.session.clone(),
                                table.clone(),
                                Vec::new(),
                                std::collections::BTreeSet::new(),
                                ConnectorReadConstraint::of_summary(TupleDomain::all()),
                            ),
                            &mut owner,
                        )
                        .await
                        .unwrap()
                };
                assert_eq!(owner.is_some(), use_prepared);
                assert!(!source.is_finished());
                let mut observed = Vec::new();
                let mut batches = Vec::new();
                loop {
                    let batch = source.next_batch(2, &filter).unwrap();
                    let final_batch = batch.no_more_splits();
                    let splits = batch.into_splits();
                    batches.push((splits.len(), final_batch));
                    observed.extend(splits.into_iter().map(describe));
                    if closed_early || final_batch {
                        break;
                    }
                    assert!(!source.is_finished());
                }
                let predicate = if filter.current_predicate().is_none() {
                    "none"
                } else {
                    "all"
                };
                let entry = if use_prepared { "prepared" } else { "explicit" };
                println!(
                    "{entry}, filter={predicate}, closed_early={closed_early}, batches={batches:?}, ranges={observed:?}"
                );
                if closed_early {
                    assert_eq!(observed, expected[..2]);
                    assert_eq!(batches, [(2, false)]);
                    assert!(!source.is_finished());
                    source.close().unwrap();
                    assert!(source.is_finished());
                    let terminal = source.next_batch(2, &filter).unwrap();
                    assert!(terminal.no_more_splits());
                    assert!(terminal.into_splits().is_empty());
                } else {
                    assert_eq!(observed, expected);
                    assert_eq!(batches, [(2, false), (2, false), (2, false), (1, true)]);
                    assert!(source.is_finished());
                }
                if use_prepared {
                    fixture.close_source(source, owner, &fixture.cpu).await;
                } else {
                    source.close().unwrap();
                }
            }
        }
    });
}

#[test]
fn actual_metadata_only_delta_is_empty_without_observation_but_to_still_reads() {
    for selection in [EmptyWindow::SameSnapshot, EmptyWindow::DistinctSnapshots] {
        let (executor, _warehouse, connector) = connector();
        executor.block_on(async {
            let fixture = source_fixture_selection(&connector, false, Some(selection)).await;
            assert_eq!(
                fixture.from == fixture.to,
                matches!(selection, EmptyWindow::SameSnapshot)
            );
            assert!(
                fixture
                    .read
                    .metadata()
                    .project_prepared_source_read(
                        &fixture.session,
                        &fixture.prepared,
                        ConnectorReadSourceProjection::From,
                    )
                    .is_err()
            );
            let before_io = fixture.io.owned_reads.load(Ordering::SeqCst);
            let before_cpu = fixture.cpu_calls.calls.load(Ordering::SeqCst);
            let mut owner = None;
            let mut delta = fixture
                .opening(
                    ConnectorReadSourceProjection::Delta,
                    fixture.cpu.clone(),
                    &mut owner,
                )
                .await
                .unwrap();
            assert!(
                owner.is_none(),
                "closed empty Delta must not create an observation owner"
            );
            let batch = delta
                .next_batch(64, &ConnectorReadDynamicFilterSnapshot::all_complete())
                .unwrap();
            assert!(batch.no_more_splits());
            assert!(batch.into_splits().is_empty());
            assert!(delta.is_finished());
            delta.close().unwrap();
            drop(delta);
            assert_eq!(fixture.io.owned_reads.load(Ordering::SeqCst), before_io);
            assert_eq!(fixture.cpu_calls.calls.load(Ordering::SeqCst), before_cpu);
            assert!(
                fixture.catalog.reads.lock().unwrap().is_empty(),
                "empty Delta must not issue fresh catalog observation"
            );
            let mut to_owner = None;
            let mut to = fixture
                .opening(
                    ConnectorReadSourceProjection::To,
                    fixture.cpu.clone(),
                    &mut to_owner,
                )
                .await
                .unwrap();
            assert!(
                to_owner.is_some(),
                "MetadataOnly must not globally suppress a real To read"
            );
            fixture.assert_actual_all();
            assert_eq!(
                fixture.paths(to.as_mut()).len(),
                if matches!(selection, EmptyWindow::SameSnapshot) {
                    2
                } else {
                    1
                }
            );
            assert!(fixture.io.owned_reads.load(Ordering::SeqCst) > before_io);
            assert!(fixture.cpu_calls.calls.load(Ordering::SeqCst) > before_cpu);
            fixture.close_source(to, to_owner, &fixture.cpu).await;
        });
    }
}

#[derive(Debug)]
struct InactiveOpeningControl;
impl std::fmt::Display for InactiveOpeningControl {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        panic!("the original opening control cause must not be formatted")
    }
}
impl std::error::Error for InactiveOpeningControl {}
impl novarocks_failure_types::FailureProjection for InactiveOpeningControl {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureProjection::failure_fact(&ConnectorErrorKind::Interrupted)
    }
}
struct InactiveOpeningScope {
    deadline: Instant,
    calls: AtomicUsize,
}
impl novarocks_connector_api::connector::ConnectorOriginalResultScopeCheck
    for InactiveOpeningScope
{
    fn original_deadline(&self) -> Instant {
        self.deadline
    }
    fn check_active(
        &self,
    ) -> Result<(), novarocks_connector_api::connector::OriginalResultCheckError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(
            novarocks_connector_api::connector::OriginalResultCheckError::new(
                novarocks_connector_api::connector::OriginalResultCheckClass::Control,
                InactiveOpeningControl,
            ),
        )
    }
}

#[test]
fn actual_metadata_only_delta_preserves_inactive_original_scope_before_empty_success() {
    use novarocks_failure_types::FailureProjection;
    for selection in [EmptyWindow::SameSnapshot, EmptyWindow::DistinctSnapshots] {
        let (executor, _warehouse, connector) = connector();
        executor.block_on(async {
            let mut fixture = source_fixture_selection(&connector, false, Some(selection)).await;
            let original = Arc::new(InactiveOpeningScope {
                deadline: fixture.original.original_deadline(),
                calls: AtomicUsize::new(0),
            });
            fixture.original = ConnectorOriginalResultScope::from_original(original.clone());
            // Successful projection still checks the actual Connector context.
            // Only the independent original Root scope refuses this opening.
            let _ = fixture.table(ConnectorReadSourceProjection::Delta);
            let before_io = fixture.io.owned_reads.load(Ordering::SeqCst);
            let before_cpu = fixture.cpu_calls.calls.load(Ordering::SeqCst);
            let mut owner = None;
            let result = fixture
                .opening(
                    ConnectorReadSourceProjection::Delta,
                    fixture.cpu.clone(),
                    &mut owner,
                )
                .await;
            let error = match result {
                Err(error) => error,
                Ok(_) => panic!("a closed empty Delta cannot bypass its original Root refusal"),
            };
            assert_eq!(error.kind(), ConnectorErrorKind::Interrupted);
            assert_eq!(
                error.failure_fact(),
                ConnectorErrorKind::Interrupted.failure_fact()
            );
            let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
            let mut original_cause_retained = false;
            while let Some(current) = cause {
                original_cause_retained |= current.is::<InactiveOpeningControl>();
                cause = current.source();
            }
            assert!(original_cause_retained);
            assert_eq!(original.calls.load(Ordering::SeqCst), 1);
            assert!(owner.is_none());
            assert_eq!(fixture.io.owned_reads.load(Ordering::SeqCst), before_io);
            assert_eq!(fixture.cpu_calls.calls.load(Ordering::SeqCst), before_cpu);
            assert!(fixture.catalog.reads.lock().unwrap().is_empty());
        });
    }
}

#[test]
fn actual_prepared_to_observes_later_append_but_reads_the_original_to_files() {
    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = fixture(&connector).await;
        fixture.observe(|value| {
            let next_id = fixture.to.checked_add(1).unwrap();
            let mut schema = value["schemas"][0].clone();
            let schema_id = schema["schema-id"].as_i64().unwrap() + 1;
            schema["schema-id"] = serde_json::json!(schema_id);
            schema["fields"][0]["name"] = serde_json::json!("future_name");
            value["schemas"].as_array_mut().unwrap().push(schema);
            value["current-schema-id"] = serde_json::json!(schema_id);
            let mut next = snapshot_mut(value, fixture.to).clone();
            next["snapshot-id"] = serde_json::json!(next_id);
            next["parent-snapshot-id"] = serde_json::json!(fixture.to);
            next["sequence-number"] =
                serde_json::json!(value["last-sequence-number"].as_i64().unwrap() + 1);
            next["schema-id"] = serde_json::json!(schema_id);
            next["manifest-list"] = serde_json::json!("file:///future-unread-manifest-list.avro");
            value["last-sequence-number"] = next["sequence-number"].clone();
            value["snapshots"].as_array_mut().unwrap().push(next);
            value["current-snapshot-id"] = serde_json::json!(next_id);
            value["refs"]["main"]["snapshot-id"] = serde_json::json!(next_id);
            let mut spec = value["partition-specs"][0].clone();
            spec["spec-id"] = serde_json::json!(1);
            value["partition-specs"].as_array_mut().unwrap().push(spec);
            value["default-spec-id"] = serde_json::json!(1);
            value["location"] = serde_json::json!(format!(
                "{}/future",
                fixture.physical.table.metadata().location()
            ));
            value["properties"]["unrelated.future"] = serde_json::json!("changed");
        });
        let baseline = fixture.io.owned_reads.load(Ordering::SeqCst);
        let mut owner = None;
        let mut source = fixture
            .opening(
                ConnectorReadSourceProjection::To,
                fixture.cpu.clone(),
                &mut owner,
            )
            .await
            .unwrap();
        fixture.assert_actual_all();
        let paths = fixture.paths(source.as_mut());
        assert_eq!(paths.len(), 2);
        assert!(paths[0].ends_with("/a.parquet"));
        assert!(paths[1].ends_with("/b.parquet"));
        assert!(
            fixture.io.owned_reads.load(Ordering::SeqCst) > baseline,
            "original MIO actually serviced frozen Avro discovery/spec-slot backing"
        );
        fixture.close_source(source, owner, &fixture.cpu).await;
    });
}

#[test]
fn actual_snapshot_to_without_from_reads_its_frozen_table_after_later_append() {
    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = source_fixture(&connector, true).await;
        assert!(fixture.prepared.request().from_revision().is_none());
        assert!(matches!(
            fixture.prepared.request().selection(),
            novarocks_connector_types::ConnectorReadSourceSelection::Snapshot(id)
                if id == fixture.to
        ));
        fixture.observe(|value| {
            let next_id = fixture.to.checked_add(1).unwrap();
            let mut next = snapshot_mut(value, fixture.to).clone();
            next["snapshot-id"] = serde_json::json!(next_id);
            next["parent-snapshot-id"] = serde_json::json!(fixture.to);
            next["sequence-number"] =
                serde_json::json!(value["last-sequence-number"].as_i64().unwrap() + 1);
            next["manifest-list"] = serde_json::json!("file:///later-unread-manifest-list.avro");
            value["last-sequence-number"] = next["sequence-number"].clone();
            value["snapshots"].as_array_mut().unwrap().push(next);
            value["current-snapshot-id"] = serde_json::json!(next_id);
            value["refs"]["main"]["snapshot-id"] = serde_json::json!(next_id);
        });
        assert!(
            fixture
                .read
                .seal_attempt_access(&fixture.table(ConnectorReadSourceProjection::To))
                .unwrap()
                .requires_metadata_split_preparation()
        );
        let baseline = fixture.io.owned_reads.load(Ordering::SeqCst);
        let mut owner = None;
        let mut source = fixture
            .opening(
                ConnectorReadSourceProjection::To,
                fixture.cpu.clone(),
                &mut owner,
            )
            .await
            .unwrap();
        fixture.assert_actual_all();
        let paths = fixture.paths(source.as_mut());
        assert_eq!(paths.len(), 2);
        assert!(paths[0].ends_with("/a.parquet"));
        assert!(paths[1].ends_with("/b.parquet"));
        assert!(fixture.io.owned_reads.load(Ordering::SeqCst) > baseline);
        fixture.close_source(source, owner, &fixture.cpu).await;
    });
}

#[test]
fn actual_prepared_split_rejects_replaced_uuid_from_the_fresh_catalog_callback() {
    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = fixture(&connector).await;
        fixture.observe(|value| value["table-uuid"] = serde_json::json!(uuid::Uuid::new_v4()));
        let mut owner = None;
        let error = match fixture
            .opening(
                ConnectorReadSourceProjection::Delta,
                fixture.cpu.clone(),
                &mut owner,
            )
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("fresh replaced object was accepted"),
        };
        assert_eq!(
            error.table_object_binding_failure(),
            Some(ConnectorTableObjectBindingFailure::Replaced)
        );
        fixture.assert_actual_all();
        assert!(owner.is_some());
        std::future::poll_fn(|cx| fixture.cpu.poll_closed(cx))
            .await
            .unwrap();
        drop(owner);
    });
}

#[test]
fn delta_opens_twice_after_list_loss_but_full_from_still_needs_it() {
    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = fixture(&connector).await;
        let preparation = fixture.io.reads.events();
        assert_eq!(preparation.iter().filter(|(k, _)| *k == "list").count(), 2);
        assert!(preparation.iter().any(|(k, _)| *k == "decoded"));
        fixture.corrupt_from_list().await;
        let reads = fixture.io.owned_reads.load(Ordering::SeqCst);
        for _ in 0..2 {
            let mut owner = None;
            let mut source = fixture
                .io
                .reads
                .observe(fixture.opening(
                    ConnectorReadSourceProjection::Delta,
                    fixture.cpu.clone(),
                    &mut owner,
                ))
                .await
                .unwrap();
            let batch = source
                .next_batch(2, &ConnectorReadDynamicFilterSnapshot::all_complete())
                .unwrap();
            assert!(batch.no_more_splits());
            assert_eq!(batch.into_splits().len(), 1);
            fixture.assert_actual_all();
            fixture.catalog.reads.lock().unwrap().clear();
            fixture.close_source(source, owner, &fixture.cpu).await;
            assert_eq!(fixture.io.reads.events(), preparation);
            assert_eq!(fixture.io.owned_reads.load(Ordering::SeqCst), reads);
        }
        let mut owner = None;
        let Err(error) = fixture
            .opening(
                ConnectorReadSourceProjection::From,
                fixture.cpu.clone(),
                &mut owner,
            )
            .await
        else {
            panic!("full From must still discover files");
        };
        assert_eq!(error.message(), "original snapshot metadata I/O failed");
        fixture.assert_actual_all();
        std::future::poll_fn(|cx| fixture.cpu.poll_closed(cx))
            .await
            .unwrap();
        drop(owner);
    });
}

#[test]
fn missing_from_precedes_drift_in_the_to_descriptor() {
    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = fixture(&connector).await;
        fixture.observe(|value| {
            snapshot_mut(value, fixture.to)["manifest-list"] =
                serde_json::json!("file:///drift.avro");
            value["snapshots"]
                .as_array_mut()
                .unwrap()
                .retain(|s| s["snapshot-id"] != fixture.from);
        });
        let mut owner = None;
        let Err(error) = fixture
            .opening(
                ConnectorReadSourceProjection::Delta,
                fixture.cpu.clone(),
                &mut owner,
            )
            .await
        else {
            panic!("missing From was accepted");
        };
        assert_eq!(error.kind(), ConnectorErrorKind::NotFound);
        assert_eq!(
            error.message(),
            "Iceberg prepared endpoint is no longer visible"
        );
        fixture.assert_actual_all();
        std::future::poll_fn(|cx| fixture.cpu.poll_closed(cx))
            .await
            .unwrap();
        drop(owner);
    });
}

#[test]
fn actual_delta_checks_to_descriptor_without_reading_the_original_from_list() {
    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = fixture(&connector).await;
        fixture.observe(|value| {
            snapshot_mut(value, fixture.to)["manifest-list"] =
                serde_json::json!("file:///wrong-To-descriptor.avro")
        });
        // First establish that this exact public path rejects the To-only
        // proof fault while From is still complete. Both endpoints' raw FileIO
        // errors share a safe public detail, so that text alone is not origin.
        let mut proof_owner = None;
        let proof_error = match fixture
            .opening(
                ConnectorReadSourceProjection::Delta,
                fixture.cpu.clone(),
                &mut proof_owner,
            )
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("fresh To descriptor drift was accepted"),
        };
        assert_eq!(proof_error.kind(), ConnectorErrorKind::CorruptData);
        assert_eq!(
            proof_error.message(),
            "Iceberg prepared endpoint descriptor changed"
        );
        fixture.assert_actual_all();
        std::future::poll_fn(|cx| fixture.cpu.poll_closed(cx))
            .await
            .unwrap();
        drop(proof_owner);
        fixture.catalog.reads.lock().unwrap().clear();
        // From metadata remains visible. The failed object is outside this open.
        fixture.corrupt_from_list().await;
        let mut owner = None;
        let error = match fixture
            .opening(
                ConnectorReadSourceProjection::Delta,
                fixture.cpu.clone(),
                &mut owner,
            )
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("two invalid endpoints were accepted"),
        };
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
        assert_eq!(
            error.message(),
            "Iceberg prepared endpoint descriptor changed"
        );
        fixture.assert_actual_all();
        std::future::poll_fn(|cx| fixture.cpu.poll_closed(cx))
            .await
            .unwrap();
        drop(owner);
    });
}
#[test]
fn actual_to_only_ignores_historical_from_proof_and_manifest_list() {
    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = fixture(&connector).await;
        fixture.corrupt_from_list().await;
        fixture.observe(|value| {
            snapshot_mut(value, fixture.from)["manifest-list"] =
                serde_json::json!("file:///changed-historical-From.avro")
        });
        let mut owner = None;
        let mut source = fixture
            .opening(
                ConnectorReadSourceProjection::To,
                fixture.cpu.clone(),
                &mut owner,
            )
            .await
            .unwrap();
        fixture.assert_actual_all();
        assert_eq!(fixture.paths(source.as_mut()).len(), 2);
        fixture.close_source(source, owner, &fixture.cpu).await;
    });
}

struct HeldPhasePort {
    inner: PhasePort,
    released: AtomicBool,
    original: Mutex<Option<Arc<dyn ConnectorMetadataCpuSource>>>,
    wake: futures::task::AtomicWaker,
}
impl ConnectorMetadataCpuPort for HeldPhasePort {
    fn submit_metadata_in(
        &self,
        input: &mut Option<ConnectorMetadataCpuInput>,
    ) -> Result<(), ConnectorError> {
        if self.inner.calls.load(Ordering::SeqCst) == 0 {
            *self.original.lock().unwrap() = Some(input.as_ref().unwrap().0.clone());
        }
        self.inner.submit_metadata_in(input)
    }
    fn poll_finished(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.wake.register(cx.waker());
        if !self.released.load(Ordering::SeqCst) {
            return Poll::Pending;
        }
        drop(self.original.lock().unwrap().take());
        Poll::Ready(Ok(()))
    }
    fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.poll_finished(cx)
    }
    fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        None
    }
}
#[test]
fn held_prepared_split_cpu_footer_keeps_original_owner_across_borrowed_waiter_drop() {
    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = fixture(&connector).await;
        let held = Arc::new(HeldPhasePort {
            inner: PhasePort {
                in_cpu: fixture.io.in_cpu.clone(),
                descriptor: fixture.connector.descriptor.clone(),
                incarnation: fixture.connector.incarnation,
                calls: AtomicUsize::new(0),
            },
            released: AtomicBool::new(false),
            original: Mutex::new(None),
            wake: futures::task::AtomicWaker::new(),
        });
        let cpu: Arc<dyn ConnectorMetadataCpuPort> = held.clone();
        let mut owner = None;
        let mut opening =
            fixture.opening(ConnectorReadSourceProjection::To, cpu.clone(), &mut owner);
        let original = owner
            .as_ref()
            .expect("Source is installed synchronously before driver polling")
            .value::<crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal>(
                fixture.connector.descriptor.catalog_name.as_str(),
            )
            .unwrap();
        let weak = Arc::downgrade(original);
        {
            let borrowed = std::future::poll_fn(|cx| {
                assert!(opening.as_mut().poll(cx).is_pending());
                if held.inner.calls.load(Ordering::SeqCst) > 0 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            });
            tokio::time::timeout(Duration::from_secs(5), borrowed)
                .await
                .unwrap();
        }
        assert!(weak.upgrade().is_some());
        assert!(owner.is_some());
        std::future::poll_fn(|cx| {
            assert!(cpu.poll_closed(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(
            weak.upgrade().is_some(),
            "a pending component footer cannot retire its actual Source"
        );
        held.released.store(true, Ordering::SeqCst);
        held.wake.wake();
        let mut source = tokio::time::timeout(Duration::from_secs(5), opening.as_mut())
            .await
            .unwrap()
            .unwrap();
        drop(opening);
        fixture.assert_actual_all();
        assert_eq!(fixture.paths(source.as_mut()).len(), 2);
        fixture.close_source(source, owner, &cpu).await;
        assert!(
            weak.upgrade().is_none(),
            "no runtime Source alias is hidden in final split facts"
        );
    });
}

/// This is the real vended REST owner, not a static Table substituted by a
/// callback. UUID rejection must happen before opening any S3 manifest.
#[test]
fn actual_vended_prepared_source_keeps_renewal_and_rejects_fresh_replaced_uuid() {
    vended_prepared_source_fresh_refusal(false);
}

#[test]
fn actual_vended_prepared_source_rejects_fresh_missing_endpoint_without_manifest_io() {
    vended_prepared_source_fresh_refusal(true);
}

fn vended_prepared_source_fresh_refusal(expire_selected_endpoint: bool) {
    use crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts;
    use crate::catalog_runtime::RestAccessDelegationMode;
    use crate::iceberg::spec::UnboundPartitionSpec;
    use crate::loaded_table::IcebergVendedS3RenewalCapability;
    use crate::rest_protocol::test_server::{Reply, Script, TestServer};
    use novarocks_connector_api::connector::read_stack::{
        ConnectorReadSourcePreparationRequest, SchemaTableName,
    };

    let metadata = TableMetadataBuilder::new(
        Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap(),
        UnboundPartitionSpec::default(),
        SortOrder::unsorted_order(),
        "s3://warehouse/db/t".into(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let original_uuid = metadata.uuid();
    let mut wire = serde_json::to_value(&metadata).unwrap();
    let timestamp = wire["last-updated-ms"].clone();
    wire["last-sequence-number"] = serde_json::json!(1);
    wire["current-snapshot-id"] = serde_json::json!(22);
    wire["snapshots"] = serde_json::json!([{
        "snapshot-id": 22, "sequence-number": 1, "timestamp-ms": timestamp,
        "manifest-list": "s3://warehouse/db/t/metadata/list-22.avro",
        "summary": {"operation": "append", "total-records": "0"}, "schema-id": 0,
    }]);
    wire["snapshot-log"] = serde_json::json!([{"timestamp-ms": timestamp, "snapshot-id": 22}]);
    wire["refs"] = serde_json::json!({"main": {"snapshot-id": 22, "type": "branch"}});
    let expiry = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        + 3_600_000)
        .to_string();
    let response = serde_json::json!({
        "metadata-location": "s3://warehouse/db/t/metadata/v1.json", "metadata": wire,
        "storage-credentials": [{"prefix": "s3://warehouse/db/t", "config": {
            "s3.access-key-id": "prepared-vended-key-canary",
            "s3.secret-access-key": "prepared-vended-secret-canary",
            "s3.session-token": "prepared-vended-session-canary",
            "s3.session-token-expires-at-ms": expiry,
        }}],
    });
    let mut replaced = response.clone();
    if expire_selected_endpoint {
        replaced["metadata-location"] = serde_json::json!("s3://warehouse/db/t/metadata/v2.json");
        assert_ne!(replaced["metadata-location"], response["metadata-location"]);
        let mut next = replaced["metadata"]["snapshots"][0].clone();
        next["snapshot-id"] = serde_json::json!(23);
        next["parent-snapshot-id"] = serde_json::json!(22);
        next["sequence-number"] = serde_json::json!(2);
        next["manifest-list"] = serde_json::json!("s3://warehouse/db/t/metadata/list-23.avro");
        replaced["metadata"]["last-sequence-number"] = serde_json::json!(2);
        replaced["metadata"]["current-snapshot-id"] = serde_json::json!(23);
        replaced["metadata"]["snapshots"] = serde_json::json!([next]);
        replaced["metadata"]["snapshot-log"] =
            serde_json::json!([{"timestamp-ms": timestamp, "snapshot-id": 23}]);
        replaced["metadata"]["refs"]["main"]["snapshot-id"] = serde_json::json!(23);
        assert_eq!(
            replaced["metadata"]["table-uuid"],
            response["metadata"]["table-uuid"]
        );
        assert!(
            replaced["metadata"]["snapshots"]
                .as_array()
                .unwrap()
                .iter()
                .all(|snapshot| snapshot["snapshot-id"].as_i64() != Some(22))
        );
    } else {
        let replaced_uuid = uuid::Uuid::new_v4();
        assert_ne!(original_uuid, replaced_uuid);
        replaced["metadata"]["table-uuid"] = serde_json::json!(replaced_uuid);
    }
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on_sequence(
                "GET",
                "/v1/namespaces/db/tables/t",
                vec![Reply::json(200, &response), Reply::json(200, &replaced)],
            ),
    );
    let executor = tokio::runtime::Runtime::new().unwrap();
    let configuration = crate::catalog_config::parse_catalog_configuration(
        "ice",
        &[
            ("iceberg.catalog.type".into(), "rest".into()),
            ("iceberg.catalog.warehouse".into(), "s3://warehouse".into()),
            ("iceberg.catalog.uri".into(), server.url()),
        ],
    )
    .unwrap();
    let binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(executor.handle().clone())),
        novarocks_fs::TokioRefreshExecutor::shared(executor.handle().clone()),
        Arc::new(TokioFileIoSpawner::new(executor.handle().clone())),
    );
    let runtime = Arc::new(
        IcebergMetadataContext::try_new_with_rest_access_delegation(
            IcebergCatalogControlState::new(configuration),
            IcebergMetadataResources::new(binding, executor.handle().clone()),
            RestAccessDelegationMode::Vended,
        )
        .unwrap(),
    );
    let connector = IcebergMetadata::new(
        CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: CatalogName::parse("ice").unwrap(),
        },
        LocalConnectorBindingEpoch::from_bytes([7; 16]),
        runtime,
    );
    executor.block_on(async {
        let active = Arc::new(AtomicBool::new(false));
        let io = Arc::new(IoFixture {
            in_cpu: active.clone(),
            owned_reads: AtomicUsize::new(0),
        retained: Default::default(),
        reads: Default::default(),
        });
        let cpu: Arc<dyn ConnectorMetadataCpuPort> = Arc::new(PhasePort {
            in_cpu: active,
            descriptor: connector.descriptor.clone(),
            incarnation: connector.incarnation,
            calls: AtomicUsize::new(0),
        });
        let context = context().with_io_admission(io.clone());
        let original = ConnectorOriginalResultScope::from_original(Arc::new(OriginalScope(
            context.deadline(),
        )));
        let observed = prepared_source_fixture_metadata(&connector, "db", &context).await;
        let facts = observed
            .source_read_facts()
            .unwrap()
            .value::<IcebergObservedSourceReadFacts>(connector.descriptor.catalog_name.as_str())
            .unwrap();
        assert_eq!(facts.snapshots, SnapshotLoading::All);
        assert_eq!(facts.access.metadata().uuid(), original_uuid);
        assert!(matches!(
            facts.access.renewal().as_ref().and_then(|set|set.routes.first()),
            Some(IcebergVendedS3RenewalCapability::LoadTableDelegation(_))
        ));
        let object =
            ConnectorTableObjectId::try_new(Bytes::from(original_uuid.to_string())).unwrap();
        let revision = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            connector.descriptor.connector_name.clone(),
            &object,
            Some(22),
        )
        .unwrap();
        let request = ConnectorReadSourcePreparationRequest::snapshot(
            SchemaTableName::try_new("db", "t").unwrap(),
            observed.table.clone(),
            observed.source_read_facts().unwrap().clone(),
            object,
            22,
            revision,
        );
        let read = prepared_source_fixture_control(&connector, &context);
        let mut preparation_owner = None;
        let prepared = read
            .metadata()
            .prepare_source_read(
                &session(),
                &request,
                &cpu,
                &original,
                &mut preparation_owner,
            )
            .await
            .unwrap();
        assert!(
            prepared.window_facts().is_none(),
            "a first/full To source must not pretend to be Delta"
        );
        let selected = prepared
            .to_metadata()
            .source_read_facts()
            .unwrap()
            .value::<IcebergObservedSourceReadFacts>(connector.descriptor.catalog_name.as_str())
            .unwrap();
        assert!(matches!(
            selected.access.renewal().as_ref().and_then(|set|set.routes.first()),
            Some(IcebergVendedS3RenewalCapability::LoadTableDelegation(_))
        ));
        assert_eq!(
            selected.access.request_cache_identity(),
            facts.access.request_cache_identity()
        );
        for table in [&observed.table, &prepared.to_metadata().table] {
            let bytes = std::str::from_utf8(table.payload()).unwrap();
            for canary in [
                "prepared-vended-key-canary",
                "prepared-vended-secret-canary",
                "prepared-vended-session-canary",
            ] {
                assert!(
                    !bytes.contains(canary),
                    "vended response material is not a table attribute"
                );
            }
        }
        std::future::poll_fn(|cx| cpu.poll_closed(cx))
            .await
            .unwrap();
        drop(preparation_owner);
        assert_eq!(
            server.count("GET", "/v1/namespaces/db/tables/t"),
            1,
            "SnapshotTo preparation must use the frozen observation, not late Current reload"
        );
        let table = read
            .metadata()
            .project_prepared_source_read(&session(), &prepared, ConnectorReadSourceProjection::To)
            .unwrap();
        assert!(
            read.seal_attempt_access(&table)
                .unwrap()
                .requires_metadata_split_preparation()
        );
        let owned_before_fresh = io.owned_reads.load(Ordering::SeqCst);
        let mut owner = None;
        let error = match read
            .splits()
            .get_splits(
                ConnectorSplitOpenRequest::new(
                    session(),
                    table,
                    Vec::new(),
                    std::collections::BTreeSet::new(),
                    novarocks_connector_api::connector::read_stack::ConnectorReadConstraint::of_summary(
                        TupleDomain::all(),
                    ),
                )
                .with_source_preparation(ConnectorReadSplitPreparation::new(cpu.clone(), original)),
                &mut owner,
            )
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("vended fresh source invalidation was accepted"),
        };
        if expire_selected_endpoint {
            assert_eq!(error.kind(), ConnectorErrorKind::NotFound);
            assert_eq!(error.table_object_binding_failure(), None);
            assert_eq!(
                error.message(),
                "Iceberg prepared endpoint is no longer visible"
            );
        } else {
            assert_eq!(
                error.table_object_binding_failure(),
                Some(ConnectorTableObjectBindingFailure::Replaced)
            );
        }
        assert_eq!(
            io.owned_reads.load(Ordering::SeqCst),
            owned_before_fresh,
            "fresh source refusal precedes original manifest read/spec-slot backing admission"
        );
        assert!(
            owner.is_some(),
            "the original source still owns its actual result/exit inventory"
        );
        std::future::poll_fn(|cx| cpu.poll_closed(cx))
            .await
            .unwrap();
        drop(owner);
        let loads = server.requests_to("GET", "/v1/namespaces/db/tables/t");
        assert_eq!(
            loads.len(),
            2,
            "one initial observation plus one real fresh observation"
        );
        for load in &loads {
            assert_eq!(
                load.query(),
                None,
                "All uses the original complete default load; never refs"
            );
            assert_eq!(
                load.header("x-iceberg-access-delegation"),
                Some("vended-credentials")
            );
        }
        assert_eq!(
            server.count("GET", "/v1/config"),
            1,
            "one original REST generation/session"
        );
        assert_eq!(
            server.count("GET", "/v1/namespaces/db/tables/t/credentials"),
            0,
            "the observed load-table renewal capability cannot turn into another acquisition path"
        );
        assert_eq!(
            server.requests().len(),
            3,
            "the real REST owner must not dispatch any guessed additional endpoint"
        );
    });
    // TestServer Drop joins every original loopback actor after the original
    // opening Source/CPU component has been explicitly closed above.
}
