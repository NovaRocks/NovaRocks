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

//! Exercise the original preparation and catalog callback, including the
//! original CPU port and its close obligation across all split batches.
use super::{
    connector,
    fixtures::{file_metrics_fixture, snapshot_mut},
};
use crate::typed_boundary::tests::fixtures::{CASES, Selection};
use crate::typed_read::IcebergRuntimeRelation;
use novarocks_connector_api::connector::read_stack::ConnectorReadSplitPreparation;
use novarocks_connector_types::ConnectorReadSourceProjection;
use std::sync::atomic::Ordering;

#[test]
fn prepared_to_selects_files_from_its_original_manifest_after_append() {
    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = file_metrics_fixture(&connector).await;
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
        let adapter = fixture.adapter();
        let table = fixture.table(ConnectorReadSourceProjection::To);
        let IcebergRuntimeRelation::Table(handle) = adapter.table(&table).unwrap() else {
            panic!("expected To table")
        };
        for selection in CASES {
            fixture.catalog.reads.lock().unwrap().clear();
            let before = fixture.io.owned_reads.load(Ordering::SeqCst);
            let (request, filter) =
                selection.request(&adapter, fixture.session.clone(), handle, fixture.to);
            let request = request.with_source_preparation(ConnectorReadSplitPreparation::new(
                fixture.cpu.clone(),
                fixture.original.clone(),
            ));
            let mut owner = None;
            let mut source = fixture
                .read
                .splits()
                .get_splits(request, &mut owner)
                .await
                .unwrap();
            if matches!(selection, Selection::Empty) {
                assert!(owner.is_none());
                assert!(fixture.catalog.reads.lock().unwrap().is_empty());
                assert_eq!(fixture.io.owned_reads.load(Ordering::SeqCst), before);
            } else {
                assert!(owner.is_some(), "{selection:?}");
                fixture.assert_actual_all();
                assert!(fixture.io.owned_reads.load(Ordering::SeqCst) > before);
            }
            selection.check(
                &adapter,
                source.as_mut(),
                &filter,
                fixture.physical.table.metadata().location(),
            );
            fixture.close_source(source, owner, &fixture.cpu).await;
        }
    });
}

#[test]
fn prepared_files_request_the_effective_dynamic_filter_wait() {
    use novarocks_connector_types::ConnectorValue;
    use std::time::Duration;

    let (executor, _warehouse, connector) = connector();
    executor.block_on(async {
        let fixture = file_metrics_fixture(&connector).await;
        let adapter = fixture.adapter();
        let table = fixture.table(ConnectorReadSourceProjection::To);
        let IcebergRuntimeRelation::Table(handle) = adapter.table(&table).unwrap() else {
            panic!("expected To table")
        };
        for (wait, selection, expected) in [
            (None, Selection::Dynamic, Duration::from_secs(1)),
            (Some("20s"), Selection::Dynamic, Duration::from_secs(20)),
            (Some("0s"), Selection::Dynamic, Duration::ZERO),
            (Some("20s"), Selection::Extremes, Duration::ZERO),
        ] {
            let session = fixture
                .session
                .clone()
                .try_with_properties(
                    wait.into_iter()
                        .map(|text| {
                            (
                                "dynamic_filtering_wait_timeout".into(),
                                ConnectorValue::Varchar(text.into()),
                            )
                        })
                        .collect(),
                )
                .unwrap();
            let (request, _) = selection.request(&adapter, session, handle, fixture.to);
            let request = request.with_source_preparation(ConnectorReadSplitPreparation::new(
                fixture.cpu.clone(),
                fixture.original.clone(),
            ));
            let mut owner = None;
            let source = fixture
                .read
                .splits()
                .get_splits(request, &mut owner)
                .await
                .unwrap();
            assert!(owner.is_some(), "the original preparation opened the files");
            assert_eq!(
                source.dynamic_filter_targets().wait,
                expected,
                "{wait:?} {selection:?}"
            );
            fixture.close_source(source, owner, &fixture.cpu).await;
        }
    });
}
