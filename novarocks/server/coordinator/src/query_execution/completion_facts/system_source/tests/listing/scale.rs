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

//! Large snapshots cross the real FE fact rounds and funded package encoder,
//! including the full on-wire envelope. Server tests exercise the actual receiver.

use super::completion::{NoExternalScans, request};
use super::*;
use arrow::array::{Array, StringViewArray};
use novarocks_plan_codec::physical_package_v2::PACKAGE_ADMISSION_FIXTURE;
use novarocks_query::preparation::{FinalPlanCompletionDriver, ReadAccessSink};

use novarocks_sql::compiler::*;
use prost::Message;
use std::collections::BTreeMap;

async fn freeze_listing(rows: usize, padding_bytes: usize) {
    let (registry, expected_names) = crate::test_encoding::listing_for_test(rows, padding_bytes);
    let connector = ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::Unavailable);
    let fixture = Fixture::new_in(
        &connector,
        ResultWindowClass::Client,
        registry,
        Duration::from_secs(30),
    )
    .await;
    let source = fixture.source();
    let cpu = source
        .scope
        .planning
        .as_ref()
        .unwrap()
        .cpu
        .as_ref()
        .unwrap()
        .clone();
    let control = source.scope.planning.as_ref().unwrap().control.clone();
    let facts = Arc::new(statement_fact_source(
        source.owners.clone(),
        source.scope.clone(),
        Arc::new(NoExternalScans),
        source.clone(),
    ));
    let driver = FinalPlanCompletionDriver::new(facts.clone());
    let taken = ReadAccessSink::new();
    let completed = tokio::time::timeout(
        Duration::from_secs(30),
        driver.complete(
            request(
                &[&crate::fixtures::functions::Identity],
                "SELECT table_name FROM system.information_schema.tables",
                SqlCompileIntent::Query,
                control.clone(),
            ),
            source.scope.capacity.scope(),
            &taken,
            cpu.as_ref(),
        ),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert!(taken.into_taken().is_empty());
    let packages = crate::query_execution::package_freeze::extract_checked_packages(
        &completed,
        &BTreeMap::new(),
        &BTreeMap::new(),
        PACKAGE_ADMISSION_FIXTURE.plan_limits,
        &control,
    )
    .unwrap();
    let carrier = crate::query_execution::package_freeze::CompiledPackageCarrier::for_test(
        PACKAGE_ADMISSION_FIXTURE,
    );
    let mut producers = 0;
    for package in packages.values() {
        let Some(source_batches) = package
            .fragment()
            .nodes()
            .values()
            .find_map(|node| match &node.kind {
                novarocks_physical_plan::NodeKind::SystemRelation {
                    data: novarocks_physical_plan::SystemRelationData::Batches { batches, .. },
                    ..
                } => Some(batches),
                _ => None,
            })
        else {
            continue;
        };
        producers += 1;
        let sizes = source_batches
            .iter()
            .map(|batch| batch.num_rows())
            .collect::<Vec<_>>();
        assert!(sizes.len() > 1);
        assert_eq!(sizes.iter().sum::<usize>(), rows);
        let window = source.scope.capacity.window_alias();
        let before = window.retained_payload_bytes();
        let artifact =
            crate::rpc::fragment_encoder::frozen::FragmentArtifact::freeze_statement_package(
                source.scope.capacity.root_scope(),
                package,
                completed.plan().edges(),
                &carrier,
                &control,
            )
            .unwrap();
        assert_eq!(window.retained_payload_bytes(), before);
        let envelope =
            novarocks_proto::novarocks::FrozenFragment::decode(artifact.content().bytes().clone())
                .unwrap();
        if padding_bytes != 0 {
            assert!(
                envelope.package.len() > 16 << 20,
                "this real FE package crosses the retired descriptor ceiling"
            );
            assert!(
                artifact.content().bytes().len()
                    < novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
                "default RPC message geometry includes the indivisible package"
            );
        }
        assert!(!envelope.package.is_empty());
        let mut expected = expected_names.iter();
        for batch in source_batches.iter() {
            let names = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(names.null_count(), 0);
            for name in names.iter() {
                assert_eq!(name, expected.next().map(String::as_str));
            }
        }
        assert_eq!(expected.next(), None);
        drop(envelope);
        drop(artifact);
    }
    assert_eq!(producers, 1);
    assert!(connector.calls().is_empty());
    drop(packages);
    drop(completed);
    drop(driver);
    drop(facts);
    drop(cpu);
    drop(source);
    fixture.finish(false).await;
}
#[tokio::test]
async fn original_fe_snapshot_65536_rows_freezes_original_batches() {
    freeze_listing(65_536, 0).await;
}
#[tokio::test]
async fn original_fe_system_package_above_16_mib_freezes_original_batches() {
    freeze_listing(32_768, 512).await;
}

#[tokio::test]
async fn wide_system_value_survives_materialization_and_snapshot_handoff() {
    let connector = ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::Unavailable);
    let fixture = Fixture::new(&connector, ResultWindowClass::Client).await;
    let source = fixture.source();
    let declaration = match source.owners.system_relations().declare(
        &novarocks_sql::system_table::SystemTableBinding::System,
        "metadata",
        "materialized_views",
    ) {
        novarocks_query::system_tables::SystemTableLookup::Declared(declaration) => declaration,
        _ => panic!("standard materialized-view declaration"),
    };
    source.begin_snapshot(declaration, &[9]).unwrap();
    let input = "x".repeat(9 << 20);
    let mut values = [None; 10];
    values[9] = Some(input.as_str());
    let staged = source
        .stage_row(&values.map(crate::system_tables::SystemValueRef::from))
        .unwrap();
    assert!(matches!(staged, RowStage::Staged));
    let snapshot = source.finish_snapshot().await.unwrap();
    assert_eq!(snapshot.batches.len(), 1);
    let names = snapshot.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(names.len(), 1);
    assert_eq!(names.value(0).as_bytes(), input.as_bytes());
    let held = fixture.control.result_handles().snapshot().current_bytes[1];
    assert!(held >= input.len() as u64);
    drop(snapshot);
    assert!(fixture.control.result_handles().snapshot().current_bytes[1] < held);
    assert!(connector.calls().is_empty());
    drop(source);
    fixture.finish(false).await;
}
