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

use super::tests::{file, table, write_descriptor_references};
use super::*;

fn pruning_partition(value: &str) -> Struct {
    Struct::from_iter([Some(Literal::string(value.to_owned()))])
}

pub(crate) fn pruning_predicate(table: &Table) -> TupleDomain<IcebergColumnHandle> {
    use novarocks_spi::connector::read_stack::{ConnectorValue, Domain};
    let schema = table.metadata().current_schema();
    let region = IcebergColumnHandle::base_column_of(schema, 2).unwrap();
    TupleDomain::with_column_domains(BTreeMap::from([(
        region,
        Domain::single_value(ConnectorValue::Varchar(Arc::from("wanted"))).unwrap(),
    )]))
    .unwrap()
}

pub(crate) async fn scan_pruning_table(manifest_count: usize) -> Table {
    let sources = (0..manifest_count)
        .map(|index| {
            let path = format!("skipped-{index}");
            let item = file(&path, DataContentType::Data, pruning_partition("absent"))
                .build()
                .unwrap();
            vec![(item, 5)]
        })
        .collect();
    table(sources, None, true).await
}

#[tokio::test]
async fn scan_candidates_skip_only_disjoint_bodies_and_keep_the_original_row_ids() {
    for prepared in [false, true] {
        let table = table(
            vec![
                vec![(
                    file(
                        "skipped",
                        DataContentType::Data,
                        pruning_partition("absent"),
                    )
                    .build()
                    .unwrap(),
                    5,
                )],
                vec![(
                    file("needle", DataContentType::Data, pruning_partition("wanted"))
                        .build()
                        .unwrap(),
                    5,
                )],
            ],
            None,
            true,
        )
        .await;
        let metadata = table.metadata();
        let snapshot = metadata.snapshot_by_id(77).unwrap();
        let list = crate::manifest::load_manifest_list(snapshot, table.file_io(), metadata)
            .await
            .unwrap();
        let mut entries = list.entries().to_vec();
        assert!(entries[0].partitions.is_some());
        let predicate = pruning_predicate(&table);
        let domain = read_domain_at(&table, 77).unwrap();
        let original = build_read_snapshot_in_domain(&table, Arc::clone(&domain), None)
            .await
            .unwrap();
        let row_id = original
            .files
            .iter()
            .find(|file| file.path == "needle")
            .unwrap()
            .first_row_id;
        assert!(row_id.is_some());
        // An unreadable object is an independent witness for body access.
        table
            .file_io()
            .delete(&entries[0].manifest_path)
            .await
            .unwrap();
        let prepared_list = if prepared {
            Some(
                PreparedReadManifestList::prepare(&table, 77, None)
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        let candidates = scan_candidates(
            &table,
            Arc::clone(&domain),
            None,
            prepared_list.as_deref(),
            &predicate,
        )
        .await
        .unwrap();
        assert!(candidates.skipped_data_manifest);
        assert_eq!(candidates.files.len(), 1);
        assert_eq!(candidates.files[0].path, "needle");
        assert_eq!(candidates.files[0].first_row_id, row_id);

        let mut conflicting = entries[0].clone();
        conflicting.partition_spec_id = i32::MAX;
        write_descriptor_references(&table, vec![entries[0].clone(), conflicting.clone()]).await;
        let error = scan_candidates(&table, Arc::clone(&domain), None, None, &predicate)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
        assert_eq!(error.message(), CONFLICTING_MANIFEST_REFERENCE);

        write_descriptor_references(&table, vec![conflicting]).await;
        let error = scan_candidates(&table, Arc::clone(&domain), None, None, &predicate)
            .await
            .unwrap_err();
        assert!(error.message().contains("refers to unknown spec"));

        entries[0].partitions = None;
        write_descriptor_references(&table, entries).await;
        let error = scan_candidates(&table, domain, None, None, &predicate)
            .await
            .unwrap_err();
        assert!(error.message().contains("load manifest"));
        assert!(error.message().contains("manifest-0.avro"));
    }
}

#[tokio::test]
async fn scan_candidates_validate_delete_conflicts_even_without_candidate_data() {
    let partition = pruning_partition("absent");
    let skipped = file("skipped", DataContentType::Data, partition.clone())
        .build()
        .unwrap();
    let delete = file("shared.puffin", DataContentType::PositionDeletes, partition)
        .file_format(DataFileFormat::Puffin)
        .record_count(2)
        .referenced_data_file(Some("skipped".to_owned()))
        .content_offset(Some(4))
        .content_size_in_bytes(Some(32))
        .build()
        .unwrap();
    let table = table(
        vec![
            vec![(skipped, 5)],
            vec![(delete.clone(), 5)],
            vec![(delete, 5)],
        ],
        None,
        true,
    )
    .await;
    let domain = read_domain_at(&table, 77).unwrap();
    let predicate = pruning_predicate(&table);
    table
        .file_io()
        .delete("memory:///manifest-0.avro")
        .await
        .unwrap();
    let error = scan_candidates(&table, domain, None, None, &predicate)
        .await
        .unwrap_err();
    assert!(error.message().contains("deletion vector"));
}

#[tokio::test]
async fn scan_candidates_yield_and_then_observe_the_original_stop() {
    use novarocks_spi::connector::ConnectorStopOwner;
    use std::task::Poll;
    use std::time::{Duration, Instant};

    let table = scan_pruning_table(130).await;
    let prepared = PreparedReadManifestList::prepare(&table, 77, None)
        .await
        .unwrap();
    let domain = read_domain_at(&table, 77).unwrap();
    let predicate = pruning_predicate(&table);
    let owner = ConnectorStopOwner::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        owner.view(),
        novarocks_spi::connector::MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        novarocks_spi::connector::MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
    )
    .unwrap();
    let mut natural = Box::pin(scan_candidates(
        &table,
        Arc::clone(&domain),
        Some(&context),
        Some(&prepared),
        &predicate,
    ));
    assert!(futures::poll!(natural.as_mut()).is_pending());
    let candidates = natural.await.unwrap();
    assert!(candidates.files.is_empty());
    assert!(candidates.skipped_data_manifest);
    let mut stopped = Box::pin(scan_candidates(
        &table,
        domain,
        Some(&context),
        Some(&prepared),
        &predicate,
    ));
    assert!(futures::poll!(stopped.as_mut()).is_pending());
    // Resume independent work on the same executor while the original
    // list position is suspended, then stop that original request.
    owner.request_stop();
    let Poll::Ready(Err(error)) = futures::poll!(stopped.as_mut()) else {
        panic!("A resumed scan must stop before reading or reporting candidates");
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Cancelled);
}
