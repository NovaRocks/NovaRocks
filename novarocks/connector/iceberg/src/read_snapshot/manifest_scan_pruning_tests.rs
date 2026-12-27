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
use crate::typed_read::IcebergColumnHandle;
use novarocks_connector_types::TupleDomain;

/// Observe one selection that keeps no projection for a later file loop.
async fn scan_candidates(
    table: &Table,
    domain: Arc<ReadDomain>,
    context: Option<&ConnectorRequestContext>,
    prepared: Option<&PreparedReadManifestList>,
    predicate: &TupleDomain<IcebergColumnHandle>,
) -> Result<Vec<IcebergReadFile>, ConnectorError> {
    let schema = domain.endpoint().schema().unwrap();
    let mut projections = PartitionProjections::new(
        Arc::new(schema),
        table.metadata().format_version(),
        Arc::new(predicate.clone()),
        owned_backing::ScanBacking::new(
            context
                .filter(|context| context.io_admission().is_some())
                .map(|context| Arc::new(context.clone()))
                .as_ref(),
        ),
    );
    super::scan_candidates(table, domain, context, None, prepared, &mut projections).await
}

pub(crate) fn pruning_partition(value: &str) -> Struct {
    Struct::from_iter([Some(Literal::string(value.to_owned()))])
}

#[derive(Default)]
pub(crate) struct MetadataBackingProbe {
    requests: Vec<u64>,
    pub(crate) live: u64,
    refuse: Option<usize>,
}

impl MetadataBackingProbe {
    pub(crate) fn refusing(request: usize) -> Self {
        Self {
            refuse: Some(request),
            ..Self::default()
        }
    }
}

pub(crate) struct MetadataProbePort(pub(crate) Arc<std::sync::Mutex<MetadataBackingProbe>>);

struct MetadataProbeReceipt {
    probe: Arc<std::sync::Mutex<MetadataBackingProbe>>,
    bytes: u64,
}

impl ConnectorMetadataBacking for MetadataProbeReceipt {
    fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError> {
        let mut probe = self.probe.lock().unwrap();
        probe.requests.push(additional);
        if probe.refuse == Some(probe.requests.len()) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "test original metadata storage exhausted",
            ));
        }
        probe.live += additional;
        self.bytes += additional;
        Ok(())
    }

    fn release_destroyed(&mut self, bytes: u64) {
        self.probe.lock().unwrap().live -= bytes;
        self.bytes -= bytes;
    }
}

impl Drop for MetadataProbeReceipt {
    fn drop(&mut self) {
        self.release_destroyed(self.bytes);
    }
}

impl novarocks_connector_api::connector::ConnectorIoAdmissionPort for MetadataProbePort {
    fn poll_metadata_backing_ready(
        &self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), ConnectorError>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn reserve_metadata_backing(
        &self,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorMetadataBacking>, ConnectorError> {
        let mut receipt = MetadataProbeReceipt {
            probe: Arc::clone(&self.0),
            bytes: 0,
        };
        receipt.try_grow(bytes)?;
        Ok(Box::new(receipt))
    }

    fn request_owned(
        &self,
        _: NonZeroU64,
    ) -> Result<novarocks_connector_api::connector::ConnectorIoRequest, ConnectorError> {
        panic!("decoded scan backing must not enter the responsibility queue")
    }

    fn request(
        &self,
        _: novarocks_resource_api::SharedDependency,
    ) -> Result<novarocks_connector_api::connector::ConnectorIoRequest, ConnectorError> {
        panic!("the local test FileIO has no separate dependency")
    }

    fn publication_obligation_started(&self) {}

    fn retain_payload(&self) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
        panic!("only the actual byte receipt can retain this backing")
    }
}

#[tokio::test]
async fn governed_list_decoding_releases_bytes_and_never_queues_after_decode() {
    use novarocks_resource_api::stop::StopSource;
    use std::time::{Duration, Instant};

    let table = scan_pruning_table(2).await;
    let snapshot = table.metadata().snapshot_by_id(77).unwrap();
    let encoded_size = table
        .file_io()
        .new_input(snapshot.manifest_list())
        .unwrap()
        .metadata()
        .await
        .unwrap()
        .size;
    let probe = Arc::new(std::sync::Mutex::new(MetadataBackingProbe::default()));
    let port = Arc::new(MetadataProbePort(Arc::clone(&probe)));
    let owner = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        owner.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_io_admission(port.clone());

    let prepared = PreparedReadManifestList::prepare_original(&table, 77, Some(&context), true)
        .await
        .unwrap();
    let shared = Arc::clone(&prepared);
    let live = prepared.owned_bytes();
    assert_eq!(probe.lock().unwrap().requests, [encoded_size, live]);
    assert_eq!(probe.lock().unwrap().live, live);
    drop(prepared);
    assert_eq!(probe.lock().unwrap().live, live);
    drop(shared);
    assert_eq!(probe.lock().unwrap().live, 0);

    for prepared in [true, false] {
        *probe.lock().unwrap() = MetadataBackingProbe::refusing(2);
        let error = if prepared {
            PreparedReadManifestList::prepare_original(&table, 77, Some(&context), true)
                .await
                .unwrap_err()
        } else {
            scan_candidates(
                &table,
                read_domain_at(&table, 77).unwrap(),
                Some(&context),
                None,
                &pruning_predicate(&table),
            )
            .await
            .unwrap_err()
        };
        assert_eq!(error.kind(), ConnectorErrorKind::ResourceExhausted);
        let probe = probe.lock().unwrap();
        assert_eq!(probe.requests.len(), 2);
        assert_eq!(probe.requests[0], encoded_size);
        assert_eq!(probe.live, 0);
    }
}

#[tokio::test]
async fn governed_scan_admits_data_and_delete_manifests_and_releases_refused_backing() {
    use novarocks_resource_api::stop::StopSource;
    use std::time::{Duration, Instant};

    let partition = pruning_partition("wanted");
    let data = file("needle", DataContentType::Data, partition.clone())
        .build()
        .unwrap();
    let delete = file(
        "position-delete.parquet",
        DataContentType::PositionDeletes,
        partition,
    )
    .record_count(1)
    .referenced_data_file(Some("needle".to_owned()))
    .build()
    .unwrap();
    let table = table(vec![vec![(data, 5)], vec![(delete, 6)]], None, true).await;
    let metadata = table.metadata();
    let snapshot = metadata.snapshot_by_id(77).unwrap();
    let list = crate::manifest::load_manifest_list(snapshot, table.file_io(), metadata)
        .await
        .unwrap();
    let mut expected = Vec::new();
    for descriptor in list.entries() {
        let file = table
            .file_io()
            .new_input(&descriptor.manifest_path)
            .unwrap();
        let bytes = file.read().await.unwrap();
        let manifest = crate::manifest::parse_manifest_checked(&bytes).unwrap();
        let (entries, _) = manifest.into_parts();
        let decoded_size = owned_backing::array_bytes::<crate::iceberg::spec::ManifestEntryRef>(
            entries.capacity(),
        )
        .unwrap()
            + owned_backing::arc_bytes::<crate::iceberg::spec::ManifestEntry>().unwrap()
            + owned_backing::data_file_bytes(entries[0].data_file()).unwrap();
        expected.push([bytes.len() as u64, decoded_size]);
    }
    let probe = Arc::new(std::sync::Mutex::new(MetadataBackingProbe::default()));
    let port = Arc::new(MetadataProbePort(Arc::clone(&probe)));
    let owner = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        owner.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_io_admission(port.clone());
    let domain = read_domain_at(&table, 77).unwrap();
    let predicate = pruning_predicate(&table);
    let run = || {
        scan_candidates(
            &table,
            Arc::clone(&domain),
            Some(&context),
            None,
            &predicate,
        )
    };
    let candidates = run().await.unwrap();
    let retained_file = &candidates[0];
    assert_eq!(
        retained_file.partition_key,
        iceberg_partition_key(retained_file.partition_values.as_ref().unwrap())
    );
    let split_view = retained_file.deletes.clone();
    assert_eq!(split_view.member_count(), 1);
    assert!(std::ptr::eq(
        split_view.logical(),
        retained_file.deletes.logical()
    ));
    let requests = probe.lock().unwrap().requests.clone();
    let data_read = requests
        .windows(2)
        .position(|pair| pair == expected[0])
        .unwrap();
    let delete_read = requests
        .windows(2)
        .position(|pair| pair == expected[1])
        .unwrap();
    assert!(data_read < delete_read);
    assert!(probe.lock().unwrap().live > 0);
    drop(candidates);
    assert!(probe.lock().unwrap().live > 0);
    drop(split_view);
    assert_eq!(probe.lock().unwrap().live, 0);

    for refusal in [
        data_read + 1,
        data_read + 2,
        delete_read + 1,
        delete_read + 2,
    ] {
        *probe.lock().unwrap() = MetadataBackingProbe::refusing(refusal);
        assert_eq!(
            run().await.unwrap_err().kind(),
            ConnectorErrorKind::ResourceExhausted,
        );
        let probe = probe.lock().unwrap();
        assert_eq!(probe.requests.len(), refusal);
        assert_eq!(probe.live, 0);
    }
}

pub(crate) fn pruning_predicate(table: &Table) -> TupleDomain<IcebergColumnHandle> {
    use novarocks_connector_types::{ConnectorValue, Domain};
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
        let original = build_read_snapshot_in_domain(
            &table,
            Arc::clone(&domain),
            ObservationSource::Control(None),
        )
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
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].path, "needle");
        assert_eq!(candidates[0].first_row_id, row_id);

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
    use novarocks_resource_api::stop::StopSource;
    use std::task::Poll;
    use std::time::{Duration, Instant};

    let table = scan_pruning_table(130).await;
    let prepared = PreparedReadManifestList::prepare(&table, 77, None)
        .await
        .unwrap();
    let domain = read_domain_at(&table, 77).unwrap();
    let predicate = pruning_predicate(&table);
    let owner = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        owner.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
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
    assert!(candidates.is_empty());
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

#[tokio::test]
async fn every_kept_projection_adds_to_the_admitted_total() {
    use crate::iceberg::spec::{FormatVersion, PartitionSpec, Transform};
    use novarocks_connector_types::{ConnectorValue, Domain, Range, ValueSet};
    use novarocks_resource_api::stop::StopSource;
    use std::time::{Duration, Instant};

    let table = scan_pruning_table(1).await;
    let metadata = table.metadata();
    let schema = metadata.current_schema();
    let snapshot = metadata.snapshot_by_id(77).unwrap();
    let list = crate::manifest::load_manifest_list(snapshot, table.file_io(), metadata)
        .await
        .unwrap();
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .add_partition_field("region", "region_copy", Transform::Identity)
        .unwrap()
        .add_partition_field("region", "region_prefix", Transform::Truncate(1))
        .unwrap()
        .build()
        .unwrap();
    let region = IcebergColumnHandle::base_column_of(schema, 2).unwrap();
    // Two regions share a prefix, so the second field keeps less.
    let regions = ["wanted", "wasted"].map(|name| ConnectorValue::Varchar(Arc::from(name)));
    let values = ValueSet::of_values(regions[0].value_type(), regions.to_vec()).unwrap();
    let predicate =
        TupleDomain::with_column_domains(BTreeMap::from([(region, Domain::new(values, false))]))
            .unwrap();
    let range = size_of::<Range>() as u64;
    let (first, second) = (2 * range + 12, range + 1);

    let probe = Arc::new(std::sync::Mutex::new(MetadataBackingProbe::default()));
    let owner = StopSource::new();
    // The context does not keep its admission port alive.
    let port = Arc::new(MetadataProbePort(Arc::clone(&probe)));
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        owner.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_io_admission(port.clone());
    for refuse in [None, Some(1), Some(2)] {
        *probe.lock().unwrap() = MetadataBackingProbe {
            refuse,
            ..MetadataBackingProbe::default()
        };
        let mut projections = PartitionProjections::new(
            Arc::clone(schema),
            FormatVersion::V3,
            Arc::new(predicate.clone()),
            owned_backing::ScanBacking::new(Some(&Arc::new(context.clone()))),
        );
        let result = projections
            .manifest_may_match(
                metadata,
                &list.entries()[0],
                || Ok((spec.clone(), spec.partition_type(schema).unwrap())),
                || Ok(()),
                |error| error,
            )
            .await;
        match refuse {
            None => {
                result.unwrap();
                assert_eq!(probe.lock().unwrap().requests, [first, second]);
                assert_eq!(probe.lock().unwrap().live, first + second);
            }
            Some(_) => assert_eq!(
                result.unwrap_err().kind(),
                ConnectorErrorKind::ResourceExhausted
            ),
        }
        drop(projections);
        assert_eq!(probe.lock().unwrap().live, 0);
    }
}
