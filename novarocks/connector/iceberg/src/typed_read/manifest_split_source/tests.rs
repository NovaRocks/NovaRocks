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
//! What a scan reads, hands out and leaves behind while its manifests are
//! still being read. The storage double decides when each read ends.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};

use futures::FutureExt;
use novarocks_connector_types::{
    ConnectorErrorKind, ConnectorValue, ConnectorValueType, Domain, TupleDomain, ValueSet,
};
use novarocks_resource_api::stop::StopSource;

use super::*;
use crate::iceberg::spec::{DataContentType, DataFile};
use crate::iceberg::table::Table;
use crate::read_snapshot::manifest_jobs::tests::{
    ReadProbe, data_manifests, jobs, probed, request, settle, table_with_deletes,
};
use crate::read_snapshot::manifest_scan_pruning_tests::{
    MetadataBackingProbe, MetadataProbePort, pruning_partition,
};
use crate::read_snapshot::owned_backing::ScanBacking;
use crate::read_snapshot::tests::{file, table, write_descriptor_references};
use crate::read_snapshot::{ObservationSource, build_read_snapshot_at_from};
use crate::typed_boundary::pinned_table_handle_with_schema;
use crate::typed_read::{IcebergSplit, IcebergSplitEnumeratorOptions};

mod close;
mod progress;
mod pruning;
mod readahead;

type Filter = DynamicFilterSnapshot<IcebergColumnHandle>;

/// How a test opens its scan. The default reads everything.
struct Opening {
    predicate: TupleDomain<IcebergColumnHandle>,
    prunes_statically: bool,
    dynamic_filter_columns: BTreeSet<IcebergColumnHandle>,
    jobs: Option<ManifestJobs>,
    ready_file_limit: usize,
}

impl Opening {
    fn with_jobs(jobs: &ManifestJobs) -> Self {
        Self {
            predicate: TupleDomain::all(),
            prunes_statically: false,
            dynamic_filter_columns: BTreeSet::new(),
            jobs: Some(jobs.clone()),
            ready_file_limit: READY_FILE_LIMIT,
        }
    }

    fn open(self, table: &Table, context: &ConnectorRequestContext) -> ManifestSplitSource {
        let metadata = table.metadata();
        let schema = metadata.current_schema();
        let mut handle = pinned_table_handle_with_schema(
            &novarocks_connector_api::connector::read_stack::SchemaTableName::try_new("db", "t")
                .unwrap(),
            metadata,
            Some(77),
            schema.clone(),
            None,
        )
        .unwrap();
        if self.prunes_statically {
            handle = handle.with_static_manifest_pruning();
        }
        let context = Arc::new(context.clone());
        let governed = context.io_admission().is_some().then_some(&context);
        let mut source = ManifestSplitSource::try_new(ManifestSplitSourceParams {
            scan: PinnedScan::try_new(
                table.clone(),
                Arc::clone(handle.read_domain().unwrap()),
                Arc::clone(&context),
                schema.clone(),
                None,
            )
            .unwrap(),
            projections: PartitionProjections::new(
                schema.clone(),
                metadata.format_version(),
                Arc::new(self.predicate),
                ScanBacking::new(governed),
            ),
            cutter: SplitCutter::try_new(
                &handle,
                schema.clone(),
                IcebergSplitEnumeratorOptions::default(),
                false,
            )
            .unwrap(),
            selection: FileSelection {
                handle,
                schema: schema.clone(),
                dynamic_filter_targets: DynamicFilterTargets {
                    columns: self.dynamic_filter_columns,
                    wait: std::time::Duration::ZERO,
                },
            },
            context,
            runtime: IcebergCatalogRuntime::new(tokio::runtime::Handle::current()),
            jobs: self.jobs,
        })
        .unwrap();
        source.ready_file_limit = self.ready_file_limit;
        source
    }
}

type Batch = ConnectorSplitBatch<IcebergReadSplit>;

async fn batch(
    source: &mut ManifestSplitSource,
    max_size: usize,
    filter: &Filter,
) -> Result<Batch, ConnectorError> {
    std::future::poll_fn(|cx| source.poll_next_batch(cx, max_size, filter)).await
}

/// One poll whose waker nobody watches.
fn poll(source: &mut ManifestSplitSource, filter: &Filter) -> Poll<Result<Batch, ConnectorError>> {
    source.poll_next_batch(&mut Context::from_waker(Waker::noop()), 256, filter)
}

async fn close(source: &mut ManifestSplitSource) {
    std::future::poll_fn(|cx| source.poll_close(cx))
        .await
        .unwrap();
}

fn data_split(split: &IcebergReadSplit) -> &IcebergSplit {
    let IcebergReadSplit::Data(split) = split else {
        panic!("a table scan hands out data splits");
    };
    split
}

fn paths(batch: &Batch) -> Vec<String> {
    batch
        .splits()
        .iter()
        .map(|split| data_split(split).path().to_owned())
        .collect()
}

/// Take every batch up to the last one and return the sorted file paths.
async fn drain(source: &mut ManifestSplitSource, filter: &Filter) -> Vec<String> {
    let mut all = Vec::new();
    loop {
        let batch = batch(source, 256, filter).await.unwrap();
        all.extend(paths(&batch));
        if batch.no_more_splits() {
            all.sort();
            return all;
        }
        assert!(!batch.is_empty(), "a source that has nothing yet waits");
    }
}

fn free_slots(jobs: &ManifestJobs) -> usize {
    std::iter::from_fn(|| jobs.claim().now_or_never())
        .collect::<Vec<_>>()
        .len()
}

fn region_is(table: &Table, regions: &[&str]) -> TupleDomain<IcebergColumnHandle> {
    let values = regions
        .iter()
        .map(|region| ConnectorValue::Varchar(Arc::from(*region)))
        .collect();
    TupleDomain::with_column_domains(BTreeMap::from([(
        region(table),
        Domain::new(
            ValueSet::of_values(ConnectorValueType::Varchar, values).unwrap(),
            false,
        ),
    )]))
    .unwrap()
}

fn region(table: &Table) -> IcebergColumnHandle {
    IcebergColumnHandle::base_column_of(table.metadata().current_schema(), 2).unwrap()
}

/// One manifest per region, each holding one file named after it.
async fn regions(names: &[&str]) -> (Table, Arc<ReadProbe>) {
    let manifests = names
        .iter()
        .map(|region| {
            let file = file(region, DataContentType::Data, pruning_partition(region))
                .build()
                .unwrap();
            vec![(file, 5)]
        })
        .collect();
    probed(&table(manifests, None, true).await)
}

#[tokio::test]
async fn partial_orc_offsets_do_not_require_opening_a_data_object_on_the_coordinator() {
    let data = file(
        "absent.orc",
        DataContentType::Data,
        pruning_partition("east"),
    )
    .file_format(crate::iceberg::spec::DataFileFormat::Orc)
    .split_offsets(Some(vec![500]))
    .build()
    .unwrap();
    let (table, _probe) = probed(&table(vec![vec![(data, 5)]], None, true).await);
    let stop = StopSource::new();
    let context = request(&stop);
    let jobs = jobs(2);
    let mut opening = Opening::with_jobs(&jobs);
    opening.prunes_statically = true;
    let mut source = opening.open(&table, &context);
    let mut actual = Vec::new();
    loop {
        let next = batch(&mut source, 1, &Filter::all_complete())
            .await
            .unwrap();
        for split in next.splits().iter().map(data_split) {
            actual.push((split.start(), split.length(), split.file_format()));
        }
        if next.no_more_splits() {
            break;
        }
    }
    close(&mut source).await;
    assert_eq!(
        actual,
        [(0, 1024, crate::typed_read::IcebergFileFormat::Orc)]
    );
}

#[tokio::test]
async fn split_inherits_the_manifest_snapshot_when_the_entry_omits_it() {
    let (table, _) = crate::read_snapshot::tests::descriptor_context_table().await;
    let stop = StopSource::new();
    let mut source = Opening::with_jobs(&jobs(1)).open(&table, &request(&stop));
    let mut seen = 0;
    loop {
        let batch = batch(&mut source, 2, &Filter::all_complete())
            .await
            .unwrap();
        for split in batch.splits().iter().map(data_split) {
            assert_eq!(split.added_snapshot_id(), Some(76));
            assert_eq!(split.data_sequence_number(), Some(6));
            seen += 1;
        }
        if batch.no_more_splits() {
            break;
        }
    }
    assert_eq!(seen, 1);
    close(&mut source).await;
}

#[tokio::test]
async fn splits_match_a_complete_observation_with_the_same_deletes() {
    let (table, _probe) = table_with_deletes().await;
    let stop = StopSource::new();
    let context = request(&stop);
    let complete = build_read_snapshot_at_from(
        &table,
        77,
        ObservationSource::Request {
            context: &context,
            jobs: None,
        },
    )
    .await
    .unwrap();
    assert!(
        complete
            .files
            .iter()
            .all(|f| f.added_snapshot_id == Some(77))
    );
    let facts = |path: &str, row_id, sequence, added, deletes: usize| {
        (path.to_owned(), row_id, sequence, added, deletes)
    };
    let mut expected = complete
        .files
        .iter()
        .map(|file| {
            facts(
                &file.path,
                file.first_row_id,
                file.data_sequence_number,
                file.added_snapshot_id,
                file.logical_delete_set().member_count(),
            )
        })
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(expected.iter().map(|file| file.4).sum::<usize>(), 2);

    let jobs = jobs(3);
    for opening in [
        Opening::with_jobs(&jobs),
        Opening {
            jobs: None,
            ..Opening::with_jobs(&jobs)
        },
    ] {
        let mut source = opening.open(&table, &context);
        let mut actual = Vec::new();
        loop {
            let batch = batch(&mut source, 2, &Filter::all_complete())
                .await
                .unwrap();
            assert!(batch.splits().len() <= 2);
            actual.extend(batch.splits().iter().map(data_split).map(|split| {
                facts(
                    split.path(),
                    split.file_first_row_id(),
                    split.data_sequence_number(),
                    split.added_snapshot_id(),
                    split.deletes().len(),
                )
            }));
            if batch.no_more_splits() {
                break;
            }
        }
        actual.sort();
        assert_eq!(actual, expected);
        assert_eq!(source.profile_snapshot().manifests_selected, 6);
        close(&mut source).await;
    }
    assert_eq!(free_slots(&jobs), 3);
}
