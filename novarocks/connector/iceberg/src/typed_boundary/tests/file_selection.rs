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

//! The private request cache lets this test pass the final offer independently
//! of the effective predicate, without substituting a catalog or a split list.
use super::super::*;
use super::fixtures::{CASES, Selection, data_files};
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadDynamicFilterSnapshot, ConnectorReadSplitManager,
};

#[test]
fn ordinary_table_selects_files_in_one_manifest_before_range_expansion() {
    let (executor, _warehouse, template, _) = prepared_source_relation_tests::inventory_fixture();
    let files = data_files("memory:///table")
        .into_iter()
        .map(|file| (file, 7))
        .collect();
    let physical = executor.block_on(crate::read_snapshot::tests::table(vec![files], None, false));
    let metadata = physical.metadata();
    let name = SchemaTableName::try_new("db", "t").unwrap();
    let boundary = Arc::new(template.for_request_with_pinned_table(
        template.prepared_source_request_context().unwrap(),
        name.clone(),
        IcebergPhysicalTable::new(physical.clone()),
    ));
    let adapter = boundary.read_runtime_adapter();
    let session =
        ConnectorSession::try_new("q", "u", "UTC", "en_US", std::time::SystemTime::UNIX_EPOCH)
            .unwrap();
    let open = |selection: Selection, pinned| {
        let handle = pinned_table_handle_with_schema(
            &name,
            metadata,
            Some(77),
            metadata.current_schema().clone(),
            pinned,
        )
        .unwrap()
        .with_static_manifest_pruning();
        let (request, filter) = selection.request(&adapter, session.clone(), &handle);
        let mut owner = None;
        let source = executor.block_on(adapter.get_splits(request, &mut owner));
        assert!(owner.is_none());
        source.map(|source| (source, filter))
    };
    for selection in CASES {
        let (mut source, filter) = open(selection, None).unwrap();
        selection.check(&adapter, source.as_mut(), &filter, metadata.location(), 77);
        source.close().unwrap();
    }
    for paths in [vec![], vec!["memory:///table/data/M.parquet"]] {
        let pinned = IcebergPinnedDataFileSet::try_new(paths.iter().copied()).unwrap();
        let (mut source, _) = open(Selection::Extremes, Some(pinned)).unwrap();
        let batch = source
            .next_batch(8, &ConnectorReadDynamicFilterSnapshot::all_complete())
            .unwrap();
        assert!(batch.no_more_splits());
        let actual = batch
            .splits()
            .iter()
            .map(|split| match adapter.split(split).unwrap() {
                crate::typed_read::IcebergReadSplit::Data(data) => data.path(),
                _ => panic!("expected data split"),
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, paths);
        source.close().unwrap();
    }
    let missing =
        IcebergPinnedDataFileSet::try_new(["memory:///table/data/missing.parquet"]).unwrap();
    assert_eq!(
        open(Selection::All, Some(missing)).err().unwrap().kind(),
        ConnectorErrorKind::CorruptData
    );
    executor
        .block_on(physical.file_io().delete("memory:///manifest-0.avro"))
        .unwrap();
    assert!(
        open(Selection::Extremes, None)
            .err()
            .unwrap()
            .message()
            .contains("load manifest")
    );
}
