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

//! White-box tests: they observe which stored blobs are read and what a failure
//! names, before a write or ANALYZE turns them into a new file.

use std::collections::BTreeSet;

use super::{StatsLoader, integer_ndv_estimate};
use crate::fixtures::statistics::{
    SketchSpec, linear, local_file_io, local_path, observing_opens, schema, table_metadata, theta,
    write_statistics,
};
use crate::iceberg::spec::PrimitiveType;
use crate::statistics_ancestry::{SketchScope, reusable_sketches};

#[test]
fn an_estimate_is_truncated_to_a_java_long() {
    assert_eq!(integer_ndv_estimate(42.9).unwrap(), 42);
    assert_eq!(integer_ndv_estimate(f64::MAX).unwrap(), i64::MAX as u64);
    assert!(integer_ndv_estimate(f64::NAN).is_err());
    assert!(integer_ndv_estimate(-1.0).is_err());
}

#[tokio::test]
async fn only_the_requested_columns_are_returned_as_complete_blobs() {
    let directory = tempfile::tempdir().unwrap();
    let io = local_file_io(directory.path());
    let path = local_path(directory.path(), "statistics.puffin");
    write_statistics(
        &io,
        &path,
        9,
        vec![
            SketchSpec::column(1, [1, 2]).over_fields(&[1, 2]),
            SketchSpec::column(1, [1, 2, 3])
                .measured_on(4)
                .without_ndv()
                .with_property("writer", "other"),
            // Never decoded, because nobody asks for it.
            SketchSpec::column(2, [1]).with_body(b"corrupt"),
            SketchSpec::column(3, 0..5),
        ],
    )
    .await;

    let wanted = BTreeSet::from([1, 3]);
    let (blobs, opens) = observing_opens(StatsLoader::load_theta_blobs(&path, &wanted, &io)).await;
    let blobs = blobs.unwrap();
    assert_eq!(opens.of(&path), 1);
    assert_eq!(blobs.keys().copied().collect::<BTreeSet<_>>(), wanted);
    let id = &blobs[&1];
    assert_eq!(id.data(), theta([1, 2, 3]).as_ref());
    assert_eq!((id.snapshot_id(), id.sequence_number()), (4, 4));
    assert_eq!(
        id.properties(),
        &[("writer".to_string(), "other".to_string())].into()
    );
    assert_eq!(blobs[&3].data(), theta(0..5).as_ref());
}

#[tokio::test]
async fn columns_registered_in_one_file_open_it_once() {
    let directory = tempfile::tempdir().unwrap();
    let io = local_file_io(directory.path());
    let older = local_path(directory.path(), "older.puffin");
    let newer = local_path(directory.path(), "newer.puffin");
    let columns = [1, 2, 3].map(|field| SketchSpec::column(field, 0..field));
    let first = write_statistics(&io, &older, 1, columns.into()).await;
    let second = write_statistics(&io, &newer, 2, vec![SketchSpec::column(3, 0..7)]).await;
    let metadata = table_metadata(
        "file:///stats-loader",
        &[schema(&[
            (1, "a", PrimitiveType::Int),
            (2, "b", PrimitiveType::Int),
            (3, "c", PrimitiveType::Int),
        ])],
        &linear(2),
        vec![first, second],
    );
    let sketches = reusable_sketches(
        &metadata,
        2,
        &BTreeSet::from([1, 2, 3]),
        metadata.current_schema(),
        SketchScope::History,
    );
    let (blobs, opens) = observing_opens(StatsLoader::load_registered_blobs(&sketches, &io)).await;
    let blobs = blobs.unwrap();
    assert_eq!((opens.of(&older), opens.of(&newer)), (1, 1));
    assert_eq!(blobs[&1].data(), theta(0..1).as_ref());
    assert_eq!(blobs[&2].data(), theta(0..2).as_ref());
    assert_eq!(blobs[&3].data(), theta(0..7).as_ref());
}

#[tokio::test]
async fn every_failure_names_the_file() {
    let directory = tempfile::tempdir().unwrap();
    let io = local_file_io(directory.path());

    let absent = local_path(directory.path(), "absent.puffin");
    let garbled = local_path(directory.path(), "garbled.puffin");
    std::fs::write(directory.path().join("garbled.puffin"), [0u8; 64]).unwrap();
    let corrupt = local_path(directory.path(), "corrupt.puffin");
    write_statistics(
        &io,
        &corrupt,
        1,
        vec![SketchSpec::column(1, [1]).with_body(b"corrupt")],
    )
    .await;
    let duplicate = local_path(directory.path(), "duplicate.puffin");
    write_statistics(
        &io,
        &duplicate,
        1,
        vec![SketchSpec::column(1, [1]), SketchSpec::column(1, [2])],
    )
    .await;
    let lacking = local_path(directory.path(), "lacking.puffin");
    write_statistics(&io, &lacking, 1, vec![SketchSpec::column(2, [1])]).await;

    for (path, detail) in [
        (absent, ""),
        (garbled, ""),
        (corrupt, "field 1"),
        (duplicate, "duplicate Theta blobs for field 1"),
        (lacking, "no Theta blob for field 1"),
    ] {
        let error = StatsLoader::load_theta_blobs(&path, &BTreeSet::from([1]), &io)
            .await
            .unwrap_err();
        assert!(error.contains(&path), "{error}");
        assert!(error.contains(detail), "{error}");
    }
}
