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

use bytes::Bytes;
use orc_rust::reader::metadata::read_metadata;

use super::*;

#[test]
fn root_ordinals_are_not_type_ids_or_decoder_slots() {
    let mut input = Bytes::from_static(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/writer-corpus/orc/orders.orc"
    )));
    let file = read_metadata(&mut input).unwrap();
    let (roots, slots) = project(file.root_data_type(), &[1, 4, 5], vec![2, 1, 2]).unwrap();
    assert_eq!(slots, [1, 0, 1]);
    let ids: Vec<_> = roots
        .children()
        .iter()
        .map(|col| col.data_type().column_index())
        .collect();
    assert_eq!(ids, [4, 5]);
    assert!(roots.contains_column_index(0));
    assert!(!roots.contains_column_index(3));

    let (roots, slots) = project(file.root_data_type(), &[1, 4, 5], vec![2, 0]).unwrap();
    assert_eq!(slots, [1, 0]);
    assert!(roots.contains_column_index(2));
    assert!(roots.contains_column_index(3));
    assert!(!roots.contains_column_index(4));
}

#[test]
fn ambiguity_only_affects_the_requested_name() {
    let fields = ["x".into(), "X".into(), "x".into()];
    let names = |name: &str| FileProjection::RootNames(vec![name.to_owned()]);
    assert_eq!(resolve(&fields, names("X")).unwrap(), [1]);
    assert_eq!(
        resolve(&fields, names("x")).unwrap_err().kind(),
        FileErrorKind::Invalid
    );
}
