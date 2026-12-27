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

//! Inspect canonical row bytes, allocation charges and checkpoints inside recursive key encoding.

use super::{ArrayRef, BinaryArray, LargeBinaryArray, encode_group_key_row};
use crate::{
    exec::{
        chunk::typed_fixture,
        pipeline::{
            operator::{
                InputConstructionOwner, input_construction::try_runtime_input_construction_factory,
            },
            pipeline::representation_construction_profile,
        },
    },
    runtime::{layout_probe::LayoutProbe, runtime_state::RuntimeErrorState},
};
use arrow::datatypes::Schema;
use std::sync::Arc;

mod control;
mod failures;
mod nested_bytes;
mod round_trip;

pub(super) fn construction_owner(site: &str) -> Box<dyn InputConstructionOwner> {
    let factory = try_runtime_input_construction_factory(
        representation_construction_profile().unwrap(),
        LayoutProbe::new(site),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let declaration = typed_fixture::layout(Arc::new(Schema::empty()), &[], &[]);
    let schema = factory.create_compiled_chunk_schema(&declaration).unwrap();
    factory.begin_typed_construction(&schema).unwrap()
}

#[test]
fn encode_group_key_row_accepts_binary_arrays() {
    let binary: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(b"abc".as_slice()),
        None,
        Some(b"abc\0".as_slice()),
    ]));
    assert!(encode_group_key_row(&binary, 0).unwrap().is_some());
    assert_eq!(encode_group_key_row(&binary, 1).unwrap(), None);
    assert!(encode_group_key_row(&binary, 2).unwrap().is_some());

    let large_binary: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
        Some(b"abc".as_slice()),
        None,
        Some(b"def".as_slice()),
    ]));
    assert!(encode_group_key_row(&large_binary, 0).unwrap().is_some());
    assert_eq!(encode_group_key_row(&large_binary, 1).unwrap(), None);
    assert!(encode_group_key_row(&large_binary, 2).unwrap().is_some());
}
