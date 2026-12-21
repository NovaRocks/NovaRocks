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

//! Check the expanded schema budget independently of carrier validation.

use super::*;
use crate::testkit::{
    OriginalControl,
    layout::{complete, typed_fixture, value},
};
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::ValueKind;

#[test]
fn rejects_unbounded_expanded_schema_profile() {
    let mut item = value(ValueKind::String, true);
    let mut carrier = DataType::Utf8;
    for _ in 1..MAX_SLOT_METADATA_DEPTH {
        item = value(ValueKind::List(item), true);
        carrier = DataType::List(Arc::new(Field::new("item", carrier, true)));
    }
    let count = MAX_SLOT_METADATA_NODES / MAX_SLOT_METADATA_DEPTH + 1;
    let binding = complete(item, &carrier);
    let roots = vec![(binding, None); count];
    let slots: Arc<[SlotId]> = Arc::from(
        (0..count)
            .map(|i| SlotId::new(i as u32))
            .collect::<Vec<_>>(),
    );
    let control = OriginalControl::default();
    let schema = Arc::new(Schema::new(
        (0..count)
            .map(|i| Field::new(format!("v{i}"), carrier.clone(), true))
            .collect::<Vec<_>>(),
    ));
    let result = typed_fixture(schema, slots, roots, &control);
    assert!(matches!(
        result,
        Err(LayoutCompileError::Layout(
            LayoutError::TooManyMetadataNodes
        ))
    ));
}
