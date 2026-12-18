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

//! Count structural items directly as the system snapshot batch count changes.

use super::super::*;
use crate::{
    FragmentBuilder, FragmentId, FragmentSink, NodeId, PipelineDopDomain, SystemRelationData,
    ValueOrigin,
};
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use std::sync::Arc;
fn snapshot(batches: Arc<[RecordBatch]>) -> Fragment {
    let fields = Arc::from([Arc::new(Field::new("value", DataType::Int64, false))]);
    let node = NodeId::new(0);
    let mut b = FragmentBuilder::new(FragmentId::new(0));
    let value = b
        .add_value(
            ValueType::new(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    b.add_system_relation(
        node,
        Box::from([value]),
        fields,
        SystemRelationData::Batches {
            batches,
            storage: novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        },
    )
    .unwrap();
    b.finish_fixture_definition(
        node,
        FragmentSink::Noop,
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        },
        crate::StagePlacementPolicy::Singleton,
    )
    .unwrap()
}
#[test]
fn batch_count_is_a_data_fact_not_a_structural_item() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let single = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(0..10000))],
    )
    .unwrap();
    let split = (0..10000)
        .map(|i| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![i]))]).unwrap()
        })
        .collect::<Vec<_>>();
    let one = snapshot(Arc::from([single]));
    let many = snapshot(Arc::from(split));
    let mut errors = ValidationContext::new();
    let a = fragment_usage(&one, &mut errors);
    let b = fragment_usage(&many, &mut errors);
    assert_eq!((a.items, a.bytes), (b.items, b.bytes));
    for (fragment, count) in [(&one, 1), (&many, 10000)] {
        let crate::NodeKind::SystemRelation { data, .. } = &fragment.nodes()[&NodeId::new(0)].kind
        else {
            unreachable!()
        };
        let facts = data.resource_facts().unwrap();
        assert_eq!(facts.batches, count);
        assert_eq!(facts.rows, 10000);
        assert!(facts.retained_bytes >= 10000 * 8);
    }
}
