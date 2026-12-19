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

use super::super::*;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
#[test]
fn shared_struct_has_its_ordinary_level_and_map_scaffold_is_occurrence_local() {
    let table = wire::TypeTable {
        carriers: vec![
            wire::CarrierTypeDefinition {
                id: 0,
                kind: Some(Kind::Primitive(plan::ArrowPrimitiveType::Int64 as i32)),
            },
            wire::CarrierTypeDefinition {
                id: 1,
                kind: Some(Kind::StructType(wire::StructFields {
                    field_ids: vec![0, 1],
                })),
            },
            wire::CarrierTypeDefinition {
                id: 2,
                kind: Some(Kind::Map(wire::MapField {
                    entries_field_id: Some(2),
                    ordered: false,
                })),
            },
            wire::CarrierTypeDefinition {
                id: 3,
                kind: Some(Kind::StructType(wire::StructFields { field_ids: vec![2] })),
            },
        ],
        fields: (0..3)
            .map(|id| wire::FieldDefinition {
                id,
                carrier_type_id: Some(if id == 2 { 1 } else { 0 }),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let index = Index {
        table: &table,
        carriers: table.carriers.iter().map(|v| (v.id, v)).collect(),
        fields: table.fields.iter().map(|v| (v.id, v)).collect(),
    };
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Decode).unwrap();
    let (_, _, _, summaries) = topology::<Infallible>(
        &index,
        &table,
        TypeProjectionLimits {
            max_definitions: 100,
            max_expanded_nodes: 100,
            max_string_bytes: 100,
        },
        &mut work,
        &mut None,
    )
    .unwrap();
    assert_eq!(summaries[&Node::Carrier(1)].logical_depth, 2);
    assert_eq!(summaries[&Node::Carrier(2)].logical_depth, 2);
    assert_eq!(summaries[&Node::Carrier(3)].logical_depth, 3);
    assert_eq!(summaries[&Node::Carrier(2)].nodes, 4);
    assert_eq!(summaries[&Node::Carrier(3)].nodes, 4);
}
