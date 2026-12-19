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
use novarocks_proto::physical_type_v2 as wire;
use novarocks_proto::value_type as logical;
use novarocks_scalar_types::CompileControlError;
use novarocks_scalar_types::CompilePhase;
use novarocks_scalar_types::PureCompileControl;
use std::sync::Mutex;
use wire::carrier_type_definition::Kind;

#[derive(Default)]
pub struct Control {
    pub fail: Option<(usize, CompileControlError)>,
    pub events: Mutex<Vec<(CompilePhase, u32)>>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut events = self.events.lock().unwrap();
        events.push((phase, units));
        if let Some((at, error)) = self.fail.clone()
            && at == events.len()
        {
            return Err(error);
        }
        Ok(())
    }
}

pub fn limits() -> TypeProjectionLimits {
    TypeProjectionLimits {
        max_definitions: 100_000,
        max_expanded_nodes: 100_000,
        max_string_bytes: 100_000,
    }
}

pub fn c(id: u32, kind: Kind) -> wire::CarrierTypeDefinition {
    wire::CarrierTypeDefinition {
        id,
        kind: Some(kind),
    }
}

pub fn f(id: u32, carrier: u32) -> wire::FieldDefinition {
    wire::FieldDefinition {
        id,
        name: "x".into(),
        nullable: true,
        carrier_type_id: Some(carrier),
        logical_type_id: None,

        value_binding_id: None,
    }
}

pub fn v(id: u32, carrier: u32) -> wire::ValueTypeDefinition {
    wire::ValueTypeDefinition {
        id,
        carrier_type_id: Some(carrier),
        logical_type_id: None,
    }
}

pub fn scalar_semantic(id: u32, kind: logical::ScalarKind) -> logical::LogicalTypeDefinition {
    logical::LogicalTypeDefinition {
        id: Some(id),
        nullable: true,
        kind: Some(logical::logical_type_definition::Kind::Scalar(
            logical::ScalarValue {
                kind: kind as i32,
                ..Default::default()
            },
        )),
    }
}

pub fn list_semantic(id: u32, item: u32) -> logical::LogicalTypeDefinition {
    logical::LogicalTypeDefinition {
        id: Some(id),
        nullable: true,
        kind: Some(logical::logical_type_definition::Kind::ListItemTypeId(item)),
    }
}

pub fn sparse_list() -> wire::TypeTable {
    // Four explicit namespaces deliberately reuse zero and MAX.
    let mut item = f(0, 0);
    item.name = "item".into();
    item.logical_type_id = Some(0);
    let mut root = v(u32::MAX, u32::MAX);
    root.logical_type_id = Some(u32::MAX);
    wire::TypeTable {
        logical_types: vec![
            scalar_semantic(0, logical::ScalarKind::Int32),
            list_semantic(u32::MAX, 0),
        ],
        carriers: vec![c(u32::MAX, Kind::ListFieldId(0)), c(0, Kind::Primitive(5))],
        fields: vec![item],
        value_types: vec![root],
    }
}
