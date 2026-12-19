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
use crate::host_projection_v2::ProjectionFailure;
use arrow::datatypes::Field;
use novarocks_proto::physical_package_v2 as raw;
use novarocks_proto::physical_type_v2 as wire;
use novarocks_proto::plan;
use novarocks_proto::value_type as logical;
use novarocks_scalar_types::CompileCheckpoints;
use novarocks_scalar_types::CompileControlError;
use novarocks_scalar_types::CompilePhase;
use novarocks_scalar_types::PureCompileControl;
use std::sync::Mutex;
use wire::carrier_type_definition::Kind;

pub const SOURCE: usize = 128 * 1024 * 1024;

#[derive(Default)]
pub struct Control {
    pub stop: Option<(usize, CompileControlError)>,
    pub events: Mutex<Vec<u32>>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Decode);
        assert!(units <= 256);
        let mut events = self.events.lock().unwrap();
        let at = events.len();
        if let Some((stop, _)) = self.stop {
            assert!(at <= stop, "callback after refusal");
        }
        events.push(units);
        match self.stop.clone() {
            Some((stop, cause)) if stop == at => Err(cause),
            _ => Ok(()),
        }
    }
}

pub fn trace(c: &Control) -> Vec<u32> {
    c.events.lock().unwrap().clone()
}

pub fn limits() -> PackageTypeProjectionLimits {
    PackageTypeProjectionLimits {
        max_definitions: 20000,
        max_expanded_nodes: 1_000_000,
        max_string_bytes: 64 * 1024 * 1024,
        max_allocation_requests: 500000,
        max_allocation_request_bytes: 512 * 1024 * 1024,
        max_coexisting_source_and_request_bytes: 1024 * 1024 * 1024,
        max_work: usize::MAX / 4,
    }
}

pub fn carrier(id: u32, kind: Kind) -> wire::CarrierTypeDefinition {
    wire::CarrierTypeDefinition {
        id,
        kind: Some(kind),
    }
}

pub fn primitive(id: u32, ty: plan::ArrowPrimitiveType) -> wire::CarrierTypeDefinition {
    carrier(id, Kind::Primitive(ty as i32))
}

pub fn field(id: u32, name: &str, carrier: u32) -> wire::FieldDefinition {
    wire::FieldDefinition {
        id,
        name: name.into(),
        nullable: false,
        carrier_type_id: Some(carrier),
        logical_type_id: None,

        value_binding_id: None,
    }
}

pub fn binding(id: u32) -> raw::ConnectorWriteFieldBinding {
    raw::ConnectorWriteFieldBinding {
        storage_value_type_id: None,
        source_field_id: Some(id),
        field_token: vec![],
        value_type_id: Some(0),
    }
}

pub fn data(ids: impl IntoIterator<Item = u32>) -> raw::FrozenWriterRecipe {
    raw::FrozenWriterRecipe {
        input: Some(raw::ConnectorWriteInputShape {
            kind: Some(raw::connector_write_input_shape::Kind::Data(
                raw::ConnectorWriteDataInput {
                    fields: ids.into_iter().map(binding).collect(),
                },
            )),
        }),
        ..Default::default()
    }
}

// This receiving fixture tests Source shape/attribute laws, not a compiled
// writer recipe. Its execution Int64 channel is independently authored; source
// attributes never become the declaration for that channel.
pub fn execution_scalar() -> wire::TypeTable {
    use novarocks_proto::value_type as logical;
    wire::TypeTable {
        carriers: vec![primitive(0, plan::ArrowPrimitiveType::Int64)],
        fields: vec![],
        value_types: vec![wire::ValueTypeDefinition {
            id: 0,
            carrier_type_id: Some(0),
            logical_type_id: Some(0),
        }],
        logical_types: vec![logical::LogicalTypeDefinition {
            id: Some(0),
            nullable: false,
            kind: Some(logical::logical_type_definition::Kind::Scalar(
                logical::ScalarValue {
                    kind: logical::ScalarKind::Int64 as i32,
                    ..Default::default()
                },
            )),
        }],
    }
}

pub fn package(table: wire::TypeTable) -> raw::FragmentPackage {
    // The actual fresh source author publishes one independent attributes row
    // for EVERY shape Field, including unreferenced definitions.
    let field_facts = table
        .fields
        .iter()
        .map(|field| wire::SourceArrowFieldFacts {
            field_id: Some(field.id),
            metadata: vec![],
            dictionary_id: None,
            dictionary_is_ordered: None,
        })
        .collect();
    raw::FragmentPackage {
        types: Some(execution_scalar()),
        source_fields: Some(wire::SourceFieldTable {
            shape: Some(table),
            field_facts,
        }),
        writes: vec![data([u32::MAX])],
        ..Default::default()
    }
}

pub fn shape_mut(p: &mut raw::FragmentPackage) -> &mut wire::TypeTable {
    p.source_fields.as_mut().unwrap().shape.as_mut().unwrap()
}

pub fn shape(p: &raw::FragmentPackage) -> &wire::TypeTable {
    p.source_fields.as_ref().unwrap().shape.as_ref().unwrap()
}

pub fn wide(n: usize) -> raw::FragmentPackage {
    let mut p = package(wire::TypeTable {
        logical_types: Vec::new(),
        carriers: vec![
            primitive(0, plan::ArrowPrimitiveType::Int64),
            carrier(
                u32::MAX,
                Kind::StructType(wire::StructFields {
                    field_ids: (0..n as u32).collect(),
                }),
            ),
        ],
        fields: (0..n as u32)
            .map(|n| field(n, &format!("c{n}"), 0))
            .chain([field(u32::MAX, "root", u32::MAX)])
            .collect(),
        value_types: vec![],
    });
    shape_mut(&mut p).fields.last_mut().unwrap().name = "根\0schema".into();
    p
}

pub fn run(
    package: &raw::FragmentPackage,
    caps: PackageTypeProjectionLimits,
    pending: usize,
    c: &Control,
) -> Result<(DecodedTypeTable, PackageTypeProjectionFacts), TypeCodecError> {
    let mut work = CompileCheckpoints::try_new(c, CompilePhase::Decode)?;
    for _ in 0..pending {
        work.step()?;
    }
    let mut last = None;
    let result = decode_package_type_table_observed(
        package,
        SOURCE,
        caps,
        &mut |facts| {
            last = Some(*facts);
            Ok(())
        },
        &mut work,
    );
    if matches!(&result, Err(TypeCodecError::Control(_))) {
        return result.map(|table| (table, last.unwrap()));
    }
    work.finish()?;
    result.map(|table| (table, last.expect("actual receiving admission facts")))
}

#[derive(Debug, Eq, PartialEq)]
pub struct HostRefusal(pub u32);

pub struct RecordingScope {
    pub calls: usize,
    pub ran: usize,
    pub refuse: bool,
    pub facts: Option<PackageTypeProjectionFacts>,
    pub execution_facts: Option<PackageTypeProjectionFacts>,
    pub entry_events: usize,
}
impl PackageTypeMaterializationScope for RecordingScope {
    type HostError = HostRefusal;
    fn materialize_namespace<C, B>(
        &mut self,
        namespace: TypeMaterializationNamespace,
        facts: &PackageTypeProjectionFacts,
        body: B,
    ) -> Result<DecodedTypeTable, crate::host_projection_v2::ProjectionFailure<C, HostRefusal>>
    where
        C: From<TypeCodecError>,
        B: FnOnce() -> Result<DecodedTypeTable, C>,
    {
        // This receiver fixture targets the original Source field tail. The
        // independent execution namespace is covered by whole-package tests.
        if namespace == TypeMaterializationNamespace::ExecutionPhysical {
            self.execution_facts = Some(*facts);
            body().map_err(crate::host_projection_v2::ProjectionFailure::Codec)
        } else {
            PackageTypeMaterializationScope::materialize(self, facts, body)
        }
    }
    fn materialize<C, B>(
        &mut self,
        facts: &PackageTypeProjectionFacts,
        body: B,
    ) -> Result<DecodedTypeTable, crate::host_projection_v2::ProjectionFailure<C, HostRefusal>>
    where
        C: From<TypeCodecError>,
        B: FnOnce() -> Result<DecodedTypeTable, C>,
    {
        self.calls += 1;
        self.facts = Some(*facts);
        if self.refuse {
            return Err(crate::host_projection_v2::ProjectionFailure::Host(
                HostRefusal(73),
            ));
        }
        self.ran += 1;
        body().map_err(crate::host_projection_v2::ProjectionFailure::Codec)
    }
}

pub fn scope(refuse: bool) -> RecordingScope {
    RecordingScope {
        calls: 0,
        ran: 0,
        refuse,
        facts: None,
        execution_facts: None,
        entry_events: 0,
    }
}

pub fn run_host(
    package: &raw::FragmentPackage,
    caps: PackageTypeProjectionLimits,
    c: &Control,
    host: &mut RecordingScope,
) -> Result<
    DecodedTypeTable,
    crate::host_projection_v2::ProjectionFailure<TypeCodecError, HostRefusal>,
> {
    use crate::host_projection_v2::ProjectionFailure;
    let mut work = CompileCheckpoints::try_new(c, CompilePhase::Decode)?;
    let mut entry_events = 0;
    let result = decode_package_type_table_with_host_observed(
        package,
        SOURCE,
        caps,
        &mut |_| {
            entry_events = trace(c).len();
            Ok(())
        },
        &mut work,
        host,
    );
    host.entry_events = entry_events;
    if matches!(
        &result,
        Err(ProjectionFailure::Host(_) | ProjectionFailure::Codec(TypeCodecError::Control(_)))
    ) {
        return result;
    }
    work.finish()?;
    result
}
