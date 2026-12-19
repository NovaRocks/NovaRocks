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
use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use novarocks_proto::physical_type_v2 as wire;
use novarocks_scalar_types::CompileCheckpoints;
use novarocks_scalar_types::CompileControlError;
use novarocks_scalar_types::CompilePhase;
use novarocks_scalar_types::FunctionValueType;
use novarocks_scalar_types::PureCompileControl;
use novarocks_scalar_types::ValueField;
use novarocks_scalar_types::ValueKind;
use novarocks_scalar_types::ValueLayout;
use novarocks_scalar_types::ValueLogicalType;
use novarocks_scalar_types::ValueSchemaCreation;
use novarocks_scalar_types::ValueTypeRef;
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::alloc::Layout;

pub struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

pub fn limits() -> PackageTypeProjectionLimits {
    PackageTypeProjectionLimits {
        max_definitions: 32,
        max_expanded_nodes: 256,
        max_string_bytes: 4096,
        max_allocation_requests: 10000,
        max_allocation_request_bytes: 1024 * 1024,
        max_coexisting_source_and_request_bytes: 2 * 1024 * 1024,
        max_work: 4 * 1024 * 1024,
    }
}

pub fn table() -> wire::SourceFieldTable {
    wire::SourceFieldTable {
        shape: Some(wire::TypeTable {
            carriers: vec![wire::CarrierTypeDefinition {
                id: u32::MAX,
                kind: Some(wire::carrier_type_definition::Kind::Primitive(
                    novarocks_proto::arrow_type::ArrowPrimitiveType::Utf8 as i32,
                )),
            }],
            fields: vec![wire::FieldDefinition {
                id: 0,
                name: String::from("source"),
                nullable: true,
                carrier_type_id: Some(u32::MAX),
                logical_type_id: None,
                value_binding_id: None,
            }],
            value_types: vec![],
            logical_types: vec![],
        }),
        field_facts: vec![wire::SourceArrowFieldFacts {
            field_id: Some(0),
            metadata: vec![novarocks_proto::arrow_type::ArrowFieldMetadataEntry {
                key: String::from("nr.logical_type"),
                value: String::from("unknown-provider-attribute"),
            }],
            dictionary_id: None,
            dictionary_is_ordered: None,
        }],
    }
}

// This fixture owns fresh public Vec/String backing. Their actual capacities
// form the original input union; metadata visible length is never an invoice.
pub fn source_bytes(table: &wire::SourceFieldTable) -> usize {
    let shape = table.shape.as_ref().unwrap();
    std::mem::size_of_val(table)
        + std::mem::size_of_val(shape)
        + shape.carriers.capacity() * std::mem::size_of::<wire::CarrierTypeDefinition>()
        + shape.fields.capacity() * std::mem::size_of::<wire::FieldDefinition>()
        + shape
            .fields
            .iter()
            .map(|f| f.name.capacity())
            .sum::<usize>()
        + shape.value_types.capacity() * std::mem::size_of::<wire::ValueTypeDefinition>()
        + shape.logical_types.capacity()
            * std::mem::size_of::<novarocks_proto::value_type::LogicalTypeDefinition>()
        + shape
            .carriers
            .iter()
            .map(|carrier| match &carrier.kind {
                Some(wire::carrier_type_definition::Kind::StructType(fields)) => {
                    fields.field_ids.capacity() * std::mem::size_of::<u32>()
                }
                Some(wire::carrier_type_definition::Kind::UnionType(fields)) => {
                    fields.fields.capacity() * std::mem::size_of::<wire::UnionField>()
                }
                Some(wire::carrier_type_definition::Kind::Timestamp(timestamp)) => {
                    timestamp.timezone.as_ref().map_or(0, String::capacity)
                }
                _ => 0,
            })
            .sum::<usize>()
        + table.field_facts.capacity() * std::mem::size_of::<wire::SourceArrowFieldFacts>()
        + table
            .field_facts
            .iter()
            .map(|f| {
                f.metadata.capacity()
                    * std::mem::size_of::<novarocks_proto::arrow_type::ArrowFieldMetadataEntry>()
                    + f.metadata
                        .iter()
                        .map(|e| e.key.capacity() + e.value.capacity())
                        .sum::<usize>()
            })
            .sum::<usize>()
}

pub fn decode(
    table: &wire::SourceFieldTable,
) -> Result<DecodedSourceFieldTable, ProjectionFailure<TypeCodecError, &'static str>> {
    decode_with_limits(table, limits())
}

pub fn decode_with_limits(
    table: &wire::SourceFieldTable,
    profile: PackageTypeProjectionLimits,
) -> Result<DecodedSourceFieldTable, ProjectionFailure<TypeCodecError, &'static str>> {
    let mut request = |_: Layout| Ok(());
    let mut opaque = |_: usize| Ok(());
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Decode).unwrap();
    decode_source_field_table_with_creator(
        table,
        source_bytes(table),
        profile,
        &mut creation,
        &mut work,
    )
}

pub fn associated_value() -> FunctionValueType {
    use novarocks_scalar_types::{ValueField, ValueKind, ValueLayout, ValueTypeRef};
    let storage = ValueTypeStorageLifetime::pure();
    let child = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Json),
        false,
        storage.clone(),
    )
    .unwrap();
    let value = ValueTypeRef::try_new(
        ValueKind::Struct(
            vec![ValueField::new("payload", child, storage.clone())].into_boxed_slice(),
        ),
        true,
        storage.clone(),
    )
    .unwrap();
    let layout = ValueLayout::try_new(
        &DataType::Struct(vec![Field::new("payload", DataType::LargeBinary, false)].into()),
        storage,
    )
    .unwrap();
    FunctionValueType::try_from_value(value, layout).unwrap()
}
