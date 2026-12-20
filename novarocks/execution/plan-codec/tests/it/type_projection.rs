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

use arrow::datatypes::{DataType, Field};
use novarocks_plan_codec::host_projection_v2::{AdmissionRefusal, ProjectionFailure};
use novarocks_plan_codec::physical_type_v2::{
    PackageTypeProjectionLimits, TypeCodecError, TypeProjectionLimits, decode_type_table,
    encode_borrowed_type_table_writer_sources_in,
    encode_borrowed_type_table_writer_sources_with_host_in,
};
use novarocks_plan_codec_testkit::Control;
use novarocks_plan_codec_testkit::types::{limits, value};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, FunctionValueType, ValueLogicalType,
};
use std::convert::Infallible;
use std::sync::Arc;

#[test]
fn sql_dependency_type_host_abort_all_original_control_checkpoints_preserve_first_cause() {
    let v = value();
    let values = [(0, &v)];
    // Explicit finite fixture source envelope, not the actual retained total.
    // It includes Arrow Field/metadata backing omitted by the old inline-only invoice.
    let source = 64 * 1024;
    let success = Control::new(None);
    let mut work = CompileCheckpoints::try_new(&success, CompilePhase::Encode).unwrap();
    let _ = encode_borrowed_type_table_writer_sources_with_host_in(
        &values,
        &[],
        &[],
        source,
        limits(),
        &mut |_| -> Result<(), AdmissionRefusal<Infallible>> { Ok(()) },
        &mut work,
    )
    .unwrap();
    let checkpoints = success.checkpoint_count();
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        // The parent's original entry is checked before the encoder can borrow work.
        for at in 2..=checkpoints {
            let control = Control::new(Some((at, cause.clone())));
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
            let error = encode_borrowed_type_table_writer_sources_with_host_in(
                &values,
                &[],
                &[],
                source,
                limits(),
                &mut |_| -> Result<(), AdmissionRefusal<Infallible>> { Ok(()) },
                &mut work,
            )
            .err()
            .unwrap();
            assert!(
                matches!(error,ProjectionFailure::Codec(TypeCodecError::Control(actual)) if actual==cause)
            );
            assert_eq!(control.checkpoint_count(), at);
        }
    }
}

#[test]
#[allow(deprecated)]
fn all_definition_source_borrowed_type_encoder_keeps_nested_connector_and_nominal_identity() {
    // Connector attributes and dictionary descriptors use SourceFieldTable.
    // Their exact original (-37, ordered=true) source round-trip is covered by
    // type_projection::source_fields::original_nested_connector_source_attributes_and_dictionary_identity.
    let dictionary = Arc::new(Field::new("dictionary", DataType::Utf8, false));
    let nested = Arc::new(Field::new(
        "nested",
        DataType::List(Arc::new(Field::new("", DataType::Utf8, true))),
        true,
    ));
    let root = Arc::new(Field::new(
        "original_root",
        DataType::Struct(vec![dictionary.clone(), nested].into()),
        false,
    ));
    let physical = FunctionValueType::new(root.data_type().clone(), false);
    let nominal = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::LargeInt,
    )
    .unwrap();
    let values = [(5, &physical), (900, &nominal)];
    let fields = [(17, &root), (9, &dictionary)];
    let limits = PackageTypeProjectionLimits {
        max_definitions: 64,
        max_expanded_nodes: 128,
        max_string_bytes: 65536,
        max_allocation_requests: 16384,
        max_allocation_request_bytes: 16 * 1024 * 1024,
        max_coexisting_source_and_request_bytes: 32 * 1024 * 1024,
        max_work: 128 * 1024 * 1024,
    };
    let mut work =
        CompileCheckpoints::try_new(&super::fixtures::Uninterrupted, CompilePhase::Encode).unwrap();
    let mut last_admission = None;
    let encoded = encode_borrowed_type_table_writer_sources_in(
        &values,
        &fields,
        &[],
        64 * 1024,
        limits,
        &mut |facts| {
            last_admission = Some(*facts);
            Ok(())
        },
        &mut work,
    )
    .unwrap_or_else(|error| {
        panic!("borrowed type projection failed: {error:?}; last admission: {last_admission:?}")
    });
    work.finish().unwrap();
    let facts = last_admission.expect("original encoder must admit its completed projection");
    // The old >64 count included retired inline source descriptors. Keep
    // the real recursive expansion and the same numeric receiving ceiling.
    assert!(facts.expanded_node_count > values.len() + fields.len());
    assert!(facts.expanded_node_count <= limits.max_expanded_nodes);
    let decoded = decode_type_table(
        encoded.as_wire(),
        TypeProjectionLimits {
            max_definitions: 1024,
            max_expanded_nodes: 4096,
            max_string_bytes: 65536,
        },
        &super::fixtures::Uninterrupted,
    )
    .unwrap();
    assert_eq!(decoded.value_type(5).unwrap(), &physical);
    assert_eq!(decoded.value_type(900).unwrap(), &nominal);
    assert!(novarocks_scalar_types::arrow_fields_exact(
        &root,
        decoded.field(17).unwrap()
    ));
    assert!(novarocks_scalar_types::arrow_fields_exact(
        &dictionary,
        decoded.field(9).unwrap()
    ));
    assert_eq!(decoded.field(9).unwrap().dict_id(), None);
    assert_eq!(decoded.field(9).unwrap().dict_is_ordered(), None);
    assert!(decoded.field(17).unwrap().metadata().as_arc().is_none());
    assert!(decoded.field(9).unwrap().metadata().as_arc().is_none());
    assert_eq!(
        decoded.value_type(900).unwrap().logical_type(),
        ValueLogicalType::LargeInt
    );
    assert!(!decoded.field(17).unwrap().is_nullable());
    let DataType::Struct(children) = decoded.field(17).unwrap().data_type() else {
        panic!("Struct")
    };
    assert_eq!(children[0].name(), "dictionary");
    assert!(!children[0].is_nullable());
    assert_eq!(children[1].name(), "nested");
    assert!(children[1].is_nullable());
}

mod depth_profile;
mod fields;
mod receiver;
mod source_fields;
mod sources;
mod table;
mod typed_binding;
