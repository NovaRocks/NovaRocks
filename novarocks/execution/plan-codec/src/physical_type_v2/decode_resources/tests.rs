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

//! Observe the charges for decoded carriers and metadata.

use super::*;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::sync::Mutex;

fn unlimited() -> PackageTypeProjectionLimits {
    PackageTypeProjectionLimits {
        max_definitions: usize::MAX,
        max_expanded_nodes: usize::MAX,
        max_string_bytes: usize::MAX,
        max_allocation_requests: usize::MAX,
        max_allocation_request_bytes: usize::MAX,
        max_coexisting_source_and_request_bytes: usize::MAX,
        max_work: usize::MAX,
    }
}
fn model() -> TypeDecodeModel {
    TypeDecodeModel::new::<u64>(&wire::TypeTable::default(), 0).unwrap()
}
fn facts(model: &TypeDecodeModel) -> PackageTypeProjectionFacts {
    model.facts(unlimited()).unwrap()
}
fn field() -> wire::FieldDefinition {
    wire::FieldDefinition {
        id: u32::MAX,
        name: "名\0".into(),
        nullable: true,
        carrier_type_id: Some(0),

        logical_type_id: None,
        value_binding_id: None,
    }
}
// This is the actual independently authored SourceArrowFieldFacts payload,
// not a retired execution FieldDefinition annotation.
fn source_metadata() -> Vec<plan::ArrowFieldMetadataEntry> {
    vec![plan::ArrowFieldMetadataEntry {
        key: "é".into(),
        value: "中国\0".into(),
    }]
}
#[test]
fn wide_empty_metadata_uses_actual_records_per_field() {
    let field = field();
    let mut actual =
        TypeDecodeModel::new::<u64>(&wire::TypeTable::default(), 2 * 1024 * 1024).unwrap();
    let before = facts(&actual);
    for _ in 0..400 {
        actual.field(&field).unwrap();
    }
    let observed = facts(&actual);
    // Original source traversal/coexistence remains. Each empty fresh
    // HashMap contributes constant work and no hash backing allocation.
    assert!(observed.cumulative_work_upper_bound < 2_000_000_000);
    assert_eq!(
        observed.allocation_requests_upper_bound - before.allocation_requests_upper_bound,
        400
    );
    assert_eq!(
        observed.allocation_request_bytes_upper_bound - before.allocation_request_bytes_upper_bound,
        400 * field.name.len()
    );
    let mut boundary = unlimited();
    boundary.max_work = observed.cumulative_work_upper_bound;
    assert!(actual.facts(boundary).is_ok());
    boundary.max_work -= 1;
    assert!(matches!(
        actual.facts(boundary),
        Err(CompileControlError::ResourceExhausted)
    ));
    assert_eq!(
        observed.coexisting_source_and_request_bytes_upper_bound
            - before.coexisting_source_and_request_bytes_upper_bound,
        400 * field.name.len()
    );
}

#[test]
fn scoped_physical_classification_keeps_the_same_original_total_and_temporary_remainder() {
    let source = field();
    let table = wire::TypeTable {
        fields: vec![source.clone()],
        ..Default::default()
    };
    let kind = Kind::StructType(wire::StructFields {
        field_ids: vec![source.id],
    });
    let metadata = source_metadata();
    let mut original = TypeDecodeModel::new::<u64>(&table, 4096).unwrap();
    let mut scoped = TypeDecodeModel::new::<u64>(&table, 4096).unwrap();
    scoped.enable_entity_scopes().unwrap();
    for model in [&mut original, &mut scoped] {
        model.carrier(&kind).unwrap();
        model.field_header(&source).unwrap();
        model.field_metadata(&metadata).unwrap();
        for entry in &metadata {
            model.entry(entry).unwrap();
        }
        model.expanded(3, 2).unwrap();
    }
    assert_eq!(
        facts(&original),
        facts(&scoped),
        "classification does not create a second numerical model or alter any original axis"
    );
    assert_eq!(
        scoped.entity_bytes(),
        TypeDecodeModel::carrier_entity_upper(&kind, 0).unwrap()
            + TypeDecodeModel::field_entity_upper(&source, &metadata, 2).unwrap()
    );
    assert_eq!(original.entity_bytes(), 0);
    assert!(
        scoped.entity_bytes() < facts(&scoped).allocation_request_bytes_upper_bound,
        "table/index/validation/constructor scratch remains separate from reachable backing"
    );
}

#[test]
fn original_map_scratch_and_field_arc_layouts_are_prefunded_once() {
    let table = wire::TypeTable {
        logical_types: Vec::new(),
        carriers: vec![wire::CarrierTypeDefinition {
            id: 0,
            kind: Some(Kind::Primitive(5)),
        }],
        fields: vec![field()],
        value_types: vec![wire::ValueTypeDefinition {
            id: u32::MAX,
            carrier_type_id: Some(0),

            logical_type_id: None,
        }],
    };
    let original = TypeDecodeModel::new::<u64>(&table, 4096).unwrap();
    let actual = facts(&original);
    assert_eq!(actual.definition_count, 3);
    // C/F/V/Vguard use 1 entry each; summary/active use 2 each. Active
    // false overwrites are work only, with no remove/rebuild requests.
    // The materialized Field namespace also owns one Vec, its copy,
    // and the final Arc slice of the real metadata origin loans.
    type Loan =
        novarocks_scalar_types::owned_resources::metadata_materialization::MetadataFieldLoan;
    assert_eq!(actual.allocation_requests_upper_bound, 8 + 1 + 1 + 3 + 1);
    let trees = size_of::<(u32, super::super::Materialized<DataType>)>()
        + size_of::<(u32, super::super::Materialized<Arc<Field>>)>()
        + size_of::<(u32, FunctionValueType)>()
        + size_of::<(u32, ())>()
        + 2 * size_of::<(Node, u64)>()
        + 2 * size_of::<(Node, bool)>();
    let expected = trees + 2 * size_of::<Node>() + size_of::<Field>() + 3 * size_of::<Loan>() + 128;
    assert_eq!(actual.allocation_request_bytes_upper_bound, expected);
    assert_eq!(
        actual.coexisting_source_and_request_bytes_upper_bound,
        4096 + expected
    );
    assert_eq!(actual.string_bytes, 0);
    assert_eq!(actual.expanded_node_count, 0);
}

#[test]
fn carrier_owned_requests_keep_empty_payloads_and_union_records_separate_from_dictionary_boxes() {
    let mut actual = model();
    let baseline = facts(&actual);
    actual
        .carrier(&Kind::StructType(wire::StructFields { field_ids: vec![] }))
        .unwrap();
    let empty = facts(&actual);
    assert_eq!(
        empty.allocation_requests_upper_bound - baseline.allocation_requests_upper_bound,
        0
    );
    assert_eq!(
        empty.allocation_request_bytes_upper_bound - baseline.allocation_request_bytes_upper_bound,
        0
    );
    let union = Kind::UnionType(wire::UnionFields {
        mode: 1,
        fields: (0..3)
            .map(|id| wire::UnionField {
                type_id: id,
                field_id: Some(u32::MAX),
            })
            .collect(),
    });
    actual.carrier(&union).unwrap();
    let union_facts = facts(&actual);
    // Two input sequences, one pair sequence and the final shared slice.
    assert_eq!(
        union_facts.allocation_requests_upper_bound - empty.allocation_requests_upper_bound,
        4
    );
    let expected =
        3 * size_of::<i8>() + 3 * size_of::<Arc<Field>>() + 6 * size_of::<(i8, Arc<Field>)>();
    assert_eq!(
        union_facts.allocation_request_bytes_upper_bound
            - empty.allocation_request_bytes_upper_bound,
        expected
    );
    // The source grammar author supplies all own/recursive Dictionary
    // boxes once, including C roots and subsequent F/V clone occurrences.
    actual.expanded(11, 6).unwrap();
    let boxed = facts(&actual);
    assert_eq!(boxed.expanded_node_count, 11);
    assert_eq!(
        boxed.allocation_requests_upper_bound - union_facts.allocation_requests_upper_bound,
        6
    );
    assert_eq!(
        boxed.allocation_request_bytes_upper_bound
            - union_facts.allocation_request_bytes_upper_bound,
        6 * size_of::<DataType>()
    );
}

#[test]
fn actual_utf8_metadata_and_timezone_byte_requests_have_independent_extents() {
    let mut actual = model();
    let initial = facts(&actual);
    let field = field();
    actual.field(&field).unwrap();
    actual.field_metadata(&source_metadata()).unwrap();
    actual.entry(&source_metadata()[0]).unwrap();
    let current = facts(&actual);
    let records =
        2 * size_of::<(String, String)>() + size_of::<std::collections::BTreeMap<String, String>>();
    assert_eq!(current.string_bytes, 4 + 2 + 7);
    assert_eq!(
        current.allocation_requests_upper_bound - initial.allocation_requests_upper_bound,
        6
    );
    assert_eq!(
        current.allocation_request_bytes_upper_bound - initial.allocation_request_bytes_upper_bound,
        4 + 2 + 7 + records
    );
    let timestamp = Kind::Timestamp(plan::ArrowTimestampType {
        unit: 1,
        timezone: Some(String::new()),
    });
    actual.carrier(&timestamp).unwrap();
    let with_zone = facts(&actual);
    assert_eq!(with_zone.string_bytes, current.string_bytes);
    assert_eq!(
        with_zone.allocation_requests_upper_bound - current.allocation_requests_upper_bound,
        0
    );
    assert_eq!(
        with_zone.allocation_request_bytes_upper_bound
            - current.allocation_request_bytes_upper_bound,
        0
    );
}

#[test]
fn topology_validation_counts_work_without_allocating_traversal_backing() {
    let mut actual = model();
    let initial = facts(&actual);
    for occurrences in [1, 321, 4161] {
        actual.validation(occurrences).unwrap();
        let checked = facts(&actual);
        assert_eq!(
            checked.allocation_requests_upper_bound,
            initial.allocation_requests_upper_bound
        );
        assert_eq!(
            checked.allocation_request_bytes_upper_bound,
            initial.allocation_request_bytes_upper_bound
        );
        assert!(checked.cumulative_work_upper_bound > initial.cumulative_work_upper_bound);
    }
    assert!(matches!(
        actual.validation(usize::MAX),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
}

#[test]
fn graph_replacement_uses_one_union_invoice_and_writer_visit_is_a_distinct_contribution() {
    let mut actual = TypeDecodeModel::new::<u64>(&wire::TypeTable::default(), 1000).unwrap();
    let base = facts(&actual);
    let first = PackageTypeGraphFacts {
        definition_count: 0,
        allocation_requests_upper_bound: 3,
        request_bytes_upper_bound: 80,
        coexistence_bytes_upper_bound: 1104,
        cumulative_work_upper_bound: 700,
        ..Default::default()
    };
    actual.graph(first).unwrap();
    let merged = facts(&actual);
    assert_eq!(
        merged.allocation_requests_upper_bound,
        base.allocation_requests_upper_bound + 3
    );
    assert_eq!(
        merged.allocation_request_bytes_upper_bound,
        base.allocation_request_bytes_upper_bound + 80
    );
    assert_eq!(
        merged.coexisting_source_and_request_bytes_upper_bound,
        base.allocation_request_bytes_upper_bound + 1104
    );
    assert_eq!(
        merged.cumulative_work_upper_bound,
        base.cumulative_work_upper_bound + 700
    );
    actual
        .graph(PackageTypeGraphFacts {
            cumulative_work_upper_bound: 900,
            ..first
        })
        .unwrap();
    assert_eq!(
        facts(&actual).cumulative_work_upper_bound,
        base.cumulative_work_upper_bound + 900
    );
    let before = facts(&actual);
    // Even no Writer fields can coexist with empty recipes/schema headers.
    actual.writer_roots(0, 0, 1024).unwrap();
    let after = facts(&actual);
    assert!(after.cumulative_work_upper_bound >= before.cumulative_work_upper_bound + 1024);
    assert_eq!(
        after.allocation_requests_upper_bound,
        before.allocation_requests_upper_bound
    );
    assert_eq!(
        after.allocation_request_bytes_upper_bound,
        before.allocation_request_bytes_upper_bound
    );
}

#[test]
fn every_projection_axis_accepts_exact_and_refuses_one_under_without_callbacks() {
    let mut actual = TypeDecodeModel::new::<u64>(
        &wire::TypeTable {
            fields: vec![field()],
            ..Default::default()
        },
        4096,
    )
    .unwrap();
    actual.field(&field()).unwrap();
    actual.field_metadata(&source_metadata()).unwrap();
    actual.entry(&source_metadata()[0]).unwrap();
    actual.expanded(3, 2).unwrap();
    let f = facts(&actual);
    let exact = PackageTypeProjectionLimits {
        max_definitions: f.definition_count,
        max_expanded_nodes: f.expanded_node_count,
        max_string_bytes: f.string_bytes,
        max_allocation_requests: f.allocation_requests_upper_bound,
        max_allocation_request_bytes: f.allocation_request_bytes_upper_bound,
        max_coexisting_source_and_request_bytes: f.coexisting_source_and_request_bytes_upper_bound,
        max_work: f.cumulative_work_upper_bound,
    };
    assert_eq!(actual.facts(exact).unwrap(), f);
    for axis in 0..7 {
        let mut under = exact;
        match axis {
            0 => under.max_definitions -= 1,
            1 => under.max_expanded_nodes -= 1,
            2 => under.max_string_bytes -= 1,
            3 => under.max_allocation_requests -= 1,
            4 => under.max_allocation_request_bytes -= 1,
            5 => under.max_coexisting_source_and_request_bytes -= 1,
            6 => under.max_work -= 1,
            _ => unreachable!(),
        }
        assert_eq!(
            actual.facts(under),
            Err(CompileControlError::ResourceExhausted)
        );
    }
}

struct LateControl {
    cause: CompileControlError,
    events: Mutex<Vec<u32>>,
}
impl PureCompileControl for LateControl {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut events = self.events.lock().unwrap();
        assert!(events.len() < 2, "callback after first refusal");
        let at = events.len();
        events.push(units);
        if at == 1 {
            Err(self.cause.clone())
        } else {
            Ok(())
        }
    }
}
#[test]
fn pure_known_resource_gate_wins_over_pending_255_next_control() {
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = LateControl {
            cause,
            events: Mutex::new(vec![]),
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        for _ in 0..255 {
            work.step().unwrap();
        }
        let actual = model();
        let mut limit = unlimited();
        limit.max_allocation_requests = facts(&actual).allocation_requests_upper_bound - 1;
        let outcome = (|| -> Result<(), CompileControlError> {
            actual.facts(limit)?;
            work.step()?;
            work.finish()
        })();
        assert_eq!(outcome, Err(CompileControlError::ResourceExhausted));
        assert_eq!(*control.events.lock().unwrap(), [0]);
    }
    assert!(matches!(
        array::<DataType>(usize::MAX),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
    assert!(matches!(
        hash_error(hashmap::HashMapResourceError::SourceModel("drift")),
        E::ResourceSource("drift")
    ));
    assert!(matches!(
        tree_error(btree::BTreeResourceError::Arithmetic("overflow")),
        E::Control(CompileControlError::ResourceExhausted)
    ));
}

mod materialized_metadata;
