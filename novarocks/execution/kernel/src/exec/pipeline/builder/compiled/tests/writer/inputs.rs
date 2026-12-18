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

//! Observe the actual connector input after nested validity and required-field checks.

use super::*;

/// A nullable value feeding a NOT NULL connector field is the writer's row
/// obligation: a NULL row refuses the page before the connector writer
/// accepts anything.
#[test]
fn a_null_into_a_not_null_connector_field_is_refused_before_any_page_is_written() {
    let insert = insert(&[(Some(1), "a"), (None, "b")], 1);
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let error = run_insert(&insert, 1, &recorded).expect_err("the NULL row is refused");
    assert!(
        error.detail().contains("Column 'c1'")
            && error
                .detail()
                .contains("is declared as non-nullable but contains null values"),
        "{error}"
    );
    assert!(
        recorded.lock().unwrap().batches.is_empty(),
        "no page reaches the connector writer"
    );
}

// The source owns a legal nullable nested value; the independent Connector
// requirement is enforced by the real writer before a page is appended.
fn nested_insert(child: Option<i64>, source_child_nullable: bool, parent_valid: bool) -> Insert {
    use arrow::array::StructArray;
    use arrow::buffer::NullBuffer;
    use novarocks_physical_plan::{ConstantPool, ConstantPoolId, ConstantPools};
    let source_fields = vec![Field::new("f", DataType::Int64, source_child_nullable)].into();
    let array = StructArray::try_new(
        source_fields,
        vec![Arc::new(Int64Array::from(vec![child]))],
        Some(NullBuffer::from(vec![parent_valid])),
    )
    .unwrap();
    let source = ty(array.data_type().clone(), true);
    let policy =
        novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
            max_rows: 16,
            max_array_nodes: 128,
            max_logical_elements: 1024,
            max_retained_buffer_bytes: 1 << 20,
            max_type_depth: 64,
            max_type_nodes: 4096,
            max_dictionary_depth: 64,
            max_metadata_bytes: 1 << 20,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        });
    let pool = ConstantPool::try_new(
        Arc::new(Field::new("st", source.data_type().clone(), true)),
        source.clone(),
        array.to_data(),
        policy,
        CompilePhase::Validate,
        &FixtureControl,
    )
    .unwrap();
    let id = ConstantPoolId::new(901);
    let mut pools = ConstantPools::empty();
    pools.insert(id, pool).unwrap();
    let target = draft_with_fields(vec![
        Field::new("c1", DataType::Int64, false),
        Field::new(
            "st",
            DataType::Struct(vec![Field::new("f", DataType::Int64, false)].into()),
            true,
        ),
    ]);
    let (plan, receiver) = plan_with_cells(
        [ty(DataType::Int64, false), source],
        vec![[
            crate::exec::operators::family_fixture::constant_sources::i64(1),
            pools.entries()[&id].value(0).unwrap(),
        ]],
        &target,
        pools,
    );
    let mut packages = packages_with_draft(&plan, target);
    Insert {
        writer: compile(packages.remove(&FragmentId::new(1)).unwrap(), 1, false),
        finish: compile(packages.remove(&FragmentId::new(2)).unwrap(), 1, true),
        receiver,
    }
}

fn nested_fixed_insert(child: Option<[u8; 4]>, parent_valid: bool) -> Insert {
    use arrow::array::StructArray;
    use arrow::buffer::NullBuffer;
    use novarocks_physical_plan::{ConstantPool, ConstantPoolId, ConstantPools};
    let source_fields = vec![Field::new("f", DataType::FixedSizeBinary(4), true)].into();
    let array = StructArray::try_new(
        source_fields,
        vec![Arc::new(
            arrow::array::FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [child].into_iter(),
                4,
            )
            .unwrap(),
        )],
        Some(NullBuffer::from(vec![parent_valid])),
    )
    .unwrap();
    let source = ty(array.data_type().clone(), true);
    let policy =
        novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
            max_rows: 16,
            max_array_nodes: 128,
            max_logical_elements: 1024,
            max_retained_buffer_bytes: 1 << 20,
            max_type_depth: 64,
            max_type_nodes: 4096,
            max_dictionary_depth: 64,
            max_metadata_bytes: 1 << 20,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        });
    let pool = ConstantPool::try_new(
        Arc::new(Field::new("st", source.data_type().clone(), true)),
        source.clone(),
        array.to_data(),
        policy,
        CompilePhase::Validate,
        &FixtureControl,
    )
    .unwrap();
    let id = ConstantPoolId::new(901);
    let mut pools = ConstantPools::empty();
    pools.insert(id, pool).unwrap();
    let target = draft_with_storage(
        vec![
            Field::new("c1", DataType::Int64, false),
            Field::new(
                "st",
                DataType::Struct(vec![Field::new("f", DataType::Binary, false)].into()),
                true,
            ),
        ],
        vec![
            None,
            Some(ty(
                DataType::Struct(vec![Field::new("f", DataType::FixedSizeBinary(8), false)].into()),
                true,
            )),
        ],
    );
    let (plan, receiver) = plan_with_cells(
        [ty(DataType::Int64, false), source],
        vec![[
            crate::exec::operators::family_fixture::constant_sources::i64(1),
            pools.entries()[&id].value(0).unwrap(),
        ]],
        &target,
        pools,
    );
    let mut packages = packages_with_draft(&plan, target);
    Insert {
        writer: compile(packages.remove(&FragmentId::new(1)).unwrap(), 1, false),
        finish: compile(packages.remove(&FragmentId::new(2)).unwrap(), 1, true),
        receiver,
    }
}

#[test]
fn licensed_fixed_bytes_reach_the_compiled_connector_input_without_a_width_cast() {
    let insert = nested_fixed_insert(Some([0, 255, 128, 1]), true);
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    run_insert(&insert, 1, &recorded).expect("licensed physical bytes reach canonical W");
    let recorded = recorded.lock().unwrap();
    let nested = recorded.batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .unwrap();
    let bytes = nested
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::BinaryArray>()
        .unwrap();
    assert_eq!(bytes.value(0), &[0, 255, 128, 1]);
    assert_eq!(
        bytes.value_length(0),
        4,
        "storage T width 8 must not NULL, pad or trim input W"
    );
    assert!(!nested.fields()[0].is_nullable());
}

#[test]
fn licensed_fixed_required_null_is_data_before_any_compiled_connector_page() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let insert = nested_fixed_insert(None, true);
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let error = run_insert(&insert, 1, &recorded).expect_err("active required NULL");
    assert_eq!(error.failure_fact().class(), FailureClass::Data);
    assert_eq!(error.failure_fact().reason().code(), 498);
    assert!(error.detail().contains(".f"), "{error}");
    assert!(recorded.lock().unwrap().batches.is_empty());
}

#[test]
fn licensed_fixed_null_parent_builds_legal_compiled_connector_input() {
    let insert = nested_fixed_insert(None, false);
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    run_insert(&insert, 1, &recorded).expect("NULL parent masks required child");
    let recorded = recorded.lock().unwrap();
    let nested = recorded.batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .unwrap();
    assert!(nested.is_null(0));
    assert_eq!(nested.column(0).null_count(), 0);
    assert_eq!(nested.column(0).data_type(), &DataType::Binary);
}

#[test]
fn a_nested_required_null_is_refused_as_data_before_any_page_is_written() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let insert = nested_insert(None, true, true);
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let error = run_insert(&insert, 1, &recorded).expect_err("required nested NULL is refused");
    assert_eq!(error.failure_fact().class(), FailureClass::Data);
    assert_eq!(error.failure_fact().reason().code(), 498);
    assert!(error.detail().contains("Column 'st.f'"), "{error}");
    assert!(error.detail().contains("row=Some(0)"), "{error}");
    assert!(
        recorded.lock().unwrap().batches.is_empty(),
        "no page reaches the Connector writer"
    );
}

#[test]
fn nullable_nested_values_are_written_with_exact_required_target_fields() {
    let insert = nested_insert(Some(7), true, true);
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    run_insert(&insert, 1, &recorded).expect("present child satisfies its target requirement");
    let recorded = recorded.lock().unwrap();
    assert_eq!(
        recorded
            .batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        1
    );
    let batch = recorded
        .batches
        .iter()
        .find(|batch| batch.num_rows() != 0)
        .unwrap();
    let nested = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .unwrap();
    assert!(!nested.fields()[0].is_nullable());
    assert_eq!(
        nested
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        7
    );
}

#[test]
fn exact_nested_required_values_keep_the_same_writer_behavior() {
    let insert = nested_insert(Some(7), false, true);
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    run_insert(&insert, 1, &recorded).expect("an exact required source still writes");
    assert_eq!(
        recorded
            .lock()
            .unwrap()
            .batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        1
    );
}

#[test]
fn a_null_struct_parent_is_written_with_legal_required_child_storage() {
    let insert = nested_insert(None, true, false);
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    run_insert(&insert, 1, &recorded).expect("a null parent masks the required child");
    let recorded = recorded.lock().unwrap();
    let batch = recorded
        .batches
        .iter()
        .find(|batch| batch.num_rows() != 0)
        .unwrap();
    let nested = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .unwrap();
    assert!(nested.is_null(0));
    assert!(!nested.fields()[0].is_nullable());
    assert_eq!(nested.column(0).null_count(), 0);
}
