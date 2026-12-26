// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Direct SystemRelation compilation and private Sort construction checks.

use super::*;
use crate::runtime::layout_probe::LayoutProbe;
use arrow::{
    array::{Array, ListArray, StringArray, UInt32Array},
    datatypes::{DataType, Field},
};
use novarocks_local_program_testkit::system_relation::{compile_list, list_package};

use std::{error::Error, sync::Arc};

fn cause_chain(error: &(dyn Error + 'static)) -> String {
    let mut lines = vec![error.to_string()];
    let mut next = error.source();
    while let Some(source) = next {
        lines.push(source.to_string());
        next = source.source();
    }
    lines.join("\ncaused by: ")
}

fn list_program(
    sort: bool,
    filter_project: bool,
    separate_batches: bool,
    nullable_row: bool,
) -> Arc<novarocks_local_program::LocalProgram> {
    compile_list(list_package(
        sort,
        filter_project,
        separate_batches,
        nullable_row,
    ))
}

#[test]
fn system_relation_list_payload_keeps_its_exact_field_through_sort_constructors() {
    use crate::exec::operators::{aggregate_fixture, family_fixture};
    use crate::runtime::runtime_state::RuntimeErrorState;
    for separate_batches in [false, true] {
        for nullable_row in [false, true] {
            let program = list_program(false, false, separate_batches, nullable_row);
            let chunks = family_fixture::run(&program);
            let output = chunks[0].chunk_schema_ref();
            let factory = aggregate_fixture::runtime_construction_factory(
                LayoutProbe::new("system relation original sort constructors"),
                Arc::new(RuntimeErrorState::default()),
            );
            let creation = SortCreation::new(factory.as_ref(), &output);
            let owner = creation.begin(&chunks[0]).unwrap();
            let batch = creation
                .concat(&chunks, owner.as_ref())
                .unwrap_or_else(|error| panic!("original concat: {}", cause_chain(&error)));
            let selected = creation
                .take_batch(
                    &batch,
                    &UInt32Array::from(vec![1_u32, 0]),
                    &chunks[0],
                    owner.as_ref(),
                )
                .unwrap_or_else(|error| panic!("original take: {}", cause_chain(&error)));
            let actual = creation
                .publish(selected, &chunks[0], owner.as_ref())
                .unwrap_or_else(|error| panic!("original publish: {}", cause_chain(&error)));
            assert_eq!(
                actual.record_batch().column(1).data_type(),
                output.slots()[1].data_type()
            );
            assert_sorted_rows(std::slice::from_ref(&actual), nullable_row);
            let arrays = actual
                .record_batch()
                .column(1)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            assert_eq!(arrays.null_count(), usize::from(nullable_row));
            assert_eq!(arrays.values().null_count(), 0);
        }
    }
}

fn assert_sorted_rows(chunks: &[Chunk], nullable_row: bool) {
    let mut rows = Vec::new();
    for chunk in chunks {
        let columns = chunk.columns();
        let names = columns[0].as_any().downcast_ref::<StringArray>().unwrap();
        rows.extend(
            names
                .iter()
                .enumerate()
                .map(|(i, name)| (name, columns[1].is_null(i))),
        );
    }
    assert_eq!(
        rows,
        [
            (Some("state_interval"), nullable_row),
            (Some("state_manual"), false)
        ]
    );
}

#[test]
fn system_relation_list_payload_runs_through_compiled_name_sort() {
    use crate::exec::operators::family_fixture;
    for separate_batches in [false, true] {
        for nullable_row in [false, true] {
            let program = list_program(true, false, separate_batches, nullable_row);
            let chunks = family_fixture::run(&program);
            assert_sorted_rows(&chunks, nullable_row);
        }
    }
}

#[test]
fn system_relation_list_payload_runs_through_filter_project_and_name_sort() {
    use crate::exec::operators::family_fixture;
    for separate_batches in [false, true] {
        for nullable_row in [false, true] {
            let program = list_program(true, true, separate_batches, nullable_row);
            let chunks = family_fixture::run(&program);
            assert_sorted_rows(&chunks, nullable_row);
            for chunk in chunks {
                assert_eq!(
                    chunk.record_batch().column(1).data_type(),
                    &DataType::List(Arc::new(Field::new("item", DataType::Utf8, false)))
                );
            }
        }
    }
}

#[test]
fn sort_carrier_merge_preserves_original_creation_and_cancel_failures() {
    use novarocks_functions::array_projection::{
        ArrayNormalizationStep, merge_execution_carriers_observed,
    };
    let narrow = DataType::List(Arc::new(Field::new("item", DataType::Utf8, false)));
    let wide = DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)));
    for original in [
        ConstructionFailure::MissingOwner,
        ConstructionFailure::Control(novarocks_scalar_types::CompileControlError::Cancelled),
    ] {
        let mut rejected = false;
        let error = merge_execution_carriers_observed::<ConstructionFailure, _>(
            &narrow,
            &wide,
            &mut |step| {
                assert!(!rejected, "no constructor runs after the original refusal");
                if matches!(step, ArrayNormalizationStep::RebuildField { .. }) {
                    rejected = true;
                    return Err(original.clone());
                }
                Ok(())
            },
        )
        .unwrap_err();
        assert!(
            rejected,
            "the field creator must be consulted before allocation"
        );
        assert_eq!(error, original);
    }
    let bad = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
    let error =
        merge_execution_carriers_observed::<ConstructionFailure, _>(&narrow, &bad, &mut |_| Ok(()))
            .unwrap_err();
    let mut source: &dyn Error = &error;
    loop {
        if let Some(original) =
            source.downcast_ref::<novarocks_functions::array_projection::ArrayProjectionFailure>()
        {
            assert!(matches!(
                original,
                novarocks_functions::array_projection::ArrayProjectionFailure::Contract(
                    novarocks_functions::array_projection::ArrayProjectionViolation::ScalarChanged
                )
            ));
            break;
        }
        source = source.source().expect("the original carrier refusal");
    }
}

#[test]
#[allow(
    deprecated,
    reason = "The fixture preserves actual Arrow IPC dictionary descriptors."
)]
fn sort_carrier_merge_keeps_map_union_and_dictionary_parameters() {
    use arrow::datatypes::{UnionFields, UnionMode};
    use novarocks_functions::array_projection::merge_execution_carriers_observed;
    let merge = |a: &DataType, b: &DataType| {
        merge_execution_carriers_observed::<ConstructionFailure, _>(a, b, &mut |_| Ok(()))
            .map(|value| value.into_owned())
    };
    let list = |nullable| DataType::List(Arc::new(Field::new("item", DataType::Utf8, nullable)));
    let map = |key_nullable, value_nullable| {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("key", DataType::Utf8, key_nullable)),
                        Arc::new(Field::new("value", list(value_nullable), value_nullable)),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        )
    };
    assert_eq!(
        merge(&map(false, false), &map(false, true)).unwrap(),
        map(false, true)
    );
    assert!(merge(&map(false, false), &map(true, true)).is_err());
    let union = |id, mode, nullable| {
        DataType::Union(
            UnionFields::try_new(
                [1_i8, id],
                [
                    Arc::new(Field::new("s", DataType::Utf8, nullable)),
                    Arc::new(Field::new("l", list(nullable), nullable)),
                ],
            )
            .unwrap(),
            mode,
        )
    };
    assert_eq!(
        merge(
            &union(3, UnionMode::Dense, false),
            &union(3, UnionMode::Dense, true)
        )
        .unwrap(),
        union(3, UnionMode::Dense, true)
    );
    assert!(
        merge(
            &union(3, UnionMode::Dense, false),
            &union(4, UnionMode::Dense, true)
        )
        .is_err()
    );
    assert!(
        merge(
            &union(3, UnionMode::Dense, false),
            &union(3, UnionMode::Sparse, true)
        )
        .is_err()
    );
    let dictionary = |key, nullable| {
        DataType::Dictionary(
            Box::new(key),
            Box::new(DataType::Struct(
                vec![Arc::new(Field::new("v", DataType::Utf8, nullable))].into(),
            )),
        )
    };
    assert_eq!(
        merge(
            &dictionary(DataType::Int16, false),
            &dictionary(DataType::Int16, true)
        )
        .unwrap(),
        dictionary(DataType::Int16, true)
    );
    assert!(
        merge(
            &dictionary(DataType::Int16, false),
            &dictionary(DataType::Int32, true)
        )
        .is_err()
    );
    let occurrence = |id, nullable| {
        DataType::Struct(
            vec![Arc::new(Field::new_dict(
                "v",
                DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Utf8)),
                nullable,
                id,
                false,
            ))]
            .into(),
        )
    };
    assert_eq!(
        merge(&occurrence(7, false), &occurrence(7, true)).unwrap(),
        occurrence(7, true)
    );
    assert!(merge(&occurrence(7, false), &occurrence(8, true)).is_err());
}

#[test]
fn shared_sort_window_encoding_preserves_float_bits_and_null_peers() {
    use crate::exec::operators::{
        aggregate_fixture,
        family_fixture::{compile, constant_sources as cv, package, run, values},
    };
    use crate::runtime::runtime_state::RuntimeErrorState;
    use novarocks_physical_plan::{ConstantPools, FragmentId, NodeId};
    use novarocks_scalar_types::FunctionValueType;
    use novarocks_value_arrays::ordered::Order;
    let error = Arc::new(RuntimeErrorState::default());
    let factory = aggregate_fixture::runtime_construction_factory(
        LayoutProbe::new("shared ordered key encoder"),
        error.clone(),
    );
    let ty = FunctionValueType::new(DataType::Float64, true);
    let sources = cv::Sources::new();
    let mut builder = cv::FragmentBuilder::new(FragmentId::new(31), &sources);
    let node = NodeId::new(0);
    let nan = f64::from_bits(0x7ff8_0000_0000_0001);
    let other_nan = f64::from_bits(0x7ff8_0000_0000_0002);
    let rows = [
        Some(-0.0),
        Some(0.0),
        Some(nan),
        Some(nan),
        Some(other_nan),
        None,
        None,
    ]
    .map(|v| vec![v.map_or_else(cv::null, |v| cv::f64_bits(v.to_bits()))]);
    values(&mut builder, node, std::slice::from_ref(&ty), &rows);
    let chunks = run(&compile(
        package(builder, node, ConstantPools::empty(), 1),
        1,
    ));
    let source = &chunks[0];
    let output = source.chunk_schema_ref();
    let creation = SortCreation::new(factory.as_ref(), &output);
    let owner = creation.begin(source).unwrap();
    let key = OrderKey::new(
        0,
        &ty,
        Order {
            descending: false,
            nulls_first: true,
        },
        &error,
    )
    .unwrap();
    let array = creation
        .encode_keys(
            &[key],
            source,
            owner.as_ref(),
            &RuntimeKernelControl::new(error),
        )
        .unwrap();
    let encoded = array.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
    assert_eq!(encoded.value(0), encoded.value(1));
    assert_eq!(encoded.value(2), encoded.value(3));
    assert_eq!(encoded.value(2), encoded.value(4));
    assert_eq!(encoded.value(5), encoded.value(6));
    assert_ne!(encoded.value(4), encoded.value(5));
}
