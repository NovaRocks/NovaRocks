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

use arrow_schema::DataType;
use novarocks_physical_plan::testkit::borrowed_package::{
    BorrowedControl, CAUSES, construct, every_prefix, finished, parameter_input, snapshots,
};
use novarocks_physical_plan::testkit::package::{
    Control, assert_no_constant_package_equal, package_admission, package_input, parameter_unit,
};
use novarocks_physical_plan::testkit::plan::{literal_fragment, ty};
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, ControlOwnedResourceFacts,
    ControlResourceCounter, EvaluationDemand, SemanticParameterError, SemanticParameterId,
    SemanticParameterKey, SemanticParameterRef, SemanticParameterValue, SemanticParameters,
};
use std::collections::BTreeMap;
use std::sync::Arc;

#[test]
fn borrowed_complete_package_keeps_source_and_leaves_success_tail_to_decode_caller() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let input = parameter_input(1, &mut fixture_constants);
    let c = BorrowedControl::new(None);
    let mut w = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
    let package =
        FragmentPackage::try_new_in(input.clone(), package_admission(), &mut |_| Ok(()), &mut w)
            .unwrap();
    assert_no_constant_package_equal(
        &package,
        &FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap(),
    );
    assert_eq!(
        package.fragment().call_requests(),
        input.fragment.call_requests()
    );
    assert_eq!(
        parameter_unit(package.fragment()).requests(),
        parameter_unit(&input.fragment).requests()
    );
    assert!(Arc::ptr_eq(
        package.fragment().nodes()[&package.fragment().root()]
            .expressions
            .as_ref()
            .unwrap(),
        input.fragment.nodes()[&input.fragment.root()]
            .expressions
            .as_ref()
            .unwrap(),
    ));
    let before = c.trace();
    w.finish().unwrap();
    assert_eq!(&c.trace()[..before.len()], before);
    assert_eq!(
        c.trace().len(),
        before.len() + 1,
        "only explicit caller finish adds the tail"
    );
    every_prefix(&input, Ok(()));
}

#[test]
fn input_derived_package_keeps_original_unit_and_parameter_membership() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let input = parameter_input(1, &mut constants);
    let limits = package_admission().plan_limits;
    let original = FragmentPackage::try_new_input_derived(input.clone(), limits, &Control).unwrap();
    let node = input.fragment.root();

    let control = BorrowedControl::new(None);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    let package = FragmentPackage::try_new_input_derived_in(
        input.clone(),
        limits,
        package_admission().source_retained_bytes,
        &mut |_| Ok(()),
        &mut work,
    )
    .unwrap();
    assert_no_constant_package_equal(&package, &original);
    assert!(Arc::ptr_eq(
        input.fragment.nodes()[&node].expressions.as_ref().unwrap(),
        package.fragment().nodes()[&node]
            .expressions
            .as_ref()
            .unwrap(),
    ));
    work.finish().unwrap();

    let mut missing = input;
    missing.parameters = SemanticParameters::try_new([]).unwrap();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    assert!(matches!(
        FragmentPackage::try_new_input_derived_in(
            missing,
            limits,
            package_admission().source_retained_bytes,
            &mut |_| Ok(()),
            &mut work,
        ),
        Err(FragmentPackageError::Parameter(
            SemanticParameterError::MissingId(_)
        ))
    ));
}

#[test]
fn borrowed_complete_package_parameters_keep_missing_wrong_key_unused_and_sparse_intrinsics() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let input = parameter_input(1, &mut fixture_constants);
    let r = SemanticParameterRef {
        id: SemanticParameterId::new(u32::MAX),
        expected_key: SemanticParameterKey::TimeZone,
    };
    let mut missing = input.clone();
    missing.parameters = SemanticParameters::try_new([]).unwrap();
    every_prefix(
        &missing,
        Err(FragmentPackageError::Parameter(
            SemanticParameterError::MissingId(r.id),
        )),
    );
    let mut wrong = input.clone();
    wrong.parameters = SemanticParameters::try_new([(
        r.id,
        SemanticParameterValue::StatementStartUtc(
            novarocks_scalar_types::StatementStartUtc::try_new(0, 0).unwrap(),
        ),
    )])
    .unwrap();
    every_prefix(
        &wrong,
        Err(FragmentPackageError::Parameter(
            SemanticParameterError::KeyMismatch(r),
        )),
    );
    let mut unused = input.clone();
    unused.parameters = SemanticParameters::try_new([
        (
            r.id,
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("Asia/Shanghai").unwrap(),
            ),
        ),
        (
            SemanticParameterId::new(0),
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
            ),
        ),
    ])
    .unwrap();
    every_prefix(&unused, Err(FragmentPackageError::UnusedParameters));
}

#[test]
fn borrowed_package_parameter_projection_has_independent_vec_tree_and_unique_box_oracle() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    for repetitions in [1_u32, 3] {
        let input = parameter_input(repetitions, &mut fixture_constants);
        let (facts, _) = snapshots(&input);
        let count = repetitions as usize;
        // Original count walk, collection, then two real projection hooks per reference.
        let tail = &facts[facts.len() - (2 + 2 * count)..];
        // The prepass observes the unit and its claims. The collection walk
        // also checks the one request shared by all roots for a path recipe.
        let count_snapshot = tail[0].0;
        let collection = tail[1].0;
        let layout = Layout::array::<SemanticParameterRef>(count).unwrap();
        assert_eq!(
            collection.allocation_requests_upper_bound
                - count_snapshot.allocation_requests_upper_bound,
            1
        );
        assert_eq!(
            collection.allocation_request_bytes_upper_bound
                - count_snapshot.allocation_request_bytes_upper_bound,
            layout.size()
        );
        assert_eq!(
            collection.cumulative_work_upper_bound - count_snapshot.cumulative_work_upper_bound,
            3 * count + 6 + layout.size() + 32
        );
        // A canonical time-zone key is inline. The unique retained value
        // needs its BTree request, with no separate name backing.
        let mut tree = ControlResourceCounter::default();
        tree.tree::<SemanticParameterId, SemanticParameterValue>(1)
            .unwrap();
        let lookup = tail[2].0;
        let unique = tail[3].0;
        assert_eq!(
            unique.allocation_requests_upper_bound - lookup.allocation_requests_upper_bound,
            tree.facts().allocation_requests_upper_bound
        );
        assert_eq!(
            unique.allocation_request_bytes_upper_bound
                - lookup.allocation_request_bytes_upper_bound,
            tree.facts().allocation_request_bytes_upper_bound
        );
        let mut previous = unique;
        for pair in tail[4..].as_chunks::<2>().0 {
            assert_eq!(
                pair[0].0.allocation_requests_upper_bound,
                unique.allocation_requests_upper_bound
            );
            assert_eq!(
                pair[1].0.allocation_request_bytes_upper_bound,
                unique.allocation_request_bytes_upper_bound
            );
            assert_eq!(
                pair[1].0, pair[0].0,
                "duplicate captured value adds no clone or insertion"
            );
            assert_eq!(
                pair[0].0.cumulative_work_upper_bound - previous.cumulative_work_upper_bound,
                2 * ControlResourceCounter::lookup_work(1).unwrap()
            );
            previous = pair[1].0;
        }
        every_prefix(&input, Ok(()));
    }
}

#[test]
fn borrowed_package_known_parameter_allocations_refuse_before_actual_late_control_callback() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let input = parameter_input(3, &mut fixture_constants);
    let (baseline, trace) = snapshots(&input);
    let tail = baseline.len() - 8;
    // Actual collection Vec gate and first unique value clone/tree gate.
    for target in [tail + 1, tail + 3] {
        for axis in 0..2 {
            let facts = baseline[target].0;
            let bound = if axis == 0 {
                facts.allocation_requests_upper_bound - 1
            } else {
                facts.allocation_request_bytes_upper_bound - 1
            };
            for cause in CAUSES {
                let c = BorrowedControl::new(Some((baseline[target].1, cause)));
                let mut w = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
                let mut index = 0;
                let result = FragmentPackage::try_new_in(
                    input.clone(),
                    package_admission(),
                    &mut |f| {
                        let current = index;
                        index += 1;
                        let amount = if axis == 0 {
                            f.allocation_requests_upper_bound
                        } else {
                            f.allocation_request_bytes_upper_bound
                        };
                        if amount > bound {
                            assert_eq!(
                                current, target,
                                "first real numerical refusal belongs to this gate"
                            );
                            return Err(CompileControlError::ResourceExhausted);
                        }
                        Ok(())
                    },
                    &mut w,
                );
                assert_eq!(
                    finished(w, result).unwrap_err(),
                    FragmentPackageError::Control(CompileControlError::ResourceExhausted)
                );
                assert_eq!(c.trace(), trace[..baseline[target].1]);
            }
        }
    }
}

use arrow_array::ArrayRef;
use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_schema::Field;
use std::alloc::Layout;
fn original_pool(array: ArrayRef) -> novarocks_physical_plan::ConstantPool {
    let value_type = ty(array.data_type().clone(), false);
    novarocks_physical_plan::ConstantPool::try_new(
        Arc::new(value_type.try_to_field("selected").unwrap()),
        value_type,
        array.to_data(),
        novarocks_physical_plan::testkit::constant_fixture::policy(),
        CompilePhase::Validate,
        &Control,
    )
    .unwrap()
}
fn collection_fragment(
    constants: &[UnpivotConstant],
    ty: &novarocks_physical_plan::FunctionValueType,
    _fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> (Fragment, ValueId) {
    let mut builder =
        novarocks_physical_plan::FragmentBuilder::new(novarocks_physical_plan::FragmentId::new(91));
    let empty = novarocks_physical_plan::NodeId::new(u32::MAX);
    let project = novarocks_physical_plan::NodeId::new(0);
    let unpivot = novarocks_physical_plan::NodeId::new(901);
    let integer = novarocks_physical_plan::FunctionValueType::new(DataType::Int64, false);
    let source_value = builder
        .add_value(
            integer.clone(),
            novarocks_physical_plan::ValueOrigin::NodeOutput {
                node: empty,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .add_values(empty, Box::default(), Box::from([source_value]))
        .unwrap();
    let expression = builder
        .define(
            project,
            integer.clone(),
            novarocks_expression_types::ExprKind::input(source_value),
        )
        .unwrap();
    let root = builder.root_definition(
        project,
        expression,
        EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let input = builder
        .add_value(
            integer.clone(),
            novarocks_physical_plan::ValueOrigin::Expr {
                node: project,
                root,
            },
        )
        .unwrap();
    builder
        .add_project(
            project,
            empty,
            Box::from([(root, input)]),
            Box::from([input]),
        )
        .unwrap();
    let value = builder
        .add_value(
            integer,
            novarocks_physical_plan::ValueOrigin::NodeOutput {
                node: unpivot,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let literal = builder
        .add_value(
            ty.clone(),
            novarocks_physical_plan::ValueOrigin::NodeOutput {
                node: unpivot,
                output_ordinal: 1,
            },
        )
        .unwrap();
    builder
        .add_row_rewriting(
            unpivot,
            project,
            Some(&BTreeMap::new()),
            Box::from([value, literal]),
            novarocks_physical_plan::NodeKind::Unpivot {
                spec: novarocks_physical_plan::UnpivotSpec {
                    passthrough: Box::default(),
                    value_output: value,
                    literal_outputs: Box::from([literal]),
                    mappings: constants
                        .iter()
                        .cloned()
                        .map(|constant| novarocks_physical_plan::UnpivotValueMapping {
                            input,
                            constants: Box::from([constant]),
                        })
                        .collect(),
                    max_output_rows: 1024,
                    max_output_bytes: 1 << 20,
                },
            },
        )
        .unwrap();
    novarocks_physical_plan::testkit::unit_fixture::seal_pure_unit(&mut builder, project);
    let fragment = builder
        .finish_structure(
            unpivot,
            novarocks_physical_plan::FragmentSink::Noop,
            novarocks_physical_plan::PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            PlanLimits::FROZEN,
            &Control,
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    (fragment, literal)
}

#[test]
fn borrowed_complete_list_and_map_packages_keep_resource_stage_on_original_decode_scope() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let mut list = ListBuilder::new(Int32Builder::new()).with_field(Arc::new(Field::new(
        "item",
        DataType::Int32,
        false,
    )));
    for row in [[8, 9], [2, 3]] {
        for item in row {
            list.values().append_value(item);
        }
        list.append(true);
    }
    let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new())
        .with_keys_field(Arc::new(Field::new("key", DataType::Utf8, false)))
        .with_values_field(Arc::new(Field::new("value", DataType::Utf8, false)));
    for row in [
        [("a", "unused"), ("b", "unused")],
        [("a", "λ\0"), ("z", "tail")],
    ] {
        for (key, value) in row {
            map.keys().append_value(key);
            map.values().append_value(value);
        }
        map.append(true).unwrap();
    }
    for (pool_id, backing, is_map) in [
        (0, original_pool(Arc::new(list.finish())), false),
        (u32::MAX, original_pool(Arc::new(map.finish())), true),
    ] {
        let address = novarocks_physical_plan::ConstantReference {
            pool: novarocks_physical_plan::ConstantPoolId::new(pool_id),
            ordinal: 1,
        };
        let constant = if is_map {
            UnpivotConstant::Utf8Map(address)
        } else {
            UnpivotConstant::Int32List(address)
        };
        let (fragment, _) = collection_fragment(
            std::slice::from_ref(&constant),
            backing.value_type(),
            &mut fixture_constants,
        );
        let mut input = package_input(fragment, &mut fixture_constants);
        input
            .constants
            .insert(address.pool, backing.clone())
            .unwrap();
        let plain = FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap();
        let actual = construct(&input, &BorrowedControl::new(None)).unwrap();
        assert_eq!(actual.fragment().nodes(), plain.fragment().nodes());
        assert_eq!(
            actual.constants().entries()[&address.pool].backing_identity(),
            backing.backing_identity()
        );
        every_prefix(&input, Ok(()));
    }
}

#[test]
fn borrowed_result_package_counts_both_original_type_walks_in_existing_decode_scope() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let id = FragmentId::new(981);
    let (fragment, value) =
        literal_fragment(id, FragmentSink::Result, false, &mut fixture_constants);
    let mut input = package_input(fragment.clone(), &mut fixture_constants);
    input.result = Some(ResultPort {
        fragment: id,
        output: fragment.nodes()[&fragment.root()].output.clone(),
        fields: Box::from([ResultField {
            domain: novarocks_physical_plan::ResultValueDomain::Plain,
            name: "actual_result".into(),
            alias: None,
            value,
            ty: fragment.values()[&value].ty.clone(),
        }]),
    });
    assert_no_constant_package_equal(
        &construct(&input, &BorrowedControl::new(None)).unwrap(),
        &FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap(),
    );
    let measure = |input: &FragmentPackageInput| {
        let control = BorrowedControl::new(None);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let mut last = ControlOwnedResourceFacts::default();
        let result = FragmentPackage::try_new_in(
            input.clone(),
            package_admission(),
            &mut |facts| {
                last = *facts;
                Ok(())
            },
            &mut work,
        );
        (last, finished(work, result))
    };
    let (with_type, accepted) = measure(&input);
    assert!(accepted.is_ok());
    let mut no_port = input.clone();
    no_port.result = None;
    let (without_type, missing) = measure(&no_port);
    assert!(matches!(missing, Err(FragmentPackageError::Structure(_))));
    // Both borrowed walks observe the added result type in the caller scope.
    assert_eq!(
        with_type.allocation_requests_upper_bound,
        without_type.allocation_requests_upper_bound,
    );
    assert_eq!(
        with_type.allocation_request_bytes_upper_bound,
        without_type.allocation_request_bytes_upper_bound,
    );
    assert!(with_type.cumulative_work_upper_bound - without_type.cumulative_work_upper_bound >= 2);
    every_prefix(&input, Ok(()));
}
