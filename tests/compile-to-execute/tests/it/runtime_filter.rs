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

//! Follow the SQL-authored shift through its original Project and the
//! separately compiled runtime-filter occurrence on the same Scan.
use crate::compiler_results::compiler_results;
use arrow::datatypes::DataType;
use novarocks_aggregate_functions::AggregateFunctions;
use novarocks_execution::{
    exec::pipeline::builder::run_scan_membership_for_test,
    runtime::function_set::ExecutionFunctionSetBuilder,
};
use novarocks_expression::testkit::HarnessControl;
use novarocks_functions::{FunctionBundleContributor, testkit::installed_bundles};
use novarocks_local_program::ProgramNodeKind;
use novarocks_numeric_functions::NumericFunctions;
use novarocks_scalar_types::CompilePhase;
use std::sync::Arc;

#[test]
fn runtime_scalar_memory_actual_scan_driver_bind_funds_original_shift_key() {
    let functions = installed_bundles(&[&NumericFunctions]);
    let authored = novarocks_sql_testkit::sql_source_with_columns_in(
        functions.clone(),
        "SELECT bitwise_left_shift(v,c) AS r FROM fixture.ndv_null_contract",
        &[("v", DataType::Int64), ("c", DataType::Int32)],
    );
    let mut found = None;
    for (fragment, program) in compiler_results(&authored, &functions) {
        let program = program.unwrap();
        if !program.scan_inputs().is_empty() {
            assert!(found.replace((fragment, Arc::new(program))).is_none());
        }
    }
    let (fragment_id, base) = found.expect("compiled Scan fragment");
    assert_eq!(base.scan_inputs().len(), 1);
    let scan = *base.scan_inputs().keys().next().unwrap();

    let ProgramNodeKind::Project { exprs, .. } =
        base.graph().nodes()[base.graph().root().index()].kind()
    else {
        panic!("actual Project source")
    };
    let [like] = &exprs[..] else {
        panic!("one shift expression")
    };
    let original = base.unit(like.unit).unwrap();
    let original_root = original.root(like.root).unwrap();
    let original_call = &original.calls()[&original_root.use_id];
    assert!(matches!(
        original
            .definitions()
            .node(original_root.definition)
            .unwrap()
            .kind(),
        novarocks_expression::StaticExprKind::BoundCall { .. }
    ));
    let invocation = &original.control_flow().uses()[&original_root.use_id];
    assert_eq!(invocation.arguments.len(), 2);
    for child in &invocation.arguments {
        let child_source = &original.control_flow().uses()[child];
        assert!(
            child_source.arguments.is_empty(),
            "this fixture requires the two original Input children"
        );
        assert!(matches!(
            original
                .definitions()
                .node(child_source.definition)
                .unwrap()
                .kind(),
            novarocks_expression::StaticExprKind::Input
        ));
        let input = original.input(*child).unwrap();
        assert!(Arc::ptr_eq(
            original.scope(input.scope).unwrap().schema(),
            base.graph().nodes()[scan.index()].output_layout().schema()
        ));
    }
    let fragment = &authored.plan().fragments()[&fragment_id];
    let local_project = &base.graph().nodes()[base.graph().root().index()];
    let [source] = local_project.physical_sources() else {
        panic!("the original Project has one physical source");
    };
    let source_project = &fragment.nodes()[&novarocks_physical_plan::NodeId::new(source.get())];
    let novarocks_physical_plan::NodeKind::Project { expressions } = &source_project.kind else {
        panic!("the original Project publishes the shift");
    };
    let [(actual_root, _)] = expressions.as_ref() else {
        panic!("the original Project publishes one expression");
    };
    let actual_root = *actual_root;
    let retained = source_project.expressions.as_ref().unwrap();
    let source_definition = retained.root(actual_root).unwrap().definition;
    assert_eq!(
        original.compiled_definition(source_definition),
        Some(original_root.definition)
    );
    let source_call = retained.definition(source_definition).unwrap();
    assert!(
        matches!(&source_call.kind, novarocks_expression_types::ExprKind::FunctionCall { function, .. }
        if &function.function_id == original_call.call_contract().function_id())
    );
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &HarnessControl,
        CompilePhase::LowerProgram,
    )
    .unwrap();
    let unit = novarocks_expression::compile_expr_set_pure(
        retained,
        novarocks_expression::EvaluationEnvironment {
            constants: authored.plan().constants(),
            parameters: authored.plan().parameters(),
        },
        novarocks_expression::ScopeLayouts {
            ports: original.scopes(),
            all_ports: original.scope(novarocks_expression_types::RootScope::AllPorts),
        },
        novarocks_functions::ConstantValidation::INPUT_DERIVED,
        &functions,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    let actual_call = &unit.calls()[&unit.root(actual_root).unwrap().use_id];
    let novarocks_functions::PreparedPureKernel::Scalar(kernel) = actual_call.prepared() else {
        panic!("actual ScalarV1 source")
    };
    assert!(kernel.invocation_resource_profile().is_some());

    let layout = base.graph().nodes()[scan.index()].output_layout();
    let batch = arrow::record_batch::RecordBatch::try_new(
        layout.schema().clone(),
        vec![
            Arc::new(arrow::array::Int64Array::from(vec![7, 3])) as arrow::array::ArrayRef,
            Arc::new(arrow::array::Int32Array::from(vec![1, 1])),
        ],
    )
    .unwrap();

    let mut worker = ExecutionFunctionSetBuilder::new();
    AggregateFunctions
        .contribute(worker.catalog_builder_mut())
        .unwrap();
    let results = run_scan_membership_for_test(
        base,
        scan,
        unit,
        actual_root,
        batch,
        &[14],
        Arc::new(worker.seal().unwrap()),
    );
    for (chunk, claims) in results {
        assert_eq!(chunk.len(), 1);
        assert_eq!(
            chunk.columns()[0]
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .iter()
                .next(),
            Some(Some(7))
        );
        assert_eq!(claims, 1, "the Scan must claim its source exactly once");
    }
}

/// Install an additional FE-only gate at the checked Scan. Its producer is
/// remote. Only the value predicate should claim a Worker subscription.
fn with_scope_gate(
    package: novarocks_physical_plan::FragmentPackage,
) -> novarocks_physical_plan::FragmentPackage {
    use novarocks_local_compiler::testkit::{ADMISSION, runtime_filter::*, scan::FixtureControl};
    use novarocks_physical_plan::*;
    use std::num::NonZeroU32;
    let mut input = package.into_input();
    let scope_id = RuntimeFilterId::new(34);
    let mut builder = FragmentBuilder::new(PROBE);
    add_scan(&mut builder, Distribution::Unconstrained);
    builder.attach_runtime_filter(FILTER).unwrap();
    builder.attach_runtime_filter(scope_id).unwrap();
    input.fragment = builder
        .finish_fixture_definition(
            SCAN,
            FragmentSink::Stream { edge: PROBE_EDGE },
            dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let mut gate = input.cuts.runtime_filters[0].clone();
    gate.id = scope_id;
    gate.domain = RuntimeFilterDomain::Membership {
        ty: ValueType::new(DataType::Boolean, false),
        null_semantics: RuntimeFilterNullSemantics::NullSafeEqual,
    };
    gate.consumers[0].binding_id = NonZeroU32::new(40).unwrap();
    let consumer = &mut gate.consumers[0].consumer;
    consumer.endpoint.values = Box::default();
    consumer.target = RuntimeFilterConsumerTarget::RequiredScopeScan;
    input.cuts.runtime_filters = Box::from([input.cuts.runtime_filters[0].clone(), gate]);
    FragmentPackage::try_new(input, ADMISSION, &FixtureControl).unwrap()
}

#[test]
fn partitioned_join_executes_its_remote_scan_filter_with_sparse_unsigned_bindings() {
    use arrow::{array::Int64Array, record_batch::RecordBatch};
    use novarocks_execution::exec::pipeline::builder::run_partitioned_membership_for_test;
    use novarocks_local_compiler::{
        compile_fragment,
        testkit::{
            runtime_filter::{BUILD, JOINER, PROBE, partitioned_packages},
            scan::{FixtureControl, connectors, options},
        },
        validate_fragment_connectors,
    };
    use novarocks_local_program::BindingRequirement;
    use novarocks_plan_codec::{
        physical_package_v2::{
            decode_fragment_package, encode_fragment_package, testkit::decode_limits,
        },
        resource_preflight_v2::FragmentDecodeResourceModel,
    };
    use prost::Message;
    use std::collections::{BTreeMap, BTreeSet};
    let functions = novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue();
    let model = FragmentDecodeResourceModel::try_new(&FixtureControl).unwrap();
    for (producer_id, consumer_id, scope) in [(2, 1, false), (u32::MAX, 1 << 31, true)] {
        let mut programs = BTreeMap::new();
        for (id, package) in partitioned_packages() {
            let package = if id == PROBE && scope {
                Arc::new(with_scope_gate(Arc::unwrap_or_clone(package)))
            } else {
                package
            };
            let mut wire = encode_fragment_package(&package, &FixtureControl).unwrap();
            let filters = &mut wire.cuts.as_mut().unwrap().runtime_filters;
            let expected = if id == PROBE {
                assert_eq!(filters.len(), if scope { 2 } else { 1 });
                assert!(filters.iter().all(|f| f.producer.is_none()));
                assert_eq!(filters[0].consumers[0].binding_id, Some(1));
                filters[0].consumers[0].binding_id = Some(consumer_id);
                vec![consumer_id]
            } else if id == JOINER {
                assert_eq!(filters.len(), 1);
                assert!(filters[0].consumers.is_empty());
                let producer = filters[0].producer.as_mut().unwrap();
                assert_eq!(producer.binding_id, Some(2));
                producer.binding_id = Some(producer_id);
                vec![producer_id]
            } else {
                assert_eq!(id, BUILD);
                assert!(filters.is_empty());
                vec![]
            };
            let decoded = decode_fragment_package(
                &wire.encode_to_vec(),
                &model,
                &decode_limits(),
                &FixtureControl,
            )
            .unwrap();
            let checked =
                validate_fragment_connectors(Arc::new(decoded), &connectors(), &FixtureControl)
                    .unwrap();
            let program = compile_fragment(
                checked,
                &functions,
                options((id == JOINER).then_some(1)),
                &FixtureControl,
            )
            .unwrap();
            let required = program
                .graph()
                .requirements()
                .entries()
                .iter()
                .filter_map(|r| match r {
                    BindingRequirement::RuntimeFilter { binding_id } => Some(binding_id.get()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(required, expected);
            programs.insert(id, Arc::new(program));
        }
        let probe = programs.remove(&PROBE).unwrap();
        let scan = probe.scan_inputs().keys().next().unwrap();
        let schema = probe.graph().nodes()[scan.index()]
            .output_layout()
            .schema()
            .clone();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 20, 7, 20, 9])),
                Arc::new(Int64Array::from(vec![10, 200, 70, 201, 90])),
            ],
        )
        .unwrap();
        let mut worker = ExecutionFunctionSetBuilder::new();
        AggregateFunctions
            .contribute(worker.catalog_builder_mut())
            .unwrap();
        let run = run_partitioned_membership_for_test(
            programs.remove(&BUILD).unwrap(),
            probe,
            programs.remove(&JOINER).unwrap(),
            batch,
            producer_id,
            consumer_id,
            Arc::new(worker.seal().unwrap()),
        );
        assert_eq!(run.published, BTreeSet::from([7, 8, 20]));
        assert_eq!(run.records, ["published"]);
        assert_eq!(joined_rows(&run.chunks), [(7, 70), (20, 200), (20, 201)]);
    }
}

fn joined_rows(chunks: &[novarocks_execution::exec::chunk::Chunk]) -> Vec<(i64, i64)> {
    let mut rows = Vec::new();
    for chunk in chunks {
        let column = |ordinal: usize| {
            chunk.columns()[ordinal]
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
        };
        for row in 0..chunk.len() {
            rows.push((column(0).value(row), column(1).value(row)));
        }
    }
    rows.sort_unstable();
    rows
}

/// Both keys are BIGINT, so reading the first key on both sides still joins
/// correctly. The published set and the scan's row counts tell them apart.
#[test]
fn the_second_equality_key_filters_by_its_own_columns() {
    use arrow::{array::Int64Array, record_batch::RecordBatch};
    use novarocks_execution::exec::pipeline::builder::run_partitioned_membership_for_test;
    use novarocks_local_compiler::{
        compile_fragment,
        testkit::{
            runtime_filter::{BUILD, JOINER, PROBE, partitioned_packages_on_second_key},
            scan::{FixtureControl, connectors, options},
        },
        validate_fragment_connectors,
    };
    use std::collections::{BTreeMap, BTreeSet};

    let functions = novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue();
    let mut programs = partitioned_packages_on_second_key()
        .into_iter()
        .map(|(id, package)| {
            let checked =
                validate_fragment_connectors(package, &connectors(), &FixtureControl).unwrap();
            let program = compile_fragment(
                checked,
                &functions,
                options((id == JOINER).then_some(1)),
                &FixtureControl,
            )
            .unwrap();
            (id, Arc::new(program))
        })
        .collect::<BTreeMap<_, _>>();
    let probe = programs.remove(&PROBE).unwrap();
    let scan = probe.scan_inputs().keys().next().unwrap();
    let schema = probe.graph().nodes()[scan.index()]
        .output_layout()
        .schema()
        .clone();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 1, 2])),
            Arc::new(Int64Array::from(vec![7, 19, 7, 30, 30])),
        ],
    )
    .unwrap();
    let mut worker = ExecutionFunctionSetBuilder::new();
    AggregateFunctions
        .contribute(worker.catalog_builder_mut())
        .unwrap();
    let run = run_partitioned_membership_for_test(
        programs.remove(&BUILD).unwrap(),
        probe,
        programs.remove(&JOINER).unwrap(),
        batch,
        2,
        1,
        Arc::new(worker.seal().unwrap()),
    );
    assert_eq!(run.published, BTreeSet::from([7, 19]));
    assert_eq!(run.filtered, [(5, 3)]);
    assert_eq!(joined_rows(&run.chunks), [(1, 7), (2, 19)]);
}
