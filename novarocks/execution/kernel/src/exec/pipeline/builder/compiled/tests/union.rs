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

//! Inspect the builder's factory identities and pipeline order before execution.
use std::sync::Arc;

use super::super::family_fixture::{
    cell, compile,
    constant_sources::{FragmentBuilder, Sources},
    int64, int64_rows, package, pipeline_ends, run, run_measured, values,
};
use super::super::runtime_filter_fixture::{rebuild, with_kind};
use super::assemble;
use crate::exec::operators::{ResultSinkBuffer, ResultSinkFactory};
use crate::exec::pipeline::executor::prepare_compiled_program_pipeline_execution;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::io::NoopTaskEventSink;
use crate::runtime::task::{ExecutionFailure, TaskCancelDetail};
use novarocks_local_program::{LocalProgram, ProgramNodeKind};
use novarocks_physical_plan::{
    ConstantPools, Distribution, FragmentId, NodeId, NodeKind, RequiredInputs, SetOperationKind,
    ValueId, ValueOrigin,
};

const DEEP_LAYERS: u32 = 127;
const EXTRA_UNION: u32 = u32::MAX;

pub(super) fn leaf(builder: &mut FragmentBuilder, node: u32, number: i64) -> (NodeId, ValueId) {
    let node = NodeId::new(node);
    let value = values(builder, node, &[int64(false)], &[vec![cell(Some(number))]])[0];
    (node, value)
}

pub(super) fn binary(
    builder: &mut FragmentBuilder,
    id: u32,
    kind: SetOperationKind,
    left: (NodeId, ValueId),
    right: (NodeId, ValueId),
) -> (NodeId, ValueId) {
    let node = NodeId::new(id);
    let output = builder
        .add_value(
            int64(false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .add_row_consuming(
            node,
            Box::from([left.0, right.0]),
            RequiredInputs::Singleton,
            Distribution::Singleton,
            Box::from([output]),
            NodeKind::SetOp {
                kind,
                input_mappings: Box::from([Box::from([left.1]), Box::from([right.1])]),
            },
        )
        .unwrap();
    (node, output)
}

fn nested_union(layers: u32) -> Arc<LocalProgram> {
    compile_nested(layers, false)
}

fn compile_nested(layers: u32, extra_branch: bool) -> Arc<LocalProgram> {
    let sources = Sources::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(41), &sources);
    let mut root = leaf(&mut builder, 0, 0);
    for i in 1..=layers {
        let right = leaf(&mut builder, 2 * i - 1, i64::from(i % 7));
        let right = if extra_branch && i == 2 {
            let other = leaf(&mut builder, EXTRA_UNION - 1, 8);
            binary(
                &mut builder,
                EXTRA_UNION,
                SetOperationKind::UnionAll,
                right,
                other,
            )
        } else {
            right
        };
        root = binary(&mut builder, 2 * i, SetOperationKind::UnionAll, root, right);
    }
    compile(package(builder, root.0, ConstantPools::empty(), 1), 1)
}

fn on_small_stack(f: impl FnOnce() + Send) {
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn_scoped(scope, f)
            .unwrap()
            .join()
            .unwrap();
    });
}

#[test]
fn each_branch_of_a_union_hands_its_rows_to_the_union_source() {
    let (chunks, operators) = run_measured(&nested_union(1));
    assert_eq!(chunks.iter().map(|chunk| chunk.len()).sum::<usize>(), 2);
    assert_eq!(
        pipeline_ends(&operators),
        [(2, false, 2), (2, true, 1), (2, true, 1)]
    );
}

#[test]
fn nested_union_preserves_branch_order_origins_drivers_and_duplicate_rows() {
    let layers = DEEP_LAYERS;
    let program = nested_union(layers);
    let weak = Arc::downgrade(&program);
    on_small_stack(move || {
        let graph = assemble(&program, Default::default(), 1).unwrap();
        let expected_sources = (1..=layers)
            .rev()
            .map(|i| 2 * i)
            .chain([0])
            .chain((1..=layers).map(|i| 2 * i - 1))
            .collect::<Vec<_>>();
        assert_eq!(graph.pipelines.len(), expected_sources.len());
        for (pipeline, source) in graph.pipelines.iter().zip(expected_sources) {
            let root = source == 2 * layers;
            assert_eq!(pipeline.needs_sink, root);
            assert_eq!(pipeline.dop, 1);
            let first = &pipeline.factories[0];
            let profile = first.compiled_operator_profile().unwrap();
            assert_eq!(profile.sources[0].get(), source);
            if source == 0 || source % 2 == 1 {
                assert_eq!(first.measurement_operator_name(), Some("ValuesSource"));
            } else {
                assert!(profile.label.starts_with("UnionAllSource"));
            }
            if !root {
                let parent = if source % 2 == 1 {
                    source + 1
                } else {
                    source + 2
                };
                let [_, project, sink] = pipeline.factories.as_slice() else {
                    panic!("expected normalized input")
                };
                assert!(project.name().starts_with("COMPILED_PROJECT"));
                assert!(sink.is_sink());
                for factory in [project, sink] {
                    assert_eq!(
                        factory.compiled_operator_profile().unwrap().sources[0].get(),
                        parent
                    );
                }
            }
        }
        drop(graph);

        let output = ResultSinkBuffer::new();
        let prepare = || {
            let state = RuntimeState::for_local_execution(
                None,
                None,
                None,
                Some(crate::runtime::execution_runtime::test_execution_runtime()),
            )
            .with_test_query_memory();
            prepare_compiled_program_pipeline_execution(
                program.clone(),
                Box::new(ResultSinkFactory::new(output.clone())),
                Default::default(),
                None,
                1,
                Arc::new(state),
                Arc::new(NoopTaskEventSink),
            )
            .unwrap()
        };
        let cancel: ExecutionFailure =
            TaskCancelDetail::new("cancel nested union".to_owned()).into();
        let cancelled = prepare().start_failed(cancel.clone());
        assert!(cancelled.join().unwrap_err().same_occurrence(&cancel));
        assert!(cancelled.stopped_fact().is_some());
        drop(cancelled);
        assert!(output.take_chunks().is_empty());
        let prepared = prepare();
        assert_eq!(prepared.driver_count(), 2 * layers as usize + 1);
        prepared.start().join().unwrap();
        let mut rows = int64_rows(&output.take_chunks());
        let mut expected = (0..=layers)
            .map(|i| vec![Some(i64::from(i % 7))])
            .collect::<Vec<_>>();
        rows.sort();
        expected.sort();
        assert_eq!(rows, expected);
    });
    assert!(weak.upgrade().is_none());
}

#[test]
fn deep_branch_error_keeps_the_original_node_and_releases_factories() {
    let program = compile_nested(DEEP_LAYERS, true);
    // The left union is already sealed when its sibling fails.
    let union = program
        .graph()
        .nodes()
        .iter()
        .find(|node| {
            matches!(node.kind(), ProgramNodeKind::UnionAll { .. })
                && node.physical_sources()[0].get() == EXTRA_UNION
        })
        .unwrap();
    let ProgramNodeKind::UnionAll { inputs } = union.kind() else {
        unreachable!()
    };
    let mut kind = program.graph().nodes()[inputs[1].index()].kind().clone();
    let ProgramNodeKind::Project { is_subordinate, .. } = &mut kind else {
        unreachable!()
    };
    *is_subordinate = false;
    let broken = rebuild(
        &program,
        with_kind(&program, inputs[1], kind),
        Default::default(),
    )
    .unwrap();
    let weak = Arc::downgrade(&broken);
    let index = union.local_id().index();
    on_small_stack(move || {
        let error = assemble(&broken, Default::default(), 1)
            .err()
            .expect("bad branch must fail");
        assert!(
            error
                .to_string()
                .contains(&format!("UnionAll at local node {index} branch 1")),
            "{error}"
        );
    });
    assert!(weak.upgrade().is_none());
}

#[test]
fn a_single_consumer_union_still_requires_positive_task_width() {
    let program = nested_union(1);
    for dop in [0, -1] {
        let error = assemble(&program, Default::default(), dop)
            .err()
            .expect("nonpositive DOP");
        assert!(error.to_string().contains("positive DOP"), "{error}");
    }
}

#[test]
fn linear_grouping_and_projection_chain_keeps_factory_order_and_results() {
    use novarocks_expression_types::{ExprKind, RootScope};
    use novarocks_physical_plan::AggregateGrouping;
    use novarocks_scalar_types::EvaluationDemand;
    let sources = Sources::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(42), &sources);
    let mut node = builder.reserve_node_id().unwrap();
    let mut field = values(
        &mut builder,
        node,
        &[int64(false)],
        &[vec![cell(Some(3))], vec![cell(Some(3))]],
    )[0];
    let mut origins = vec![node];
    for _ in 0..80 {
        let (aggregate, groups) = super::super::aggregate_fixture::add_aggregate(
            &mut builder,
            node,
            &[field],
            &[],
            AggregateGrouping::Complete,
        );
        let project = builder.reserve_node_id().unwrap();
        let unit = builder.unit(project).unwrap();
        let input = unit
            .add(None, int64(false), ExprKind::input(groups[0]))
            .unwrap();
        let root = unit
            .root(input, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        field = builder
            .add_value(
                int64(false),
                ValueOrigin::Expr {
                    node: project,
                    root,
                },
            )
            .unwrap();
        builder
            .add_project(
                project,
                aggregate,
                Box::from([(root, field)]),
                Box::from([field]),
            )
            .unwrap();
        node = project;
        origins.extend([aggregate, project]);
    }
    let program = compile(package(builder, node, ConstantPools::empty(), 1), 1);
    on_small_stack(move || {
        let graph = assemble(&program, Default::default(), 1).unwrap();
        let [pipeline] = graph.pipelines.as_slice() else {
            panic!("one linear pipeline")
        };
        assert_eq!(pipeline.factories.len(), origins.len());
        for (factory, node) in pipeline.factories.iter().zip(origins) {
            assert_eq!(
                factory.compiled_operator_profile().unwrap().sources[0].get(),
                node.get()
            );
        }
        assert_eq!(int64_rows(&run(&program)), [vec![Some(3)]]);
    });
}
