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

mod phased;

/// Only the builder exposes the order of completed branches relative to the
/// still-open probe pipeline and the finalizers from both subtrees.
#[test]
fn join_of_set_operations_keeps_input_and_phase_order() {
    use super::super::family_fixture::{
        compile,
        constant_sources::{FragmentBuilder, Sources},
        int64_rows, package, pipeline_ends, run_measured,
    };
    use super::union::{binary, leaf};
    use novarocks_physical_plan::{
        ConstantPools, Distribution, FragmentId, JoinKind, NestLoopJoinDistribution, NodeId,
        NodeKind, SetOperationKind,
    };
    let sources = Sources::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(23), &sources);
    let a = leaf(&mut builder, 0, 1);
    let b = leaf(&mut builder, 1, 2);
    let pair = binary(&mut builder, 2, SetOperationKind::UnionAll, a, b);
    let c = leaf(&mut builder, 3, 2);
    let probe = binary(&mut builder, 4, SetOperationKind::Intersect, pair, c);
    let d = leaf(&mut builder, 5, 7);
    let e = leaf(&mut builder, 6, 8);
    let build = binary(&mut builder, 7, SetOperationKind::UnionAll, d, e);
    let join = NodeId::new(8);
    let left = builder.node_output_properties(probe.0).unwrap().clone();
    let right = builder.node_output_properties(build.0).unwrap().clone();
    builder
        .add_join(
            join,
            [probe.0, build.0],
            Box::from([left, right]),
            Box::from([probe.1, build.1]),
            Distribution::Singleton,
            NodeKind::NestLoopJoin {
                member: None,
                kind: JoinKind::Cross,
                distribution: NestLoopJoinDistribution::Singleton,
                predicate: None,
                null_extended: Box::default(),
            },
        )
        .unwrap();
    let program = compile(package(builder, join, ConstantPools::empty(), 1), 1);
    let graph = super::assemble(&program, Default::default(), 1).unwrap();
    let first_sources = graph
        .pipelines
        .iter()
        .map(|p| p.factories[0].compiled_operator_profile().unwrap().sources[0].get())
        .collect::<Vec<_>>();
    assert_eq!(first_sources, [4, 0, 1, 2, 3, 4, 4, 5, 6, 7, 8]);
    for (index, prefix) in [
        (5, "COMPILED_SET_FINALIZE"),
        (6, "COMPILED_SET_TAIL"),
        (10, "COMPILED_JOIN_FINALIZE"),
    ] {
        assert!(
            graph.pipelines[index].factories[0]
                .name()
                .starts_with(prefix)
        );
    }
    for (index, prefix) in [(0, "COMPILED_JOIN_PROBE"), (9, "COMPILED_JOIN_INPUT")] {
        let factory = graph.pipelines[index]
            .factories
            .iter()
            .find(|f| f.name().starts_with(prefix))
            .unwrap();
        assert_eq!(
            factory.compiled_operator_profile().unwrap().sources[0].get(),
            join.get()
        );
    }
    let (chunks, operators) = run_measured(&program);
    let mut rows = int64_rows(&chunks);
    rows.sort();
    assert_eq!(rows, [vec![Some(2), Some(7)], vec![Some(2), Some(8)]]);
    // Only the probe pipeline delivers rows of the join. Its build side ends
    // in a receiver of the join and hands over what it took.
    assert_eq!(
        pipeline_ends(&operators),
        [
            (2, true, 1),
            (2, true, 1),
            (4, true, 0),
            (4, true, 1),
            (4, true, 1),
            (4, true, 2),
            (7, true, 1),
            (7, true, 1),
            (8, false, 2),
            (8, true, 0),
            (8, true, 2),
        ]
    );
}
