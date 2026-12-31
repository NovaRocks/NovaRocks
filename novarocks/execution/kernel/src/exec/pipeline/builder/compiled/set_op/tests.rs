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

#[path = "tests/parallelism.rs"]
mod parallelism;
#[path = "tests/semantics.rs"]
mod semantics;

use novarocks_physical_plan::{
    ConstantPools, Distribution, FragmentId, NodeId, NodeKind, RequiredInputs, SetOperationKind,
    ValueOrigin,
};

use super::super::family_fixture::{
    cell, compile, int64, int64_rows, package, pipeline_ends, run, run_measured, values,
};
use std::collections::BTreeSet;

fn program(
    kind: SetOperationKind,
    branches: &[Vec<Option<i64>>],
    dop: usize,
) -> std::sync::Arc<novarocks_local_program::LocalProgram> {
    let sources = super::super::family_fixture::constant_sources::Sources::new();
    let mut builder = super::super::family_fixture::constant_sources::FragmentBuilder::new(
        FragmentId::new(5),
        &sources,
    );
    let ty = int64(true);
    let mut inputs = Vec::new();
    let mut mappings = Vec::new();
    for (branch, input) in branches.iter().enumerate() {
        let node = NodeId::new(u32::try_from(branch).unwrap());
        let rows = input.iter().map(|&row| vec![cell(row)]).collect::<Vec<_>>();
        let columns = values(&mut builder, node, std::slice::from_ref(&ty), &rows);
        inputs.push(node);
        mappings.push(columns.into_boxed_slice());
    }
    let root = NodeId::new(u32::try_from(branches.len()).unwrap());
    let output = builder
        .add_value(
            ty,
            ValueOrigin::NodeOutput {
                node: root,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .add_row_consuming(
            root,
            inputs.into_boxed_slice(),
            RequiredInputs::Singleton,
            Distribution::Singleton,
            Box::new([output]),
            NodeKind::SetOp {
                kind,
                input_mappings: mappings.into_boxed_slice(),
            },
        )
        .unwrap();
    let program = compile(
        package(
            builder,
            root,
            ConstantPools::empty(),
            u32::try_from(dop).unwrap(),
        ),
        dop,
    );
    assert_eq!(program.graph().profile().pipeline_dop().get(), dop);
    program
}

fn execute(kind: SetOperationKind, branches: &[Vec<Option<i64>>], dop: usize) -> Vec<Option<i64>> {
    let program = program(kind, branches, dop);
    let mut rows = int64_rows(&run(&program))
        .into_iter()
        .map(|row| {
            assert_eq!(row.len(), 1);
            row[0]
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

#[test]
fn a_distinct_set_reports_its_rows_only_from_the_pipelines_that_export_them() {
    let branches = [vec![Some(1), Some(1), Some(2)], vec![Some(2), Some(3)]];
    let (_, operators) = run_measured(&program(SetOperationKind::Intersect, &branches, 1));
    // Two inputs, the finalizer and an idle tail feed the one source that
    // publishes the common key.
    assert_eq!(
        pipeline_ends(&operators),
        [
            (2, false, 1),
            (2, true, 0),
            (2, true, 1),
            (2, true, 2),
            (2, true, 3)
        ]
    );
}

fn oracle(kind: SetOperationKind, branches: &[Vec<Option<i64>>]) -> Vec<Option<i64>> {
    let count = |branch: &Vec<Option<i64>>, key| branch.iter().filter(|row| **row == key).count();
    let all = |remaining: fn(usize, usize) -> usize| {
        let keys = branches[0].iter().copied().collect::<BTreeSet<_>>();
        keys.into_iter()
            .flat_map(|key| {
                let rows = branches[1..]
                    .iter()
                    .fold(count(&branches[0], key), |rows, branch| {
                        remaining(rows, count(branch, key))
                    });
                std::iter::repeat_n(key, rows)
            })
            .collect()
    };
    match kind {
        SetOperationKind::IntersectAll => return all(usize::min),
        SetOperationKind::ExceptAll => return all(usize::saturating_sub),
        _ => {}
    }
    branches[0]
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|key| match kind {
            SetOperationKind::Intersect => branches[1..].iter().all(|branch| branch.contains(key)),
            SetOperationKind::Except => branches[1..].iter().all(|branch| !branch.contains(key)),
            _ => panic!("independent comparison semantics only"),
        })
        .collect()
}

pub(in crate::exec::pipeline::builder::compiled) fn sliced_intersect_program() -> (
    std::sync::Arc<novarocks_local_program::LocalProgram>,
    Vec<Vec<Option<i64>>>,
) {
    let branches = vec![
        (0..21).map(Some).chain([None, Some(5), Some(5)]).collect(),
        (4..17).map(Some).chain([None, Some(5)]).collect(),
        (7..19).map(Some).chain([None, Some(8)]).collect(),
    ];
    let kind = SetOperationKind::Intersect;
    (
        program(kind, &branches, 1),
        oracle(kind, &branches)
            .into_iter()
            .map(|key| vec![key])
            .collect(),
    )
}
