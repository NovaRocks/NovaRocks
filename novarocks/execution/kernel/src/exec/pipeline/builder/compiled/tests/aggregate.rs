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

//! Shared inputs of the compiled aggregate tests: literal rows, the calls of
//! one aggregate node and the result port of a fixture plan.

use novarocks_cluster_types::UniqueId;
use novarocks_local_program::{CompiledAggregateGrouping, LocalProgram, ProgramNodeKind};
use novarocks_physical_plan::{
    AggregateCallId, AggregatePhase, EdgeId, FragmentId, OutputPort, PlanVersionId, ResultField,
    ResultPort, ValueId,
};
use novarocks_scalar_types::FunctionValueType;

use super::super::{
    aggregate_fixture::{Bound, CallSpec, LaneRows, aggregate_catalog, bind},
    family_fixture::{cell, int64},
};

mod placement;
mod two_phase;

pub(in super::super) const SOURCE: FragmentId = FragmentId::new(1);
pub(in super::super) const PARTIAL: FragmentId = FragmentId::new(2);
pub(in super::super) const FINAL: FragmentId = FragmentId::new(3);
pub(in super::super) const TO_PARTIAL: EdgeId = EdgeId::new(7);
pub(in super::super) const TO_FINAL: EdgeId = EdgeId::new(8);
/// Drivers of every partial and final instance.
pub(in super::super) const DOP: usize = 2;

pub(in super::super) const SOURCE_FINST: UniqueId = UniqueId::new(0x91, 0x01);
pub(in super::super) const PARTIAL_FINSTS: [UniqueId; 2] =
    [UniqueId::new(0x92, 0x01), UniqueId::new(0x92, 0x02)];
pub(in super::super) const FINAL_FINSTS: [UniqueId; 2] =
    [UniqueId::new(0x93, 0x01), UniqueId::new(0x93, 0x02)];

/// One literal row `(k, v)`.
pub(in super::super) type Row = (Option<i64>, Option<i64>);

/// Keys repeat with NULLs on both sides; key 7 has only NULL values, so its
/// MIN, MAX and COUNT(v) see no value at all.
pub(in super::super) const ROWS: [Row; 24] = [
    (Some(1), Some(10)),
    (None, Some(4)),
    (Some(2), Some(-3)),
    (Some(1), None),
    (Some(3), Some(8)),
    (Some(2), Some(9)),
    (None, None),
    (Some(1), Some(-20)),
    (Some(7), None),
    (Some(3), Some(8)),
    (Some(-5), Some(0)),
    (Some(2), Some(11)),
    (None, Some(-6)),
    (Some(1), Some(30)),
    (Some(7), None),
    (Some(3), Some(1)),
    (Some(2), Some(-3)),
    (Some(-5), Some(12)),
    (Some(1), Some(5)),
    (None, Some(15)),
    (Some(3), None),
    (Some(2), Some(40)),
    (Some(-5), Some(-1)),
    (Some(1), Some(2)),
];

pub(in super::super) fn literal_rows(rows: &[Row]) -> Vec<Vec<novarocks_functions::ConstantValue>> {
    rows.iter().map(|(k, v)| vec![cell(*k), cell(*v)]).collect()
}

pub(in super::super) fn version() -> PlanVersionId {
    PlanVersionId::try_new([97; 16]).unwrap()
}

pub(in super::super) fn result_port(
    fragment: FragmentId,
    output: OutputPort,
    types: &[FunctionValueType],
) -> ResultPort {
    ResultPort {
        fragment,
        fields: output
            .columns
            .iter()
            .zip(types)
            .enumerate()
            .map(|(ordinal, (value, ty))| ResultField {
                domain: crate::test_result_domain::result_value_domain(ty),
                name: format!("c{ordinal}").into_boxed_str(),
                alias: None,
                value: *value,
                ty: ty.clone(),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
        output,
    }
}

/// The calls of one aggregate node, each with whether its update phase reads
/// `v` (COUNT(*) reads nothing). A merge phase reads `states[i]` as the
/// state of call `i`.
pub(in super::super) struct Calls(pub(in super::super) Vec<(Bound, bool)>);

impl Calls {
    /// `COUNT(*), COUNT(v), MIN(v), MAX(v)`.
    pub(in super::super) fn extrema(
        catalog: &novarocks_functions::PureEngineFunctionCatalog,
    ) -> Self {
        Self(vec![
            (bind(catalog, "count", &[]), false),
            (bind(catalog, "count", &[int64(true)]), true),
            (bind(catalog, "min", &[int64(true)]), true),
            (bind(catalog, "max", &[int64(true)]), true),
        ])
    }
    /// `SUM(v)` over a nullable BIGINT.
    pub(in super::super) fn sum(catalog: &novarocks_functions::PureEngineFunctionCatalog) -> Self {
        Self(vec![(bind(catalog, "sum", &[int64(true)]), true)])
    }
    pub(in super::super) fn all(&self) -> impl Iterator<Item = &Bound> {
        self.0.iter().map(|(bound, _)| bound)
    }
    pub(in super::super) fn update(&self, v: ValueId, partial: bool) -> Vec<CallSpec<'_>> {
        self.0
            .iter()
            .enumerate()
            .map(|(ordinal, (bound, reads))| CallSpec {
                bound,
                phase: if partial {
                    AggregatePhase::Partial
                } else {
                    AggregatePhase::Single
                },
                id: AggregateCallId::new(u32::try_from(ordinal + 1).unwrap()),
                arguments: if *reads { vec![v] } else { Vec::new() },
                distinct: false,
            })
            .collect()
    }
    pub(in super::super) fn merge<'a>(&'a self, states: &[ValueId]) -> Vec<CallSpec<'a>> {
        self.all()
            .zip(states)
            .enumerate()
            .map(|(ordinal, (bound, state))| CallSpec {
                bound,
                phase: AggregatePhase::Final,
                id: AggregateCallId::new(u32::try_from(ordinal + 11).unwrap()),
                arguments: vec![*state],
                distinct: false,
            })
            .collect()
    }
}

/// The drivers of the operator that completes the groups: the last pipeline
/// that aggregates, without any partial stage before it.
fn completing_lanes(lanes: Vec<LaneRows>) -> Vec<LaneRows> {
    let aggregates = lanes
        .into_iter()
        .filter(|lane| lane.operator.starts_with("COMPILED_AGGREGATE"))
        .collect::<Vec<_>>();
    let last = aggregates.iter().map(|lane| lane.pipeline).max();
    aggregates
        .into_iter()
        .filter(|lane| Some(lane.pipeline) == last)
        .collect()
}

/// The grouping fact of the one Aggregate in `program`.
pub(in super::super) fn grouping(program: &LocalProgram) -> CompiledAggregateGrouping {
    let nodes = program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .filter(|(_, node)| matches!(node.kind(), ProgramNodeKind::Aggregate { .. }))
        .map(|(index, _)| novarocks_local_program::ProgramNodeId::new(index))
        .collect::<Vec<_>>();
    assert_eq!(nodes.len(), 1, "one aggregate per fixture fragment");
    assert_eq!(program.aggregates().len(), 1);
    program.aggregates()[&nodes[0]].grouping
}

pub(in super::super) fn sum_catalog() -> novarocks_functions::PureEngineFunctionCatalog {
    aggregate_catalog(&[("sum", novarocks_functions::PureKernelAbi::AggregateWindowV1)])
}
