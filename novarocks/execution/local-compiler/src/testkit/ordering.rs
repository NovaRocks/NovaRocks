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

use crate::FragmentCompileError;
use crate::testkit::fragment::*;
use crate::testkit::values::{build, compile_options};
use arrow_schema::DataType;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_functions::ConstantPool;
use novarocks_physical_plan::{
    FragmentBuilder, FragmentPackage, FragmentPackageInput, FragmentSink, NodeId, NodeKind,
    NullOrdering, PipelineDopDomain, ResultField, ResultPort, SortDirection, SortExpr, SortMode,
    TopNPhase,
};
use novarocks_scalar_types::{CompileControlError, EvaluationDemand, FunctionValueType};
use std::sync::Arc;

pub fn sort_package(
    source: &ConstantPool,
    keys: usize,
    tail: bool,
    mut mode: SortMode,
    topn: bool,
) -> Arc<FragmentPackage> {
    // The downstream chain exercises arbitrary payload types independently
    // of the ordered input. Both values survive its identity projection.
    let base = if tail {
        build(
            &[source.clone(), integer_pool()],
            &[vec![(0, 2), (1, 2)], vec![(0, 1), (1, 1)]],
            &[0, 1],
            false,
        )
    } else {
        build(
            std::slice::from_ref(source),
            &[vec![(0, 2)], vec![(0, 1)]],
            &[0],
            false,
        )
    };
    let mut input = (*base).clone().into_input();
    let mut builder = FragmentBuilder::new(input.fragment.id());
    for value in input.fragment.values().values() {
        builder.insert_value(value.clone()).unwrap();
    }
    for node in input.fragment.nodes().values() {
        builder.insert_node_unchecked(node.clone()).unwrap();
    }
    let values = NodeId::new(u32::MAX);
    let columns = &input.fragment.nodes()[&values].output.columns;
    let column = columns[usize::from(tail)];
    let sort = NodeId::new(0);
    let definition = builder
        .define(
            sort,
            input.fragment.values()[&column].ty.clone(),
            ExprKind::input(column),
        )
        .unwrap();
    match &mut mode {
        SortMode::Analytic { partition_by, .. } | SortMode::PartitionTopN { partition_by, .. } => {
            *partition_by = Box::from([SortExpr {
                expr: builder.root_definition(
                    sort,
                    definition,
                    RootScope::Port(0),
                    EvaluationDemand::Value,
                ),
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            }]);
        }
        SortMode::Global | SortMode::Lanes => {}
    }
    let order: Box<[_]> = (0..keys)
        .map(|i| SortExpr {
            expr: builder.root_definition(
                sort,
                definition,
                RootScope::Port(0),
                EvaluationDemand::Value,
            ),
            direction: if i % 2 == 0 {
                SortDirection::Descending
            } else {
                SortDirection::Ascending
            },
            null_ordering: if i % 2 == 0 {
                NullOrdering::First
            } else {
                NullOrdering::Last
            },
        })
        .collect();
    if topn {
        builder
            .add_top_n(sort, values, order, 2, 1, TopNPhase::Single)
            .unwrap();
    } else {
        builder.add_sort(sort, values, order, mode).unwrap();
    }
    let root = if tail {
        let filter = NodeId::new(7);
        let predicate = builder
            .add_root(
                filter,
                FunctionValueType::new(DataType::Boolean, false),
                crate::testkit::constants::boolean(
                    &mut input.constants,
                    &FunctionValueType::new(DataType::Boolean, false),
                    true,
                    compile_options().constants,
                ),
                RootScope::Port(0),
                EvaluationDemand::TruthOnly,
            )
            .unwrap();
        builder
            .add_filter(filter, sort, Box::from([predicate]))
            .unwrap();
        let project = NodeId::new(8);
        let expressions = columns
            .iter()
            .map(|&output| {
                let expr = builder
                    .add_root(
                        project,
                        input.fragment.values()[&output].ty.clone(),
                        ExprKind::input(output),
                        RootScope::Port(0),
                        EvaluationDemand::Value,
                    )
                    .unwrap();
                (expr, output)
            })
            .collect();
        builder
            .add_project(project, filter, expressions, columns.clone())
            .unwrap();
        let limit = NodeId::new(9);
        builder
            .add_limit(
                limit,
                project,
                Some(1),
                0,
                novarocks_physical_plan::LimitPhase::Single,
            )
            .unwrap();
        limit
    } else {
        sort
    };
    let fragment = builder
        .finish_fixture(
            root,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let output = fragment.nodes()[&root].output.clone();
    let fields = output
        .columns
        .iter()
        .map(|&value| ResultField {
            domain: novarocks_physical_plan::ResultValueDomain::from_logical_type(
                fragment.values()[&value].ty.logical_type(),
            ),
            name: "result".into(),
            alias: Some("original-label".into()),
            value,
            ty: fragment.values()[&value].ty.clone(),
        })
        .collect();
    input.result = Some(ResultPort {
        fragment: fragment.id(),
        output,
        fields,
    });
    input.fragment = fragment;
    Arc::new(FragmentPackage::try_new(input, crate::testkit::ADMISSION, &Control::good()).unwrap())
}
pub fn complete(
    mut input: FragmentPackageInput,
    builder: FragmentBuilder,
    root: NodeId,
) -> Result<Arc<FragmentPackage>, Box<dyn std::error::Error>> {
    let fragment = builder.finish_fixture(
        root,
        FragmentSink::Result,
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        },
        novarocks_physical_plan::StagePlacementPolicy::Singleton,
    )?;
    let output = fragment.nodes()[&root].output.clone();
    let fields = output
        .columns
        .iter()
        .enumerate()
        .map(|(index, &value)| ResultField {
            domain: novarocks_physical_plan::ResultValueDomain::Plain,
            name: format!("result-{index}").into(),
            alias: Some(format!("original-{index}").into()),
            value,
            ty: fragment.values()[&value].ty.clone(),
        })
        .collect();
    input.result = Some(ResultPort {
        fragment: fragment.id(),
        output,
        fields,
    });
    input.fragment = fragment;
    Ok(Arc::new(FragmentPackage::try_new(
        input,
        crate::testkit::ADMISSION,
        &Control::good(),
    )?))
}
pub fn package(
    source: &ConstantPool,
    keys: usize,
    tail: bool,
    limit: u64,
    offset: u64,
) -> Arc<FragmentPackage> {
    phased(source, keys, tail, limit, offset, TopNPhase::Single)
}
/// Each independent fragment carries its own local TopN window.
pub fn phased(
    source: &ConstantPool,
    keys: usize,
    tail: bool,
    limit: u64,
    offset: u64,
    phase: TopNPhase,
) -> Arc<FragmentPackage> {
    let base = sort_package(source, keys, tail, SortMode::Global, true);
    let mut input = (*base).clone().into_input();
    let root = input.fragment.root();
    let mut builder = FragmentBuilder::new(input.fragment.id());
    for value in input.fragment.values().values() {
        builder.insert_value(value.clone()).unwrap();
    }
    for node in input.fragment.nodes().values() {
        let mut node = node.clone();
        if node.id == NodeId::new(0) {
            let NodeKind::TopN {
                limit: old_limit,
                offset: old_offset,
                phase: old_phase,
                ..
            } = &mut node.kind
            else {
                panic!("actual ordinary TopN")
            };
            *old_limit = limit;
            *old_offset = offset;
            *old_phase = phase;
            if phase == TopNPhase::Partial {
                node.output_properties.local = novarocks_physical_plan::LocalLayout::Unknown;
            }
        }
        builder.insert_node_unchecked(node).unwrap();
    }
    // All roots are re-authored against this actual fragment, never borrowed from a changed body.
    input.result = None;
    complete(input, builder, root).unwrap()
}
pub fn is_control(error: &FragmentCompileError, cause: CompileControlError) -> bool {
    matches!(error,FragmentCompileError::Control(actual) if *actual==cause)
}
