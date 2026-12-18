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
    let base = build(
        std::slice::from_ref(source),
        &[vec![(0, 2)], vec![(0, 1)]],
        &[0],
        false,
    );
    let mut input = (*base).clone().into_input();
    let mut builder = FragmentBuilder::new(input.fragment.id());
    for value in input.fragment.values().values() {
        builder.insert_value(value.clone()).unwrap();
    }
    for node in input.fragment.nodes().values() {
        builder.insert_node_unchecked(node.clone()).unwrap();
    }
    let values = NodeId::new(u32::MAX);
    let column = input.fragment.nodes()[&values].output.columns[0];
    let sort = NodeId::new(0);
    let definition = builder
        .define(sort, source.value_type().clone(), ExprKind::input(column))
        .unwrap();
    match &mut mode {
        SortMode::Analytic { partition_by } | SortMode::PartitionTopN { partition_by, .. } => {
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
        SortMode::Global => {}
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
        let expr = builder
            .add_root(
                project,
                source.value_type().clone(),
                ExprKind::input(column),
                RootScope::Port(0),
                EvaluationDemand::Value,
            )
            .unwrap();
        // The original property author retains named ordering only for values
        // actually kept in the output. A new alias ValueId loses that fact.
        let output = column;
        builder
            .add_project(
                project,
                filter,
                Box::from([(expr, output)]),
                Box::from([output]),
            )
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
pub fn builder_from(base: &FragmentPackage) -> FragmentBuilder {
    let mut builder = FragmentBuilder::new(base.fragment().id());
    for value in base.fragment().values().values() {
        builder.insert_value(value.clone()).unwrap();
    }
    for node in base.fragment().nodes().values() {
        builder.insert_node_unchecked(node.clone()).unwrap();
    }
    builder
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
/// The same ordinary TopN package with its frozen phase replaced. A partial or
/// final phase without its pair is a checked single-fragment package; only
/// whole-plan validation pairs a sequence.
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
