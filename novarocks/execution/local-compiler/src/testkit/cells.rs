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

use crate::testkit::fragment::*;
use crate::testkit::values::*;
use arrow_array::{Int8Array, Int16Array, Int64Array};
use arrow_schema::DataType;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_functions::ConstantPool;
use novarocks_physical_plan::{
    ConstantPoolId, ConstantPools, ConstantReference, FragmentBuilder, FragmentCuts, FragmentId,
    FragmentPackage, FragmentPackageInput, FragmentSink, FrozenFragmentPruning, NodeId,
    PipelineDopDomain, PlanVersionId, ResultField, ResultPort, ValueOrigin,
};
use novarocks_scalar_types::{
    EvaluationDemand, FunctionValueType, SemanticParameters, ValueLogicalType,
};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone, Copy)]
pub enum Cell {
    /// A constant of exactly the column type.
    Constant(u32, u32),
    /// A constant of its analyzed type, cast to the column type.
    Cast(u32, u32),
}

pub fn pools() -> Vec<(ConstantPoolId, ConstantPool)> {
    vec![
        (
            ConstantPoolId::new(0),
            checked_pool(
                Arc::new(Int64Array::from(vec![None::<i64>])),
                true,
                ValueLogicalType::Physical,
            ),
        ),
        (
            ConstantPoolId::new(1),
            checked_pool(
                Arc::new(Int64Array::from(vec![7, 9])),
                false,
                ValueLogicalType::Physical,
            ),
        ),
        (
            ConstantPoolId::new(2),
            checked_pool(
                Arc::new(Int8Array::from(vec![1, 2])),
                false,
                ValueLogicalType::Physical,
            ),
        ),
        (
            ConstantPoolId::new(3),
            checked_pool(
                Arc::new(Int16Array::from(vec![300])),
                false,
                ValueLogicalType::Physical,
            ),
        ),
    ]
}

/// Column 0 is nullable BIGINT and column 1 non-null BIGINT:
/// `(CAST(1 AS BIGINT), 7), (NULL, CAST(2 AS BIGINT)), (CAST(300 AS BIGINT), 9)`.
pub fn rows() -> Vec<Vec<Cell>> {
    vec![
        vec![Cell::Cast(2, 0), Cell::Constant(1, 0)],
        vec![Cell::Constant(0, 0), Cell::Cast(2, 1)],
        vec![Cell::Cast(3, 0), Cell::Constant(1, 1)],
    ]
}

pub fn cast_package(chain: bool) -> Arc<FragmentPackage> {
    let types = [
        FunctionValueType::new(DataType::Int64, true),
        FunctionValueType::new(DataType::Int64, false),
    ];
    cast_package_with_cells(pools(), &types, rows(), chain)
}

pub fn cast_package_with_cells(
    pools: Vec<(ConstantPoolId, ConstantPool)>,
    types: &[FunctionValueType],
    rows: Vec<Vec<Cell>>,
    chain: bool,
) -> Arc<FragmentPackage> {
    let mut constants = ConstantPools::empty();
    for (id, pool) in &pools {
        constants.insert(*id, pool.clone()).unwrap();
    }
    let values_node = NodeId::new(u32::MAX);
    let mut builder = FragmentBuilder::new(FragmentId::new(172));
    let outputs = types
        .iter()
        .enumerate()
        .map(|(ordinal, ty)| {
            builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::NodeOutput {
                        node: values_node,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let mut cells = Vec::new();
    for row in rows {
        let mut exprs = Vec::new();
        for (column, cell) in row.into_iter().enumerate() {
            let (pool, ordinal) = match cell {
                Cell::Constant(pool, ordinal) | Cell::Cast(pool, ordinal) => (pool, ordinal),
            };
            let constant = builder
                .define(
                    values_node,
                    pools[pool as usize].1.value_type().clone(),
                    ExprKind::Constant(ConstantReference {
                        pool: ConstantPoolId::new(pool),
                        ordinal,
                    }),
                )
                .unwrap();
            let definition = match cell {
                Cell::Constant(..) => constant,
                Cell::Cast(..) => builder
                    .define(
                        values_node,
                        types[column].clone(),
                        ExprKind::Cast {
                            expr: constant,
                            target: types[column].data_type().clone(),
                            cast_mode: novarocks_scalar_types::TrinoCastMode::Implicit,
                        },
                    )
                    .unwrap(),
            };
            exprs.push(builder.root_definition(
                values_node,
                definition,
                RootScope::AllPorts,
                EvaluationDemand::Value,
            ));
        }
        cells.push(exprs.into_boxed_slice());
    }
    builder
        .add_values(
            values_node,
            cells.into_boxed_slice(),
            outputs.clone().into_boxed_slice(),
        )
        .unwrap();
    let root = if chain {
        let project = NodeId::new(7);
        let mut assignments = Vec::new();
        let mut projected = Vec::new();
        for &input in &outputs {
            let ty = builder.value(input).unwrap().ty.clone();
            let expr = builder
                .add_root(
                    project,
                    ty.clone(),
                    ExprKind::input(input),
                    RootScope::Port(0),
                    EvaluationDemand::Value,
                )
                .unwrap();
            let output = builder
                .add_value(
                    ty,
                    ValueOrigin::Expr {
                        node: project,
                        root: expr,
                    },
                )
                .unwrap();
            assignments.push((expr, output));
            projected.push(output);
        }
        builder
            .add_project(
                project,
                values_node,
                assignments.into_boxed_slice(),
                projected.into_boxed_slice(),
            )
            .unwrap();
        project
    } else {
        values_node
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
    let pruning = FrozenFragmentPruning::try_new(fragment.id(), vec![], &Control::good()).unwrap();
    let output = fragment.nodes()[&root].output.clone();
    let result = ResultPort {
        fragment: fragment.id(),
        output: output.clone(),
        fields: output
            .columns
            .iter()
            .enumerate()
            .map(|(index, &value)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: format!("v{index}").into(),
                alias: None,
                value,
                ty: fragment.values()[&value].ty.clone(),
            })
            .collect(),
    };
    Arc::new(
        FragmentPackage::try_new(
            FragmentPackageInput {
                version: PlanVersionId::try_new([172; 16]).unwrap(),
                fragment,
                constants,

                cuts: FragmentCuts::default(),
                result: Some(result),
                parameters: SemanticParameters::default(),
                scans: BTreeMap::new(),
                writes: BTreeMap::new(),
                annotations: Box::default(),
                pruning,
                layouts: Default::default(),
            },
            crate::testkit::ADMISSION,
            &Control::good(),
        )
        .unwrap(),
    )
}
