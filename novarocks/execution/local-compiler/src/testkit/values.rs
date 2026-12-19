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

use crate::{LocalCompileOptions, testkit::fragment::*, validate_fragment_connectors};
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, Field};
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_functions::ConstantPool;
use novarocks_local_program::KernelAbiVersion;
use novarocks_physical_plan::FragmentPackage;
use novarocks_physical_plan::{
    ConstantPoolId, ConstantPools, ConstantReference, FragmentBuilder, FragmentCuts, FragmentId,
    FragmentPackageInput, FragmentSink, FrozenFragmentPruning, NodeId, PipelineDopDomain,
    PlanVersionId, ResultField, ResultPort, ValueOrigin,
};
use novarocks_scalar_types::ValueLogicalType;
use novarocks_scalar_types::{
    CompilePhase, EvaluationDemand, FunctionValueType, SemanticParameters,
};
use std::num::NonZeroUsize;
use std::{collections::BTreeMap, sync::Arc};

pub fn checked_pool(array: ArrayRef, nullable: bool, logical: ValueLogicalType) -> ConstantPool {
    let ty = FunctionValueType::try_with_logical_type(array.data_type().clone(), nullable, logical)
        .unwrap();
    ConstantPool::try_new(
        Arc::new(Field::new(
            "source-original",
            array.data_type().clone(),
            nullable,
        )),
        ty,
        array.to_data(),
        policy(),
        CompilePhase::Validate,
        &Control::good(),
    )
    .unwrap()
}
pub fn compile_options() -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(1).unwrap(),
        root_sink_dop: Some(NonZeroUsize::new(1).unwrap()),
        kernel_abi: KernelAbiVersion::CURRENT,
        constants: policy(),
    }
}
pub fn connectors(package: Arc<FragmentPackage>) -> crate::ConnectorValidatedFragment {
    let catalog =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control::good())
            .unwrap();
    validate_fragment_connectors(package, &catalog, &Control::good()).unwrap()
}
pub fn build(
    pools: &[ConstantPool],
    rows: &[Vec<(usize, u32)>],
    column_pools: &[usize],
    chain: bool,
) -> Arc<FragmentPackage> {
    let types: Vec<_> = column_pools
        .iter()
        .map(|&index| pools[index].value_type().clone())
        .collect();
    build_typed(pools, rows, &types, chain)
}
pub fn build_typed(
    pools: &[ConstantPool],
    rows: &[Vec<(usize, u32)>],
    column_types: &[FunctionValueType],
    chain: bool,
) -> Arc<FragmentPackage> {
    let tail = if chain {
        FixtureTail::FilterProject
    } else {
        FixtureTail::Values
    };
    build_with_tail(pools, rows, column_types, tail)
}

pub enum FixtureTail<'a> {
    Values,
    FilterProject,
    PersistentGroupingHash(&'a [usize]),
}

pub fn build_with_tail(
    pools: &[ConstantPool],
    rows: &[Vec<(usize, u32)>],
    column_types: &[FunctionValueType],
    tail: FixtureTail<'_>,
) -> Arc<FragmentPackage> {
    let mut constants = ConstantPools::empty();
    for (index, pool) in pools.iter().enumerate() {
        // The real package namespace is closed: empty Values has output types
        // but no selected constants, so do not publish an unused pool.
        if !rows
            .iter()
            .any(|row| row.iter().any(|(source, _)| *source == index))
        {
            continue;
        }
        let id = if index == 0 {
            0
        } else if index == 1 {
            u32::MAX
        } else {
            index as u32
        };
        constants
            .insert(ConstantPoolId::new(id), pool.clone())
            .unwrap();
    }
    let values_node = NodeId::new(u32::MAX);
    let mut builder = FragmentBuilder::new(FragmentId::new(171));
    let mut outputs = Vec::new();
    for (ordinal, ty) in column_types.iter().enumerate() {
        outputs.push(
            builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::NodeOutput {
                        node: values_node,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap(),
        );
    }
    let mut actual_rows = Vec::new();
    for row in rows {
        let mut cells = Vec::new();
        for &(index, ordinal) in row {
            let pool_id = if index == 0 {
                0
            } else if index == 1 {
                u32::MAX
            } else {
                index as u32
            };
            cells.push(
                builder
                    .add_root(
                        values_node,
                        pools[index].value_type().clone(),
                        ExprKind::Constant(ConstantReference {
                            pool: ConstantPoolId::new(pool_id),
                            ordinal,
                        }),
                        RootScope::AllPorts,
                        EvaluationDemand::Value,
                    )
                    .unwrap(),
            );
        }
        actual_rows.push(cells.into_boxed_slice());
    }
    builder
        .add_values(
            values_node,
            actual_rows.into_boxed_slice(),
            outputs.clone().into_boxed_slice(),
        )
        .unwrap();
    let root = if matches!(tail, FixtureTail::FilterProject) {
        let filter = NodeId::new(0);
        let predicate = builder
            .add_root(
                filter,
                FunctionValueType::new(DataType::Boolean, false),
                crate::testkit::constants::boolean(
                    &mut constants,
                    &FunctionValueType::new(DataType::Boolean, false),
                    true,
                    policy(),
                ),
                RootScope::Port(0),
                EvaluationDemand::TruthOnly,
            )
            .unwrap();
        builder
            .add_filter(filter, values_node, Box::from([predicate]))
            .unwrap();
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
                filter,
                assignments.into_boxed_slice(),
                projected.into_boxed_slice(),
            )
            .unwrap();
        project
    } else if let FixtureTail::PersistentGroupingHash(keys) = tail {
        use novarocks_physical_plan::NodeKind;
        use novarocks_scalar_types::PartitionHashAlgorithm;
        let root = NodeId::new(7);
        let output_key = builder
            .add_value(
                FunctionValueType::new(DataType::Int64, false),
                ValueOrigin::NodeOutput {
                    node: root,
                    output_ordinal: u32::try_from(outputs.len()).unwrap(),
                },
            )
            .unwrap();
        let key_inputs = keys.iter().map(|&index| outputs[index]).collect();
        let algorithm = PartitionHashAlgorithm::for_grouping_keys(
            keys.iter().map(|&index| column_types[index].data_type()),
        );
        outputs.push(output_key);
        builder
            .add_row_widening(
                root,
                values_node,
                outputs.into_boxed_slice(),
                NodeKind::PersistentGroupingHash {
                    key_inputs,
                    output_key,
                    algorithm,
                },
            )
            .unwrap();
        root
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
    let persistent_hash = matches!(tail, FixtureTail::PersistentGroupingHash(_));
    // The hash root preserves its child's Values labels and appends the hash label.
    let fields = output
        .columns
        .iter()
        .enumerate()
        .map(|(index, &value)| {
            let (name, alias) = if persistent_hash {
                let name = if index < column_types.len() {
                    format!("local_values_{}_{index}", values_node.get())
                } else {
                    "persistent_group_hash".to_owned()
                };
                (name, None)
            } else {
                (
                    format!("result-{index}"),
                    Some(format!("alias-{index}").into()),
                )
            };
            ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::from_logical_type(
                    fragment.values()[&value].ty.logical_type(),
                ),
                name: name.into(),
                alias,
                value,
                ty: fragment.values()[&value].ty.clone(),
            }
        })
        .collect();
    let result = ResultPort {
        fragment: fragment.id(),
        output,
        fields,
    };
    Arc::new(
        FragmentPackage::try_new(
            FragmentPackageInput {
                version: PlanVersionId::try_new([171; 16]).unwrap(),
                fragment,
                constants,

                cuts: FragmentCuts::default(),
                result: Some(result),
                parameters: SemanticParameters::try_new([]).unwrap(),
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
