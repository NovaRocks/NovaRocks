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

use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_physical_plan as p;
use novarocks_plan_codec::physical_package_v2::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand, PureCompileControl,
};

use std::{collections::BTreeMap, sync::Arc};
pub(super) struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}
fn install(builder: &mut p::FragmentBuilder, node: p::NodeId) {
    let ports = builder.node_ports(node).unwrap();
    let draft = builder.take_unit_builder(node).unwrap();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let unit = draft
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    builder.install_unit(node, Arc::new(unit)).unwrap();
}

pub(super) fn i64_constant() -> p::ConstantValue {
    let policy = CONSTANT_POLICY_FIXTURE;
    let ty = p::ValueType::new(arrow::datatypes::DataType::Int64, false);
    p::ConstantValue::from_i64(
        Arc::new(ty.try_to_field("exact").unwrap()),
        ty.clone(),
        41,
        policy,
        CompilePhase::Validate,
        &Control,
    )
    .unwrap()
}

pub(super) fn package_with_input(
    cv: p::ConstantValue,
    build: impl FnOnce(&mut p::FragmentBuilder, p::NodeId, p::NodeId, p::ExprId, p::ValueType),
) -> p::FragmentPackage {
    let ty = cv.value_type().clone();
    let address = p::ConstantReference {
        pool: p::ConstantPoolId::new(u32::MAX),
        ordinal: cv.ordinal(),
    };
    let mut pools = p::ConstantPools::empty();
    pools.insert(address.pool, cv.pool().clone()).unwrap();
    let mut builder = p::FragmentBuilder::new(p::FragmentId::new(0));
    let values = builder.reserve_node_id().unwrap();
    let value = builder
        .add_value(
            ty.clone(),
            p::ValueOrigin::NodeOutput {
                node: values,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let definition = builder
        .unit(values)
        .unwrap()
        .add(None, ty.clone(), ExprKind::Constant(address))
        .unwrap();
    let root = builder
        .unit(values)
        .unwrap()
        .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
        .unwrap();
    builder
        .add_values(
            values,
            vec![vec![root].into_boxed_slice()].into_boxed_slice(),
            vec![value].into_boxed_slice(),
        )
        .unwrap();
    install(&mut builder, values);
    let node = builder.reserve_node_id().unwrap();
    let definition = builder
        .unit(node)
        .unwrap()
        .add(None, ty.clone(), ExprKind::input(value))
        .unwrap();
    build(&mut builder, values, node, definition, ty);
    install(&mut builder, node);
    let fragment = builder
        .finish_definition(
            node,
            p::FragmentSink::Noop,
            p::PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            p::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let mut plan =
        p::PlanBuilder::new(p::PlanVersionId::try_new([1; 16]).unwrap()).with_constant_pools(pools);
    plan.add_fragment(fragment).unwrap();
    let plan = plan.finish_observed(&Control).unwrap();
    let fragments = p::extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &BTreeMap::from([(
            p::FragmentId::new(0),
            p::FrozenFragmentPruning::try_new(p::FragmentId::new(0), vec![], &Control).unwrap(),
        )]),
        &BTreeMap::from([(p::FragmentId::new(0), PACKAGE_ADMISSION_FIXTURE)]),
        &Control,
    )
    .unwrap();
    fragments.into_values().next().unwrap()
}

pub(super) struct Uninterrupted;
impl PureCompileControl for Uninterrupted {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
