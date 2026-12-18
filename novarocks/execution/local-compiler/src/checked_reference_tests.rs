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

use super::*;
use crate::testkit::fragment::*;
use arrow_array::{Array, ArrayRef, Int64Array, StructArray};
use arrow_schema::{DataType, Field};
use novarocks_expression::{EvaluationEnvironment, ScopeLayouts, StaticExprKind};
use novarocks_expression_types::{BoundExprSetBuilder, ExprKind, RootScope, UnitLimits};
use novarocks_functions::ConstantPool;
use novarocks_functions::{ConstantValue, PureEngineFunctionCatalog};
use novarocks_local_program::ProgramRootRef;
use novarocks_physical_plan::{
    ConstantPoolId, ConstantPools, ConstantReference, FragmentBuilder, FragmentCuts, FragmentId,
    FragmentPackage, FragmentPackageInput, FragmentSink, FrozenFragmentPruning, NodeId,
    PipelineDopDomain, PlanLimits, PlanVersionId, ResultField, ResultPort, ValueOrigin,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand, FunctionValueType,
    PureCompileControl, SemanticParameters,
};
use std::collections::HashMap;
fn functions() -> PureEngineFunctionCatalog {
    crate::test_catalogue::rng_subset()
}

fn lower(
    package: &FragmentPackage,
    control: &dyn PureCompileControl,
) -> Result<LoweredExpressions, crate::FragmentCreationError<std::convert::Infallible>> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let mut lowered =
        LoweredExpressions::new::<std::convert::Infallible>(package, None, &mut work)?;
    for node in package.fragment().nodes().values() {
        if let Some(unit) = &node.expressions {
            assert!(
                unit.ports().is_empty(),
                "the direct Values component fixtures have no runtime input"
            );
            let compiled = novarocks_expression::compile_expr_set_pure(
                unit,
                EvaluationEnvironment {
                    constants: package.constants(),
                    parameters: package.parameters(),
                },
                ScopeLayouts {
                    ports: &[],
                    all_ports: None,
                },
                policy(),
                &functions(),
                &mut work,
            )
            .map_err(ExpressionLoweringError::from)?;
            lowered.units[lowered.node_units[&node.id].index()] = Some(compiled);
        }
    }
    work.finish()?;
    Ok(lowered)
}
/// The negative Values component receives another genuine immutable unit.
/// It has a different actual typed CV, rather than mutating the published unit.
fn replace_constant(
    lowered: &mut LoweredExpressions,
    reference: ProgramRootRef,
    value: ConstantValue,
) {
    let original = lowered.units[reference.unit.index()].as_ref().unwrap();
    let mut pools = ConstantPools::empty();
    let mut builder = BoundExprSetBuilder::new(UnitLimits {
        expression_semantic_depth: PlanLimits::FROZEN.expression_semantic_depth,
    });
    for (ordinal, root) in original.roots().iter().enumerate() {
        let actual = if ordinal == reference.root.get() as usize {
            value.clone()
        } else {
            let StaticExprKind::Constant(value) =
                original.definitions().node(root.definition).unwrap().kind()
            else {
                panic!("constant Values fixture")
            };
            value.clone()
        };
        let pool = ConstantPoolId::new(ordinal as u32);
        pools.insert(pool, actual.pool().clone()).unwrap();
        let definition = builder
            .add(
                None,
                actual.value_type().clone(),
                ExprKind::Constant(ConstantReference {
                    pool,
                    ordinal: actual.ordinal(),
                }),
            )
            .unwrap();
        builder
            .root(definition, root.demand, RootScope::AllPorts)
            .unwrap();
    }
    let control = Control::good();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    let unit = builder
        .seal(vec![], &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let compiled = novarocks_expression::compile_expr_set_pure(
        &unit,
        EvaluationEnvironment {
            constants: &pools,
            parameters: &parameters,
        },
        ScopeLayouts {
            ports: &[],
            all_ports: None,
        },
        policy(),
        &functions(),
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    lowered.units[reference.unit.index()] = Some(compiled);
}
#[path = "values_lowering_tests.rs"]
pub(crate) mod values_lowering_tests;

#[path = "sort_lowering_tests.rs"]
mod sort_lowering_tests;

#[path = "topn_lowering_tests.rs"]
mod topn_lowering_tests;
