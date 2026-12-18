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

//! Observe the uncommitted expression table, mutated constant and exact component callback positions.

use crate::FragmentCompileError;
use crate::expressions::{ExpressionLoweringError, LoweredExpressions};
use crate::testkit::cells::cast_package;
use crate::testkit::fragment::*;
use crate::testkit::values::*;
use crate::values::lower_values;
use arrow_array::{Array, ArrayRef, Int64Array, StructArray};
use arrow_schema::{DataType, Field};
use novarocks_expression::{EvaluationEnvironment, ScopeLayouts, StaticExprKind};
use novarocks_expression_types::{BoundExprSetBuilder, ExprKind, RootScope, UnitLimits};
use novarocks_functions::ConstantValue;
use novarocks_local_program::{ProgramNodeKind, ProgramRootRef, SlotId};
use novarocks_physical_plan::{
    ConstantPoolId, ConstantPools, ConstantReference, FragmentPackage, NodeId, PlanLimits,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
    SemanticParameters, ValueLogicalType,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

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
                &crate::test_catalogue::rng_subset(),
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
        &crate::test_catalogue::rng_subset(),
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    lowered.units[reference.unit.index()] = Some(compiled);
}
fn direct(
    package: &FragmentPackage,
    lowered: &LoweredExpressions,
    control: &dyn PureCompileControl,
) -> Result<(ProgramNodeKind, novarocks_local_program::StaticLayout), FragmentCompileError> {
    let node = &package.fragment().nodes()[&NodeId::new(u32::MAX)];
    let slots: Vec<_> = (0..node.output.columns.len())
        .map(|index| SlotId::new(index as u32))
        .collect();
    lower_values(package, node, lowered, &slots, control)
}
fn is_control(error: FragmentCompileError, cause: CompileControlError) {
    assert!(matches!(error, FragmentCompileError::Control(actual) if actual == cause));
}

#[test]
fn values_original_control_every_materialization_callback_success_and_ordinary_tail() {
    let source = integer_pool();
    let package = build(
        std::slice::from_ref(&source),
        &[vec![(0, 1)], vec![(0, 2)]],
        &[0],
        false,
    );
    let lowered = lower(&package, &Control::good()).unwrap();
    let mut wrong = lower(&package, &Control::good()).unwrap();
    let first = *wrong
        .roots(NodeId::new(u32::MAX))
        .unwrap()
        .values()
        .next()
        .unwrap();
    let ty = FunctionValueType::new(DataType::Int64, true);
    replace_constant(
        &mut wrong,
        first,
        ConstantValue::from_i64(
            Arc::new(ty.try_to_field("wrong").unwrap()),
            ty,
            42,
            policy(),
            CompilePhase::Validate,
            &Control::good(),
        )
        .unwrap(),
    );
    for (lowered, ordinary) in [(&lowered, false), (&wrong, true)] {
        let baseline = Control::good();
        let result = direct(&package, lowered, &baseline);
        if ordinary {
            assert!(matches!(
                result,
                Err(FragmentCompileError::Invalid(
                    "Values cell full type differs from output"
                ))
            ));
        } else {
            assert!(result.is_ok());
        }
        let trace = baseline.trace();
        assert!(trace.last().unwrap().1 > 0 || !ordinary);
        for position in 1..=trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let refused = Control::refusing(position, cause.clone());
                is_control(direct(&package, lowered, &refused).unwrap_err(), cause);
                assert_eq!(refused.trace(), trace[..position]);
            }
        }
    }
}

#[test]
fn values_wide_real_rows_observe_quantum_and_preserve_all_rows() {
    let source = integer_pool();
    let rows = vec![vec![(0, 1)]; 320];
    let package = build(std::slice::from_ref(&source), &rows, &[0], false);
    let lowered = lower(&package, &Control::good()).unwrap();
    let baseline = Control::good();
    let (kind, _) = direct(&package, &lowered, &baseline).unwrap();
    let ProgramNodeKind::Values { values } = kind else {
        panic!("values")
    };
    assert_eq!(values.batch().unwrap().num_rows(), 320);
    assert!(
        values
            .batch()
            .unwrap()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .iter()
            .all(|value| *value == 42)
    );
    let trace = baseline.trace();
    let positions: Vec<_> = trace
        .iter()
        .enumerate()
        .filter_map(|(index, (_, units))| (*units == 256).then_some(index + 1))
        .collect();
    assert!(!positions.is_empty());
    for position in positions.into_iter().chain([1, trace.len()]) {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let refused = Control::refusing(position, cause.clone());
            is_control(direct(&package, &lowered, &refused).unwrap_err(), cause);
            assert_eq!(refused.trace(), trace[..position]);
        }
    }
}

#[test]
fn values_cross_pool_nested_copy_keeps_exact_fields_values_and_control_failures() {
    let field = Arc::new(Field::new("payload", DataType::Int64, false).with_metadata(
        HashMap::from([("nested.unknown".into(), "keep-cross-pool".into())]),
    ));
    let array: ArrayRef = Arc::new(StructArray::new(
        vec![field].into(),
        vec![Arc::new(Int64Array::from(vec![10, 20]))],
        None,
    ));
    let first = checked_pool(array.clone(), false, ValueLogicalType::Physical);
    let second = checked_pool(array, false, ValueLogicalType::Physical);
    assert_ne!(first.backing_identity(), second.backing_identity());
    let package = build(&[first, second], &[vec![(0, 1)], vec![(1, 0)]], &[0], false);
    let lowered = lower(&package, &Control::good()).unwrap();
    let baseline = Control::good();
    let (kind, _) = direct(&package, &lowered, &baseline).unwrap();
    let ProgramNodeKind::Values { values } = kind else {
        panic!("Values");
    };
    let output = values
        .batch()
        .unwrap()
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(
        output.data_type(),
        package
            .fragment()
            .values()
            .values()
            .next()
            .unwrap()
            .ty
            .data_type()
    );
    assert_eq!(
        output
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[20, 10]
    );
    assert_eq!(output.fields()[0].name(), "payload");
    assert!(!output.fields()[0].is_nullable());
    // Values exposes the frozen, metadata-free execution layout. The copy
    // owner preserves source annotations before this sole normalization step.
    assert!(output.fields()[0].metadata().is_empty());
    let trace = baseline.trace();
    for position in 1..=trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control::refusing(position, cause.clone());
            is_control(direct(&package, &lowered, &control).unwrap_err(), cause);
            assert_eq!(control.trace(), trace[..position]);
        }
    }
}

#[test]
fn values_cast_cells_observe_every_original_compile_refusal() {
    let package = cast_package(false);
    let lowered = lower(&package, &Control::good()).unwrap();
    let baseline = Control::good();
    let (kind, _) = direct(&package, &lowered, &baseline).unwrap();
    assert!(
        matches!(kind, ProgramNodeKind::Values { values } if values.dynamic_cells().len() == 3)
    );
    let trace = baseline.trace();
    for position in 1..=trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let refused = Control::refusing(position, cause.clone());
            is_control(direct(&package, &lowered, &refused).unwrap_err(), cause);
            assert_eq!(refused.trace(), trace[..position]);
        }
    }
}
