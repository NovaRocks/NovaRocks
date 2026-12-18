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

// These tests seal actual builtin owners only. They do not claim the Server
// catalogue or the Execution controller's guarded evaluation is complete.

use novarocks_expression::evaluator_view::{UnitStateTemplate, state_template};
use novarocks_expression_types::UnitError;
use novarocks_functions::{PureEngineFunctionCatalog, PureKernelAbi, PurePreparationSource};
use novarocks_local_compiler::testkit::control::*;
use novarocks_local_program::ProgramNodeKind;
use novarocks_scalar_types::{
    ArgumentControl, ControlShape, EvaluationDemand, FunctionInstanceState, FunctionNullBehavior,
    FunctionVolatility, GuardKind, RegionGuard,
};

fn catalogue() -> PureEngineFunctionCatalog {
    crate::catalogue::FUNCTIONS.controls(&["if", "coalesce", "rand"])
}

fn assert_control_call(name: &str, expected: ControlShape, argument_control: ArgumentControl) {
    let functions = catalogue();
    let source = package(&functions, name, Claims::Accurate).unwrap();
    let program = compile(source, &functions).unwrap();
    assert!(program.resolved_calls().calls().is_empty());
    let project = &program.graph().nodes()[program.graph().root().index()];
    let ProgramNodeKind::Project { exprs, .. } = project.kind() else {
        panic!("actual control project")
    };
    let unit = program.unit(exprs[0].unit).unwrap();
    let root = unit.root(exprs[0].root).unwrap();
    assert_eq!(unit.calls().len(), 2);
    let flow = unit.control_flow();
    let parent = &flow.uses()[&root.use_id];
    assert_eq!(parent.control, expected);
    assert_eq!(parent.context.demand, EvaluationDemand::Value);
    let call = &unit.calls()[&root.use_id];
    assert_eq!(call.source(), PurePreparationSource::Frozen);
    assert_eq!(call.implementation().abi, PureKernelAbi::ControlIntrinsicV1);
    assert_eq!(
        call.call_contract().effects().argument_control,
        argument_control
    );
    assert_eq!(
        call.call_contract().effects().null_behavior,
        FunctionNullBehavior::ControlDefined
    );
    assert_eq!(
        call.call_contract().effects().instance_state,
        FunctionInstanceState::None
    );
    let effects = unit.effects()[&root.use_id]
        .for_use(parent.context)
        .unwrap();
    assert_eq!(effects.value_stability, FunctionVolatility::Volatile);
    assert!(effects.has_instance_state);
    assert!(effects.observable_effects.rng_sampling);
    let UnitStateTemplate::ControlIntrinsic {
        scope,
        call: retained,
    } = state_template(unit, root.use_id).unwrap()
    else {
        panic!("actual control intrinsic")
    };
    assert_eq!(scope.occurrence, parent.context.use_id);
    assert!(std::ptr::eq(retained, call.call_contract()));
    let guarded = &flow.uses()[&parent.arguments[1]];
    assert_eq!(guarded.context.demand, EvaluationDemand::Value);
    assert_eq!(
        flow.regions()[&guarded.context.region].guard.unwrap(),
        RegionGuard {
            owner: parent.context.use_id,
            kind: if name == "if" {
                GuardKind::IfThen
            } else {
                GuardKind::CoalesceAfterNull { ordinal: 1 }
            }
        }
    );
    if name == "if" {
        assert_eq!(
            flow.uses()[&parent.arguments[0]].context.demand,
            EvaluationDemand::Value
        );
        let otherwise = &flow.uses()[&parent.arguments[2]];
        assert_ne!(guarded.context.region, otherwise.context.region);
        assert_eq!(
            flow.regions()[&otherwise.context.region]
                .guard
                .unwrap()
                .kind,
            GuardKind::IfElse
        );
    } else {
        assert_eq!(
            flow.uses()[&parent.arguments[0]].context.region,
            parent.context.region
        );
    }
}

#[test]
fn if_compilation_retains_exact_guards_control_abi_and_volatile_child_summary() {
    assert_control_call("if", ControlShape::If, ArgumentControl::If);
}
#[test]
fn coalesce_compilation_retains_after_null_domain_and_volatile_child_summary() {
    assert_control_call(
        "coalesce",
        ControlShape::Coalesce,
        ArgumentControl::Coalesce,
    );
}
#[test]
fn frozen_control_claim_cannot_replace_actual_flow_shape() {
    let functions = catalogue();
    for name in ["if", "coalesce"] {
        assert!(matches!(
            package(&functions, name, Claims::WrongControl),
            Err(UnitError::Invalid {message,..}) if message=="call claim context/control differs from its invocation"
        ));
    }
}
