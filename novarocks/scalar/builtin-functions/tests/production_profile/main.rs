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

//! This target runs against the whole release dependency graph with development
//! controls disabled. The regular integration target depends on the testkit.

use arrow_schema::DataType;
use novarocks_functions::*;
use novarocks_scalar_types::{
    CallProofScope, CompileControlError, CompilePhase, DecimalOverflowPolicy, EvaluationDemand,
    EvaluationRegionId, ExpressionEffectContext, ExpressionUseId, PureCompileControl,
    SemanticParameters,
};
use std::sync::Arc;

struct Control(bool);
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::FunctionSpecialization);
        if self.0 && units > 0 {
            Err(CompileControlError::Cancelled)
        } else {
            Ok(())
        }
    }
}

fn verify(
    name: &str,
    inputs: Vec<DataType>,
    result: FunctionValueType,
    foreign: FunctionValueType,
) {
    let catalog = novarocks_builtin_functions::builtin_engine_function_catalog();
    let arguments = inputs
        .into_iter()
        .map(|ty| FunctionArgument::Value {
            value_type: FunctionValueType::new(ty, false),
            constant: None,
        })
        .collect::<Vec<_>>();
    let request = FunctionBindingRequest {
        logical_argument_count: arguments.len(),
        arguments: &arguments,
        expected_result_type: None,
    };
    let control = Control(false);
    let bound = catalog
        .resolve_bound_user(name, FunctionKind::Scalar, request, &control)
        .unwrap();
    let selected = bound.selected;
    assert_eq!(selected.result_type, FunctionResultType::Scalar(result));
    let decl = catalog
        .pure_overload_declaration_observed(
            &bound.function_id,
            bound.kind,
            &selected.overload,
            &control,
        )
        .unwrap();
    let admit = |selection: &FunctionBindingSelection, control: &Control| {
        decl.admit_selected_profile_observed(selection, arguments.len(), control)
    };
    admit(&selected, &control).unwrap();
    assert!(matches!(
        admit(&selected, &Control(true)),
        Err(FunctionBindingError::Control(
            CompileControlError::Cancelled
        ))
    ));
    let mut stale = selected.clone();
    stale.result_type = FunctionResultType::Scalar(foreign);
    assert!(
        matches!(admit(&stale,&control),Err(FunctionBindingError::UnavailableImplementation(key)) if key==selected.overload)
    );
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(1),
        region: EvaluationRegionId::new(1),
        demand: EvaluationDemand::Value,
    };
    let uses = (0..arguments.len())
        .map(|i| Some(ExpressionUseId::new(i as u32 + 2)))
        .collect::<Vec<_>>();
    let parameters = SemanticParameters::default();
    let prepare = |selected: FunctionBindingSelection| {
        let selected = Arc::new(selected);
        catalog.prepare_fresh_selected(
            CallEffectInput {
                context: context.into(),
                argument_uses: CallArgumentUses::SelectedChannels(&uses),
                function_id: &bound.function_id,
                kind: bound.kind,
                selected: &selected,
                request,
                environment: &[],
                parameters: &parameters,
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Unconditional,
            },
            Arc::clone(&selected),
            PureCallPreparation::Scalar {
                arguments: ScopedExpressionEffects::pure_value(context),
            },
            &control,
        )
    };
    prepare(selected).unwrap();
    assert!(prepare(stale).is_err());
}

#[test]
fn length_checks_the_original_result_nullability() {
    verify(
        "length",
        vec![DataType::Utf8View],
        FunctionValueType::new(DataType::Int64, false),
        FunctionValueType::new(DataType::Int64, true),
    );
}

#[test]
fn rpad_checks_the_original_result_layout() {
    verify(
        "rpad",
        vec![DataType::Utf8View, DataType::Int64, DataType::Utf8View],
        FunctionValueType::new(DataType::Utf8View, true),
        FunctionValueType::new(DataType::Utf8, true),
    );
}

#[cfg(not(novarocks_dev_controls))]
#[test]
fn production_profile_has_no_debug_assertions() {
    const {
        assert!(!cfg!(debug_assertions));
    }
}
