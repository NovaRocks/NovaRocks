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

//! The frozen call mismatch downcasts the private expression error before checking its source.

// These tests seal actual builtin owners only. They do not claim the Server
// catalogue or the Execution controller's guarded evaluation is complete.

use crate::FragmentCompileError;
use crate::testkit::control::*;
use novarocks_expression_types::UnitError;
use novarocks_functions::PureEngineFunctionCatalog;

fn catalogue() -> PureEngineFunctionCatalog {
    crate::fixtures::FUNCTIONS.controls(&["if", "coalesce", "rand"])
}

#[test]
fn structurally_checked_changed_control_facts_fail_exact_owner_frozen_compilation() {
    let functions = catalogue();
    for name in ["if", "coalesce"] {
        assert!(matches!(
            package(&functions, name, Claims::WrongNullBehavior),
            Err(UnitError::Effects(
                novarocks_scalar_types::EffectContractError::ControlMismatch
            ))
        ));
        let source = package(&functions, name, Claims::WrongStability).unwrap();
        let error = compile(source, &functions).unwrap_err();
        let FragmentCompileError::Owner {
            phase: "expressions",
            error,
        } = error
        else {
            panic!("typed expression owner refusal: {error:?}")
        };
        assert!(matches!(
            error.downcast_ref::<crate::expressions::ExpressionLoweringError>(),
            Some(crate::expressions::ExpressionLoweringError::Unit(
                novarocks_expression::ExprCompileError::Specialization(
                    novarocks_functions::FunctionSpecializationFailure::InvalidInput(_)
                )
            ))
        ));
    }
}
