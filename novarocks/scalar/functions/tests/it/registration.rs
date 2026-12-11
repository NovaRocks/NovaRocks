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

use std::sync::Arc;

use novarocks_functions::{
    FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionSemantics, FunctionVisibility,
    FunctionVolatility, KernelFailure, PreparedScalarKernel, PureImplementationId,
    ScalarCallContract,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, PureCompileControl, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, Signature, TypeSpec,
        row::{Double, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork},
    },
};

struct Sum;

impl RowFunction for Sum {
    type Inputs = (Double, Double);
    type Output = Double;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (a, b): (Option<f64>, Option<f64>),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        Ok(match a.zip(b) {
            Some((a, b)) => RowResult::Value(a + b),
            None => RowResult::Null,
        })
    }
}

fn batch(
    _: Arc<ScalarCallContract>,
    _: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
    Err(KernelFailure::ResourceExhausted)
}

#[test]
fn scalar_authors_supply_a_row_body_or_a_batch_factory() {
    let effects = FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::NoRowError,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::Strict,
        argument_control: ArgumentControl::OrderedNull,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    };

    let facts = ScalarFunctionFacts {
        name: "scalar_author_sample",
        visibility: FunctionVisibility::Public,
        description: "",
        semantics: FunctionSemantics::from_effects(&effects),
    };
    let declare = |signature, implementation| ScalarOverload {
        signature,
        implementation,
        effects: effects.clone(),
        implementation_id: PureImplementationId::try_new("test/scalar-author/v1").unwrap(),
        support_version: "test-v1",
        result_type: None,
        refine_effects: None,
    };
    let part = ScalarPartialDefinition {
        facts,
        overloads: vec![
            declare(
                Signature::new(
                    vec![TypeSpec::Float64, TypeSpec::Float64],
                    TypeSpec::Float64,
                ),
                ScalarImplementation::Row(RowKernelFactory::new(Sum)),
            ),
            declare(
                Signature::new(vec![TypeSpec::Int64, TypeSpec::Int64], TypeSpec::Int64),
                ScalarImplementation::Batch(Box::new(batch)),
            ),
        ],
    };
    assert!(matches!(
        part.overloads[0].implementation,
        ScalarImplementation::Row(_)
    ));
    assert!(matches!(
        part.overloads[1].implementation,
        ScalarImplementation::Batch(_)
    ));
}
