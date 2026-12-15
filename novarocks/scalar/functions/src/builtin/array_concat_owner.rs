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

//! Array overloads share a name with the independently contributed row functions.
use std::sync::Arc;

use crate::kernel_control::compile_failure;
use crate::{
    EngineFunctionCatalogBuilder, FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionVisibility, FunctionVolatility, KernelEvaluationControl, KernelFailure,
    PreparedScalarKernel, PureImplementationId, ScalarCallContract, ScalarCallInput,
    ScalarKernelInstance, SelectedValues,
    authoring::{
        ScalarFunctionFacts, ScalarImplementation, ScalarOverload, ScalarPartialDefinition,
        ScalarResultType, Signature, TypeSpec,
    },
};
use novarocks_scalar_types::{
    ArgumentControl, CompileCheckpoints, CompilePhase, FunctionEffectDeclaration,
    FunctionInstanceState, FunctionNullBehavior, ObservableEffects, PureCompileControl,
};

#[derive(Clone, Copy, Debug)]
enum Operation {
    Arrays,
    Append,
    Prepend,
    Join,
}

impl Operation {
    fn element(self) -> Option<usize> {
        match self {
            Self::Append => Some(1),
            Self::Prepend => Some(0),
            _ => None,
        }
    }
    fn overload(self, signature: Signature) -> Result<ScalarOverload, FunctionCatalogError> {
        let identity = match self {
            Self::Arrays => "builtin.scalar/concat/array-selected-v1",
            Self::Append => "builtin.scalar/concat/append-selected-v1",
            Self::Prepend => "builtin.scalar/concat/prepend-selected-v1",
            Self::Join => "builtin.scalar/concat_ws/selected-v1",
        };
        let mut overload = ScalarOverload {
            signature,
            effects: FunctionEffectDeclaration {
                value_stability: FunctionVolatility::Immutable,
                own_row_error: if self.element().is_some() {
                    NoRowError
                } else {
                    MayRaise
                },
                failure_behavior: FunctionFailureBehavior::Propagate,
                null_behavior: FunctionNullBehavior::Strict,
                argument_control: ArgumentControl::OrderedNull,
                instance_state: FunctionInstanceState::None,
                observable_effects: ObservableEffects::NONE,
                environment_dependencies: Box::new([]),
            },
            implementation_id: PureImplementationId::try_new(identity)?,
            support_version: if matches!(self, Self::Join) {
                "string-concat-ws-profile-v1"
            } else {
                "string-concat-profile-v1"
            },
            result_type: Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true })),
            static_row_error: None,
            refine_effects: None,
            implementation: ScalarImplementation::Batch(Box::new(self)),
        };
        if matches!(self, Self::Arrays) {
            overload.signature.variadic = true;
            overload.refine_effects = Some(|input, mut effects, _| {
                if input.selected.argument_types.len() > 1 {
                    effects.own_row_error = NoRowError;
                }
                Ok(effects)
            });
        }
        Ok(overload)
    }
}
pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let item = TypeSpec::Any("T");
    let array = TypeSpec::List(Box::new(item.clone()));
    let facts = |name| ScalarFunctionFacts {
        name,
        visibility: FunctionVisibility::Public,
        description: "",
    };
    builder.register_partial_scalar(
        "legacy-builtin",
        ScalarPartialDefinition {
            facts: facts("concat"),
            overloads: vec![
                Operation::Arrays
                    .overload(Signature::new(vec![array.clone(); 2], array.clone()))?,
                Operation::Append.overload(Signature::new(
                    vec![array.clone(), item.clone()],
                    array.clone(),
                ))?,
                Operation::Prepend.overload(Signature::new(vec![item, array.clone()], array))?,
            ],
        },
    )?;
    builder.register_partial_scalar(
        "legacy-builtin",
        ScalarPartialDefinition {
            facts: facts("concat_ws"),
            overloads: vec![Operation::Join.overload(Signature::new(
                vec![TypeSpec::Utf8, TypeSpec::List(Box::new(TypeSpec::Utf8))],
                TypeSpec::Utf8,
            ))?],
        },
    )
}
impl crate::authoring::BatchScalarFactory for Operation {
    fn prepare(
        &self,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let result = (|| {
            work.step().map_err(compile_failure)?;
            if matches!(self, Self::Join) {
                super::array_concat_ws::validate_profile(&contract)?;
            } else {
                super::array_concat::validate_profile(&contract, self.element(), || {
                    work.step().map_err(compile_failure)
                })?;
            }
            Ok(Arc::new(Prepared {
                operation: *self,
                contract,
            }) as Arc<dyn PreparedScalarKernel>)
        })();
        work.finish_result(result, compile_failure)
    }
}
#[derive(Debug)]
struct Prepared {
    operation: Operation,
    contract: Arc<ScalarCallContract>,
}
impl PreparedScalarKernel for Prepared {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }
    fn permits_selected_row_reuse(&self) -> bool {
        true
    }
    fn supports_scalar_broadcast(&self, ordinal: usize) -> bool {
        matches!(self.operation, Operation::Arrays)
            && ordinal < self.contract.value_argument_types().len()
    }
    fn instance_retained_upper_bound(&self) -> usize {
        size_of::<Instance>()
    }
    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        self.create_instance_with_allocator(None)
    }
    fn create_instance_with_allocator(
        &self,
        host: Option<Arc<dyn crate::AggregateStateAllocator>>,
    ) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        Ok(Box::new(Instance {
            operation: self.operation,
            host,
        }))
    }
}
struct Instance {
    operation: Operation,
    host: Option<Arc<dyn crate::AggregateStateAllocator>>,
}
impl ScalarKernelInstance for Instance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        match self.operation {
            Operation::Join => super::array_concat_ws::evaluate(input, control, self.host.as_ref()),
            op => super::array_concat::evaluate(input, op.element(), control),
        }
    }
    fn retained_bytes(&self) -> usize {
        size_of::<Self>()
    }
}
