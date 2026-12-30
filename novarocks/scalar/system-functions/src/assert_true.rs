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

//! Hidden assertion calls report a row error for each false or null condition.
//! Only the two-argument form shares a diagnostic across the current selection.

use std::{fmt, num::NonZeroU16, sync::Arc};

use arrow_array::{Array, BooleanArray};
use novarocks_failure_types::{
    BoundedDetail, FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use novarocks_functions::{
    AggregateStateAllocator, EngineFunctionCatalogBuilder, EvaluatedArgument,
    EvaluationCheckpoints, FunctionBindingRequest, FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility, KernelEvaluationControl,
    KernelFailure, PureImplementationId, ScalarCallContract, ScalarCallInput, SelectedStrings,
    SelectedValues, Selection,
    authoring::{
        ArgumentControl, BatchAlgorithm, FunctionEffectDeclaration, FunctionInstanceState,
        FunctionNullBehavior, ObservableEffects, PureCompileControl, ScalarFunctionFacts,
        ScalarImplementation, ScalarOverload, ScalarPartialDefinition, ScalarResultType, Signature,
        TypeSpec, batch,
        row::{
            Boolean, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork, boolean_rows,
        },
    },
    internal, invalid,
};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let implementation_id =
        PureImplementationId::try_new("builtin.scalar/assert_true/selected-v1")?;
    let overload = |arguments, implementation, id: &PureImplementationId| ScalarOverload {
        signature: Signature::new(arguments, TypeSpec::Boolean),
        effects: FunctionEffectDeclaration {
            value_stability: FunctionVolatility::Immutable,
            own_row_error: FunctionIntrinsicRowError::MayRaise,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::CalledOnNull,
            argument_control: ArgumentControl::OrderedNull,
            instance_state: FunctionInstanceState::None,
            observable_effects: ObservableEffects::NONE,
            environment_dependencies: Box::new([]),
        },
        implementation_id: id.clone(),
        dependencies: Vec::new(),
        may_raise_invocation_data: false,
        result_type: Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: false })),
        static_row_error: None,
        preimage: None,
        refine_effects: None,
        implementation,
    };
    builder.register_partial_scalar(
        "system",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name: "assert_true",
                visibility: FunctionVisibility::Hidden,
                description: "",
            },
            overloads: vec![
                overload(
                    vec![TypeSpec::Boolean],
                    ScalarImplementation::Row(RowKernelFactory::new(AssertTrue::Ordinary)),
                    &implementation_id,
                ),
                overload(
                    vec![TypeSpec::Boolean, TypeSpec::Utf8],
                    batch(|_, _, _, _| Ok(AssertTrueWithMessage)),
                    &implementation_id,
                ),
            ],
        },
    )?;
    builder.register_partial_scalar(
        "system",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name: "assert_insert_row",
                visibility: FunctionVisibility::Hidden,
                description: "",
            },
            overloads: vec![overload(
                vec![TypeSpec::Boolean],
                ScalarImplementation::Row(RowKernelFactory::new(AssertTrue::Insert)),
                &PureImplementationId::try_new("builtin.scalar/assert_insert_row/selected-v1")?,
            )],
        },
    )?;
    builder.register_partial_scalar(
        "system",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name: "assert_scalar_subquery",
                visibility: FunctionVisibility::Hidden,
                description: "",
            },
            overloads: vec![overload(
                vec![TypeSpec::Boolean],
                ScalarImplementation::Row(RowKernelFactory::new(AssertTrue::ScalarSubquery)),
                &PureImplementationId::try_new(
                    "builtin.scalar/assert_scalar_subquery/selected-v1",
                )?,
            )],
        },
    )
}

const FALSE_MESSAGE: &str = "assert_true failed due to false value";
const NULL_MESSAGE: &str = "assert_true failed due to null value";

#[derive(Debug)]
struct AssertionFailed(BoundedDetail);

impl fmt::Display for AssertionFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0.as_str())
    }
}

impl std::error::Error for AssertionFailed {}

impl FailureProjection for AssertionFailed {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Data,
            FailureReason::new(domain::KERNEL, NonZeroU16::new(422).unwrap()),
        )
    }
}

fn assertion(condition: Option<bool>, message: &str) -> Result<RowResult<bool>, RowFailure> {
    let detail = match condition {
        Some(true) => return Ok(RowResult::Value(true)),
        Some(false) => message,
        None => NULL_MESSAGE,
    };
    Err(RowFailure::data(AssertionFailed(
        BoundedDetail::truncating_display(detail),
    )))
}

#[derive(Debug)]
struct InsertDenied;
impl fmt::Display for InsertDenied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(novarocks_failure_types::kernel_reason::INSERT_ROW_FILTER_MESSAGE)
    }
}
impl std::error::Error for InsertDenied {}
impl FailureProjection for InsertDenied {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Data,
            novarocks_failure_types::kernel_reason::INSERT_ROW_FILTER_VIOLATION,
        )
    }
}

#[derive(Debug)]
struct MultipleRows;
impl fmt::Display for MultipleRows {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Scalar sub-query has returned multiple rows")
    }
}
impl std::error::Error for MultipleRows {}
impl FailureProjection for MultipleRows {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Data,
            novarocks_failure_types::execution_reason::SUBQUERY_MULTIPLE_ROWS,
        )
    }
}

enum AssertTrue {
    Ordinary,
    Insert,
    ScalarSubquery,
}

impl RowFunction for AssertTrue {
    type Inputs = Boolean;
    type Output = Boolean;
    type State = ();

    fn permits_selected_row_reuse(&self, _: &()) -> bool {
        false
    }

    fn supports_scalar_broadcast(&self, _: &(), _: usize) -> bool {
        false
    }

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        condition: Option<bool>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        if condition != Some(true) {
            match self {
                Self::Insert => return Err(RowFailure::data(InsertDenied)),
                Self::ScalarSubquery => return Err(RowFailure::data(MultipleRows)),
                Self::Ordinary => {}
            }
        }
        assertion(condition, FALSE_MESSAGE)
    }
}

struct AssertTrueWithMessage;

fn first_message<'a>(
    message: EvaluatedArgument<'a>,
    selection: Selection<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<&'a str, KernelFailure> {
    let messages = SelectedStrings::bind(message.array())?;
    for (ordinal, row) in selection.iter().enumerate() {
        work.step()?;
        let index = message.value_row(ordinal, row);
        if !messages.is_null(index) {
            return Ok(messages.value(index));
        }
    }
    Ok(FALSE_MESSAGE)
}

impl BatchAlgorithm for AssertTrueWithMessage {
    type State = ();

    fn initialize(&self, _: Option<Arc<dyn AggregateStateAllocator>>) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'a>(
        &self,
        _: &mut (),
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let [condition, message] = input.arguments() else {
            return Err(invalid("assert_true requires a condition and a message"));
        };
        let conditions = condition
            .array()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| internal("assert_true condition is not Boolean"))?;
        let mut shared = None;
        boolean_rows(input, control, |ordinal, row, work| {
            let index = condition.value_row(ordinal, row);
            let value = conditions.is_valid(index).then(|| conditions.value(index));
            // Start at the beginning of this selection, even if the first
            // failure comes after a true row carrying a message.
            if value == Some(false) && shared.is_none() {
                shared = Some(first_message(*message, input.selection(), work)?);
            }
            assertion(value, shared.unwrap_or(FALSE_MESSAGE))
        })
    }
}
