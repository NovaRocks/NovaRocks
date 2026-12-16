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

use std::fmt;

use novarocks_functions::{
    FunctionBindingRequest, FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility, KernelFailure,
    PureImplementationId, ScalarCallContract,
    authoring::{
        ArgumentControl, CharacterKind, CharacterWidth, FunctionEffectDeclaration,
        FunctionInstanceState, FunctionNullBehavior, ObservableEffects, PureCompileControl,
        ScalarFunctionFacts, ScalarImplementation, ScalarOverload, ScalarPartialDefinition,
        ScalarResultType, Signature, TypeSpec,
        row::{
            Array, BigInt, FailureClass, FailureFact, FailureProjection, NestedWriter, RowFailure,
            RowFunction, RowInputs, RowKernelFactory, RowResult, RowWork, Text, TextValue,
            kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};

pub(super) fn definition() -> Result<ScalarPartialDefinition, FunctionCatalogError> {
    let id = PureImplementationId::try_new("builtin.scalar/split/selected-v1")?;
    let source = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument("x"));
    let delimiter = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument("y"));
    let overload = |arguments, implementation| ScalarOverload {
        dependencies: Vec::new(),
        may_raise_invocation_data: false,
        signature: Signature::new(arguments, TypeSpec::List(Box::new(source.clone()))),
        effects: FunctionEffectDeclaration {
            value_stability: FunctionVolatility::Immutable,
            own_row_error: FunctionIntrinsicRowError::MayRaise,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::Strict,
            argument_control: ArgumentControl::OrderedNull,
            instance_state: FunctionInstanceState::None,
            observable_effects: ObservableEffects::NONE,
            environment_dependencies: Box::new([]),
        },
        implementation_id: id.clone(),
        support_version: "string-split-profile-v1",
        result_type: Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true })),
        static_row_error: None,
        refine_effects: None,
        implementation: ScalarImplementation::Row(implementation),
    };
    Ok(ScalarPartialDefinition {
        facts: ScalarFunctionFacts {
            name: "split",
            visibility: FunctionVisibility::Public,
            description: "",
        },
        overloads: vec![
            overload(
                vec![source.clone(), delimiter.clone()],
                RowKernelFactory::new(Split),
            ),
            overload(
                vec![source.clone(), delimiter, TypeSpec::Int64],
                RowKernelFactory::new(SplitLimit),
            ),
        ],
    })
}

struct Split;
struct SplitLimit;

impl RowFunction for Split {
    type Inputs = (Text, Text);
    type Output = Array<Text>;
    type State = ();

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
        (source, separator): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Array<Text>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some((source, separator)) = source.zip(separator) else {
            return Ok(RowResult::Null);
        };
        split(source, separator, i64::from(i32::MAX), out, work)
    }
}

impl RowFunction for SplitLimit {
    type Inputs = (Text, (Text, BigInt));
    type Output = Array<Text>;
    type State = ();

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
        (source, (separator, limit)): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Array<Text>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(((source, separator), limit)) = source.zip(separator).zip(limit) else {
            return Ok(RowResult::Null);
        };
        split(source, separator, limit, out, work)
    }
}

fn split(
    source: TextValue<'_, '_, '_>,
    separator: TextValue<'_, '_, '_>,
    limit: i64,
    out: &mut NestedWriter<'_, '_, Array<Text>>,
    work: &RowWork<'_>,
) -> Result<RowResult<()>, RowFailure> {
    if limit <= 0 {
        return Err(RowFailure::data(SplitError::NonPositive));
    }
    if limit > i64::from(i32::MAX) {
        return Err(RowFailure::data(SplitError::TooLarge));
    }
    let delimiter = separator.borrowed()?;
    if delimiter.is_empty() {
        return Err(RowFailure::data(SplitError::EmptyDelimiter));
    }
    let text = source.borrowed()?;
    let mut start = 0;
    for _ in 1..limit {
        let Some(offset) = work.opaque(|| text[start..].find(delimiter))? else {
            break;
        };
        let end = start + offset;
        out.element(|slot| slot.borrow(source.region(start..end)?))?;
        start = end + delimiter.len();
    }
    out.element(|slot| slot.borrow(source.region(start..text.len())?))?;
    Ok(RowResult::Value(()))
}

#[derive(Debug)]
enum SplitError {
    NonPositive,
    TooLarge,
    EmptyDelimiter,
}

impl fmt::Display for SplitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NonPositive => "Limit must be positive",
            Self::TooLarge => "Limit is too large",
            Self::EmptyDelimiter => "The delimiter may not be the empty string",
        })
    }
}

impl std::error::Error for SplitError {}
impl FailureProjection for SplitError {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, INVALID_FUNCTION_ARGUMENT)
    }
}
