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

use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionVisibility::Public,
    KernelFailure, PureImplementationId, RowDataError, ScalarCallContract,
    authoring::{
        PureCompileControl, Signature, TypeSpec,
        row::{
            ArgumentValues, Array, ArrayView, Nested, NestedArguments, NestedWriter, RowFailure,
            RowFunction, RowInputs, RowResult, RowWork, Text, TextPreflight, TextWriter,
            kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
    builtin::string_concat_core::{
        ConcatLength, concat_ws_length_observed, emit_concat_ws_observed,
    },
};

use crate::Profile;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let concat = Profile::new("concat", "string-concat-profile-v1")?;
    let item = TypeSpec::Any("T");
    let array = TypeSpec::List(Box::new(item.clone()));
    let mut arrays = concat.row(
        Signature::new(vec![array.clone(); 2], array.clone()),
        MayRaise,
        Concat::Arrays,
    );
    arrays.signature.variadic = true;
    arrays.implementation_id =
        PureImplementationId::try_new("builtin.scalar/concat/array-selected-v1")?;
    arrays.refine_effects = Some(|input, mut effects, _| {
        if input.selected.argument_types.len() > 1 {
            effects.own_row_error = NoRowError;
        }
        Ok(effects)
    });
    let mut append = concat.row(
        Signature::new(vec![array.clone(), item.clone()], array.clone()),
        NoRowError,
        Concat::Append,
    );
    append.implementation_id =
        PureImplementationId::try_new("builtin.scalar/concat/append-selected-v1")?;
    let mut prepend = concat.row(
        Signature::new(vec![item, array.clone()], array),
        NoRowError,
        Concat::Prepend,
    );
    prepend.implementation_id =
        PureImplementationId::try_new("builtin.scalar/concat/prepend-selected-v1")?;
    concat.install(builder, Public, vec![arrays, append, prepend])?;

    let ws = Profile::new("concat_ws", "string-concat-ws-profile-v1")?;
    let separated = ws.row(
        Signature::new(
            vec![TypeSpec::Utf8, TypeSpec::List(Box::new(TypeSpec::Utf8))],
            TypeSpec::Utf8,
        ),
        MayRaise,
        Separated,
    );
    ws.install(builder, Public, vec![separated])
}

fn invalid_argument(message: &'static str) -> RowFailure {
    RowFailure::Data(RowDataError::with_static_reason(
        0,
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
    ))
}

enum Concat {
    Arrays,
    Append,
    Prepend,
}

impl RowFunction for Concat {
    type Inputs = NestedArguments;
    type Output = Array<Nested>;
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
        args: ArgumentValues<'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Self::Output>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        if args.len() == 1 {
            return Err(invalid_argument(
                "There must be two or more arguments to concat",
            ));
        }
        let element = match self {
            Self::Arrays => None,
            Self::Append => Some(1),
            Self::Prepend => Some(0),
        };
        // Each source is a separate append unit, including a single scalar item.
        for position in 0..args.len() {
            let value = args.get(position)?;
            if element == Some(position) {
                out.repeat(value, 1)?;
            } else {
                let Some(array) = value.read::<Array<Nested>>()? else {
                    return Ok(RowResult::Null);
                };
                out.span(&array, 0..array.len())?;
            }
        }
        Ok(RowResult::Value(()))
    }
}

struct Separated;

impl Separated {
    fn length(
        separator: &str,
        values: &ArrayView<'_, '_, Text>,
        work: &RowWork<'_>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let length = concat_ws_length_observed(
            values.len() + 1,
            &mut (),
            |_, index| {
                if index == 0 {
                    Ok(Some(separator))
                } else {
                    values.get(index - 1)?.map(|v| v.as_str()).transpose()
                }
            },
            |_, _| work.charge(1),
            |_, _| work.charge(1),
        )?;
        match length {
            ConcatLength::Null => Ok(RowResult::Null),
            ConcatLength::TooLong => Err(invalid_argument("Concatenated string is too large")),
            ConcatLength::Value(bytes) => Ok(RowResult::Value(bytes)),
        }
    }
}

impl RowFunction for Separated {
    type Inputs = (Text, Array<Text>);
    type Output = Text;
    type State = ();
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (separator, values): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(separator), Some(values)) = (separator, values) else {
            return Ok(RowResult::Null);
        };
        Self::length(separator.as_str()?, &values, work)
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (separator, values): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(separator), Some(values)) = (separator, values) else {
            return Ok(RowResult::Null);
        };
        let separator = separator.as_str()?;
        if out.is_view() {
            let RowResult::Value(length) = Self::length(separator, &values, work)? else {
                return Ok(RowResult::Null);
            };
            out.check_lower_bound(length)?;
        }
        emit_concat_ws_observed(
            values.len() + 1,
            &mut (),
            |_| Ok(separator),
            |_, index| values.get(index - 1)?.map(|v| v.as_str()).transpose(),
            |_, part| out.append(part),
            |_, _| work.charge(1),
        )?;
        Ok(RowResult::Value(()))
    }
}
