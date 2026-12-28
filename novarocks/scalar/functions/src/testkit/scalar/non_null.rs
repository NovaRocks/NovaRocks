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

//! One more evaluation of a case with its arguments declared non-NULL.
//!
//! A case that binds nullable arguments often declares a nullable result, so
//! its runs cannot show a successful NULL that the function must not return.

use arrow_array::{Array, ArrayRef};
use arrow_data::ArrayData;
use arrow_schema::DataType;

use crate::testkit::{BoundCall, CallCase, CompileRecorder};
use crate::{EvaluatedArgument, FunctionArgument, FunctionBindingRequest, PurePreparationSource};

use super::{
    CheckContext, CheckFailure, CheckIssue, CheckOperation, NonNullArguments, NonNullRefusal,
    RunReport, ScalarCase, compare, in_operation, runs, scalar_kernel,
};

pub(super) fn check(
    case: &ScalarCase<'_>,
    original: &BoundCall,
    context: &CheckContext,
    allows_wait: bool,
    compare_results: bool,
    runs: &mut Vec<RunReport>,
) -> Result<NonNullArguments, CheckFailure> {
    let context = &CheckContext {
        source: Some(PurePreparationSource::Fresh),
        ..context.at(CheckOperation::Bind)
    };
    if !case.call.request.arguments.iter().any(nullable) {
        return Ok(NonNullArguments::Declared);
    }
    if case
        .arguments
        .iter()
        .any(|argument| matches!(argument, EvaluatedArgument::SelectedColumn(_)))
    {
        return Ok(NonNullArguments::NotRun(NonNullRefusal::CompactArgument));
    }
    let rows = in_operation(context, || Ok(non_null_rows(case)))?;
    if rows.is_empty() {
        return Ok(NonNullArguments::NotRun(NonNullRefusal::NoRow));
    }

    let arguments = in_operation(context, || {
        case.call
            .request
            .arguments
            .iter()
            .map(required_argument)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| context.fail(CheckIssue::Input(error)))
    })?;
    let original_call = &case.call;
    let call = CallCase {
        name: original_call.name,
        catalogue: original_call.catalogue,
        kind: original_call.kind,
        binding: original_call.binding,
        request: FunctionBindingRequest {
            arguments: &arguments,
            ..original_call.request
        },
        context: original_call.context,
        argument_uses: original_call.argument_uses.clone(),
        environment: original_call.environment,
        parameters: original_call.parameters.clone(),
        decimal_overflow_policy: original_call.decimal_overflow_policy,
        proof_scope: original_call.proof_scope,
        preparation: original_call.preparation.clone(),
    };
    let control = CompileRecorder::new(None);
    let bound = match in_operation(context, || Ok(call.bind(&control)))? {
        Ok(bound) => bound,
        Err(error) => {
            return Ok(NonNullArguments::NotRun(NonNullRefusal::Binding(error)));
        }
    };
    if bound.function_id != original.function_id
        || bound.selected.overload != original.selected.overload
    {
        return Ok(NonNullArguments::NotRun(NonNullRefusal::OtherOverload));
    }
    let context = &context.at(CheckOperation::Prepare);
    let prepared = in_operation(context, || {
        call.prepare_fresh(&bound, &control)
            .map_err(|error| context.fail(CheckIssue::Preparation(error)))
    })?;
    let kernel = scalar_kernel(prepared.prepared(), context)?;
    let run = runs::evaluate_rows(case, kernel, context, allows_wait, &rows)?;

    if compare_results {
        let ctx = run.context.at(CheckOperation::Compare);
        in_operation(&ctx, || {
            let declared = kernel.contract().result_type();
            let expected = case
                .expected_values
                .map(|values| with_nested_nullability(values, declared.data_type()))
                .transpose()
                .map_err(|error| ctx.fail(CheckIssue::Input(error.to_string())))?;
            let case = ScalarCase {
                call,
                batch_rows: case.batch_rows,
                arguments: case.arguments,
                result_type: declared,
                expected_values: expected.as_ref(),
                expected_rows: case.expected_rows,
                primary_selection: None,
                primary_arguments: None,
                additional_selection: None,
                broadcast_sources: &[],
                compare_values: case.compare_values,
                runtime_diagnostics: case.runtime_diagnostics,
                additional_runtime_causes: &[],
                allocator: None,
            };
            compare::expected(&case, &run, &ctx)
        })?;
    }
    runs.push(run);
    Ok(NonNullArguments::Checked)
}

fn nullable(argument: &FunctionArgument) -> bool {
    match argument {
        FunctionArgument::Value { value_type, .. } => value_type.nullable(),
        FunctionArgument::CandidateGroup {
            element_type,
            members,
        } => element_type.nullable() || members.iter().any(|member| member.value_type.nullable()),
        FunctionArgument::Lambda { .. } => false,
    }
}

/// A constant carries its own source declaration, which stays as written.
fn required_argument(argument: &FunctionArgument) -> Result<FunctionArgument, String> {
    let mut argument = argument.clone();
    match &mut argument {
        FunctionArgument::Value {
            value_type,
            constant,
        } => {
            if constant
                .as_ref()
                .is_none_or(|constant| !constant.value_type().nullable())
            {
                *value_type = value_type
                    .with_nullable(false)
                    .map_err(|error| error.to_string())?;
            }
        }
        FunctionArgument::CandidateGroup {
            element_type,
            members,
        } => {
            for member in members.iter_mut() {
                if member
                    .constant
                    .as_ref()
                    .is_none_or(|constant| !constant.value_type().nullable())
                {
                    member.value_type = member
                        .value_type
                        .with_nullable(false)
                        .map_err(|error| error.to_string())?;
                }
            }
            if members.iter().all(|member| !member.value_type.nullable()) {
                *element_type = element_type
                    .with_nullable(false)
                    .map_err(|error| error.to_string())?;
            }
        }
        FunctionArgument::Lambda { .. } => {}
    }
    Ok(argument)
}

fn non_null_rows(case: &ScalarCase<'_>) -> Vec<usize> {
    let nulls = case
        .arguments
        .iter()
        .map(|argument| argument.array().logical_nulls())
        .collect::<Vec<_>>();
    (0..case.batch_rows)
        .filter(|&row| {
            case.arguments.iter().zip(&nulls).all(|(argument, nulls)| {
                nulls
                    .as_ref()
                    .is_none_or(|nulls| nulls.is_valid(argument.value_row(row, row)))
            })
        })
        .collect()
}

/// Give the authored values the nested nullable flags of this declaration.
/// Values, offsets and masks stay as written.
fn with_nested_nullability(
    values: &ArrayRef,
    declared: &DataType,
) -> Result<ArrayRef, arrow_schema::ArrowError> {
    fn retype(data: &ArrayData, ty: &DataType) -> Result<ArrayData, arrow_schema::ArrowError> {
        let children = match ty {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::Map(field, _) => vec![field.data_type()],
            DataType::Struct(fields) => fields.iter().map(|field| field.data_type()).collect(),
            DataType::Union(fields, _) => {
                fields.iter().map(|(_, field)| field.data_type()).collect()
            }
            _ => return Ok(data.clone()),
        };
        data.clone()
            .into_builder()
            .data_type(ty.clone())
            .child_data(
                data.child_data()
                    .iter()
                    .zip(children)
                    .map(|(data, ty)| retype(data, ty))
                    .collect::<Result<Vec<_>, _>>()?,
            )
            .build()
    }
    Ok(arrow_array::make_array(retype(
        &values.to_data(),
        declared,
    )?))
}
