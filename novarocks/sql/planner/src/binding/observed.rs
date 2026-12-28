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

//! Borrowed complete binding facts shared by bucketing and exact comparison.
//! Traversal scratch and immutable handles are not a host allocation grant.

use super::{JsonPathIdentity, SqlFunctionBinding};
use crate::compiler::SqlCompileError;
use novarocks_function_types::json_path::{
    JsonPathDispatch, JsonPathInputFormat, JsonPathOutput, JsonPathPolicy, JsonPathRows,
    JsonPathScalarRecipe,
};
use novarocks_functions::{ConstantError, FunctionArgumentType, FunctionResultType};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, FunctionValueType, PureCompileControl,
};
use std::{collections::hash_map::DefaultHasher, hash::Hasher};

pub(crate) enum BindingField<'a> {
    Number(u128),
    Bytes(&'a [u8]),
    ValueType(&'a FunctionValueType),
}

// Keep this order identical to the scalar interner's original token author.
pub(crate) fn visit_fields<'a, E>(
    binding: &'a SqlFunctionBinding,
    mut visit: impl FnMut(BindingField<'a>) -> Result<(), E>,
) -> Result<(), E> {
    use BindingField::{Bytes, Number, ValueType};
    visit(Number(binding.decimal_overflow_policy() as u128))?;
    visit(Bytes(binding.function_id.as_str().as_bytes()))?;
    visit(Number(binding.kind as u128))?;
    visit(Number(binding.semantics.volatility as u128))?;
    visit(Number(binding.semantics.argument_evaluation as u128))?;
    visit(Number(binding.semantics.failure_behavior as u128))?;
    visit(Number(binding.semantics.intrinsic_row_error as u128))?;
    visit(Number(binding.logical_argument_count as u128))?;
    visit(Bytes(binding.selected.overload.as_str().as_bytes()))?;
    visit(Number(binding.selected.argument_types.len() as u128))?;
    for ty in &binding.selected.argument_types {
        match ty {
            FunctionArgumentType::Value(ty) => {
                visit(Number(0))?;
                visit(ValueType(ty))?;
            }
            FunctionArgumentType::CandidateGroup { element_type } => {
                visit(Number(2))?;
                visit(ValueType(element_type))?;
            }
            FunctionArgumentType::Lambda {
                parameter_types,
                result_type,
            } => {
                visit(Number(1))?;
                visit(Number(parameter_types.len() as u128))?;
                for ty in parameter_types {
                    visit(ValueType(ty))?;
                }
                visit(ValueType(result_type))?;
            }
        }
    }
    match &binding.selected.result_type {
        FunctionResultType::Scalar(ty) => {
            visit(Number(0))?;
            visit(ValueType(ty))?;
        }
        FunctionResultType::Relation(types) => {
            visit(Number(1))?;
            visit(Number(types.len() as u128))?;
            for ty in types {
                visit(ValueType(ty))?;
            }
        }
    }
    visit(Number(u128::from(binding.selected.aggregate.is_some())))?;
    if let Some(aggregate) = &binding.selected.aggregate {
        visit(ValueType(&aggregate.intermediate_type))?;
        visit(Bytes(aggregate.state_format.as_str().as_bytes()))?;
    }
    if binding.declared_scalar_invocation_data {
        // Positive facts append a token; old undeclared bindings retain their
        // exact original traversal and callback sequence.
        visit(Number(u128::MAX))?;
    }
    if let Some(path) = &binding.0.facts.json_path_identity {
        visit(Number(u128::MAX - 1))?;
        visit_path(path, &mut visit)?;
    }
    use novarocks_scalar_types::SemanticParameterValue;
    for (reference, value) in binding.statement_time_parameters() {
        visit(Number(reference.expected_key as u128))?;
        visit(Number(reference.id.get().into()))?;
        match value {
            SemanticParameterValue::StatementStartUtc(start) => {
                visit(Number(start.seconds() as u128))?;
                visit(Number(start.nanos().into()))?;
            }
            SemanticParameterValue::TimeZone(zone) => visit(Number(zone.raw().into()))?,
            SemanticParameterValue::Locale(locale) => visit(Number(locale as u128))?,
        }
    }
    Ok(())
}

fn visit_path<'a, E>(
    path: &'a JsonPathIdentity,
    visit: &mut impl FnMut(BindingField<'a>) -> Result<(), E>,
) -> Result<(), E> {
    use BindingField::{Bytes, Number, ValueType};
    visit(Bytes(path.path.as_bytes()))?;
    match &path.policy {
        JsonPathPolicy::Exists { on_error } => {
            visit(Number(0))?;
            visit(Number(*on_error as u128))?;
        }
        JsonPathPolicy::Value {
            on_empty,
            on_error,
            conversion,
        } => {
            visit(Number(1))?;
            visit(Number(*on_empty as u128))?;
            visit(Number(*on_error as u128))?;
            visit_dispatch(conversion, visit)?;
        }
        JsonPathPolicy::Items { on_error, nested } => {
            visit(Number(3))?;
            visit(Number(*on_error as u128))?;
            visit(Number(u128::from(nested.is_some())))?;
            if let Some(nested) = nested {
                visit(Number(u128::from(nested.outer)))?;
                visit_rows(&nested.rows, visit)?;
            }
        }
        JsonPathPolicy::Query {
            on_empty,
            on_error,
            wrapper,
            output,
        } => {
            visit(Number(2))?;
            visit(Number(*on_empty as u128))?;
            visit(Number(*on_error as u128))?;
            visit(Number(*wrapper as u128))?;
            match output {
                JsonPathOutput::JsonValue => visit(Number(0))?,
                JsonPathOutput::Text { omit_quotes } => {
                    visit(Number(1))?;
                    visit(Number(u128::from(*omit_quotes)))?;
                }
                JsonPathOutput::Binary {
                    encoding,
                    omit_quotes,
                } => {
                    visit(Number(2))?;
                    visit(Number(*encoding as u128))?;
                    visit(Number(u128::from(*omit_quotes)))?;
                }
            }
        }
    }
    visit(Number(path.inputs.len() as u128))?;
    for input in &path.inputs {
        match input.format {
            JsonPathInputFormat::JsonValue => visit(Number(0))?,
            JsonPathInputFormat::Text => visit(Number(1))?,
            JsonPathInputFormat::Binary(encoding) => {
                visit(Number(2))?;
                visit(Number(encoding as u128))?;
            }
            JsonPathInputFormat::SqlValue => visit(Number(3))?,
        }
        visit(ValueType(&input.value_type))?;
    }
    visit(Number(path.children.len() as u128))?;
    for child in &path.children {
        visit_path(child, visit)?;
    }
    Ok(())
}

fn visit_rows<'a, E>(
    rows: &'a JsonPathRows,
    visit: &mut impl FnMut(BindingField<'a>) -> Result<(), E>,
) -> Result<(), E> {
    let (kind, members) = match rows {
        JsonPathRows::Path => (0, &[][..]),
        JsonPathRows::Union(members) => (1, &members[..]),
        JsonPathRows::Cross(members) => (2, &members[..]),
    };
    visit(BindingField::Number(kind))?;
    visit(BindingField::Number(members.len() as u128))?;
    for member in members {
        visit_rows(member, visit)?;
    }
    Ok(())
}

fn visit_dispatch<'a, E>(
    dispatch: &'a JsonPathDispatch,
    visit: &mut impl FnMut(BindingField<'a>) -> Result<(), E>,
) -> Result<(), E> {
    use BindingField::Number;
    match dispatch {
        JsonPathDispatch::Static(recipe) => {
            visit(Number(0))?;
            visit_recipe(&recipe.operation, visit)?;
            visit(Number(recipe.conversions.len() as u128))?;
            for conversion in &recipe.conversions {
                visit(Number(u128::from(conversion.is_some())))?;
                if let Some(conversion) = conversion {
                    visit_recipe(conversion, visit)?;
                }
            }
        }
        JsonPathDispatch::Dynamic(recipe) => {
            visit(Number(1))?;
            visit(Number(recipe.domain as u128))?;
            visit(Number(recipe.rules as u128))?;
            visit(Number(recipe.failure as u128))?;
        }
    }
    visit(Number(dispatch.environment().len() as u128))?;
    for parameter in dispatch.environment() {
        visit(Number(parameter.id.get().into()))?;
        visit(Number(parameter.expected_key as u128))?;
    }
    Ok(())
}

fn visit_recipe<'a, E>(
    recipe: &'a JsonPathScalarRecipe,
    visit: &mut impl FnMut(BindingField<'a>) -> Result<(), E>,
) -> Result<(), E> {
    use BindingField::{Bytes, Number, ValueType};
    visit(Bytes(recipe.function.as_str().as_bytes()))?;
    visit(Bytes(recipe.overload.as_str().as_bytes()))?;
    visit(Number(recipe.arguments.len() as u128))?;
    for argument in &recipe.arguments {
        visit(ValueType(argument))?;
    }
    visit(ValueType(&recipe.result))
}

fn checked<T>(
    phase: CompilePhase,
    control: &dyn PureCompileControl,
    body: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, SqlCompileError>,
) -> Result<T, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, phase)?;
    let result = body(&mut work);
    if matches!(
        &result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    work.finish()?;
    result
}

impl SqlFunctionBinding {
    /// Process-local bucket only; callers must use observed exact equality.
    pub(crate) fn fingerprint_observed(
        &self,
        phase: CompilePhase,
        control: &dyn PureCompileControl,
    ) -> Result<u64, SqlCompileError> {
        checked(phase, control, |work| {
            let mut hash = DefaultHasher::new();
            visit_fields(self, |field| {
                match field {
                    BindingField::Number(value) => {
                        hash.write_u8(0);
                        hash.write_u128(value);
                        work.step()?;
                    }
                    BindingField::Bytes(bytes) => {
                        hash.write_u8(1);
                        hash.write_usize(bytes.len());
                        work.step()?;
                        for chunk in bytes.chunks(1024) {
                            hash.write(chunk);
                            work.step()?;
                        }
                    }
                    BindingField::ValueType(ty) => {
                        hash.write_u8(2);
                        hash.write_u8(ty.logical_type() as u8);
                        hash.write_u8(u8::from(ty.nullable()));
                        work.step()?;
                        let carrier =
                            novarocks_scalar_types::arrow_data_type_fingerprint_with_profile_observed::<
                                ConstantError,
                            >(ty.data_type(), novarocks_scalar_types::ArrowTypeProfile::CanonicalValue, &mut || {
                                work.step().map_err(Into::into)
                            })
                            .map_err(SqlCompileError::from)?;
                        hash.write_u64(carrier);
                        work.step()?;
                    }
                }
                Ok::<_, SqlCompileError>(())
            })?;
            Ok(hash.finish())
        })
    }

    pub(crate) fn equals_observed(
        &self,
        other: &Self,
        phase: CompilePhase,
        control: &dyn PureCompileControl,
    ) -> Result<bool, SqlCompileError> {
        checked(phase, control, |work| {
            // Borrow references only; no binding/type/backing clone or Debug.
            let mut left = Vec::new();
            let mut right = Vec::new();
            visit_fields(self, |field| {
                left.push(field);
                work.step().map_err(SqlCompileError::from)
            })?;
            visit_fields(other, |field| {
                right.push(field);
                work.step().map_err(SqlCompileError::from)
            })?;
            let same_length = left.len() == right.len();
            work.step()?;
            if !same_length {
                return Ok(false);
            }
            for (left, right) in left.iter().zip(&right) {
                let same = match (left, right) {
                    (BindingField::Number(a), BindingField::Number(b)) => {
                        let same = a == b;
                        work.step()?;
                        same
                    }
                    (BindingField::Bytes(a), BindingField::Bytes(b)) => {
                        let same_length = a.len() == b.len();
                        work.step()?;
                        if !same_length {
                            return Ok(false);
                        }
                        for (a, b) in a.chunks(1024).zip(b.chunks(1024)) {
                            let same = a == b;
                            work.step()?;
                            if !same {
                                return Ok(false);
                            }
                        }
                        true
                    }
                    (BindingField::ValueType(a), BindingField::ValueType(b)) => a
                        .exactly_equals_observed::<ConstantError>(b, || {
                            work.step().map_err(Into::into)
                        })
                        .map_err(SqlCompileError::from)?,
                    _ => {
                        work.step()?;
                        false
                    }
                };
                if !same {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }
}

#[cfg(test)]
mod tests;
