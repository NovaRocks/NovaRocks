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

//! Materialize a successful original DOUBLE literal at a selected MV HLL call.

use arrow::datatypes::DataType;
use novarocks_functions::{
    CastRowResult, CompileKernelControl, EvaluatedArgument, FunctionArgument,
    FunctionBindingRequest, KernelFailure, PreparedCastRecipe, PureCallLifecycle,
};
use novarocks_scalar_types::{CompilePhase, TrinoCastMode, ValueLogicalType};
use novarocks_sql_parser::{Span, ast};

use super::AnalyzerContext;
use crate::{
    analysis::{ExprKind, LiteralValue, TypedExpr, function_argument},
    analyze_error::AnalyzeError,
    binding::SqlFunctionBinding,
};

pub(super) fn materialize_selected_accuracy(
    analyzer: &AnalyzerContext<'_>,
    syntax: &[&ast::Expr],
    arguments: &mut [TypedExpr],
    binding: &SqlFunctionBinding,
) -> Result<(), AnalyzeError> {
    if !matches!(
        binding.aggregate_semantics(),
        Some(
            novarocks_functions::AggregateSemantics::ApproximateDistinct {
                input: novarocks_functions::SketchInput::Hll,
                explicit: true,
            }
        )
    ) {
        return Ok(());
    }
    let ([input, accuracy], [_, ast::Expr::Literal(syntax)]) = (&mut *arguments, syntax) else {
        return Ok(());
    };
    if input.value_type.data_type() != &DataType::Int64
        || input.value_type.logical_type() != ValueLogicalType::Physical
        || accuracy.value_type.data_type() != &DataType::Float64
        || accuracy.value_type.logical_type() != ValueLogicalType::Physical
        || accuracy.value_type.nullable()
    {
        return Ok(());
    }
    let literal = match (&syntax.kind, &accuracy.kind) {
        (ast::LiteralKind::Double(original), ExprKind::Literal(LiteralValue::Float(value)))
            if original.get().to_bits() == value.to_bits() =>
        {
            *value
        }
        (
            ast::LiteralKind::Generic(original),
            ExprKind::Cast {
                expr,
                target,
                decimal_overflow_policy,
                cast_mode,
            },
        ) if original.type_name.eq_ignore_ascii_case("double")
            && target == &DataType::Float64
            && *decimal_overflow_policy == binding.decimal_overflow_policy()
            && *cast_mode == Some(TrinoCastMode::Explicit)
            && matches!(&expr.kind, ExprKind::Literal(LiteralValue::String(value)) if value == &original.value)
            && matches!(
                expr.value_type.data_type(),
                DataType::Utf8 | DataType::Utf8View
            )
            && expr.value_type.logical_type() == ValueLogicalType::Physical
            && !expr.value_type.nullable() =>
        {
            let Some(value) = evaluate_original_cast(analyzer, expr, accuracy, syntax.span)? else {
                // A failing ordinary CAST must remain a row expression. It
                // cannot supply a compile-time precision to the private owner.
                return Ok(());
            };
            value
        }
        _ => return Ok(()),
    };
    let value = crate::constant::admit_syntax_constant(
        &LiteralValue::Float(literal),
        &accuracy.value_type,
        analyzer.constant_policy,
        analyzer.control,
    )
    .map_err(|error| AnalyzeError::function_binding(error.into()).at_type_mismatch(syntax.span))?;

    let accuracy_argument = FunctionArgument::Value {
        value_type: accuracy.value_type.clone(),
        constant: Some(value.clone()),
    };
    if novarocks_functions::builtin::approx_distinct_fixed_precision(2, Some(&accuracy_argument))
        .map_err(|error| {
            AnalyzeError::function_binding(error.into()).at_type_mismatch(syntax.span)
        })?
        .is_none()
    {
        // Preserve the ordinary row-domain behavior of invalid accuracy.
        return Ok(());
    }
    let selected_arguments = [
        function_argument(input, analyzer.constant_policy, analyzer.control)
            .map_err(|error| AnalyzeError::function_binding(error).at_type_mismatch(syntax.span))?,
        accuracy_argument,
    ];
    let selected = analyzer
        .function_catalog
        .select_exact_overload_observed(
            &binding.function_id,
            binding.kind,
            &binding.selected.overload,
            FunctionBindingRequest {
                arguments: &selected_arguments,
                logical_argument_count: selected_arguments.len(),
                expected_result_type: None,
            },
            analyzer.control,
        )
        .map_err(|error| AnalyzeError::function_binding(error).at_type_mismatch(syntax.span))?;
    if selected.as_ref() != &binding.selected {
        return Err(AnalyzeError::internal(
            "original HLL binding changed after DOUBLE literal materialization",
        ));
    }
    analyzer
        .function_catalog
        .admit_call_lifecycle_observed(
            binding.resolved(),
            &selected_arguments,
            PureCallLifecycle::AggregateModifiers {
                distinct: false,
                ordered: false,
            },
            analyzer.control,
        )
        .map_err(|error| AnalyzeError::function_binding(error).at_type_mismatch(syntax.span))?;
    accuracy.kind = ExprKind::Constant(value);
    Ok(())
}

fn evaluate_original_cast(
    analyzer: &AnalyzerContext<'_>,
    source: &TypedExpr,
    result: &TypedExpr,
    span: Span,
) -> Result<Option<f64>, AnalyzeError> {
    let recipe = PreparedCastRecipe::try_new_trino(
        &source.value_type,
        &result.value_type,
        TrinoCastMode::Explicit,
        analyzer.control,
    )
    .map_err(|error| {
        error.control_error().map_or_else(
            || AnalyzeError::internal(error.to_string()).at_type_mismatch(span),
            AnalyzeError::control,
        )
    })?;
    let FunctionArgument::Value {
        constant: Some(source),
        ..
    } = function_argument(source, analyzer.constant_policy, analyzer.control)
        .map_err(|error| AnalyzeError::function_binding(error).at_type_mismatch(span))?
    else {
        return Err(AnalyzeError::internal(
            "original HLL DOUBLE string literal lost its typed input",
        ));
    };
    let control = CompileKernelControl::new(analyzer.control, CompilePhase::FunctionSpecialization);
    match recipe.evaluate_row(EvaluatedArgument::Constant(&source), 0, 0, &control) {
        Ok(CastRowResult::Float64(value)) => Ok(Some(value)),
        Ok(CastRowResult::RowError(_)) => Ok(None),
        Ok(_) => Err(AnalyzeError::internal(
            "original HLL DOUBLE cast returned a different value type",
        )),
        Err(KernelFailure::CompileControl(cause)) => Err(AnalyzeError::control(cause)),
        Err(cause) => Err(AnalyzeError::internal(cause.to_string()).at_type_mismatch(span)),
    }
}
