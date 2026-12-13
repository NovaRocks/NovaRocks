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

// Design: ADR-0280 (docs/adr/ADR-0280-scalar-effects-and-relational-evaluation-demand-govern-sql-rewrites.md)
use crate::binding::SqlFunctionBinding;
use crate::compiler::selected_scalar_call::{PlannedConversion, plan_conversion};
use crate::compiler::{SqlCompileError, SqlFunctionCatalog};
use novarocks_functions::{
    CastPrepareError, FunctionBindingError, FunctionSpecializationFailure, PreparedCastRecipe,
    ResolvedFunctionBinding, StaticScalarCallEffects,
};
use novarocks_scalar_types::{
    ArgumentControl, CompileCheckpoints, CompileControlError, CompilePhase, ExpressionEffects,
    FunctionValueType, FunctionVolatility, ObservableEffects, PureCompileControl, TrinoCastMode,
};

/// Definition facts are independent of a use's position. A rewrite must
/// still prove its own demand, input and NULL domain at that position.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ScalarEffects {
    pub(crate) expression: ExpressionEffects,
    pub(crate) permits_filter_row_elimination: bool,
    pub(crate) has_internal_assertion: bool,
}

impl ScalarEffects {
    pub(crate) const PURE: Self = Self::primitive(ExpressionEffects::PURE_VALUE);
    pub(crate) const UNKNOWN: Self = Self {
        expression: ExpressionEffects {
            value_stability: FunctionVolatility::Volatile,
            may_raise_row_error: true,
            may_raise_invocation_data: true,
            has_instance_state: true,
            observable_effects: ObservableEffects {
                warnings: true,
                ..ObservableEffects::NONE
            },
        },
        permits_filter_row_elimination: false,
        has_internal_assertion: false,
    };

    const fn primitive(expression: ExpressionEffects) -> Self {
        Self {
            expression,
            permits_filter_row_elimination: !expression.may_raise_invocation_data,
            has_internal_assertion: false,
        }
    }

    pub(crate) fn join(self, child: Self) -> Self {
        Self {
            expression: self.expression.join(child.expression),
            permits_filter_row_elimination: self.permits_filter_row_elimination
                && child.permits_filter_row_elimination,
            has_internal_assertion: self.has_internal_assertion || child.has_internal_assertion,
        }
    }

    pub(crate) const fn may_raise_data(self) -> bool {
        self.expression.may_raise_row_error || self.expression.may_raise_invocation_data
    }

    /// An internal check must still run when its value is demanded.
    pub(crate) const fn may_fail(self) -> bool {
        self.may_raise_data() || self.has_internal_assertion
    }

    /// A deterministic expression can still fail. Moving it requires a
    /// separate proof about which rows demand it at the new position.
    pub(crate) const fn is_deterministic(self) -> bool {
        !self.expression.value_stability.is_volatile()
            && !self.expression.has_instance_state
            && self.expression.observable_effects.is_empty()
    }

    /// A later filter can omit this occurrence only if the omission cannot
    /// hide a required error, effect, or internal check on a rejected row.
    pub(crate) const fn can_skip_for_earlier_filter(self) -> bool {
        !self.has_internal_assertion
            && self.permits_filter_row_elimination
            && self.expression.permits_earlier_evaluation()
    }

    pub(crate) const fn can_share(self) -> bool {
        !self.has_internal_assertion
            && self.expression.permits_earlier_evaluation()
            && self.expression.value_stability.is_replica_deterministic()
    }
}

pub(crate) struct ScalarEffectQuery<'a> {
    pub(crate) functions: Option<&'a dyn SqlFunctionCatalog>,
    pub(crate) control: &'a dyn PureCompileControl,
}

type Result<T> = std::result::Result<T, SqlCompileError>;

impl ScalarEffectQuery<'_> {
    pub(crate) fn scalar_call(
        &self,
        binding: &SqlFunctionBinding,
    ) -> Result<Option<StaticScalarCallEffects>> {
        if self.functions.is_none() || binding.json_path().is_some() {
            return Ok(binding.static_scalar_effects());
        }
        self.selected_call(binding.resolved())
    }

    pub(crate) fn selected_call(
        &self,
        binding: &ResolvedFunctionBinding,
    ) -> Result<Option<StaticScalarCallEffects>> {
        let Some(functions) = self.functions else {
            return Ok(None);
        };
        let declaration = match functions.pure_overload_declaration_observed(
            &binding.function_id,
            binding.kind,
            &binding.selected.overload,
            self.control,
        ) {
            Ok(declaration) => declaration,
            Err(FunctionSpecializationFailure::MissingPureImplementation(_)) => return Ok(None),
            Err(FunctionSpecializationFailure::Control(error)) => return Err(error.into()),
            Err(FunctionSpecializationFailure::Binding(error)) => {
                return unavailable_binding(error);
            }
            Err(error) => {
                return Err(SqlCompileError::CompilationSource(
                    novarocks_failure_types::SharedFailureCause::new(error),
                ));
            }
        };
        match declaration.static_scalar_effects_observed(
            &binding.function_id,
            &binding.selected,
            self.control,
        ) {
            Ok(effects) => Ok(Some(effects)),
            Err(error) => unavailable_binding(error),
        }
    }

    pub(crate) fn cast(
        &self,
        source: &FunctionValueType,
        target: &FunctionValueType,
        mode: Option<TrinoCastMode>,
    ) -> Result<ScalarEffects> {
        if let Some(mode) = mode {
            return self.carrier_cast(source, target, mode);
        }
        if source == target || *source.data_type() == arrow::datatypes::DataType::Null {
            return Ok(ScalarEffects::PURE);
        }
        let conversion = match plan_conversion(self.functions, source, target, None, self.control) {
            Ok(conversion) => conversion,
            Err(error) => return unavailable_binding::<()>(error).map(|_| ScalarEffects::UNKNOWN),
        };
        match conversion {
            PlannedConversion::Identity => Ok(ScalarEffects::PURE),
            PlannedConversion::Carrier(step) => {
                self.carrier_cast(source, step.target(), step.cast_mode())
            }
            PlannedConversion::ValueConversion {
                binding,
                intermediate,
                tail,
            } => {
                let Some(call) = self.selected_call(&binding)? else {
                    return Ok(ScalarEffects::UNKNOWN);
                };
                let mut effects = call_effects(call, &binding.function_id);
                if let Some(step) = tail {
                    effects = effects.join(self.carrier_cast(
                        &intermediate,
                        step.target(),
                        step.cast_mode(),
                    )?);
                }
                Ok(effects)
            }
        }
    }

    fn carrier_cast(
        &self,
        source: &FunctionValueType,
        target: &FunctionValueType,
        mode: TrinoCastMode,
    ) -> Result<ScalarEffects> {
        match PreparedCastRecipe::try_new_trino(source, target, mode, self.control) {
            Ok(recipe) => Ok(ScalarEffects::primitive(recipe.static_own_effects())),
            Err(error) => primitive_refusal(
                error.control_error(),
                matches!(error, CastPrepareError::Kernel(_)),
                &error,
            ),
        }
    }

    pub(crate) fn simple_case<'a>(
        &self,
        operand: &FunctionValueType,
        labels: impl Iterator<Item = &'a FunctionValueType>,
    ) -> Result<ScalarEffects> {
        let mut work = CompileCheckpoints::try_new(self.control, CompilePhase::Validate)?;
        let intrinsic = novarocks_expression::case_static_own_effects(
            Some(operand),
            labels.map(Ok),
            &mut work,
            |error| match error.control_error() {
                Some(error) => SqlCompileError::from(error),
                None => SqlCompileError::Compilation(error.to_string()),
            },
        )?;
        work.finish()?;
        Ok(ScalarEffects::primitive(intrinsic))
    }
}

pub(crate) const fn call_demands_values(control: ArgumentControl) -> bool {
    !matches!(
        control,
        ArgumentControl::TypeOnly | ArgumentControl::NoArguments
    )
}

pub(crate) fn call_effects(
    call: StaticScalarCallEffects,
    function: &novarocks_scalar_types::FunctionId,
) -> ScalarEffects {
    let has_internal_assertion = function.as_str() == crate::functions::ASSERT_TRUE_ID;
    ScalarEffects {
        expression: call.own_effects,
        permits_filter_row_elimination: !has_internal_assertion
            && (call.permits_filter_row_elimination
                || call.own_effects.permits_same_row_kernel_replay()),
        has_internal_assertion,
    }
}

fn unavailable_binding<T>(error: FunctionBindingError) -> Result<Option<T>> {
    match error {
        FunctionBindingError::MissingBindingDeclaration
        | FunctionBindingError::UnknownFunction
        | FunctionBindingError::UnknownOverload(_)
        | FunctionBindingError::NoMatchingOverload
        | FunctionBindingError::UnavailableImplementation(_) => Ok(None),
        other => Err(other.into()),
    }
}

fn primitive_refusal(
    control: Option<CompileControlError>,
    invariant: bool,
    error: &impl std::fmt::Display,
) -> Result<ScalarEffects> {
    if let Some(control) = control {
        return Err(control.into());
    }
    if invariant {
        return Err(SqlCompileError::Compilation(error.to_string()));
    }
    Ok(ScalarEffects::UNKNOWN)
}

pub(crate) fn as_analyze_error(error: SqlCompileError) -> crate::analyze_error::AnalyzeError {
    use crate::analyze_error::AnalyzeError;
    match error {
        SqlCompileError::Cancelled => AnalyzeError::control(CompileControlError::Cancelled),
        SqlCompileError::DeadlineExceeded => {
            AnalyzeError::control(CompileControlError::DeadlineExceeded)
        }
        SqlCompileError::ResourceExhausted => {
            AnalyzeError::control(CompileControlError::ResourceExhausted)
        }
        SqlCompileError::CompilationSource(source) => AnalyzeError::shared_domain_source(source),
        SqlCompileError::Analyze(error) => error,
        error => AnalyzeError::internal(error.to_string()),
    }
}

impl ScalarEffectQuery<'_> {
    #[recursive::recursive]
    pub(crate) fn typed(&self, expr: &super::TypedExpr) -> Result<ScalarEffects> {
        use super::ExprKind;
        let ty = &expr.value_type;
        let children = |inputs: &[super::TypedExpr]| self.typed_children(inputs.iter());
        self.control.checkpoint(CompilePhase::Validate, 0)?;
        let effects = match &expr.kind {
            ExprKind::ColumnRef { .. }
            | ExprKind::LocalValue(_)
            | ExprKind::LambdaParamRef { .. }
            | ExprKind::Literal(_)
            | ExprKind::Constant(_) => ScalarEffects::PURE,
            ExprKind::SubqueryPlaceholder { .. } => ScalarEffects::UNKNOWN,
            ExprKind::FunctionCall { binding, args, .. } => {
                let Some(own) = self.scalar_call(binding)? else {
                    return Ok(ScalarEffects::UNKNOWN);
                };
                let effects = call_effects(own, &binding.function_id);
                if call_demands_values(own.argument_control) {
                    effects.join(children(args)?)
                } else {
                    effects
                }
            }
            ExprKind::BooleanConnective { left, right, .. }
            | ExprKind::Let {
                initializer: left,
                body: right,
                ..
            } => self.typed(left)?.join(self.typed(right)?),
            ExprKind::Cast {
                expr, cast_mode, ..
            } => self
                .cast(&expr.value_type, ty, *cast_mode)?
                .join(self.typed(expr)?),
            ExprKind::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                let own = if let Some(operand) = operand {
                    self.simple_case(
                        &operand.value_type,
                        when_then.iter().map(|(when, _)| &when.value_type),
                    )?
                } else {
                    ScalarEffects::PURE
                };
                own.join(
                    self.typed_children(
                        operand
                            .as_deref()
                            .into_iter()
                            .chain(when_then.iter().flat_map(|(when, then)| [when, then]))
                            .chain(else_expr.as_deref()),
                    )?,
                )
            }
            ExprKind::AggregateCall {
                args,
                order_by,
                filter,
                ..
            } => self.typed_children(
                args.iter()
                    .chain(order_by.iter().map(|key| &key.expr))
                    .chain(filter.as_deref()),
            )?,
            ExprKind::WindowCall { .. } => ScalarEffects::UNKNOWN,
            ExprKind::IsNull { expr: input, .. }
            | ExprKind::Nested(input)
            | ExprKind::LambdaFunction { body: input, .. }
            | ExprKind::Lambda { body: input, .. } => self.typed(input)?,
        };
        Ok(effects)
    }

    fn typed_children<'a>(
        &self,
        mut children: impl Iterator<Item = &'a super::TypedExpr>,
    ) -> Result<ScalarEffects> {
        children.try_fold(ScalarEffects::PURE, |effects, child| {
            Ok(effects.join(self.typed(child)?))
        })
    }
}

#[cfg(test)]
mod tests;
