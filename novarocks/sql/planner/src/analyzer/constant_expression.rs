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

//! Empty-scope required constants use the ordinary typed and physical authors.

use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, HashSet},
    rc::Rc,
};

use arrow::datatypes::DataType;
use novarocks_functions::FunctionVolatility;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, FunctionValueType, PureCompileControl, ValueKind,
};
use novarocks_sql_parser::ast::Visit;
use novarocks_sql_parser::{Span, ast};

use crate::compiler::{
    PreparedRequiredConstant, RequiredConstantEligibility, RequiredConstantInput,
    RequiredConstantRequest, RequiredConstantTarget, SqlAuthoredScalarUnit, SqlCompileError,
};
use crate::planner::distributed::build::lower_required_constant_unit;
use crate::{
    analysis::{ExprKind, TypedExpr},
    analyze_error::AnalyzeError,
};

fn scalar_context<'a>(
    catalog: &'a dyn crate::catalog::PlannerTableProvider,
    current_database: &'a str,
    functions: &'a dyn crate::compiler::SqlFunctionCatalog,
    sql_semantics: &crate::sql_mode::SqlSemanticSettings,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &'a crate::compiler::SqlCompileControl,
) -> super::AnalyzerContext<'a> {
    super::AnalyzerContext {
        purpose: crate::analyzer::QueryAnalysisPurpose::Ordinary,
        effects: Default::default(),
        grouping_scope: RefCell::new(None),
        view_stack: Default::default(),
        control,
        constant_policy,
        materialized_values: None,
        statement_relation: None,
        prepared_parameters: None,
        relation_arguments: None,
        catalog,
        current_database,
        function_catalog: functions,
        sql_semantics: sql_semantics.clone(),
        factory: Rc::new(RefCell::new(crate::column_id::ColumnRefFactory::new())),
        ctes: HashMap::new(),
        pending_ctes: HashSet::new(),
        next_subquery_id: Cell::new(0),
        collected_subqueries: RefCell::new(Vec::new()),
        cte_registry: RefCell::new(crate::analysis::cte::CTERegistry::new()),
        enclosing: None,
    }
}

#[cfg(novarocks_dev_controls)]
pub(crate) fn author_standalone(
    request: crate::compiler::SqlStandaloneScalarRequest<'_>,
) -> Result<SqlAuthoredScalarUnit, SqlCompileError> {
    use crate::compiler::SqlStandaloneScalarRequest;
    use crate::planner::distributed::build::lower_standalone_scalar_unit;

    let SqlStandaloneScalarRequest {
        text,
        columns,
        catalog,
        current_database,
        functions,
        sealed_functions,
        sql_semantics,
        constant_policy,
        control,
    } = request;
    control.check()?;
    let parsed = novarocks_sql_parser::parser::parse_expression(text)
        .map_err(|cause| SqlCompileError::InvalidRequest(cause.to_string()))?;
    reject_subqueries(
        &parsed,
        control,
        "standalone scalar expressions cannot contain subqueries",
    )?;
    let functions = functions.snapshot_with_execution(std::sync::Arc::clone(&sealed_functions));
    let context = scalar_context(
        catalog.planner_table_provider(),
        current_database,
        functions.as_ref(),
        sql_semantics,
        constant_policy,
        control,
    );
    let mut scope = context.new_scope();
    let mut inputs = Vec::new();
    let mut names = HashSet::new();
    let mut values = HashSet::new();
    for column in columns {
        control.checkpoint(CompilePhase::Validate, 1)?;
        if !names.insert(column.name.to_ascii_lowercase()) || !values.insert(column.value) {
            return Err(SqlCompileError::InvalidRequest(
                "standalone scalar layout contains a duplicate column name or value".into(),
            ));
        }
        super::helpers::validate_value_type(&column.value_type, control)?;
        let column_id = scope.add_column(None, column.name, column.value_type.clone());
        inputs.push((column_id, column.value, column.value_type.clone()));
    }
    let expression = context.analyze_expr(&parsed, &scope)?;
    drop(context);
    let source = SqlAuthoredScalarUnit::from_emission(
        lower_standalone_scalar_unit(
            &expression,
            &inputs,
            functions,
            sealed_functions,
            constant_policy,
            control,
        )
        .map_err(required_lowering_error)?,
    );
    control.check()?;
    Ok(source)
}

pub(crate) fn prepare(
    request: RequiredConstantRequest<'_>,
) -> Result<PreparedRequiredConstant, SqlCompileError> {
    prepare_with_eligibility(request, RequiredConstantEligibility::Property)
}

pub(crate) fn prepare_table_argument(
    request: RequiredConstantRequest<'_>,
) -> Result<PreparedRequiredConstant, SqlCompileError> {
    prepare_with_eligibility(request, RequiredConstantEligibility::TableArgument)
}

fn prepare_with_eligibility(
    request: RequiredConstantRequest<'_>,
    eligibility: RequiredConstantEligibility,
) -> Result<PreparedRequiredConstant, SqlCompileError> {
    let RequiredConstantRequest {
        input,
        target,
        catalog,
        current_database,
        functions,
        sealed_functions,
        sql_semantics,
        constant_policy,
        control,
    } = request;
    control.check()?;
    let mut context = scalar_context(
        catalog.planner_table_provider(),
        current_database,
        functions.as_ref(),
        sql_semantics,
        constant_policy,
        control,
    );
    let (expression, span) = match input {
        RequiredConstantInput::Expression(expression)
        | RequiredConstantInput::PreparedExpression { expression, .. } => {
            if let RequiredConstantInput::PreparedExpression { parameters, .. } = input {
                context.prepared_parameters = Some(parameters);
            }
            reject_subqueries(
                expression,
                control,
                "required constants cannot contain subqueries",
            )
            .map_err(|error| {
                if eligibility == RequiredConstantEligibility::TableArgument
                    && error.control_error().is_none()
                {
                    AnalyzeError::expression_not_constant(error.message(), expression.span())
                } else {
                    error
                }
            })?;
            let analyzed = context
                .analyze_expr(expression, &context.new_scope())
                .map_err(|error| {
                    if eligibility == RequiredConstantEligibility::TableArgument
                        && error.kind() == crate::analyze_error::AnalyzeErrorKind::UnknownColumn
                    {
                        AnalyzeError::expression_not_constant(error.message(), expression.span())
                    } else {
                        error
                    }
                })?;
            (analyzed, expression.span())
        }
        RequiredConstantInput::Materialized(value) => {
            super::helpers::validate_value_type(value.value_type(), control)?;
            (
                TypedExpr {
                    value_type: value.value_type().clone(),
                    kind: ExprKind::Constant(value),
                },
                Span::new(0, 0),
            )
        }
    };
    let effects = context.effects.clone();
    drop(context);
    prepare_typed(
        expression,
        target,
        span,
        eligibility,
        functions,
        sealed_functions,
        sql_semantics,
        &effects,
        constant_policy,
        control,
    )
}

/// How a constant argument of a FROM relation reports what it cannot accept.
struct RelationArgumentRule {
    target: RequiredConstantTarget,
    subquery: &'static str,
    /// Replaces the diagnostic of a column that does not resolve.
    column: Option<&'static str>,
    type_mismatch: &'static str,
}

const SEQUENCE_ARGUMENT: RelationArgumentRule = RelationArgumentRule {
    target: RequiredConstantTarget::Bigint,
    subquery: "Table function arguments cannot contain subqueries",
    column: None,
    type_mismatch: "Table function sequence argument must be BIGINT",
};

const SAMPLE_PERCENTAGE: RelationArgumentRule = RelationArgumentRule {
    target: RequiredConstantTarget::Double,
    subquery: "Sample percentage cannot contain a subquery",
    column: Some("Sample percentage cannot contain column references"),
    type_mismatch: "Sample percentage should be a numeric expression",
};

fn is_null_literal(expression: &TypedExpr) -> bool {
    matches!(
        expression.kind,
        ExprKind::Literal(crate::common::LiteralValue::Null)
    )
}

impl super::AnalyzerContext<'_> {
    /// A saved view changes the session only for arguments evaluated during
    /// analysis. Keep its definition effect tracking on that scalar scope.
    fn with_relation_argument_context<T>(
        &self,
        analyze: impl FnOnce(&super::AnalyzerContext<'_>) -> Result<T, AnalyzeError>,
    ) -> Result<T, AnalyzeError> {
        let settings = self.factory.borrow().access.argument_settings().cloned();
        let Some(settings) = settings else {
            return analyze(self);
        };
        let mut context = scalar_context(
            self.catalog,
            self.current_database,
            self.function_catalog,
            &settings,
            self.constant_policy,
            self.control,
        );
        context.effects = self.effects.clone();
        context.purpose = self.purpose;
        analyze(&context)
    }

    pub(super) fn bind_sequence_parameters(
        &self,
        arguments: Vec<(usize, &ast::Expr)>,
        span: Span,
    ) -> Result<[i64; 3], AnalyzeError> {
        let null_argument = |span| {
            AnalyzeError::invalid_function_argument(
                "Table function sequence arguments must not be NULL",
                span,
            )
        };
        self.with_relation_argument_context(|context| {
            let typed = arguments
                .iter()
                .map(|(_, syntax)| context.analyze_relation_argument(syntax, &SEQUENCE_ARGUMENT))
                .collect::<Result<Vec<_>, _>>()?;
            let mut range = [0, 0, 1];
            let mut needs_evaluation = false;
            let mut null = None;
            for ((slot, syntax), expression) in arguments.iter().zip(&typed) {
                if is_null_literal(expression) {
                    null.get_or_insert(syntax.span());
                } else if let Some(value) =
                    super::resolve_expr::signed_int_literal_value(expression)
                {
                    range[*slot] = value;
                } else {
                    needs_evaluation = true;
                }
            }
            // The original literal author already proved the signed value and
            // required BIGINT conversion. Other scalar computations still send
            // their exact bound roots to the statement interpreter.
            if !needs_evaluation {
                if let Some(span) = null {
                    return Err(null_argument(span));
                }
                return crate::compiler::relation_arguments::validate_range(range, span);
            }
            let Some(values) = self.request_relation_arguments(
                context,
                arguments.clone(),
                typed,
                &SEQUENCE_ARGUMENT,
                span,
            )?
            else {
                // A discovery plan describes the relation's schema only. The
                // completion driver never sends this range to statistics.
                return Ok([0, 0, 1]);
            };
            for ((slot, syntax), value) in arguments.iter().zip(values) {
                range[*slot] = value
                    .try_i64()
                    .map_err(|error| AnalyzeError::internal(error.to_string()))?
                    .ok_or_else(|| null_argument(syntax.span()))?;
            }
            crate::compiler::relation_arguments::validate_range(range, span)
        })
    }

    /// The percentage of a TABLESAMPLE clause, or `None` while the statement
    /// has not evaluated it yet.
    pub(super) fn bind_sample_percentage(
        &self,
        syntax: &ast::Expr,
    ) -> Result<Option<f64>, AnalyzeError> {
        let span = syntax.span();
        let percentage = self.with_relation_argument_context(|context| {
            let typed = context.analyze_relation_argument(syntax, &SAMPLE_PERCENTAGE)?;
            if is_null_literal(&typed) {
                return Ok(Some(None));
            }
            if let Some(value) = super::resolve_expr::signed_int_literal_value(&typed) {
                return Ok(Some(Some(value as f64)));
            }
            let values = self.request_relation_arguments(
                context,
                vec![(0, syntax)],
                vec![typed],
                &SAMPLE_PERCENTAGE,
                span,
            )?;
            let Some(value) = values.and_then(|values| values.into_iter().next()) else {
                return Ok(None);
            };
            value
                .try_f64_bits()
                .map(|bits| Some(bits.map(f64::from_bits)))
                .map_err(|error| AnalyzeError::internal(error.to_string()))
        })?;
        let Some(percentage) = percentage else {
            return Ok(None);
        };
        let percentage = percentage.ok_or_else(|| {
            AnalyzeError::invalid_argument("Sample percentage cannot be NULL", span)
        })?;
        if percentage.is_nan() || percentage < 0.0 {
            return Err(AnalyzeError::numeric_out_of_range(
                "Sample percentage must be greater than or equal to 0",
                span,
            ));
        }
        if percentage > 100.0 {
            return Err(AnalyzeError::numeric_out_of_range(
                "Sample percentage must be less than or equal to 100",
                span,
            ));
        }
        Ok(Some(percentage))
    }

    fn request_relation_arguments(
        &self,
        context: &super::AnalyzerContext<'_>,
        arguments: Vec<(usize, &ast::Expr)>,
        typed: Vec<TypedExpr>,
        rule: &RelationArgumentRule,
        span: Span,
    ) -> Result<Option<Vec<novarocks_functions::ConstantValue>>, AnalyzeError> {
        let pass = self.relation_arguments.ok_or_else(|| {
            AnalyzeError::unsupported_expression(
                "Relation arguments require statement constant preparation",
                span,
            )
        })?;
        let mut typed = typed.into_iter();
        pass.visit(arguments, span, |syntax, sealed_functions| {
            let expression = typed.next().expect("one typed expression per argument");
            let result = prepare_typed(
                expression,
                rule.target,
                syntax.span(),
                RequiredConstantEligibility::TableArgument,
                self.function_catalog.snapshot(),
                sealed_functions,
                &context.sql_semantics,
                &context.effects,
                self.constant_policy,
                self.control,
            );
            match result {
                Ok(prepared) => Ok(prepared),
                Err(SqlCompileError::Analyze(error)) => Err(error),
                Err(SqlCompileError::Cancelled) => Err(AnalyzeError::control(
                    novarocks_scalar_types::CompileControlError::Cancelled,
                )),
                Err(SqlCompileError::DeadlineExceeded) => Err(AnalyzeError::control(
                    novarocks_scalar_types::CompileControlError::DeadlineExceeded,
                )),
                Err(SqlCompileError::ResourceExhausted) => Err(AnalyzeError::control(
                    novarocks_scalar_types::CompileControlError::ResourceExhausted,
                )),
                Err(SqlCompileError::CompilationSource(source)) => {
                    Err(AnalyzeError::shared_domain_source(source))
                }
                Err(error) => Err(AnalyzeError::internal(error.to_string())),
            }
        })
    }

    fn analyze_relation_argument(
        &self,
        syntax: &ast::Expr,
        rule: &RelationArgumentRule,
    ) -> Result<TypedExpr, AnalyzeError> {
        let span = syntax.span();
        reject_subqueries(syntax, self.control, rule.subquery).map_err(|error| {
            if error.control_error().is_some() {
                error
            } else {
                AnalyzeError::expression_not_constant(error.message(), span)
            }
        })?;
        let expression = self
            .analyze_expr(syntax, &self.new_scope())
            .map_err(|error| {
                if error.kind() == crate::analyze_error::AnalyzeErrorKind::UnknownColumn {
                    let message = rule.column.unwrap_or(error.message());
                    AnalyzeError::expression_not_constant(message, span)
                } else {
                    error
                }
            })?;
        let result = required_target_value_type(&expression.value_type, rule.target, self.control)?;
        validate_implicit_target(
            &expression.value_type,
            &result,
            rule.target,
            span,
            self.control,
        )
        .map_err(|error| {
            if error.control_error().is_some() {
                error
            } else {
                AnalyzeError::type_mismatch(rule.type_mismatch, span)
            }
        })?;
        Ok(expression)
    }
}

fn prepare_typed(
    expression: TypedExpr,
    target: RequiredConstantTarget,
    span: Span,
    eligibility: RequiredConstantEligibility,
    functions: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql_semantics: &crate::sql_mode::SqlSemanticSettings,
    effects: &super::DefinitionEffects,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<PreparedRequiredConstant, SqlCompileError> {
    validate_scalar(&expression, span, control, eligibility)?;
    // The target admits NULL until the application checks the actual result.
    // This does not erase a possible NULL produced by an ordinary CAST.
    let result_type = required_target_value_type(&expression.value_type, target, control)?;
    validate_implicit_target(&expression.value_type, &result_type, target, span, control).map_err(
        |error| {
            if eligibility == RequiredConstantEligibility::TableArgument
                && error.control_error().is_none()
            {
                AnalyzeError::type_mismatch(
                    "Table function argument cannot be implicitly converted to its declared type",
                    span,
                )
            } else {
                error
            }
        },
    )?;
    let finalizer = super::BindingFinalizer::new(
        functions.as_ref(),
        effects,
        sql_semantics.statement_time(),
        sql_semantics.sql_mode().decimal_overflow_policy(),
        control,
    );
    let expression = super::value_conversion::cast_to_value_type(
        expression,
        result_type,
        span,
        &finalizer,
        constant_policy,
    )?;
    let original_value = match &expression.kind {
        ExprKind::Constant(value) => Some(value.clone()),
        _ => None,
    };
    let source = SqlAuthoredScalarUnit::from_emission(
        lower_required_constant_unit(
            &expression,
            functions,
            sealed_functions,
            constant_policy,
            control,
        )
        .map_err(required_lowering_error)?,
    );
    // This is the actual completed scalar source. Required preparation never
    // enters optional folding or constructs a physical plan for observation.
    if let Some(observer) = control.fold_dependency_observer() {
        observer.observe_required_scalar_source_observed(&source, control)?;
    }
    if eligibility == RequiredConstantEligibility::TableArgument {
        for claim in source.unit().claims().values() {
            control.checkpoint(CompilePhase::Validate, 1)?;
            if !eligibility.allows_call(&claim.effects) {
                return Err(AnalyzeError::unsupported_expression(
                    "Function effect is unavailable while preparing table arguments",
                    span,
                )
                .into());
            }
        }
    }
    let value_type = source.value_type().clone();
    control.check()?;
    Ok(PreparedRequiredConstant {
        source,
        value_type,
        span,
        policy: constant_policy,
        control: control.clone(),
        original_value,
        eligibility,
    })
}

fn required_lowering_error(
    error: crate::planner::distributed::build::ContractLoweringError,
) -> SqlCompileError {
    use crate::planner::distributed::build::ContractLoweringError as E;
    match error {
        E::Control(cause) => cause.into(),
        E::Unit(cause) => SqlCompileError::CompilationSource(
            novarocks_failure_types::SharedFailureCause::new(cause),
        ),
        E::LogicalCallSource(crate::binding::LogicalCallArgumentCaptureError::Control(cause)) => {
            cause.into()
        }
        E::LogicalCallSource(crate::binding::LogicalCallArgumentCaptureError::Binding(cause)) => {
            cause.into()
        }
        other => SqlCompileError::CompilationSource(
            novarocks_failure_types::SharedFailureCause::new(RequiredLoweringFailure(other)),
        ),
    }
}

#[derive(Debug)]
struct RequiredLoweringFailure(crate::planner::distributed::build::ContractLoweringError);
impl std::fmt::Display for RequiredLoweringFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for RequiredLoweringFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        use crate::planner::distributed::build::ContractLoweringError as E;
        Some(match &self.0 {
            E::ComparisonCoercion(cause) => cause,
            E::ConstantSource(cause) => cause,
            E::CallRequests(cause) => cause,
            E::Unit(cause) => cause,
            E::Control(cause) => cause,
            E::LogicalCallSource(cause) => cause,
            E::AggregateSource(cause) => cause,
            E::UnsupportedWaitCycle(cause) => cause,
            other => other,
        })
    }
}
impl novarocks_failure_types::FailureProjection for RequiredLoweringFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::compiler::PackageSemanticsError;
        use crate::planner::distributed::build::ContractLoweringError as E;
        match &self.0 {
            E::Control(cause) => cause.failure_fact(),
            E::FunctionBinding(cause) => cause.failure_fact(),
            E::Semantics(cause) => cause.failure_fact(),
            E::ComparisonCoercion(cause) => cause.failure_fact(),
            E::ConstantSource(cause) => cause.failure_fact(),
            E::CallRequests(cause) => cause.failure_fact(),
            E::Unit(cause) => cause.failure_fact(),
            E::UnsupportedWaitCycle(cause) => cause.failure_fact(),
            E::UnsupportedExpression { .. } | E::UnsupportedNode { .. } => {
                PackageSemanticsError::UnsupportedCapability(String::new()).failure_fact()
            }
            _ => PackageSemanticsError::InvalidSource("required expression lowering invariant")
                .failure_fact(),
        }
    }
}

fn reject_subqueries(
    expression: &ast::Expr,
    control: &crate::compiler::SqlCompileControl,
    message: &'static str,
) -> Result<(), AnalyzeError> {
    struct Gate<'a> {
        error: Option<AnalyzeError>,
        control: &'a crate::compiler::SqlCompileControl,
        message: &'static str,
    }
    impl Visit for Gate<'_> {
        fn visit_expr(&mut self, expression: &ast::Expr) {
            if self.error.is_some() {
                return;
            }
            if let Err(cause) = self.control.checkpoint(CompilePhase::Validate, 1) {
                self.error = Some(AnalyzeError::control(cause));
                return;
            }
            if matches!(expression, ast::Expr::Subquery(_) | ast::Expr::Exists(_)) {
                self.error = Some(AnalyzeError::unsupported_expression(
                    self.message,
                    expression.span(),
                ));
                return;
            }
            ast::walk_expr(self, expression);
        }
    }
    let mut gate = Gate {
        error: None,
        control,
        message,
    };
    gate.visit_expr(expression);
    gate.error.map_or(Ok(()), Err)
}

fn validate_implicit_target(
    source: &FunctionValueType,
    result: &FunctionValueType,
    target: RequiredConstantTarget,
    span: Span,
    control: &dyn PureCompileControl,
) -> Result<(), AnalyzeError> {
    if target == RequiredConstantTarget::PreparedTableSelection {
        return Ok(());
    }
    if target == RequiredConstantTarget::TimeZone {
        let ty = source.value_type();
        if matches!(
            ty.kind(),
            ValueKind::String | ValueKind::BoundedCharacter(_)
        ) || matches!(ty.temporal(), Some(novarocks_scalar_types::TemporalType::Interval(qualifier)) if !qualifier.is_year_month())
        {
            return Ok(());
        }
        return Err(AnalyzeError::type_mismatch(
            "Expected an expression of varchar or interval day-time type",
            span,
        ));
    }
    // The semantic value kind owns this decision. A dictionary layout, a
    // nominal Utf8 value, and a physical SQL string are not interchangeable.
    let allowed = if target == RequiredConstantTarget::Timestamp {
        source.logical_type() == novarocks_scalar_types::ValueLogicalType::Physical
            && match source.value_type().kind() {
                ValueKind::Scalar(ty @ DataType::Timestamp(..)) => source.data_type() == ty,
                ValueKind::Scalar(DataType::Null) => {
                    source.nullable() && source.data_type() == &DataType::Null
                }
                _ => false,
            }
    } else if target == RequiredConstantTarget::MapVarcharVarchar {
        target.admits_map_source(source)
    } else {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)
            .map_err(AnalyzeError::control)?;
        let allowed = novarocks_scalar_types::trino_can_coerce(
            source.value_type(),
            result.value_type(),
            &mut work,
        )
        .map_err(AnalyzeError::control)?;
        work.finish().map_err(AnalyzeError::control)?;
        allowed
    };
    if allowed {
        Ok(())
    } else if target == RequiredConstantTarget::PreparedRowCount {
        Err(AnalyzeError::type_mismatch(
            "Prepared row count must be implicitly coercible to BIGINT",
            span,
        ))
    } else {
        let message = if target == RequiredConstantTarget::Timestamp {
            "required constant for an absolute time must have a Physical TIMESTAMP type"
        } else {
            "required constant cannot be implicitly converted to the declared property type"
        };
        Err(AnalyzeError::unsupported_expression(message, span))
    }
}

fn required_target_value_type(
    source: &FunctionValueType,
    target: RequiredConstantTarget,
    control: &dyn PureCompileControl,
) -> Result<FunctionValueType, AnalyzeError> {
    use novarocks_scalar_types::{
        ArrayCommonTypeFailure, ValueConstructionRequest, ValueLogicalType,
        ValueTypeStorageLifetime,
    };
    match target {
        RequiredConstantTarget::Boolean
        | RequiredConstantTarget::Integer
        | RequiredConstantTarget::Bigint
        | RequiredConstantTarget::PreparedRowCount
        | RequiredConstantTarget::Double
        | RequiredConstantTarget::Varchar => {
            let data_type = target.scalar_data_type().ok_or_else(|| {
                AnalyzeError::internal("scalar required target has no scalar declaration")
            })?;
            Ok(FunctionValueType::new(
                data_type,
                source.nullable()
                    || matches!(
                        source.value_type().kind(),
                        ValueKind::Scalar(DataType::Null)
                    ),
            ))
        }
        // Keep the original complete MAP result. The property consumer
        // performs the checked projection of any admitted UNKNOWN children.
        RequiredConstantTarget::MapVarcharVarchar
        | RequiredConstantTarget::Timestamp
        | RequiredConstantTarget::TimeZone
        | RequiredConstantTarget::PreparedTableSelection => source
            .clone_observed(|| control.checkpoint(CompilePhase::Validate, 1))
            .map_err(AnalyzeError::control),
        RequiredConstantTarget::ArrayVarchar => {
            if matches!(source.value_type().kind(), ValueKind::List(child) if matches!(child.kind(), ValueKind::String))
                && matches!(source.data_type(), DataType::List(field) if field.data_type() == &DataType::Utf8View)
            {
                // Exact identity keeps the original complete semantic/layout
                // binding and allows the admitted CV's pool/ordinal to survive.
                return source
                    .clone_observed(|| control.checkpoint(CompilePhase::Validate, 1))
                    .map_err(AnalyzeError::control);
            }
            let child_nullable = match source.value_type().kind() {
                ValueKind::List(child) => child.nullable(),
                _ => true,
            };
            // These are pure declaration-construction observations, not a
            // runtime storage grant. Exact/opaque events still check control.
            let mut observe = |request| {
                let mut remaining = match request {
                    ValueConstructionRequest::Work(units) => units,
                    ValueConstructionRequest::Exact(_)
                    | ValueConstructionRequest::OpaqueUpper(_) => 0,
                };
                while remaining > u32::MAX as usize {
                    control.checkpoint(CompilePhase::Validate, u32::MAX)?;
                    remaining -= u32::MAX as usize;
                }
                control.checkpoint(CompilePhase::Validate, remaining as u32)
            };
            let storage = ValueTypeStorageLifetime::pure();
            let child = FunctionValueType::try_with_logical_type_with_construction(
                DataType::Utf8View,
                child_nullable,
                ValueLogicalType::Physical,
                storage.clone(),
                Some(&mut observe),
            )
            .map_err(|cause| {
                required_array_type_failure(ArrayCommonTypeFailure::Construction(cause))
            })?;
            novarocks_scalar_types::list_value_type_with_construction(
                &child,
                source.nullable()
                    || matches!(
                        source.value_type().kind(),
                        ValueKind::Scalar(DataType::Null)
                    ),
                storage,
                Some(&mut observe),
            )
            .map_err(required_array_type_failure)
        }
    }
}

fn required_array_type_failure(
    failure: novarocks_scalar_types::ArrayCommonTypeFailure<
        novarocks_scalar_types::CompileControlError,
    >,
) -> AnalyzeError {
    use novarocks_failure_types::SharedFailureCause;
    use novarocks_scalar_types::{ArrayCommonTypeFailure, ValueConstructionFailure};
    match failure {
        ArrayCommonTypeFailure::Construction(cause) => match cause {
            ValueConstructionFailure::Observer(cause) => AnalyzeError::control(cause),
            ValueConstructionFailure::ValueType(cause) => {
                AnalyzeError::shared_domain_source(SharedFailureCause::new(cause))
            }
            ValueConstructionFailure::Layout(cause) => {
                AnalyzeError::shared_domain_source(SharedFailureCause::new(cause))
            }
            ValueConstructionFailure::Vec(
                novarocks_scalar_types::ControlResourceError::Control(cause),
            ) => AnalyzeError::control(cause),
            ValueConstructionFailure::Vec(cause) => {
                AnalyzeError::shared_domain_source(SharedFailureCause::new(cause))
            }
            ValueConstructionFailure::HashMap(cause) => {
                AnalyzeError::shared_domain_source(SharedFailureCause::new(cause))
            }
            ValueConstructionFailure::BTree(cause) => {
                AnalyzeError::shared_domain_source(SharedFailureCause::new(cause))
            }
            ValueConstructionFailure::Rule(detail) => AnalyzeError::internal(detail),
        },
        ArrayCommonTypeFailure::Rule(reason) => AnalyzeError::internal(format!(
            "required List declaration unexpectedly applied ARRAY common rules: {reason:?}"
        )),
    }
}

fn validate_scalar(
    expression: &TypedExpr,
    span: Span,
    control: &crate::compiler::SqlCompileControl,
    eligibility: RequiredConstantEligibility,
) -> Result<(), AnalyzeError> {
    let mut pending = vec![expression];
    while let Some(expression) = pending.pop() {
        control
            .checkpoint(CompilePhase::Validate, 1)
            .map_err(AnalyzeError::control)?;
        match &expression.kind {
            ExprKind::ColumnRef { .. }
            | ExprKind::StaticMark
            | ExprKind::LocalValue(_)
            | ExprKind::LambdaParamRef { .. }
            | ExprKind::AggregateCall { .. }
            | ExprKind::WindowCall { .. }
            | ExprKind::SubqueryPlaceholder { .. }
            | ExprKind::Lambda { .. }
            | ExprKind::LambdaFunction { .. } => {
                let message = "required constants cannot depend on columns, aggregates, windows or lambda inputs";
                return Err(
                    if eligibility == RequiredConstantEligibility::TableArgument {
                        AnalyzeError::expression_not_constant(message, span)
                    } else {
                        AnalyzeError::unsupported_expression(message, span)
                    },
                );
            }
            ExprKind::Literal(_) | ExprKind::Constant(_) => {}
            ExprKind::FunctionCall {
                args, volatility, ..
            } => {
                if eligibility == RequiredConstantEligibility::Property
                    && *volatility == FunctionVolatility::Volatile
                {
                    return Err(AnalyzeError::unsupported_expression(
                        "volatile functions are not supported in required constants",
                        span,
                    ));
                }
                pending.extend(args);
            }
            ExprKind::BooleanConnective { left, right, .. }
            | ExprKind::Let {
                initializer: left,
                body: right,
                ..
            } => {
                pending.push(right);
                pending.push(left);
            }
            ExprKind::Cast { expr, .. }
            | ExprKind::IsNull { expr, .. }
            | ExprKind::Nested(expr) => pending.push(expr),
            ExprKind::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                if let Some(expr) = else_expr {
                    pending.push(expr);
                }
                for (condition, result) in when_then {
                    pending.push(result);
                    pending.push(condition);
                }
                if let Some(expr) = operand {
                    pending.push(expr);
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
