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

//! Store assignment consumes the fully analyzed source declaration.
//! The selected assignment authors V. Writer normalization consumes the
//! original provider's checked V-to-W projection at its own boundary.

use crate::analysis::TypedExpr;
use crate::analyze_error::AnalyzeError;
use crate::compiler::{SqlCompileControl, SqlCompileError, SqlWriteAssignmentSite};
use novarocks_scalar_types::{
    CheckedWriteInputProjection, CompilePhase, PureCompileControl, ValueKind,
};
use novarocks_sql_parser::Span;

impl super::AnalyzerContext<'_> {
    pub(super) fn bind_write_assignment_value(
        &self,
        source: TypedExpr,
        site: &SqlWriteAssignmentSite,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        bind_assignment(
            source,
            site,
            span,
            &self.binding_finalizer(),
            self.constant_policy,
            self.control,
        )
    }
}

pub(crate) fn bind_write_assignment_value(
    source: TypedExpr,
    site: &SqlWriteAssignmentSite,
    span: Span,
    catalog: &dyn crate::compiler::SqlFunctionCatalog,
    settings: &crate::sql_mode::SqlSemanticSettings,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &SqlCompileControl,
) -> Result<TypedExpr, AnalyzeError> {
    let finalizer = super::BindingFinalizer::new(
        catalog,
        &super::DefinitionEffects::default(),
        settings.statement_time(),
        settings.sql_mode().decimal_overflow_policy(),
        control,
    );
    bind_assignment(source, site, span, &finalizer, constant_policy, control)
}

fn bind_assignment(
    source: TypedExpr,
    site: &SqlWriteAssignmentSite,
    span: Span,
    finalizer: &super::BindingFinalizer<'_>,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &SqlCompileControl,
) -> Result<TypedExpr, AnalyzeError> {
    let related = |source: &TypedExpr| {
        CheckedWriteInputProjection::try_new_observed(
            source.value_type.typed_binding().borrowed(),
            site.input().typed_binding().borrowed(),
            site.storage().map(|ty| ty.typed_binding().borrowed()),
            || {
                control
                    .checkpoint(CompilePhase::Validate, 1)
                    .map_err(AnalyzeError::control)
            },
        )
        .map(|proof| proof.is_some())
    };
    // Preserve Fixed(m), actual NULL declarations and original constant
    // ownership whenever only the licensed write projection remains.
    if related(&source)? {
        return Ok(source);
    }
    // Exact writer declarations cannot smuggle a byte-width conversion
    // through ordinary safe CAST, which would turn bad widths into NULL.
    let mut fixed_target = false;
    let mut map_target = false;
    novarocks_scalar_types::visit_value_type_observed(site.input().value_type(), |event| {
        control
            .checkpoint(CompilePhase::Validate, 1)
            .map_err(AnalyzeError::control)?;
        if let novarocks_scalar_types::ValueSemanticVisit::Node(value) = event {
            fixed_target |= matches!(
                value.kind(),
                ValueKind::Scalar(arrow::datatypes::DataType::FixedSizeBinary(_))
            );
            map_target |= matches!(value.kind(), ValueKind::Map { .. });
        }
        Ok::<_, AnalyzeError>(())
    })?;
    if fixed_target {
        return Err(AnalyzeError::type_mismatch(
            "fixed write assignment requires its explicit signed byte projection",
            span,
        ));
    }
    if let Some(storage) = site.storage() {
        let projection = CheckedWriteInputProjection::try_new_observed(
            storage.typed_binding().borrowed(),
            site.input().typed_binding().borrowed(),
            Some(storage.typed_binding().borrowed()),
            || {
                control
                    .checkpoint(CompilePhase::Validate, 1)
                    .map_err(AnalyzeError::control)
            },
        )?
        .ok_or_else(|| AnalyzeError::internal("validated write declaration lost its projection"))?;
        if pending_fixed_projection(
            source.value_type.typed_binding().borrowed(),
            projection,
            control,
        )? {
            return Err(AnalyzeError::type_mismatch(
                "ordinary nested conversion cannot precede its licensed fixed byte projection",
                span,
            ));
        }
    }
    // Reuse the neutral declaration-widening author for a truthful SOURCE
    // conversion target. W itself retains its signed requiredness.
    // Normal literal constructors may choose tighter non-NULL promises.
    let target = super::declaration_widening::widen_declaration(site.input(), control)
        .map_err(original_analysis_error)?;
    use novarocks_functions::value_conversion::temporal_write_assignment_matches;
    let converted = if map_target
        && source.value_type.data_type() == &arrow::datatypes::DataType::Null
    {
        // The strict NULL lift preserves the original source evaluation. Its
        // typed result does not require a guarded interleave of MAP values.
        super::value_conversion::convert_value_domain(
            finalizer,
            source,
            target,
            constant_policy,
            span,
        )?
    } else if temporal_write_assignment_matches(&source.value_type, &target, control)
        .map_err(AnalyzeError::function_binding)?
    {
        bind_nested_temporal_assignment(source, target, finalizer, constant_policy, span)?
    } else {
        let mut work =
            novarocks_scalar_types::CompileCheckpoints::try_new(control, CompilePhase::Validate)
                .map_err(AnalyzeError::control)?;
        let compatible = novarocks_scalar_types::trino_can_store_assign(
            source.value_type.value_type(),
            target.value_type(),
            &mut work,
        )
        .map_err(AnalyzeError::control)?;
        work.finish().map_err(AnalyzeError::control)?;
        if !compatible {
            return Err(AnalyzeError::type_mismatch(
                format!(
                    "Cannot assign {:?} to {:?}",
                    source.value_type.value_type().kind(),
                    target.value_type().kind(),
                ),
                span,
            ));
        }
        super::value_conversion::cast_with_trino_mode(
            source,
            target,
            novarocks_scalar_types::TrinoCastMode::StoreAssignment,
            span,
            finalizer,
            constant_policy,
        )?
    };
    if !related(&converted)? {
        return Err(AnalyzeError::type_mismatch(
            "ordinary assignment conversion cannot satisfy the signed write projection",
            span,
        ));
    }
    Ok(converted)
}

fn bind_nested_temporal_assignment(
    source: TypedExpr,
    target: novarocks_scalar_types::FunctionValueType,
    finalizer: &super::BindingFinalizer<'_>,
    constant_policy: novarocks_functions::ConstantValidation,
    span: Span,
) -> Result<TypedExpr, AnalyzeError> {
    let control = finalizer.control;
    use crate::analysis::{ExprKind, function_argument};
    use novarocks_functions::FunctionBindingRequest;
    use novarocks_functions::value_conversion as owner;

    let argument = function_argument(&source, constant_policy, control)
        .map_err(AnalyzeError::function_binding)?;
    let pattern = novarocks_functions::authoring::ExactPattern::Conversion(
        owner::Conversion::TemporalWriteAssignment,
    );
    let function = pattern
        .function_id()
        .map_err(|error| AnalyzeError::internal(error.to_string()))?;
    let overload = pattern
        .identity()
        .map_err(|error| AnalyzeError::internal(error.to_string()))?;
    let resolved = finalizer
        .catalog
        .finish_scalar_binding(
            &function,
            &overload,
            FunctionBindingRequest {
                arguments: std::slice::from_ref(&argument),
                logical_argument_count: 1,
                expected_result_type: Some(&target),
            },
            control,
        )
        .map_err(AnalyzeError::function_binding)?;
    let volatility = resolved.semantics.volatility;
    let binding = finalizer.finish_with(
        resolved,
        "store assignment",
        span,
        crate::binding::SqlResultConstraintOrigin::TemporalSelected {
            own_nullable: target.nullable(),
        },
        Some(target.clone()),
    )?;
    Ok(TypedExpr {
        value_type: target,
        kind: ExprKind::FunctionCall {
            name: owner::VALUE_CONVERSION_NAME.into(),
            args: vec![source].into(),
            distinct: false,
            binding,
            volatility,
        },
    })
}

pub(crate) fn write_assignment_site_for_column(
    ordinal: usize,
    column: &novarocks_catalog_types::schema::ColumnDef,
    storage: Option<novarocks_scalar_types::FunctionValueType>,
    control: &SqlCompileControl,
) -> Result<SqlWriteAssignmentSite, SqlCompileError> {
    let input = super::helpers::column_value_type(column, control)?;
    SqlWriteAssignmentSite::try_new(ordinal, input, storage, control)
}

impl super::AnalyzerContext<'_> {
    /// The described command supplies all its target assignments. Validate
    /// arity before conversion or the caller can project a command result for
    /// a source whose original writer would reject it.
    pub(super) fn check_described_write_width(
        &self,
        query: &crate::analysis::ResolvedQuery,
        assignments: &crate::compiler::SqlWriteAssignments,
        span: Span,
    ) -> Result<(), AnalyzeError> {
        if assignments.is_mutation_description() {
            return Ok(());
        }
        for (ordinal, assignment) in assignments.sites().iter().enumerate() {
            self.check_control()?;
            if assignment.output_ordinal() != ordinal {
                return Err(AnalyzeError::internal(
                    "Write description requires a complete target assignment declaration",
                ));
            }
        }
        let expected = assignments.sites().len();
        let mut actual = 0;
        for column in &query.output_columns {
            self.check_control()?;
            actual += usize::from(!column.is_internal);
        }
        if actual != expected {
            return Err(AnalyzeError::type_mismatch(
                format!("Write source has {actual} columns but the target requires {expected}"),
                span,
            ));
        }
        Ok(())
    }

    pub(super) fn bind_write_source_query(
        &self,
        mut query: crate::analysis::ResolvedQuery,
        assignments: &crate::compiler::SqlWriteAssignments,
        syntax: &novarocks_sql_parser::ast::Query,
    ) -> Result<crate::analysis::ResolvedQuery, AnalyzeError> {
        use crate::analysis::{
            AnalyzedOutputField, AnalyzedProjectItem, ExprKind, QueryBody, Relation, ResolvedQuery,
            ResolvedSelect,
        };
        assignments
            .validate_output_width(query.output_columns.len(), self.control)
            .map_err(original_analysis_error)?;
        let mut original = Vec::new();
        original
            .try_reserve_exact(query.output_columns.len())
            .map_err(assignment_allocation)?;
        for field in &query.output_columns {
            self.check_control()?;
            original.push(field.clone());
        }
        let mut projection = Vec::new();
        let mut output_columns = Vec::new();
        projection
            .try_reserve_exact(original.len())
            .map_err(assignment_allocation)?;
        output_columns
            .try_reserve_exact(original.len())
            .map_err(assignment_allocation)?;
        let direct = if assignments.insert_source {
            direct_insert_values(syntax, original.len())
        } else {
            None
        };
        let mutation_projection = if assignments.is_mutation_description() {
            let QueryBody::Select(select) = &query.body else {
                return Err(AnalyzeError::internal(
                    "Mutation description assignment has no original SELECT",
                ));
            };
            Some(&select.projection)
        } else {
            None
        };
        let merge = assignments
            .merge
            .as_ref()
            .map(|(layout, clauses, send_old_row)| {
                self.merge_inputs(&query, layout, clauses, *send_old_row)
            })
            .transpose()?;
        let alias = "__nr_write_source";
        for (ordinal, field) in original.iter().enumerate() {
            self.check_control()?;
            let mut source = TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: field.column_id,
                    qualifier: Some(alias.to_owned()),
                    column: field.name.clone(),
                },
                value_type: field.value_type.clone(),
            };
            let guard = merge.as_ref().and_then(|m| m.assignments.get(&ordinal));
            if let Some((_, rhs)) = guard {
                source = rhs.clone();
            }
            let site = assignments
                .at_observed(ordinal, || {
                    self.control.checkpoint(CompilePhase::Validate, 1)
                })
                .map_err(AnalyzeError::control)?;
            let value = match site {
                Some(site) => {
                    let value = self.bind_write_assignment_value(
                        source,
                        site,
                        site.source_span()
                            .or_else(|| direct.as_ref()?.get(ordinal).map(|expr| expr.span()))
                            .filter(|span| !span.is_empty())
                            .unwrap_or(syntax.span),
                    )?;
                    if let Some(projection) = mutation_projection {
                        let Some(item) = projection
                            .get(ordinal)
                            .filter(|item| item.output_column_id == field.column_id)
                        else {
                            return Err(AnalyzeError::internal(
                                "Mutation description assignment lost its original expression",
                            ));
                        };
                        self.observe_implicit_type(&item.expr, site.input())?;
                    }
                    value
                }
                None => source,
            };
            let value = if let Some((condition, _)) = guard {
                merge::guarded(condition.clone(), value)?
            } else if let Some(replacement) = merge
                .as_ref()
                .and_then(|m| m.lineage.as_ref())
                .filter(|(index, _)| *index == ordinal)
            {
                replacement.1.clone()
            } else {
                value
            };
            let column_id = if assignments.insert_policy.is_none()
                && let ExprKind::ColumnRef { column_id, .. } = &value.kind
            {
                *column_id
            } else {
                let id = self.alloc_column_id(None, field.name.clone(), value.value_type.clone());
                let logical = self.logical_output_type(None, &value, &self.new_scope())?;
                self.factory.borrow_mut().set_logical_type(id, logical);
                id
            };
            output_columns.push(AnalyzedOutputField {
                aliased: field.aliased,
                column_id,
                name: field.name.clone(),
                field_name: field.field_name.clone(),
                value_type: value.value_type.clone(),
                is_internal: field.is_internal,
            });
            projection.push(AnalyzedProjectItem {
                expr: value,
                output_name: field.name.clone(),
                output_column_id: column_id,
            });
        }
        if let Some(merge) = merge {
            merge.nest(self, &mut query, &mut projection, &mut output_columns)?;
            original = query.output_columns.clone();
        }
        let assigned = ResolvedQuery {
            body: QueryBody::Select(ResolvedSelect {
                from: Some(Relation::Subquery {
                    query: novarocks_sql_parser::ast::AstBox::new(query),
                    alias: alias.into(),
                    output_columns: original,
                }),
                filter: None,
                group_by: Vec::new(),
                having: None,
                projection,
                has_aggregation: false,
                distinct: false,
                repeat: None,
                apply_specs: (Vec::new()).into(),
                predicate_apply_specs: (Vec::new()).into(),
            }),
            order_by: Vec::new(),
            redundant_order_by: false,
            limit: None,
            with_ties: false,
            offset: None,
            output_columns,
            local_cte_ids: Vec::new(),
        };
        if let Some(policy) = &assignments.insert_policy {
            return self.assert_insert_rows(assigned, policy);
        }
        Ok(assigned)
    }
}

// Walk only children already authorized by the checked T/W proof. This is not
// another logical/layout matcher or a new nested cast implementation.
fn pending_fixed_projection(
    source: novarocks_scalar_types::BorrowedTypedValueBinding<'_>,
    projection: CheckedWriteInputProjection<'_>,
    control: &crate::compiler::SqlCompileControl,
) -> Result<bool, AnalyzeError> {
    control
        .checkpoint(CompilePhase::Validate, 1)
        .map_err(AnalyzeError::control)?;
    if matches!(
        projection.leaf_projection(),
        novarocks_scalar_types::WriteInputLeafProjection::FixedBytesToBinary { .. }
    ) && matches!(
        source.data_type(),
        arrow::datatypes::DataType::FixedSizeBinary(_)
    ) {
        return Ok(true);
    }
    let mut ordinal = 0;
    while let Some(child) = projection.child_at(ordinal) {
        if let Some(source) = source.child_at(ordinal)
            && pending_fixed_projection(source, child, control)?
        {
            return Ok(true);
        }
        ordinal += 1;
    }
    Ok(false)
}

/// Only a single VALUES row or one expression per SELECT output has an
/// unambiguous location. Omitted defaults have no user expression.
fn direct_insert_values(
    query: &novarocks_sql_parser::ast::Query,
    width: usize,
) -> Option<Vec<&novarocks_sql_parser::ast::Expr>> {
    use novarocks_sql_parser::ast::{SelectItem, SetExpr, ValuesRowCells};
    match query.body.as_ref() {
        SetExpr::Select(select) if select.projection.len() == width => select
            .projection
            .iter()
            .map(|item| match item {
                SelectItem::SingleColumn(column) => Some(&column.expression),
                _ => None,
            })
            .collect(),
        SetExpr::Values(values) if values.rows.len() == 1 => {
            let cells = ValuesRowCells::new(&values.rows[0]);
            (0..width).map(|index| cells.get(index)).collect()
        }
        _ => None,
    }
}

fn assignment_allocation(cause: std::collections::TryReserveError) -> AnalyzeError {
    AnalyzeError::domain_source(
        novarocks_functions::allocation_failure::AllocationRefusal::new(
            "typed write assignment projection",
            cause,
        ),
    )
}

fn original_analysis_error(error: SqlCompileError) -> AnalyzeError {
    use novarocks_scalar_types::CompileControlError;
    match error {
        SqlCompileError::Cancelled => AnalyzeError::control(CompileControlError::Cancelled),
        SqlCompileError::DeadlineExceeded => {
            AnalyzeError::control(CompileControlError::DeadlineExceeded)
        }
        SqlCompileError::ResourceExhausted => {
            AnalyzeError::control(CompileControlError::ResourceExhausted)
        }
        SqlCompileError::Analyze(error) => error,
        SqlCompileError::CompilationSource(source) => AnalyzeError::shared_domain_source(source),
        SqlCompileError::InvalidRequest(detail) | SqlCompileError::Compilation(detail) => {
            AnalyzeError::internal(detail)
        }
    }
}

mod merge;
