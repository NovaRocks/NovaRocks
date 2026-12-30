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

use crate::column_value_type::ColumnValueType;
use arrow::datatypes::DataType;
use novarocks_sql_parser::ast;

use crate::analysis::AnalyzedOutputField as OutputColumn;
use crate::analysis::*;
use crate::analyze_error::AnalyzeError;
use crate::column_id::ColumnId;
use crate::planner::table::TableDef;
use crate::planning::catalog::MetadataTableKind;
use crate::system_table::{StatementSystemRelation, SystemTableDeclaration};
use std::sync::Arc;

use super::helpers::eval_const_i64;
use super::scope::AnalyzerScope;

#[derive(Clone, Copy)]
pub(super) struct RelationAlias<'r> {
    pub(super) name: &'r ast::Ident,
    pub(super) columns: &'r [ast::Ident],
    pub(super) span: novarocks_sql_parser::Span,
}
impl<'r> RelationAlias<'r> {
    fn from_node(node: &'r ast::AliasedRelation) -> Result<Self, AnalyzeError> {
        if node.column_names.as_ref().is_some_and(Vec::is_empty) {
            return Err(AnalyzeError::unsupported_query_shape(
                "empty relation column aliases are not supported",
                node.span,
            ));
        }
        Ok(Self {
            name: &node.alias,
            columns: node.column_names.as_deref().unwrap_or(&[]),
            span: node.span,
        })
    }
}
#[derive(Clone, Copy)]
struct TableArgument<'r> {
    name: Option<&'r ast::Ident>,
    expression: &'r ast::Expr,
    span: novarocks_sql_parser::Span,
}
impl TableArgument<'_> {
    fn span(&self) -> novarocks_sql_parser::Span {
        self.span
    }
}

#[derive(Clone, Copy)]
pub(crate) struct MetadataSuffix<'r> {
    pub(crate) value: &'r str,
    pub(crate) span: novarocks_sql_parser::Span,
}
/// Borrow the current table lookup's base-name parts from the actual AST.
/// This view does not choose a default relation reference qualifier. The P12
/// quoted-metadata cutover must audit lookup and reference scopes separately.
pub struct TableNameView<'r> {
    name: &'r ast::ObjectName,
    base: &'r str,
    pub(crate) metadata: Option<MetadataSuffix<'r>>,
    pub(crate) base_span: novarocks_sql_parser::Span,
}
impl<'r> TableNameView<'r> {
    pub fn new(name: &'r ast::ObjectName) -> Self {
        let mut view = Self {
            name,
            base: name.parts.last().map_or("", |part| part.value.as_str()),
            metadata: None,
            base_span: name.span,
        };
        if let Some(last) = name.parts.last()
            && !last.quoted
            && let Some((base, suffix)) = last.value.split_once('$')
            && !base.is_empty()
            && !suffix.is_empty()
        {
            view.base = base;
            let precise = !last.span.is_empty()
                && last.span.end() - last.span.start() == last.value.len()
                && name.span.start() <= last.span.start()
                && last.span.end() <= name.span.end();
            let suffix_span = if precise {
                let split = last.span.start() + base.len();
                view.base_span = novarocks_sql_parser::Span::new(name.span.start(), split);
                novarocks_sql_parser::Span::new(split + 1, last.span.end())
            } else {
                last.span
            };
            view.metadata = Some(MetadataSuffix {
                value: suffix,
                span: suffix_span,
            });
        }
        view
    }
    pub fn parts(&self) -> impl Iterator<Item = &'r str> + 'r {
        let parts: &'r [ast::Ident] = &self.name.parts;
        let last = parts.len().saturating_sub(1);
        let base = self.base;
        parts.iter().enumerate().map(move |(index, part)| {
            if index == last {
                base
            } else {
                part.value.as_str()
            }
        })
    }
}

impl<'a> super::AnalyzerContext<'a> {
    pub(super) fn analyze_from(
        &self,
        relation: &ast::Relation,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        self.analyze_from_with_outer(relation, None)
    }

    #[recursive::recursive]
    pub(super) fn analyze_from_with_outer(
        &self,
        relation: &ast::Relation,
        outer_scope: Option<&AnalyzerScope>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        self.analyze_relation_with_alias(relation, outer_scope, None)
    }

    #[recursive::recursive]
    #[inline(never)]
    fn analyze_join_after_left(
        &self,
        join: &ast::Join,
        current_rel: Relation,
        current_scope: AnalyzerScope,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        self.check_control()?;
        let siblings = reads_siblings(&join.right).then_some(&current_scope);
        let (right_rel, right_scope) = self.analyze_from_with_outer(&join.right, siblings)?;
        let (mut join_kind, constraint) = parse_join_operator(join.kind, join.criteria.as_ref());
        let lateral = lateral_query(&join.right)
            .map(|query| self.bind_decorrelation(query.span, &current_scope, &[]))
            .transpose()?;
        if super::json_table::occurrence(&join.right).is_some() {
            join_kind = self.check_json_table_join(join, &right_rel, &current_scope)?;
        } else if lateral.is_some() {
            self.check_lateral_join(join, &right_rel, &current_scope)?;
        }

        let mut using = Vec::new();
        let first = self.collected_subqueries.borrow().len();
        let mut condition = match constraint {
            Some(ast::JoinCriteria::On(on)) => {
                // Build a merged scope for analyzing the ON condition
                let mut merged = self.new_scope();
                merged.merge(&current_scope);
                merged.merge(&right_scope);
                let merged = self.with_enclosing(merged);
                Some(self.require_boolean_predicate(
                    self.analyze_expr(&on.expression, &merged)?,
                    "JOIN ON clause",
                    on.expression.span(),
                )?)
            }
            Some(ast::JoinCriteria::Using(ast::JoinUsing { columns, .. })) => {
                // Convert USING(col1, col2) to ON left.col1 = right.col1 AND ...
                //
                // Each USING column resolves to *different* ColumnIds on
                // each side of the join (the LEFT child's binding and the
                // RIGHT child's binding). We build the BinaryOp with
                // distinct left/right ColumnRefs so that downstream
                // optimizer passes (in particular `shuffle_join_column_ids`
                // and HashPartitioned distribution derivation) see both
                // ids as the join key on its respective side. Using the
                // same merged id on both sides causes the optimizer to
                // produce a distribution spec keyed on only one id, which
                // fragment-builder cannot resolve against the other
                // child's scope.
                let mut conds = Vec::new();
                let mut seen = std::collections::HashSet::new();
                for col_obj in columns {
                    self.check_control()?;
                    let col_name = col_obj.value.clone();
                    if !seen.insert(col_name.to_lowercase()) {
                        return Err(AnalyzeError::duplicate_column_name(
                            format!("Column '{col_name}' appears multiple times in USING clause"),
                            col_obj.span,
                        ));
                    }
                    let (left_id, left_type) =
                        current_scope.resolve_at(None, &col_name, col_obj.span)?;
                    let (right_id, right_type) =
                        right_scope.resolve_at(None, &col_name, col_obj.span)?;
                    let side = |column_id, value_type| TypedExpr {
                        kind: ExprKind::ColumnRef {
                            column_id,
                            qualifier: None,
                            column: col_name.clone(),
                        },
                        value_type,
                    };
                    let left_ref = side(left_id, left_type);
                    let right_ref = side(right_id, right_type);
                    let common = self.require_common_trino_type(
                        &left_ref.value_type,
                        &right_ref.value_type,
                        col_obj.span,
                    )?;
                    let coerce = |value| self.coerce_common_value(value, &common, col_obj.span);
                    let (left_key, right_key) =
                        (coerce(left_ref.clone())?, coerce(right_ref.clone())?);
                    let value = match join_kind {
                        JoinKind::FullOuter => {
                            let padded = |mut expr: TypedExpr| {
                                expr.value_type =
                                    super::helpers::with_nullability(expr.value_type, true);
                                coerce(expr)
                            };
                            super::resolve_expr::resolved_scalar_call_at(
                                &self.binding_finalizer(),
                                "coalesce",
                                vec![padded(left_ref)?, padded(right_ref)?],
                                col_obj.span,
                                self.constant_policy,
                            )?
                        }
                        JoinKind::RightOuter | JoinKind::RightSemi | JoinKind::RightAnti => {
                            right_key.clone()
                        }
                        _ => left_key.clone(),
                    };
                    let column_id = match &value.kind {
                        // A described column that merges two inputs names no
                        // origin table, so it needs an identity of its own.
                        ExprKind::ColumnRef { column_id, .. }
                            if self.factory.borrow().prepared_description.is_none() =>
                        {
                            *column_id
                        }
                        _ => {
                            let id = self.alloc_column_id(
                                None,
                                col_name.clone(),
                                value.value_type.clone(),
                            );
                            let logical = self.logical_output_type(None, &value, &current_scope)?;
                            self.factory.borrow_mut().set_logical_type(id, logical);
                            id
                        }
                    };
                    using.push(UsingColumn {
                        name: col_name,
                        left: left_id,
                        right: right_id,
                        column_id,
                        value,
                    });
                    conds.push(self.analyze_binary_operator(
                        novarocks_scalar_types::OperatorFunction::Equal,
                        left_key,
                        right_key,
                        col_obj.span,
                    )?);
                }
                if conds.is_empty() {
                    None
                } else {
                    let mut result = conds.pop().unwrap();
                    while let Some(prev) = conds.pop() {
                        self.check_control()?;
                        result = TypedExpr {
                            value_type: novarocks_scalar_types::FunctionValueType::new(
                                DataType::Boolean,
                                false,
                            ),

                            kind: ExprKind::BooleanConnective {
                                left: novarocks_sql_parser::ast::AstBox::new(prev),
                                op: crate::common::BooleanOp::And,
                                right: novarocks_sql_parser::ast::AstBox::new(result),
                            },
                        };
                    }
                    Some(result)
                }
            }
            Some(ast::JoinCriteria::Natural(ast::NaturalJoin { span })) => {
                return Err(AnalyzeError::unsupported_query_shape(
                    "NATURAL JOIN is not yet supported",
                    *span,
                ));
            }
            None => None,
        };

        let subqueries = self.bind_occurrences(first, condition.iter_mut())?;
        if let Some(item) = subqueries
            .iter()
            .find(|s| super::subquery::is_json_member(s))
        {
            return Err(AnalyzeError::unsupported_query_shape(
                "JSON IN subquery is not supported in JOIN ON",
                item.origin,
            ));
        }
        if matches!(join_kind, JoinKind::Inner)
            && let Some(predicate) = &condition
        {
            self.factory
                .borrow_mut()
                .access
                .record_reader_filter(predicate);
        }
        let current_scope = AnalyzerScope::join(current_scope, right_scope, join_kind, &using);
        let current_rel = Relation::Join(novarocks_sql_parser::ast::AstBox::new(JoinRelation {
            subqueries: subqueries.into(),
            naa_author: None,
            left: current_rel,
            right: right_rel,
            join_type: join_kind,
            condition,
            using,
            lateral,
        }));

        Ok((current_rel, current_scope))
    }

    /// Internal calls used by both expression subqueries and LATERAL.
    /// Only a scalar request can need an assertion over its right outputs.
    pub(super) fn bind_decorrelation(
        &self,
        span: novarocks_sql_parser::Span,
        left: &AnalyzerScope,
        scalar_columns: &[OutputColumn],
    ) -> Result<Lateral, AnalyzeError> {
        use novarocks_functions::FunctionArgument;
        use novarocks_scalar_types::FunctionValueType;

        let finalizer = self.binding_finalizer();
        let mut any_value = std::collections::HashMap::new();
        let fixed = left
            .iter_columns()
            .map(|(_, _, _, ty, _)| ty)
            .filter(|ty| !Lateral::can_group(ty));
        for ty in fixed.chain(scalar_columns.iter().map(|field| &field.value_type)) {
            // A right output can be null-extended before the per-row count.
            for ty in [
                ty.clone(),
                ty.with_nullable(true).expect("valid nullable root"),
            ] {
                if any_value.contains_key(&ty) {
                    continue;
                }
                let selected = self
                    .function_catalog
                    .resolve_aggregate_binding_trusted(
                        "any_value",
                        1,
                        &[FunctionArgument::Value {
                            value_type: ty.clone(),
                            constant: None,
                        }],
                        self.control,
                    )
                    .map_err(AnalyzeError::function_binding)?;
                any_value.insert(ty, finalizer.finish(selected, "any_value", span)?);
            }
        }
        let scalar = if scalar_columns.is_empty() {
            None
        } else {
            let selected = crate::functions::resolve_sql_aggregate_binding(
                self.function_catalog,
                "count",
                &[TypedExpr {
                    kind: ExprKind::Literal(LiteralValue::Int(1)),
                    value_type: FunctionValueType::new(DataType::Int64, false),
                }],
                &[],
                true,
                self.constant_policy,
                self.control,
            )
            .map_err(AnalyzeError::function_binding)?;
            let count = finalizer.finish(selected, "count", span)?;
            let selected = crate::functions::bind_assertion(
                self.function_catalog,
                crate::functions::ASSERT_SCALAR_SUBQUERY_ID,
                &[FunctionArgument::Value {
                    value_type: FunctionValueType::new(DataType::Boolean, false),
                    constant: None,
                }],
                self.control,
            )
            .map_err(AnalyzeError::function_binding)?;
            Some(ScalarCardinality {
                count,
                assertion: finalizer.finish(selected, "assert_scalar_subquery", span)?,
            })
        };
        // The key only separates rows, so the definition of a view that uses
        // LATERAL does not become volatile. This binding records no effects.
        let key = super::expression_typing::type_scalar_call_with_catalog(
            self.function_catalog,
            novarocks_expression::typing::NodeShape::CatalogCall {
                name: "uuid",
                expected_result: None,
            },
            vec![],
            self.sql_semantics.sql_mode().decimal_overflow_policy(),
            self.constant_policy,
            self.control,
            span,
        )?;
        let window = |name| {
            super::resolve_expr::bind_window_call(
                &self.binding_finalizer(),
                name,
                vec![],
                span,
                self.constant_policy,
            )
            .map(|(_, binding)| binding)
        };
        let position = || TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(0)),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        };
        let at_most = super::expression_typing::type_scalar_call_with_catalog(
            self.function_catalog,
            novarocks_expression::typing::NodeShape::Operator(
                novarocks_scalar_types::OperatorFunction::LessThanOrEqual,
            ),
            vec![position(), position()],
            self.sql_semantics.sql_mode().decimal_overflow_policy(),
            self.constant_policy,
            self.control,
            span,
        )?;
        Ok(Lateral {
            any_value,
            scalar,
            row_number: window("row_number")?,
            rank: window("rank")?,
            at_most: at_most.binding,
            span,
            row_key: TypedExpr {
                value_type: key.value_type().clone(),
                kind: ExprKind::FunctionCall {
                    name: "uuid".to_owned(),
                    args: key.args.into(),
                    distinct: false,
                    volatility: key.binding.semantics.volatility,
                    binding: key.binding,
                },
            },
        })
    }

    /// RIGHT and FULL joins keep right rows that have no left row, so their
    /// LATERAL side cannot read one.
    fn check_lateral_join(
        &self,
        join: &ast::Join,
        right: &Relation,
        left_scope: &AnalyzerScope,
    ) -> Result<(), AnalyzeError> {
        let name = match join.kind {
            ast::JoinType::Right => "RIGHT",
            ast::JoinType::Full => "FULL",
            _ => return Ok(()),
        };
        self.check_left_unread(join, right, left_scope, name)?;
        match &join.criteria {
            Some(ast::JoinCriteria::On(on))
                if name == "FULL" && !is_true_literal(&on.expression) =>
            {
                Err(AnalyzeError::unsupported_query_shape(
                    "FULL JOIN involving LATERAL relation is only supported with condition ON TRUE",
                    on.expression.span(),
                ))
            }
            _ => Ok(()),
        }
    }

    fn check_left_unread(
        &self,
        join: &ast::Join,
        right: &Relation,
        left_scope: &AnalyzerScope,
        name: &str,
    ) -> Result<(), AnalyzeError> {
        if !relation_reads_scope(right, left_scope) {
            return Ok(());
        }
        // The bound relation has no source positions. Without the left scope,
        // the first lateral reference is the name that fails.
        let span = self
            .analyze_from_with_outer(&join.right, None)
            .err()
            .and_then(|error| error.span())
            .unwrap_or(join.span);
        Err(AnalyzeError::at(
            crate::analyze_error::AnalyzeErrorKind::InvalidColumnReference,
            format!("LATERAL reference not allowed in {name} JOIN"),
            span,
        ))
    }

    /// JSON_TABLE runs once per left row, so RIGHT joins as INNER and FULL
    /// joins as LEFT. Neither may read the left row.
    fn check_json_table_join(
        &self,
        join: &ast::Join,
        right: &Relation,
        left_scope: &AnalyzerScope,
    ) -> Result<JoinKind, AnalyzeError> {
        let (kind, name, reads_left) = match join.kind {
            ast::JoinType::Cross | ast::JoinType::Implicit => return Ok(JoinKind::Cross),
            ast::JoinType::Inner => (JoinKind::Inner, "INNER", true),
            ast::JoinType::Left => (JoinKind::LeftOuter, "LEFT", true),
            ast::JoinType::Right => (JoinKind::Inner, "RIGHT", false),
            ast::JoinType::Full => (JoinKind::LeftOuter, "FULL", false),
        };
        if !reads_left {
            self.check_left_unread(join, right, left_scope, name)?;
        }
        let span = match &join.criteria {
            None | Some(ast::JoinCriteria::Natural(_)) => return Ok(kind),
            Some(ast::JoinCriteria::On(on)) if is_true_literal(&on.expression) => return Ok(kind),
            Some(ast::JoinCriteria::On(on)) => on.expression.span(),
            Some(ast::JoinCriteria::Using(_)) => join.span,
        };
        Err(AnalyzeError::unsupported_query_shape(
            format!("{name} JOIN involving JSON_TABLE is only supported with condition ON TRUE"),
            span,
        ))
    }

    #[recursive::recursive]
    pub(super) fn analyze_relation_with_alias(
        &self,
        factor: &ast::Relation,
        outer_scope: Option<&AnalyzerScope>,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        self.check_control()?;
        match factor {
            ast::Relation::Aliased(node) => {
                if alias.is_some() {
                    return Err(AnalyzeError::unsupported_query_shape(
                        "nested relation aliases are not supported",
                        node.span,
                    ));
                }
                let alias = RelationAlias::from_node(node)?;
                self.analyze_relation_with_alias(&node.relation, outer_scope, Some(alias))
            }
            ast::Relation::Join(join) => {
                if alias.is_some() {
                    return Err(AnalyzeError::unsupported_query_shape(
                        "alias on parenthesized JOIN is not yet supported",
                        join.span,
                    ));
                }
                let (left, scope) = self.analyze_from_with_outer(&join.left, outer_scope)?;
                self.analyze_join_after_left(join, left, scope)
            }
            ast::Relation::Table(node) => self.analyze_table_relation(node, alias),
            ast::Relation::TableSubquery(node) => self.analyze_derived_relation(&node.query, alias),
            ast::Relation::Lateral(node) => {
                let enclosing = self.visible_to_relation(outer_scope).map(std::rc::Rc::new);
                let child = self.nested_context(enclosing);
                let query = child.analyze_query(&node.query)?;
                self.absorb_semantic_scope(&child);
                self.derived_relation(query, alias)
            }
            ast::Relation::Unnest(node) => self.analyze_unnest(
                &node.expressions,
                alias,
                node.with_ordinality,
                node.span,
                self.visible_to_relation(outer_scope).as_ref(),
            ),
            ast::Relation::TableFunction(node) => self.analyze_table_function(node, alias),
            ast::Relation::JsonTable(node) => {
                self.analyze_json_table(node, alias, self.visible_to_relation(outer_scope).as_ref())
            }
            ast::Relation::Sampled(node) => self.analyze_sampled_relation(node, alias),
            ast::Relation::Pivot(node) => self.analyze_pivot(node, alias),
            ast::Relation::PatternRecognition(node) => self.analyze_row_pattern(node, alias),
            ast::Relation::Nearest(_) => Err(AnalyzeError::unsupported_expression(
                "relation profile is not supported",
                factor.span(),
            )),
        }
    }

    pub(super) fn analyze_table_query(
        &self,
        table: &ast::Table,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        self.check_control()?;
        self.analyze_table_relation(table, None)
    }

    fn analyze_table_relation(
        &self,
        node: &ast::Table,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let (relation, mut scope) = self.bind_table_relation(node, alias)?;
        if alias.is_none() && node.name.parts.len() > 1 {
            scope.register_relation_path(&node.name);
        }
        Ok((relation, scope))
    }

    fn bind_table_relation(
        &self,
        node: &ast::Table,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        if let Some((site, source)) = self.statement_relation
            && std::ptr::eq(site, node)
        {
            return self.analyze_system_table(
                source.declaration.clone(),
                alias,
                node.name
                    .parts
                    .last()
                    .map(|part| part.value.as_str())
                    .unwrap_or(&source.declaration.table),
                Some(source.kind),
                node.name.span,
            );
        }
        let name = &node.name;
        let version = node.query_period.as_ref();
        if let Some(period) = version {
            super::iceberg_ref::query_period_end(period)?;
        }
        if node.branch.is_some() {
            return Err(AnalyzeError::unsupported_query_shape(
                "table branches in FROM are not supported",
                node.span,
            ));
        }
        let view = TableNameView::new(name);
        let parts: Vec<String> = view.parts().map(str::to_owned).collect();
        let metadata = view.metadata;
        let name_span = view.base_span;

        // `$<metatype>` is a parser-owned relation field. Capability
        // admission stays in analysis, after catalog resolution.
        if let Some(metadata) = metadata {
            if let Some(version) = version {
                return Err(AnalyzeError::unsupported_query_shape(
                    "time travel is not supported on metadata relations",
                    version.span,
                ));
            }
            let metadata_ty = crate::planner::table::SqlMetadataTableKind::parse(metadata.value)
                .map_err(|_| {
                    AnalyzeError::unsupported_query_shape(
                        format!(
                            "unsupported iceberg metadata table type: {}",
                            metadata.value
                        ),
                        metadata.span,
                    )
                })?;
            // Reject branch/tag combo: `t.branch_dev$snapshots` is meaningless.
            if let Some(last) = parts.last()
                && (last.starts_with("branch_") || last.starts_with("tag_"))
            {
                return Err(AnalyzeError::invalid_query_shape(
                    format!(
                        "iceberg metadata table cannot be combined with branch/tag suffix: {parts:?}"
                    ),
                    name_span,
                ));
            }

            let (catalog_override, db_lower, tbl_lower) = match parts.as_slice() {
                [tbl] => (
                    None,
                    self.current_database.to_lowercase(),
                    tbl.to_lowercase(),
                ),
                [db, tbl] => (None, db.to_lowercase(), tbl.to_lowercase()),
                [cat, db, tbl] => (
                    Some(cat.to_lowercase()),
                    db.to_lowercase(),
                    tbl.to_lowercase(),
                ),
                _ => {
                    return Err(AnalyzeError::invalid_query_shape(
                        format!(
                            "iceberg metadata table requires <tbl> | <db>.<tbl> | <cat>.<db>.<tbl>, got: {parts:?}"
                        ),
                        name_span,
                    ));
                }
            };

            let metadata_provider = self.catalog.iceberg_metadata_provider().ok_or_else(|| {
                AnalyzeError::unsupported_query_shape(
                    "iceberg metadata table lookup is not supported by this catalog",
                    name_span,
                )
            })?;
            let table_def = metadata_provider
                .get_iceberg_metadata_table(
                    catalog_override.as_deref(),
                    &db_lower,
                    &tbl_lower,
                    metadata_ty.connector_kind(),
                )
                .map_err(|error| AnalyzeError::unknown_table(error, name_span))?;
            if metadata_ty == MetadataTableKind::Partitions {
                let derived_name = format!("{tbl_lower}$partitions");
                return self.analyze_derived_metadata_view(
                    &table_def,
                    &derived_name,
                    alias,
                    &derived_name,
                    name_span,
                );
            }
            return self.analyze_iceberg_metadata_scan(
                db_lower,
                table_def.planner,
                metadata_ty,
                name.span,
                format!("{tbl_lower}${}", metadata.value.to_lowercase()),
                alias.map(|a| a.name.value.clone()),
            );
        }

        let (catalog_override, db, tbl) = match parts.len() {
            1 => (None, self.current_database.to_string(), parts[0].clone()),
            2 => (None, parts[0].clone(), parts[1].clone()),
            3 => (
                Some(parts[0].to_lowercase()),
                parts[1].clone(),
                parts[2].clone(),
            ),
            _ => {
                return Err(AnalyzeError::invalid_query_shape(
                    format!("unsupported table name: {name:?}"),
                    name_span,
                ));
            }
        };
        let db_lower = db.to_lowercase();
        let tbl_lower = tbl.to_lowercase();

        if parts.len() == 1 {
            if self.pending_ctes.contains(&tbl_lower) {
                return Err(AnalyzeError::invalid_query_shape(
                    format!("forward CTE reference is not supported: {tbl_lower}"),
                    name_span,
                ));
            }

            if let Some(&cte_id) = self.ctes.get(&tbl_lower) {
                if let Some(version) = version {
                    return Err(AnalyzeError::unsupported_query_shape(
                        "time travel is not supported on a CTE relation",
                        version.span,
                    ));
                }
                let cte_id = self
                    .cte_registry
                    .borrow()
                    .reference_producer(cte_id, node)?;
                let alias_name = alias.as_ref().map(|a| a.name.value.clone()).unwrap_or(tbl);
                return self.bind_cte_reference(cte_id, alias_name, alias, name_span);
            }
        }

        if name.parts.last().is_some_and(|part| part.quoted)
            && let Some(metadata) = self.catalog.resolve_quoted_iceberg_metadata(
                name,
                catalog_override.as_deref(),
                &db_lower,
            )
        {
            if let Some(version) = version {
                return Err(AnalyzeError::unsupported_query_shape(
                    "time travel is not supported on metadata relations",
                    version.span,
                ));
            }
            let table = metadata
                .resolved
                .map_err(|error| AnalyzeError::unknown_table(error, name_span))?;
            if metadata.kind == MetadataTableKind::Partitions {
                let derived_name = format!("{}$partitions", metadata.relation.table);
                return self.analyze_derived_metadata_view(
                    &table,
                    &derived_name,
                    alias,
                    &tbl,
                    name_span,
                );
            }
            let qualifier = alias.map(|a| a.name.value.clone()).unwrap_or(tbl);
            return self.analyze_iceberg_metadata_scan(
                metadata.relation.namespace,
                table.planner,
                metadata.kind,
                name.span,
                tbl_lower,
                Some(qualifier),
            );
        }

        if let Some(declaration) = self.catalog.resolve_system_table_for_analysis(
            catalog_override.as_deref(),
            &db_lower,
            &tbl_lower,
            version,
        )? {
            if let Some(version) = version {
                return Err(AnalyzeError::unsupported_query_shape(
                    "time travel is not supported on a system table",
                    version.span,
                ));
            }
            return self.analyze_system_table(declaration.clone(), alias, &tbl, None, name.span);
        }

        let resolved_table = if let Some(version) = version {
            // Diagnose an invalid saved selection before asking the
            // closed catalog for a key its collector did not publish.
            crate::planning::catalog::parse_time_travel_selection(version, &parts.join("."))?;
            self.catalog.resolve_table_version_for_analysis(
                catalog_override.as_deref(),
                &db_lower,
                &tbl_lower,
                version,
            )?
        } else {
            if let Some(view) = self.catalog.resolve_view_for_analysis(
                catalog_override.as_deref(),
                &db_lower,
                &tbl_lower,
            )? {
                return self.analyze_view_relation(view, alias, &tbl, name_span);
            }
            if self.purpose == super::QueryAnalysisPurpose::Ordinary
                && self
                    .prepared_parameters
                    .is_none_or(|inputs| !inputs.is_description())
            {
                self.catalog.resolve_table_reference_for_analysis(
                    catalog_override.as_deref(),
                    &db_lower,
                    &tbl_lower,
                    name_span,
                )?
            } else {
                self.catalog
                    .resolve_table_for_analysis(catalog_override.as_deref(), &db_lower, &tbl_lower)
                    .map_err(|error| AnalyzeError::unknown_table(error, name_span))?
            }
        };
        let mut table_def = resolved_table.planner;
        let alias_name = alias.map(|a| a.name.value.clone());

        // Build scope
        let mut scope = self.new_scope();
        let crate::planner::table::ScanSource::Sql(source) = &mut table_def.source;
        if self.purpose.is_mv_definition() {
            source.mv_view_path = self.factory.borrow().access.definition_view_path();
        }
        let mv_view_columns = source.mv_view.take().map(|view| {
            let ordinals = view.storage_ordinals.clone();
            source.display_mv = Some(std::sync::Arc::new(view));
            ordinals
        });
        let qualifier = alias_name.as_deref().unwrap_or_else(|| {
            if mv_view_columns.is_some() {
                &tbl
            } else {
                &table_def.name
            }
        });
        let mut column_ids = scope.add_table(
            Some(qualifier),
            &resolved_table.catalog.columns,
            self.control,
        )?;
        // Authorize the SQL relation and public columns, never a private
        // materialized storage layout or its helper fields.
        let mut identity = resolved_table.catalog.identity.clone();
        if mv_view_columns.is_some() {
            identity.namespace.clone_from(&db_lower);
            identity.table.clone_from(&tbl_lower);
        }
        self.factory
            .borrow_mut()
            .access
            .relation_reference(&identity, name.span);
        let occurrence = self.factory.borrow_mut().access.bind(
            identity,
            name.span,
            column_ids
                .iter()
                .zip(&resolved_table.catalog.columns)
                .map(|(&id, column)| (id, column.name.as_str())),
        );
        self.factory
            .borrow_mut()
            .access
            .mv_source(occurrence, source)?;
        if source.mv_read_selection() == crate::planner::table::SqlMvReadSelection::Branch
            && let Some(crate::planning::catalog::SqlTimeTravelSelection::NamedReference(branch)) =
                source.mv_read_selection_key()
        {
            self.factory
                .borrow_mut()
                .access
                .set_branch(occurrence, branch);
        }
        if (self.purpose == super::QueryAnalysisPurpose::WriteSource
            || self
                .prepared_parameters
                .is_some_and(|parameters| parameters.is_description()))
            && name.span == novarocks_sql_parser::SYNTHETIC
        {
            self.factory
                .borrow_mut()
                .access
                .generated_target(occurrence);
        }
        if let Some(ordinals) = &mv_view_columns {
            let mut physical = vec![None; table_def.columns.len()];
            for (ordinal, column) in ordinals.iter().zip(column_ids) {
                physical[*ordinal] = Some(column);
            }
            column_ids = table_def
                .columns
                .iter()
                .zip(physical)
                .map(|(field, column)| {
                    if let Some(column) = column {
                        Ok(column)
                    } else {
                        let ty = field
                            .declared_value_type()
                            .map_err(|error| AnalyzeError::internal(error.to_string()))?;
                        Ok(self
                            .factory
                            .borrow_mut()
                            .create(None, field.name.clone(), ty))
                    }
                })
                .collect::<Result<Vec<_>, AnalyzeError>>()?;
        }
        self.describe_table_origin(&column_ids, &resolved_table.catalog.identity);
        // Register Iceberg V3 row-lineage pseudo-columns (_row_id,
        // _last_updated_sequence_number) when the table carries them.
        // These are hidden from SELECT * but resolvable by explicit name.
        if !resolved_table.catalog.hidden_columns.is_empty() {
            let meta_ids = scope.add_iceberg_metadata_columns(
                qualifier,
                &resolved_table.catalog.hidden_columns,
                self.control,
            )?;
            self.factory.borrow_mut().access.extend(
                occurrence,
                meta_ids
                    .iter()
                    .zip(&resolved_table.catalog.hidden_columns)
                    .map(|(&id, column)| (id, column.name.as_str())),
            );
            if self.purpose.is_mv_definition() || self.factory.borrow().access.mv_policy.is_some() {
                for column in &resolved_table.catalog.hidden_columns {
                    self.factory.borrow_mut().access.record_physical_input(
                        occurrence,
                        source.binding,
                        &column.name,
                    );
                }
            }
            self.describe_table_origin(&meta_ids, &resolved_table.catalog.identity);
            column_ids.extend(meta_ids);
        }

        let column_aliases = alias
            .as_ref()
            .map(|alias| alias.columns.to_vec())
            .unwrap_or_default();
        let alias_span = alias.map(|alias| alias.span).unwrap_or(name_span);
        let qualifier = qualifier.to_owned();
        self.factory.borrow_mut().access.bind_ordinary_table();
        let relation = Relation::Scan(ScanRelation {
            column_aliases: column_aliases.clone(),
            alias_span,
            database: if mv_view_columns.is_some() {
                source.table.namespace.clone()
            } else {
                db_lower
            },
            table: table_def,
            alias: alias_name,
            column_ids,
        });

        let (relation, mut scope) =
            self.protect_relation(relation, scope, occurrence, name.span, &qualifier)?;
        scope.apply_column_aliases(&column_aliases, alias_span)?;
        Ok((relation, scope))
    }

    pub(super) fn describe_table_origin(
        &self,
        columns: &[ColumnId],
        origin: &novarocks_catalog_types::naming::TableIdentity,
    ) {
        if let Some(description) = &mut self.factory.borrow_mut().prepared_description {
            let origin = std::sync::Arc::new(origin.clone());
            for &column in columns {
                description.set_origin(column, std::sync::Arc::clone(&origin));
            }
        }
    }

    fn analyze_iceberg_metadata_scan(
        &self,
        database: String,
        table: TableDef,
        metadata_table_type: MetadataTableKind,
        span: novarocks_sql_parser::Span,
        relation_name: String,
        alias: Option<String>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let mut scope = self.new_scope();
        let qualifier = alias.as_deref().unwrap_or(&table.name);
        // Keep the captured schema and share the same ColumnIds with the scan.
        let column_ids = table
            .columns
            .iter()
            .map(|column| scope.add_table_column(Some(qualifier), column, self.control))
            .collect::<Result<Vec<_>, AnalyzeError>>()?;
        let crate::planner::table::ScanSource::Sql(source) = &table.source;
        self.factory
            .borrow_mut()
            .access
            .unknown_policy_source(crate::planning::mv::SqlMvUnknownSourceKind::IcebergMetadata);
        let identity = novarocks_catalog_types::naming::TableIdentity::new(
            &source.table.catalog,
            &database,
            &relation_name,
        );
        self.factory
            .borrow_mut()
            .access
            .relation_reference(&identity, span);
        let occurrence = self.factory.borrow_mut().access.bind(
            identity,
            span,
            column_ids
                .iter()
                .zip(&table.columns)
                .map(|(&id, column)| (id, column.name.as_str())),
        );
        if self.factory.borrow().prepared_description.is_some() {
            let origin = novarocks_catalog_types::naming::TableIdentity::new(
                &source.table.catalog,
                &database,
                &table.name,
            );
            self.describe_table_origin(&column_ids, &origin);
        }
        let qualifier = qualifier.to_owned();
        let relation = Relation::IcebergMetadataScan(IcebergMetadataScanRelation {
            database,
            table,
            metadata_table_type,
            alias,
            column_ids,
        });
        self.protect_relation(relation, scope, occurrence, span, &qualifier)
    }

    pub(super) fn bind_cte_reference(
        &self,
        cte_id: crate::analysis::cte::CteId,
        alias_name: String,
        alias: Option<RelationAlias<'_>>,
        span: novarocks_sql_parser::Span,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let visible = |column| self.is_enclosing_column(column);
        if !self
            .cte_registry
            .borrow_mut()
            .reference_correlated(cte_id, visible)
        {
            return Err(AnalyzeError::unsupported_query_shape(
                "A WITH query that reads columns outside its LATERAL subquery supports one \
                 reference, outside expression subqueries",
                span,
            ));
        }
        let (producer_columns, entry_id) = {
            let registry = self.cte_registry.borrow();
            let entry = registry
                .get(cte_id)
                .ok_or_else(|| AnalyzeError::internal(format!("unknown CTE id: {cte_id}")))?;
            (entry.output_columns.clone(), entry.id)
        };
        self.factory
            .borrow_mut()
            .try_reserve_columns(producer_columns.len())
            .map_err(AnalyzeError::control)?;
        // Each CTE consume must mint fresh ColumnIds. The
        // producer's ColumnIds are owned by the body of the
        // WITH definition; if multiple consumes shared them,
        // downstream operators could not tell aliases apart
        // (e.g. `cte a, cte b WHERE a.x=1 AND b.x=2`).
        let producer_column_ids: Vec<ColumnId> = producer_columns
            .iter()
            .map(|col| {
                self.check_control()?;
                Ok(col.column_id)
            })
            .collect::<Result<Vec<_>, AnalyzeError>>()?;
        let mut output_columns: Vec<OutputColumn> = producer_columns
            .into_iter()
            .map(|col| {
                self.check_control()?;
                let new_id = self.alloc_column_id(
                    Some(alias_name.clone()),
                    col.name.clone(),
                    col.value_type.clone(),
                );
                // A consume changes only the symbol identity. Carry
                // the producer's complete same-value source facts.
                self.factory
                    .borrow_mut()
                    .transfer_value_provenance(col.column_id, new_id)
                    .map_err(AnalyzeError::internal)?;
                Ok(OutputColumn {
                    field_name: col.field_name.clone(),
                    aliased: col.aliased,
                    column_id: new_id,
                    name: col.name,
                    value_type: col.value_type.clone(),

                    is_internal: false,
                })
            })
            .collect::<Result<Vec<_>, AnalyzeError>>()?;
        if let Some(alias) = alias {
            crate::analysis::schema::apply_column_aliases(
                &mut output_columns,
                alias.columns,
                alias.span,
            )?;
        }
        let mut scope = self.new_scope();
        for col in &output_columns {
            self.check_control()?;
            scope.add_field(Some(&alias_name), col);
        }
        Ok((
            Relation::CTEConsume {
                cte_id: entry_id,
                alias: alias_name,
                output_columns,
                producer_column_ids,
            },
            scope,
        ))
    }

    fn analyze_system_table(
        &self,
        declaration: Arc<SystemTableDeclaration>,
        alias: Option<RelationAlias<'_>>,
        qualifier: &str,
        statement_relation: Option<StatementSystemRelation>,
        span: novarocks_sql_parser::Span,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let alias_name =
            alias.map_or_else(|| qualifier.to_owned(), |alias| alias.name.value.clone());
        let mut output_columns = Vec::new();
        let mut required_columns = Vec::new();
        for (ordinal, column) in declaration.columns.iter().enumerate() {
            self.check_control()?;
            output_columns.push(OutputColumn {
                aliased: false,
                column_id: self.alloc_column_id(
                    Some(alias_name.clone()),
                    column.name.clone(),
                    column.value_type.clone(),
                ),
                name: column.name.clone(),
                field_name: Some(column.name.clone()),
                value_type: column.value_type.clone(),
                // The scope hides expansion. An explicit reference produces a
                // regular SQL value and can become a public result column.
                is_internal: false,
            });
            required_columns.push(ordinal);
        }
        let occurrence = if statement_relation.is_none() {
            self.factory
                .borrow_mut()
                .access
                .unknown_policy_source(crate::planning::mv::SqlMvUnknownSourceKind::System);
            let origin = novarocks_catalog_types::naming::TableIdentity::new(
                declaration.binding.catalog_name(),
                &declaration.schema,
                &declaration.table,
            );
            self.factory
                .borrow_mut()
                .access
                .relation_reference(&origin, span);
            Some(
                self.factory.borrow_mut().access.bind(
                    origin,
                    span,
                    output_columns
                        .iter()
                        .map(|field| (field.column_id, field.name.as_str())),
                ),
            )
        } else {
            None
        };
        if self.factory.borrow().prepared_description.is_some() {
            let origin = novarocks_catalog_types::naming::TableIdentity::new(
                declaration.binding.catalog_name(),
                &declaration.schema,
                &declaration.table,
            );
            let ids: Vec<_> = output_columns
                .iter()
                .map(|column| column.column_id)
                .collect();
            self.describe_table_origin(&ids, &origin);
        }
        let mut scope = self.new_scope();
        self.add_system_table_scope_fields(
            &mut scope,
            &alias_name,
            &declaration,
            &output_columns,
            &required_columns,
        )?;
        let relation = Relation::SystemTable {
            declaration,
            alias: alias_name.clone(),
            output_columns,
            required_columns,
            statement_relation,
        };
        let (relation, mut scope) = match occurrence {
            Some(id) => self.protect_relation(relation, scope, id, span, &alias_name)?,
            None => (relation, scope),
        };
        if let Some(alias) = alias {
            scope.apply_system_column_aliases(alias.columns, alias.span)?;
        }
        Ok((relation, scope))
    }

    pub(super) fn add_system_table_scope_fields(
        &self,
        scope: &mut AnalyzerScope,
        qualifier: &str,
        declaration: &SystemTableDeclaration,
        output_columns: &[OutputColumn],
        required_columns: &[usize],
    ) -> Result<(), AnalyzeError> {
        for (column, &ordinal) in output_columns.iter().zip(required_columns) {
            self.check_control()?;
            if declaration.columns[ordinal].hidden {
                scope.add_hidden_field(qualifier, column);
            } else {
                scope.add_field(Some(qualifier), column);
            }
        }
        Ok(())
    }

    fn analyze_derived_relation(
        &self,
        subquery: &ast::Query,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let resolved_query = self.analyze_query(subquery)?;
        self.derived_relation(resolved_query, alias)
    }

    /// The rows of a query as a relation of the enclosing FROM clause.
    pub(super) fn derived_relation(
        &self,
        resolved_query: ResolvedQuery,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        // Without an alias, the columns answer to their own names only.
        let alias_name = alias.as_ref().map(|a| a.name.value.clone());

        let output_columns = derived_table_output_columns(&resolved_query.output_columns, alias)?;

        // Build scope from subquery output columns.
        // Reuse the inner query's ColumnId so that distribution /
        // equivalence specs remain valid across the alias boundary.
        let mut scope = self.new_scope();
        for col in &output_columns {
            self.check_control()?;
            scope.add_field(alias_name.as_deref(), col);
        }

        let relation = Relation::Subquery {
            query: novarocks_sql_parser::ast::AstBox::new(resolved_query),
            alias: alias_name.unwrap_or_default(),
            output_columns,
        };

        Ok((relation, scope))
    }

    fn analyze_unnest(
        &self,
        expressions: &[ast::Expr],
        alias: Option<RelationAlias<'_>>,
        with_ordinality: bool,
        span: novarocks_sql_parser::Span,
        outer_scope: Option<&AnalyzerScope>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        if expressions.is_empty() {
            return Err(AnalyzeError::invalid_query_shape(
                "UNNEST requires at least one ARRAY or MAP expression",
                span,
            ));
        }
        let empty;
        let input_scope = match outer_scope {
            Some(left) => left,
            None => {
                empty = self.new_scope();
                &empty
            }
        };
        let mut input_subqueries = Vec::new();

        let mut args = Vec::with_capacity(expressions.len());
        for (idx, expr) in expressions.iter().enumerate() {
            self.check_control()?;
            let typed = self.bind_unnest_argument(expr, input_scope, &mut input_subqueries)?;
            if !matches!(
                &typed.value_type.data_type(),
                DataType::List(_) | DataType::Map(_, _)
            ) {
                return Err(AnalyzeError::invalid_function_argument(
                    format!(
                        "UNNEST argument {} must be ARRAY or MAP, got {:?}",
                        idx + 1,
                        typed.value_type.data_type()
                    ),
                    expr.span(),
                ));
            }
            args.push(typed);
        }
        let (binding, result_columns) = self.bind_unnest(&args, span)?;
        let width = result_columns.len() + usize::from(with_ordinality);
        let aliases = alias.map(|a| a.columns).unwrap_or_default();
        if !aliases.is_empty() && aliases.len() != width {
            return Err(AnalyzeError::mismatched_column_aliases(
                format!(
                    "UNNEST alias has {} columns but produces {width} columns",
                    aliases.len()
                ),
                alias.map(|alias| alias.span).unwrap_or(span),
            ));
        }
        let alias_name = alias.map(|a| a.name.value.clone());
        let qualifier = alias_name.as_deref();
        // Only declared ROW names enter lookup. An array element, a map
        // key or value, and the final position are otherwise anonymous.
        let mut names = args.iter().flat_map(|arg| {
            use novarocks_scalar_types::ValueKind;
            let (fields, width) = match arg.value_type.value_type().kind() {
                ValueKind::List(item) => match item.kind() {
                    ValueKind::Struct(fields) => (Some(fields), fields.len()),
                    _ => (None, 1),
                },
                ValueKind::Map { .. } => (None, 2),
                _ => unreachable!("UNNEST arguments have been bound"),
            };
            (0..width).map(move |i| fields.and_then(|fields| fields[i].row_name()))
        });
        let mut scope = self.new_scope();
        let mut output_columns = Vec::with_capacity(width);
        let mut ordinality = None;
        let position = with_ordinality
            .then(|| novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true));
        for (idx, value_type) in result_columns.iter().chain(position.iter()).enumerate() {
            self.check_control()?;
            super::helpers::validate_value_type(value_type, self.control)?;
            let field_name = if aliases.is_empty() {
                names.next().flatten().map(str::to_owned)
            } else {
                Some(aliases[idx].value.clone())
            };
            let name = field_name.clone().unwrap_or_else(|| {
                if idx == result_columns.len() {
                    "ordinality".to_string()
                } else if result_columns.len() == 1 {
                    "unnest".to_string()
                } else {
                    format!("unnest_{}", idx + 1)
                }
            });
            let column_id =
                self.alloc_column_id(alias_name.clone(), name.clone(), value_type.clone());
            if idx == result_columns.len() {
                ordinality = Some(column_id);
            }
            scope.add_analyzed_field_with_id(
                qualifier,
                &name,
                field_name.as_deref(),
                column_id,
                value_type.clone(),
            );
            output_columns.push(OutputColumn {
                aliased: false,
                field_name,
                column_id,
                name,
                value_type: value_type.clone(),
                is_internal: false,
            });
        }
        Ok((
            Relation::Unnest(UnnestRelation {
                input_subqueries: input_subqueries.into(),
                ordinality,
                args,
                binding,
                output_columns,
                alias: alias_name,
                computed: None,
            }),
            scope,
        ))
    }

    /// Bind the expansion of `args` and return its column types.
    pub(super) fn bind_unnest(
        &self,
        args: &[TypedExpr],
        span: novarocks_sql_parser::Span,
    ) -> Result<
        (
            crate::binding::SqlFunctionBinding,
            Vec<novarocks_scalar_types::FunctionValueType>,
        ),
        AnalyzeError,
    > {
        let function_arguments = args
            .iter()
            .map(|argument| {
                crate::analysis::function_argument(argument, self.constant_policy, self.control)
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(AnalyzeError::function_binding)?;
        let binding = self
            .function_catalog
            .resolve_table_binding("unnest", &function_arguments, self.control)
            .map_err(|error| {
                if let novarocks_functions::FunctionBindingError::Control(error) = error {
                    return AnalyzeError::control(error);
                }
                if matches!(
                    error,
                    novarocks_functions::FunctionBindingError::UnavailableImplementation(_)
                ) {
                    return AnalyzeError::function_binding(error).at_invalid_argument(span);
                }
                AnalyzeError::invalid_argument(format!("failed to bind UNNEST: {error}"), span)
            })?;
        let novarocks_functions::FunctionResultType::Relation(result_columns) =
            &binding.selected.result_type
        else {
            return Err(AnalyzeError::invalid_argument(
                "UNNEST binding must produce a relation",
                span,
            ));
        };
        let result_columns = result_columns.to_vec();
        Ok((
            self.binding_finalizer().finish(binding, "UNNEST", span)?,
            result_columns,
        ))
    }

    fn analyze_table_function(
        &self,
        invocation: &ast::TableFunctionInvocation,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        if crate::compiler::table_changes::is_catalog_function(&invocation.name) {
            let context = self.factory.borrow().access.context();
            let catalog_subject = self.factory.borrow().access.catalog_subject();
            let resolved = self.catalog.resolve_table_changes(
                invocation,
                None,
                None,
                &context,
                &catalog_subject,
            )?;
            self.factory
                .borrow_mut()
                .access
                .unknown_policy_source(crate::planning::mv::SqlMvUnknownSourceKind::TableChanges);
            self.factory
                .borrow_mut()
                .access
                .catalog_function(&resolved, invocation.span);
            let alias_name = alias.map(|alias| alias.name.value.clone());
            let column_aliases = alias
                .map(|alias| alias.columns.to_vec())
                .unwrap_or_default();
            let alias_span = alias.map_or(invocation.span, |alias| alias.span);
            let mut scope = self.new_scope();
            let column_ids = scope.add_table(
                alias_name.as_deref(),
                &resolved.catalog.columns,
                self.control,
            )?;
            scope.apply_column_aliases(&column_aliases, alias_span)?;
            self.factory.borrow_mut().access.bind_ordinary_table();
            return Ok((
                Relation::Scan(ScanRelation {
                    database: resolved.catalog.identity.namespace,
                    table: resolved.planner,
                    alias: alias_name,
                    column_ids,
                    column_aliases,
                    alias_span,
                }),
                scope,
            ));
        }
        if let Some(entry) = super::table_expansion::Expansion::lookup(&invocation.name)? {
            return self.expand_table_function(entry, invocation, alias);
        }
        if !invocation.copartitioning.is_empty() {
            return Err(AnalyzeError::unsupported_expression(
                "table function copartitioning is not supported",
                invocation.span,
            ));
        }
        let arguments = invocation
            .arguments
            .iter()
            .map(|argument| {
                let ast::TableFunctionArgumentValue::Expression(expression) = &argument.value
                else {
                    return Err(AnalyzeError::unsupported_expression(
                        "table and descriptor function arguments are not supported",
                        argument.span,
                    ));
                };
                Ok(TableArgument {
                    name: argument.name.as_ref(),
                    expression,
                    span: argument.span,
                })
            })
            .collect::<Result<Vec<_>, AnalyzeError>>()?;
        self.analyze_table_function_arguments(&invocation.name, &arguments, invocation.span, alias)
    }

    fn analyze_table_function_arguments(
        &self,
        name: &ast::ObjectName,
        arguments: &[TableArgument<'_>],
        span: novarocks_sql_parser::Span,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let names = name
            .parts
            .iter()
            .map(|part| part.value.to_ascii_lowercase())
            .collect::<Vec<_>>();
        match names.as_slice() {
            [only] if only == "__nr_ivm_delta" => {
                if arguments.iter().any(|argument| argument.name.is_some()) {
                    return Err(AnalyzeError::invalid_argument(
                        "__nr_ivm_delta requires positional arguments",
                        span,
                    ));
                }
                let expressions = arguments
                    .iter()
                    .map(|argument| argument.expression)
                    .collect::<Vec<_>>();
                return self.analyze_iceberg_delta_table_function(&expressions, span, alias);
            }
            [only] if only == "sequence" => {}
            [catalog, schema, function]
                if catalog == "system" && schema == "builtin" && function == "sequence" => {}
            _ => {
                return Err(AnalyzeError::unknown_function(
                    format!("Table function '{}' not registered", names.join(".")),
                    name.span,
                ));
            }
        }

        let named = arguments
            .iter()
            .filter(|argument| argument.name.is_some())
            .count();
        if named != 0 && named != arguments.len() {
            return Err(AnalyzeError::invalid_argument(
                "Named and positional arguments cannot be mixed",
                span,
            ));
        }
        const PARAMETERS: [&str; 3] = ["START", "STOP", "STEP"];
        let mut bound = [false; 3];
        let mut supplied = Vec::with_capacity(3);
        for (position, argument) in arguments.iter().enumerate() {
            self.check_control()?;
            let slot = if let Some(name) = argument.name {
                let canonical = if name.quoted {
                    name.value.clone()
                } else {
                    name.value.to_ascii_uppercase()
                };
                PARAMETERS
                    .iter()
                    .position(|parameter| *parameter == canonical)
                    .ok_or_else(|| {
                        AnalyzeError::invalid_function_argument(
                            format!("Unexpected argument name: {}", name.value),
                            name.span,
                        )
                    })?
            } else {
                if position >= PARAMETERS.len() {
                    return Err(AnalyzeError::invalid_argument(
                        "Too many arguments for sequence",
                        span,
                    ));
                }
                position
            };
            if std::mem::replace(&mut bound[slot], true) {
                return Err(AnalyzeError::invalid_function_argument(
                    format!("Duplicate argument: {}", PARAMETERS[slot]),
                    argument.span(),
                ));
            }
            supplied.push((slot, argument.expression));
        }
        if !bound[1] {
            return Err(AnalyzeError::missing_argument(
                "Missing required argument: STOP",
                span,
            ));
        }

        let [start, end, step] = self.bind_sequence_parameters(supplied, span)?;
        if let Some(alias) = alias
            && !alias.columns.is_empty()
            && alias.columns.len() != 1
        {
            return Err(AnalyzeError::mismatched_column_aliases(
                "Column alias count does not match the table function output",
                alias.name.span,
            ));
        }
        let column_name = alias
            .and_then(|alias| alias.columns.first().map(|column| column.value.clone()))
            .unwrap_or_else(|| "sequential_number".to_string());
        let alias_name = alias.map(|alias| alias.name.value.clone());

        let mut scope = self.new_scope();
        let output_column_id = scope.add_column(
            alias_name.as_deref(),
            &column_name,
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        );

        let relation = Relation::GenerateSeries(GenerateSeriesRelation {
            start,
            end,
            step,
            column_name,
            alias: alias_name,
            output_column_id,
        });
        Ok((relation, scope))
    }

    /// Analyze the IVM-A1 internal table function
    /// `__nr_ivm_delta('cat.ns.tbl', from_snapshot_id, to_snapshot_id)`.
    /// This function is produced by the IVM refresh driver (and exercised
    /// directly in tests) to scan the snapshot-range delta of an Iceberg
    /// base table.
    fn analyze_iceberg_delta_table_function(
        &self,
        arguments: &[&ast::Expr],
        span: novarocks_sql_parser::Span,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        if arguments.len() != 3 {
            return Err(AnalyzeError::invalid_argument(
                format!(
                    "__nr_ivm_delta requires 3 positional arguments \
                     (catalog.namespace.table, from_snapshot_id, to_snapshot_id), got {}",
                    arguments.len()
                ),
                span,
            ));
        }

        // Argument 0: three-part identifier as a string literal.
        let three_part = arguments[0];
        let three_part = match three_part {
            ast::Expr::Literal(ast::Literal {
                kind: ast::LiteralKind::String(s),
                ..
            }) => s.clone(),
            _ => {
                return Err(AnalyzeError::invalid_literal(
                    format!(
                        "__nr_ivm_delta argument 0 must be a string literal \
                         (catalog.namespace.table), got {three_part:?}"
                    ),
                    three_part.span(),
                ));
            }
        };
        let parts: Vec<&str> = three_part.split('.').collect();
        if parts.len() != 3 || parts.iter().any(|p| p.is_empty()) {
            return Err(AnalyzeError::invalid_argument(
                format!(
                    "__nr_ivm_delta argument 0 must be a three-part identifier \
                     'catalog.namespace.table', got '{three_part}'"
                ),
                arguments[0].span(),
            ));
        }
        let catalog = parts[0].to_string();
        let namespace = parts[1].to_string();
        let table_name = parts[2].to_string();

        // Argument 1 / 2: from_snapshot_id, to_snapshot_id (non-negative i64).
        let from_expr = arguments[1];
        let to_expr = arguments[2];
        let from_snapshot_id = eval_const_i64(from_expr).map_err(|error| {
            AnalyzeError::invalid_literal(
                format!("__nr_ivm_delta from_snapshot_id: {error}"),
                from_expr.span(),
            )
        })?;
        let to_snapshot_id = eval_const_i64(to_expr).map_err(|error| {
            AnalyzeError::invalid_literal(
                format!("__nr_ivm_delta to_snapshot_id: {error}"),
                to_expr.span(),
            )
        })?;
        if from_snapshot_id < 0 || to_snapshot_id < 0 {
            return Err(AnalyzeError::invalid_argument(
                format!(
                    "__nr_ivm_delta requires non-negative snapshot ids; \
                     got from={from_snapshot_id}, to={to_snapshot_id}"
                ),
                span,
            ));
        }

        // Look up the base table. `__nr_ivm_delta` requires that the table
        // exposes Iceberg v3 row-lineage metadata columns — without them
        // we cannot recover row identity across snapshots.
        let resolved_table = self
            .catalog
            .resolve_table_for_analysis(Some(&catalog), &namespace, &table_name)
            .map_err(|error| AnalyzeError::unknown_table(error, arguments[0].span()))?;
        let table_def = resolved_table.planner;
        if resolved_table.catalog.hidden_columns.is_empty() {
            return Err(AnalyzeError::invalid_argument(
                format!(
                    "__nr_ivm_delta requires base table '{three_part}' to expose Iceberg v3 \
                     row-lineage metadata columns; the table is not Iceberg v3"
                ),
                arguments[0].span(),
            ));
        }

        // Output schema = base table columns + row-lineage metadata columns.
        // Both are exposed as resolvable columns under the alias / table name.
        let alias_name = alias.map(|a| a.name.value.clone());
        let mut scope = self.new_scope();
        let qualifier = alias_name.as_deref().unwrap_or(&table_def.name);
        // Collect analyzer-allocated ColumnIds so the planner can reuse them on
        // the scan's output_columns, keeping ColumnRef ids consistent throughout
        // the plan (same pattern as `Relation::Scan`).
        let mut column_ids = scope.add_table(
            Some(qualifier),
            &resolved_table.catalog.columns,
            self.control,
        )?;
        let meta_ids = scope.add_iceberg_metadata_columns(
            qualifier,
            &resolved_table.catalog.hidden_columns,
            self.control,
        )?;
        column_ids.extend(meta_ids);
        self.factory.borrow_mut().access.bind_ordinary_table();

        let relation = Relation::IcebergDeltaScan(IcebergDeltaScanRelation {
            catalog,
            namespace,
            table_name,
            table: table_def,
            from_snapshot_id,
            to_snapshot_id,
            alias: alias_name,
            column_ids,
        });
        Ok((relation, scope))
    }
}

fn is_true_literal(expression: &ast::Expr) -> bool {
    matches!(
        expression,
        ast::Expr::Literal(ast::Literal {
            kind: ast::LiteralKind::Boolean(true),
            ..
        })
    )
}

/// Whether evaluating `relation` reads a column of `scope`.
fn lateral_query(relation: &ast::Relation) -> Option<&ast::Query> {
    match relation {
        ast::Relation::Aliased(node) => lateral_query(&node.relation),
        ast::Relation::Lateral(node) => Some(&node.query),
        _ => None,
    }
}

/// Whether the right side of a join can name the columns of its left side.
/// A parenthesized join cannot, even if it starts with such a relation.
fn reads_siblings(relation: &ast::Relation) -> bool {
    match relation {
        ast::Relation::Aliased(node) => reads_siblings(&node.relation),
        ast::Relation::Lateral(_) | ast::Relation::Unnest(_) | ast::Relation::JsonTable(_) => true,
        _ => false,
    }
}

fn relation_reads_scope(relation: &Relation, scope: &AnalyzerScope) -> bool {
    use crate::analysis::walk;
    let Ok(unread) =
        walk::try_for_each_relation_expression::<std::convert::Infallible>(relation, &mut |expr| {
            Ok(!walk::any_expression(expr, &|expr| {
                matches!(&expr.kind, ExprKind::ColumnRef { column_id, .. }
                    if scope.contains_column_id(*column_id))
            }))
        });
    !unread
}

fn parse_join_operator(
    kind: ast::JoinType,
    criteria: Option<&ast::JoinCriteria>,
) -> (JoinKind, Option<&ast::JoinCriteria>) {
    let kind = match kind {
        ast::JoinType::Cross | ast::JoinType::Implicit => return (JoinKind::Cross, None),
        ast::JoinType::Inner => JoinKind::Inner,
        ast::JoinType::Left => JoinKind::LeftOuter,
        ast::JoinType::Right => JoinKind::RightOuter,
        ast::JoinType::Full => JoinKind::FullOuter,
    };
    (kind, criteria)
}

fn derived_table_output_columns(
    columns: &[OutputColumn],
    alias: Option<RelationAlias<'_>>,
) -> Result<Vec<OutputColumn>, AnalyzeError> {
    let Some(alias) = alias else {
        return Ok(columns.to_vec());
    };
    if alias.columns.is_empty() {
        return Ok(columns.to_vec());
    }
    let mut fields = columns.to_vec();
    crate::analysis::schema::apply_column_aliases(&mut fields, alias.columns, alias.span)?;
    Ok(fields)
}
