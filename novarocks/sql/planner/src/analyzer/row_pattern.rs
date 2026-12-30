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

//! MATCH_RECOGNIZE. A condition or a measure reads input columns of rows that
//! the match has labelled, so each such read becomes a column of its own. The
//! conditions stay with the pattern. The measures are an ordinary projection
//! above it.

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
use std::rc::Rc;

use arrow::datatypes::DataType;
use novarocks_scalar_types::{
    FunctionValueType, RowPattern, RowPatternLabel, RowPatternNavigation, RowPatternOutput,
    RowPatternQuantifier, RowPatternRead, RowPatternSkip, RowPatternSource, RowPatternTerm,
};
use novarocks_sql_parser::printer::print_object_name;
use novarocks_sql_parser::{Span, ast};

use super::json_path::canonical_name;
use super::pivot::{expression_text, resolved_query};
use super::resolve_from::RelationAlias;
use super::scope::AnalyzerScope;
use super::{AnalyzerContext, OutputColumn, ProjectItem};
use crate::analysis::{
    ExprKind, Relation, ResolvedQuery, ResolvedSelect, RowPatternRelation, SortItem, TypedExpr,
};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use crate::column_id::ColumnId;
use crate::common::{PatternRead, RowPatternSpec};

/// Functions that only a row pattern gives a meaning.
const PATTERN_FUNCTIONS: [&str; 6] = [
    "FIRST",
    "LAST",
    "PREV",
    "NEXT",
    "CLASSIFIER",
    "MATCH_NUMBER",
];

/// The variables that a qualified name can use. A subset stands for several
/// primary variables, which are ascending here.
type Variables = HashMap<String, Box<[RowPatternLabel]>>;

/// How a name reads the input inside DEFINE or MEASURES.
pub(super) struct PatternScope {
    variables: Rc<Variables>,
    reads: RefCell<Vec<PatternRead>>,
}

impl AnalyzerContext<'_> {
    // Design: ADR-0463 (docs/adr/ADR-0463-execute-row-patterns-over-ordered-partitions.md)
    pub(super) fn analyze_row_pattern(
        &self,
        node: &ast::PatternRecognitionRelation,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        // The input does not see the left side of a join.
        let (input, scope) = self.analyze_relation_with_alias(&node.input, None, None)?;
        self.check_distinct_names(&node.input, &scope)?;
        let query = self.analyze_pattern_query(node, input, &scope)?;
        self.derived_relation(query, alias)
    }

    fn analyze_pattern_query(
        &self,
        node: &ast::PatternRecognitionRelation,
        input: Relation,
        scope: &AnalyzerScope,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let output = rows_per_match(node.rows_per_match);
        let mut results = PatternResults::default();
        let mut partition_by = Vec::with_capacity(node.partition_by.len());
        for key in &node.partition_by {
            let (name, expr) = self.pattern_key(key, scope, "PARTITION BY")?;
            results.push_input(self, name, &expr)?;
            partition_by.push(expr);
        }
        let mut order_by = Vec::new();
        for item in node.order_by.iter().flat_map(|order| &order.items) {
            let (name, expr) = self.pattern_key(&item.sort_key, scope, "ORDER BY")?;
            if !output.is_one_row() {
                results.push_input(self, name, &expr)?;
            }
            let (asc, nulls_first) = super::helpers::sort_item_flags(item);
            order_by.push(SortItem {
                expr,
                asc,
                nulls_first,
            });
        }

        let (labels, primary) = self.primary_variables(&node.pattern)?;
        let variables = with_subsets(&node.subsets, primary)?;
        let defined = defined_labels(node, &variables)?;
        self.check_quantifiers(&node.pattern)?;
        let skip = skip_target(node.after_match_skip_to.as_ref(), &variables)?;
        let variables = Rc::new(variables);
        self.check_pattern_expressions(node)?;
        check_search_mode(node)?;
        if output.shows_unmatched() {
            self.check_no_exclusion(&node.pattern)?;
        }
        let pattern = self.pattern_steps(&node.pattern, &variables)?;

        let conditions = PatternScope::over(scope, &variables);
        let mut definitions = Vec::with_capacity(defined.len());
        for (label, definition) in defined {
            let condition = self.analyze_expr(&definition.expression, &conditions)?;
            if *condition.value_type.data_type() != DataType::Boolean {
                return Err(AnalyzeError::type_mismatch(
                    format!(
                        "Expression defining a label must be boolean (actual type: {})",
                        type_text(&condition.value_type)
                    ),
                    definition.expression.span(),
                ));
            }
            definitions.push((label, condition));
        }

        let measured = PatternScope::over(scope, &variables);
        for measure in &node.measures {
            let mut expr = self.analyze_expr(&measure.expression, &measured)?;
            let logical = self.logical_output_type(Some(&measure.expression), &expr, &measured)?;
            if output.shows_unmatched() && !matches!(expr.kind, ExprKind::ColumnRef { .. }) {
                expr = self.only_in_a_match(expr, &measured);
            }
            let name = measure.name.value.clone();
            let column_id = self.alloc_column_id(None, name.clone(), expr.value_type.clone());
            self.factory
                .borrow_mut()
                .set_logical_type(column_id, logical);
            results.push(name, column_id, &expr);
        }
        if !output.is_one_row() {
            results.push_other_inputs(self, scope)?;
        }
        if results.projection.is_empty() {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::TableHasNoColumns,
                "pattern recognition output table has no columns",
                node.span,
            ));
        }

        let measures = PatternScope::reads(&measured);
        let factory = self.factory.borrow();
        let measure_columns = measures
            .iter()
            .map(|measure| {
                let column = factory.get(measure.output);
                crate::common::OutputColumn {
                    column_id: measure.output,
                    name: column.name.clone(),
                    value_type: column.value_type.clone(),
                    is_internal: false,
                }
            })
            .collect();
        drop(factory);
        let relation = RowPatternRelation {
            input,
            spec: RowPatternSpec {
                partition_by,
                order_by,
                labels,
                pattern,
                skip,
                output,
                reads: PatternScope::reads(&conditions),
                definitions,
                measures,
            },
            measure_columns,
        };
        let select = ResolvedSelect {
            from: Some(Relation::RowPattern(ast::AstBox::new(relation))),
            filter: None,
            group_by: Vec::new(),
            having: None,
            projection: results.projection,
            has_aggregation: false,
            distinct: false,
            repeat: None,
            apply_specs: Vec::new().into(),
            predicate_apply_specs: Vec::new().into(),
        };
        Ok(resolved_query(select, results.columns))
    }

    /// A row outside every match has no measures, not even constant ones.
    fn only_in_a_match(&self, expr: TypedExpr, scope: &AnalyzerScope) -> TypedExpr {
        let pattern = scope.pattern().expect("the scope is inside a pattern");
        let number = self.match_value(
            pattern,
            RowPatternSource::MatchNumber,
            RowPatternNavigation::current(),
        );
        let matched = TypedExpr {
            kind: ExprKind::IsNull {
                expr: ast::AstBox::new(number),
                negated: true,
            },
            value_type: FunctionValueType::new(DataType::Boolean, false),
        };
        TypedExpr {
            value_type: nullable(&expr.value_type),
            kind: ExprKind::Case {
                ieee_float_equality: false,
                operand: None,
                when_then: vec![(matched, expr)].into(),
                else_expr: None,
            },
        }
    }

    /// Conditions and measures name input columns without a table, so the input
    /// cannot repeat a name. A hidden column counts as well.
    fn check_distinct_names(
        &self,
        input: &ast::Relation,
        scope: &AnalyzerScope,
    ) -> Result<(), AnalyzeError> {
        let mut names = std::collections::HashSet::new();
        for (field, _) in scope.policy_fields() {
            self.check_control()?;
            let Some(name) = field.field_name else {
                continue;
            };
            if !names.insert(name.to_lowercase()) {
                return Err(AnalyzeError::ambiguous_name(
                    format!("ambiguous column: {name} in row pattern input relation"),
                    input.span(),
                ));
            }
        }
        Ok(())
    }

    /// A key is a column of the input, not a computation over it.
    fn pattern_key(
        &self,
        key: &ast::Expr,
        scope: &AnalyzerScope,
        clause: &str,
    ) -> Result<(String, TypedExpr), AnalyzeError> {
        let invalid = |text: String| {
            AnalyzeError::at(
                AnalyzeErrorKind::InvalidColumnReference,
                format!("Expected column reference. Actual: {text}"),
                key.span(),
            )
        };
        let Some(parts) = self.name_parts(key)? else {
            return Err(invalid(expression_text(key)?));
        };
        let column = *parts.last().expect("a name has a part");
        let missing = || {
            AnalyzeError::unknown_column(
                format!(
                    "Column {} is not present in the input relation",
                    written(&parts)
                ),
                key.span(),
            )
        };
        let expr = self
            .analyze_expr(key, scope)
            .map_err(|error| match error.kind() {
                AnalyzeErrorKind::UnknownColumn => missing(),
                _ => error,
            })?;
        // A dotted name can also read a field of a row, which computes.
        if !matches!(expr.kind, ExprKind::ColumnRef { .. }) {
            return Err(missing());
        }
        let value_type = expr.value_type.value_type();
        let refused = |property: &str| {
            Err(AnalyzeError::type_mismatch(
                format!(
                    "{} is not {property}, and therefore cannot be used in {clause}",
                    type_text(&expr.value_type)
                ),
                key.span(),
            ))
        };
        if value_type.non_comparable_leaf().is_some() {
            return refused("comparable");
        }
        // A sort brings a partition together, so its keys need an order as well.
        if value_type.contains_json_leaf()
            || !novarocks_functions::position_order::is_orderable_type(value_type, &mut || {
                self.check_control()
            })?
        {
            return refused("orderable");
        }
        Ok((column.value.clone(), expr))
    }

    fn name_parts<'e>(
        &self,
        expr: &'e ast::Expr,
    ) -> Result<Option<Vec<&'e ast::Ident>>, AnalyzeError> {
        let chain = ast::identifier_chain_observed(expr, |_| self.check_control())?;
        Ok(chain.map(|chain| {
            let mut parts = chain.iter_rev().collect::<Vec<_>>();
            parts.reverse();
            parts
        }))
    }

    /// Resolves what only DEFINE and MEASURES can read. `None` leaves every
    /// other expression to its ordinary analysis.
    pub(super) fn analyze_pattern_value(
        &self,
        expr: &ast::Expr,
        pattern: &PatternScope,
        scope: &AnalyzerScope,
    ) -> Result<Option<TypedExpr>, AnalyzeError> {
        if let ast::Expr::FunctionCall(call) = expr
            && let Some(function) = pattern_function(&call.name)
        {
            return self
                .analyze_match_function(call, function, pattern)
                .map(Some);
        }
        let Some(parts) = self.name_parts(expr)? else {
            return Ok(None);
        };
        let unresolved = |message| AnalyzeError::unknown_column(message, expr.span());
        let (name, navigation) = match parts.as_slice() {
            [name] => (*name, RowPatternNavigation::current()),
            [first, rest @ ..] => {
                let label = canonical_name(first);
                let Some(labels) = pattern.variables.get(&label) else {
                    return Err(unresolved(format!(
                        "Column '{}' cannot be resolved",
                        written(&parts)
                    )));
                };
                let prefixed = || {
                    unresolved(format!(
                        "Column {} prefixed with label {label} cannot be resolved",
                        written(rest)
                    ))
                };
                let [name] = rest else {
                    return Err(prefixed());
                };
                if scope.resolve(None, &name.value).is_err() {
                    return Err(prefixed());
                }
                let navigation = RowPatternNavigation {
                    labels: labels.clone(),
                };
                (*name, navigation)
            }
            [] => unreachable!("a name has a part"),
        };
        let (source, value_type) = match scope.resolve_at(None, &name.value, name.span) {
            Ok(column) => column,
            Err(_)
                if self
                    .visible_to_relation(None)
                    .is_some_and(|outer| outer.resolve(None, &name.value).is_ok()) =>
            {
                return Err(AnalyzeError::unsupported_expression(
                    format!(
                        "Reference to column '{}' from outer scope not allowed in this context",
                        name.value
                    ),
                    name.span,
                ));
            }
            Err(error) => return Err(error),
        };
        let qualifier = (parts.len() > 1).then(|| canonical_name(parts[0]));
        // The label can have no row yet.
        let value_type = nullable(&value_type);
        let column = name.value.to_lowercase();
        let source = RowPatternSource::Input(source);
        Ok(Some(self.pattern_read(
            pattern, source, navigation, qualifier, column, value_type,
        )))
    }

    /// CLASSIFIER and MATCH_NUMBER.
    fn analyze_match_function(
        &self,
        call: &ast::FunctionCall,
        function: &str,
        pattern: &PatternScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        check_pattern_call(call)?;
        let invalid = |message: &str| {
            AnalyzeError::at(
                AnalyzeErrorKind::InvalidFunctionArgument,
                format!("{function} pattern recognition function takes {message}"),
                call.span,
            )
        };
        let current = RowPatternNavigation::current();
        let (source, navigation) = match (function, call.arguments.as_slice()) {
            ("MATCH_NUMBER", []) => (RowPatternSource::MatchNumber, current),
            ("MATCH_NUMBER", _) => return Err(invalid("no arguments")),
            (_, []) => (RowPatternSource::Classifier, current),
            (_, [argument]) => {
                let ast::Expr::Identifier(name) = &argument.value else {
                    return Err(AnalyzeError::type_mismatch(
                        format!(
                            "{function} function argument should be primary pattern variable or subset name. Actual: {}",
                            expression_text(&argument.value)?
                        ),
                        argument.value.span(),
                    ));
                };
                let Some(labels) = pattern.variables.get(&canonical_name(name)) else {
                    return Err(AnalyzeError::at(
                        AnalyzeErrorKind::InvalidFunctionArgument,
                        format!(
                            "{} is not a primary pattern variable or subset name",
                            name.value
                        ),
                        name.span,
                    ));
                };
                let labels = labels.clone();
                (
                    RowPatternSource::Classifier,
                    RowPatternNavigation { labels },
                )
            }
            _ => return Err(invalid("no arguments or 1 argument")),
        };
        Ok(self.match_value(pattern, source, navigation))
    }

    fn match_value(
        &self,
        pattern: &PatternScope,
        source: RowPatternSource<ColumnId>,
        navigation: RowPatternNavigation,
    ) -> TypedExpr {
        let name = match source {
            RowPatternSource::MatchNumber => "match_number",
            _ => "classifier",
        };
        let value_type = source.match_type().expect("not an input column");
        self.pattern_read(
            pattern,
            source,
            navigation,
            None,
            name.to_owned(),
            value_type,
        )
    }

    /// Two names that read one value of one row share it.
    fn pattern_read(
        &self,
        pattern: &PatternScope,
        source: RowPatternSource<ColumnId>,
        navigation: RowPatternNavigation,
        qualifier: Option<String>,
        column: String,
        value_type: FunctionValueType,
    ) -> TypedExpr {
        let mut reads = pattern.reads.borrow_mut();
        let known = reads
            .iter()
            .find(|read| read.source == source && read.navigation == navigation)
            .map(|read| read.output);
        let column_id = known.unwrap_or_else(|| {
            let output =
                self.alloc_column_id(qualifier.clone(), column.clone(), value_type.clone());
            if let Some(source) = source.input() {
                let mut factory = self.factory.borrow_mut();
                let logical = factory.borrowed_logical_type(source).cloned();
                let json_list = factory.has_json_list_provenance(source);
                factory.set_logical_type(output, logical);
                factory.set_json_list_provenance(output, json_list);
            }
            reads.push(RowPatternRead {
                source,
                navigation,
                output,
            });
            output
        });
        TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id,
                qualifier,
                column,
            },
            value_type,
        }
    }

    /// The steps of a pattern in written order, each before its operands.
    fn walk_pattern<'p>(
        &self,
        pattern: &'p ast::RowPattern,
        mut visit: impl FnMut(&'p ast::RowPattern) -> Result<(), AnalyzeError>,
    ) -> Result<(), AnalyzeError> {
        let mut pending = vec![pattern];
        while let Some(pattern) = pending.pop() {
            self.check_control()?;
            visit(pattern)?;
            pending.extend(operands(pattern).iter().rev());
        }
        Ok(())
    }

    /// The variables get their ordinals in the order of their first use.
    fn primary_variables(
        &self,
        pattern: &ast::RowPattern,
    ) -> Result<(Vec<String>, Variables), AnalyzeError> {
        let mut names = Vec::new();
        let mut variables = Variables::new();
        self.walk_pattern(pattern, |pattern| {
            if let ast::RowPattern::Variable { name, .. } = pattern {
                let name = canonical_name(name);
                if !variables.contains_key(&name) {
                    let ordinal = u32::try_from(names.len()).map_err(|_| too_large(pattern))?;
                    variables.insert(name.clone(), Box::from([RowPatternLabel::new(ordinal)]));
                    names.push(name);
                }
            }
            Ok(())
        })?;
        Ok((names, variables))
    }

    fn check_quantifiers(&self, pattern: &ast::RowPattern) -> Result<(), AnalyzeError> {
        self.walk_pattern(pattern, |pattern| {
            let ast::RowPattern::Quantified {
                quantifier:
                    ast::PatternQuantifier::Range {
                        at_least,
                        at_most,
                        span,
                        ..
                    },
                ..
            } = pattern
            else {
                return Ok(());
            };
            let invalid = |kind, message: String| {
                let message = format!("Pattern quantifier {message}");
                Err(AnalyzeError::at(kind, message, *span))
            };
            for (bound, side, least) in [(at_least, "lower", 0), (at_most, "upper", 1)] {
                let Some(value) = bound.as_ref().map(|bound| bound.parsed_value) else {
                    continue;
                };
                if value < least {
                    return invalid(
                        AnalyzeErrorKind::NumericOutOfRange,
                        format!("{side} bound must be greater than or equal to {least}"),
                    );
                }
                if value > i64::from(i32::MAX) {
                    return invalid(
                        AnalyzeErrorKind::NumericOutOfRange,
                        format!("{side} bound must not exceed {}", i32::MAX),
                    );
                }
            }
            match (at_least, at_most) {
                (Some(least), Some(most)) if least.parsed_value > most.parsed_value => invalid(
                    AnalyzeErrorKind::InvalidRange,
                    "lower bound must not exceed upper bound".to_owned(),
                ),
                _ => Ok(()),
            }
        })
    }

    /// The parser combines two operands at a time. More than two in a row are
    /// one step, which changes neither the order nor the preference.
    fn flat_operands<'p>(
        &self,
        pattern: &'p ast::RowPattern,
        output: &mut Vec<&'p ast::RowPattern>,
    ) -> Result<(), AnalyzeError> {
        let mut pending = operands(pattern).iter().rev().collect::<Vec<_>>();
        while let Some(operand) = pending.pop() {
            self.check_control()?;
            match (pattern, operand) {
                (ast::RowPattern::Concatenation { .. }, ast::RowPattern::Concatenation { .. })
                | (ast::RowPattern::Alternation { .. }, ast::RowPattern::Alternation { .. }) => {
                    pending.extend(operands(operand).iter().rev());
                }
                _ => output.push(operand),
            }
        }
        Ok(())
    }

    fn check_no_exclusion(&self, pattern: &ast::RowPattern) -> Result<(), AnalyzeError> {
        self.walk_pattern(pattern, |pattern| match pattern {
            ast::RowPattern::Excluded { span, .. } => Err(AnalyzeError::at(
                AnalyzeErrorKind::InvalidRowPattern,
                "Pattern exclusion syntax is not allowed when ALL ROWS PER MATCH WITH UNMATCHED ROWS is specified",
                *span,
            )),
            _ => Ok(()),
        })
    }

    /// Every operand comes before the step that combines it.
    fn pattern_steps(
        &self,
        pattern: &ast::RowPattern,
        variables: &Variables,
    ) -> Result<RowPattern, AnalyzeError> {
        // Steps in reverse: each before its operands, the last operand first.
        let mut pending = vec![pattern];
        let mut steps = Vec::new();
        while let Some(pattern) = pending.pop() {
            self.check_control()?;
            let first = pending.len();
            self.flat_operands(pattern, &mut pending)?;
            let count = pending.len() - first;
            let count = u32::try_from(count).map_err(|_| too_large(pattern))?;
            steps.push(match pattern {
                ast::RowPattern::Variable { name, .. } => {
                    RowPatternTerm::Label(variables[&canonical_name(name)][0])
                }
                ast::RowPattern::Empty { .. } => RowPatternTerm::Empty,
                ast::RowPattern::Anchor { kind, .. } => match kind {
                    ast::PatternAnchorKind::PartitionStart => RowPatternTerm::PartitionStart,
                    ast::PatternAnchorKind::PartitionEnd => RowPatternTerm::PartitionEnd,
                },
                ast::RowPattern::Concatenation { .. } => RowPatternTerm::Concatenation(count),
                ast::RowPattern::Alternation { .. } => RowPatternTerm::Alternation(count),
                ast::RowPattern::Permutation { .. } => RowPatternTerm::Permutation(count),
                ast::RowPattern::Quantified { quantifier, .. } => {
                    RowPatternTerm::Quantified(repetitions(quantifier))
                }
                ast::RowPattern::Excluded { .. } => RowPatternTerm::Excluded,
            });
        }
        steps.reverse();
        Ok(RowPattern::try_new(steps.into()).expect("one complete pattern"))
    }

    /// Rejects what a condition or a measure cannot contain.
    fn check_pattern_expressions(
        &self,
        node: &ast::PatternRecognitionRelation,
    ) -> Result<(), AnalyzeError> {
        let measures = node.measures.iter().map(|measure| &measure.expression);
        let conditions = node.variable_definitions.iter().map(|it| &it.expression);
        let expressions = measures.chain(conditions).collect::<Vec<_>>();
        for expression in &expressions {
            if let Some(span) = nested_pattern(expression) {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::NestedRowPatternRecognition,
                    "nested row pattern recognition in row pattern recognition",
                    span,
                ));
            }
        }
        for expression in expressions {
            let mut check = PatternExpressionCheck {
                analyzer: self,
                error: None,
            };
            ast::Visit::visit_expr(&mut check, expression);
            if let Some(error) = check.error {
                return Err(error);
            }
        }
        Ok(())
    }
}

impl PatternScope {
    fn over(input: &AnalyzerScope, variables: &Rc<Variables>) -> AnalyzerScope {
        input.inside_pattern(Rc::new(Self {
            variables: Rc::clone(variables),
            reads: RefCell::default(),
        }))
    }

    fn reads(scope: &AnalyzerScope) -> Vec<PatternRead> {
        let pattern = scope.pattern().expect("the scope is inside a pattern");
        pattern.reads.borrow().clone()
    }
}

struct PatternExpressionCheck<'a, 'catalog> {
    analyzer: &'a AnalyzerContext<'catalog>,
    error: Option<AnalyzeError>,
}

impl PatternExpressionCheck<'_, '_> {
    fn refuse(&self, expr: &ast::Expr) -> Option<AnalyzeError> {
        let unsupported = |construct: &str| {
            Some(AnalyzeError::unsupported_expression(
                format!("{construct} in pattern recognition context is not yet supported"),
                expr.span(),
            ))
        };
        let nested_window = || {
            Some(AnalyzeError::at(
                AnalyzeErrorKind::NestedWindow,
                "Cannot nest window functions or row pattern measures inside pattern recognition expressions",
                expr.span(),
            ))
        };
        match expr {
            ast::Expr::Try(_) => unsupported("TRY expression"),
            ast::Expr::Lambda(_) => unsupported("Lambda expression"),
            ast::Expr::WindowOperation(_) => nested_window(),
            ast::Expr::FunctionCall(call) if call.window.is_some() => nested_window(),
            ast::Expr::FunctionCall(call) => match pattern_function(&call.name) {
                Some("CLASSIFIER" | "MATCH_NUMBER") => None,
                Some(function) => unsupported(&format!("{function} function")),
                None if call.processing_mode.is_some() => unsupported("RUNNING and FINAL"),
                None if self.analyzer.is_aggregate_call(call) => unsupported("Aggregate function"),
                None => None,
            },
            _ => None,
        }
    }
}

impl ast::Visit for PatternExpressionCheck<'_, '_> {
    fn visit_query(&mut self, query: &ast::Query) {
        self.error.get_or_insert_with(|| {
            AnalyzeError::unsupported_expression(
                "Subquery in pattern recognition context is not yet supported",
                query.span,
            )
        });
    }

    #[recursive::recursive]
    fn visit_expr(&mut self, expr: &ast::Expr) {
        if self.error.is_some() {
            return;
        }
        self.error = self
            .analyzer
            .check_control()
            .err()
            .or_else(|| self.refuse(expr));
        if self.error.is_none() {
            ast::walk_expr(self, expr);
        }
    }
}

/// The name of a function that only a row pattern has. A quoted name is an
/// ordinary function.
fn pattern_function(name: &ast::ObjectName) -> Option<&'static str> {
    match name.parts.as_slice() {
        [part] if !part.quoted => PATTERN_FUNCTIONS
            .into_iter()
            .find(|function| part.value.eq_ignore_ascii_case(function)),
        _ => None,
    }
}

/// The parts of a call that no pattern function has.
fn check_pattern_call(call: &ast::FunctionCall) -> Result<(), AnalyzeError> {
    let name = print_object_name(&call.name).to_lowercase();
    if call
        .arguments
        .iter()
        .any(|argument| argument.name.is_some())
    {
        return Err(AnalyzeError::at(
            AnalyzeErrorKind::InvalidFunctionArgument,
            format!("Named arguments are not supported for pattern recognition function {name}"),
            call.span,
        ));
    }
    for (present, clause) in [
        (call.filter.is_some(), "FILTER"),
        (call.order_by.is_some(), "ORDER BY"),
        (call.distinct, "DISTINCT"),
    ] {
        if present {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::InvalidPatternRecognitionFunction,
                format!("Cannot use {clause} with {name} pattern recognition function"),
                call.span,
            ));
        }
    }
    if let Some(mode) = &call.processing_mode {
        let text = match mode.mode {
            ast::ProcessingModeKind::Running => "RUNNING",
            ast::ProcessingModeKind::Final => "FINAL",
        };
        return Err(AnalyzeError::at(
            AnalyzeErrorKind::InvalidProcessingMode,
            format!("{text} semantics is not supported with {name} pattern recognition function"),
            mode.span,
        ));
    }
    Ok(())
}

fn nullable(value_type: &FunctionValueType) -> FunctionValueType {
    let value_type = value_type.clone().with_nullable(true);
    value_type.expect("validated root NULL contract")
}

fn rows_per_match(rows: Option<ast::RowsPerMatch>) -> RowPatternOutput {
    match rows {
        // Only a window can say WINDOW.
        None | Some(ast::RowsPerMatch::One | ast::RowsPerMatch::Window) => RowPatternOutput::OneRow,
        Some(ast::RowsPerMatch::AllShowEmpty) => RowPatternOutput::AllRowsShowEmpty,
        Some(ast::RowsPerMatch::AllOmitEmpty) => RowPatternOutput::AllRows,
        Some(ast::RowsPerMatch::AllWithUnmatched) => RowPatternOutput::AllRowsWithUnmatched,
    }
}

fn nested_pattern(expression: &ast::Expr) -> Option<Span> {
    struct Find(Option<Span>);
    impl ast::Visit for Find {
        fn visit_relation(&mut self, relation: &ast::Relation) {
            if self.0.is_some() {
                return;
            }
            match relation {
                ast::Relation::PatternRecognition(node) => self.0 = Some(node.span),
                _ => ast::walk_relation(self, relation),
            }
        }
    }
    let mut find = Find(None);
    ast::Visit::visit_expr(&mut find, expression);
    find.0
}

fn operands(pattern: &ast::RowPattern) -> &[ast::RowPattern] {
    match pattern {
        ast::RowPattern::Alternation { patterns, .. }
        | ast::RowPattern::Concatenation { patterns, .. }
        | ast::RowPattern::Permutation { patterns, .. } => patterns,
        ast::RowPattern::Excluded { pattern, .. } | ast::RowPattern::Quantified { pattern, .. } => {
            std::slice::from_ref(pattern)
        }
        ast::RowPattern::Variable { .. }
        | ast::RowPattern::Empty { .. }
        | ast::RowPattern::Anchor { .. } => &[],
    }
}

/// The bounds were checked before.
fn repetitions(quantifier: &ast::PatternQuantifier) -> RowPatternQuantifier {
    let bound = |bound: &ast::PatternInteger| bound.parsed_value as u32;
    let (at_least, at_most, greedy) = match quantifier {
        ast::PatternQuantifier::ZeroOrMore { greedy, .. } => (0, None, greedy),
        ast::PatternQuantifier::OneOrMore { greedy, .. } => (1, None, greedy),
        ast::PatternQuantifier::ZeroOrOne { greedy, .. } => (0, Some(1), greedy),
        ast::PatternQuantifier::Range {
            greedy,
            at_least,
            at_most,
            ..
        } => (
            at_least.as_ref().map_or(0, bound),
            at_most.as_ref().map(bound),
            greedy,
        ),
    };
    RowPatternQuantifier {
        at_least,
        at_most,
        greedy: *greedy,
    }
}

fn invalid_label(message: String, name: &ast::Ident) -> AnalyzeError {
    AnalyzeError::at(AnalyzeErrorKind::InvalidLabel, message, name.span)
}

/// Adds the subsets to the primary variables.
fn with_subsets(
    subsets: &[ast::SubsetDefinition],
    primary: Variables,
) -> Result<Variables, AnalyzeError> {
    let mut variables = primary.clone();
    for subset in subsets {
        let name = &subset.name;
        let label = canonical_name(name);
        let repeated = if primary.contains_key(&label) {
            Some("a duplicate of primary pattern variable name")
        } else {
            variables.contains_key(&label).then_some("declared twice")
        };
        if let Some(reason) = repeated {
            return Err(invalid_label(
                format!("union pattern variable name: {} is {reason}", name.value),
                name,
            ));
        }
        let mut labels = BTreeSet::new();
        for element in &subset.identifiers {
            let Some(label) = primary.get(&canonical_name(element)) else {
                return Err(invalid_label(
                    format!(
                        "subset element: {} is not a primary pattern variable",
                        element.value
                    ),
                    element,
                ));
            };
            labels.extend(label.iter().copied());
        }
        variables.insert(label, labels.into_iter().collect());
    }
    Ok(variables)
}

fn skip_target(
    skip: Option<&ast::SkipTo>,
    variables: &Variables,
) -> Result<RowPatternSkip, AnalyzeError> {
    let target = |name: &ast::Ident| {
        variables
            .get(&canonical_name(name))
            .cloned()
            .ok_or_else(|| {
                let message = format!("{} is not a primary or union pattern variable", name.value);
                invalid_label(message, name)
            })
    };
    Ok(match skip {
        None | Some(ast::SkipTo::PastLast { .. }) => RowPatternSkip::PastLastRow,
        Some(ast::SkipTo::Next { .. }) => RowPatternSkip::ToNextRow,
        Some(ast::SkipTo::First { identifier, .. }) => RowPatternSkip::ToFirst(target(identifier)?),
        Some(ast::SkipTo::Last { identifier, .. }) => RowPatternSkip::ToLast(target(identifier)?),
    })
}

fn too_large(pattern: &ast::RowPattern) -> AnalyzeError {
    AnalyzeError::unsupported_expression("Row pattern is too large", pattern.span())
}

fn defined_labels<'n>(
    node: &'n ast::PatternRecognitionRelation,
    variables: &Variables,
) -> Result<Vec<(RowPatternLabel, &'n ast::VariableDefinition)>, AnalyzeError> {
    let mut defined = Vec::<(RowPatternLabel, _)>::new();
    for definition in &node.variable_definitions {
        let name = &definition.name;
        let label = canonical_name(name);
        // A subset has no condition of its own.
        let is_subset = |label: &str| {
            let mut names = node
                .subsets
                .iter()
                .map(|subset| canonical_name(&subset.name));
            names.any(|name| name == label)
        };
        let Some(label) = variables
            .get(&label)
            .filter(|_| !is_subset(&label))
            .map(|labels| labels[0])
        else {
            return Err(invalid_label(
                format!(
                    "defined variable: {} is not a primary pattern variable",
                    name.value
                ),
                name,
            ));
        };
        if defined.iter().any(|(known, _)| *known == label) {
            return Err(invalid_label(
                format!(
                    "pattern variable with name: {} is defined twice",
                    name.value
                ),
                name,
            ));
        }
        defined.push((label, definition));
    }
    Ok(defined)
}

fn check_search_mode(node: &ast::PatternRecognitionRelation) -> Result<(), AnalyzeError> {
    if let Some(mode) = &node.pattern_search_mode {
        let mode_text = match mode.mode {
            ast::PatternSearchModeKind::Initial => "INITIAL",
            ast::PatternSearchModeKind::Seek => "SEEK",
        };
        return Err(AnalyzeError::unsupported_expression(
            format!(
                "Pattern search modifier: {mode_text} is not allowed in MATCH_RECOGNIZE clause"
            ),
            mode.span,
        ));
    }
    Ok(())
}

/// The columns of the result, in order.
#[derive(Default)]
struct PatternResults {
    projection: Vec<ProjectItem>,
    columns: Vec<OutputColumn>,
    /// Input columns that are already among them.
    inputs: BTreeSet<ColumnId>,
}

impl PatternResults {
    fn push(&mut self, name: String, column_id: ColumnId, expr: &TypedExpr) {
        self.projection.push(ProjectItem {
            expr: expr.clone(),
            output_name: name.clone(),
            output_column_id: column_id,
        });
        self.columns.push(OutputColumn {
            aliased: false,
            field_name: Some(name.clone()),
            column_id,
            name,
            value_type: expr.value_type.clone(),
            is_internal: false,
        });
    }

    fn push_input(
        &mut self,
        analyzer: &AnalyzerContext<'_>,
        name: String,
        expr: &TypedExpr,
    ) -> Result<(), AnalyzeError> {
        let ExprKind::ColumnRef { column_id, .. } = expr.kind else {
            unreachable!("a pattern key is an input column");
        };
        self.inputs.insert(column_id);
        let output = analyzer.projected_column_id(column_id, &name, &expr.value_type)?;
        self.push(name, output, expr);
        Ok(())
    }

    /// Adds the visible input columns that are not among the keys.
    fn push_other_inputs(
        &mut self,
        analyzer: &AnalyzerContext<'_>,
        scope: &AnalyzerScope,
    ) -> Result<(), AnalyzeError> {
        for (qualifier, label, column_id, value_type, name) in scope.iter_columns() {
            analyzer.check_control()?;
            if self.inputs.contains(column_id) {
                continue;
            }
            let expr = TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: *column_id,
                    qualifier: qualifier.clone(),
                    column: label.clone(),
                },
                value_type: value_type.clone(),
            };
            self.push_input(analyzer, label.clone(), &expr)?;
            let column = self.columns.last_mut().expect("the column was added");
            column.field_name.clone_from(name);
        }
        Ok(())
    }
}

fn written(parts: &[&ast::Ident]) -> String {
    let parts = parts.iter().map(|part| part.value.as_str());
    parts.collect::<Vec<_>>().join(".")
}

fn type_text(value_type: &FunctionValueType) -> String {
    if *value_type.data_type() == DataType::Null {
        return "unknown".to_owned();
    }
    crate::explain::sql_type::render(value_type)
        .unwrap_or_else(|_| format!("{:?}", value_type.data_type()))
}
