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
    FunctionValueType, RowPattern, RowPatternExtent, RowPatternFold, RowPatternLabel,
    RowPatternNavigation, RowPatternOutput, RowPatternQuantifier, RowPatternRead, RowPatternSkip,
    RowPatternSource, RowPatternTerm,
};
use novarocks_sql_parser::printer::print_object_name;
use novarocks_sql_parser::{Span, ast};

use super::json_path::canonical_name;
use super::pivot::{expression_text, passed_through, plain_select, resolved_query};
use super::resolve_from::RelationAlias;
use super::scope::AnalyzerScope;
use super::{AnalyzerContext, OutputColumn, ProjectItem};
use crate::analysis::scalar_effects::as_analyze_error;
use crate::analysis::{ExprKind, Relation, ResolvedQuery, RowPatternRelation, SortItem, TypedExpr};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use crate::binding::AggregateArgumentSource;
use crate::column_id::ColumnId;
use crate::common::{PatternRead, RowPatternSpec};
use crate::planner::logical::build::aggregate_call_matches;
use crate::planner::payload::AggregateCall;

/// Functions that only a row pattern gives a meaning.
const PATTERN_FUNCTIONS: [&str; 6] = [
    "FIRST",
    "LAST",
    "PREV",
    "NEXT",
    "CLASSIFIER",
    "MATCH_NUMBER",
];

/// The column that holds the value of a subquery.
const SUBQUERY_NAME: &str = "subquery";

/// The variables that a qualified name can use. A subset stands for several
/// primary variables, which are ascending here.
type Variables = HashMap<String, Box<[RowPatternLabel]>>;

/// What the conditions and the measures of one pattern need together.
#[derive(Default)]
struct PatternNeeds {
    /// Values that every input row brings along beside its columns.
    computed: RefCell<Vec<(ColumnId, TypedExpr)>>,
    /// What the aggregate calls read of each row they take in.
    rows: Rc<RefCell<Vec<PatternRead>>>,
    aggregates: RefCell<Vec<(AggregateCall, RowPatternFold)>>,
}

/// How a name reads the input inside DEFINE or MEASURES.
pub(super) struct PatternScope {
    variables: Rc<Variables>,
    needs: Rc<PatternNeeds>,
    reads: Rc<RefCell<Vec<PatternRead>>>,
    /// The row that a name reads. The name itself supplies the labels.
    position: RowPatternNavigation,
    /// The rows that an aggregate call without a mode takes in.
    extent: RowPatternExtent,
    /// The names belong to an aggregate call. Its labels select the rows, and
    /// every name reads the row that the call takes in.
    of_call: bool,
    /// The distinct labels of the names so far. A name without one stands for
    /// every label.
    named: RefCell<Vec<Option<String>>>,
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
        // Aggregates of an enclosing query must not collect these subqueries.
        let outer = self.collected_subqueries.take();
        let query = self.analyze_pattern_query(node, input, &scope);
        self.collected_subqueries.replace(outer);
        self.derived_relation(query?, alias)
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

        let needs = Rc::default();
        let conditions = PatternScope::over(scope, &variables, &needs, RowPatternExtent::Attempt);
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

        let measured = PatternScope::over(scope, &variables, &needs, RowPatternExtent::Running);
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

        let spec = RowPatternSpec {
            partition_by,
            order_by,
            labels,
            pattern,
            skip,
            output,
            rows: needs.rows.take(),
            reads: PatternScope::reads(&conditions),
            definitions,
            measures: PatternScope::reads(&measured),
            aggregates: needs.aggregates.take(),
        };
        let factory = self.factory.borrow();
        let measure_columns = spec
            .measure_columns()
            .map(|column_id| {
                let column = factory.get(column_id);
                crate::common::OutputColumn {
                    column_id,
                    name: column.name.clone(),
                    value_type: column.value_type.clone(),
                    is_internal: false,
                }
            })
            .collect();
        drop(factory);
        let relation = RowPatternRelation {
            input: self.with_subquery_values(input, scope, needs.computed.take())?,
            spec,
            measure_columns,
        };
        let matches = Relation::RowPattern(ast::AstBox::new(relation));
        let select = plain_select(matches, results.projection);
        Ok(resolved_query(select, results.columns))
    }

    /// The input with the values of the subqueries. Each is the same for every
    /// row, so it is computed once.
    fn with_subquery_values(
        &self,
        input: Relation,
        scope: &AnalyzerScope,
        computed: Vec<(ColumnId, TypedExpr)>,
    ) -> Result<Relation, AnalyzeError> {
        if computed.is_empty() {
            return Ok(input);
        }
        let mut projection = Vec::new();
        let mut columns = Vec::new();
        for (field, _) in scope.policy_fields() {
            self.check_control()?;
            projection.push(passed_through(&field));
            columns.push(field);
        }
        for (column_id, expr) in computed {
            columns.push(OutputColumn {
                aliased: false,
                field_name: None,
                column_id,
                name: SUBQUERY_NAME.to_owned(),
                value_type: nullable(&expr.value_type),
                is_internal: false,
            });
            projection.push(ProjectItem {
                expr,
                output_name: SUBQUERY_NAME.to_owned(),
                output_column_id: column_id,
            });
        }
        let mut select = plain_select(input, projection);
        self.rewrite_subqueries(&mut select, &mut scope.clone())?;
        let (relation, _) = self.derived_relation(resolved_query(select, columns), None)?;
        Ok(relation)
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
            check_pattern_call(call, function)?;
            return match function {
                "CLASSIFIER" | "MATCH_NUMBER" => {
                    self.analyze_match_function(call, function, pattern)
                }
                _ => self.analyze_navigation(call, function, pattern, scope),
            }
            .map(Some);
        }
        if let ast::Expr::FunctionCall(call) = expr
            && self.is_aggregate_call(call)
        {
            return self
                .analyze_pattern_aggregate(call, pattern, scope)
                .map(Some);
        }
        if let ast::Expr::FunctionCall(call) = expr
            && let Some(mode) = &call.processing_mode
        {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::InvalidProcessingMode,
                format!(
                    "{} semantics is supported only for FIRST(), LAST() and aggregation functions. Actual: {}",
                    mode_text(mode),
                    print_object_name(&call.name).to_lowercase()
                ),
                mode.span,
            ));
        }
        let Some(parts) = self.name_parts(expr)? else {
            return self.analyze_pattern_subquery(expr, pattern, scope);
        };
        let unresolved = |message| AnalyzeError::unknown_column(message, expr.span());
        let (name, labels) = match parts.as_slice() {
            [name] => (*name, Box::default()),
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
                (*name, labels.clone())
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
        let navigation = pattern.navigate(labels, qualifier.clone());
        // The label can have no row yet.
        let value_type = nullable(&value_type);
        let column = name.value.to_lowercase();
        let source = RowPatternSource::Input(source);
        Ok(Some(self.pattern_read(
            pattern, source, navigation, qualifier, column, value_type,
        )))
    }

    /// A subquery is computed with the input. The match then reads its value
    /// from the row that a name would read.
    fn analyze_pattern_subquery(
        &self,
        expr: &ast::Expr,
        pattern: &PatternScope,
        scope: &AnalyzerScope,
    ) -> Result<Option<TypedExpr>, AnalyzeError> {
        let subquery = match expr {
            ast::Expr::Subquery(node) => &node.query,
            ast::Expr::Exists(node) => match &node.subquery {
                ast::Expr::Subquery(node) => &node.query,
                _ => return Ok(None),
            },
            ast::Expr::Unary(node) if matches!(node.operator, ast::UnaryOperator::Not) => {
                match node.expression.as_ref() {
                    ast::Expr::Exists(node) => match &node.subquery {
                        ast::Expr::Subquery(node) => &node.query,
                        _ => return Ok(None),
                    },
                    _ => return Ok(None),
                }
            }
            ast::Expr::Predicated(node) => match &node.predicate {
                ast::Predicate::In(ast::InPredicate {
                    value_list: ast::Expr::Subquery(list),
                    ..
                }) => {
                    self.check_subquery_operand(&node.value, pattern, scope)?;
                    &list.query
                }
                _ => return Ok(None),
            },
            _ => return Ok(None),
        };
        let input = scope.outside_pattern();
        let around = self.visible_to_relation(Some(&input));
        let around = around.expect("the input is visible");
        if self.is_correlated(subquery, &around)? {
            return Err(AnalyzeError::unsupported_expression(
                "Reference to a column from outer scope not allowed in this context",
                subquery.span,
            ));
        }
        let value = self.analyze_expr(expr, &input)?;
        let name = SUBQUERY_NAME.to_owned();
        // The join that supplies the value decides whether it can be absent.
        let value_type = nullable(&value.value_type);
        let column = self.alloc_column_id(None, name.clone(), value_type.clone());
        let logical = self.logical_output_type(Some(expr), &value, &input)?;
        self.factory.borrow_mut().set_logical_type(column, logical);
        pattern.needs.computed.borrow_mut().push((column, value));
        let (source, position) = (RowPatternSource::Input(column), pattern.position.clone());
        Ok(Some(self.pattern_read(
            pattern, source, position, None, name, value_type,
        )))
    }

    /// The value before IN belongs to the row as well, so nothing in it can
    /// depend on the match.
    fn check_subquery_operand(
        &self,
        value: &ast::Expr,
        pattern: &PatternScope,
        scope: &AnalyzerScope,
    ) -> Result<(), AnalyzeError> {
        let unsupported = |what: &str, span| {
            AnalyzeError::unsupported_expression(
                format!("IN-PREDICATE with {what} is not yet supported"),
                span,
            )
        };
        let of_a_match = |call: &&InnerCall| {
            pattern_function(&call.name).is_some() || self.is_aggregate_name(&call.name)
        };
        if let Some(call) = calls_inside([value]).iter().find(of_a_match) {
            return Err(unsupported(
                &format!("{} function", call.written()),
                call.span,
            ));
        }
        let names = PatternScope::over(scope, &pattern.variables, &Rc::default(), pattern.extent);
        let known = self.collected_subqueries.borrow().len();
        let checked = self.analyze_expr(value, &names);
        self.collected_subqueries.borrow_mut().truncate(known);
        checked?;
        let names = names.pattern().expect("the scope is inside a pattern");
        for label in names.named.borrow().iter() {
            if label.is_some() {
                return Err(unsupported("labeled column reference", value.span()));
            }
            pattern.add_label(None);
        }
        Ok(())
    }

    /// CLASSIFIER and MATCH_NUMBER.
    fn analyze_match_function(
        &self,
        call: &ast::FunctionCall,
        function: &str,
        pattern: &PatternScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let invalid = |message: &str| {
            AnalyzeError::at(
                AnalyzeErrorKind::InvalidFunctionArgument,
                format!("{function} pattern recognition function takes {message}"),
                call.span,
            )
        };
        let (source, navigation) = match (function, call.arguments.as_slice()) {
            ("MATCH_NUMBER", []) => (
                RowPatternSource::MatchNumber,
                RowPatternNavigation::current(),
            ),
            ("MATCH_NUMBER", _) => return Err(invalid("no arguments")),
            (_, []) => (
                RowPatternSource::Classifier,
                pattern.navigate(Box::default(), None),
            ),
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
                    return Err(unknown_variable(&name.value, name.span));
                };
                (
                    RowPatternSource::Classifier,
                    pattern.navigate(labels.clone(), Some(canonical_name(name))),
                )
            }
            _ => return Err(invalid("no arguments or 1 argument")),
        };
        Ok(self.match_value(pattern, source, navigation))
    }

    /// FIRST, LAST, PREV and NEXT. They decide which row the names inside
    /// their argument read. The argument itself is an ordinary expression.
    fn analyze_navigation(
        &self,
        call: &ast::FunctionCall,
        function: &str,
        pattern: &PatternScope,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let (argument, offset) = navigation_arguments(call, function)?;
        self.check_nesting(call, function)?;
        let mut position = pattern.position.clone();
        match function {
            "PREV" => position.shift = -offset.unwrap_or(1),
            "NEXT" => position.shift = offset.unwrap_or(1),
            _ => {
                position.from_first = function == "FIRST";
                position.skipped = offset.unwrap_or(0).unsigned_abs();
                position.whole_match = call
                    .processing_mode
                    .as_ref()
                    .is_some_and(|mode| mode.mode == ast::ProcessingModeKind::Final);
            }
        }
        let inside = scope.inside_pattern(Rc::new(PatternScope {
            variables: Rc::clone(&pattern.variables),
            needs: Rc::clone(&pattern.needs),
            reads: Rc::clone(&pattern.reads),
            position,
            named: RefCell::default(),
            ..*pattern
        }));
        let value = self.analyze_expr(argument, &inside)?;
        let inside = inside.pattern().expect("the scope is inside a pattern");
        let named = inside.named.borrow();
        let invalid = |message| {
            Err(AnalyzeError::at(
                AnalyzeErrorKind::InvalidArgument,
                message,
                call.span,
            ))
        };
        match named.as_slice() {
            [] => invalid(format!(
                "Pattern navigation function '{function}' must contain at least one column reference or CLASSIFIER()"
            )),
            [label] => {
                pattern.add_label(label.clone());
                Ok(value)
            }
            _ => invalid(labels_differ(function)),
        }
    }

    /// An aggregate call takes in rows of the match, one by one. Its result
    /// becomes a column like any other value that the match supplies.
    fn analyze_pattern_aggregate(
        &self,
        call: &ast::FunctionCall,
        pattern: &PatternScope,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let name = print_object_name(&call.name).to_lowercase();
        let every_field = |argument: &&ast::CallArgument| matches!(&argument.value, ast::Expr::Dereference(it) if it.field.is_none());
        let label = call.arguments.iter().find(every_field);
        if let Some(label) = label
            && (name != "count" || call.arguments.len() > 1)
        {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::InvalidFunctionArgument,
                "label.* syntax is only supported as the only argument of row pattern count function",
                label.value.span(),
            ));
        }
        for (present, clause) in [
            (call.filter.is_some(), "FILTER"),
            (call.order_by.is_some(), "ORDER BY"),
            (call.distinct, "DISTINCT"),
        ] {
            if present {
                return Err(AnalyzeError::unsupported_expression(
                    format!(
                        "Cannot use {clause} with {name} aggregate function in pattern recognition context"
                    ),
                    call.span,
                ));
            }
        }

        let inside = scope.inside_pattern(Rc::new(PatternScope {
            variables: Rc::clone(&pattern.variables),
            needs: Rc::clone(&pattern.needs),
            reads: Rc::clone(&pattern.needs.rows),
            position: RowPatternNavigation::current(),
            extent: pattern.extent,
            of_call: true,
            named: RefCell::default(),
        }));
        // `count(A.*)` counts the rows of A, which only the label says.
        let arguments = match label {
            Some(_) => Vec::new(),
            None => call.arguments.iter().map(|it| &it.value).collect(),
        };
        let mut plain = call.clone();
        plain.processing_mode = None;
        let value = self.analyze_function_with_original_arguments(&plain, &arguments, &inside)?;
        self.check_aggregate_nesting(call, &name)?;

        let inside = inside.pattern().expect("the scope is inside a pattern");
        if let Some(label) = label {
            inside.add_label(Some(self.row_label(&label.value, pattern)?));
        }
        let labels = match inside.named.borrow().as_slice() {
            [] | [None] => Box::default(),
            [Some(label)] => pattern.variables[label].clone(),
            _ => {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::InvalidArgument,
                    labels_differ(&name),
                    call.span,
                ));
            }
        };
        let is_final = call
            .processing_mode
            .as_ref()
            .is_some_and(|mode| mode.mode == ast::ProcessingModeKind::Final);
        let extent = if is_final {
            RowPatternExtent::Whole
        } else {
            pattern.extent
        };
        let fold = RowPatternFold { labels, extent };
        self.pattern_call(pattern, scope, value, fold, call.span)
    }

    /// The variable of `A.*`.
    fn row_label(
        &self,
        argument: &ast::Expr,
        pattern: &PatternScope,
    ) -> Result<String, AnalyzeError> {
        let ast::Expr::Dereference(node) = argument else {
            unreachable!("the argument is every field of a name");
        };
        let ast::Expr::Identifier(name) = &node.base else {
            return Err(unknown_variable(
                &expression_text(&node.base)?,
                argument.span(),
            ));
        };
        let label = canonical_name(name);
        if pattern.variables.contains_key(&label) {
            Ok(label)
        } else {
            Err(unknown_variable(&label, argument.span()))
        }
    }

    fn check_aggregate_nesting(
        &self,
        call: &ast::FunctionCall,
        outer: &str,
    ) -> Result<(), AnalyzeError> {
        let calls = calls_inside(call.arguments.iter().map(|it| &it.value));
        self.check_no_aggregate_inside(&calls, outer)?;
        let mut calls = calls.iter();
        let Some(inner) = calls.find(|call| navigation_function(&call.name).is_some()) else {
            return Ok(());
        };
        Err(AnalyzeError::at(
            AnalyzeErrorKind::InvalidNavigationNesting,
            format!(
                "Cannot nest {} pattern navigation function inside {outer} function",
                inner.written()
            ),
            inner.span,
        ))
    }

    /// Two calls that take in the same rows in the same way share a result.
    fn pattern_call(
        &self,
        pattern: &PatternScope,
        scope: &AnalyzerScope,
        value: TypedExpr,
        fold: RowPatternFold,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        // The value has no row before the first one, whatever the call returns.
        let value_type = nullable(&value.value_type);
        let logical = self.logical_output_type(None, &value, scope)?;
        let effects = self.scalar_effects().typed(&value);
        let can_share = effects.map_err(as_analyze_error)?.can_share();
        let mut calls = pattern.needs.aggregates.borrow_mut();
        let mut known = None;
        for (call, of) in calls.iter() {
            if can_share
                && *of == fold
                && aggregate_call_matches(call, &value, self.control).map_err(as_analyze_error)?
            {
                known = Some((call.output_column_id, call.name.clone()));
                break;
            }
        }
        let (column_id, column) = match known {
            Some(known) => known,
            None => {
                let ExprKind::AggregateCall {
                    occurrence,
                    name,
                    args,
                    distinct,
                    order_by,
                    resolved,
                    ..
                } = value.kind
                else {
                    return Err(AnalyzeError::internal(
                        "an aggregate function resolved to another call",
                    ));
                };
                self.function_catalog
                    .admit_authored_environment_observed(&resolved, self.control)
                    .map_err(|error| {
                        AnalyzeError::function_binding(error).at_type_mismatch(span)
                    })?;
                let output = self.alloc_column_id(None, name.clone(), value_type.clone());
                self.factory.borrow_mut().set_logical_type(output, logical);
                let mut source = AggregateArgumentSource::logical_update(
                    args.into_inner(),
                    order_by.into_inner(),
                    resolved,
                );
                source.record_occurrence(&occurrence);
                calls.push((
                    AggregateCall {
                        name: name.clone(),
                        distinct,
                        result_type: value.value_type,
                        source,
                        output_column_id: output,
                    },
                    fold,
                ));
                (output, name)
            }
        };
        Ok(TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id,
                qualifier: None,
                column,
            },
            value_type,
        })
    }

    /// PREV and NEXT can move from the row that FIRST or LAST finds. No other
    /// navigation or aggregation can be part of a navigation.
    fn check_nesting(&self, call: &ast::FunctionCall, function: &str) -> Result<(), AnalyzeError> {
        let calls = calls_inside(call.arguments.iter().map(|it| &it.value));
        let outer = function.to_lowercase();
        self.check_no_aggregate_inside(&calls, &outer)?;
        let nested = calls
            .iter()
            .filter(|call| navigation_function(&call.name).is_some())
            .collect::<Vec<_>>();
        let Some(first) = nested.first() else {
            return Ok(());
        };
        let invalid = |message, span| {
            Err(AnalyzeError::at(
                AnalyzeErrorKind::InvalidNavigationNesting,
                message,
                span,
            ))
        };
        let refused = |inner: &InnerCall| {
            let message = format!(
                "Cannot nest {} pattern navigation function inside {outer} pattern navigation function",
                inner.written()
            );
            invalid(message, inner.span)
        };
        if matches!(function, "FIRST" | "LAST") {
            return refused(first);
        }
        if let Some(second) = nested.get(1) {
            let message = format!(
                "Cannot nest multiple pattern navigation functions inside {outer} pattern navigation function"
            );
            return invalid(message, second.span);
        }
        if matches!(navigation_function(&first.name), Some("PREV" | "NEXT")) {
            return refused(first);
        }
        if call.arguments[0].value.span() != first.span {
            let message = "Immediate nesting is required for pattern navigation functions";
            return invalid(message.to_owned(), first.span);
        }
        Ok(())
    }

    fn check_no_aggregate_inside(
        &self,
        calls: &[InnerCall],
        outer: &str,
    ) -> Result<(), AnalyzeError> {
        let Some(aggregate) = calls.iter().find(|call| self.is_aggregate_name(&call.name)) else {
            return Ok(());
        };
        Err(AnalyzeError::at(
            AnalyzeErrorKind::NestedAggregation,
            format!(
                "Cannot nest {} aggregate function inside {outer} function",
                aggregate.written()
            ),
            aggregate.span,
        ))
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
    fn over(
        input: &AnalyzerScope,
        variables: &Rc<Variables>,
        needs: &Rc<PatternNeeds>,
        extent: RowPatternExtent,
    ) -> AnalyzerScope {
        input.inside_pattern(Rc::new(Self {
            variables: Rc::clone(variables),
            needs: Rc::clone(needs),
            reads: Rc::default(),
            position: RowPatternNavigation::current(),
            extent,
            of_call: false,
            named: RefCell::default(),
        }))
    }

    fn add_label(&self, label: Option<String>) {
        let mut named = self.named.borrow_mut();
        if !named.contains(&label) {
            named.push(label);
        }
    }

    /// Where a name with these labels reads.
    fn navigate(
        &self,
        labels: Box<[RowPatternLabel]>,
        label: Option<String>,
    ) -> RowPatternNavigation {
        self.add_label(label);
        if self.of_call {
            return RowPatternNavigation::current();
        }
        RowPatternNavigation {
            labels,
            ..self.position.clone()
        }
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
            _ => None,
        }
    }
}

impl ast::Visit for PatternExpressionCheck<'_, '_> {
    /// A subquery is an ordinary query.
    fn visit_query(&mut self, _: &ast::Query) {}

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

fn navigation_function(name: &ast::ObjectName) -> Option<&'static str> {
    pattern_function(name).filter(|it| !matches!(*it, "CLASSIFIER" | "MATCH_NUMBER"))
}

/// The value to navigate and the offset, if it is written.
fn navigation_arguments<'c>(
    call: &'c ast::FunctionCall,
    function: &str,
) -> Result<(&'c ast::Expr, Option<i32>), AnalyzeError> {
    let name = function.to_lowercase();
    let (argument, offset) = match call.arguments.as_slice() {
        [argument] => return Ok((&argument.value, None)),
        [argument, offset] => (&argument.value, &offset.value),
        _ => {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::InvalidFunctionArgument,
                format!("{name} pattern recognition function requires 1 or 2 arguments"),
                call.span,
            ));
        }
    };
    let ast::Expr::Literal(ast::Literal {
        kind: ast::LiteralKind::Long { parsed_value, .. },
        ..
    }) = offset
    else {
        return Err(AnalyzeError::at(
            AnalyzeErrorKind::InvalidFunctionArgument,
            format!(
                "{name} pattern recognition navigation function requires a number as the second argument"
            ),
            call.span,
        ));
    };
    let offset = i32::try_from(*parsed_value).ok().filter(|it| *it >= 0);
    let Some(offset) = offset else {
        let message = if *parsed_value < 0 {
            format!(
                "{name} pattern recognition navigation function requires a non-negative number as the second argument (actual: {parsed_value})"
            )
        } else {
            format!(
                "The second argument of {name} pattern recognition navigation function must not exceed {} (actual: {parsed_value})",
                i32::MAX
            )
        };
        return Err(AnalyzeError::at(
            AnalyzeErrorKind::NumericOutOfRange,
            message,
            call.span,
        ));
    };
    Ok((argument, Some(offset)))
}

fn unknown_variable(name: &str, span: Span) -> AnalyzeError {
    AnalyzeError::at(
        AnalyzeErrorKind::InvalidFunctionArgument,
        format!("{name} is not a primary pattern variable or subset name"),
        span,
    )
}

fn labels_differ(function: &str) -> String {
    format!(
        "All labels and classifiers inside the call to '{}' must match",
        function.to_lowercase()
    )
}

/// What the checks need of a call. The syntax visitor does not lend its nodes.
struct InnerCall {
    name: ast::ObjectName,
    mode: Option<ast::ProcessingMode>,
    span: Span,
}

impl InnerCall {
    fn written(&self) -> String {
        print_object_name(&self.name).to_lowercase()
    }
}

/// The calls in these expressions, each before the ones inside it. A subquery
/// has rows of its own.
fn calls_inside<'e>(expressions: impl IntoIterator<Item = &'e ast::Expr>) -> Vec<InnerCall> {
    struct Find(Vec<InnerCall>);
    impl ast::Visit for Find {
        fn visit_query(&mut self, _: &ast::Query) {}

        fn visit_function_call(&mut self, call: &ast::FunctionCall) {
            self.0.push(InnerCall {
                name: call.name.clone(),
                mode: call.processing_mode.clone(),
                span: call.span,
            });
            ast::walk_function_call(self, call);
        }
    }
    let mut find = Find(Vec::new());
    for expression in expressions {
        ast::Visit::visit_expr(&mut find, expression);
    }
    find.0
}

fn mode_text(mode: &ast::ProcessingMode) -> &'static str {
    match mode.mode {
        ast::ProcessingModeKind::Running => "RUNNING",
        ast::ProcessingModeKind::Final => "FINAL",
    }
}

/// The parts of a call that no pattern function has.
fn check_pattern_call(call: &ast::FunctionCall, function: &str) -> Result<(), AnalyzeError> {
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
    if let Some(mode) = &call.processing_mode
        && !matches!(function, "FIRST" | "LAST")
    {
        let text = mode_text(mode);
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
        // A condition runs before its match is complete.
        let calls = calls_inside([&definition.expression]);
        let mut modes = calls.iter().filter_map(|call| call.mode.as_ref());
        if let Some(mode) = modes.find(|mode| mode.mode == ast::ProcessingModeKind::Final) {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::InvalidProcessingMode,
                "FINAL semantics is not supported in DEFINE clause",
                mode.span,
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
