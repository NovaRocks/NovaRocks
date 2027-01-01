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

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use arrow::datatypes::DataType;
use novarocks_sql_parser::{Span, ast};

use crate::analysis::{ExprKind, JoinKind, LambdaParam, TypedExpr, UsingColumn};
use crate::analyze_error::AnalyzeError;
use crate::column_id::{ColumnId, ColumnRefFactory};
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_scalar_types::{
    CompileControlError, FunctionParameterTypes, FunctionValueType, PureCompileControl,
};

use super::row_pattern::PatternScope;

pub(super) type ScopedField = (
    Option<String>,
    String,
    ColumnId,
    FunctionValueType,
    Option<String>,
);

// Keep identifier boundaries: a quoted "a.b" is not the path a.b.
type QualifiedName = (Rc<[String]>, String);

fn short_name(qualifier: &str, name: String) -> QualifiedName {
    (Rc::from([qualifier.to_lowercase()]), name)
}

/// Tracks column names and types visible at the current query level.
/// Similar to `ExprScope` in `resolve.rs` but without physical binding
/// (no tuple_id / slot_id).
#[derive(Clone)]
pub(super) struct AnalyzerScope {
    /// Shared factory for allocating globally unique ColumnIds.
    factory: Rc<RefCell<ColumnRefFactory>>,
    /// Each visible suffix of an unaliased relation has its own binding.
    qualified: HashMap<QualifiedName, (ColumnId, FunctionValueType)>,
    /// col_name_lower -> (ColumnId, FunctionValueType)
    unqualified: HashMap<String, (ColumnId, FunctionValueType)>,
    /// Ordered columns for SELECT * expansion:
    /// (qualifier, internal label, value ID, complete type, optional SQL name)
    ordered: Vec<ScopedField>,
    /// Relation names are sequences of identifiers. A dot inside quotes is data.
    relation_paths: HashMap<ColumnId, Rc<[String]>>,
    outer_levels: HashMap<ColumnId, usize>,
    /// Preserve the original reference for join kinds that disallow correlation.
    first_parent_read: Cell<Option<Span>>,
    /// Keep ambiguity with the binding at the nearest query level. A name
    /// can be ambiguous without a qualifier and unique with one.
    ambiguous_names: HashSet<String>,
    ambiguous_qualified: HashSet<QualifiedName>,
    lambda_frames: RefCell<Vec<Vec<LambdaParam>>>,
    next_lambda_slot: Rc<Cell<i32>>,
    pattern: PatternContext,
}

#[derive(Clone)]
enum PatternContext {
    Outside,
    /// DEFINE and MEASURES read matched rows.
    Match(Rc<PatternScope>),
    /// A subquery operand reads input names but its query cannot correlate.
    Input,
}

#[derive(Clone, Copy)]
enum ScopeSource {
    Join,
    Outer,
}

impl AnalyzerScope {
    pub(super) fn new(factory: Rc<RefCell<ColumnRefFactory>>) -> Self {
        Self {
            factory,
            qualified: HashMap::new(),
            unqualified: HashMap::new(),
            ordered: Vec::new(),
            relation_paths: HashMap::new(),
            outer_levels: HashMap::new(),
            first_parent_read: Cell::default(),
            ambiguous_names: HashSet::new(),
            ambiguous_qualified: HashSet::new(),
            lambda_frames: RefCell::default(),
            next_lambda_slot: Rc::default(),
            pattern: PatternContext::Outside,
        }
    }

    pub(super) fn inside_pattern(&self, pattern: Rc<PatternScope>) -> Self {
        Self {
            pattern: PatternContext::Match(pattern),
            ..self.clone()
        }
    }

    /// The names of the pattern's input, for what a match does not decide.
    pub(super) fn pattern_input(&self) -> Self {
        Self {
            pattern: PatternContext::Input,
            ..self.clone()
        }
    }

    pub(super) fn pattern(&self) -> Option<&PatternScope> {
        match &self.pattern {
            PatternContext::Match(pattern) => Some(pattern),
            PatternContext::Outside | PatternContext::Input => None,
        }
    }

    pub(super) fn is_pattern_input(&self) -> bool {
        matches!(self.pattern, PatternContext::Input)
    }

    pub(super) fn inside_lambda(&self) -> bool {
        !self.lambda_frames.borrow().is_empty()
    }

    pub(super) fn lambda_parameter(&self, name: &str) -> Option<TypedExpr> {
        let frames = self.lambda_frames.borrow();
        if frames.is_empty() {
            return None;
        }
        let name = name.to_lowercase();
        frames
            .iter()
            .rev()
            .flatten()
            .find(|param| param.name == name)
            .map(|param| TypedExpr {
                kind: ExprKind::LambdaParamRef {
                    name: param.name.clone(),
                    slot_id: param.slot_id,
                },
                value_type: param.value_type.clone(),
            })
    }

    pub(super) fn bind_lambda(
        &self,
        source: &ast::LambdaExpr,
        types: &FunctionParameterTypes,
        analyzer: &super::AnalyzerContext<'_>,
    ) -> Result<(Vec<LambdaParam>, TypedExpr), AnalyzeError> {
        if source.arguments.len() != types.len() {
            return Err(AnalyzeError::internal(
                "Higher-order candidate changed the lambda arity",
            ));
        }
        let mut names = HashSet::with_capacity(source.arguments.len());
        let mut frame = Vec::with_capacity(source.arguments.len());
        for (argument, value_type) in source.arguments.iter().zip(types.iter()) {
            analyzer.check_control()?;
            let name = argument.name.value.to_lowercase();
            if !names.insert(name.clone()) {
                return Err(AnalyzeError::ambiguous_name(
                    format!("Ambiguous lambda parameter: {}", argument.name.value),
                    argument.span,
                ));
            }
            let slot_id = self.next_lambda_slot.get();
            self.next_lambda_slot.set(
                slot_id
                    .checked_add(1)
                    .ok_or_else(|| AnalyzeError::control(CompileControlError::ResourceExhausted))?,
            );
            frame.push(LambdaParam {
                name,
                slot_id,
                value_type: value_type.clone(),
            });
        }
        self.lambda_frames.borrow_mut().push(frame);
        let body = analyzer.analyze_expr(&source.body, self);
        let frame = self
            .lambda_frames
            .borrow_mut()
            .pop()
            .expect("active lambda");
        Ok((frame, body?))
    }

    /// Register all columns from a table (or subquery output).
    /// Returns the freshly-allocated `ColumnId`s in the same order as
    /// `columns` so callers (e.g. analyzer `Relation::Scan` construction)
    /// can record them and pass them down to the planner — this is what
    /// keeps the G1 ColumnId invariant ("scan output ids == analyzer ids")
    /// intact across the analyzer → planner boundary.
    pub(super) fn add_table(
        &mut self,
        qualifier: Option<&str>,
        columns: &[ColumnDef],
        control: &dyn PureCompileControl,
    ) -> Result<Vec<ColumnId>, AnalyzeError> {
        let mut ids = Vec::with_capacity(columns.len());
        for col in columns {
            ids.push(self.add_table_column(qualifier, col, control)?);
        }
        Ok(ids)
    }

    /// Register a table's columns using pre-allocated `ColumnId`s.
    ///
    /// Used when rebuilding a FROM-scope from a `Relation::Scan` whose
    /// `column_ids` were already minted during the initial analyzer pass —
    /// reusing them keeps the by-id lookup index continuous so downstream
    /// `ColumnRef` nodes (e.g. group-by keys carried through Repeat /
    /// Aggregate) still resolve via `resolve_by_id` instead of falling
    /// back to name-based lookup. The fallback path breaks for ROLLUP /
    /// CUBE / GROUPING SETS because the planner rewrites the group-by
    /// ColumnRef's qualifier to `__repeat_group`, so the bare-name entry
    /// is gone from the codegen scope.
    pub(super) fn add_table_with_ids(
        &mut self,
        qualifier: Option<&str>,
        columns: &[ColumnDef],
        column_ids: &[ColumnId],
        control: &dyn PureCompileControl,
    ) -> Result<(), AnalyzeError> {
        assert_eq!(
            columns.len(),
            column_ids.len(),
            "add_table_with_ids: columns/column_ids length mismatch"
        );
        for (col, &id) in columns.iter().zip(column_ids) {
            let ty = super::helpers::column_value_type(col, control)?;
            self.add_column_with_id(qualifier, &col.name, id, ty.clone());
            self.retain_table_column_provenance(col, id, &ty);
        }
        Ok(())
    }

    /// Register one already-resolved table column, allocating its id.
    ///
    /// Unlike [`Self::add_column`] this keeps the column's logical type, so a
    /// JSON-tagged column stays distinguishable from the `Utf8` that carries
    /// it. Dropping the tag is what would silently turn JSON into text.
    pub(super) fn add_table_column(
        &mut self,
        qualifier: Option<&str>,
        col: &ColumnDef,
        control: &dyn PureCompileControl,
    ) -> Result<ColumnId, AnalyzeError> {
        let ty = super::helpers::column_value_type(col, control)?;
        let id = self.add_column(qualifier, &col.name, ty.clone());
        self.retain_table_column_provenance(col, id, &ty);
        Ok(id)
    }

    fn retain_table_column_provenance(
        &mut self,
        col: &ColumnDef,
        id: ColumnId,
        declared: &FunctionValueType,
    ) {
        let json_list = matches!(declared.value_type().kind(),
            novarocks_scalar_types::ValueKind::List(item)
                if item.domain() == Some(novarocks_scalar_types::ValueLogicalType::Json));
        let mut factory = self.factory.borrow_mut();
        factory.set_logical_type(id, col.logical_type.clone());
        factory.set_json_list_provenance(id, json_list);
    }

    /// Register a single column (used for subquery output columns, etc.).
    pub(super) fn add_column(
        &mut self,
        qualifier: Option<&str>,
        name: &str,
        value_type: FunctionValueType,
    ) -> ColumnId {
        let id = self.factory.borrow_mut().create(
            qualifier.map(str::to_string),
            name.to_string(),
            value_type.clone(),
        );
        self.add_column_with_id(qualifier, name, id, value_type);
        id
    }

    /// Register a single column with an already-allocated ColumnId.
    /// Used when constructing derived-table and CTE-consume output scopes
    /// from already analyzed query output.
    pub(super) fn add_column_with_id(
        &mut self,
        qualifier: Option<&str>,
        name: &str,
        column_id: ColumnId,
        value_type: FunctionValueType,
    ) {
        self.add_analyzed_field_with_id(qualifier, name, Some(name), column_id, value_type);
    }

    /// Anonymous occurrences stay ordered but never enter a name lookup map.
    pub(super) fn add_analyzed_field_with_id(
        &mut self,
        qualifier: Option<&str>,
        label: &str,
        field_name: Option<&str>,
        column_id: ColumnId,
        value_type: FunctionValueType,
    ) {
        if let Some(name) = field_name {
            self.add_name_binding(qualifier, name, column_id, &value_type);
        }
        self.ordered.push((
            qualifier.map(str::to_lowercase),
            label.to_string(),
            column_id,
            value_type,
            field_name.map(str::to_owned),
        ));
    }

    pub(super) fn add_field(
        &mut self,
        qualifier: Option<&str>,
        field: &crate::analysis::AnalyzedOutputField,
    ) {
        self.add_analyzed_field_with_id(
            qualifier,
            &field.name,
            field.field_name.as_deref(),
            field.column_id,
            field.value_type.clone(),
        );
    }

    /// Let one unqualified name read an output column instead of the input.
    pub(super) fn add_output_name(
        &mut self,
        name: &str,
        column_id: ColumnId,
        value_type: FunctionValueType,
    ) {
        let name = name.to_lowercase();
        self.ambiguous_names.remove(&name);
        self.unqualified.insert(name, (column_id, value_type));
    }

    /// Several output columns share this name, so a reference cannot choose one.
    pub(super) fn mark_output_name_ambiguous(&mut self, name: &str) {
        self.ambiguous_names.insert(name.to_lowercase());
    }

    /// Bind a field for explicit lookup without contributing to star expansion.
    pub(super) fn add_hidden_field(
        &mut self,
        qualifier: &str,
        field: &crate::analysis::AnalyzedOutputField,
    ) {
        if let Some(name) = &field.field_name {
            self.add_name_binding(Some(qualifier), name, field.column_id, &field.value_type);
        }
    }

    fn add_name_binding(
        &mut self,
        qualifier: Option<&str>,
        name: &str,
        column_id: ColumnId,
        value_type: &FunctionValueType,
    ) {
        let name = name.to_lowercase();
        if let Some(qualifier) = qualifier {
            let key = short_name(qualifier, name.clone());
            if self
                .qualified
                .insert(key.clone(), (column_id, value_type.clone()))
                .is_some()
            {
                self.ambiguous_qualified.insert(key);
            }
        }
        if self
            .unqualified
            .insert(name.clone(), (column_id, value_type.clone()))
            .is_some()
        {
            self.ambiguous_names.insert(name);
        }
    }

    /// A system table column list names only the visible fields. Policies
    /// have already bound the complete declaration, including hidden fields.
    pub(super) fn apply_system_column_aliases(
        &mut self,
        aliases: &[novarocks_sql_parser::ast::Ident],
        span: Span,
    ) -> Result<(), AnalyzeError> {
        if !aliases.is_empty() {
            self.qualified.clear();
            self.unqualified.clear();
        }
        self.apply_column_aliases(aliases, span)
    }

    /// Rebind visible fields only; hidden lineage lookup retains its own names.
    pub(super) fn apply_column_aliases(
        &mut self,
        aliases: &[novarocks_sql_parser::ast::Ident],
        span: Span,
    ) -> Result<(), AnalyzeError> {
        if aliases.is_empty() {
            return Ok(());
        }
        if aliases.len() != self.ordered.len() {
            return Err(AnalyzeError::mismatched_column_aliases(
                format!(
                    "Column alias list has {} entries but relation has {} columns available",
                    aliases.len(),
                    self.ordered.len()
                ),
                span,
            ));
        }
        let ids = self
            .ordered
            .iter()
            .map(|entry| entry.2)
            .collect::<std::collections::HashSet<_>>();
        self.unqualified.retain(|_, (id, _)| !ids.contains(id));
        self.qualified.retain(|_, (id, _)| !ids.contains(id));
        self.ambiguous_names.clear();
        self.ambiguous_qualified.clear();
        let mut ordered = std::mem::take(&mut self.ordered);
        for ((qualifier, _, id, ty, field_name), alias) in ordered.iter_mut().zip(aliases) {
            *field_name = Some(alias.value.clone());
            self.add_name_binding(qualifier.as_deref(), &alias.value, *id, ty);
        }
        self.ordered = ordered;
        Ok(())
    }

    pub(super) fn contains_column_id(&self, column_id: ColumnId) -> bool {
        self.ordered.iter().any(|(_, _, id, _, _)| *id == column_id)
            || self.qualified.values().any(|(id, _)| *id == column_id)
            || self.unqualified.values().any(|(id, _)| *id == column_id)
    }

    pub(super) fn resolve(
        &self,
        qualifier: Option<&str>,
        name: &str,
    ) -> Result<(ColumnId, DataType, bool), String> {
        let (id, ty) = self.resolve_value_type(qualifier, name)?;
        Ok((id, ty.data_type().clone(), ty.nullable()))
    }

    pub(super) fn resolve_value_type(
        &self,
        qualifier: Option<&str>,
        name: &str,
    ) -> Result<(ColumnId, FunctionValueType), String> {
        let name_lower = name.to_lowercase();
        if let Some(q) = qualifier {
            return self
                .qualified
                .get(&short_name(q, name_lower))
                .cloned()
                .ok_or_else(|| {
                    reserved_name_error(name)
                        .unwrap_or_else(|| format!("Column '{}.{}' cannot be resolved.", q, name))
                });
        }
        self.unqualified.get(&name_lower).cloned().ok_or_else(|| {
            reserved_name_error(name)
                .unwrap_or_else(|| format!("Column '{}' cannot be resolved.", name))
        })
    }

    /// Resolve a source-level column reference.  The scope itself owns no AST
    /// nodes, so callers supply the parser span from the identifier that
    /// initiated lookup rather than fabricating a location here.
    pub(super) fn resolve_at(
        &self,
        qualifier: Option<&str>,
        name: &str,
        span: Span,
    ) -> Result<(ColumnId, FunctionValueType), AnalyzeError> {
        self.check_name_collision(qualifier, name, span)?;
        let resolved = self
            .resolve_value_type(qualifier, name)
            .map_err(|message| AnalyzeError::unknown_column(message, span))?;
        self.record_reference(resolved.0, span, span);
        Ok(resolved)
    }

    fn record_reference(&self, id: ColumnId, reference_span: Span, column_span: Span) {
        if self.level(id) == 1
            && self
                .first_parent_read
                .get()
                .is_none_or(|first| reference_span.start() < first.start())
        {
            self.first_parent_read.set(Some(reference_span));
        }
        // A generated MERGE target column can carry a user-authored
        // qualifier. Only the column token identifies the access origin.
        self.factory.borrow_mut().access.reference(id, column_span);
    }

    pub(super) fn has_fields(&self) -> bool {
        !self.ordered.is_empty() || !self.unqualified.is_empty()
    }

    pub(super) fn first_parent_read(&self) -> Option<Span> {
        self.first_parent_read.get()
    }

    /// Prefer the nearest query level, then its longest column prefix.
    /// Any remaining identifiers dereference ROW fields on that column.
    pub(super) fn compound_base(
        &self,
        parts: &[&ast::Ident],
    ) -> Result<(usize, TypedExpr), AnalyzeError> {
        let first = parts[0];
        let name = first.value.to_lowercase();
        let mut nearest = self.unqualified.get(&name).map(|(id, _)| self.level(*id));
        let mut selected = None;
        for index in 1..parts.len().min(4) {
            let key: QualifiedName = (
                parts[..index]
                    .iter()
                    .map(|part| part.value.to_lowercase())
                    .collect(),
                parts[index].value.to_lowercase(),
            );
            let Some(binding) = self.qualified.get(&key) else {
                continue;
            };
            let level = self.level(binding.0);
            if nearest.is_none_or(|depth| level <= depth) {
                nearest = Some(level);
                selected = Some((key, binding));
            }
        }
        let (index, qualifier, column, (column_id, value_type)) =
            if let Some((key, binding)) = selected {
                let index = key.0.len();
                let span = first.span.cover(parts[index].span);
                if self.ambiguous_qualified.contains(&key) {
                    return Err(AnalyzeError::ambiguous_name(
                        format!("Column '{}' is ambiguous", parts[index].value),
                        span,
                    ));
                }
                self.record_reference(binding.0, span, parts[index].span);
                (index, key.0.last().cloned(), key.1, binding.clone())
            } else if let Some(parameter) = self.lambda_parameter(&first.value) {
                return Ok((0, parameter));
            } else {
                (
                    0,
                    None,
                    name,
                    self.resolve_at(None, &first.value, first.span)?,
                )
            };
        Ok((
            index,
            TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id,
                    qualifier,
                    column,
                },
                value_type,
            },
        ))
    }

    /// Star expansion retains every occurrence. Only singular lookup must
    /// disambiguate, after applying the qualifier and ORDER BY visibility.
    pub(super) fn check_name_collision(
        &self,
        qualifier: Option<&str>,
        name: &str,
        span: Span,
    ) -> Result<(), AnalyzeError> {
        let ambiguous = match qualifier {
            Some(q) => {
                !self.ambiguous_qualified.is_empty()
                    && self
                        .ambiguous_qualified
                        .contains(&short_name(q, name.to_lowercase()))
            }
            None => {
                !self.ambiguous_names.is_empty()
                    && self.ambiguous_names.contains(&name.to_lowercase())
            }
        };
        if ambiguous {
            return Err(AnalyzeError::ambiguous_name(
                format!("Column '{name}' is ambiguous"),
                span,
            ));
        }
        Ok(())
    }

    /// Register Iceberg V3 row-lineage reserved pseudo-columns. Unlike
    /// `add_table`, these go into the qualified/unqualified resolution maps
    /// **but not** into `ordered`, so `SELECT *` does not expand them. Users
    /// must reference them by name explicitly (`SELECT _row_id FROM t`).
    pub(super) fn add_iceberg_metadata_columns(
        &mut self,
        qualifier: &str,
        columns: &[ColumnDef],
        control: &dyn PureCompileControl,
    ) -> Result<Vec<ColumnId>, AnalyzeError> {
        let mut ids = Vec::with_capacity(columns.len());
        for col in columns {
            let ty = super::helpers::column_value_type(col, control)?;
            let id = self.factory.borrow_mut().create(
                Some(qualifier.to_string()),
                col.name.clone(),
                ty.clone(),
            );
            self.qualified.insert(
                short_name(qualifier, col.name.to_lowercase()),
                (id, ty.clone()),
            );
            self.unqualified.insert(col.name.to_lowercase(), (id, ty));
            ids.push(id);
        }
        Ok(ids)
    }

    /// Register Iceberg row-lineage pseudo-columns using pre-allocated ids.
    ///
    /// This mirrors [`add_table_with_ids`] for hidden metadata columns: the
    /// analyzer may need to rebuild a relation scope after the initial FROM
    /// resolution, and reminting ids there would disconnect existing
    /// `ColumnRef`s from the planner's scan output ids.
    pub(super) fn add_iceberg_metadata_columns_with_ids(
        &mut self,
        qualifier: &str,
        columns: &[ColumnDef],
        column_ids: &[ColumnId],
        control: &dyn PureCompileControl,
    ) -> Result<(), AnalyzeError> {
        assert_eq!(
            columns.len(),
            column_ids.len(),
            "add_iceberg_metadata_columns_with_ids: columns/column_ids length mismatch"
        );
        for (col, &id) in columns.iter().zip(column_ids) {
            let ty = super::helpers::column_value_type(col, control)?;
            self.qualified.insert(
                short_name(qualifier, col.name.to_lowercase()),
                (id, ty.clone()),
            );
            self.unqualified.insert(col.name.to_lowercase(), (id, ty));
        }
        Ok(())
    }

    /// Mark every column this scope exposes as nullable.
    ///
    /// This is what an outer join does to the side it pads: a row that found
    /// no partner still appears, with NULL in every one of that side's
    /// columns, however non-null the source declared them. Only the output
    /// scope is widened -- the ON condition sees the values before padding,
    /// where the source's own nullability is still the truth.
    pub(super) fn mark_all_nullable(&mut self) {
        for (_, ty) in self.qualified.values_mut() {
            *ty = ty
                .with_nullable(true)
                .expect("validated root NULL contract");
        }
        for (_, ty) in self.unqualified.values_mut() {
            *ty = ty
                .with_nullable(true)
                .expect("validated root NULL contract");
        }
        for (_, _, _, ty, _) in &mut self.ordered {
            *ty = ty
                .with_nullable(true)
                .expect("validated root NULL contract");
        }
    }

    /// A join exposes both sides at the same query level.
    pub(super) fn merge(&mut self, other: &AnalyzerScope) {
        self.extend_bindings(other, ScopeSource::Join);
    }

    /// An inner query shadows outer bindings independently for each lookup key.
    pub(super) fn include_outer(&mut self, outer: &AnalyzerScope) {
        self.extend_bindings(outer, ScopeSource::Outer);
    }

    /// Like [`Self::include_outer`] for names only. Star expansion and the
    /// fields of this query level stay as they are.
    pub(super) fn bind_enclosing(&mut self, enclosing: &AnalyzerScope) {
        self.extend_names(enclosing, ScopeSource::Outer);
    }

    fn extend_bindings(&mut self, other: &AnalyzerScope, source: ScopeSource) {
        self.extend_names(other, source);
        self.ordered.extend_from_slice(&other.ordered);
    }

    fn extend_names(&mut self, other: &AnalyzerScope, source: ScopeSource) {
        fn extend<K: Clone + Eq + std::hash::Hash>(
            local: &mut HashMap<K, (ColumnId, FunctionValueType)>,
            ambiguous: &mut HashSet<K>,
            incoming: &HashMap<K, (ColumnId, FunctionValueType)>,
            incoming_ambiguous: &HashSet<K>,
            source: ScopeSource,
        ) {
            for (key, binding) in incoming {
                if let std::collections::hash_map::Entry::Vacant(slot) = local.entry(key.clone()) {
                    slot.insert(binding.clone());
                    if incoming_ambiguous.contains(key) {
                        ambiguous.insert(key.clone());
                    }
                } else if matches!(source, ScopeSource::Join) {
                    ambiguous.insert(key.clone());
                }
            }
        }
        // Compare the levels of *different* lookup keys too: a local ROW
        // prefix can hide a complete qualified name from the parent.
        self.relation_paths.extend(other.relation_paths.clone());
        if matches!(source, ScopeSource::Outer) {
            for (id, _) in other.qualified.values().chain(other.unqualified.values()) {
                self.outer_levels.insert(*id, other.level(*id) + 1);
            }
            for (_, _, id, _, _) in &other.ordered {
                self.outer_levels.insert(*id, other.level(*id) + 1);
            }
        } else {
            self.outer_levels.extend(&other.outer_levels);
        }
        extend(
            &mut self.qualified,
            &mut self.ambiguous_qualified,
            &other.qualified,
            &other.ambiguous_qualified,
            source,
        );
        extend(
            &mut self.unqualified,
            &mut self.ambiguous_names,
            &other.unqualified,
            &other.ambiguous_names,
            source,
        );
    }

    /// Iterate columns in declaration order (for SELECT * expansion).
    /// All raw fields of one relation, including explicitly addressable
    /// hidden columns. Star expansion still uses only the ordered fields.
    pub(super) fn policy_fields(&self) -> Vec<(crate::analysis::AnalyzedOutputField, bool)> {
        use crate::analysis::AnalyzedOutputField;
        let mut fields: Vec<_> = self
            .ordered
            .iter()
            .map(|(_, label, id, ty, name)| {
                (
                    AnalyzedOutputField {
                        aliased: false,
                        name: label.clone(),
                        field_name: name.clone(),
                        column_id: *id,
                        value_type: ty.clone(),
                        is_internal: false,
                    },
                    false,
                )
            })
            .collect();
        let visible: HashSet<_> = fields.iter().map(|(field, _)| field.column_id).collect();
        let mut hidden: Vec<_> = self
            .unqualified
            .iter()
            .filter(|(_, (id, _))| !visible.contains(id))
            .collect();
        hidden.sort_by_key(|(_, (id, _))| id.0);
        fields.extend(hidden.into_iter().map(|(name, (id, ty))| {
            (
                AnalyzedOutputField {
                    aliased: false,
                    name: name.clone(),
                    field_name: Some(name.clone()),
                    column_id: *id,
                    value_type: ty.clone(),
                    is_internal: false,
                },
                true,
            )
        }));
        fields
    }

    /// Include explicitly addressable fields even when their unqualified
    /// name was hidden by another input of the same join.
    pub(super) fn relation_fields(&self) -> Vec<crate::analysis::AnalyzedOutputField> {
        let mut fields: Vec<_> = self
            .policy_fields()
            .into_iter()
            .map(|(mut field, hidden)| {
                field.is_internal = hidden;
                field
            })
            .collect();
        let mut seen: HashSet<_> = fields.iter().map(|f| f.column_id).collect();
        for ((_, name), (id, ty)) in &self.qualified {
            if seen.insert(*id) {
                fields.push(crate::analysis::AnalyzedOutputField {
                    aliased: false,
                    name: name.clone(),
                    field_name: Some(name.clone()),
                    column_id: *id,
                    value_type: ty.clone(),
                    is_internal: true,
                });
            }
        }
        fields[self.ordered.len()..].sort_by_key(|f| f.column_id.0);
        fields
    }

    /// A relation alias replaces every former qualifier. A column list
    /// also removes explicitly addressable hidden fields from that relation.
    pub(super) fn add_aliased_fields(
        &mut self,
        alias: &str,
        fields: &[crate::analysis::AnalyzedOutputField],
    ) {
        for field in fields {
            if field.is_internal {
                self.add_hidden_field(alias, field);
            } else {
                self.add_field(Some(alias), field);
            }
        }
    }

    pub(super) fn iter_columns(
        &self,
    ) -> impl Iterator<
        Item = &(
            Option<String>,
            String,
            ColumnId,
            FunctionValueType,
            Option<String>,
        ),
    > {
        self.ordered.iter()
    }

    pub(super) fn register_relation_path(&mut self, name: &ast::ObjectName) {
        let path: Rc<[String]> = name
            .parts
            .iter()
            .map(|part| part.value.to_lowercase())
            .collect();
        for (_, _, id, _, _) in &self.ordered {
            self.relation_paths.insert(*id, path.clone());
        }
        // Index all explicitly readable columns, including hidden ones. Do
        // this before joining scopes so a short-name collision cannot erase
        // either relation's longer names.
        let fields = std::mem::take(&mut self.qualified);
        for length in 2..=path.len() {
            let suffix = if length == path.len() {
                path.clone()
            } else {
                Rc::from(&path[path.len() - length..])
            };
            for (key, binding) in &fields {
                let qualified = (suffix.clone(), key.1.clone());
                if self.ambiguous_qualified.contains(key) {
                    self.ambiguous_qualified.insert(qualified.clone());
                }
                self.qualified.insert(qualified, binding.clone());
            }
        }
        self.qualified.extend(fields);
    }

    pub(super) fn level(&self, id: ColumnId) -> usize {
        self.outer_levels.get(&id).copied().unwrap_or(0)
    }

    pub(super) fn matches_prefix(&self, field: &ScopedField, parts: &[String]) -> bool {
        match parts {
            [one] => field.0.as_ref() == Some(one),
            [_, _] | [_, _, _] => self
                .relation_paths
                .get(&field.2)
                .is_some_and(|path| path.ends_with(parts)),
            _ => false,
        }
    }

    /// The columns visible above a join of `left` and `right`.
    pub(super) fn join(
        mut left: AnalyzerScope,
        mut right: AnalyzerScope,
        join_type: JoinKind,
        using: &[UsingColumn],
    ) -> AnalyzerScope {
        match join_type {
            JoinKind::LeftSemi
            | JoinKind::LeftAnti
            | JoinKind::NullAwareLeftAnti
            | JoinKind::LeftMark { .. } => return left,
            JoinKind::RightSemi | JoinKind::RightAnti => return right,
            JoinKind::LeftOuter => right.mark_all_nullable(),
            JoinKind::RightOuter => left.mark_all_nullable(),
            JoinKind::FullOuter => {
                left.mark_all_nullable();
                right.mark_all_nullable();
            }
            JoinKind::Inner | JoinKind::Cross => {}
        }
        left.merge(&right);
        left.merge_using_columns(using);
        left
    }

    /// Replace both sides of each USING column with the merged column. The
    /// merged columns come first in SELECT *, in the order of the clause, and
    /// answer only unqualified names.
    fn merge_using_columns(&mut self, using: &[UsingColumn]) {
        if using.is_empty() {
            return;
        }
        let names: HashSet<_> = using
            .iter()
            .map(|column| column.name.to_lowercase())
            .collect();
        self.ordered.retain(|(_, _, _, _, name)| {
            !name
                .as_ref()
                .is_some_and(|name| names.contains(&name.to_lowercase()))
        });
        let mut ordered = Vec::with_capacity(using.len() + self.ordered.len());
        for column in using {
            let name = column.name.to_lowercase();
            self.qualified.retain(|(_, qualified), (id, _)| {
                *qualified != name || (*id != column.left && *id != column.right)
            });
            self.ambiguous_names.remove(&name);
            self.ambiguous_qualified
                .retain(|key| self.qualified.contains_key(key));
            let value_type = &column.value.value_type;
            self.unqualified
                .insert(name, (column.column_id, value_type.clone()));
            ordered.push((
                None,
                column.name.clone(),
                column.column_id,
                value_type.clone(),
                Some(column.name.clone()),
            ));
        }
        ordered.append(&mut self.ordered);
        self.ordered = ordered;
    }
}

/// Returns a spec-aligned error message when `name` is one of the two
/// Iceberg V3 row-lineage reserved column names but was not registered in
/// the scope (table is not V3 row-lineage). Returns `None` for other names.
fn reserved_name_error(name: &str) -> Option<String> {
    let lower = name.to_lowercase();
    if lower == "_row_id" || lower == "_last_updated_sequence_number" {
        Some(format!(
            "column \"{}\" is only available on Iceberg v3 tables \
             (table is not Iceberg v3)",
            lower
        ))
    } else {
        None
    }
}

#[cfg(test)]
mod tests;
