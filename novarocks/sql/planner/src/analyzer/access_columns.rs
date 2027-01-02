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

//! Original SQL reads, independent of scan pruning and optimizer rewrites.

use std::collections::HashMap;

use novarocks_access_control::Names;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_sql_parser::{SYNTHETIC, Span};

use crate::analyze_error::AnalyzeError;
use crate::analyzer::references::{FunctionReference, RelationReference, StatementReferences};
use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable, SqlViewDefinition};
use crate::column_id::ColumnId;
use crate::compiler::{
    BoundPolicy, PolicyOccurrence, PolicyParent, SqlMvAccessOccurrence, SqlMvPolicyAnalysis,
    SqlMvReadPurpose, SqlMvScanUse,
};
use crate::sql_mode::{SqlSemanticSettings, StatementSessionEnvironment};

/// Equal usernames can represent different group snapshots.
#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
pub enum CheckSubject {
    #[default]
    Statement,
    /// A definition starts with its caller or enters a definer with resolved groups.
    Explicit(novarocks_access_control::AccessSubject),
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CheckContext {
    pub subject: CheckSubject,
    pub delegated: bool,
}

impl CheckContext {
    pub(crate) fn enter(&self, subject: CheckSubject, settings: &SqlSemanticSettings) -> Self {
        let delegated = self.delegated
            || self.subject.identity(settings).map(|s| s.user())
                != subject.identity(settings).map(|s| s.user());
        Self { subject, delegated }
    }
}
impl CheckSubject {
    /// Discovery skips blank owners. Analysis diagnoses them at the reference.
    pub(crate) fn for_view(
        &self,
        view: &SqlViewDefinition,
        catalog: &dyn PlannerTableProvider,
    ) -> Result<Option<Self>, AnalyzeError> {
        use novarocks_connector_types::ViewExecutionMode;
        match &view.execution_mode {
            ViewExecutionMode::Invoker => Ok(Some(self.clone())),
            ViewExecutionMode::Definer { owner } if owner.trim().is_empty() => Ok(None),
            ViewExecutionMode::Definer { owner } => {
                let identity = catalog.view_owner(owner).ok_or_else(|| {
                    AnalyzeError::internal(format!(
                        "Missing owner identity for view '{}'",
                        view.identity.fqn()
                    ))
                })?;
                Ok(Some(Self::Explicit(identity.clone())))
            }
        }
    }

    fn identity<'a>(
        &'a self,
        settings: &'a SqlSemanticSettings,
    ) -> Option<&'a novarocks_access_control::AccessSubject> {
        match self {
            Self::Statement => settings
                .statement_session()
                .map(StatementSessionEnvironment::connector_identity),
            Self::Explicit(subject) => Some(subject),
        }
    }

    pub(crate) fn argument_settings(
        &self,
        view: &SqlViewDefinition,
        settings: &SqlSemanticSettings,
    ) -> SqlSemanticSettings {
        settings
            .clone()
            .with_statement_session(self.identity(settings).map(|identity| {
                StatementSessionEnvironment::new(
                    identity.clone(),
                    Some(view.default_catalog.to_string()),
                    Some(view.default_database.to_string()),
                )
            }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct ViewFrame {
    parent: PolicyParent,
    policy_input: Option<usize>,
    definition_view: Option<usize>,
    occurrence: usize,
    context: CheckContext,
    catalog_subject: CheckSubject,
    argument_settings: Option<SqlSemanticSettings>,
    /// The body is the connector's own, so nothing in it was written by a user.
    generated: bool,
}

/// An original SQL occurrence, retained in authorization order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessRecord {
    pub span: Span,
    pub target: AccessTarget,
    pub context: CheckContext,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessTarget {
    Relation(RelationRead),
    Function {
        catalog: String,
        schema: String,
        function: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationRead {
    pub connector_column_source: Option<std::sync::Arc<str>>,
    pub relation: TableIdentity,
    pub columns: Names,
    pub branch: Option<String>,
}

impl RelationRead {
    pub(crate) fn table_changes(table: &ResolvedAnalyzerTable) -> Self {
        Self {
            relation: table.catalog.identity.clone(),
            connector_column_source: None,
            branch: None,
            columns: table
                .catalog
                .columns
                .iter()
                .map(|field| field.name.clone())
                .collect(),
        }
    }
}

impl AccessRecord {
    pub fn relation(&self) -> Option<&RelationRead> {
        match &self.target {
            AccessTarget::Relation(read) => Some(read),
            AccessTarget::Function { .. } => None,
        }
    }

    fn bound_relation_mut(&mut self) -> &mut RelationRead {
        let AccessTarget::Relation(read) = &mut self.target else {
            unreachable!("only relations bind column origins")
        };
        read
    }
}

/// Analysis shares the column factory across scopes, including isolated view
/// bodies. Bind the declared name before aliases and record uses at resolution.
#[derive(Debug, Clone, Default)]
pub(crate) struct AccessColumns {
    origins: HashMap<ColumnId, (usize, String)>,
    reads: Vec<AccessRecord>,
    generated_targets: Vec<usize>,
    views: Vec<ViewFrame>,
    ordinary_table: bool,
    policy_applied: bool,
    pub(super) display_policies: Vec<Option<crate::analysis::TypedExpr>>,
    pub(super) collect_reader_filters: bool,
    /// Independent reader predicates, before merging with any policy terms.
    pub(crate) reader_filters: Vec<crate::analysis::TypedExpr>,
    physical: Vec<(usize, crate::binding::SqlTableBindingId, String)>,
    pub(super) mv_policy: Option<SqlMvPolicyAnalysis>,
    next_definition_view: usize,
    /// Independent of the authorization records, which `take` hands over.
    pub(crate) references: StatementReferences,
    /// The identity in effect outside every view body.
    root: CheckContext,
}

impl AccessColumns {
    fn active_mv_policy(&mut self) -> Option<&mut SqlMvPolicyAnalysis> {
        self.mv_policy
            .as_mut()
            .filter(|_| self.views.iter().any(|frame| frame.policy_input.is_some()))
    }

    pub(super) fn definition_view_path(&self) -> Box<[usize]> {
        self.views
            .iter()
            .filter_map(|frame| frame.definition_view)
            .collect()
    }

    fn push_read(&mut self, read: AccessRecord) {
        if let Some(report) = &mut self.mv_policy {
            let purpose = self
                .views
                .iter()
                .rev()
                .find(|frame| frame.policy_input.is_some())
                .map_or(SqlMvReadPurpose::Definition, |frame| {
                    report.occurrences[frame.occurrence].purpose.clone()
                });
            let parent_view = self
                .views
                .iter()
                .rev()
                .find(|frame| frame.policy_input.is_none())
                .map(|frame| frame.occurrence);
            report.occurrences.push(SqlMvAccessOccurrence {
                catalog_subject: self
                    .views
                    .last()
                    .map(|frame| frame.catalog_subject.clone())
                    .unwrap_or_default(),
                parent_view,
                definition_subject: CheckSubject::Statement,
                definition_view: None,
                purpose,
                source: None,
                matched_masks: Names::new(),
                row_filter: false,
                column_mask: false,
            });
        }
        self.reads.push(read);
    }

    pub(super) fn column_source(&mut self, index: usize, source: Option<std::sync::Arc<str>>) {
        self.reads[index]
            .bound_relation_mut()
            .connector_column_source = source;
    }

    pub(super) fn mv_source(
        &mut self,
        index: usize,
        source: &crate::planner::table::SqlScanSource,
    ) -> Result<(), AnalyzeError> {
        if let Some(report) = &mut self.mv_policy {
            report.occurrences[index].source = Some(SqlMvScanUse {
                binding: source.binding,
                choice: source.mv_read_choice()?,
            });
        }
        Ok(())
    }

    pub(super) fn mv_policy_site(&mut self, index: usize, site: &PolicyOccurrence) {
        if let Some(report) = &mut self.mv_policy {
            let occurrence = &mut report.occurrences[index];
            occurrence.matched_masks.clone_from(&site.matched_masks);
            for expression in &site.expressions {
                if expression.column.is_some() {
                    occurrence.column_mask = true;
                } else {
                    occurrence.row_filter = true;
                }
            }
        }
    }

    /// A constant policy contributes no raw-row authorization record. Compact
    /// both lists together and keep every link relative to the returned list.
    pub(super) fn take_mv_policy(&mut self) -> SqlMvPolicyAnalysis {
        let mut report = self.mv_policy.take().expect("MV policy analysis");
        let mut remap = Vec::with_capacity(self.reads.len());
        let mut generated = self.generated_targets.iter().copied().peekable();
        let mut access = Vec::with_capacity(self.reads.len());
        let occurrences = std::mem::take(&mut report.occurrences);
        for (index, (read, mut occurrence)) in self.reads.drain(..).zip(occurrences).enumerate() {
            remap.push(access.len());
            if generated.next_if_eq(&index).is_some()
                && read.relation().is_some_and(|read| read.columns.is_empty())
            {
                continue;
            }
            occurrence.parent_view = occurrence.parent_view.map(|parent| remap[parent]);
            if let Some(relation) = read.relation() {
                occurrence
                    .matched_masks
                    .retain(|column| relation.columns.contains(column));
            }
            if let SqlMvReadPurpose::RowFilter { input }
            | SqlMvReadPurpose::ColumnMask { input, .. } = &mut occurrence.purpose
            {
                *input = remap[*input];
                if let Some(source) = &occurrence.source {
                    report.bindings.push(source.binding);
                }
            }
            access.push(read);
            report.occurrences.push(occurrence);
        }
        report.access = access.into();
        report
    }

    pub(super) fn unknown_policy_source(
        &mut self,
        kind: crate::planning::mv::SqlMvUnknownSourceKind,
    ) {
        if let Some(report) = self.active_mv_policy() {
            report.unknown_sources.push(kind);
            report.unversioned = true;
        }
    }

    pub(super) fn bind_ordinary_table(&mut self) {
        self.ordinary_table = true;
    }

    pub(crate) fn reads_ordinary_table(&self) -> bool {
        self.ordinary_table
    }

    /// Records outside view bodies carry `subject`. They are not delegated:
    /// the subject reads its own query.
    pub(super) fn starting_as(subject: CheckSubject) -> Self {
        Self {
            root: CheckContext {
                subject,
                delegated: false,
            },
            ..Self::default()
        }
    }

    pub(super) fn bind<'a>(
        &mut self,
        relation: TableIdentity,
        span: Span,
        columns: impl IntoIterator<Item = (ColumnId, &'a str)>,
    ) -> usize {
        let index = self.reads.len();
        self.push_read(AccessRecord {
            context: self.context(),
            // Stored definitions have their own coordinates. Diagnostics on
            // their dependencies point to the outer SQL reference.
            span: self
                .views
                .first()
                .map_or(span, |outer| self.reads[outer.occurrence].span),
            target: AccessTarget::Relation(RelationRead {
                connector_column_source: None,
                relation,
                columns: Names::new(),
                branch: None,
            }),
        });
        self.extend(index, columns);
        index
    }

    pub(super) fn extend<'a>(
        &mut self,
        index: usize,
        columns: impl IntoIterator<Item = (ColumnId, &'a str)>,
    ) {
        for (id, name) in columns {
            self.origins.insert(id, (index, name.to_owned()));
        }
    }

    pub(super) fn context(&self) -> CheckContext {
        self.views
            .last()
            .map_or(&self.root, |frame| &frame.context)
            .clone()
    }

    // The MV caller may already have an explicit authorization snapshot, but
    // only entering a definer or a policy identity switches the connector user.
    pub(super) fn catalog_subject(&self) -> CheckSubject {
        self.views
            .last()
            .map(|frame| frame.catalog_subject.clone())
            .unwrap_or_default()
    }

    pub(super) fn argument_settings(&self) -> Option<&SqlSemanticSettings> {
        self.views.last()?.argument_settings.as_ref()
    }

    // Design: ADR-0369 (docs/adr/ADR-0369-authorize-view-bodies-in-their-execution-context.md)
    pub(super) fn policy_site<'a>(
        &self,
        catalog: &'a dyn PlannerTableProvider,
        index: usize,
        span: Span,
    ) -> Result<Option<&'a PolicyOccurrence>, AnalyzeError> {
        let Some(bindings) = catalog.policy_bindings() else {
            return Ok(None);
        };
        let read = &self.reads[index];
        let relation = &read.relation().expect("policy on a relation").relation;
        bindings.lookup(
            self.views
                .last()
                .map_or(&PolicyParent::Root, |frame| &frame.parent),
            relation,
            span,
            &read.context,
        )
    }

    pub(super) fn record_reader_filter(&mut self, filter: &crate::analysis::TypedExpr) {
        if self.collect_reader_filters && self.views.is_empty() {
            self.reader_filters.push(filter.clone());
        }
    }

    /// Prove independent reader provenance before optimizer rewrites can
    /// propagate a protected literal to another input. Masks and policy
    /// subqueries have no independent binding in the reader's WHERE clause.
    pub(crate) fn check_display_expressions(
        &self,
        control: &crate::compiler::SqlCompileControl,
    ) -> Result<(), crate::compiler::SqlCompileError> {
        use crate::{
            analysis::{ExprKind, expr_identity::typed_expr_semantically_eq},
            common::BooleanOp,
            explain::visibility::denied,
        };
        if !self.policy_applied {
            return Ok(());
        }
        if self.display_policies.is_empty() {
            return Err(denied());
        }
        'policy: for policy in &self.display_policies {
            let policy = policy.as_ref().ok_or_else(denied)?;
            let mut pending: Vec<_> = self.reader_filters.iter().collect();
            while let Some(expr) = pending.pop() {
                if typed_expr_semantically_eq(expr, policy, control)? {
                    continue 'policy;
                }
                if let ExprKind::BooleanConnective {
                    op: BooleanOp::And,
                    left,
                    right,
                } = &expr.kind
                {
                    pending.push(left);
                    pending.push(right);
                }
            }
            return Err(denied());
        }
        Ok(())
    }

    pub(crate) fn policy_applied(&self) -> bool {
        self.policy_applied
    }

    pub(super) fn enter_policy(&mut self, input: usize, policy: &BoundPolicy) {
        self.policy_applied = true;
        let mut record = self.reads[input].clone();
        record.context = policy.context.clone();
        record.bound_relation_mut().columns.clear();
        let occurrence = self.reads.len();
        self.push_read(record);
        if let Some(report) = &mut self.mv_policy {
            report.occurrences[occurrence].purpose = match &policy.column {
                Some(column) => SqlMvReadPurpose::ColumnMask {
                    input,
                    column: column.clone(),
                },
                None => SqlMvReadPurpose::RowFilter { input },
            };
        }
        // Like a synthetic DML input, a constant expression records no
        // access to the raw row. Actual references are always retained.
        self.generated_targets.push(occurrence);
        self.views.push(ViewFrame {
            occurrence,
            parent: policy.parent.clone(),
            policy_input: Some(input),
            definition_view: None,
            context: policy.context.clone(),
            catalog_subject: policy.catalog_subject.clone(),
            argument_settings: None,
            generated: false,
        });
    }

    pub(super) fn resume_policy(&mut self, frame: ViewFrame) {
        self.views.push(frame);
    }

    pub(super) fn leave_policy(&mut self) -> ViewFrame {
        self.views.pop().expect("policy expression frame")
    }

    pub(super) fn record_physical_input(
        &mut self,
        occurrence: usize,
        binding: crate::binding::SqlTableBindingId,
        name: &str,
    ) {
        if matches!(
            name,
            crate::common::ICEBERG_FILE_PATH_COL | crate::common::ICEBERG_ROW_POS_COL
        ) {
            self.physical.push((occurrence, binding, name.to_owned()));
        }
    }

    pub(super) fn physical_definition_column(&self) -> Option<&str> {
        self.physical.iter().find_map(|(index, _, name)| {
            self.reads[*index]
                .relation()?
                .columns
                .contains(name)
                .then_some(name.as_str())
        })
    }

    pub(super) fn record_physical_policy_columns(&mut self, frame: &ViewFrame) {
        let Some(input) = frame.policy_input else {
            return;
        };
        if self.mv_policy.is_none() {
            return;
        }
        for (occurrence, binding, name) in &self.physical {
            if input == *occurrence
                && self.policy_columns(frame).contains(name)
                && let Some(report) = &mut self.mv_policy
                && !report
                    .physical_columns
                    .iter()
                    .any(|(id, column)| id == binding && column == name)
            {
                report.physical_columns.push((*binding, name.clone()));
            }
        }
    }

    pub(super) fn policy_columns(&self, frame: &ViewFrame) -> &Names {
        &self.reads[frame.occurrence]
            .relation()
            .expect("raw input")
            .columns
    }

    pub(super) fn enter_view(
        &mut self,
        view: &SqlViewDefinition,
        span: Span,
        catalog: &dyn PlannerTableProvider,
        settings: &SqlSemanticSettings,
    ) -> Result<(), AnalyzeError> {
        let parent = self.context();
        let subject = parent.subject.for_view(view, catalog)?.ok_or_else(|| {
            AnalyzeError::permission_denied(
                novarocks_access_control::AccessError::Denied(format!(
                    "Cannot read view '{}' with a blank owner",
                    view.identity.fqn()
                ))
                .to_string(),
                span,
            )
        })?;
        self.relation_reference(&view.identity, span);
        let occurrence = self.bind(view.identity.clone(), span, []);
        let site = self.policy_site(catalog, occurrence, span)?;
        let catalog_subject = match &view.execution_mode {
            novarocks_connector_types::ViewExecutionMode::Invoker => self.catalog_subject(),
            novarocks_connector_types::ViewExecutionMode::Definer { .. } => subject.clone(),
        };
        if let Some(report) = &mut self.mv_policy {
            report.occurrences[occurrence].definition_subject = catalog_subject.clone();
        }
        let definition_view = if self.active_mv_policy().is_none() {
            let index = self.next_definition_view;
            self.next_definition_view += 1;
            if let Some(report) = &mut self.mv_policy {
                report.occurrences[occurrence].definition_view = Some(index);
            }
            Some(index)
        } else {
            None
        };
        self.views.push(ViewFrame {
            parent: site.map_or(PolicyParent::Root, |s| PolicyParent::View(s.id)),
            policy_input: None,
            definition_view,
            occurrence,
            argument_settings: Some(subject.argument_settings(view, settings)),
            generated: false,
            context: parent.enter(subject, settings),
            catalog_subject,
        });
        Ok(())
    }

    pub(super) fn enter_derived_view(
        &mut self,
        identity: &TableIdentity,
        span: Span,
        catalog: &dyn PlannerTableProvider,
    ) -> Result<(), AnalyzeError> {
        self.relation_reference(identity, span);
        let occurrence = self.bind(identity.clone(), span, []);
        let site = self.policy_site(catalog, occurrence, span)?;
        self.views.push(ViewFrame {
            parent: site.map_or(PolicyParent::Root, |s| PolicyParent::View(s.id)),
            policy_input: None,
            definition_view: None,
            occurrence,
            context: self.context(),
            catalog_subject: self.catalog_subject(),
            argument_settings: None,
            generated: true,
        });
        Ok(())
    }

    /// Record a relation under the public name SQL text gave it. A synthetic
    /// name is a scan the engine composed for a write target or SHOW.
    pub(super) fn relation_reference(&mut self, relation: &TableIdentity, span: Span) {
        if span == SYNTHETIC || self.views.iter().any(|frame| frame.generated) {
            return;
        }
        let user = self.reference_user();
        self.references.relations.insert(RelationReference {
            catalog: relation.catalog.clone(),
            schema: relation.namespace.clone(),
            table: relation.table.clone(),
            user,
            direct: self.views.is_empty(),
        });
    }

    /// Record a call written with function syntax in the statement or a view.
    /// Policy expressions stay private to the policy.
    pub(super) fn function_reference(&mut self, call: &novarocks_sql_parser::ast::FunctionCall) {
        if call.span == SYNTHETIC
            || self
                .views
                .iter()
                .any(|frame| frame.generated || frame.policy_input.is_some())
        {
            return;
        }
        let Some(name) = call.name.parts.last() else {
            return;
        };
        let user = self.reference_user();
        self.references.functions.insert(FunctionReference {
            name: name.value.to_ascii_lowercase(),
            user,
        });
    }

    fn reference_user(&self) -> Option<std::sync::Arc<str>> {
        let context = self.views.last().map_or(&self.root, |frame| &frame.context);
        match &context.subject {
            CheckSubject::Statement => None,
            CheckSubject::Explicit(subject) => Some(std::sync::Arc::clone(subject.user())),
        }
    }

    pub(super) fn iceberg_bucket(&mut self, catalog: String, span: Span) {
        self.push_read(AccessRecord {
            context: self.context(),
            span,
            target: AccessTarget::Function {
                catalog,
                schema: "system".into(),
                function: "bucket".into(),
            },
        });
    }

    /// Direct calls have already been checked while acquiring the description.
    pub(super) fn catalog_function(&mut self, table: &ResolvedAnalyzerTable, call: Span) {
        if matches!(&table.planner.source, crate::planner::table::ScanSource::Sql(source) if matches!(source.kind,crate::planner::table::SqlScanKind::TableFunction))
        {
            // Every invocation, including stored calls, was authorized before description.
            return;
        }
        self.relation_reference(&table.catalog.identity, call);
        let Some(outer) = self.views.first() else {
            return;
        };
        let span = self.reads[outer.occurrence].span;
        self.push_read(AccessRecord {
            context: self.context(),
            span,
            target: AccessTarget::Function {
                catalog: table.catalog.identity.catalog.clone(),
                schema: "system".into(),
                function: "table_changes".into(),
            },
        });
        self.push_read(AccessRecord {
            context: self.context(),
            span,
            target: AccessTarget::Relation(RelationRead::table_changes(table)),
        });
    }

    pub(super) fn expose_view<'a>(
        &mut self,
        columns: impl IntoIterator<Item = (ColumnId, &'a str)>,
    ) -> usize {
        let occurrence = self
            .views
            .pop()
            .expect("view binding precedes its columns")
            .occurrence;
        self.extend(occurrence, columns);
        occurrence
    }

    pub(super) fn set_branch(&mut self, occurrence: usize, branch: &str) {
        self.reads[occurrence].bound_relation_mut().branch = Some(branch.to_owned());
    }

    /// DML composes a synthetic target scan with original expressions.
    /// A user-supplied source (even the same table) has its own occurrence.
    pub(super) fn generated_target(&mut self, index: usize) {
        self.generated_targets.push(index);
    }

    pub(super) fn reference(&mut self, id: ColumnId, span: Span) {
        if span == SYNTHETIC
            && !self.views.iter().any(|frame| frame.policy_input.is_some())
            && self
                .origins
                .get(&id)
                .is_some_and(|(index, _)| self.generated_targets.contains(index))
        {
            return;
        }
        self.user_reference(id);
    }

    pub(super) fn user_reference(&mut self, id: ColumnId) {
        if let Some((index, name)) = self.origins.get(&id) {
            let target = self
                .views
                .iter()
                .rev()
                .find(|frame| frame.policy_input == Some(*index))
                .map_or(*index, |frame| frame.occurrence);
            self.reads[target]
                .bound_relation_mut()
                .columns
                .insert(name.clone());
        }
    }

    pub(crate) fn take(&mut self) -> Vec<AccessRecord> {
        let mut state = std::mem::take(self);
        self.policy_applied = state.policy_applied;
        self.display_policies = state.display_policies;
        self.reader_filters = state.reader_filters;
        self.references = state.references;
        for index in state.generated_targets.into_iter().rev() {
            if state.reads[index].bound_relation_mut().columns.is_empty() {
                state.reads.remove(index);
            }
        }
        state.reads
    }
}

#[cfg(test)]
mod tests;
