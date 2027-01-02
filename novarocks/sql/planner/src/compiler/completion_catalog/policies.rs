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

//! Catalog bindings are shared. Authorization is per use, including uses reached
//! from different expansions of the same view or from a policy subquery.
use super::*;
use crate::analyze_error::AnalyzeError;
use crate::compiler::{CheckContext, CheckSubject};
use novarocks_access_control::{AccessSubject, Names};
use novarocks_sql_parser::Span;
use std::sync::Arc;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) enum PolicyParent {
    #[default]
    Root,
    Insert,
    View(CompileNeedId),
    Expression(CompileNeedId, usize),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RelationPolicyRequest {
    pub connector_column_source: Option<std::sync::Arc<str>>,
    pub hide_inaccessible_columns: bool,
    pub relation: TableIdentity,
    pub context: CheckContext,
    pub branch: Option<String>,
    pub columns: Names,
    pub span: Span,
    pub(crate) parent: PolicyParent,
}

impl RelationPolicyRequest {
    pub fn is_generated_target(&self) -> bool {
        self.parent == PolicyParent::Root && self.span == novarocks_sql_parser::SYNTHETIC
    }
}

#[derive(Clone, Debug)]
pub struct SelectedPolicy {
    pub sql: String,
    /// Only the expression's privileges change. current_user remains the caller.
    pub subject: Option<AccessSubject>,
}

#[derive(Clone, Debug, Default)]
pub struct RelationPolicyFacts {
    /// SQL-visible source names in this occurrence's access context. A missing
    /// set means wildcard filtering was not requested.
    pub wildcard_columns: Option<Names>,
    /// Column names whose masks matched before selecting readable expressions.
    pub matched_masks: Names,
    pub masks: std::collections::BTreeMap<String, SelectedPolicy>,
    pub filters: Vec<SelectedPolicy>,
    pub qualifications: CatalogQualifications,
}

impl RelationPolicyFacts {
    pub fn catalog_candidates(
        &self,
        relation: &TableIdentity,
        control: &super::super::SqlCompileControl,
    ) -> Result<Vec<CatalogName>, SqlCompileError> {
        let mut collector = CatalogNeedCollector::new(
            Some(&relation.catalog),
            &relation.namespace,
            TableLookupMode::SchemaOnly,
            0,
        )
        .observed(control)?;
        collector.exact_catalog = true;
        collector.qualification_requests = Some(BTreeSet::new());
        for selection in self.masks.values().chain(&self.filters) {
            control.check()?;
            if let Ok(expression) = novarocks_sql_parser::parser::parse_expression(&selection.sql) {
                collector.collect_expr(&expression, &CteScope::default())?;
            }
        }
        let names = collector
            .qualification_requests
            .take()
            .expect("qualification discovery");
        collector.finish()?;
        Ok(names.into_iter().collect())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct BoundPolicy {
    pub catalog_subject: CheckSubject,
    pub expression: ast::Expr,
    pub context: CheckContext,
    pub column: Option<String>,
    pub parent: PolicyParent,
    pub references: Vec<Reference>,
}

#[derive(Clone, Debug)]
pub(crate) struct PolicyOccurrence {
    pub wildcard_columns: Option<Names>,
    pub id: CompileNeedId,
    pub request: RelationPolicyRequest,
    pub matched_masks: Names,
    pub expressions: Vec<BoundPolicy>,
}

#[derive(Clone, Default, Debug)]
pub struct PolicyBindings {
    pub(crate) caller: Option<AccessSubject>,
    pub(crate) time: Option<novarocks_scalar_types::StatementTimeEnvironment>,
    pub(crate) occurrences: Vec<PolicyOccurrence>,
}

#[derive(Default)]
pub(super) struct Discovery {
    pub bindings: Arc<PolicyBindings>,
    started: bool,
    pending: Vec<(PolicyParent, CheckContext, Vec<Reference>)>,
}

#[derive(Clone, Debug)]
pub(crate) struct Reference {
    pub(super) key: CatalogFactKey,
    pub span: Span,
    pub partitions: bool,
}

impl PolicyBindings {
    pub fn applied(&self) -> bool {
        self.occurrences
            .iter()
            .any(|site| !site.expressions.is_empty())
    }

    /// Mask matches can affect MV substitution even when no expression
    /// was admitted. They do not count as applied policies.
    pub fn has_mask_matches(&self) -> bool {
        self.occurrences
            .iter()
            .any(|site| !site.matched_masks.is_empty())
    }

    pub(crate) fn lookup(
        &self,
        parent: &PolicyParent,
        relation: &TableIdentity,
        span: Span,
        context: &CheckContext,
    ) -> Result<Option<&PolicyOccurrence>, AnalyzeError> {
        if self.occurrences.is_empty() {
            return Ok(None);
        }
        let mut sites = self.occurrences.iter().filter(|site| {
            let request = &site.request;
            let same_caller = matches!(context.subject, CheckSubject::Statement)
                && matches!(&request.context.subject, CheckSubject::Explicit(owner)
                    if self.caller.as_ref() == Some(owner));
            &request.parent == parent
                && &request.relation == relation
                && request.context.delegated == context.delegated
                && (request.context.subject == context.subject || same_caller)
        });
        let first = sites.next();
        // The generated $partitions body uses its own parser coordinates.
        // Its single $files dependency is identified by the expansion.
        if let Some(site) = first {
            if site.request.span == span
                || matches!(parent, PolicyParent::View(_)) && sites.clone().next().is_none()
            {
                return Ok(Some(site));
            }
            if let Some(site) = sites.find(|s| s.request.span == span) {
                return Ok(Some(site));
            }
        }
        Err(AnalyzeError::internal(format!(
            "Missing completed policy binding for '{}'",
            relation.fqn()
        )))
    }

    fn ancestor(&self, id: CompileNeedId) -> &PolicyOccurrence {
        &self.occurrences[self
            .occurrences
            .binary_search_by_key(&id, |item| item.id)
            .expect("parent already bound")]
    }

    fn recursive(
        &self,
        request: &RelationPolicyRequest,
        column: Option<&str>,
        caller: &AccessSubject,
    ) -> bool {
        let mut parent = &request.parent;
        loop {
            let occurrence = match parent {
                PolicyParent::Root | PolicyParent::Insert => return false,
                PolicyParent::View(id) => self.ancestor(*id),
                PolicyParent::Expression(id, index) => {
                    let ancestor = self.ancestor(*id);
                    if ancestor.request.relation == request.relation
                        && ancestor.expressions[*index].column.as_deref() == column
                        && user(&ancestor.request.context, caller) == user(&request.context, caller)
                    {
                        return true;
                    }
                    ancestor
                }
            };
            parent = &occurrence.request.parent;
        }
    }
}

fn user<'a>(context: &'a CheckContext, caller: &'a AccessSubject) -> &'a str {
    match &context.subject {
        CheckSubject::Statement => caller.user(),
        CheckSubject::Explicit(identity) => identity.user(),
    }
}

impl CatalogCompletionState {
    /// Use resolved names and declarations. In particular the optimizer's final
    /// projection is too narrow to decide which masks must be analyzed.
    pub(super) fn request_policies(
        &mut self,
        control: &super::super::SqlCompileControl,
    ) -> Result<(), SqlCompileError> {
        let Some(caller) = self
            .facts
            .iter()
            .find_map(|f| f.policy_caller.as_ref())
            .or(self.discovery.bindings.caller.as_ref())
        else {
            return Ok(());
        };
        let first = !self.discovery.started;
        if first {
            self.discovery.started = true;
            self.discovery.pending.push((
                PolicyParent::Root,
                self.policy_root.clone(),
                self.root_references.clone(),
            ));
        }
        if self.discovery.pending.is_empty() {
            return Ok(());
        }
        let catalog = self.completed_catalog()?;
        let mut batch = Vec::new();
        let mut pending = std::mem::take(&mut self.discovery.pending);
        let mut views = HashMap::<CompileNeedId, (TableIdentity, PolicyParent)>::new();
        while let Some((parent, context, refs)) = pending.pop() {
            for reference in refs {
                control.check()?;
                let key = &reference.key;
                let mut relation = key.relation.clone();
                let mut branch = None;
                let mut owner = None;
                let mut connector_column_source = None;
                let columns: Names = match catalog.entries.get(key) {
                    Some(CatalogEntry::Resolved(table)) => {
                        let ScanSource::Sql(source) = &table.planner.source;
                        if source.mv_read_selection()
                            == crate::planner::table::SqlMvReadSelection::Branch
                            && let Some(
                                crate::planning::catalog::SqlTimeTravelSelection::NamedReference(
                                    name,
                                ),
                            ) = source.mv_read_selection_key()
                        {
                            branch = Some(name.clone());
                        }
                        if let SqlScanKind::Metadata { kind, .. } = source.kind {
                            relation = table.catalog.identity.clone();
                            let suffix = match kind {
                                SqlMetadataTableKind::Files => "files",
                                SqlMetadataTableKind::Snapshots => "snapshots",
                                SqlMetadataTableKind::History => "history",
                                SqlMetadataTableKind::Refs => "refs",
                                SqlMetadataTableKind::Manifests => "manifests",
                                SqlMetadataTableKind::AllEntries => "all_entries",
                                SqlMetadataTableKind::AllManifests => "all_manifests",
                                SqlMetadataTableKind::Properties => "properties",
                                SqlMetadataTableKind::MetadataLogEntries => "metadata_log_entries",
                                SqlMetadataTableKind::Entries => "entries",
                                SqlMetadataTableKind::Partitions => {
                                    unreachable!("partitions uses files")
                                }
                            };
                            relation.table.push('$');
                            relation.table.push_str(suffix);
                        } else if source.mv_view.is_none() {
                            connector_column_source = source.connector_column_source.clone();
                            relation = table.catalog.identity.clone();
                        }
                        table
                            .catalog
                            .columns
                            .iter()
                            .chain(&table.catalog.hidden_columns)
                            .map(|c| c.name.clone())
                            .collect()
                    }
                    Some(CatalogEntry::View(view)) => {
                        relation = view.identity.clone();
                        owner = context
                            .subject
                            .for_view(view, &catalog)?
                            .zip(key.subject.for_view(view, &catalog)?);
                        view.columns.iter().map(|c| c.name.to_string()).collect()
                    }
                    Some(CatalogEntry::SystemTable(Ok(declaration))) => {
                        declaration.columns.iter().map(|c| c.name.clone()).collect()
                    }
                    _ => continue,
                };
                let mut push = |relation, columns, parent| -> Result<_, SqlCompileError> {
                    let id = CompileNeedId::new(self.next_need_ordinal);
                    self.next_need_ordinal =
                        self.next_need_ordinal.checked_add(1).ok_or_else(|| {
                            SqlCompileError::InvalidRequest("policy need identity overflow".into())
                        })?;
                    let mut need = CatalogRelationNeed::try_new(
                        id,
                        key.relation.clone(),
                        match key.target {
                            CatalogTargetKey::SystemTable => CatalogLookupTarget::SystemTable,
                            CatalogTargetKey::IcebergMetadata(kind) => {
                                CatalogLookupTarget::IcebergMetadata { kind }
                            }
                            _ => CatalogLookupTarget::Table {
                                mode: self.lookup_mode,
                            },
                        },
                    )
                    .map_err(|e| SqlCompileError::InvalidRequest(e.to_string()))?
                    .with_subject(key.subject.clone());
                    need.policy = Some(Box::new(RelationPolicyRequest {
                        connector_column_source: connector_column_source.clone(),
                        hide_inaccessible_columns: self.hide_inaccessible_columns,
                        relation,
                        columns,
                        parent,
                        context: context.clone(),
                        branch: branch.clone(),
                        span: reference.span,
                    }));
                    batch.push(need);
                    Ok(id)
                };
                if (reference.partitions || key.relation.table.ends_with("$partitions"))
                    && let Some(CatalogEntry::Resolved(table)) = catalog.entries.get(key)
                    && let Some(view) = &table.derived_view
                {
                    let id = push(
                        view.identity.clone(),
                        view.columns.iter().map(|c| c.name.to_string()).collect(),
                        parent.clone(),
                    )?;
                    push(relation, columns, PolicyParent::View(id))?;
                    continue;
                }
                let id = push(relation.clone(), columns, parent.clone())?;
                if let Some((subject, catalog_subject)) = owner
                    && let Some(children) = self
                        .view_references
                        .get(&(relation.clone(), catalog_subject))
                {
                    let mut cursor = &parent;
                    while let PolicyParent::View(previous) = cursor {
                        let Some((view, next)) = views.get(previous) else {
                            break;
                        };
                        if view == &relation {
                            return Err(AnalyzeError::view_is_recursive(
                                format!("View '{}' is recursive", relation.fqn()),
                                reference.span,
                            )
                            .into());
                        }
                        cursor = next;
                    }
                    views.insert(id, (relation, parent.clone()));
                    let mut child = CheckContext {
                        subject,
                        delegated: context.delegated,
                    };
                    child.delegated |= user(&context, caller) != user(&child, caller);
                    pending.push((PolicyParent::View(id), child, children.clone()));
                }
            }
        }
        self.needs = batch.into_boxed_slice();
        self.discovery_round = !first;
        Ok(())
    }

    pub(in crate::compiler) fn add_insert_policy(
        &mut self,
        target: &crate::compiler::SqlInsertPolicy,
        control: &super::super::SqlCompileControl,
    ) -> Result<(), SqlCompileError> {
        let id = CompileNeedId::new(self.next_need_ordinal);
        self.next_need_ordinal = self.next_need_ordinal.checked_add(1).ok_or_else(|| {
            SqlCompileError::InvalidRequest("policy need identity overflow".into())
        })?;
        let request = RelationPolicyRequest {
            connector_column_source: None,
            hide_inaccessible_columns: false,
            relation: target.relation.clone(),
            context: Default::default(),
            branch: target.branch.clone(),
            columns: target.columns.iter().cloned().collect(),
            span: novarocks_sql_parser::SYNTHETIC,
            parent: PolicyParent::Insert,
        };
        // No target lookup: INSERT already owns its write declaration. Only
        // subquery dependencies can add real catalog requests here.
        let mut need = CatalogRelationNeed::try_new(
            id,
            target.relation.clone(),
            CatalogLookupTarget::Table {
                mode: self.lookup_mode,
            },
        )
        .map_err(|e| SqlCompileError::InvalidRequest(e.to_string()))?;
        need.policy = Some(Box::new(request));
        let fact = CatalogRelationFact::policies(&need, target.facts.clone());
        Arc::make_mut(&mut self.discovery.bindings).caller = Some(target.caller.clone());
        let original = std::mem::replace(&mut self.needs, Box::from([need]));
        let reserved = original.len();
        self.record_policies(Box::from([fact]), control, original.into_vec())?;
        self.finish_round(reserved, control)
    }
    pub(super) fn accept_policies(
        &mut self,
        facts: Box<[CatalogRelationFact]>,
        control: &super::super::SqlCompileControl,
    ) -> Result<(), SqlCompileError> {
        self.record_policies(facts, control, Vec::new())?;
        self.finish_round(0, control)
    }
    fn record_policies(
        &mut self,
        facts: Box<[CatalogRelationFact]>,
        control: &super::super::SqlCompileControl,
        mut needs: Vec<CatalogRelationNeed>,
    ) -> Result<(), SqlCompileError> {
        let existing = needs.len();
        let caller = self
            .facts
            .iter()
            .find_map(|f| f.policy_caller.as_ref())
            .or(self.discovery.bindings.caller.as_ref())
            .expect("policies requested for a statement")
            .clone();
        let bindings =
            Arc::get_mut(&mut self.discovery.bindings).expect("discovery owns policy bindings");
        bindings.caller = Some(caller.clone());
        let mut facts = facts.into_vec();
        facts.sort_by_key(CatalogRelationFact::id);
        for (request, fact) in self.needs.iter().zip(facts) {
            control.check()?;
            let id = request.id();
            let Some(request) = request.policy_request() else {
                return Err(SqlCompileError::InvalidRequest(
                    "expected a policy request".into(),
                ));
            };
            let CatalogRelationOutcome::Policies(answer) = fact.outcome() else {
                return Err(SqlCompileError::InvalidRequest(
                    "expected relation policies".into(),
                ));
            };
            self.qualifications.merge(&answer.qualifications)?;
            let mut expressions = Vec::new();
            for (column, policy) in answer
                .masks
                .iter()
                .map(|(c, p)| (Some(c.clone()), p))
                .chain(answer.filters.iter().map(|p| (None, p)))
            {
                let invalid = |reason: &str| {
                    let name = request.relation.fqn();
                    let message = match &column {
                        Some(c) => format!("Invalid column mask for '{name}.{c}': {reason}"),
                        None => format!("Invalid row filter for '{name}': {reason}"),
                    };
                    AnalyzeError::invalid_policy(column.is_some(), message, request.span)
                };
                if bindings.recursive(request, column.as_deref(), &caller) {
                    return Err(invalid("recursive policy").into());
                }
                let expression = novarocks_sql_parser::parser::parse_expression(&policy.sql)
                    .map_err(|e| invalid(&e.to_string()))?;
                let mut context = request.context.clone();
                let catalog_subject = if let Some(subject) = &policy.subject {
                    context.subject = CheckSubject::Explicit(subject.clone());
                    context.subject.clone()
                } else {
                    fact.subject().clone()
                };
                let parent = PolicyParent::Expression(id, expressions.len());
                let mut collector = CatalogNeedCollector::new(
                    Some(&request.relation.catalog),
                    &request.relation.namespace,
                    self.lookup_mode,
                    self.next_need_ordinal,
                )
                .observed(control)?;
                collector.exact_catalog = true;
                collector.subject = catalog_subject.clone();
                collector.qualifications = Some(&self.qualifications);
                collector.keys = std::mem::take(&mut self.keys);
                collector.collect_expr(&expression, &CteScope::default())?;
                self.has_table_changes |= collector.has_table_changes;
                self.keys = std::mem::take(&mut collector.keys);
                let references = std::mem::take(&mut collector.references);
                if !references.is_empty() {
                    self.discovery.pending.push((
                        parent.clone(),
                        context.clone(),
                        references.clone(),
                    ));
                }
                let (new, next) = collector.finish()?;
                self.next_need_ordinal = next;
                needs.extend(new);
                expressions.push(BoundPolicy {
                    catalog_subject,
                    references,
                    expression,
                    context,
                    column,
                    parent,
                });
            }
            bindings.occurrences.push(PolicyOccurrence {
                id,
                request: request.clone(),
                wildcard_columns: answer.wildcard_columns.clone(),
                matched_masks: answer.matched_masks.clone(),
                expressions,
            });
        }
        self.discovery_round = true;
        if let Some(semantics) = &self.period_semantics {
            for need in &mut needs[existing..] {
                need.bind_period_context(semantics, None);
            }
        }
        self.all_needs.extend(needs[existing..].iter().cloned());
        self.needs = needs.into_boxed_slice();
        Ok(())
    }
}
