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

//! Owned catalog completion state and its fact-only analyzer catalog.

pub(crate) mod policies;
use policies::Reference;
use std::collections::{BTreeSet, HashMap, HashSet};

use novarocks_catalog_types::naming::{
    TableIdentity, normalize_catalog_name, normalize_identifier, resolve_catalog_table_name,
};
use novarocks_connector_types::{CatalogName, LocalConnectorBindingKey};
use novarocks_sql_parser::ast::{self, Visit};

use super::completion::{
    CatalogLookupTarget, CatalogRelationFact, CatalogRelationMissingKind, CatalogRelationNeed,
    CatalogRelationOutcome, CatalogTableSelection, CompileNeedId, PeriodKey,
};
use super::{CatalogQualifications, SqlCompileError};
use crate::catalog::{
    IcebergMetadataTableProvider, PlannerTableProvider, ResolvedAnalyzerTable, TableLookupMode,
};
use crate::planner::table::{ScanSource, SqlMetadataTableKind, SqlScanKind};

/// The move-only catalog phase of one SQL compilation.
///
/// The query has already passed SQL-owned pre-analysis, including recursive
/// CTE unrolling. The state owns every value needed to resume analysis and
/// contains no application catalog, callback, or connector object.
pub(super) struct CatalogCompletionState {
    query: Box<ast::Query>,
    qualifications: CatalogQualifications,
    current_catalog: Option<Box<str>>,
    current_database: Box<str>,
    lookup_mode: TableLookupMode,
    needs: Box<[CatalogRelationNeed]>,
    all_needs: Vec<CatalogRelationNeed>,
    keys: HashSet<CatalogFactKey>,
    facts: Vec<CatalogRelationFact>,
    root_references: Vec<Reference>,
    discovery: policies::Discovery,
    pub(super) hide_inaccessible_columns: bool,
    pub(super) policy_root: super::CheckContext,
    view_references: HashMap<(TableIdentity, super::CheckSubject), Vec<Reference>>,
    discovered_views: HashMap<TableIdentity, std::sync::Arc<crate::catalog::SqlViewDefinition>>,
    root_local_view_shadow: bool,
    root_subject: super::CheckSubject,
    definition_target: Option<TableIdentity>,
    discovery_round: bool,
    tracking: Option<super::completion::CompletionTracking>,
    next_need_ordinal: u32,
    period_semantics: Option<crate::sql_mode::SqlSemanticSettings>,
    has_table_changes: bool,
    table_changes: std::sync::Arc<[super::TableChangesFact]>,
}

impl CatalogCompletionState {
    #[cfg(test)]
    pub(super) fn try_new(
        query: ast::Query,
        current_catalog: Option<&str>,
        current_database: &str,
        lookup_mode: TableLookupMode,
        first_need_ordinal: u32,
    ) -> Result<Self, SqlCompileError> {
        Self::try_new_with_additional_queries(
            query,
            &[],
            &[],
            current_catalog,
            current_database,
            lookup_mode,
            first_need_ordinal,
        )
    }

    #[cfg(test)]
    pub(super) fn try_new_with_additional_queries(
        query: ast::Query,
        additional_queries: &[ast::Query],
        additional_relations: &[TableIdentity],
        current_catalog: Option<&str>,
        current_database: &str,
        lookup_mode: TableLookupMode,
        first_need_ordinal: u32,
    ) -> Result<Self, SqlCompileError> {
        Self::try_new_with_qualifications(
            query,
            additional_queries,
            additional_relations,
            current_catalog,
            current_database,
            lookup_mode,
            first_need_ordinal,
            CatalogQualifications::default(),
        )
    }

    pub(super) fn try_new_with_qualifications(
        query: ast::Query,
        additional_queries: &[ast::Query],
        additional_relations: &[TableIdentity],
        current_catalog: Option<&str>,
        current_database: &str,
        lookup_mode: TableLookupMode,
        first_need_ordinal: u32,
        qualifications: CatalogQualifications,
    ) -> Result<Self, SqlCompileError> {
        Self::try_new_with_qualifications_and_statement_relation(
            query,
            additional_queries,
            additional_relations,
            current_catalog,
            current_database,
            lookup_mode,
            first_need_ordinal,
            qualifications,
            false,
            super::CheckSubject::Statement,
        )
    }

    pub(super) fn try_new_with_qualifications_and_statement_relation(
        query: ast::Query,
        additional_queries: &[ast::Query],
        additional_relations: &[TableIdentity],
        current_catalog: Option<&str>,
        current_database: &str,
        lookup_mode: TableLookupMode,
        first_need_ordinal: u32,
        qualifications: CatalogQualifications,
        statement_relation: bool,
        root_subject: super::CheckSubject,
    ) -> Result<Self, SqlCompileError> {
        let query =
            crate::analyzer::query_prepass::preanalyze(query).map_err(SqlCompileError::Analyze)?;
        let current_catalog = current_catalog
            .map(normalize_identifier)
            .transpose()
            .map_err(SqlCompileError::Compilation)?
            .map(String::into_boxed_str);
        let current_database =
            novarocks_catalog_types::naming::normalize_namespace(current_database)
                .map_err(SqlCompileError::Compilation)?
                .into_boxed_str();
        let mut collector = CatalogNeedCollector::new(
            current_catalog.as_deref(),
            &current_database,
            lookup_mode,
            first_need_ordinal,
        );
        collector.subject = root_subject.clone();
        collector.qualifications = Some(&qualifications);
        if statement_relation {
            collector.statement_relation = Some(super::statement_system_relation_site(&query)?);
        }
        collector.collect_query(&query, &CteScope::default())?;
        for additional in additional_queries {
            let additional = crate::analyzer::query_prepass::preanalyze(additional.clone())
                .map_err(SqlCompileError::Analyze)?;
            collector.collect_query(&additional, &CteScope::default())?;
        }
        for relation in additional_relations {
            collector.add_need(
                relation.clone(),
                CatalogLookupTarget::Table { mode: lookup_mode },
            )?;
        }
        let has_table_changes = collector.has_table_changes;
        let root_references = std::mem::take(&mut collector.references);
        let (needs, next_need_ordinal) = collector.finish()?;
        Ok(Self {
            query: Box::new(query),
            qualifications,
            current_catalog,
            current_database,
            lookup_mode,
            keys: needs.iter().map(CatalogFactKey::from_need).collect(),
            all_needs: needs.to_vec(),
            facts: Vec::new(),
            root_references,
            discovery: policies::Discovery::default(),
            hide_inaccessible_columns: false,
            policy_root: super::CheckContext::default(),
            view_references: HashMap::new(),
            discovered_views: HashMap::new(),
            root_local_view_shadow: true,
            root_subject,
            definition_target: None,
            discovery_round: false,
            tracking: None,
            needs,
            next_need_ordinal,
            period_semantics: None,
            has_table_changes,
            table_changes: std::sync::Arc::from([]),
        })
    }

    /// Only relations actually resolved for the executable query can drive
    /// discovery. Never ask the catalog for a candidate's extra dependencies.
    /// A persisted definition names its catalog explicitly. Once an implicit
    /// lookup resolved to a table, its exact binding is also usable under that
    /// qualified name. Never promote a local view or a historical selection.
    pub(super) fn rewrite_catalog(&self) -> Result<FactBackedCatalog, SqlCompileError> {
        let mut catalog = self.completed_catalog()?;
        catalog.policies = Default::default();
        for fact in &self.facts {
            if !matches!(fact.outcome(), CatalogRelationOutcome::Resolved(_))
                || fact.subject() != &super::CheckSubject::Statement
                || fact.selection_key().is_some()
                || !(fact.allows_local_view_shadow() || fact.is_definition_context())
            {
                continue;
            }
            let mut key = CatalogFactKey::from_fact(fact);
            let Some(entry) = catalog.entries.get(&key).cloned() else {
                continue;
            };
            key.local_view_shadow = false;
            key.definition_context = false;
            catalog.entries.entry(key).or_insert(entry);
        }
        Ok(catalog)
    }

    pub(super) fn rewrite_relations(&self) -> Vec<TableIdentity> {
        let mut seen = HashSet::new();
        self.facts
            .iter()
            // Candidate discovery is a statement-level lookup. A definer's
            // access alone cannot authorize a lookup in the caller's catalog.
            .filter(|fact| fact.subject() == &super::CheckSubject::Statement)
            .filter(|fact| matches!(fact.outcome(), CatalogRelationOutcome::Resolved(_)))
            .map(|fact| fact.relation())
            .filter(|relation| seen.insert(*relation))
            .cloned()
            .collect()
    }

    pub(super) fn allow_fresh_mv_storage(&mut self) {
        for need in self.needs.iter_mut().chain(&mut self.all_needs) {
            *need = need.clone().with_fresh_mv_storage();
        }
    }

    pub(super) fn query(&self) -> &ast::Query {
        &self.query
    }

    pub(super) fn bind_period_context(
        &mut self,
        semantics: &crate::sql_mode::SqlSemanticSettings,
        parameters: Option<&std::sync::Arc<super::SqlPreparedParameters>>,
    ) {
        for need in &mut self.needs {
            need.bind_period_context(semantics, parameters);
        }
        self.period_semantics = Some(semantics.clone());
    }

    pub(super) fn needs(&self) -> &[CatalogRelationNeed] {
        &self.needs
    }

    pub(super) const fn next_need_ordinal(&self) -> u32 {
        self.next_need_ordinal
    }

    pub(super) const fn has_table_changes(&self) -> bool {
        self.has_table_changes
    }

    #[expect(
        clippy::mutable_key_type,
        reason = "ConnectorIdentity hashes only immutable user and groups, excluding its allocation tracker"
    )]
    pub(super) fn prepare_table_changes(
        &self,
        functions: std::sync::Arc<dyn super::SqlFunctionCatalog>,
        sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
        semantics: &crate::sql_mode::SqlSemanticSettings,
        policy: novarocks_functions::ConstantValidation,
        parameters: Option<&super::SqlPreparedParameters>,
        control: &super::SqlCompileControl,
    ) -> Result<Box<[super::TableChangesNeed]>, SqlCompileError> {
        if !self.has_table_changes {
            return Ok(Box::default());
        }
        use super::table_changes::{CallSource, TableChangesPlanningInput, prepare_calls};
        let catalog = self.completed_catalog()?;
        let snapshot = super::SqlPlannerTableSnapshot::new(&catalog);
        let input = TableChangesPlanningInput {
            catalog: &snapshot,
            qualifications: &self.qualifications,
            functions,
            sealed_functions,
            semantics,
            policy,
            control,
        };
        let mut needs = prepare_calls(
            CallSource::Query(&self.query, &self.policy_root, &self.root_subject),
            self.current_catalog.as_deref(),
            &self.current_database,
            parameters,
            None,
            &input,
            self.next_need_ordinal,
        )?
        .into_vec();
        // Walk resolved references rather than discovery rounds. Two incoming
        // paths can share a catalog fact but need different argument sessions.
        let mut seen = HashSet::new();
        let mut pending =
            std::collections::VecDeque::from([(&self.root_references, self.policy_root.clone())]);
        for occurrence in &self.discovery.bindings.occurrences {
            let relation = &occurrence.request.relation;
            for expression in &occurrence.expressions {
                let subject = &expression.context;
                pending.push_back((&expression.references, subject.clone()));
                let next = u32::try_from(needs.len())
                    .ok()
                    .and_then(|offset| self.next_need_ordinal.checked_add(offset))
                    .ok_or_else(|| {
                        SqlCompileError::InvalidRequest("too many table_changes calls".into())
                    })?;
                needs.extend(prepare_calls(
                    CallSource::Policy(
                        &expression.expression,
                        relation,
                        &expression.context,
                        &expression.catalog_subject,
                    ),
                    Some(&relation.catalog),
                    &relation.namespace,
                    None,
                    None,
                    &input,
                    next,
                )?);
            }
        }
        while let Some((references, incoming)) = pending.pop_front() {
            for key in references {
                control.check()?;
                let Some(CatalogEntry::View(view)) = catalog.entries.get(&key.key) else {
                    continue;
                };
                let Some(subject) = incoming.subject.for_view(view, &catalog)? else {
                    continue;
                };
                let Some(catalog_subject) = key.key.subject.for_view(view, &catalog)? else {
                    continue;
                };
                let context = incoming.enter(subject, semantics);
                let body = (view.identity.clone(), catalog_subject.clone());
                if !seen.insert((body.clone(), context.subject.clone(), context.delegated)) {
                    continue;
                }
                if let Some(children) = self.view_references.get(&body) {
                    pending.push_back((children, context.clone()));
                }
                let Ok(query) = novarocks_sql_parser::parser::parse_query(&view.raw_sql) else {
                    continue;
                };
                let Ok(query) = crate::analyzer::query_prepass::preanalyze(query) else {
                    continue;
                };
                let next = self
                    .next_need_ordinal
                    .checked_add(u32::try_from(needs.len()).map_err(|_| {
                        SqlCompileError::InvalidRequest("too many table_changes calls".into())
                    })?)
                    .ok_or_else(|| {
                        SqlCompileError::InvalidRequest("too many table_changes calls".into())
                    })?;
                needs.extend(prepare_calls(
                    CallSource::Query(&query, &context, &catalog_subject),
                    Some(&view.default_catalog),
                    &view.default_database,
                    None,
                    Some(view),
                    &input,
                    next,
                )?);
            }
        }
        Ok(needs.into_boxed_slice())
    }

    pub(super) fn install_table_changes(
        &mut self,
        facts: Box<[super::TableChangesFact]>,
    ) -> Result<(), SqlCompileError> {
        self.next_need_ordinal = self
            .next_need_ordinal
            .checked_add(u32::try_from(facts.len()).map_err(|_| {
                SqlCompileError::InvalidRequest("too many table_changes facts".into())
            })?)
            .ok_or_else(|| {
                SqlCompileError::InvalidRequest("too many table_changes facts".into())
            })?;
        self.table_changes = std::sync::Arc::from(facts);
        Ok(())
    }

    pub(super) fn definition_database(&self) -> Result<&str, SqlCompileError> {
        if self.root_local_view_shadow {
            return Err(SqlCompileError::InvalidRequest(
                "view definition analysis requires its frozen exact catalog context".into(),
            ));
        }
        Ok(&self.current_database)
    }

    pub(super) fn with_completion_limits(
        mut self,
        limits: super::CompletionLimits,
    ) -> Result<Self, SqlCompileError> {
        let mut tracking = super::completion::CompletionTracking::new(limits);
        tracking.reserve_catalog(&self.needs, false)?;
        self.tracking = Some(tracking);
        Ok(self)
    }

    pub(super) fn with_definition_context(
        mut self,
        target: Option<TableIdentity>,
        control: &super::SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        if !self.facts.is_empty() || self.tracking.is_some() {
            return Err(SqlCompileError::InvalidRequest(
                "definition context must be frozen before catalog needs are published".into(),
            ));
        }
        let first = self
            .all_needs
            .first()
            .map_or(self.next_need_ordinal, |need| need.id().get());
        let mut collector = CatalogNeedCollector::new(
            self.current_catalog.as_deref(),
            &self.current_database,
            self.lookup_mode,
            first,
        )
        .observed(control)?;
        collector.qualifications = Some(&self.qualifications);
        collector.exact_catalog = true;
        collector.collect_query(&self.query, &CteScope::default())?;
        self.has_table_changes = collector.has_table_changes;
        self.root_references = std::mem::take(&mut collector.references);
        let (needs, next) = collector.finish()?;
        self.keys = needs.iter().map(CatalogFactKey::from_need).collect();
        self.all_needs = needs.to_vec();
        self.needs = needs;
        self.next_need_ordinal = next;
        self.root_local_view_shadow = false;
        self.definition_target = target;
        Ok(self)
    }

    pub(super) const fn is_discovery_round(&self) -> bool {
        self.discovery_round
    }

    #[expect(
        clippy::mutable_key_type,
        reason = "ConnectorIdentity hashes only immutable user and groups, excluding its allocation tracker"
    )]
    pub(super) fn accept_facts(
        &mut self,
        facts: Box<[CatalogRelationFact]>,
        control: &super::SqlCompileControl,
    ) -> Result<(), SqlCompileError> {
        control.check()?;
        if self.needs.is_empty() {
            return Err(SqlCompileError::InvalidRequest(
                "catalog continuation has no outstanding needs".into(),
            ));
        }
        let facts = if self.tracking.is_some() || self.needs[0].policy_request().is_some() {
            super::completion::CompletionTracking::validate_catalog_facts(&self.needs, facts)?
        } else {
            facts
        };
        if self.needs[0].policy_request().is_some() {
            return self.accept_policies(facts, control);
        }
        // Validate only the outstanding batch before retaining any of it.
        let batch = FactBackedCatalog::try_new(
            self.current_catalog.as_deref(),
            &self.current_database,
            self.lookup_mode,
            &self.needs,
            &facts,
        )?;
        let mut collector = CatalogNeedCollector::new(
            self.current_catalog.as_deref(),
            &self.current_database,
            self.lookup_mode,
            self.next_need_ordinal,
        )
        .observed(control)?;
        collector.keys = std::mem::take(&mut self.keys);
        for fact in facts.iter() {
            let CatalogRelationOutcome::View(view) = fact.outcome() else {
                continue;
            };
            control.check()?;
            let key = view.identity.clone();
            if let Some(previous) = self.discovered_views.get(&key) {
                if previous.version != view.version {
                    return Err(SqlCompileError::Compilation(
                        "one statement observed different versions of the same stored view".into(),
                    ));
                }
                if !same_view_version(previous, view, control)? {
                    return Err(SqlCompileError::Compilation(
                        "one stored-view version returned conflicting definition facts".into(),
                    ));
                }
            } else {
                self.discovered_views.insert(key, view.clone());
            }
            if self.definition_target.as_ref() == Some(&view.identity) {
                continue;
            }
            let Some(subject) = fact.subject().for_view(view, &batch)? else {
                continue;
            };
            // A shared INVOKER body can have different callers in the same query.
            let body = (view.identity.clone(), subject.clone());
            if self.view_references.contains_key(&body) {
                continue;
            }
            // Invalid stored syntax belongs to the actual view-reference
            // analysis boundary, where its caller span is still available.
            let Ok(query) = novarocks_sql_parser::parser::parse_query(&view.raw_sql) else {
                continue;
            };
            // Stored definitions keep their original replay boundary. Their saved
            // SQL/context has no session-depth snapshot, so discovery must agree
            // with the view analyzer's default prepass rather than the caller's
            // recursive-depth override.
            let Ok(query) = crate::analyzer::query_prepass::preanalyze(query) else {
                continue;
            };
            if let Some(qualifications) = fact.view_qualifications() {
                let candidates = quoted_metadata_catalogs_in_context(
                    &query,
                    Some(&view.default_catalog),
                    &view.default_database,
                    control,
                    true,
                    false,
                )?;
                if !qualifications
                    .entries()
                    .map(|(name, _)| name)
                    .eq(candidates.iter())
                {
                    return Err(SqlCompileError::InvalidRequest(
                        "catalog facts do not match the saved view's quoted metadata dependencies"
                            .into(),
                    ));
                }
                self.qualifications.merge(qualifications)?;
            }
            let mut child = CatalogNeedCollector::new(
                Some(&view.default_catalog),
                &view.default_database,
                self.lookup_mode,
                collector.next_need_ordinal,
            )
            .observed(control)?;
            child.exact_catalog = true;
            child.subject = subject;
            child.qualifications = Some(&self.qualifications);
            child.keys = std::mem::take(&mut collector.keys);
            // Invalid saved syntax is diagnosed by the view analyzer. The
            // same collector still captures every other legal dependency.
            child.defer_semantic_refusals = true;
            child.collect_query(&query, &CteScope::default())?;
            self.has_table_changes |= child.has_table_changes;
            self.view_references
                .insert(body, std::mem::take(&mut child.references));
            let keys = std::mem::take(&mut child.keys);
            let (needs, next) = child.finish()?;
            collector.keys = keys;
            collector.next_need_ordinal = next;
            collector.needs.extend(needs);
        }
        let keys = std::mem::take(&mut collector.keys);
        let (needs, next) = collector.finish()?;
        self.keys = keys;
        self.facts.extend(facts);
        self.discovery_round = !needs.is_empty();
        self.all_needs.extend(needs.iter().cloned());
        self.needs = needs;
        if let Some(semantics) = &self.period_semantics {
            for need in &mut self.needs {
                need.bind_period_context(semantics, None);
            }
        }
        self.next_need_ordinal = next;
        self.finish_round(0, control)
    }

    /// The first `reserved` needs were already issued and still await answers.
    fn finish_round(
        &mut self,
        reserved: usize,
        control: &super::SqlCompileControl,
    ) -> Result<(), SqlCompileError> {
        if self.needs.is_empty() {
            self.request_policies(control)?;
        }
        if let Some(tracking) = &mut self.tracking {
            tracking.reserve_catalog(&self.needs[reserved..], self.discovery_round)?;
        }
        control.check()?;
        Ok(())
    }

    pub(super) fn completed_catalog(&self) -> Result<FactBackedCatalog, SqlCompileError> {
        if !self.needs.is_empty() {
            return Err(SqlCompileError::InvalidRequest(
                "catalog dependency closure still has unanswered exact needs".into(),
            ));
        }
        let mut catalog = FactBackedCatalog::try_new(
            self.current_catalog.as_deref(),
            &self.current_database,
            self.lookup_mode,
            &self.all_needs,
            &self.facts,
        )?;
        catalog.qualifications = self.qualifications.clone();
        catalog.root_local_view_shadow = self.root_local_view_shadow;
        catalog.root_subject = self.root_subject.clone();
        catalog.definition_target = self.definition_target.clone();
        catalog.table_changes = self.table_changes.clone();
        catalog.policies = self.discovery.bindings.clone();
        Ok(catalog)
    }

    pub(super) fn fact_catalog(
        &self,
        facts: &[CatalogRelationFact],
    ) -> Result<FactBackedCatalog, SqlCompileError> {
        if !self.facts.is_empty() || self.needs.is_empty() {
            if !facts.is_empty() {
                return Err(SqlCompileError::InvalidRequest(
                    "catalog facts were supplied after the closure response was retained".into(),
                ));
            }
            return self.completed_catalog();
        }
        // Legacy one-round callers cannot silently analyze an incomplete view
        // closure. Their application owners are migrated to accept_facts.
        let mut catalog = FactBackedCatalog::try_new(
            self.current_catalog.as_deref(),
            &self.current_database,
            self.lookup_mode,
            &self.needs,
            facts,
        )?;
        catalog.qualifications = self.qualifications.clone();
        catalog.root_local_view_shadow = self.root_local_view_shadow;
        catalog.root_subject = self.root_subject.clone();
        catalog.definition_target = self.definition_target.clone();
        if facts
            .iter()
            .any(|fact| matches!(fact.outcome(), CatalogRelationOutcome::View(_)))
        {
            return Err(SqlCompileError::InvalidRequest(
                "stored-view facts require the catalog dependency closure protocol".into(),
            ));
        }
        Ok(catalog)
    }
}

fn same_view_version(
    left: &crate::catalog::SqlViewDefinition,
    right: &crate::catalog::SqlViewDefinition,
    control: &super::SqlCompileControl,
) -> Result<bool, SqlCompileError> {
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    work.flush()?;
    if left.execution_mode != right.execution_mode
        || left.origin != right.origin
        || left.dialect != right.dialect
        || left.raw_sql != right.raw_sql
        || left.default_catalog != right.default_catalog
        || left.default_database != right.default_database
        || left.columns.len() != right.columns.len()
    {
        return Ok(false);
    }
    for (left, right) in left.columns.iter().zip(right.columns.iter()) {
        work.step()?;
        if left.name != right.name {
            return Ok(false);
        }
        let equal = left
            .value_type
            .exactly_equals_observed::<novarocks_functions::FunctionBindingError>(
                &right.value_type,
                || {
                    work.step()
                        .map_err(novarocks_functions::FunctionBindingError::from)
                },
            )?;
        if !equal {
            return Ok(false);
        }
    }
    work.finish()?;
    Ok(true)
}

#[derive(Clone, Default)]
struct CteScope {
    visible: HashSet<String>,
    pending: HashSet<String>,
}

struct CatalogNeedCollector<'a> {
    current_catalog: Option<&'a str>,
    current_database: &'a str,
    lookup_mode: TableLookupMode,
    exact_catalog: bool,
    subject: super::CheckSubject,
    defer_semantic_refusals: bool,
    work: Option<novarocks_scalar_types::CompileCheckpoints<'a>>,
    next_need_ordinal: u32,
    keys: HashSet<CatalogFactKey>,
    needs: Vec<CatalogRelationNeed>,
    references: Vec<Reference>,
    qualification_requests: Option<BTreeSet<CatalogName>>,
    qualifications: Option<&'a CatalogQualifications>,
    statement_relation: Option<&'a ast::Table>,
    has_table_changes: bool,
}

impl<'a> CatalogNeedCollector<'a> {
    fn new(
        current_catalog: Option<&'a str>,
        current_database: &'a str,
        lookup_mode: TableLookupMode,
        first_need_ordinal: u32,
    ) -> Self {
        Self {
            current_catalog,
            current_database,
            lookup_mode,
            exact_catalog: false,
            subject: super::CheckSubject::Statement,
            defer_semantic_refusals: false,
            work: None,
            next_need_ordinal: first_need_ordinal,
            keys: HashSet::new(),
            needs: Vec::new(),
            references: Vec::new(),
            qualification_requests: None,
            qualifications: None,
            statement_relation: None,
            has_table_changes: false,
        }
    }

    fn observed(mut self, control: &'a super::SqlCompileControl) -> Result<Self, SqlCompileError> {
        self.work = Some(novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            novarocks_scalar_types::CompilePhase::Validate,
        )?);
        Ok(self)
    }
    fn step(&mut self) -> Result<(), SqlCompileError> {
        if let Some(work) = &mut self.work {
            work.step()?;
        }
        Ok(())
    }
    fn finish(self) -> Result<(Box<[CatalogRelationNeed]>, u32), SqlCompileError> {
        if let Some(work) = self.work {
            work.finish()?;
        }
        Ok((self.needs.into_boxed_slice(), self.next_need_ordinal))
    }

    fn collect_query(
        &mut self,
        query: &ast::Query,
        outer_scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        self.step()?;
        for property in &query.session_properties {
            self.collect_expr(&property.value, outer_scope)?;
        }
        let mut body_scope = outer_scope.clone();
        if let Some(with) = &query.with {
            let local_names = with
                .ctes
                .iter()
                .map(|cte| cte.name.value.to_ascii_lowercase())
                .collect::<Vec<_>>();
            for name in &local_names {
                body_scope.pending.insert(name.clone());
            }
            for cte in &with.ctes {
                let name = cte.name.value.to_ascii_lowercase();
                body_scope.pending.remove(&name);
                if with.recursive && crate::analyzer::query_prepass::is_recursive_cte(cte)? {
                    // Shape admission already rejected a self-reference in the
                    // anchor. An unqualified reference in a step is local.
                    body_scope.visible.insert(name.clone());
                }
                self.collect_query(&cte.query, &body_scope)?;
                body_scope.visible.insert(name);
            }
        }

        self.collect_set_expr(&query.body, &body_scope)?;
        self.collect_modifiers(&query.modifiers, &body_scope)?;
        Ok(())
    }

    fn collect_modifiers(
        &mut self,
        modifiers: &ast::QueryModifiers,
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        for order in modifiers.order_by.iter().flat_map(|order| &order.items) {
            self.collect_expr(&order.sort_key, scope)?;
        }
        if let Some(ast::QueryLimit::Limit(limit)) = &modifiers.limit {
            self.collect_expr(&limit.row_count, scope)?;
        }
        if let Some(offset) = &modifiers.offset {
            self.collect_expr(&offset.row_count, scope)?;
        }
        if let Some(ast::QueryLimit::FetchFirst(fetch)) = &modifiers.limit
            && let Some(row_count) = &fetch.row_count
        {
            self.collect_expr(row_count, scope)?;
        }
        Ok(())
    }

    fn collect_set_expr(
        &mut self,
        expression: &ast::SetExpr,
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        self.step()?;
        match expression {
            ast::SetExpr::Select(select) => self.collect_select(select, scope),
            ast::SetExpr::Values(values) => {
                for row in &values.rows {
                    self.collect_expr(row, scope)?;
                }
                Ok(())
            }
            ast::SetExpr::Query(query) => self.collect_query(&query.query, scope),
            ast::SetExpr::Table(table) => self.collect_table_node(table, scope),
            ast::SetExpr::SetOperation(operation) => {
                for input in &operation.inputs {
                    self.collect_set_expr(input, scope)?;
                }
                Ok(())
            }
        }
    }

    fn collect_select(
        &mut self,
        select: &ast::Select,
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        self.step()?;
        for item in &select.projection {
            match item {
                ast::SelectItem::SingleColumn(column) => {
                    self.collect_expr(&column.expression, scope)?
                }
                ast::SelectItem::AllColumns(columns) => {
                    if let Some(target) = &columns.target {
                        self.collect_expr(target, scope)?;
                    }
                }
            }
        }
        if let Some(relation) = &select.from {
            self.collect_relation(relation, scope)?;
        }
        if let Some(selection) = &select.selection {
            self.collect_expr(selection, scope)?;
        }
        self.collect_group_by(&select.group_by, scope)?;
        if let Some(having) = &select.having {
            self.collect_expr(having, scope)?;
        }
        for window in &select.windows {
            self.collect_window_spec(&window.specification, scope)?;
        }
        self.collect_modifiers(&select.modifiers, scope)?;
        Ok(())
    }

    fn collect_group_by(
        &mut self,
        group_by: &Option<ast::GroupBy>,
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        let Some(group_by) = group_by else {
            return Ok(());
        };
        for element in &group_by.elements {
            match element {
                ast::GroupingElement::Simple(simple) => {
                    for expression in &simple.columns {
                        self.collect_expr(expression, scope)?;
                    }
                }
                ast::GroupingElement::Sets(sets) => {
                    for group in &sets.sets {
                        for expression in group {
                            self.collect_expr(expression, scope)?;
                        }
                    }
                }
                ast::GroupingElement::Auto(_) => {}
            }
        }
        Ok(())
    }

    fn collect_window_spec(
        &mut self,
        window: &ast::WindowSpecification,
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        for expression in &window.partition_by {
            self.collect_expr(expression, scope)?;
        }
        for order in window.order_by.iter().flat_map(|order| &order.items) {
            self.collect_expr(&order.sort_key, scope)?;
        }
        if let Some(frame) = &window.window_frame {
            self.collect_window_bound(&frame.start_bound, scope)?;
            if let Some(end) = &frame.end_bound {
                self.collect_window_bound(end, scope)?;
            }
        }
        Ok(())
    }

    fn collect_window_bound(
        &mut self,
        bound: &ast::WindowFrameBound,
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        match bound {
            ast::WindowFrameBound::CurrentRow(_) => Ok(()),
            ast::WindowFrameBound::Preceding(expression, _)
            | ast::WindowFrameBound::Following(expression, _) => {
                if let Some(expression) = expression {
                    self.collect_expr(expression, scope)?;
                }
                Ok(())
            }
        }
    }

    #[recursive::recursive]
    fn collect_json_table_columns(
        &mut self,
        columns: &[ast::JsonTableColumn],
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        for column in columns {
            match column {
                ast::JsonTableColumn::Value(column) => {
                    for default in [&column.empty_default, &column.error_default]
                        .into_iter()
                        .flatten()
                    {
                        self.collect_expr(default, scope)?;
                    }
                }
                ast::JsonTableColumn::Nested(nested) => {
                    self.collect_json_table_columns(&nested.columns, scope)?;
                }
                ast::JsonTableColumn::Ordinality(_) | ast::JsonTableColumn::Query(_) => {}
            }
        }
        Ok(())
    }

    #[recursive::recursive]
    fn collect_relation(
        &mut self,
        relation: &ast::Relation,
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        self.step()?;
        match relation {
            ast::Relation::Aliased(node) => self.collect_relation(&node.relation, scope),
            ast::Relation::Sampled(node) => {
                self.collect_expr(&node.sample_percentage, scope)?;
                self.collect_relation(&node.relation, scope)
            }
            ast::Relation::Join(node) => {
                self.collect_relation(&node.left, scope)?;
                self.collect_relation(&node.right, scope)?;
                if let Some(ast::JoinCriteria::On(on)) = &node.criteria {
                    self.collect_expr(&on.expression, scope)?;
                }
                Ok(())
            }
            ast::Relation::Table(node) => self.collect_table_node(node, scope),
            ast::Relation::TableSubquery(node) => self.collect_query(&node.query, scope),
            ast::Relation::Lateral(node) => self.collect_query(&node.query, scope),
            ast::Relation::TableFunction(invocation) => {
                if super::table_changes::is_catalog_function(&invocation.name) {
                    self.has_table_changes = true;
                    if let Some(catalogs) = &mut self.qualification_requests
                        && let Some(catalog) = super::table_changes::catalog_candidate(
                            &invocation.name,
                            self.current_catalog,
                        )
                    {
                        catalogs.insert(catalog);
                    }
                    // Its scalar arguments are prepared only after the owning
                    // catalog resolves the function. They have no row sources.
                    return Ok(());
                }
                if let Some(entry) =
                    crate::analyzer::table_expansion::Expansion::lookup(&invocation.name)?
                {
                    if let Some(input) = entry.input_relation(invocation) {
                        self.collect_relation(input, scope)?;
                    }
                    return Ok(());
                }
                self.collect_typed_internal_table_function_need(invocation)?;
                for argument in &invocation.arguments {
                    match &argument.value {
                        ast::TableFunctionArgumentValue::Expression(expr) => {
                            self.collect_expr(expr, scope)?
                        }
                        ast::TableFunctionArgumentValue::Table(_)
                        | ast::TableFunctionArgumentValue::Descriptor(_) => {
                            return Err(
                                crate::analyze_error::AnalyzeError::unsupported_expression(
                                    "table and descriptor function arguments are not supported",
                                    argument.span,
                                )
                                .into(),
                            );
                        }
                    }
                }
                Ok(())
            }
            ast::Relation::Unnest(node) => {
                for expression in &node.expressions {
                    self.collect_expr(expression, scope)?;
                }
                Ok(())
            }
            ast::Relation::JsonTable(node) => {
                let invocation = &node.path_invocation;
                self.collect_expr(&invocation.input_expression, scope)?;
                for parameter in &invocation.path_parameters {
                    self.collect_expr(&parameter.parameter, scope)?;
                }
                self.collect_json_table_columns(&node.columns, scope)
            }
            ast::Relation::Pivot(node) => {
                self.collect_relation(&node.input, scope)?;
                for expression in &node.pivot_columns {
                    self.collect_expr(expression, scope)?;
                }
                for value in node.value_groups.iter().flat_map(|group| &group.values) {
                    self.collect_expr(value, scope)?;
                }
                self.collect_group_by(&node.group_by, scope)?;
                for aggregation in &node.aggregations {
                    self.collect_expr(&aggregation.expression, scope)?;
                }
                Ok(())
            }
            ast::Relation::PatternRecognition(node) => {
                self.collect_relation(&node.input, scope)?;
                let keys = node.order_by.iter().flat_map(|order| &order.items);
                for expression in node
                    .partition_by
                    .iter()
                    .chain(keys.map(|key| &key.sort_key))
                    .chain(node.variable_definitions.iter().map(|it| &it.expression))
                    .chain(node.measures.iter().map(|measure| &measure.expression))
                {
                    self.collect_expr(expression, scope)?;
                }
                Ok(())
            }
            ast::Relation::Nearest(node) => {
                self.collect_relation(&node.relation, scope)?;
                if let Some(predicate) = &node.where_clause {
                    self.collect_expr(predicate, scope)?;
                }
                self.collect_expr(&node.match_expression, scope)
            }
        }
    }

    fn collect_table_node(
        &mut self,
        node: &ast::Table,
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        if self
            .statement_relation
            .is_some_and(|table| std::ptr::eq(table, node))
        {
            return Ok(());
        }
        let name = &node.name;
        let version = node.query_period.as_ref();
        if node.branch.is_some() {
            return Err(crate::analyze_error::AnalyzeError::unsupported_query_shape(
                "table branches in FROM are not supported",
                node.span,
            )
            .into());
        }
        let view = crate::analyzer::TableNameView::new(name);
        let metadata = view.metadata;
        if metadata.is_none() && name.parts.len() == 1 {
            let name = name.parts[0].value.to_ascii_lowercase();
            if scope.pending.contains(&name) {
                if self.defer_semantic_refusals {
                    return Ok(());
                }
                return Err(SqlCompileError::Compilation(format!(
                    "forward CTE reference is not supported: {name}"
                )));
            }
            if scope.visible.contains(&name) {
                self.collect_table_decorations(version, scope)?;
                return Ok(());
            }
        }
        let discovery = if self.qualification_requests.is_some()
            && name
                .parts
                .last()
                .is_some_and(|part| part.value.eq_ignore_ascii_case("iceberg_tables"))
        {
            self.resolve_name_parts(view.parts())
                .ok()
                .filter(|r| r.namespace == "system" && r.table == "iceberg_tables")
                .and_then(|r| CatalogName::try_from_canonical(&r.catalog).ok())
        } else {
            None
        };
        if let Some(catalogs) = &mut self.qualification_requests {
            catalogs.extend(discovery);
            if let Some(instance) = super::quoted_metadata_catalog_candidate(
                name,
                self.current_catalog,
                self.current_database,
            ) {
                catalogs.insert(instance);
            }
            return self.collect_table_decorations(version, scope);
        }
        if let Some(qualified) = self.qualifications.and_then(|catalogs| {
            catalogs.classify(name, self.current_catalog, self.current_database)
        }) {
            if let Some(version) = version {
                if self.defer_semantic_refusals {
                    return self.collect_table_decorations(Some(version), scope);
                }
                return Err(crate::analyze_error::AnalyzeError::unsupported_query_shape(
                    "time travel is not supported on metadata relations",
                    version.span,
                )
                .into());
            }
            return self.add_need_qualified(
                qualified.relation,
                CatalogLookupTarget::IcebergMetadata {
                    kind: qualified.kind.connector_kind(),
                },
                false,
                None,
                Some(qualified.binding.clone()),
                Some((
                    name.span,
                    qualified.kind == SqlMetadataTableKind::Partitions,
                )),
            );
        }
        let deferred = self.qualifications.and_then(|catalogs| {
            catalogs.deferred_name(name, self.current_catalog, self.current_database)
        });
        let relation = match deferred
            .map(Ok)
            .unwrap_or_else(|| self.resolve_name_parts(view.parts()))
        {
            Ok(relation) => relation,
            Err(SqlCompileError::Compilation(_)) if self.defer_semantic_refusals => {
                return self.collect_table_decorations(version, scope);
            }
            Err(error) => return Err(error),
        };
        let system_table = is_system_relation(
            self.qualifications,
            &relation.catalog,
            &relation.namespace,
            &relation.table,
        );
        if system_table && (version.is_some() || metadata.is_some()) {
            if self.defer_semantic_refusals {
                return self.collect_table_decorations(version, scope);
            }
            return Err(crate::analyze_error::AnalyzeError::unsupported_query_shape(
                "system tables do not support time travel or metadata suffixes",
                name.span,
            )
            .into());
        }
        let target = match metadata {
            Some(metadata) => {
                let kind = match SqlMetadataTableKind::parse(metadata.value) {
                    Ok(kind) => kind,
                    Err(_) if self.defer_semantic_refusals => {
                        return self.collect_table_decorations(version, scope);
                    }
                    Err(error) => return Err(SqlCompileError::Compilation(error)),
                };
                // The analyzer expands the partitions view over this exact
                // Files fact; it must not request a connector Partitions read.
                CatalogLookupTarget::IcebergMetadata {
                    kind: kind.connector_kind(),
                }
            }
            None if system_table => CatalogLookupTarget::SystemTable,
            None => CatalogLookupTarget::Table {
                mode: self.lookup_mode,
            },
        };
        let selection = match version {
            Some(version) if metadata.is_some() => {
                if self.defer_semantic_refusals {
                    return self.collect_table_decorations(Some(version), scope);
                }
                return Err(crate::analyze_error::AnalyzeError::unsupported_query_shape(
                    "time travel is not supported on metadata relations",
                    version.span,
                )
                .into());
            }
            Some(version) => {
                match CatalogTableSelection::try_new(version.clone(), self.current_database) {
                    Ok(selection) => Some(selection),
                    Err(_) if self.defer_semantic_refusals => {
                        return self.collect_table_decorations(Some(version), scope);
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            None => None,
        };
        self.add_need_qualified(
            relation,
            target,
            !system_table
                && !self.exact_catalog
                && metadata.is_none()
                && version.is_none()
                && name.parts.len() < 3,
            selection,
            None,
            Some((
                name.span,
                metadata.is_some_and(|m| m.value.eq_ignore_ascii_case("partitions")),
            )),
        )?;
        self.collect_table_decorations(version, scope)
    }

    fn collect_table_decorations(
        &mut self,
        version: Option<&ast::QueryPeriod>,
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        if let Some(version) = version {
            if let Some(start) = &version.start {
                self.collect_expr(start, scope)?;
            }
            if let Some(end) = &version.end {
                self.collect_expr(end, scope)?;
            }
        }
        Ok(())
    }

    fn collect_expr(
        &mut self,
        expression: &ast::Expr,
        scope: &CteScope,
    ) -> Result<(), SqlCompileError> {
        let mut visitor = ExpressionQueryCollector {
            collector: self,
            scope,
            error: None,
        };
        visitor.visit_expr(expression);
        match visitor.error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn collect_internal_table_identity(&mut self, identity: &str) -> Result<(), SqlCompileError> {
        let parts = identity
            .split('.')
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        let relation = match resolve_catalog_table_name(
            &parts,
            Some(novarocks_catalog_types::naming::DEFAULT_CATALOG),
            self.current_database,
        ) {
            Ok(relation) => relation,
            Err(_) if self.defer_semantic_refusals => return Ok(()),
            Err(error) => return Err(SqlCompileError::Compilation(error)),
        };
        self.add_need(
            relation,
            CatalogLookupTarget::Table {
                mode: self.lookup_mode,
            },
        )
    }

    fn collect_typed_internal_table_function_need(
        &mut self,
        invocation: &ast::TableFunctionInvocation,
    ) -> Result<(), SqlCompileError> {
        let Some(name) = invocation.name.parts.last() else {
            return Ok(());
        };
        if !name.value.eq_ignore_ascii_case("__nr_ivm_delta")
            || !invocation.copartitioning.is_empty()
            || invocation
                .arguments
                .iter()
                .any(|argument| argument.name.is_some())
        {
            return Ok(());
        }
        let Some(ast::TableFunctionArgument {
            value:
                ast::TableFunctionArgumentValue::Expression(ast::Expr::Literal(ast::Literal {
                    kind: ast::LiteralKind::String(identity),
                    ..
                })),
            ..
        }) = invocation.arguments.first()
        else {
            return Ok(());
        };
        self.collect_internal_table_identity(identity)
    }

    fn resolve_name_parts<'n>(
        &self,
        parts: impl Iterator<Item = &'n str>,
    ) -> Result<TableIdentity, SqlCompileError> {
        let parts = parts.map(str::to_owned).collect::<Vec<_>>();
        // A name with no catalog of its own is in the session's current
        // catalog, or in the default one when the session has set none.
        // Whether the table is there is what the lookup answers; a name that
        // resolves to nothing is an unknown table, not a malformed name.
        resolve_catalog_table_name(
            &parts,
            Some(
                self.current_catalog
                    .unwrap_or(novarocks_catalog_types::naming::DEFAULT_CATALOG),
            ),
            self.current_database,
        )
        .map_err(SqlCompileError::Compilation)
    }

    fn add_need(
        &mut self,
        relation: TableIdentity,
        target: CatalogLookupTarget,
    ) -> Result<(), SqlCompileError> {
        self.add_need_qualified(relation, target, false, None, None, None)
    }

    fn add_need_qualified(
        &mut self,
        relation: TableIdentity,
        target: CatalogLookupTarget,
        local_view_shadow: bool,
        selection: Option<CatalogTableSelection>,
        binding: Option<LocalConnectorBindingKey>,
        site: Option<(novarocks_sql_parser::Span, bool)>,
    ) -> Result<(), SqlCompileError> {
        self.step()?;
        if self.qualification_requests.is_some() {
            return Ok(());
        }
        let mut key = CatalogFactKey::new(relation.clone(), target);
        key.subject = self.subject.clone();
        key.local_view_shadow = local_view_shadow;
        key.definition_context =
            self.exact_catalog && matches!(target, CatalogLookupTarget::Table { .. });
        key.selection = selection
            .as_ref()
            .map(|selection| selection.request.clone());
        key.quoted_metadata_binding = binding.clone();
        // Keep the exact lookup, including local shadowing, even when another
        // view already requested this same catalog fact.
        if let Some((span, partitions)) = site {
            self.references.push(Reference {
                key: key.clone(),
                span,
                partitions,
            });
        }
        if !self.keys.insert(key) {
            return Ok(());
        }
        let id = CompileNeedId::new(self.next_need_ordinal);
        self.next_need_ordinal = self.next_need_ordinal.checked_add(1).ok_or_else(|| {
            SqlCompileError::InvalidRequest("catalog completion need identity overflow".to_string())
        })?;
        let need = CatalogRelationNeed::try_new(id, relation, target)
            .map_err(|error| SqlCompileError::InvalidRequest(error.to_string()))?
            .with_subject(self.subject.clone())
            .with_selection(selection)
            .with_quoted_metadata_binding(binding);
        let need = if self.exact_catalog {
            need.in_definition_context()
        } else {
            need
        };
        self.needs.push(if local_view_shadow {
            need.with_local_view_shadow()
        } else {
            need
        });
        Ok(())
    }
}

/// Find the catalog observations needed before ordinary dependency discovery.
/// The original dependency collector owns scope and diagnostic sequencing.
pub fn quoted_metadata_catalogs(
    query: &ast::Query,
    current_catalog: Option<&str>,
    current_database: &str,
    control: &super::SqlCompileControl,
) -> Result<Vec<CatalogName>, SqlCompileError> {
    quoted_metadata_catalogs_in_context(
        query,
        current_catalog,
        current_database,
        control,
        false,
        false,
    )
}

pub(super) fn quoted_metadata_catalogs_with_statement_relation(
    query: &ast::Query,
    current_catalog: Option<&str>,
    current_database: &str,
    control: &super::SqlCompileControl,
) -> Result<Vec<CatalogName>, SqlCompileError> {
    quoted_metadata_catalogs_in_context(
        query,
        current_catalog,
        current_database,
        control,
        false,
        true,
    )
}

pub fn quoted_metadata_catalogs_for_view(
    definition: &crate::catalog::SqlViewDefinition,
    control: &super::SqlCompileControl,
) -> Result<Vec<CatalogName>, SqlCompileError> {
    let Ok(query) = novarocks_sql_parser::parser::parse_query(&definition.raw_sql) else {
        return Ok(Vec::new());
    };
    let Ok(query) = crate::analyzer::query_prepass::preanalyze(query) else {
        return Ok(Vec::new());
    };
    quoted_metadata_catalogs_in_context(
        &query,
        Some(&definition.default_catalog),
        &definition.default_database,
        control,
        true,
        false,
    )
}

fn quoted_metadata_catalogs_in_context(
    query: &ast::Query,
    current_catalog: Option<&str>,
    current_database: &str,
    control: &super::SqlCompileControl,
    saved_definition: bool,
    statement_relation: bool,
) -> Result<Vec<CatalogName>, SqlCompileError> {
    let mut collector = CatalogNeedCollector::new(
        current_catalog,
        current_database,
        TableLookupMode::SchemaOnly,
        0,
    )
    .observed(control)?;
    collector.defer_semantic_refusals = saved_definition;
    collector.exact_catalog = saved_definition;
    collector.qualification_requests = Some(BTreeSet::new());
    if statement_relation {
        collector.statement_relation = Some(super::statement_system_relation_site(query)?);
    }
    match collector.collect_query(query, &CteScope::default()) {
        Ok(()) | Err(SqlCompileError::Analyze(_) | SqlCompileError::Compilation(_)) => {}
        Err(error) => return Err(error),
    }
    let catalogs = collector
        .qualification_requests
        .take()
        .expect("qualification discovery");
    collector.finish()?;
    Ok(catalogs.into_iter().collect())
}

struct ExpressionQueryCollector<'collector, 'scope, 'context> {
    collector: &'collector mut CatalogNeedCollector<'context>,
    scope: &'scope CteScope,
    error: Option<SqlCompileError>,
}

/// Keep an ordinary table named system.iceberg_tables accessible in other catalogs.
fn is_system_relation(
    qualifications: Option<&CatalogQualifications>,
    catalog: &str,
    schema: &str,
    table: &str,
) -> bool {
    if crate::system_table::is_system_table_name(catalog, schema) {
        return true;
    }
    if schema != "system" || table != "iceberg_tables" {
        return false;
    }
    let Ok(name) = CatalogName::try_from_canonical(catalog) else {
        return false;
    };
    matches!(
        qualifications.and_then(|facts| facts.observation(&name)),
        Some(super::CatalogQualification::Ready { connector, .. }) if connector.as_str() == "iceberg"
    )
}

fn bucket_catalog(name: &ast::ObjectName, default: Option<&str>) -> Option<CatalogName> {
    let (catalog, schema, function) = match name.parts.as_slice() {
        [schema, function] => (default?, schema, function),
        [catalog, schema, function] => (catalog.value.as_str(), schema, function),
        _ => return None,
    };
    if !schema.value.eq_ignore_ascii_case("system")
        || !function.value.eq_ignore_ascii_case("bucket")
    {
        return None;
    }
    CatalogName::try_from_canonical(&catalog.to_lowercase()).ok()
}

impl Visit for ExpressionQueryCollector<'_, '_, '_> {
    fn visit_expr(&mut self, expression: &ast::Expr) {
        if self.error.is_some() {
            return;
        }
        if let Err(error) = self.collector.step() {
            self.error = Some(error);
            return;
        }
        if let Some(catalogs) = &mut self.collector.qualification_requests
            && let ast::Expr::FunctionCall(call) = expression
            && let Some(name) = bucket_catalog(&call.name, self.collector.current_catalog)
        {
            catalogs.insert(name);
        }
        ast::walk_expr(self, expression);
    }

    fn visit_query(&mut self, query: &ast::Query) {
        if self.error.is_none()
            && let Err(error) = self.collector.collect_query(query, self.scope)
        {
            self.error = Some(error);
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct CatalogFactKey {
    relation: TableIdentity,
    target: CatalogTargetKey,
    local_view_shadow: bool,
    definition_context: bool,
    subject: super::CheckSubject,
    selection: Option<PeriodKey>,
    quoted_metadata_binding: Option<LocalConnectorBindingKey>,
}

impl CatalogFactKey {
    fn from_need(need: &CatalogRelationNeed) -> Self {
        let mut key = Self::new(need.relation().clone(), need.target());
        key.local_view_shadow = need.allows_local_view_shadow();
        key.subject = need.subject().clone();
        key.definition_context = need.is_definition_context();
        key.selection = need.period_key();
        key.quoted_metadata_binding = need.quoted_metadata_binding().cloned();
        key
    }
    fn from_fact(fact: &CatalogRelationFact) -> Self {
        if let Some(origin) = &fact.origin {
            return Self::from_need(origin);
        }
        let mut key = Self::new(fact.relation().clone(), fact.target());
        key.local_view_shadow = fact.allows_local_view_shadow();
        key.subject = fact.subject().clone();
        key.definition_context = fact.is_definition_context();
        key.selection = fact.period_key();
        key.quoted_metadata_binding = fact.quoted_metadata_binding().cloned();
        key
    }

    fn new(relation: TableIdentity, target: CatalogLookupTarget) -> Self {
        Self {
            relation,
            target: CatalogTargetKey::from(target),
            local_view_shadow: false,
            definition_context: false,
            subject: super::CheckSubject::Statement,
            selection: None,
            quoted_metadata_binding: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum CatalogTargetKey {
    SystemTable,
    TableSchemaOnly,
    TableExplainStats,
    IcebergMetadata(SqlMetadataTableKind),
}

impl From<CatalogLookupTarget> for CatalogTargetKey {
    fn from(value: CatalogLookupTarget) -> Self {
        match value {
            CatalogLookupTarget::SystemTable => Self::SystemTable,
            CatalogLookupTarget::Table {
                mode: TableLookupMode::SchemaOnly,
            } => Self::TableSchemaOnly,
            CatalogLookupTarget::Table {
                mode: TableLookupMode::ExplainStats,
            } => Self::TableExplainStats,
            CatalogLookupTarget::IcebergMetadata { kind } => Self::IcebergMetadata(kind),
        }
    }
}

#[derive(Clone)]
enum CatalogEntry {
    SystemTable(
        Result<
            std::sync::Arc<crate::system_table::SystemTableDeclaration>,
            crate::system_table::SystemTableLookupError,
        >,
    ),
    Resolved(Box<ResolvedAnalyzerTable>),
    View(std::sync::Arc<crate::catalog::SqlViewDefinition>),
    Missing {
        kind: CatalogRelationMissingKind,
        reason: Box<str>,
    },
    SelectionRefused(Box<crate::analyze_error::AnalyzeError>),
}

/// Analyzer catalog backed solely by one exact completion answer batch.
#[derive(Clone)]
pub(super) struct FactBackedCatalog {
    current_catalog: Option<Box<str>>,
    current_database: Box<str>,
    lookup_mode: TableLookupMode,
    root_local_view_shadow: bool,
    root_subject: super::CheckSubject,
    definition_target: Option<TableIdentity>,
    entries: HashMap<CatalogFactKey, CatalogEntry>,
    pub(super) policies: std::sync::Arc<policies::PolicyBindings>,
    owners: HashMap<std::sync::Arc<str>, novarocks_access_control::AccessSubject>,
    qualifications: CatalogQualifications,
    table_changes: std::sync::Arc<[super::TableChangesFact]>,
}

impl CatalogCompletionState {
    pub(super) fn policy_sites(&self) -> Vec<(TableIdentity, novarocks_sql_parser::Span)> {
        self.root_references
            .iter()
            .map(|r| (r.key.relation.clone(), r.span))
            .collect()
    }
}

impl FactBackedCatalog {
    fn quoted_metadata(
        &self,
        subject: Option<&super::CheckSubject>,
        name: &ast::ObjectName,
        catalog: Option<&str>,
        database: &str,
    ) -> Option<crate::catalog::QuotedMetadataTable> {
        let Some(found) = self.qualifications.classify(
            name,
            catalog.or(self.current_catalog.as_deref()),
            database,
        ) else {
            // Deferred names were collected as whole table names. A literal
            // dollar sign in an ordinary HMS name never grants metadata access.
            let relation = self.qualifications.deferred_name(
                name,
                catalog.or(self.current_catalog.as_deref()),
                database,
            )?;
            let kind = SqlMetadataTableKind::parse(relation.table.split_once('$')?.1).ok()?;
            let mut key = CatalogFactKey::new(
                relation,
                CatalogLookupTarget::Table {
                    mode: self.lookup_mode,
                },
            );
            key.subject = self.lookup_subject(subject);
            key.definition_context = subject.is_some() || !self.root_local_view_shadow;
            key.local_view_shadow = !key.definition_context && name.parts.len() < 3;
            let CatalogEntry::Resolved(table) = self.entries.get(&key)? else {
                return None;
            };
            let ScanSource::Sql(source) = &table.planner.source;
            if !matches!(source.kind, SqlScanKind::Metadata { kind: actual, .. } if actual == kind.connector_kind())
            {
                return None;
            }
            return Some(crate::catalog::QuotedMetadataTable {
                relation: table.catalog.identity.clone(),
                kind,
                resolved: Ok(table.as_ref().clone()),
            });
        };
        let mut key = CatalogFactKey::new(
            found.relation.clone(),
            CatalogLookupTarget::IcebergMetadata {
                kind: found.kind.connector_kind(),
            },
        );
        key.subject = self.lookup_subject(subject);
        key.quoted_metadata_binding = Some(found.binding.clone());
        let resolved = match self.entries.get(&key) {
            Some(CatalogEntry::Resolved(table)) => Ok(table.as_ref().clone()),
            Some(CatalogEntry::Missing { reason, .. }) => Err(reason.to_string()),
            _ => Err(format!(
                "metadata facts missing for `{}`",
                found.authored.value
            )),
        };
        Some(crate::catalog::QuotedMetadataTable {
            relation: found.relation,
            kind: found.kind,
            resolved,
        })
    }

    /// Preserve analyzed schemas, selectors and policy sites while switching
    /// the execution copy to the prepared snapshots of its original bindings.
    pub(super) fn bind_mv_definition_reads(
        &mut self,
        reads: &std::collections::BTreeMap<
            crate::binding::SqlTableBindingId,
            (crate::binding::SqlTableBindingId, i64),
        >,
    ) {
        for entry in self.entries.values_mut() {
            let CatalogEntry::Resolved(table) = entry else {
                continue;
            };
            let ScanSource::Sql(source) = &mut table.planner.source;
            if let Some(&(binding, snapshot)) = reads.get(&source.binding) {
                source.binding = binding;
                source.kind = SqlScanKind::FrozenInputSet {
                    version: crate::planner::table::SqlTableVersionSelector::Snapshot(snapshot),
                };
            }
        }
    }

    pub(super) fn use_mv_storage(
        &mut self,
        identity: &TableIdentity,
        subject: &super::CheckSubject,
        table: &ResolvedAnalyzerTable,
    ) {
        for (key, entry) in &mut self.entries {
            if &key.subject == subject
                && let CatalogEntry::View(view) = entry
                && view.materialized
                && &view.identity == identity
            {
                *entry = CatalogEntry::Resolved(Box::new(table.clone()));
            }
        }
    }

    pub(super) fn in_stored_definition(
        &mut self,
        catalog: &str,
        database: &str,
        subject: &super::CheckSubject,
    ) {
        self.root_subject = subject.clone();
        self.current_catalog = Some(catalog.into());
        self.current_database = database.into();
        self.root_local_view_shadow = false;
        self.policies = Default::default();
    }

    pub(super) fn inherit_policies(
        &mut self,
        from: &Self,
        sites: &[(TableIdentity, novarocks_sql_parser::Span)],
    ) -> Result<(), SqlCompileError> {
        if !from.policies.applied() {
            return Ok(());
        }
        self.qualifications.merge(&from.qualifications)?;
        self.owners.extend(from.owners.clone());
        for (key, entry) in &from.entries {
            self.entries
                .entry(key.clone())
                .or_insert_with(|| entry.clone());
        }
        self.table_changes = from.table_changes.clone();
        let mut bindings = from.policies.as_ref().clone();
        // Generated full and append queries have their own parser offsets.
        // Rebind only outer uses. Nested definitions retain their own syntax.
        let mut positions = HashMap::<TableIdentity, std::collections::VecDeque<_>>::new();
        for (relation, span) in sites {
            positions
                .entry(relation.clone())
                .or_default()
                .push_back(*span);
        }
        for occurrence in &mut bindings.occurrences {
            let request = &mut occurrence.request;
            if request.parent == policies::PolicyParent::Root
                && let Some(span) = positions
                    .get_mut(&request.relation)
                    .and_then(|queue| queue.pop_front())
            {
                request.span = span;
            }
        }
        self.policies = std::sync::Arc::new(bindings);
        Ok(())
    }

    #[expect(
        clippy::mutable_key_type,
        reason = "ConnectorIdentity hashes only immutable user and groups, excluding its allocation tracker"
    )]
    fn try_new(
        current_catalog: Option<&str>,
        current_database: &str,
        lookup_mode: TableLookupMode,
        needs: &[CatalogRelationNeed],
        facts: &[CatalogRelationFact],
    ) -> Result<Self, SqlCompileError> {
        let needs_by_id = needs
            .iter()
            .map(|need| (need.id(), need))
            .collect::<HashMap<_, _>>();
        let mut entries = HashMap::with_capacity(facts.len());
        let mut owners = HashMap::new();
        for fact in facts {
            let need = needs_by_id.get(&fact.id()).ok_or_else(|| {
                SqlCompileError::Compilation(format!(
                    "catalog completion returned unexpected need {}",
                    fact.id().get()
                ))
            })?;
            if CatalogFactKey::from_fact(fact) != CatalogFactKey::from_need(need) {
                return Err(SqlCompileError::Compilation(format!(
                    "catalog completion fact {} does not match its exact request",
                    fact.id().get()
                )));
            }
            if let Some(identity) = fact.view_owner() {
                owners.insert(identity.user().clone(), identity.clone());
            }
            let key = CatalogFactKey::from_fact(fact);
            let entry = match fact.outcome() {
                CatalogRelationOutcome::Policies(_) => {
                    return Err(SqlCompileError::InvalidRequest(
                        "unexpected policy facts in a relation lookup".into(),
                    ));
                }
                CatalogRelationOutcome::SystemTable(result) => {
                    CatalogEntry::SystemTable(result.clone())
                }
                CatalogRelationOutcome::Resolved(table) => {
                    validate_resolved_target(fact, table)?;
                    CatalogEntry::Resolved(table.clone())
                }
                CatalogRelationOutcome::View(view) => CatalogEntry::View(view.clone()),
                CatalogRelationOutcome::Missing { kind, reason } => CatalogEntry::Missing {
                    kind: *kind,
                    reason: reason.clone(),
                },
                CatalogRelationOutcome::SelectionRefused(error) => {
                    CatalogEntry::SelectionRefused(error.clone())
                }
            };
            if entries.insert(key, entry).is_some() {
                return Err(SqlCompileError::Compilation(format!(
                    "catalog completion repeats lookup for `{}`",
                    fact.relation().fqn()
                )));
            }
        }
        if entries.len() != needs.len() {
            return Err(SqlCompileError::Compilation(
                "catalog completion did not answer every exact request".to_string(),
            ));
        }
        Ok(Self {
            current_catalog: current_catalog.map(Into::into),
            current_database: current_database.into(),
            lookup_mode,
            root_local_view_shadow: true,
            definition_target: None,
            root_subject: super::CheckSubject::Statement,
            entries,
            policies: std::sync::Arc::default(),
            owners,
            qualifications: CatalogQualifications::default(),
            table_changes: std::sync::Arc::from([]),
        })
    }

    // An INVOKER subtree replays relative to the body selected by its parent.
    fn lookup_subject(&self, subject: Option<&super::CheckSubject>) -> super::CheckSubject {
        match subject {
            Some(explicit @ super::CheckSubject::Explicit(_)) => explicit.clone(),
            _ => self.root_subject.clone(),
        }
    }

    // Deferred quoted references were collected under the full authored
    // name. An ordinary identifier cannot contain '$'. Only a captured
    // connector metadata binding (or its missing result) can answer here.
    fn deferred_table_entry(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        subject: Option<&super::CheckSubject>,
    ) -> Option<&CatalogEntry> {
        if !table.contains('$') {
            return None;
        }
        let identity = TableIdentity::new(
            catalog.or(self.current_catalog.as_deref())?,
            database,
            table,
        );
        let mut key = CatalogFactKey::new(
            identity,
            CatalogLookupTarget::Table {
                mode: self.lookup_mode,
            },
        );
        key.subject = self.lookup_subject(subject);
        key.definition_context = subject.is_some() || !self.root_local_view_shadow;
        key.local_view_shadow = !key.definition_context && catalog.is_none();
        let entry = self.entries.get(&key)?;
        match entry {
            CatalogEntry::Resolved(resolved) => {
                let ScanSource::Sql(source) = &resolved.planner.source;
                source.connector_column_source.as_ref().map(|_| entry)
            }
            CatalogEntry::Missing { .. } => Some(entry),
            _ => None,
        }
    }

    fn entry_selected_in_context(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        target: CatalogLookupTarget,
        selection: Option<&PeriodKey>,
        definition_subject: Option<&super::CheckSubject>,
    ) -> Result<&CatalogEntry, String> {
        if selection.is_none()
            && target
                == (CatalogLookupTarget::Table {
                    mode: self.lookup_mode,
                })
            && let Some(entry) =
                self.deferred_table_entry(catalog, database, table, definition_subject)
        {
            return Ok(entry);
        }
        let parts = match catalog {
            Some(catalog) => vec![catalog.to_string(), database.to_string(), table.to_string()],
            None => vec![database.to_string(), table.to_string()],
        };
        // Same reading as when the need was collected: with no current
        // catalog the name is in the default one, and the answer to whether
        // the relation is there is below.
        let identity = resolve_catalog_table_name(
            &parts,
            Some(
                self.current_catalog
                    .as_deref()
                    .unwrap_or(novarocks_catalog_types::naming::DEFAULT_CATALOG),
            ),
            &self.current_database,
        )?;
        let definition_context = definition_subject.is_some() || !self.root_local_view_shadow;
        let mut key = CatalogFactKey::new(identity.clone(), target);
        key.subject = self.lookup_subject(definition_subject);
        key.local_view_shadow = !definition_context
            && self.root_local_view_shadow
            && catalog.is_none()
            && selection.is_none()
            && matches!(target, CatalogLookupTarget::Table { .. });
        key.definition_context =
            definition_context && matches!(target, CatalogLookupTarget::Table { .. });
        key.selection = selection.cloned();
        self.entries.get(&key).ok_or_else(|| {
            format!(
                "catalog relation '{}' was not requested for {target:?}",
                identity.fqn()
            )
        })
    }

    fn resolve(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        target: CatalogLookupTarget,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.resolve_in_context(catalog, database, table, target, None)
    }

    fn resolve_in_context(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        target: CatalogLookupTarget,
        definition_subject: Option<&super::CheckSubject>,
    ) -> Result<ResolvedAnalyzerTable, String> {
        match self.entry_selected_in_context(
            catalog,
            database,
            table,
            target,
            None,
            definition_subject,
        )? {
            CatalogEntry::Resolved(table) => Ok(table.as_ref().clone()),
            CatalogEntry::Missing { reason, .. } => {
                Err(format!("catalog relation '{table}' is missing: {reason}"))
            }
            CatalogEntry::View(_) => Err(format!(
                "catalog relation '{table}' requires stored-view declaration analysis"
            )),
            CatalogEntry::SystemTable(_) => Err(format!(
                "catalog relation '{table}' requires system table declaration analysis"
            )),
            CatalogEntry::SelectionRefused(_) => {
                Err("historical selection cannot answer a Current lookup".into())
            }
        }
    }
    fn resolve_table_version_for_analysis_in_context(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        version: &ast::QueryPeriod,
        definition_subject: Option<&super::CheckSubject>,
    ) -> Result<ResolvedAnalyzerTable, crate::analyze_error::AnalyzeError> {
        use crate::analyze_error::AnalyzeError;
        let selection = PeriodKey::from_period(version)?;
        novarocks_catalog_types::naming::normalize_namespace(database)
            .map_err(AnalyzeError::unsupported_expression_without_span)?;
        for name in catalog.into_iter().chain([table]) {
            normalize_identifier(name)
                .map_err(AnalyzeError::unsupported_expression_without_span)?;
        }
        match self
            .entry_selected_in_context(
                catalog,
                database,
                table,
                CatalogLookupTarget::Table {
                    mode: self.lookup_mode,
                },
                Some(&selection),
                definition_subject,
            )
            .map_err(AnalyzeError::internal)?
        {
            CatalogEntry::Resolved(table) => Ok(table.as_ref().clone()),
            CatalogEntry::Missing { reason, .. } => Err(AnalyzeError::unknown_table(
                reason.to_string(),
                version.span,
            )),
            CatalogEntry::View(_) | CatalogEntry::SystemTable(_) => {
                Err(AnalyzeError::unsupported_query_shape(
                    "time travel is not supported on a stored view",
                    version.span,
                ))
            }
            CatalogEntry::SelectionRefused(error) => {
                Err(error.as_ref().clone().at_catalog_selection_reference(
                    crate::analyzer::iceberg_ref::query_period_end(version)?.span(),
                ))
            }
        }
    }

    fn resolve_view_for_analysis_in_context(
        &self,
        catalog: Option<&str>,
        database: &str,
        view: &str,
        definition_subject: Option<&super::CheckSubject>,
    ) -> Result<Option<&crate::catalog::SqlViewDefinition>, crate::analyze_error::AnalyzeError>
    {
        // These names came from SQL syntax, unlike an absent fact for a
        // valid need. Preserve the naming author's capability refusal rather
        // than turning an unsupported quoted identifier into a protocol bug.
        if let Some(catalog) = catalog {
            normalize_catalog_name(catalog)
                .map_err(crate::analyze_error::AnalyzeError::unsupported_expression_without_span)?;
        }
        novarocks_catalog_types::naming::normalize_namespace(database)
            .map_err(crate::analyze_error::AnalyzeError::unsupported_expression_without_span)?;
        if self
            .deferred_table_entry(catalog, database, view, definition_subject)
            .is_some()
        {
            return Ok(None);
        }
        normalize_identifier(view)
            .map_err(crate::analyze_error::AnalyzeError::unsupported_expression_without_span)?;
        let entry = self
            .entry_selected_in_context(
                catalog,
                database,
                view,
                CatalogLookupTarget::Table {
                    mode: self.lookup_mode,
                },
                None,
                definition_subject,
            )
            .map_err(crate::analyze_error::AnalyzeError::internal)?;
        Ok(match entry {
            CatalogEntry::View(view) => Some(view.as_ref()),
            CatalogEntry::Resolved(_)
            | CatalogEntry::Missing { .. }
            | CatalogEntry::SystemTable(_) => None,
            CatalogEntry::SelectionRefused(_) => {
                return Err(crate::analyze_error::AnalyzeError::internal(
                    "historical selection cannot answer a Current view lookup",
                ));
            }
        })
    }

    fn system_table_in_context(
        &self,
        definition_subject: Option<&super::CheckSubject>,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        version: Option<&novarocks_sql_parser::ast::QueryPeriod>,
    ) -> Result<
        Option<&std::sync::Arc<crate::system_table::SystemTableDeclaration>>,
        crate::analyze_error::AnalyzeError,
    > {
        let catalog_name = catalog
            .or(self.current_catalog.as_deref())
            .unwrap_or(novarocks_catalog_types::naming::DEFAULT_CATALOG);
        if !is_system_relation(Some(&self.qualifications), catalog_name, database, table) {
            return Ok(None);
        }
        if let Some(version) = version {
            return Err(crate::analyze_error::AnalyzeError::unsupported_query_shape(
                "time travel is not supported on a system table",
                version.span,
            ));
        }
        let entry = self
            .entry_selected_in_context(
                Some(catalog_name),
                database,
                table,
                CatalogLookupTarget::SystemTable,
                None,
                definition_subject,
            )
            .map_err(crate::analyze_error::AnalyzeError::internal)?;
        match entry {
            CatalogEntry::SystemTable(Ok(declaration)) => Ok(Some(declaration)),
            CatalogEntry::SystemTable(Err(failure)) => {
                Err(crate::analyze_error::AnalyzeError::system_table_lookup(
                    *failure,
                    catalog_name,
                    database,
                    table,
                ))
            }
            _ => Err(crate::analyze_error::AnalyzeError::internal(
                "system table lookup returned another fact kind",
            )),
        }
    }
}

impl PlannerTableProvider for FactBackedCatalog {
    fn iceberg_bucket_catalog(
        &self,
        name: &ast::ObjectName,
        default: Option<&str>,
    ) -> Option<String> {
        let name = bucket_catalog(name, default.or(self.current_catalog.as_deref()))?;
        match self.qualifications.observation(&name)? {
            super::CatalogQualification::Ready { connector, .. }
                if connector.as_str() == "iceberg" =>
            {
                Some(name.as_str().to_owned())
            }
            _ => None,
        }
    }
    fn policy_bindings(&self) -> Option<&policies::PolicyBindings> {
        Some(&self.policies)
    }

    fn view_owner(&self, owner: &str) -> Option<&novarocks_access_control::AccessSubject> {
        self.owners.get(owner)
    }

    fn resolve_table_changes(
        &self,
        invocation: &ast::TableFunctionInvocation,
        catalog: Option<&str>,
        stored_view: Option<&TableIdentity>,
        context: &super::CheckContext,
        catalog_subject: &super::CheckSubject,
    ) -> Result<ResolvedAnalyzerTable, crate::analyze_error::AnalyzeError> {
        let missing = || super::table_changes::function_not_found(&invocation.name);
        let instance = super::table_changes::catalog_candidate(
            &invocation.name,
            catalog.or(self.current_catalog.as_deref()),
        )
        .ok_or_else(missing)?;
        let reader = self.lookup_subject(Some(catalog_subject));
        self.table_changes
            .iter()
            .find_map(|fact| fact.resolve(invocation, &instance, stored_view, context, &reader))
            .ok_or_else(missing)
    }

    fn resolve_table_version_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        version: &ast::QueryPeriod,
    ) -> Result<ResolvedAnalyzerTable, crate::analyze_error::AnalyzeError> {
        self.resolve_table_version_for_analysis_in_context(catalog, database, table, version, None)
    }

    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.resolve(
            catalog,
            database,
            table,
            CatalogLookupTarget::Table {
                mode: self.lookup_mode,
            },
        )
    }

    fn resolve_table_reference_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        span: novarocks_sql_parser::Span,
    ) -> Result<ResolvedAnalyzerTable, crate::analyze_error::AnalyzeError> {
        use crate::analyze_error::AnalyzeError;
        let entry = self
            .entry_selected_in_context(
                catalog,
                database,
                table,
                CatalogLookupTarget::Table {
                    mode: self.lookup_mode,
                },
                None,
                None,
            )
            .map_err(AnalyzeError::internal)?;
        match entry {
            CatalogEntry::Resolved(table) => Ok(table.as_ref().clone()),
            CatalogEntry::Missing { kind, .. } => Err(AnalyzeError::missing_table_reference(
                *kind,
                catalog
                    .or(self.current_catalog.as_deref())
                    .unwrap_or(novarocks_catalog_types::naming::DEFAULT_CATALOG),
                database,
                table,
                span,
            )),
            CatalogEntry::View(_)
            | CatalogEntry::SystemTable(_)
            | CatalogEntry::SelectionRefused(_) => Err(AnalyzeError::internal(
                "catalog completion has no ordinary table fact for this reference",
            )),
        }
    }

    fn view_definition_target(&self) -> Option<&TableIdentity> {
        self.definition_target.as_ref()
    }

    fn resolve_view_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        view: &str,
    ) -> Result<Option<&crate::catalog::SqlViewDefinition>, crate::analyze_error::AnalyzeError>
    {
        self.resolve_view_for_analysis_in_context(catalog, database, view, None)
    }

    fn resolve_definition_table_for_analysis(
        &self,
        subject: &super::CheckSubject,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.resolve_in_context(
            catalog,
            database,
            table,
            CatalogLookupTarget::Table {
                mode: self.lookup_mode,
            },
            Some(subject),
        )
    }
    fn resolve_definition_table_version_for_analysis(
        &self,
        subject: &super::CheckSubject,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        version: &ast::QueryPeriod,
    ) -> Result<ResolvedAnalyzerTable, crate::analyze_error::AnalyzeError> {
        self.resolve_table_version_for_analysis_in_context(
            catalog,
            database,
            table,
            version,
            Some(subject),
        )
    }
    fn resolve_definition_view_for_analysis(
        &self,
        subject: &super::CheckSubject,
        catalog: Option<&str>,
        database: &str,
        view: &str,
    ) -> Result<Option<&crate::catalog::SqlViewDefinition>, crate::analyze_error::AnalyzeError>
    {
        self.resolve_view_for_analysis_in_context(catalog, database, view, Some(subject))
    }
    fn resolve_system_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        version: Option<&novarocks_sql_parser::ast::QueryPeriod>,
    ) -> Result<
        Option<&std::sync::Arc<crate::system_table::SystemTableDeclaration>>,
        crate::analyze_error::AnalyzeError,
    > {
        self.system_table_in_context(None, catalog, database, table, version)
    }

    fn resolve_definition_system_table_for_analysis(
        &self,
        subject: &super::CheckSubject,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        version: Option<&novarocks_sql_parser::ast::QueryPeriod>,
    ) -> Result<
        Option<&std::sync::Arc<crate::system_table::SystemTableDeclaration>>,
        crate::analyze_error::AnalyzeError,
    > {
        self.system_table_in_context(Some(subject), catalog, database, table, version)
    }

    fn resolve_quoted_iceberg_metadata(
        &self,
        name: &ast::ObjectName,
        catalog: Option<&str>,
        database: &str,
    ) -> Option<crate::catalog::QuotedMetadataTable> {
        self.quoted_metadata(None, name, catalog, database)
    }

    fn resolve_definition_quoted_iceberg_metadata(
        &self,
        subject: &super::CheckSubject,
        name: &ast::ObjectName,
        catalog: Option<&str>,
        database: &str,
    ) -> Option<crate::catalog::QuotedMetadataTable> {
        self.quoted_metadata(Some(subject), name, catalog, database)
    }

    fn iceberg_metadata_provider(&self) -> Option<&dyn IcebergMetadataTableProvider> {
        Some(self)
    }
}

impl IcebergMetadataTableProvider for FactBackedCatalog {
    fn get_iceberg_metadata_table(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        metadata_table_type: SqlMetadataTableKind,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.get_definition_iceberg_metadata_table(
            &self.root_subject,
            catalog,
            database,
            table,
            metadata_table_type,
        )
    }

    fn get_definition_iceberg_metadata_table(
        &self,
        subject: &super::CheckSubject,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        metadata_table_type: SqlMetadataTableKind,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.resolve_in_context(
            catalog,
            database,
            table,
            CatalogLookupTarget::IcebergMetadata {
                kind: metadata_table_type,
            },
            Some(subject),
        )
    }
}

fn validate_resolved_target(
    fact: &CatalogRelationFact,
    table: &ResolvedAnalyzerTable,
) -> Result<(), SqlCompileError> {
    if table.catalog.identity != *fact.relation() {
        return Err(SqlCompileError::Compilation(format!(
            "catalog completion fact {} resolved `{}` instead of `{}`",
            fact.id().get(),
            table.catalog.identity.fqn(),
            fact.relation().fqn()
        )));
    }
    let ScanSource::Sql(source) = &table.planner.source;
    if let Some(expected) = fact.selected_snapshot()
        && !matches!(&source.kind, SqlScanKind::Data {
            version: crate::planner::table::SqlTableVersionSelector::Snapshot(actual), ..
        } | SqlScanKind::FrozenInputSet {
            version: crate::planner::table::SqlTableVersionSelector::Snapshot(actual), ..
        } if *actual == expected)
    {
        return Err(SqlCompileError::Compilation(
            "catalog selected fact carries another snapshot or Current".into(),
        ));
    }
    let relation_identity = source
        .mv_view
        .as_ref()
        .map_or(&source.table, |view| &view.identity);
    if relation_identity.catalog != fact.relation().catalog
        || relation_identity.namespace != fact.relation().namespace
        || relation_identity.table != fact.relation().table
    {
        return Err(SqlCompileError::Compilation(format!(
            "catalog completion fact {} carries a mismatched planner source identity",
            fact.id().get()
        )));
    }
    let matches_target = match (fact.target(), &source.kind) {
        (CatalogLookupTarget::Table { .. }, SqlScanKind::Metadata { .. }) => false,
        (CatalogLookupTarget::Table { .. }, _) => true,
        (
            CatalogLookupTarget::IcebergMetadata { kind: expected },
            SqlScanKind::Metadata { kind: actual, .. },
        ) => expected == *actual,
        (CatalogLookupTarget::IcebergMetadata { .. } | CatalogLookupTarget::SystemTable, _) => {
            false
        }
    };
    if !matches_target {
        return Err(SqlCompileError::Compilation(format!(
            "catalog completion fact {} carries a planner source incompatible with {:?}",
            fact.id().get(),
            fact.target()
        )));
    }
    Ok(())
}

#[cfg(test)]
#[path = "quoted_metadata_completion_tests.rs"]
mod quoted_metadata_completion_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binding::SqlTableBindingId;
    use crate::planner::table::{
        SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
    };

    fn parse_query(sql: &str) -> ast::Query {
        novarocks_sql_parser::parser::parse_query(sql).expect("query must parse")
    }

    fn state(sql: &str) -> CatalogCompletionState {
        CatalogCompletionState::try_new(
            parse_query(sql),
            Some("session_catalog"),
            "session_db",
            TableLookupMode::SchemaOnly,
            10,
        )
        .expect("catalog needs must collect")
    }

    fn quoted_metadata_state(sql: &str, catalog: &str) -> CatalogCompletionState {
        use super::quoted_metadata_completion_tests::{observations, ready};
        let qualifications = observations(catalog, ready("iceberg", catalog, 2));
        CatalogCompletionState::try_new_with_qualifications(
            novarocks_sql_parser::parser::parse_query(sql).unwrap(),
            &[],
            &[],
            Some("session_catalog"),
            "session_db",
            TableLookupMode::SchemaOnly,
            10,
            qualifications,
        )
        .expect("catalog needs must collect with the admitted Iceberg qualification")
    }

    #[test]
    fn inline_function_rejection_precedes_catalog_needs() {
        use novarocks_sql_parser::{SYNTHETIC, build};
        let mut query = parse_query("SELECT f() FROM missing_table");
        query.functions.push(ast::FunctionSpecification {
            name: build::object_name(vec![build::ident("f", false)]).unwrap(),
            parameters: vec![],
            returns: build::simple_type("bigint"),
            characteristics: vec![],
            body: ast::RoutineBody::Sql(ast::ControlStatement::Return(ast::ReturnStatement {
                value: build::integer(1),
                span: SYNTHETIC,
            })),
            span: SYNTHETIC,
        });
        let error = match CatalogCompletionState::try_new(
            query,
            Some("catalog"),
            "schema",
            TableLookupMode::SchemaOnly,
            0,
        ) {
            Err(error) => error,
            Ok(_) => panic!("unsupported definitions must not emit catalog needs"),
        };
        let SqlCompileError::Analyze(error) = error else {
            panic!("expected typed capability rejection: {error}");
        };
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::UnsupportedExpression
        );
        assert!(error.to_string().contains("Inline functions"));
    }

    #[test]
    fn catalog_prepass_discovers_the_original_recursive_definition() {
        let sql = "WITH RECURSIVE n(x) AS (SELECT 1 FROM anchor UNION ALL SELECT n.x + 1 FROM n CROSS JOIN step) SELECT x FROM n";
        let query = parse_query(sql);
        let state = CatalogCompletionState::try_new(
            query.clone(),
            Some("session_catalog"),
            "session_db",
            TableLookupMode::SchemaOnly,
            0,
        )
        .expect("catalog prepass keeps recursive syntax");
        assert_eq!(state.query(), &query);
        let names = state
            .needs()
            .iter()
            .map(|need| need.relation().table.as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, ["anchor", "step"]);
    }

    #[expect(
        clippy::mutable_key_type,
        reason = "ConnectorIdentity hashes only immutable user and groups, excluding its allocation tracker"
    )]
    fn keys(state: &CatalogCompletionState) -> HashSet<CatalogFactKey> {
        state
            .needs()
            .iter()
            .map(CatalogFactKey::from_need)
            .collect()
    }

    fn key(
        catalog: &str,
        namespace: &str,
        table: &str,
        target: CatalogLookupTarget,
    ) -> CatalogFactKey {
        CatalogFactKey::new(TableIdentity::new(catalog, namespace, table), target)
    }

    fn implicit_key(
        catalog: &str,
        namespace: &str,
        table: &str,
        target: CatalogLookupTarget,
    ) -> CatalogFactKey {
        let mut key = key(catalog, namespace, table, target);
        key.local_view_shadow = true;
        key
    }

    fn answer_policy_table(state: &mut CatalogCompletionState) {
        let need = &state.needs()[0];
        let table = resolved_table(
            need.relation(),
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Current,
            },
        );
        let mut fact = CatalogRelationFact::resolved(need, table).unwrap();
        fact.request_read_policies(
            novarocks_access_control::AccessSubject::new("alice", vec![]).unwrap(),
        );
        state
            .accept_facts(
                Box::from([fact]),
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
    }

    #[test]
    fn policy_dependencies_keep_distinct_uses_and_restore_their_expression_subject() {
        use crate::compiler::{CheckSubject, RelationPolicyFacts, SelectedPolicy};
        let mut state = state("SELECT * FROM orders a JOIN orders b ON true");
        assert_eq!(state.needs().len(), 1);
        answer_policy_table(&mut state);
        assert_eq!(state.needs().len(), 2);
        let reader = novarocks_access_control::AccessSubject::new("reader", vec![]).unwrap();
        let filter = SelectedPolicy {
            sql: "EXISTS (SELECT 1 FROM grants)".into(),
            subject: Some(reader.clone()),
        };
        let facts = Box::from([
            CatalogRelationFact::policies(
                &state.needs()[0],
                RelationPolicyFacts {
                    filters: vec![filter],
                    ..Default::default()
                },
            ),
            CatalogRelationFact::policies(&state.needs()[1], RelationPolicyFacts::default()),
        ]);
        let control = crate::compiler::SqlCompileControl::unbounded();
        state.accept_facts(facts, &control).unwrap();
        assert_eq!(state.needs()[0].relation().table, "grants");
        answer_policy_table(&mut state);
        let dep = &state.needs()[0];
        assert_eq!(
            dep.policy_request().unwrap().context.subject,
            CheckSubject::Explicit(reader)
        );
        let answer = CatalogRelationFact::policies(dep, RelationPolicyFacts::default());
        state.accept_facts(Box::from([answer]), &control).unwrap();
        let catalog = state.completed_catalog().unwrap();
        assert_eq!(catalog.policies.occurrences.len(), 3);
        assert_eq!(catalog.policies.occurrences[0].expressions.len(), 1);
        assert!(catalog.policies.occurrences[1].expressions.is_empty());
    }

    fn resolved_table(identity: &TableIdentity, kind: SqlScanKind) -> ResolvedAnalyzerTable {
        let planner = TableDef {
            name: identity.table.clone(),
            columns: Vec::new(),
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: ScanSource::Sql(SqlScanSource::new(
                SqlTableBindingId::new_for_test(1),
                SqlTableIdentity::try_new(
                    identity.catalog.clone(),
                    identity.namespace.clone(),
                    identity.table.clone(),
                )
                .expect("identity must be valid"),
                kind,
            )),
        };
        ResolvedAnalyzerTable::from_planner(Some(&identity.catalog), &identity.namespace, planner)
    }

    #[test]
    fn rewrite_uses_the_resolved_implicit_table_under_its_exact_catalog() {
        let mut state = state("SELECT * FROM orders");
        let need = &state.needs()[0];
        assert!(need.allows_local_view_shadow());
        let table = resolved_table(
            need.relation(),
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Current,
            },
        );
        let original = table.planner.source.clone();
        let fact = CatalogRelationFact::resolved(need, table).unwrap();
        state
            .accept_facts(
                Box::from([fact]),
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        assert!(state.needs().is_empty());
        let catalog = state.rewrite_catalog().unwrap();
        let resolved = catalog
            .resolve_table_for_analysis(Some("session_catalog"), "session_db", "orders")
            .unwrap();
        let ScanSource::Sql(expected) = original;
        let ScanSource::Sql(actual) = resolved.planner.source;
        assert_eq!(expected, actual);
        assert!(
            catalog
                .resolve_table_for_analysis(Some("different_catalog"), "session_db", "orders")
                .is_err()
        );
    }

    #[test]
    #[expect(
        clippy::mutable_key_type,
        reason = "ConnectorIdentity hashes only immutable user and groups, excluding its allocation tracker"
    )]
    fn collects_all_relations_in_one_batch_with_exact_name_resolution() {
        let state = state(
            "SELECT * FROM local_table l \
             JOIN other_db.orders o ON l.id = o.id \
             JOIN remote_catalog.sales.orders r ON o.id = r.id",
        );
        let expected = HashSet::from([
            implicit_key(
                "session_catalog",
                "session_db",
                "local_table",
                CatalogLookupTarget::Table {
                    mode: TableLookupMode::SchemaOnly,
                },
            ),
            implicit_key(
                "session_catalog",
                "other_db",
                "orders",
                CatalogLookupTarget::Table {
                    mode: TableLookupMode::SchemaOnly,
                },
            ),
            key(
                "remote_catalog",
                "sales",
                "orders",
                CatalogLookupTarget::Table {
                    mode: TableLookupMode::SchemaOnly,
                },
            ),
        ]);
        assert_eq!(keys(&state), expected);
        assert_eq!(state.next_need_ordinal(), 13);
    }

    #[test]
    fn exclude_columns_collects_only_the_input_relation() {
        assert!(
            keys(&state(
                "SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a, 2 b), DESCRIPTOR(a)))"
            ))
            .is_empty()
        );
        for sql in [
            "WITH src AS (SELECT a,b FROM source_catalog.raw.orders) SELECT * FROM TABLE(exclude_columns(TABLE(src), DESCRIPTOR(a)))",
            "SELECT * FROM TABLE(system.builtin.exclude_columns(columns => DESCRIPTOR(a), input => TABLE(source_catalog.raw.orders)))",
            "SELECT * FROM TABLE(exclude_columns(TABLE(SELECT a,b FROM source_catalog.raw.orders), DESCRIPTOR(a)))",
        ] {
            assert_eq!(
                keys(&state(sql)),
                HashSet::from([key(
                    "source_catalog",
                    "raw",
                    "orders",
                    CatalogLookupTarget::Table {
                        mode: TableLookupMode::SchemaOnly
                    }
                )]),
                "{sql}"
            );
        }
    }

    #[test]
    fn cte_shadowing_and_nested_queries_do_not_issue_catalog_needs_for_ctes() {
        let state = state(
            "WITH orders AS (SELECT * FROM source_catalog.raw.orders), \
                  nested AS (WITH orders AS (SELECT * FROM source_catalog.raw.inner_orders) \
                             SELECT * FROM orders) \
             SELECT * FROM orders \
             JOIN nested ON 1 = 1 \
             JOIN source_catalog.audit.orders a ON 1 = 1 \
             WHERE EXISTS (SELECT 1 FROM source_catalog.audit.events)",
        );
        let table_target = CatalogLookupTarget::Table {
            mode: TableLookupMode::SchemaOnly,
        };
        assert_eq!(
            keys(&state),
            HashSet::from([
                key("source_catalog", "raw", "orders", table_target),
                key("source_catalog", "raw", "inner_orders", table_target),
                key("source_catalog", "audit", "orders", table_target),
                key("source_catalog", "audit", "events", table_target),
            ])
        );
    }

    #[test]
    fn additional_mv_queries_and_targets_share_one_exact_catalog_batch() {
        let main = parse_query("SELECT * FROM iceberg.prod.orders");
        let candidates = [
            parse_query("SELECT * FROM iceberg.prod.orders"),
            parse_query("SELECT * FROM iceberg.raw.lineitem"),
        ];
        let targets = [TableIdentity::new("iceberg", "mv", "orders_rollup")];
        let state = CatalogCompletionState::try_new_with_additional_queries(
            main,
            &candidates,
            &targets,
            Some("iceberg"),
            "prod",
            TableLookupMode::SchemaOnly,
            10,
        )
        .expect("combined catalog batch");
        let target = CatalogLookupTarget::Table {
            mode: TableLookupMode::SchemaOnly,
        };
        assert_eq!(
            keys(&state),
            HashSet::from([
                key("iceberg", "prod", "orders", target),
                key("iceberg", "raw", "lineitem", target),
                key("iceberg", "mv", "orders_rollup", target),
            ])
        );
        assert_eq!(state.next_need_ordinal(), 13);
    }

    #[test]
    fn recursive_cte_is_preanalyzed_before_catalog_collection() {
        let state = state(
            "WITH RECURSIVE seq(n) AS (\
                 SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 2\
             ) SELECT * FROM seq",
        );
        assert!(state.needs().is_empty());
    }

    #[test]
    fn metadata_and_ordinary_lookups_are_distinct_and_each_is_deduplicated() {
        let state = quoted_metadata_state(
            "SELECT * FROM iceberg.prod.\"orders$files\" f1 JOIN iceberg.prod.\"orders$files\" f2 ON 1 = 1 JOIN iceberg.prod.orders o ON 1 = 1",
            "iceberg",
        );
        let identity = TableIdentity::new("iceberg", "prod", "orders");
        assert_eq!(state.needs().len(), 2);
        assert!(state.needs().iter().any(|need| {
            need.relation() == &identity
                && need.quoted_metadata_binding().is_some()
                && need.target()
                    == (CatalogLookupTarget::IcebergMetadata {
                        kind: SqlMetadataTableKind::Files,
                    })
        }));
        assert!(keys(&state).contains(&CatalogFactKey::new(
            identity,
            CatalogLookupTarget::Table {
                mode: TableLookupMode::SchemaOnly,
            },
        )));
    }

    #[test]
    fn partitions_view_and_files_share_one_exact_frozen_catalog_fact() {
        let state = quoted_metadata_state(
            "WITH orders AS (SELECT 1 AS content) SELECT * FROM \"orders$partitions\" p JOIN session_catalog.session_db.\"orders$files\" f ON 1 = 1",
            "session_catalog",
        );
        assert_eq!(state.needs().len(), 1);
        let need = &state.needs()[0];
        assert_eq!(
            need.relation(),
            &TableIdentity::new("session_catalog", "session_db", "orders")
        );
        assert!(matches!(
            need.target(),
            CatalogLookupTarget::IcebergMetadata {
                kind: SqlMetadataTableKind::Files
            }
        ));
        let table = resolved_table(
            need.relation(),
            SqlScanKind::Metadata {
                kind: SqlMetadataTableKind::Files,
                version: SqlTableVersionSelector::Current,
            },
        );
        let ScanSource::Sql(original_binding) = table.planner.source.clone();
        let fact = CatalogRelationFact::resolved(need, table).expect("exact Files fact");
        let catalog = state.fact_catalog(&[fact]).expect("frozen catalog");
        for source in [
            r#"TABLE "orders$partitions""#,
            r#"TABLE session_catalog.session_db."orders$files""#,
        ] {
            let query = novarocks_sql_parser::parser::parse_query(source).unwrap();
            let ast::SetExpr::Table(table) = query.body.as_ref() else {
                panic!("expected table query")
            };
            let resolved = catalog
                .resolve_quoted_iceberg_metadata(&table.name, Some("session_catalog"), "session_db")
                .expect("the authored name has an admitted Iceberg binding")
                .resolved
                .expect("the view consumes its frozen Files fact");
            let ScanSource::Sql(resolved_source) = resolved.planner.source;
            assert_eq!(resolved_source, original_binding);
        }
        assert!(
            catalog
                .get_iceberg_metadata_table(
                    None,
                    "session_db",
                    "orders",
                    SqlMetadataTableKind::Partitions,
                )
                .is_err()
        );
    }

    #[test]
    fn same_table_name_in_different_namespaces_remains_distinct() {
        let state = state(
            "SELECT * FROM iceberg.sales.orders s \
             JOIN iceberg.audit.orders a ON s.id = a.id",
        );
        let target = CatalogLookupTarget::Table {
            mode: TableLookupMode::SchemaOnly,
        };
        assert_eq!(state.needs().len(), 2);
        assert!(keys(&state).contains(&key("iceberg", "sales", "orders", target)));
        assert!(keys(&state).contains(&key("iceberg", "audit", "orders", target)));
    }

    #[test]
    fn internal_delta_table_function_collects_its_explicit_base_identity() {
        let state =
            state("SELECT * FROM TABLE(__nr_ivm_delta('iceberg.raw.events', 10, 20)) AS delta");
        assert_eq!(
            keys(&state),
            HashSet::from([key(
                "iceberg",
                "raw",
                "events",
                CatalogLookupTarget::Table {
                    mode: TableLookupMode::SchemaOnly,
                },
            )])
        );
    }

    #[test]
    fn absent_current_catalog_reads_an_unqualified_relation_in_the_default_one() {
        let state = CatalogCompletionState::try_new(
            parse_query("SELECT * FROM orders"),
            None,
            "db",
            TableLookupMode::SchemaOnly,
            1,
        )
        .expect("an unqualified relation is in the default catalog");
        let relations = state
            .needs()
            .iter()
            .map(|need| need.relation().fqn())
            .collect::<Vec<_>>();
        assert_eq!(relations, vec!["default_catalog.db.orders".to_string()]);
    }

    #[test]
    fn fact_catalog_returns_exact_missing_fact_and_never_uses_another_namespace() {
        let state = state(
            "SELECT * FROM iceberg.sales.orders s \
             JOIN iceberg.audit.orders a ON 1 = 1",
        );
        let facts = state
            .needs()
            .iter()
            .map(|need| {
                CatalogRelationFact::missing(need, format!("missing {}", need.relation().fqn()))
                    .expect("missing fact must be valid")
            })
            .collect::<Vec<_>>();
        let catalog = state.fact_catalog(&facts).expect("facts must bind exactly");
        let error = catalog
            .resolve_table_for_analysis(Some("iceberg"), "sales", "orders")
            .expect_err("missing fact must fail closed");
        assert!(error.contains("iceberg.sales.orders"));
        assert!(!error.contains("iceberg.audit.orders"));
        assert!(
            catalog
                .resolve_table_for_analysis(Some("iceberg"), "unknown", "orders")
                .expect_err("an unrequested namespace must fail closed")
                .contains("was not requested")
        );
    }

    #[test]
    fn resolved_fact_must_match_ordinary_vs_metadata_scan_kind() {
        let metadata_state =
            quoted_metadata_state("SELECT * FROM iceberg.prod.\"orders$entries\"", "iceberg");
        let metadata_need = &metadata_state.needs()[0];
        let ordinary = resolved_table(
            metadata_need.relation(),
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Current,
            },
        );
        assert!(CatalogRelationFact::resolved(metadata_need, ordinary).is_err());

        let ordinary_state = state("SELECT * FROM iceberg.prod.orders");
        let ordinary_need = &ordinary_state.needs()[0];
        let metadata = resolved_table(
            ordinary_need.relation(),
            SqlScanKind::Metadata {
                kind: SqlMetadataTableKind::Files,
                version: SqlTableVersionSelector::Current,
            },
        );
        assert!(CatalogRelationFact::resolved(ordinary_need, metadata).is_err());
    }

    #[test]
    fn metadata_fact_must_match_the_exact_requested_kind() {
        let state =
            quoted_metadata_state("SELECT * FROM iceberg.prod.\"orders$entries\"", "iceberg");
        let need = &state.needs()[0];
        let wrong_kind = resolved_table(
            need.relation(),
            SqlScanKind::Metadata {
                kind: SqlMetadataTableKind::Files,
                version: SqlTableVersionSelector::Current,
            },
        );
        assert!(CatalogRelationFact::resolved(need, wrong_kind).is_err());
    }

    #[test]
    fn fact_catalog_rejects_mismatched_inner_planner_source_identity() {
        let state = state("SELECT * FROM iceberg.prod.orders");
        let need = &state.needs()[0];
        let wrong_identity = TableIdentity::new("iceberg", "other", "orders");
        let planner = resolved_table(
            &wrong_identity,
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Current,
            },
        )
        .planner;
        let table = ResolvedAnalyzerTable {
            catalog: novarocks_catalog_types::schema::CatalogTable {
                identity: need.relation().clone(),
                columns: Vec::new(),
                hidden_columns: Vec::new(),
            },
            planner,
            derived_view: None,
        };
        assert!(matches!(
            CatalogRelationFact::resolved(need, table),
            Err(
                super::super::completion::CompletionProtocolError::CatalogLookupTargetMismatch { .. }
            )
        ));
    }
}
