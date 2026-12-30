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

//! What a client statement said about itself, kept once with its registration.
//! Submission is recorded before the first GET can claim the statement. Each
//! admitted fact is entered at most once. Nothing here is a credential.

// Design: ADR-0462 (docs/adr/ADR-0462-describe-client-queries-from-facts-fixed-on-the-original-statement.md)
use novarocks_resource_group_types::{ClientTags, QueryType};
use novarocks_sql::compiler::StatementReferences;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

/// Public request values. The effective user, original user and principal
/// remain on the statement identity.
#[derive(Default)]
pub struct ClientQuerySubmission {
    pub source: Option<Arc<str>>,
    pub client_tags: ClientTags,
    pub trace_token: Option<String>,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    /// Explicit session properties. A catalog property is qualified by its catalog.
    pub properties: BTreeMap<String, String>,
    pub client_address: Option<String>,
}

/// The session one statement actually runs with.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientQuerySession {
    pub time_zone: &'static str,
    /// Explicit values only, qualified as in [`ClientQuerySubmission`].
    pub properties: BTreeMap<String, String>,
}

/// A warning of the statement, as Trino numbers and names it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClientQueryWarning {
    pub code: u32,
    pub name: &'static str,
    pub message: &'static str,
}

#[derive(Default)]
pub struct ClientQueryFacts {
    submitted: ClientQuerySubmission,
    query_type: OnceLock<QueryType>,
    prepared_text: OnceLock<Arc<str>>,
    session: OnceLock<ClientQuerySession>,
    /// The same session after the statement's own WITH SESSION.
    statement_session: OnceLock<ClientQuerySession>,
    update_type: OnceLock<&'static str>,
    warnings: OnceLock<&'static [ClientQueryWarning]>,
    references: OnceLock<StatementReferences>,
}

impl std::fmt::Debug for ClientQueryFacts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientQueryFacts")
            .field("query_type", &self.query_type.get())
            .field("update_type", &self.update_type.get())
            .finish_non_exhaustive()
    }
}

impl ClientQueryFacts {
    pub(super) fn new(submitted: ClientQuerySubmission) -> Self {
        Self {
            submitted,
            ..Self::default()
        }
    }

    /// The source was moved to the row that already observes it.
    pub fn submitted(&self) -> &ClientQuerySubmission {
        &self.submitted
    }

    pub fn query_type(&self) -> Option<QueryType> {
        self.query_type.get().copied()
    }

    /// The body selected by EXECUTE, never another statement the client holds.
    pub fn prepared_text(&self) -> Option<&str> {
        self.prepared_text.get().map(AsRef::as_ref)
    }

    pub fn time_zone(&self) -> Option<&'static str> {
        self.effective_session().map(|session| session.time_zone)
    }

    /// Requested values until the statement's session has been prepared.
    pub fn properties(&self) -> &BTreeMap<String, String> {
        self.effective_session()
            .map_or(&self.submitted.properties, |session| &session.properties)
    }

    pub fn update_type(&self) -> Option<&'static str> {
        self.update_type.get().copied()
    }

    pub fn warnings(&self) -> &'static [ClientQueryWarning] {
        self.warnings.get().copied().unwrap_or_default()
    }

    /// Absent until every access check of the statement has passed, and for
    /// good when one was refused.
    pub fn references(&self) -> Option<&StatementReferences> {
        self.references.get()
    }

    fn effective_session(&self) -> Option<&ClientQuerySession> {
        self.statement_session.get().or_else(|| self.session.get())
    }

    pub(crate) fn record_parsed(&self, kind: Option<QueryType>, prepared: Option<&Arc<str>>) {
        if let Some(kind) = kind {
            let _ = self.query_type.set(kind);
        }
        if let Some(text) = prepared {
            let _ = self.prepared_text.set(Arc::clone(text));
        }
    }

    pub(crate) fn record_session(&self, session: ClientQuerySession) {
        let _ = self.session.set(session);
    }

    pub(crate) fn record_statement_session(&self, session: ClientQuerySession) {
        let _ = self.statement_session.set(session);
    }

    pub(crate) fn record_update_type(&self, update_type: Option<&'static str>) {
        if let Some(update_type) = update_type {
            let _ = self.update_type.set(update_type);
        }
    }

    pub(crate) fn record_warnings(&self, warnings: &'static [ClientQueryWarning]) {
        let _ = self.warnings.set(warnings);
    }

    /// The first authorized analysis is the statement's own. Later rounds and
    /// the queries a refresh composes add nothing.
    pub(crate) fn record_references(&self, references: StatementReferences) {
        let _ = self.references.set(references);
    }

    /// A statement that succeeded without an analysis of its own read nothing.
    pub(super) fn finish_references(&self) {
        self.references.get_or_init(StatementReferences::default);
    }

    /// Requested bytes behind these facts, excluding allocator rounding.
    pub(super) fn retained_bytes(&self) -> usize {
        let map = |values: &BTreeMap<String, String>| {
            values
                .iter()
                .map(|(name, value)| 2 * size_of::<String>() + name.capacity() + value.capacity())
                .sum::<usize>()
        };
        let text = |value: &Option<String>| value.as_ref().map_or(0, String::capacity);
        let submitted = &self.submitted;
        size_of::<Self>()
            + submitted
                .client_tags
                .iter()
                .map(|tag| size_of::<String>() + tag.capacity())
                .sum::<usize>()
            + [
                &submitted.trace_token,
                &submitted.catalog,
                &submitted.schema,
                &submitted.client_address,
            ]
            .map(text)
            .iter()
            .sum::<usize>()
            + map(&submitted.properties)
            + self.prepared_text.get().map_or(0, |text| text.len())
            + [&self.session, &self.statement_session]
                .into_iter()
                .filter_map(OnceLock::get)
                .map(|session| map(&session.properties))
                .sum::<usize>()
            + self.references.get().map_or(0, |references| {
                references
                    .relations
                    .iter()
                    .map(|relation| {
                        size_of_val(relation)
                            + relation.catalog.capacity()
                            + relation.schema.capacity()
                            + relation.table.capacity()
                    })
                    .sum::<usize>()
                    + references
                        .functions
                        .iter()
                        .map(|function| size_of_val(function) + function.name.capacity())
                        .sum::<usize>()
            })
    }
}
