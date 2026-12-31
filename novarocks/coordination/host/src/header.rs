// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! One original creation header per manifest node execution.

use crate::creation::GraphError;
use novarocks_attempt::start::OperationSize;
use novarocks_attempt::{
    effect::OperationIntent,
    start::{FrozenHeader, PayloadRef},
};
use novarocks_execution_types::{CodecOwnedContent, CredentialUpdate};
use novarocks_execution_types::{
    MaxWait, NodeExecutionCreationHeader, NodeExecutionRef, NodeExecutionTiming, OperationKind,
};

use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, OnceLock},
};

/// The shared facts a creation header installs atomically.
///
/// All four are codec-owned content: the coordinator can size and pass them
/// along, and cannot walk them. The credential never reaches a comparable or
/// printable form at all.
#[derive(Clone)]
pub struct NodeExecutionCreationHeaderFacts {
    pub identity: novarocks_connector_types::OperationIdentity,
    pub query_deadline: Option<std::time::Instant>,
    pub catalog_binding: Arc<dyn CodecOwnedContent>,
    pub initial_runtime_filter: Arc<dyn CodecOwnedContent>,
    pub query_options: Arc<dyn CodecOwnedContent>,
    pub initial_credential: CredentialUpdate,
    pub timing: NodeExecutionTiming,
}

impl std::fmt::Debug for NodeExecutionCreationHeaderFacts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NodeExecutionCreationHeaderFacts")
            .field("catalog_binding", &self.catalog_binding.fingerprint())
            .field(
                "initial_runtime_filter",
                &self.initial_runtime_filter.fingerprint(),
            )
            .field("query_options", &self.query_options.fingerprint())
            .field("initial_credential", &self.initial_credential)
            .finish()
    }
}

/// Where the creation header facts of one node execution come from.
pub trait NodeExecutionCreationHeaderSource: Send {
    fn facts_for(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<NodeExecutionCreationHeaderFacts, GraphError>;
}

#[derive(Debug, Eq, PartialEq)]
pub enum SendBindingError {
    WrongBatch,
    MissingRequest,
    WrongRequest,
}

pub type HeaderPricing = fn(
    NodeExecutionRef,
    &NodeExecutionCreationHeaderFacts,
    MaxWait,
) -> Result<(OperationSize, bool), GraphError>;
struct CreationHeaderRow {
    quote: FrozenHeader,
    facts: NodeExecutionCreationHeaderFacts,
    original: OnceLock<Arc<NodeExecutionCreationHeader>>,
}
pub struct AttemptCreationHeaderMaterial {
    rows: BTreeMap<NodeExecutionRef, CreationHeaderRow>,
}

/// Construction retains each returned rich fact before invoking any
/// opaque getter. An interrupted freeze is never restarted; the original
/// pending row stays here for the same Backend cleanup owner.
pub struct CreationHeaderMaterialPreparation {
    price: HeaderPricing,
    started: bool,
    completed: bool,
    pending: Option<(NodeExecutionRef, NodeExecutionCreationHeaderFacts)>,
    rows: BTreeMap<NodeExecutionRef, FrozenCreationHeaderRow>,
}

struct FrozenCreationHeaderRow {
    facts: NodeExecutionCreationHeaderFacts,
    size: OperationSize,
    has_runtime_filter: bool,
}
impl CreationHeaderMaterialPreparation {
    pub fn new(price: HeaderPricing) -> Self {
        Self {
            price,
            started: false,
            completed: false,
            pending: None,
            rows: BTreeMap::new(),
        }
    }

    pub fn freeze(
        &mut self,
        source: &dyn NodeExecutionCreationHeaderSource,
        node_executions: impl IntoIterator<Item = NodeExecutionRef>,
        wait: MaxWait,
    ) -> Result<(), GraphError> {
        if self.started {
            return Err(GraphError::Schedule(
                "original creation header preparation was already attempted".into(),
            ));
        }
        self.started = true;
        for node_execution in node_executions {
            if self.rows.contains_key(&node_execution) {
                return Err(GraphError::Schedule(
                    "manifest repeats creation header node execution".into(),
                ));
            }
            self.pending = Some((node_execution, source.facts_for(node_execution)?));
            let facts = &self
                .pending
                .as_ref()
                .expect("original pending creation header facts")
                .1;

            let (size, has_runtime_filter) = (self.price)(node_execution, facts, wait)?;
            let (node_execution, facts) = self.pending.take().expect("same frozen header facts");
            self.rows.insert(
                node_execution,
                FrozenCreationHeaderRow {
                    facts,
                    size,
                    has_runtime_filter,
                },
            );
        }
        self.completed = true;
        Ok(())
    }

    /// Payload numbering is pure metadata. No content getter or external
    /// callback runs while the prepared inputs are bound to an attempt.
    pub fn take_material(
        &mut self,
        next_payload: &mut NonZeroU64,
    ) -> Result<
        (
            BTreeMap<NodeExecutionRef, FrozenHeader>,
            AttemptCreationHeaderMaterial,
        ),
        GraphError,
    > {
        if !self.completed {
            return Err(GraphError::Schedule(
                "original creation header preparation did not complete".into(),
            ));
        }
        let mut next = *next_payload;
        for _ in 0..self.rows.len() {
            next = next.checked_add(1).ok_or_else(|| {
                GraphError::Schedule("attempt payload identity space exhausted".into())
            })?;
        }
        let mut cursor = *next_payload;
        let mut quotes = BTreeMap::new();
        let rows = std::mem::take(&mut self.rows)
            .into_iter()
            .map(|(node_execution, row)| {
                let quote = FrozenHeader {
                    material: PayloadRef(cursor),
                    size: row.size,
                    has_runtime_filter: row.has_runtime_filter,
                };
                cursor = cursor
                    .checked_add(1)
                    .expect("validated original payload range");
                quotes.insert(node_execution, quote);
                (
                    node_execution,
                    CreationHeaderRow {
                        quote,
                        facts: row.facts,
                        original: OnceLock::new(),
                    },
                )
            })
            .collect();
        self.completed = false;
        *next_payload = next;
        Ok((quotes, AttemptCreationHeaderMaterial { rows }))
    }
}

impl AttemptCreationHeaderMaterial {
    pub fn resolve(
        &self,
        intent: &OperationIntent,
    ) -> Result<Arc<NodeExecutionCreationHeader>, SendBindingError> {
        let OperationIntent::CreationHeader {
            envelope,
            node_execution,
            material,
        } = intent
        else {
            return Err(SendBindingError::WrongRequest);
        };
        let row = self
            .rows
            .get(node_execution)
            .ok_or(SendBindingError::MissingRequest)?;
        if row.quote.material != *material || envelope.kind() != OperationKind::CreationHeader {
            return Err(SendBindingError::WrongRequest);
        }
        let original = row.original.get_or_init(|| {
            let facts = &row.facts;
            Arc::new(
                NodeExecutionCreationHeader::new(
                    envelope.operation_id(),
                    *node_execution,
                    facts.catalog_binding.clone(),
                    facts.initial_runtime_filter.clone(),
                    facts.query_options.clone(),
                    facts.initial_credential.clone(),
                    facts.identity.clone(),
                    facts.timing,
                )
                .with_query_deadline(facts.query_deadline)
                .with_max_wait(envelope.max_wait()),
            )
        });
        if original.envelope().operation_id() != envelope.operation_id() {
            return Err(SendBindingError::WrongRequest);
        }
        if original.envelope() == *envelope {
            return Ok(original.clone());
        }
        Ok(Arc::new(
            original.as_ref().clone().with_max_wait(envelope.max_wait()),
        ))
    }
}

/// Immutable request facts for the adapter that encodes the original header.
/// Each deployment is ordered by worker ordinal and retains its declared publisher.
pub struct FilterDeployment<C> {
    pub declaration:
        crate::runtime_filter::declaration::CoordinatorRuntimeFilterFeedbackDeclaration,
    pub contributions: std::collections::BTreeMap<usize, C>,
}

pub struct HeaderInputs<'a, C> {
    pub mode: novarocks_execution_types::CatalogManagementMode,
    pub required: std::collections::BTreeMap<
        novarocks_execution_types::NodeExecutionRef,
        std::collections::BTreeSet<novarocks_connector_types::CatalogHandle>,
    >,
    pub catalogs: &'a [novarocks_connector_types::CatalogProperties],
    pub filters: Vec<(novarocks_cluster_types::WorkerProcessId, C)>,
    pub options: &'a novarocks_execution_types::query_options::QueryOptions,
    pub query_credentials: &'a novarocks_connector_types::QueryCredentials,
    pub descriptors: &'a [novarocks_connector_api::connector::CredentialLeaseDescriptor],
    pub identity: novarocks_connector_types::OperationIdentity,
    pub deadline: Option<std::time::Instant>,
    pub timing: NodeExecutionTiming,
}

/// The deployment, catalog projection and header use the same adapter.
pub trait ActivationEncoding: Send + 'static {
    type Contribution: Default + Clone + Send + Sync + 'static;
    type Header: NodeExecutionCreationHeaderSource;
    fn filters(
        view: crate::runtime_filter::schedule::RuntimeFilterScheduledView<'_>,
    ) -> Result<FilterDeployment<Self::Contribution>, crate::runtime_filter::DeploymentError>;
    fn project_catalogs(
        catalogs: Vec<novarocks_connector_types::CatalogProperties>,
    ) -> Result<std::sync::Arc<[novarocks_connector_types::CatalogProperties]>, String>;
    fn header(
        input: HeaderInputs<'_, Self::Contribution>,
    ) -> Result<Self::Header, crate::error::TaskExecutionError>;
}
