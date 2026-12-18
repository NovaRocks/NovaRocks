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

use super::SendBindingError;
use crate::task_execution::{
    error::TaskExecutionError,
    sources::{NodeExecutionCreationHeaderFacts, NodeExecutionCreationHeaderSource},
};
use novarocks_attempt::start::OperationSize;
use novarocks_attempt::{
    effect::OperationIntent,
    start::{FrozenHeader, PayloadRef},
};
use novarocks_execution_types::{
    MaxWait, NodeExecutionCreationHeader, NodeExecutionRef, OperationKind,
};
use novarocks_rpc_codec::{domain::stored_message, operation::wire_size};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, OnceLock},
};

struct CreationHeaderRow {
    quote: FrozenHeader,
    facts: NodeExecutionCreationHeaderFacts,
    original: OnceLock<Arc<NodeExecutionCreationHeader>>,
}
pub(crate) struct AttemptCreationHeaderMaterial {
    rows: BTreeMap<NodeExecutionRef, CreationHeaderRow>,
}

/// construction retains each returned rich fact before invoking any
/// opaque getter. An interrupted freeze is never restarted; the original
/// pending row stays here for the same Backend cleanup owner.
pub(crate) struct CreationHeaderMaterialPreparation {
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
    pub(crate) fn new() -> Self {
        Self {
            started: false,
            completed: false,
            pending: None,
            rows: BTreeMap::new(),
        }
    }

    pub(crate) fn freeze(
        &mut self,
        source: &dyn NodeExecutionCreationHeaderSource,
        node_executions: impl IntoIterator<Item = NodeExecutionRef>,
        wait: MaxWait,
    ) -> Result<(), TaskExecutionError> {
        if self.started {
            return Err(TaskExecutionError::Schedule(
                "original creation header preparation was already attempted".into(),
            ));
        }
        self.started = true;
        for node_execution in node_executions {
            if self.rows.contains_key(&node_execution) {
                return Err(TaskExecutionError::Schedule(
                    "manifest repeats creation header node execution".into(),
                ));
            }
            self.pending = Some((node_execution, source.facts_for(node_execution)?));
            let facts = &self
                .pending
                .as_ref()
                .expect("original pending creation header facts")
                .1;

            let filter = stored_message::<novarocks_proto::novarocks::RuntimeFilterContribution>(
                facts.initial_runtime_filter.as_ref(),
            )
            .ok_or_else(|| {
                TaskExecutionError::Schedule("missing original runtime filter contribution".into())
            })?;
            let has_runtime_filter = filter.install.is_some();
            let request = wire_size::pending_creation_header(
                wait,
                wire_size::PendingCreationHeader {
                    node_execution,
                    identity: &facts.identity,
                    catalog_binding: facts.catalog_binding.as_ref(),
                    initial_runtime_filter: facts.initial_runtime_filter.as_ref(),
                    query_options: facts.query_options.as_ref(),
                    initial_credential: &facts.initial_credential,
                    has_query_deadline: facts.query_deadline.is_some(),
                },
            )
            .map_err(|_| {
                TaskExecutionError::Schedule("invalid creation header content or wire size".into())
            })?;
            let reply = wire_size::creation_header_reply_bound().map_err(|_| {
                TaskExecutionError::Schedule("creation header reply overflow".into())
            })?;
            let (node_execution, facts) = self.pending.take().expect("same frozen header facts");
            self.rows.insert(
                node_execution,
                FrozenCreationHeaderRow {
                    facts,
                    size: OperationSize { request, reply },
                    has_runtime_filter,
                },
            );
        }
        self.completed = true;
        Ok(())
    }

    /// Payload numbering is pure metadata. No content getter or external
    /// callback runs after the original AP funding has been opened.
    pub(crate) fn take_material(
        &mut self,
        next_payload: &mut NonZeroU64,
    ) -> Result<
        (
            BTreeMap<NodeExecutionRef, FrozenHeader>,
            AttemptCreationHeaderMaterial,
        ),
        TaskExecutionError,
    > {
        if !self.completed {
            return Err(TaskExecutionError::Schedule(
                "original creation header preparation did not complete".into(),
            ));
        }
        let mut next = *next_payload;
        for _ in 0..self.rows.len() {
            next = next.checked_add(1).ok_or_else(|| {
                TaskExecutionError::Schedule("attempt payload identity space exhausted".into())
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
    pub(super) fn resolve(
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
                )
                .with_required_task_catalogs(facts.requires_task_catalogs)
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
#[cfg(test)]
mod tests;
