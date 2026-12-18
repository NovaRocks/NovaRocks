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

//! One original creation header per manifest participation.

use super::SendBindingError;
use crate::task_execution::{
    error::TaskExecutionError,
    sources::{ParticipationEstablishFacts, ParticipationEstablishSource},
};
use novarocks_attempt::start::OperationSize;
use novarocks_attempt::{
    effect::OperationIntent,
    start::{FrozenHeader, PayloadRef},
};
use novarocks_execution_types::{
    MaxWait, OperationKind, ParticipationCreationHeader, ParticipationRef,
};
use novarocks_rpc_codec::{domain::stored_message, operation::wire_size};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, OnceLock},
};

struct EstablishRow {
    quote: FrozenHeader,
    facts: ParticipationEstablishFacts,
    original: OnceLock<Arc<ParticipationCreationHeader>>,
}
pub(crate) struct AttemptEstablishMaterial {
    rows: BTreeMap<ParticipationRef, EstablishRow>,
}

/// construction retains each returned rich fact before invoking any
/// opaque getter. An interrupted freeze is never restarted; the original
/// pending row stays here for the same Backend cleanup owner.
pub(crate) struct EstablishMaterialPreparation {
    started: bool,
    completed: bool,
    pending: Option<(ParticipationRef, ParticipationEstablishFacts)>,
    rows: BTreeMap<ParticipationRef, FrozenEstablishRow>,
}

struct FrozenEstablishRow {
    facts: ParticipationEstablishFacts,
    size: OperationSize,
    has_runtime_filter: bool,
}
impl EstablishMaterialPreparation {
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
        source: &dyn ParticipationEstablishSource,
        participations: impl IntoIterator<Item = ParticipationRef>,
        wait: MaxWait,
    ) -> Result<(), TaskExecutionError> {
        if self.started {
            return Err(TaskExecutionError::Schedule(
                "original Establish preparation was already attempted".into(),
            ));
        }
        self.started = true;
        for participation in participations {
            if self.rows.contains_key(&participation) {
                return Err(TaskExecutionError::Schedule(
                    "manifest repeats Establish participation".into(),
                ));
            }
            self.pending = Some((participation, source.facts_for(participation)?));
            let facts = &self
                .pending
                .as_ref()
                .expect("original pending Establish facts")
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
                    participation,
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
            let (participation, facts) = self.pending.take().expect("same frozen header facts");
            self.rows.insert(
                participation,
                FrozenEstablishRow {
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
            BTreeMap<ParticipationRef, FrozenHeader>,
            AttemptEstablishMaterial,
        ),
        TaskExecutionError,
    > {
        if !self.completed {
            return Err(TaskExecutionError::Schedule(
                "original Establish preparation did not complete".into(),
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
            .map(|(participation, row)| {
                let quote = FrozenHeader {
                    material: PayloadRef(cursor),
                    size: row.size,
                    has_runtime_filter: row.has_runtime_filter,
                };
                cursor = cursor
                    .checked_add(1)
                    .expect("validated original payload range");
                quotes.insert(participation, quote);
                (
                    participation,
                    EstablishRow {
                        quote,
                        facts: row.facts,
                        original: OnceLock::new(),
                    },
                )
            })
            .collect();
        self.completed = false;
        *next_payload = next;
        Ok((quotes, AttemptEstablishMaterial { rows }))
    }
}

impl AttemptEstablishMaterial {
    pub(super) fn resolve(
        &self,
        intent: &OperationIntent,
    ) -> Result<Arc<ParticipationCreationHeader>, SendBindingError> {
        let OperationIntent::CreationHeader {
            envelope,
            participation,
            material,
        } = intent
        else {
            return Err(SendBindingError::WrongRequest);
        };
        let row = self
            .rows
            .get(participation)
            .ok_or(SendBindingError::MissingRequest)?;
        if row.quote.material != *material || envelope.kind() != OperationKind::CreationHeader {
            return Err(SendBindingError::WrongRequest);
        }
        let original = row.original.get_or_init(|| {
            let facts = &row.facts;
            Arc::new(
                ParticipationCreationHeader::new(
                    envelope.operation_id(),
                    *participation,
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
