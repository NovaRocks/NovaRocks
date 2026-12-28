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

//! Refresh decisions over one exact result publication and one state-table
//! observation. The connector establishes identity and ancestry. The original
//! FE statement supplies source windows and performs the chosen work.

use novarocks_connector_api::connector::{
    ConnectorAggregateStateHead, ConnectorAggregateStateHistory,
    ConnectorAggregateStateObservation, DocumentIdentity,
};

use crate::persistence::{
    aggregate_state::{
        AggregateStateGeneration, AggregateStateRecord, AggregateStateUpdate,
        decode_aggregate_state_record, resolve_aggregate_state_layout,
    },
    codec::{BindingDocument, PublicationInput, keyed::KeyedPublicationDocument},
    documents::MvDocumentError,
};
use crate::publication::MvRefreshPublicationTechnique;

pub enum AggregateRefreshTarget<'a> {
    FirstRefresh,
    Published(&'a KeyedPublicationDocument),
    /// S lacks an applicable P. T may still supply an independent starting point.
    Replace,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum PublishedState {
    Unchanged,
    Replace,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateRefreshBaseline {
    /// Old groups and their delete positions are always taken at this head.
    pub head: Option<i64>,
    pub latest: Option<AggregateStateRecord>,
    /// One whole source endpoint vector. Absence requires full source computation.
    pub from: Option<Vec<PublicationInput>>,
    published: PublishedState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateStateWrite {
    None,
    Incremental,
    Complete,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateResultPublication {
    NoChange,
    AdvanceProgress { state_snapshot: i64 },
    ApplyChanges { from_state_snapshot: i64 },
    Replace,
}

/// Whether read policies shaped the rows that this publication leaves visible.
/// Progress keeps the stored rows and their mark. Every other publication
/// writes rows computed under the policies of the current refresh.
pub fn visible_rows_policy_applied(
    technique: MvRefreshPublicationTechnique,
    stored: &BindingDocument,
    current: &BindingDocument,
) -> bool {
    let author = match technique {
        MvRefreshPublicationTechnique::MetadataOnly => stored,
        MvRefreshPublicationTechnique::Full | MvRefreshPublicationTechnique::Incremental => current,
    };
    author.view.as_ref().is_some_and(|view| view.policy_applied)
}

impl AggregateRefreshBaseline {
    pub fn aligned(&self) -> bool {
        self.published == PublishedState::Unchanged
    }

    /// A marked S author also owns its aligned T. An independent head
    /// instead has to pass the exact author check in require_view_generation.
    pub fn disallow_aligned_reuse(&mut self) {
        if self.aligned() {
            self.from = None;
        }
    }

    pub fn observe(
        target: AggregateRefreshTarget<'_>,
        observation: &ConnectorAggregateStateObservation,
    ) -> Result<Self, MvDocumentError> {
        let head = observation.current.current_snapshot;
        let latest = match &observation.head {
            ConnectorAggregateStateHead::Proven(snapshot) if head.is_some() => {
                let record = decode_aggregate_state_record(&snapshot.record)?;
                resolve_aggregate_state_layout(&observation.current, record.layout)?;
                Some(record)
            }
            ConnectorAggregateStateHead::Empty if head.is_none() => None,
            ConnectorAggregateStateHead::Unproven if head.is_some() => None,
            _ => return Err(invalid("aggregate state proof and observed main disagree")),
        };
        let (from, published) = match target {
            AggregateRefreshTarget::FirstRefresh | AggregateRefreshTarget::Replace => (
                latest.as_ref().map(|record| record.to.clone()),
                PublishedState::Replace,
            ),
            AggregateRefreshTarget::Published(publication) => {
                publication
                    .state_snapshot
                    .ok_or_else(|| invalid("private aggregate publication lacks state snapshot"))?;
                let published = published_state(observation)?;
                let from = match published {
                    // S can advance its endpoints without changing the T record.
                    PublishedState::Unchanged => Some(publication.inputs.clone()),
                    _ => latest.as_ref().map(|record| record.to.clone()),
                };
                (from, published)
            }
        };
        Ok(Self {
            head,
            latest,
            from,
            published,
        })
    }

    // Design: ADR-0410 (docs/adr/ADR-0410-evaluate-materialized-view-freshness-and-aggregate-recovery-against-source-bindings.md)
    /// Keep the physical T head for its next conditional write. A leading
    /// state supplies its own source endpoints only when its author used the
    /// exact current B, independently of the binding used by the visible P.
    pub fn require_view_generation(
        &mut self,
        binding_revision: DocumentIdentity,
        binding: &BindingDocument,
        first_publication: bool,
        current_view_version_id: i32,
        published_view_version_id: Option<i32>,
        published_binding_matches: bool,
    ) -> Result<(), MvDocumentError> {
        let generation = AggregateStateGeneration::from_binding(binding)?;
        // A leading T with the same policy-marked B may have been produced
        // under another caller. A different B cannot supply a continuation
        // either. Keep the actual physical head as the conditional write base.
        if binding
            .view
            .as_ref()
            .is_some_and(|view| view.policy_applied)
        {
            self.from = None;
            self.published = PublishedState::Replace;
            return Ok(());
        }
        let Some(latest) = self
            .latest
            .as_ref()
            .filter(|latest| generation == latest.generation)
        else {
            self.from = None;
            self.published = PublishedState::Replace;
            return Ok(());
        };
        let publication_matches = published_view_version_id == Some(current_view_version_id);
        let aligned = matches!(self.published, PublishedState::Unchanged);
        if aligned && publication_matches && published_binding_matches {
            // P can carry a COMMENT version or a mapping for a newly added
            // field without rewriting T. Only a compatible P owns that progress.
            return Ok(());
        }

        // Without an applicable P, only an independently proved T can supply
        // endpoints. An incompatible binding can be recomputed. Corruption
        // within the exact binding must still be reported to the statement.
        self.published = PublishedState::Replace;
        if latest.view_version_id != current_view_version_id
            || latest.binding != binding_revision
            || ((first_publication || !publication_matches)
                && latest.update != AggregateStateUpdate::Complete)
        {
            self.from = None;
        } else {
            latest.validate_against_binding(binding_revision, binding)?;
            // Even an aligned P may have advanced past the state record.
            self.from = Some(latest.to.clone());
        }
        Ok(())
    }

    // Design: ADR-0333 (docs/adr/ADR-0333-verify-materialized-view-refreshes-within-the-statement.md)
    pub fn effects(
        &self,
        write: AggregateStateWrite,
        same_source_endpoints: bool,
        ordinary_refresh: bool,
    ) -> Result<AggregateResultPublication, MvDocumentError> {
        use AggregateResultPublication as Publication;
        use AggregateStateWrite as Write;

        let publication = match write {
            Write::Complete => Publication::Replace,
            Write::None | Write::Incremental => {
                let (Some(head), Some(_)) = (self.head, &self.from) else {
                    return Err(invalid(
                        "aggregate refresh requires a full source computation",
                    ));
                };
                // Only an aligned result can consume a T delta. Use the
                // observed head even when P refers to an equivalent ancestor.
                if !matches!(self.published, PublishedState::Unchanged) {
                    Publication::Replace
                } else if write == Write::Incremental {
                    Publication::ApplyChanges {
                        from_state_snapshot: head,
                    }
                } else if same_source_endpoints && ordinary_refresh {
                    Publication::NoChange
                } else {
                    Publication::AdvanceProgress {
                        state_snapshot: head,
                    }
                }
            }
        };
        Ok(publication)
    }
}

fn published_state(
    observation: &ConnectorAggregateStateObservation,
) -> Result<PublishedState, MvDocumentError> {
    match &observation.history {
        ConnectorAggregateStateHistory::Unchanged => {
            if matches!(observation.head, ConnectorAggregateStateHead::Proven(_)) {
                Ok(PublishedState::Unchanged)
            } else {
                Ok(PublishedState::Replace)
            }
        }
        ConnectorAggregateStateHistory::Incomplete => Ok(PublishedState::Replace),
        ConnectorAggregateStateHistory::NoPublication => Err(invalid(
            "aggregate state observation lacks the requested publication window",
        )),
        ConnectorAggregateStateHistory::Changes(changes) => {
            for change in changes {
                let record = decode_aggregate_state_record(&change.record)?;
                resolve_aggregate_state_layout(&observation.current, record.layout)?;
            }
            let ConnectorAggregateStateHead::Proven(proven) = &observation.head else {
                return Ok(PublishedState::Replace);
            };
            if changes.last() != Some(proven) {
                return Err(invalid(
                    "aggregate state history does not reach the latest state",
                ));
            }
            Ok(PublishedState::Replace)
        }
    }
}

fn invalid(message: &'static str) -> MvDocumentError {
    MvDocumentError::Contract(message.into())
}

#[cfg(test)]
mod tests;
