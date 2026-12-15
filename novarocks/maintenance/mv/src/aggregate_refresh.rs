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
//! observation. The provider establishes identity and ancestry. The original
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

pub enum AggregateRefreshTarget<'a> {
    FirstRefresh,
    Published(&'a KeyedPublicationDocument),
    /// S lacks an applicable P. T may still supply an independent starting point.
    Replace,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AggregateStateWindow {
    pub from: i64,
    pub to: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum PublishedState {
    Unchanged,
    Incremental(AggregateStateWindow),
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
    ExplicitRebuild,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateResultPublication {
    NoChange,
    AdvanceProgress { state_snapshot: i64 },
    ApplyChanges { from_state_snapshot: i64 },
    Replace,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AggregateRefreshEffects {
    pub verify_before_state_write: Option<AggregateStateWindow>,
    pub publication: AggregateResultPublication,
}

impl AggregateRefreshBaseline {
    pub const fn for_replacement() -> Self {
        Self {
            head: None,
            latest: None,
            from: None,
            published: PublishedState::Replace,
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
                let start = publication
                    .state_snapshot
                    .ok_or_else(|| invalid("private aggregate publication lacks state snapshot"))?;
                let published = published_state(observation, start)?;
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
    ) -> Result<(), MvDocumentError> {
        let generation = AggregateStateGeneration::from_binding(binding)?;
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
        if aligned && publication_matches {
            // A successful COMMENT carry changes only the published V version.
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
            if aligned {
                // The publication lost eligibility. Its progress may be
                // ahead of the independently proved state record.
                self.from = Some(latest.to.clone());
            }
        }
        Ok(())
    }

    pub fn effects(
        &self,
        write: AggregateStateWrite,
        same_source_endpoints: bool,
        ordinary_refresh: bool,
    ) -> Result<AggregateRefreshEffects, MvDocumentError> {
        use AggregateResultPublication as Publication;
        use AggregateStateWrite as Write;

        let publication = match write {
            Write::Complete | Write::ExplicitRebuild => Publication::Replace,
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
        Ok(AggregateRefreshEffects {
            verify_before_state_write: None,
            publication,
        })
    }
}

fn published_state(
    observation: &ConnectorAggregateStateObservation,
    start: i64,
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
            let mut complete = false;
            for change in changes {
                let record = decode_aggregate_state_record(&change.record)?;
                resolve_aggregate_state_layout(&observation.current, record.layout)?;
                complete |= record.update == AggregateStateUpdate::Complete;
            }
            let ConnectorAggregateStateHead::Proven(proven) = &observation.head else {
                return Ok(PublishedState::Replace);
            };
            if changes.last() != Some(proven) {
                return Err(invalid(
                    "aggregate state history does not reach the latest state",
                ));
            }
            if complete {
                return Ok(PublishedState::Replace);
            }
            Ok(PublishedState::Incremental(AggregateStateWindow {
                from: start,
                to: observation
                    .current
                    .current_snapshot
                    .expect("proved state has main"),
            }))
        }
    }
}

fn invalid(message: &'static str) -> MvDocumentError {
    MvDocumentError::Contract(message.into())
}

#[cfg(test)]
mod tests;
