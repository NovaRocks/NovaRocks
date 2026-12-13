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
    /// S lacks an applicable P and the original statement can fully refresh.
    Replace,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AggregateStateWindow {
    pub from: i64,
    pub to: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum PublishedState {
    Unchanged(i64),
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
    /// Validate against the statement's exact S before issuing a T write.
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
        let (from, published) = match (target, latest.as_ref()) {
            (AggregateRefreshTarget::Replace, _) | (_, None) => (None, PublishedState::Replace),
            (AggregateRefreshTarget::FirstRefresh, Some(latest)) => {
                (Some(latest.to.clone()), PublishedState::Replace)
            }
            (AggregateRefreshTarget::Published(publication), Some(latest)) => {
                let start = publication
                    .state_snapshot
                    .ok_or_else(|| invalid("private aggregate publication lacks state snapshot"))?;
                let published = published_state(observation, start)?;
                let from = match published {
                    PublishedState::Unchanged(_) => &publication.inputs,
                    _ => &latest.to,
                };
                (Some(from.clone()), published)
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
        let exact_published_state = matches!(self.published, PublishedState::Unchanged(_));
        let publication_matches = published_view_version_id == Some(current_view_version_id);
        if exact_published_state && publication_matches {
            // A successful COMMENT carry changes only the published V version.
            return Ok(());
        }
        if exact_published_state {
            self.published = PublishedState::Replace;
            self.from = None;
            return Ok(());
        }
        if latest.view_version_id != current_view_version_id
            || ((first_publication || !publication_matches)
                && latest.update != AggregateStateUpdate::Complete)
            || latest
                .validate_against_binding(binding_revision, binding)
                .is_err()
        {
            // Preserve an already proved leading window for withdrawal verification.
            self.from = None;
        } else if !publication_matches {
            self.published = PublishedState::Replace;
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

        if matches!(write, Write::None | Write::Incremental) && self.from.is_none() {
            return Err(invalid(
                "aggregate refresh requires a full source computation",
            ));
        }
        let verify_before_state_write = match (&self.published, write) {
            (PublishedState::Incremental(window), Write::Incremental | Write::Complete) => {
                Some(*window)
            }
            _ => None,
        };
        let publication = match (&self.published, write) {
            (_, Write::Complete | Write::ExplicitRebuild) | (PublishedState::Replace, _) => {
                Publication::Replace
            }
            (PublishedState::Unchanged(_), Write::None)
                if same_source_endpoints && ordinary_refresh =>
            {
                Publication::NoChange
            }
            (PublishedState::Unchanged(state_snapshot), Write::None) => {
                Publication::AdvanceProgress {
                    state_snapshot: *state_snapshot,
                }
            }
            (PublishedState::Unchanged(from), Write::Incremental)
            | (PublishedState::Incremental(AggregateStateWindow { from, .. }), _) => {
                Publication::ApplyChanges {
                    from_state_snapshot: *from,
                }
            }
        };
        Ok(AggregateRefreshEffects {
            verify_before_state_write,
            publication,
        })
    }
}

fn published_state(
    observation: &ConnectorAggregateStateObservation,
    start: i64,
) -> Result<PublishedState, MvDocumentError> {
    match &observation.history {
        ConnectorAggregateStateHistory::Unchanged => Ok(PublishedState::Unchanged(start)),
        ConnectorAggregateStateHistory::Incomplete => Ok(PublishedState::Replace),
        ConnectorAggregateStateHistory::NoPublication => Err(invalid(
            "aggregate state observation lacks the requested publication window",
        )),
        ConnectorAggregateStateHistory::Changes(changes) => {
            let ConnectorAggregateStateHead::Proven(proven) = &observation.head else {
                return Err(invalid("aggregate state history has no proved head"));
            };
            if changes.last() != Some(proven) {
                return Err(invalid(
                    "aggregate state history does not reach the latest state",
                ));
            }
            let mut complete = false;
            for change in changes {
                let record = decode_aggregate_state_record(&change.record)?;
                resolve_aggregate_state_layout(&observation.current, record.layout)?;
                complete |= record.update == AggregateStateUpdate::Complete;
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
mod tests {
    use super::*;

    #[test]
    fn leading_state_must_have_used_the_current_complete_name_mapping() {
        use crate::persistence::{
            aggregate_state::{AggregateStateBinding, AggregateStateLayoutReference},
            codec::keyed::encode_binding,
            exact_revision::{persist_exact_connector_revision, restore_persisted_object},
            identity::DocumentRevision,
            keyed_documents::keyed_view_fixture,
            test_support::{MvDocumentFixture, fixture_public_view, prepare_fixture_view_binding},
        };
        use bytes::Bytes;
        use novarocks_connector_api::connector::aggregate_state_table_name;
        use novarocks_connector_types::{
            ConnectorExactSemanticRevision, ConnectorMutationOperationId, ConnectorProviderId,
        };
        use uuid::Uuid;

        let layout = AggregateStateLayoutReference {
            revision: DocumentIdentity::from_bytes([1; 32]),
            digest: DocumentRevision::from_canonical_bytes(b"layout"),
        };
        let operation = ConnectorMutationOperationId::from_bytes([2; 16]);
        let fixture = MvDocumentFixture::aggregate();
        let (_, storage, _) = keyed_view_fixture(Some(5), true);
        let public = fixture_public_view(
            &storage.table,
            &fixture.definition,
            &fixture.binding,
            &fixture.interpretation,
        );
        let mut binding = fixture.binding;
        prepare_fixture_view_binding(&mut binding, &public).unwrap();
        binding.aggregate_state = Some(AggregateStateBinding {
            table_name: aggregate_state_table_name(operation),
            table_uuid: Uuid::from_bytes([3; 16]),
            storage_uuid: Uuid::from_bytes([4; 16]),
            layout,
        });
        let mut original = binding.clone();
        original.occurrences[0].complete_name_mapping = Some(Bytes::from_static(b"old map"));
        binding.occurrences[0].complete_name_mapping = Some(Bytes::from_static(b"new map"));
        let identity = |document: &BindingDocument| {
            DocumentIdentity::from_bytes(*encode_binding(document).unwrap().revision().as_bytes())
        };
        let endpoint = |snapshot| {
            binding
                .occurrences
                .iter()
                .map(|occurrence| {
                    let object = restore_persisted_object(&occurrence.object_id).unwrap();
                    let revision =
                        ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                            ConnectorProviderId::parse("iceberg").unwrap(),
                            &object,
                            Some(snapshot),
                        )
                        .unwrap();
                    let (object_id, data_version) =
                        persist_exact_connector_revision(&revision).unwrap();
                    PublicationInput {
                        relation_occurrence_id: occurrence.occurrence_id,
                        object_id,
                        native_data_version: data_version,
                    }
                })
                .collect::<Vec<_>>()
        };
        let window = AggregateStateWindow { from: 5, to: 6 };
        let mut baseline = AggregateRefreshBaseline {
            head: Some(6),
            latest: Some(AggregateStateRecord {
                generation: AggregateStateGeneration::from_binding(&original).unwrap(),
                view_version_id: 1,
                operation,
                update: AggregateStateUpdate::Incremental,
                binding: identity(&original),
                layout,
                from: Some(endpoint(10)),
                to: endpoint(11),
            }),
            from: Some(endpoint(11)),
            published: PublishedState::Incremental(window),
        };
        let mut missing_view = original.clone();
        missing_view.view = None;
        assert!(
            baseline
                .require_view_generation(identity(&original), &missing_view, false, 1, Some(1))
                .is_err()
        );
        let mut exact = baseline.clone();
        exact
            .require_view_generation(identity(&original), &original, false, 1, Some(1))
            .unwrap();
        assert_eq!(exact.from, baseline.from);

        baseline
            .require_view_generation(identity(&binding), &binding, false, 1, Some(1))
            .unwrap();
        assert!(baseline.from.is_none());
        assert_eq!(baseline.head, Some(window.to));
        assert!(
            baseline
                .effects(AggregateStateWrite::None, true, true)
                .is_err()
        );
        assert_eq!(
            baseline
                .effects(AggregateStateWrite::Complete, false, true)
                .unwrap(),
            AggregateRefreshEffects {
                verify_before_state_write: Some(window),
                publication: AggregateResultPublication::Replace,
            }
        );
    }

    #[test]
    fn replayable_prefix_is_checked_before_either_kind_of_new_state_write() {
        let window = AggregateStateWindow { from: 5, to: 6 };
        let baseline = AggregateRefreshBaseline {
            head: Some(6),
            latest: None,
            from: Some(Vec::new()),
            published: PublishedState::Incremental(window),
        };
        assert_eq!(
            baseline
                .effects(AggregateStateWrite::Incremental, false, true)
                .unwrap(),
            AggregateRefreshEffects {
                verify_before_state_write: Some(window),
                publication: AggregateResultPublication::ApplyChanges {
                    from_state_snapshot: 5
                },
            }
        );
        assert_eq!(
            baseline
                .effects(AggregateStateWrite::Complete, false, true)
                .unwrap(),
            AggregateRefreshEffects {
                verify_before_state_write: Some(window),
                publication: AggregateResultPublication::Replace,
            }
        );
        assert_eq!(
            baseline
                .effects(AggregateStateWrite::None, true, true)
                .unwrap(),
            AggregateRefreshEffects {
                verify_before_state_write: None,
                publication: AggregateResultPublication::ApplyChanges {
                    from_state_snapshot: 5
                },
            }
        );
        assert_eq!(
            baseline
                .effects(AggregateStateWrite::ExplicitRebuild, false, false)
                .unwrap(),
            AggregateRefreshEffects {
                verify_before_state_write: None,
                publication: AggregateResultPublication::Replace,
            }
        );
    }

    #[test]
    fn a_content_preserving_rewrite_keeps_the_published_state_for_no_data_changes() {
        let baseline = AggregateRefreshBaseline {
            head: Some(7),
            latest: None,
            from: Some(Vec::new()),
            published: PublishedState::Unchanged(5),
        };
        let unchanged = baseline
            .effects(AggregateStateWrite::None, true, true)
            .unwrap();
        assert_eq!(unchanged.publication, AggregateResultPublication::NoChange);
        let progress = baseline
            .effects(AggregateStateWrite::None, false, true)
            .unwrap();
        assert_eq!(
            progress.publication,
            AggregateResultPublication::AdvanceProgress { state_snapshot: 5 },
        );
        assert_eq!(baseline.head, Some(7));
    }

    #[test]
    fn incomplete_but_proved_state_history_uses_a_full_result_replacement() {
        let mut baseline = AggregateRefreshBaseline {
            head: Some(7),
            latest: None,
            from: Some(Vec::new()),
            published: PublishedState::Replace,
        };
        let effect = baseline
            .effects(AggregateStateWrite::None, true, true)
            .unwrap();
        assert_eq!(effect.publication, AggregateResultPublication::Replace);
        baseline.from = None;
        assert!(
            baseline
                .effects(AggregateStateWrite::None, true, true)
                .is_err()
        );
        assert!(
            baseline
                .effects(AggregateStateWrite::Complete, true, true)
                .is_ok()
        );
    }
}
