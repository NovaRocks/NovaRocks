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

//! Pure publication freshness. Observation does not grant scheduling legality.

use crate::persistence::codec::{
    BindingDocument, BindingOccurrence, PublicationInput, SourceEndpointVisibility,
    keyed::DataVersionFormat,
};
use crate::persistence::exact_revision::{
    persist_exact_connector_revision, restore_exact_query_revision,
};
use crate::persistence::identity::{NativeDataVersion, ObjectIdentity};
use novarocks_failure_contract::SharedFailureCause;
use novarocks_spi::connector::{
    ConnectorCanonicalReadPoint, ConnectorError, ConnectorExactSemanticRevision,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug)]
pub enum MvSourceState {
    Present {
        object_id: ObjectIdentity,
        native_data_version: NativeDataVersion,
    },
    Missing {
        cause: SharedFailureCause,
    },
}
#[derive(Clone, Debug)]
pub struct MvSourceObservation {
    pub relation_occurrence_id: u32,
    pub state: MvSourceState,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvPublicationFreshness {
    Fresh,
    Stale,
}
impl MvPublicationFreshness {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fresh => "FRESH",
            Self::Stale => "STALE",
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvObservationCoverageError;
impl std::fmt::Display for MvObservationCoverageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MV source observations must cover every definition occurrence exactly once")
    }
}
impl std::error::Error for MvObservationCoverageError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvRowVisibility {
    Equivalent,
    Unproven,
}

/// Compare the provider's complete name mapping from an applicable publication's
/// own B with an authenticated current binding. A consumed-field check alone
/// misses the fields used to apply equality deletes, including for COUNT(*).
/// The authenticated observations may name different source snapshots. The
/// caller remains responsible for proving their data equivalence or difference.
pub fn mv_row_visibility(
    published: &[BindingOccurrence],
    current: &[BindingOccurrence],
) -> Result<MvRowVisibility, MvObservationCoverageError> {
    let observed = current
        .iter()
        .map(|entry| (entry.occurrence_id, entry))
        .collect::<BTreeMap<_, _>>();
    let expected = published
        .iter()
        .map(|entry| entry.occurrence_id)
        .collect::<BTreeSet<_>>();
    if expected.len() != published.len()
        || observed.len() != current.len()
        || !expected.iter().copied().eq(observed.keys().copied())
    {
        return Err(MvObservationCoverageError);
    }
    let equivalent = published.iter().all(|previous| {
        let current = observed[&previous.occurrence_id];
        previous.object_id == current.object_id
            && previous.selection == current.selection
            && previous.data_version == current.data_version
            && previous.facts.object == current.facts.object
            && previous.endpoint_visibility.is_some()
            && current.endpoint_visibility.is_some()
            && previous.complete_name_mapping == current.complete_name_mapping
    });
    Ok(if equivalent {
        MvRowVisibility::Equivalent
    } else {
        MvRowVisibility::Unproven
    })
}

/// Check that the source revision belongs to this binding. Its snapshot is
/// carried by the publication or the live provider observation.
pub fn binding_covers_source_revision(
    occurrence: &BindingOccurrence,
    revision: &ConnectorExactSemanticRevision,
) -> Result<bool, ConnectorError> {
    let (object, _) = persist_exact_connector_revision(revision)?;
    Ok(object == occurrence.object_id
        && occurrence.endpoint_visibility == Some(SourceEndpointVisibility::Unproven)
        && DataVersionFormat::from_issued_fact(revision.data_version())
            .is_ok_and(|format| format == occurrence.data_version)
        && matches!(
            revision.canonical_read_point(),
            Some(ConnectorCanonicalReadPoint::Snapshot(_))
        ))
}

/// Compare the exact consumed read declarations, resolved SQL field uses,
/// output contract, ordinary views, and actual nested MV publications. The
/// original publication authenticates `published`, and a statement's own
/// catalog observations authenticate `current`.
pub fn mv_read_binding_matches(published: &BindingDocument, current: &BindingDocument) -> bool {
    let (Some(previous), Some(next)) = (&published.view, &current.view) else {
        return false;
    };
    previous.view_uuid == next.view_uuid
        && previous.definition_digest == next.definition_digest
        && published.digests() == current.digests()
        && mv_row_visibility(&published.occurrences, &current.occurrences)
            == Ok(MvRowVisibility::Equivalent)
}

/// Check one exact P input and the current observation against their B declarations.
/// The caller may use the returned From revision for a Provider change window.
pub fn mv_read_source_from_revision(
    published: &BindingOccurrence,
    input: &PublicationInput,
    current: &BindingOccurrence,
    to: &ConnectorExactSemanticRevision,
) -> Result<Option<ConnectorExactSemanticRevision>, ConnectorError> {
    if published.occurrence_id != input.relation_occurrence_id
        || current.occurrence_id != published.occurrence_id
        || !binding_covers_source_revision(current, to)?
    {
        return Ok(None);
    }
    let from = restore_exact_query_revision(&input.object_id, &input.native_data_version)?;
    if from.object_identity() != to.object_identity()
        || !binding_covers_source_revision(published, &from)?
    {
        return Ok(None);
    }
    Ok(Some(from))
}

pub fn exact_inputs_match(published: &[PublicationInput], current: &[PublicationInput]) -> bool {
    let by_occurrence = current
        .iter()
        .map(|input| (input.relation_occurrence_id, input))
        .collect::<BTreeMap<_, _>>();
    let published_ids = published
        .iter()
        .map(|input| input.relation_occurrence_id)
        .collect::<BTreeSet<_>>();
    published.len() == current.len()
        && by_occurrence.len() == current.len()
        && published_ids.len() == published.len()
        && published
            .iter()
            .all(|input| by_occurrence.get(&input.relation_occurrence_id).copied() == Some(input))
}

pub fn mv_publication_freshness(
    publication: Option<&[PublicationInput]>,
    occurrences: &[BindingOccurrence],
    observed: &[MvSourceObservation],
) -> Result<MvPublicationFreshness, MvObservationCoverageError> {
    let expected = occurrences
        .iter()
        .map(|item| item.occurrence_id)
        .collect::<BTreeSet<_>>();
    let seen = observed
        .iter()
        .map(|item| item.relation_occurrence_id)
        .collect::<BTreeSet<_>>();
    if expected.len() != occurrences.len() || seen.len() != observed.len() || seen != expected {
        return Err(MvObservationCoverageError);
    }
    let Some(publication) = publication else {
        return Ok(MvPublicationFreshness::Stale);
    };
    let mut current = Vec::with_capacity(observed.len());
    for observation in observed {
        let MvSourceState::Present {
            object_id,
            native_data_version,
        } = &observation.state
        else {
            return Ok(MvPublicationFreshness::Stale);
        };
        current.push(PublicationInput {
            relation_occurrence_id: observation.relation_occurrence_id,
            object_id: object_id.clone(),
            native_data_version: native_data_version.clone(),
        });
    }
    Ok(if exact_inputs_match(publication, &current) {
        MvPublicationFreshness::Fresh
    } else {
        MvPublicationFreshness::Stale
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::test_support::relation;
    use novarocks_spi::connector::{ConnectorError, ConnectorErrorKind};
    fn occurrence(id: u32) -> BindingOccurrence {
        let mut occurrence = relation(id, 1, "t");
        occurrence.object_id = ObjectIdentity::try_new(vec![1]).unwrap();
        occurrence
    }
    fn input(object: u8, version: u8) -> PublicationInput {
        PublicationInput {
            relation_occurrence_id: 1,
            object_id: ObjectIdentity::try_new(vec![object]).unwrap(),
            native_data_version: NativeDataVersion::try_new(vec![version]).unwrap(),
        }
    }
    fn present(input: PublicationInput) -> MvSourceObservation {
        MvSourceObservation {
            relation_occurrence_id: input.relation_occurrence_id,
            state: MvSourceState::Present {
                object_id: input.object_id,
                native_data_version: input.native_data_version,
            },
        }
    }

    #[test]
    fn row_visibility_uses_full_mapping_even_for_count_star() {
        let mut published = occurrence(1);
        published.paths.clear();
        published.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
        published.complete_name_mapping = Some(bytes::Bytes::from_static(b"mapping"));
        let mut current = published.clone();
        assert_eq!(
            mv_row_visibility(&[published.clone()], &[current.clone()]),
            Ok(MvRowVisibility::Equivalent)
        );
        current.complete_name_mapping = Some(bytes::Bytes::from_static(b"mapping changed"));
        assert_eq!(
            mv_row_visibility(&[published.clone()], &[current]),
            Ok(MvRowVisibility::Unproven)
        );
        assert_eq!(
            mv_row_visibility(
                &[published.clone(), published.clone()],
                &[published.clone(), published]
            ),
            Err(MvObservationCoverageError)
        );
    }

    #[test]
    fn binding_checks_the_object_and_each_publication_carries_its_own_snapshot() {
        use novarocks_spi::connector::{ConnectorProviderId, ConnectorTableObjectId};
        let object =
            ConnectorTableObjectId::try_new(bytes::Bytes::from_static(b"iceberg object")).unwrap();
        let revision = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            ConnectorProviderId::parse("iceberg").unwrap(),
            &object,
            Some(17),
        )
        .unwrap();
        let (object_id, native_data_version) = persist_exact_connector_revision(&revision).unwrap();
        let mut published = occurrence(1);
        published.object_id = object_id.clone();
        published.data_version =
            DataVersionFormat::from_issued_fact(revision.data_version()).unwrap();
        published.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
        let input = PublicationInput {
            relation_occurrence_id: 1,
            object_id,
            native_data_version,
        };
        assert_eq!(
            mv_read_source_from_revision(&published, &input, &published, &revision).unwrap(),
            Some(revision.clone())
        );
        let advanced = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            ConnectorProviderId::parse("iceberg").unwrap(),
            &object,
            Some(18),
        )
        .unwrap();
        assert_eq!(
            mv_read_source_from_revision(&published, &input, &published, &advanced).unwrap(),
            Some(revision)
        );
        let mut current = published.clone();
        current.endpoint_visibility = None;
        assert_eq!(
            mv_read_source_from_revision(&published, &input, &current, &advanced).unwrap(),
            None
        );
    }
    #[test]
    fn freshness_compares_exact_publication_facts_and_requires_complete_coverage() {
        let occurrences = [occurrence(1)];
        let published = [input(1, 1)];
        assert_eq!(
            mv_publication_freshness(None, &occurrences, &[present(input(1, 1))]).unwrap(),
            MvPublicationFreshness::Stale
        );
        assert_eq!(
            mv_publication_freshness(Some(&published), &occurrences, &[present(input(1, 1))])
                .unwrap(),
            MvPublicationFreshness::Fresh
        );
        for changed in [input(1, 2), input(2, 1)] {
            assert_eq!(
                mv_publication_freshness(Some(&published), &occurrences, &[present(changed)])
                    .unwrap(),
                MvPublicationFreshness::Stale
            );
        }
        let missing = MvSourceObservation {
            relation_occurrence_id: 1,
            state: MvSourceState::Missing {
                cause: SharedFailureCause::new(ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    "original missing",
                )),
            },
        };
        assert_eq!(
            mv_publication_freshness(Some(&published), &occurrences, &[missing]).unwrap(),
            MvPublicationFreshness::Stale
        );
        assert!(mv_publication_freshness(None, &occurrences, &[]).is_err());
        assert!(
            mv_publication_freshness(
                Some(&published),
                &occurrences,
                &[present(input(1, 1)), present(input(1, 1))]
            )
            .is_err()
        );
        let mut unknown = present(input(1, 1));
        unknown.relation_occurrence_id = 2;
        assert!(mv_publication_freshness(Some(&published), &occurrences, &[unknown]).is_err());
    }
}
