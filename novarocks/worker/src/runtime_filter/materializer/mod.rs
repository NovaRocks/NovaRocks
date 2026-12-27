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

//! Backend admission and materialization of Execution-owned contributions.

pub mod bitset;
pub mod bloom;
pub mod range;

use std::sync::Arc;

use arrow::datatypes::DataType;

use novarocks_execution::runtime_filter::{
    LogicalVersion, RuntimeFilterMembershipSchema, contribution::ValueDomainDelta,
};

use crate::runtime_filter::artifact as worker_artifact;
use crate::runtime_filter::artifact::{
    ArtifactBundle, ArtifactContractError, ArtifactKind, ConsumerArtifactProfile,
};
use crate::runtime_filter::codec::leaf::{self, ArtifactCodecError, ArtifactDecodeExpectations};

#[derive(Clone, Debug)]
pub struct MaterializationAdmission {
    max_artifact_bytes: usize,
    retained_budget: Arc<worker_artifact::ArtifactRetainedBudget>,
    scratch_budget: Arc<worker_artifact::ArtifactScratchBudget>,
}

impl MaterializationAdmission {
    pub fn new(max_artifact_bytes: usize) -> Self {
        Self {
            max_artifact_bytes,
            retained_budget: Arc::new(worker_artifact::ArtifactRetainedBudget::new(
                max_artifact_bytes,
            )),
            scratch_budget: Arc::new(worker_artifact::ArtifactScratchBudget::new(
                max_artifact_bytes,
            )),
        }
    }
    pub const fn max_artifact_bytes(&self) -> usize {
        self.max_artifact_bytes
    }
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub fn with_retained_budget(
        max_artifact_bytes: usize,
        retained_budget: Arc<worker_artifact::ArtifactRetainedBudget>,
    ) -> Self {
        Self {
            max_artifact_bytes,
            retained_budget,
            scratch_budget: Arc::new(worker_artifact::ArtifactScratchBudget::new(
                max_artifact_bytes,
            )),
        }
    }
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub fn with_budgets(
        max_artifact_bytes: usize,
        retained_budget: Arc<worker_artifact::ArtifactRetainedBudget>,
        scratch_budget: Arc<worker_artifact::ArtifactScratchBudget>,
    ) -> Self {
        Self {
            max_artifact_bytes,
            retained_budget,
            scratch_budget,
        }
    }
    fn retain(
        &self,
        profile: &ConsumerArtifactProfile,
        artifacts: &[(ArtifactKind, Arc<worker_artifact::PhysicalArtifact>)],
    ) -> Result<Arc<worker_artifact::ArtifactRetention>, ArtifactContractError> {
        let bytes = ArtifactBundle::accounted_resident_bytes(profile, artifacts)?;
        self.retained_budget.try_acquire(bytes).map(Arc::new)
    }
    pub(super) fn reserve_scratch(
        &self,
        bytes: usize,
    ) -> Result<Arc<worker_artifact::ArtifactScratchReservation>, ArtifactContractError> {
        self.scratch_budget.try_acquire(bytes).map(Arc::new)
    }
}

#[derive(Clone, Debug)]
pub enum MaterializationOutcome {
    Published(Arc<ArtifactBundle>),
    Unsupported(NoAcceptedRepresentation),
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    Unavailable(MaterializationUnavailable),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NoAcceptedRepresentation {
    NoAcceptedRepresentation,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MaterializationUnavailable {
    ResourceLimit,
    MaterializationFailed,
}

/// Lower bound for the existing exact membership admission. All authorized
/// profiles must admit at least this much encoded and resident data. Final
/// admission also checks the real profile and scratch space.
pub(super) fn membership_exact_minimum_bytes(
    schema: &RuntimeFilterMembershipSchema,
    membership_values_bytes: usize,
    key_count: usize,
    contains_null: bool,
) -> Result<usize, ArtifactCodecError> {
    let is_empty = key_count == 0 && !contains_null;
    let leaf_bytes = leaf::membership_leaf_encoded_len(schema, membership_values_bytes, is_empty)?;
    let text_key_count = if matches!(schema.data_type(), DataType::Utf8 | DataType::Utf8View) {
        key_count
    } else {
        0
    };
    ArtifactBundle::single_membership_minimum_bytes(leaf_bytes, text_key_count)
        .map_err(|_| ArtifactCodecError::LengthOverflow)
}

pub fn materialize_membership(
    channel_id: u32,
    domain: &ValueDomainDelta,
    schema: &RuntimeFilterMembershipSchema,
    logical_version: LogicalVersion,
    profile: &ConsumerArtifactProfile,
    admission: MaterializationAdmission,
) -> MaterializationOutcome {
    let required = if domain.values().is_empty() && !domain.contains_null() {
        ArtifactKind::EmptyDomain
    } else {
        ArtifactKind::ValueSet
    };
    if !profile.accepts(required) {
        return MaterializationOutcome::Unsupported(
            NoAcceptedRepresentation::NoAcceptedRepresentation,
        );
    }
    let leaf = match leaf::encode_membership_leaf(domain, schema, logical_version) {
        Ok(leaf) => leaf,
        Err(
            ArtifactCodecError::LengthOverflow
            | ArtifactCodecError::ResourceLimit
            | ArtifactCodecError::EncodedSizeExceeded,
        ) => return MaterializationOutcome::Unavailable(MaterializationUnavailable::ResourceLimit),
        Err(_) => {
            return MaterializationOutcome::Unavailable(
                MaterializationUnavailable::MaterializationFailed,
            );
        }
    };
    let _scratch = match admission.reserve_scratch(leaf.len()) {
        Ok(reservation) => reservation,
        Err(_) => {
            return MaterializationOutcome::Unavailable(MaterializationUnavailable::ResourceLimit);
        }
    };
    let artifact = match leaf::decode_leaf(
        &leaf,
        ArtifactDecodeExpectations {
            expected_kind: required,
            schema,
            expected_logical_version: logical_version,
            expected_hash_contract: None,
        },
        admission.max_artifact_bytes(),
    ) {
        Ok(artifact) => artifact,
        Err(
            ArtifactCodecError::EncodedSizeExceeded
            | ArtifactCodecError::LengthOverflow
            | ArtifactCodecError::ResourceLimit,
        ) => return MaterializationOutcome::Unavailable(MaterializationUnavailable::ResourceLimit),
        Err(_) => {
            return MaterializationOutcome::Unavailable(
                MaterializationUnavailable::MaterializationFailed,
            );
        }
    };
    match retain_bundle(
        channel_id,
        logical_version,
        profile,
        vec![(required, artifact)],
        &admission,
    ) {
        Ok(bundle) => MaterializationOutcome::Published(Arc::new(bundle)),
        Err(
            ArtifactContractError::EncodedSizeExceeded
            | ArtifactContractError::LengthOverflow
            | ArtifactContractError::ResidentSizeOverflow
            | ArtifactContractError::RetentionCapacityExceeded,
        ) => MaterializationOutcome::Unavailable(MaterializationUnavailable::ResourceLimit),
        Err(_) => {
            MaterializationOutcome::Unavailable(MaterializationUnavailable::MaterializationFailed)
        }
    }
}

pub(super) fn retain_bundle(
    channel_id: u32,
    logical_version: LogicalVersion,
    profile: &ConsumerArtifactProfile,
    artifacts: Vec<(ArtifactKind, Arc<worker_artifact::PhysicalArtifact>)>,
    admission: &MaterializationAdmission,
) -> Result<ArtifactBundle, ArtifactContractError> {
    let retention = admission.retain(profile, &artifacts)?;
    let artifacts = artifacts
        .into_iter()
        .map(|(kind, artifact)| {
            let artifact = Arc::unwrap_or_clone(artifact).with_retention(retention.clone());
            (kind, Arc::new(artifact))
        })
        .collect();
    ArtifactBundle::new_retained(
        channel_id,
        logical_version,
        profile,
        artifacts,
        admission.max_artifact_bytes(),
        retention,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::DataType;
    use novarocks_execution::runtime_filter::{
        RuntimeFilterNullSemantics, contribution::MembershipValues,
    };
    use std::collections::BTreeSet;

    #[test]
    fn membership_minimum_agrees_with_exact_admission_and_text_resident_index() {
        let profile =
            ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::ValueSet]), None).unwrap();
        let schema = RuntimeFilterMembershipSchema::new(
            &DataType::Utf8,
            RuntimeFilterNullSemantics::NullSafeEqual,
        )
        .unwrap();
        let values = MembershipValues::utf8(["", "a", "å"]);
        let count = 3;
        let values_len = values.encoded_len_for_count(count, 3).unwrap();
        let domain = ValueDomainDelta::new(values, true);
        let lower = membership_exact_minimum_bytes(&schema, values_len, count, true).unwrap();
        let leaf_len = leaf::membership_leaf_encoded_len(&schema, values_len, false).unwrap();
        assert_eq!(
            leaf::encode_membership_leaf(&domain, &schema, LogicalVersion::FIRST)
                .unwrap()
                .len(),
            leaf_len,
        );
        let materialize_at = |limit| {
            materialize_membership(
                7,
                &domain,
                &schema,
                LogicalVersion::FIRST,
                &profile,
                MaterializationAdmission::new(limit),
            )
        };
        let MaterializationOutcome::Published(large) = materialize_at(4096) else {
            panic!("text fixture fits the generous artifact limit");
        };
        let accounted =
            ArtifactBundle::accounted_resident_bytes(&profile, large.artifacts()).unwrap();
        assert!(lower <= accounted);
        assert!(matches!(
            materialize_at(lower - 1),
            MaterializationOutcome::Unavailable(MaterializationUnavailable::ResourceLimit)
        ));
        assert!(matches!(
            materialize_at(accounted),
            MaterializationOutcome::Published(_)
        ));
        assert!(matches!(
            materialize_at(accounted - 1),
            MaterializationOutcome::Unavailable(MaterializationUnavailable::ResourceLimit)
        ));
    }

    #[test]
    fn admission_materializes_empty_domain_without_logical_reimplementation() {
        let profile =
            ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::EmptyDomain]), None)
                .unwrap();
        let schema = RuntimeFilterMembershipSchema::new(
            &DataType::Int64,
            RuntimeFilterNullSemantics::NeverMatches,
        )
        .unwrap();
        let domain = ValueDomainDelta::new(MembershipValues::int64([]), false);
        let MaterializationOutcome::Published(bundle) = materialize_membership(
            7,
            &domain,
            &schema,
            LogicalVersion::FIRST,
            &profile,
            MaterializationAdmission::new(1024),
        ) else {
            panic!("empty domain must be published when accepted")
        };
        assert!(matches!(
            bundle.artifacts(),
            [(ArtifactKind::EmptyDomain, _)]
        ));
    }

    #[test]
    fn admission_does_not_downgrade_an_unaccepted_representation() {
        let profile = ConsumerArtifactProfile::new(
            BTreeSet::from([ArtifactKind::Bloom]),
            Some(worker_artifact::HashContractDigest::new([9; 32])),
        )
        .unwrap();
        let schema = RuntimeFilterMembershipSchema::new(
            &DataType::Int64,
            RuntimeFilterNullSemantics::NeverMatches,
        )
        .unwrap();
        let domain = ValueDomainDelta::new(MembershipValues::int64([1]), false);
        assert!(matches!(
            materialize_membership(
                7,
                &domain,
                &schema,
                LogicalVersion::FIRST,
                &profile,
                MaterializationAdmission::new(1024)
            ),
            MaterializationOutcome::Unsupported(_)
        ));
    }

    #[test]
    fn retained_budget_exhaustion_is_typed_resource_unavailable() {
        let profile =
            ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::EmptyDomain]), None)
                .unwrap();
        let schema = RuntimeFilterMembershipSchema::new(
            &DataType::Int64,
            RuntimeFilterNullSemantics::NeverMatches,
        )
        .unwrap();
        let budget = Arc::new(worker_artifact::ArtifactRetainedBudget::new(1));
        let domain = ValueDomainDelta::new(MembershipValues::int64([]), false);
        assert!(matches!(
            materialize_membership(
                7,
                &domain,
                &schema,
                LogicalVersion::FIRST,
                &profile,
                MaterializationAdmission::with_retained_budget(4096, budget),
            ),
            MaterializationOutcome::Unavailable(MaterializationUnavailable::ResourceLimit)
        ));
    }

    #[test]
    fn scratch_budget_exhaustion_is_typed_resource_unavailable() {
        let profile =
            ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::EmptyDomain]), None)
                .unwrap();
        let schema = RuntimeFilterMembershipSchema::new(
            &DataType::Int64,
            RuntimeFilterNullSemantics::NeverMatches,
        )
        .unwrap();
        let domain = ValueDomainDelta::new(MembershipValues::int64([]), false);
        assert!(matches!(
            materialize_membership(
                7,
                &domain,
                &schema,
                LogicalVersion::FIRST,
                &profile,
                MaterializationAdmission::with_budgets(
                    4096,
                    Arc::new(worker_artifact::ArtifactRetainedBudget::new(4096)),
                    Arc::new(worker_artifact::ArtifactScratchBudget::new(1)),
                ),
            ),
            MaterializationOutcome::Unavailable(MaterializationUnavailable::ResourceLimit)
        ));
    }
    #[test]
    fn membership_cost_sample() {
        use crate::runtime_filter::codec::artifact::{
            ArtifactDecodeExpectation, encode_artifact_bundle,
        };
        use arrow::array::{ArrayRef, Int32Array, StringArray};
        use novarocks_execution::runtime_filter::{
            feedback_domain::RuntimeFilterFeedbackDomain,
            membership::{MembershipCollector, MembershipLimits},
        };
        use std::time::Instant;
        let profile =
            ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::ValueSet]), None).unwrap();
        for (count, text) in [
            (228, 0),
            (229, 0),
            (378, 0),
            (449, 0),
            (900, 0),
            (1000, 0),
            (4096, 0),
            (4097, 0),
            (16384, 0),
            (229, 8),
            (229, 512),
        ] {
            let data: ArrayRef = if text == 0 {
                Arc::new(Int32Array::from_iter_values(1..=count as i32))
            } else {
                Arc::new(StringArray::from_iter_values(
                    (1..=count).map(|i| format!("{i:0text$}")),
                ))
            };
            let schema = RuntimeFilterMembershipSchema::new(
                data.data_type(),
                RuntimeFilterNullSemantics::NeverMatches,
            )
            .unwrap();
            let limits = MembershipLimits::new(1024 * 1024, 65536, 0, |s, b, n, x| {
                membership_exact_minimum_bytes(s, b, n, x).ok()
            });
            let mut set = MembershipCollector::new(schema.clone(), limits).unwrap();
            set.append(&data).unwrap();
            let RuntimeFilterFeedbackDomain::Exact(delta) = set.into_domain() else {
                panic!("fixture fits");
            };
            let values_len = delta
                .values()
                .encoded_len_for_count(count, count * text)
                .unwrap();
            let lower = membership_exact_minimum_bytes(&schema, values_len, count, false).unwrap();
            let materialize = |budget| {
                materialize_membership(
                    7,
                    &delta,
                    &schema,
                    LogicalVersion::FIRST,
                    &profile,
                    MaterializationAdmission::new(budget),
                )
            };
            let MaterializationOutcome::Published(bundle) = materialize(1024 * 1024) else {
                panic!("fixture fits");
            };
            let accounted =
                ArtifactBundle::accounted_resident_bytes(&profile, bundle.artifacts()).unwrap();
            let frame = encode_artifact_bundle(
                &bundle,
                ArtifactDecodeExpectation {
                    profile: &profile,
                    schema: &schema,
                    order_contract: None,
                },
                1024 * 1024,
            )
            .unwrap();
            let published =
                |budget| matches!(materialize(budget), MaterializationOutcome::Published(_));
            eprintln!(
                "artifact ndv={count} text={text} lower={lower} resident={accounted} payload={} at4096={} at65536={}",
                frame.payload().len(),
                published(4096),
                published(65536)
            );
            for dop in [1usize, 4] {
                for repeated in [false, true] {
                    let mut parts = Vec::new();
                    let now = Instant::now();
                    for driver in 0..dop {
                        let mut set = MembershipCollector::new(schema.clone(), limits).unwrap();
                        let start = count * driver / dop;
                        let end = count * (driver + 1) / dop;
                        if repeated {
                            set.append(&data).unwrap();
                        } else {
                            set.append(&data.slice(start, end - start)).unwrap();
                        }
                        parts.push(set.into_partial_union());
                    }
                    let build = now.elapsed().as_nanos();
                    let retained: usize = parts.iter().map(|p| p.retained_bytes()).sum();
                    let mut union = parts.pop().unwrap();
                    let now = Instant::now();
                    for part in parts {
                        union.union(part).unwrap();
                    }
                    let merge = now.elapsed().as_nanos();
                    let now = Instant::now();
                    let domain = union.into_domain();
                    let bytes = domain.encode_task_result(1024 * 1024).unwrap().len();
                    let seal = now.elapsed().as_nanos();
                    assert_eq!(&domain, &RuntimeFilterFeedbackDomain::Exact(delta.clone()));
                    eprintln!(
                        "collect ndv={count} text={text} drivers={dop} overlap={repeated} retained={retained} bytes={bytes} build_ns={build} merge_ns={merge} seal_encode_ns={seal}"
                    );
                }
            }
        }
    }
}
