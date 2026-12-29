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

//! Worker-owned physical runtime-filter artifacts.
//!
//! This module deliberately stores only sealed Execution contracts plus
//! canonical physical bytes.  It has no query, scan, Arrow-array, or Core
//! evaluator dependency.

use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use novarocks_execution::runtime_filter::LogicalVersion;
use sha2::{Digest, Sha256};

pub const LEAF_CODEC_VERSION: u16 = 1;

/// Worker-owned retained-artifact admission. The lease is held by both the
/// bundle and every artifact it protects, so a cloned resident artifact cannot
/// outlive its reservation.
#[derive(Debug)]
pub struct ArtifactRetainedBudget {
    max_bytes: usize,
    retained_bytes: AtomicUsize,
}

impl ArtifactRetainedBudget {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            retained_bytes: AtomicUsize::new(0),
        }
    }

    pub fn try_acquire(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Result<ArtifactRetention, ArtifactContractError> {
        let mut current = self.retained_bytes.load(Ordering::Acquire);
        loop {
            let next = current
                .checked_add(bytes)
                .ok_or(ArtifactContractError::ResidentSizeOverflow)?;
            if next > self.max_bytes {
                return Err(ArtifactContractError::RetentionCapacityExceeded);
            }
            match self.retained_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(ArtifactRetention {
                        budget: self.clone(),
                        bytes,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    #[cfg(test)]
    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
pub struct ArtifactRetention {
    budget: Arc<ArtifactRetainedBudget>,
    bytes: usize,
}

/// Scratch uses the same bounded atomic lease mechanics but is deliberately
/// a separate budget from retained resident artifacts.
pub type ArtifactScratchBudget = ArtifactRetainedBudget;
pub type ArtifactScratchReservation = ArtifactRetention;

impl ArtifactRetention {
    pub const fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for ArtifactRetention {
    fn drop(&mut self) {
        if self.bytes != 0 {
            let previous = self
                .budget
                .retained_bytes
                .fetch_sub(self.bytes, Ordering::AcqRel);
            debug_assert!(previous >= self.bytes);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ArtifactKind {
    ValueSet,
    Bloom,
    Bitset,
    Range,
    EmptyDomain,
}

impl ArtifactKind {
    pub const fn tag(self) -> u8 {
        match self {
            Self::ValueSet => 1,
            Self::Bloom => 2,
            Self::Bitset => 3,
            Self::Range => 4,
            Self::EmptyDomain => 5,
        }
    }

    pub const fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            1 => Some(Self::ValueSet),
            2 => Some(Self::Bloom),
            3 => Some(Self::Bitset),
            4 => Some(Self::Range),
            5 => Some(Self::EmptyDomain),
            _ => None,
        }
    }
}

macro_rules! digest {
    ($name:ident) => {
        #[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name([u8; 32]);
        impl $name {
#[allow(dead_code, reason = "Retained for staged Worker runtime-filter domain and materialization integration.")]
            pub const fn new(bytes: [u8; 32]) -> Self {
                Self(bytes)
            }
            pub const fn bytes(self) -> [u8; 32] {
                self.0
            }
        }
    };
}

digest!(ArtifactSchemaDigest);
digest!(HashContractDigest);
digest!(ConsumerProfileId);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConsumerArtifactProfile {
    accepted_kinds: BTreeSet<ArtifactKind>,
    bloom_hash_contract: Option<HashContractDigest>,
    order_contract_digest: Option<[u8; 32]>,
    canonical_bytes: Arc<[u8]>,
    id: ConsumerProfileId,
}

impl ConsumerArtifactProfile {
    pub fn new(
        accepted_kinds: BTreeSet<ArtifactKind>,
        bloom_hash_contract: Option<HashContractDigest>,
    ) -> Result<Self, ArtifactContractError> {
        if accepted_kinds.is_empty() {
            return Err(ArtifactContractError::EmptyProfile);
        }
        if accepted_kinds.contains(&ArtifactKind::Bloom) != bloom_hash_contract.is_some() {
            return Err(ArtifactContractError::BloomHashContractMismatch);
        }
        let count = u16::try_from(accepted_kinds.len())
            .map_err(|_| ArtifactContractError::LengthOverflow)?;
        let mut canonical = Vec::with_capacity(4 + accepted_kinds.len() + 32);
        canonical.push(1); // existing membership profile wire version
        canonical.extend_from_slice(&count.to_be_bytes());
        canonical.extend(accepted_kinds.iter().map(|kind| kind.tag()));
        match bloom_hash_contract {
            Some(digest) => {
                canonical.push(1);
                canonical.extend_from_slice(&digest.bytes());
            }
            None => canonical.push(0),
        }
        let id = ConsumerProfileId(Sha256::digest(&canonical).into());
        Ok(Self {
            accepted_kinds,
            bloom_hash_contract,
            order_contract_digest: None,
            canonical_bytes: canonical.into(),
            id,
        })
    }

    pub fn accepts(&self, kind: ArtifactKind) -> bool {
        self.accepted_kinds.contains(&kind)
    }
    pub const fn bloom_hash_contract(&self) -> Option<HashContractDigest> {
        self.bloom_hash_contract
    }
    pub fn new_ordered_range(
        order_contract_digest: [u8; 32],
    ) -> Result<Self, ArtifactContractError> {
        let accepted_kinds = BTreeSet::from([ArtifactKind::Range]);
        let mut canonical = vec![2, 0, 1, ArtifactKind::Range.tag(), 0, 1];
        canonical.extend_from_slice(&order_contract_digest);
        Ok(Self {
            accepted_kinds,
            bloom_hash_contract: None,
            order_contract_digest: Some(order_contract_digest),
            id: ConsumerProfileId(Sha256::digest(&canonical).into()),
            canonical_bytes: canonical.into(),
        })
    }
    pub const fn order_contract_digest(&self) -> Option<[u8; 32]> {
        self.order_contract_digest
    }
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }
    pub const fn id(&self) -> ConsumerProfileId {
        self.id
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ResidentMembershipIndex {
    EmptyDomain,
    Fixed {
        tag: u8,
        values: Range<usize>,
        count: usize,
        width: usize,
    },
    Utf8 {
        payload: Range<usize>,
        length_offsets: Box<[usize]>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ResidentFilterIndex {
    Bitset {
        min: i64,
        bit_count: u64,
        bits: Range<usize>,
    },
    Bloom {
        bit_count: u64,
        bits: Range<usize>,
        hash_contract: HashContractDigest,
    },
}

/// Worker-owned retained ordered-bound facts.  Keeping this alongside the
/// canonical NRRG bytes prevents a later consumer from re-decoding plan state.
#[derive(Clone, Debug)]
pub struct RangeResidentData {
    pub contract: Arc<novarocks_execution::runtime_filter::contribution::RuntimeOrderContract>,
    pub bound: novarocks_execution::runtime_filter::contribution::OrderedTuple,
}

impl ResidentMembershipIndex {
    fn text_heap_bytes(key_count: usize) -> Result<usize, ArtifactContractError> {
        key_count
            .checked_mul(std::mem::size_of::<usize>())
            .ok_or(ArtifactContractError::ResidentSizeOverflow)
    }

    pub fn heap_bytes(&self) -> Result<usize, ArtifactContractError> {
        match self {
            Self::Utf8 { length_offsets, .. } => Self::text_heap_bytes(length_offsets.len()),
            Self::EmptyDomain | Self::Fixed { .. } => Ok(0),
        }
    }
}

#[derive(Clone, Debug)]
pub struct PhysicalArtifact {
    kind: ArtifactKind,
    schema_digest: ArtifactSchemaDigest,
    version: LogicalVersion,
    contains_null: bool,
    canonical_bytes: Arc<[u8]>,
    #[allow(
        dead_code,
        reason = "Retained for staged Worker runtime-filter domain and materialization integration."
    )]
    canonical_digest: [u8; 32],
    membership_index: Option<ResidentMembershipIndex>,
    filter_index: Option<ResidentFilterIndex>,
    range_data: Option<Arc<RangeResidentData>>,
    retained_memory: Option<Arc<ArtifactRetention>>,
}

impl PhysicalArtifact {
    pub fn new(
        kind: ArtifactKind,
        schema_digest: ArtifactSchemaDigest,
        version: LogicalVersion,
        contains_null: bool,
        canonical_bytes: Arc<[u8]>,
        membership_index: Option<ResidentMembershipIndex>,
    ) -> Self {
        let canonical_digest = Sha256::digest(&canonical_bytes).into();
        Self {
            kind,
            schema_digest,
            version,
            contains_null,
            canonical_bytes,
            canonical_digest,
            membership_index,
            filter_index: None,
            range_data: None,
            retained_memory: None,
        }
    }
    pub const fn kind(&self) -> ArtifactKind {
        self.kind
    }
    pub const fn schema_digest(&self) -> ArtifactSchemaDigest {
        self.schema_digest
    }
    pub const fn version(&self) -> LogicalVersion {
        self.version
    }
    pub const fn contains_null(&self) -> bool {
        self.contains_null
    }
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }
    #[allow(
        dead_code,
        reason = "Retained for staged Worker runtime-filter domain and materialization integration."
    )]
    pub const fn canonical_digest(&self) -> [u8; 32] {
        self.canonical_digest
    }
    pub const fn membership_index(&self) -> Option<&ResidentMembershipIndex> {
        self.membership_index.as_ref()
    }
    #[allow(
        dead_code,
        reason = "Retained for staged Worker runtime-filter domain and materialization integration."
    )]
    pub const fn filter_index(&self) -> Option<&ResidentFilterIndex> {
        self.filter_index.as_ref()
    }
    pub fn with_filter_index(mut self, index: ResidentFilterIndex) -> Self {
        self.filter_index = Some(index);
        self
    }
    pub fn with_range_data(mut self, data: RangeResidentData) -> Self {
        self.range_data = Some(Arc::new(data));
        self
    }
    pub fn with_retention(mut self, retention: Arc<ArtifactRetention>) -> Self {
        self.retained_memory = Some(retention);
        self
    }
    pub fn accounted_resident_component_bytes(&self) -> Result<usize, ArtifactContractError> {
        let index_heap = self
            .membership_index
            .as_ref()
            .map(ResidentMembershipIndex::heap_bytes)
            .transpose()?
            .unwrap_or(0);
        Self::resident_component_bytes(self.canonical_bytes.len(), index_heap)
    }

    fn resident_component_bytes(
        leaf_bytes: usize,
        index_heap: usize,
    ) -> Result<usize, ArtifactContractError> {
        leaf_bytes
            .checked_add(std::mem::size_of::<Self>())
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Arc<[u8]>>()))
            .and_then(|bytes| bytes.checked_add(index_heap))
            .ok_or(ArtifactContractError::ResidentSizeOverflow)
    }
    pub const fn range_data(&self) -> Option<&Arc<RangeResidentData>> {
        self.range_data.as_ref()
    }
}

#[derive(Clone, Debug)]
pub struct ArtifactBundle {
    channel_id: u32,
    version: LogicalVersion,
    profile_id: ConsumerProfileId,
    artifacts: Box<[(ArtifactKind, Arc<PhysicalArtifact>)]>,
    retained_memory: Option<Arc<ArtifactRetention>>,
}

impl ArtifactBundle {
    const ENCODED_HEADER_BYTES: usize = 4 + 32 + 2;

    fn encoded_with_leaf(
        bundle_bytes: usize,
        leaf_bytes: usize,
    ) -> Result<usize, ArtifactContractError> {
        bundle_bytes
            .checked_add(9)
            .and_then(|size| size.checked_add(leaf_bytes))
            .ok_or(ArtifactContractError::LengthOverflow)
    }

    fn resident_overhead_bytes(
        profile_bytes: usize,
        leaf_count: usize,
    ) -> Result<usize, ArtifactContractError> {
        let refs = leaf_count
            .checked_mul(std::mem::size_of::<(ArtifactKind, Arc<PhysicalArtifact>)>())
            .ok_or(ArtifactContractError::ResidentSizeOverflow)?;
        std::mem::size_of::<Self>()
            .checked_add(profile_bytes)
            .and_then(|bytes| bytes.checked_add(refs))
            .ok_or(ArtifactContractError::ResidentSizeOverflow)
    }

    /// Lower bound for a cap shared by the encoded bundle and resident
    /// admission. The unknown profile bytes are deliberately excluded.
    pub(super) fn single_membership_minimum_bytes(
        leaf_bytes: usize,
        text_key_count: usize,
    ) -> Result<usize, ArtifactContractError> {
        let encoded = Self::encoded_with_leaf(Self::ENCODED_HEADER_BYTES, leaf_bytes)?;
        let index_bytes = ResidentMembershipIndex::text_heap_bytes(text_key_count)?;
        let resident = Self::resident_overhead_bytes(0, 1)?
            .checked_add(PhysicalArtifact::resident_component_bytes(
                leaf_bytes,
                index_bytes,
            )?)
            .ok_or(ArtifactContractError::ResidentSizeOverflow)?;
        Ok(encoded.max(resident))
    }

    pub fn new(
        channel_id: u32,
        version: LogicalVersion,
        profile: &ConsumerArtifactProfile,
        mut artifacts: Vec<(ArtifactKind, Arc<PhysicalArtifact>)>,
        max_artifact_bytes: usize,
    ) -> Result<Self, ArtifactContractError> {
        if artifacts.is_empty() {
            return Err(ArtifactContractError::EmptyBundle);
        }
        artifacts.sort_unstable_by_key(|(kind, _)| *kind);
        let mut schema = None;
        let mut encoded = Self::ENCODED_HEADER_BYTES;
        for (index, (kind, artifact)) in artifacts.iter().enumerate() {
            if index > 0 && artifacts[index - 1].0 == *kind {
                return Err(ArtifactContractError::DuplicateKind);
            }
            if !profile.accepts(*kind) {
                return Err(ArtifactContractError::KindNotAccepted);
            }
            if artifact.kind() != *kind {
                return Err(ArtifactContractError::KindMismatch);
            }
            if artifact.version() != version {
                return Err(ArtifactContractError::VersionMismatch);
            }
            if schema
                .replace(artifact.schema_digest())
                .is_some_and(|old| old != artifact.schema_digest())
            {
                return Err(ArtifactContractError::SchemaMismatch);
            }
            encoded = Self::encoded_with_leaf(encoded, artifact.canonical_bytes().len())?;
        }
        if encoded > max_artifact_bytes {
            return Err(ArtifactContractError::EncodedSizeExceeded);
        }
        Ok(Self {
            channel_id,
            version,
            profile_id: profile.id(),
            artifacts: artifacts.into_boxed_slice(),
            retained_memory: None,
        })
    }
    pub fn accounted_resident_bytes(
        profile: &ConsumerArtifactProfile,
        artifacts: &[(ArtifactKind, Arc<PhysicalArtifact>)],
    ) -> Result<usize, ArtifactContractError> {
        let overhead =
            Self::resident_overhead_bytes(profile.canonical_bytes().len(), artifacts.len())?;
        artifacts.iter().try_fold(overhead, |bytes, (_, artifact)| {
            bytes
                .checked_add(artifact.accounted_resident_component_bytes()?)
                .ok_or(ArtifactContractError::ResidentSizeOverflow)
        })
    }
    pub fn new_retained(
        channel_id: u32,
        version: LogicalVersion,
        profile: &ConsumerArtifactProfile,
        mut artifacts: Vec<(ArtifactKind, Arc<PhysicalArtifact>)>,
        max_artifact_bytes: usize,
        retained_memory: Arc<ArtifactRetention>,
    ) -> Result<Self, ArtifactContractError> {
        let expected = Self::accounted_resident_bytes(profile, &artifacts)?;
        if retained_memory.bytes() != expected
            || artifacts.iter().any(|(_, artifact)| {
                !artifact
                    .retained_memory
                    .as_ref()
                    .is_some_and(|candidate| Arc::ptr_eq(candidate, &retained_memory))
            })
        {
            return Err(ArtifactContractError::RetentionSizeMismatch);
        }
        let mut bundle = Self::new(
            channel_id,
            version,
            profile,
            std::mem::take(&mut artifacts),
            max_artifact_bytes,
        )?;
        bundle.retained_memory = Some(retained_memory);
        Ok(bundle)
    }
    pub const fn channel_id(&self) -> u32 {
        self.channel_id
    }
    pub const fn version(&self) -> LogicalVersion {
        self.version
    }
    pub const fn profile_id(&self) -> ConsumerProfileId {
        self.profile_id
    }
    pub const fn artifacts(&self) -> &[(ArtifactKind, Arc<PhysicalArtifact>)] {
        &self.artifacts
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArtifactContractError {
    EmptyProfile,
    BloomHashContractMismatch,
    LengthOverflow,
    EmptyBundle,
    DuplicateKind,
    KindNotAccepted,
    KindMismatch,
    VersionMismatch,
    SchemaMismatch,
    EncodedSizeExceeded,
    ResidentSizeOverflow,
    RetentionCapacityExceeded,
    RetentionSizeMismatch,
}

impl fmt::Display for ArtifactContractError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "invalid runtime filter artifact contract: {self:?}"
        )
    }
}
impl Error for ArtifactContractError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_artifact_lease_is_shared_and_released_once() {
        let budget = Arc::new(ArtifactRetainedBudget::new(16));
        let retention = Arc::new(budget.try_acquire(12).unwrap());
        let copy = retention.clone();
        assert_eq!(budget.retained_bytes(), 12);
        drop(retention);
        assert_eq!(budget.retained_bytes(), 12);
        drop(copy);
        assert_eq!(budget.retained_bytes(), 0);
    }
}
