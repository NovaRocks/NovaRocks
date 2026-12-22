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

//! Worker-owned accepted state and progression policy for mutable domains.

use std::fmt;
use std::sync::Arc;

use novarocks_execution_types::{
    ConfidentialContent, ContentFingerprint, CredentialDomainId, CredentialEpoch, CredentialUpdate,
    DomainConflict, DomainProgression, DomainVersion, NodeExecutionDomainReceipt,
    NodeExecutionDomainUpdate,
};

/// Accepted state for a scalar-versioned Worker domain.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct ScalarDomain {
    accepted: Option<(DomainVersion, ContentFingerprint)>,
    sealed: bool,
}

impl Default for ScalarDomain {
    fn default() -> Self {
        Self::empty()
    }
}

impl ScalarDomain {
    pub const fn empty() -> Self {
        Self {
            accepted: None,
            sealed: false,
        }
    }

    pub const fn accepted_version(self) -> Option<DomainVersion> {
        match self.accepted {
            Some((version, _)) => Some(version),
            None => None,
        }
    }

    pub fn classify(
        self,
        version: DomainVersion,
        fingerprint: ContentFingerprint,
    ) -> DomainProgression {
        match self.accepted {
            Some((accepted_version, accepted_fingerprint)) if accepted_version == version => {
                if accepted_fingerprint == fingerprint {
                    DomainProgression::Idempotent
                } else {
                    DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent)
                }
            }
            Some((accepted_version, _)) if version < accepted_version => DomainProgression::Older,
            _ if self.sealed => DomainProgression::Conflict(DomainConflict::AfterSeal),
            _ => DomainProgression::Apply,
        }
    }

    pub fn apply(self, version: DomainVersion, fingerprint: ContentFingerprint) -> Self {
        Self {
            accepted: Some((version, fingerprint)),
            sealed: self.sealed,
        }
    }
}

/// Accepted credential epoch and its exact confidential replay material.
#[derive(Clone)]
struct CredentialDomain {
    credential_domain_id: CredentialDomainId,
    accepted_epoch: CredentialEpoch,
    material: Arc<dyn ConfidentialContent>,
}

impl fmt::Debug for CredentialDomain {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialDomain")
            .field("credential_domain_id", &self.credential_domain_id)
            .field("accepted_epoch", &self.accepted_epoch)
            .field("material", &"[REDACTED]")
            .finish()
    }
}

impl CredentialDomain {
    pub fn install(
        credential_domain_id: CredentialDomainId,
        epoch: CredentialEpoch,
        material: Arc<dyn ConfidentialContent>,
    ) -> Self {
        Self {
            credential_domain_id,
            accepted_epoch: epoch,
            material,
        }
    }

    pub const fn accepted_epoch(&self) -> CredentialEpoch {
        self.accepted_epoch
    }

    pub fn matches(&self, update: &CredentialUpdate) -> bool {
        self.credential_domain_id == update.credential_domain_id()
            && self.accepted_epoch == update.epoch()
            && update.matches_installed(&*self.material)
    }

    fn classify(&self, update: &CredentialUpdate) -> DomainProgression {
        if update.credential_domain_id() != self.credential_domain_id {
            return DomainProgression::Conflict(DomainConflict::UnknownMember);
        }
        if update.epoch() == self.accepted_epoch {
            return if update.matches_installed(&*self.material) {
                DomainProgression::Idempotent
            } else {
                DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent)
            };
        }
        if update.epoch() < self.accepted_epoch {
            return DomainProgression::Older;
        }
        match self.accepted_epoch.next() {
            Some(next) if next == update.epoch() => DomainProgression::Apply,
            _ => DomainProgression::Conflict(DomainConflict::Gap),
        }
    }

    fn apply(&mut self, update: &CredentialUpdate) {
        self.accepted_epoch = update.epoch();
        self.material = Arc::clone(update.material());
    }
}

/// Worker-owned shared domain state for one query context.
#[derive(Clone, Debug, Default)]
pub struct NodeExecutionDomains {
    catalog: ScalarDomain,
    shared_filter: ScalarDomain,
    credential: Option<CredentialDomain>,
}

impl NodeExecutionDomains {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn install_initial(
        catalog: ContentFingerprint,
        shared_filter: ContentFingerprint,
        credential_domain_id: CredentialDomainId,
        credential_epoch: CredentialEpoch,
        credential_material: Arc<dyn ConfidentialContent>,
    ) -> Self {
        Self {
            catalog: ScalarDomain::empty().apply(DomainVersion::FIRST, catalog),
            shared_filter: ScalarDomain::empty().apply(DomainVersion::FIRST, shared_filter),
            credential: Some(CredentialDomain::install(
                credential_domain_id,
                credential_epoch,
                credential_material,
            )),
        }
    }

    pub fn initial_credential_matches(&self, update: &CredentialUpdate) -> bool {
        self.credential
            .as_ref()
            .is_none_or(|credential| credential.matches(update))
    }

    pub fn classify(&self, update: &NodeExecutionDomainUpdate) -> DomainProgression {
        match update {
            NodeExecutionDomainUpdate::CatalogBinding { version, payload } => {
                self.catalog.classify(*version, payload.fingerprint())
            }
            NodeExecutionDomainUpdate::SharedDynamicFilter { version, payload } => {
                self.shared_filter.classify(*version, payload.fingerprint())
            }
            NodeExecutionDomainUpdate::Credential(update) => self.credential.as_ref().map_or(
                DomainProgression::Conflict(DomainConflict::UnknownMember),
                |credential| credential.classify(update),
            ),
        }
    }

    pub fn apply(&mut self, update: &NodeExecutionDomainUpdate) {
        match update {
            NodeExecutionDomainUpdate::CatalogBinding { version, payload } => {
                self.catalog = self.catalog.apply(*version, payload.fingerprint());
            }
            NodeExecutionDomainUpdate::SharedDynamicFilter { version, payload } => {
                self.shared_filter = self.shared_filter.apply(*version, payload.fingerprint());
            }
            NodeExecutionDomainUpdate::Credential(update) => {
                if let Some(credential) = &mut self.credential {
                    credential.apply(update);
                }
            }
        }
    }

    pub fn receipt(
        &self,
        update: &NodeExecutionDomainUpdate,
        progression: DomainProgression,
    ) -> NodeExecutionDomainReceipt {
        match update {
            NodeExecutionDomainUpdate::CatalogBinding { .. } => {
                NodeExecutionDomainReceipt::CatalogBinding {
                    accepted_version: self.catalog.accepted_version(),
                    progression,
                }
            }
            NodeExecutionDomainUpdate::SharedDynamicFilter { .. } => {
                NodeExecutionDomainReceipt::SharedDynamicFilter {
                    accepted_version: self.shared_filter.accepted_version(),
                    progression,
                }
            }
            NodeExecutionDomainUpdate::Credential(update) => {
                NodeExecutionDomainReceipt::Credential {
                    credential_domain_id: update.credential_domain_id(),
                    accepted_epoch: self
                        .credential
                        .as_ref()
                        .map_or(update.epoch(), CredentialDomain::accepted_epoch),
                    progression,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Secret(u8);

    impl ConfidentialContent for Secret {
        fn encoded_len(&self) -> usize {
            1
        }

        fn matches(&self, other: &dyn ConfidentialContent) -> bool {
            other
                .stored_representation()
                .and_then(|value| value.downcast_ref::<Self>())
                .is_some_and(|other| other.0 == self.0)
        }

        fn stored_representation(&self) -> Option<&(dyn std::any::Any + 'static)> {
            Some(self)
        }
    }

    fn secret(value: u8) -> Arc<dyn ConfidentialContent> {
        Arc::new(Secret(value))
    }

    #[test]
    fn scalar_progression_is_monotonic_and_sealed() {
        let first = DomainVersion::FIRST;
        let fingerprint = ContentFingerprint::from_bytes([1; 16]);
        let domain = ScalarDomain {
            accepted: Some((first, fingerprint)),
            sealed: true,
        };
        assert_eq!(
            domain.classify(first, fingerprint),
            DomainProgression::Idempotent
        );
        assert_eq!(
            domain.classify(
                DomainVersion::new(2).expect("nonzero version"),
                ContentFingerprint::from_bytes([2; 16]),
            ),
            DomainProgression::Conflict(DomainConflict::AfterSeal)
        );
    }

    #[test]
    fn credential_equality_stays_with_the_worker_owner() {
        let lease = CredentialDomainId::new(7);
        let mut domain = CredentialDomain::install(lease, CredentialEpoch::FIRST, secret(1));
        let replay = CredentialUpdate::new(lease, CredentialEpoch::FIRST, secret(1));
        assert_eq!(domain.classify(&replay), DomainProgression::Idempotent);
        let next = CredentialUpdate::new(
            lease,
            CredentialEpoch::new(2).expect("nonzero epoch"),
            secret(2),
        );
        assert_eq!(domain.classify(&next), DomainProgression::Apply);
        domain.apply(&next);
        assert_eq!(domain.accepted_epoch(), next.epoch());
    }
}
