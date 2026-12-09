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

//! One independently redeemable authorization domain.

pub(crate) mod pooled;
use crate::sync::{Arc, Mutex, Ordering};
use crate::{
    account::{Account, Path, grow_locked, qualify},
    error::{CapacityError, FundingAdmissionError, MetadataRegistryLabel},
    lane::{
        Lane,
        work::{FundingOrigin, RecordAccounting},
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DomainSnapshot {
    pub authorized: u64,
    pub live: u64,
    pub external: u64,
    pub committed: u64,
    pub debt: u64,
    pub free: u64,
    pub active: bool,
    pub sealed: bool,
    pub residual: bool,
    pub metadata_bytes: u64,
}
#[derive(Debug)]
pub(crate) struct FundingState {
    pub authorized: u64,
    pub settled_live: u64,
    pub external: u64,
    pub external_handles: u64,
    pub committed: u64,
    pub active: bool,
    pub registered_active: bool,
    // Awaiting an already-paid first scope or an explicit paid continuation.
    // Ordinary reactivation does not hold idle backing across maintenance.
    pub awaiting_funded_scope: bool,
    pub generation: u64,
    pub blocked: Option<CapacityError>,
    pub drain_requested: bool,
}
#[derive(Debug)]
pub(crate) struct Domain {
    pub id: u64,
    pub lane: Lane,
    pub state: Mutex<FundingState>,
    pub metadata: u64,
}
/// A reusable local lane; cloning it cannot create a second concurrent scope.
#[derive(Debug, Clone)]
pub struct FundingDomain(pub(crate) Arc<Domain>);
/// Storage fee includes funding, lane, membership node and their Arc counters. Registry backing
/// is charged separately at assembly, so its slot is not counted twice here.
pub const OWNER_METADATA_BYTES: u64 = (std::mem::size_of::<Domain>()
    + std::mem::size_of::<crate::lane::handle::LaneShared>()
    + std::mem::size_of::<crate::membership::MemberNode>()
    + 6 * std::mem::size_of::<usize>()
    + 64) as u64;

#[derive(Clone, Copy)]
enum DomainAdmission<'a> {
    Reusable,
    ExplicitScope,
    OptionalScope,
    NodeRequest {
        first_scope: bool,
        sample: Option<crate::lane::store::WorkMemorySample>,
        observation_gap: &'a std::cell::Cell<Option<crate::lane::store::ObservationGap>>,
    },
}

pub(crate) enum RequestedDomain {
    Granted(FundingDomain),
    ObservationPending(crate::lane::store::ObservationGap),
    Refused(CapacityError),
}

impl Account {
    pub fn create_domain(&self, authorized: u64) -> Result<FundingDomain, CapacityError> {
        self.create_domain_from(authorized, None, DomainAdmission::Reusable)
            .map_err(|error| error.into_cause().with_requested(authorized))
    }

    /// Prefund the first retained allocation and the lane's metadata as one
    /// request. No successful metadata-only grant precedes a declined block.
    pub fn create_optional_domain(
        &self,
        authorized: u64,
    ) -> Result<FundingDomain, FundingAdmissionError> {
        self.check_optional_funding()?;
        self.create_domain_from(authorized, None, DomainAdmission::OptionalScope)
            .map_err(|error| {
                self.check_optional_funding()
                    .err()
                    .unwrap_or_else(|| error.with_requested(authorized))
            })
    }
    pub(crate) fn create_explicit_scope_domain(
        &self,
        authorized: u64,
    ) -> Result<FundingDomain, CapacityError> {
        self.create_domain_from(authorized, None, DomainAdmission::ExplicitScope)
            .map_err(|error| error.into_cause().with_requested(authorized))
    }
    pub(crate) fn create_requested_domain(
        &self,
        authorized: u64,
        first_scope: bool,
        sample: Option<crate::lane::store::WorkMemorySample>,
    ) -> RequestedDomain {
        let observation_gap = std::cell::Cell::new(None);
        let result = self.create_domain_from(
            authorized,
            None,
            DomainAdmission::NodeRequest {
                first_scope,
                sample,
                observation_gap: &observation_gap,
            },
        );
        if let Some(gap) = observation_gap.get() {
            return RequestedDomain::ObservationPending(gap);
        }
        match result {
            Ok(domain) => RequestedDomain::Granted(domain),
            Err(error) => RequestedDomain::Refused(error.into_cause().with_requested(authorized)),
        }
    }
    fn create_domain_from(
        &self,
        authorized: u64,
        source: Option<&FundingDomain>,
        admission: DomainAdmission<'_>,
    ) -> Result<FundingDomain, FundingAdmissionError> {
        let shared = &self.0.shared;
        let record = Arc::new(Domain {
            id: shared
                .next_identity()
                .map_err(FundingAdmissionError::Failed)?,
            lane: Lane::new(self, crate::lane::RecordRegion::Funding).map_err(
                |error| match error {
                    crate::lane::CoverageError::RecordStoreExhausted {
                        region: crate::lane::RecordRegion::Funding,
                    } => FundingAdmissionError::Declined(CapacityError::MetadataExhausted {
                        registry: MetadataRegistryLabel::FundingRecords,
                        limit: u64::from(crate::lane::store::funding_record_capacity(
                            shared.record_store.store().capacity(),
                        )),
                    }),
                    _ => FundingAdmissionError::Failed(CapacityError::Invalid {
                        detail: "lane record storage unavailable",
                    }),
                },
            )?,
            metadata: OWNER_METADATA_BYTES,
            state: Mutex::new(FundingState {
                authorized,
                settled_live: 0,
                external: 0,
                external_handles: 0,
                committed: authorized,
                active: false,
                registered_active: true,
                awaiting_funded_scope: matches!(
                    admission,
                    DomainAdmission::ExplicitScope
                        | DomainAdmission::OptionalScope
                        | DomainAdmission::NodeRequest {
                            first_scope: true,
                            ..
                        }
                ),
                generation: 0,
                blocked: None,
                drain_requested: false,
            }),
        });
        let accounting = match Path::new(self)
            .work()
            .and_then(|(_, _, work)| work.node_query_origin())
        {
            Some(origin) => Arc::new(RecordAccounting::Funding {
                observer: shared.funding_observer.clone(),
                origin: Some(FundingOrigin::new(origin)),
            }),
            None => shared.unbound_funding_accounting.clone(),
        };
        // SAFETY: this funding domain has not exposed its record.
        unsafe { record.lane.record().install_accounting(accounting) };
        let member = crate::membership::MemberNode::lane(&record.lane.0, Some(&record));
        let path = Path::new(self);
        let _gates = path.shared_gates();
        let mut source_state = source.map(|d| d.0.state.lock().unwrap());
        if let Some(s) = &source_state {
            if source.unwrap().affiliation().id() != self.id()
                || s.active
                || s.awaiting_funded_scope
                || source.unwrap().lane().production_state()
                    != crate::lane::ProductionState::Producing
            {
                return Err(FundingAdmissionError::Failed(CapacityError::Invalid {
                    detail: "split requires an inactive open source in this account",
                }));
            }
            let free = s.authorized.saturating_sub(
                source
                    .unwrap()
                    .0
                    .lane
                    .live_bytes()
                    .saturating_add(s.external),
            );
            if authorized > free {
                return Err(FundingAdmissionError::Failed(CapacityError::Invalid {
                    detail: "split exceeds source free authorization",
                }));
            }
        }
        let need = if source.is_some() {
            OWNER_METADATA_BYTES
        } else {
            authorized
                .checked_add(OWNER_METADATA_BYTES)
                .ok_or(FundingAdmissionError::Failed(CapacityError::Invalid {
                    detail: "domain size overflow",
                }))?
        };
        let protected = {
            let s = self.0.ledger.lock().unwrap();
            self.0.control.load(Ordering::Acquire) != 0 && s.floor >= need && s.slack >= need
        };
        qualify(self, &path, authorized, !protected)?;
        let mut states = path.requirement_locks(need);
        let mut registry = shared.domains.lock().unwrap();
        if registry.active >= shared.max_active_owners || registry.free_slots.is_empty() {
            return Err(FundingAdmissionError::Declined(
                CapacityError::MetadataExhausted {
                    registry: MetadataRegistryLabel::Owners,
                    limit: shared.max_active_owners as u64,
                },
            ));
        }
        if registry
            .metadata
            .checked_add(OWNER_METADATA_BYTES)
            .is_none_or(|m| m > shared.metadata_budget)
        {
            return Err(FundingAdmissionError::Declined(
                CapacityError::MetadataExhausted {
                    registry: MetadataRegistryLabel::Owners,
                    limit: shared.metadata_budget,
                },
            ));
        }
        let growth = need.saturating_sub(states[0].as_ref().unwrap().slack);
        // A concurrent sibling cannot change this account's slack while the
        // ledger is held; prefix locks are sufficient for the exact demand.
        if growth != 0 {
            let work_pressure = match admission {
                DomainAdmission::OptionalScope => crate::account::WorkPressure::Optional,
                DomainAdmission::NodeRequest {
                    sample,
                    observation_gap,
                    ..
                } => crate::account::WorkPressure::Node {
                    sample,
                    observation_gap,
                },
                _ => crate::account::WorkPressure::Excluded,
            };
            grow_locked(self, &path, &mut states, growth, true, work_pressure)?;
        } else if let Some((_, owner, work)) = path.work() {
            work.authorize_funded(owner, self.id(), authorized, 0)?;
        }
        states[0].as_mut().unwrap().slack -= need;
        if let Some(s) = &mut source_state {
            // Publication below and source debit are one transaction. No live
            // allocation or external bound is moved by this free-only operation.
            s.authorized -= authorized;
            s.committed -= authorized;
            source.unwrap().0.lane.bump_sequence();
        }
        registry.metadata += OWNER_METADATA_BYTES;
        registry.active += 1;
        registry.created += 1;
        let slot = registry
            .free_slots
            .pop()
            .expect("available byte-backed index slot");
        registry.records[slot] = Some(record.clone());
        record.lane.publish_member(member);
        registry.upper = registry.upper.max(slot + 1);
        shared.membership_revision.fetch_add(1, Ordering::Release);
        Ok(FundingDomain(record))
    }
}
impl FundingDomain {
    /// Split unredeemed rights into a distinct owner in the same account.
    /// Metadata is separately funded; denial leaves the original rights intact.
    /// Live allocations and external bounds retain their exact origin.
    pub fn split_free(&self, bytes: u64) -> Result<Self, CapacityError> {
        self.affiliation()
            .create_domain_from(bytes, Some(self), DomainAdmission::Reusable)
            .map_err(|error| error.into_cause().with_requested(bytes))
    }
    /// Transfer only the unspent rights of an inactive domain within its
    /// original account. Both domain identities already exist. Neither
    /// allocations nor the ancestor commitment change.
    pub fn transfer_free_to(&self, target: &Self, bytes: u64) -> Result<(), CapacityError> {
        let account = self.affiliation();
        if !account.is_same_account(&target.affiliation()) || self.id() == target.id() {
            return Err(CapacityError::Invalid {
                detail: "a funding transfer needs distinct domains in the same account",
            });
        }
        let path = Path::new(&account);
        let _gates = path.shared_gates();
        qualify(&account, &path, bytes, false).map_err(FundingAdmissionError::into_cause)?;
        let (mut source, mut destination) = if self.id() < target.id() {
            let source = self.0.state.lock().unwrap();
            let destination = target.0.state.lock().unwrap();
            (source, destination)
        } else {
            let destination = target.0.state.lock().unwrap();
            let source = self.0.state.lock().unwrap();
            (source, destination)
        };
        if !account.is_same_account(&self.affiliation())
            || !account.is_same_account(&target.affiliation())
        {
            return Err(CapacityError::Invalid {
                detail: "a funding transfer domain changed its account",
            });
        }
        let available = self.transferable_free(&source)?;
        target.transferable_free(&destination)?;
        if bytes > available {
            return Err(CapacityError::Invalid {
                detail: "a funding transfer exceeds the source's unspent rights",
            });
        }
        let new_destination =
            destination
                .authorized
                .checked_add(bytes)
                .ok_or(CapacityError::Invalid {
                    detail: "a funding transfer exceeds the destination's width",
                })?;
        if let Some((_, owner, work)) = path.work() {
            work.authorize_funded(owner, account.id(), bytes, 0)
                .map_err(FundingAdmissionError::into_cause)?;
        }
        source.authorized -= bytes;
        source.committed -= bytes;
        destination.authorized = new_destination;
        destination.committed = new_destination;
        if bytes != 0 {
            self.0.lane.bump_sequence();
            target.0.lane.bump_sequence();
        }
        Ok(())
    }

    fn transferable_free(&self, state: &FundingState) -> Result<u64, CapacityError> {
        if state.active
            || state.drain_requested
            || state.authorized != state.committed
            || self.0.lane.production_state() != crate::lane::ProductionState::Producing
        {
            return Err(CapacityError::Invalid {
                detail: "a funding transfer needs inactive, fully backed domains",
            });
        }
        let obligation = self.0.lane.live_bytes().saturating_add(state.external);
        state
            .authorized
            .checked_sub(obligation)
            .ok_or(CapacityError::Invalid {
                detail: "a funding transfer cannot move rights while backing is uncovered",
            })
    }

    pub fn id(&self) -> u64 {
        self.0.id
    }
    pub fn snapshot(&self) -> DomainSnapshot {
        let s = self.0.state.lock().unwrap();
        let live = self.0.lane.live_bytes();
        let obligation = live.checked_add(s.external).expect("valid domain facts");
        DomainSnapshot {
            authorized: s.authorized,
            live,
            external: s.external,
            committed: s.committed,
            debt: obligation.saturating_sub(s.authorized),
            free: s.authorized.saturating_sub(obligation),
            active: s.active,
            sealed: self.lane().production_state() != crate::lane::ProductionState::Producing,
            residual: self.lane().responsibility_class()
                == crate::lane::ResponsibilityClass::Residual,
            metadata_bytes: self.0.metadata,
        }
    }
    pub fn seal(&self) {
        self.0.lane.seal();
    }
    pub(crate) fn affiliation(&self) -> Account {
        self.0.lane.affiliation()
    }
    pub fn lane(&self) -> &Lane {
        &self.0.lane
    }
}
#[derive(Debug)]
pub(crate) struct DomainRegistry {
    pub records: Vec<Option<Arc<Domain>>>,
    pub free_slots: Vec<usize>,
    pub active: u32,
    pub created: u64,
    pub metadata: u64,
    pub upper: usize,
}
