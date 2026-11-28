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

//! One original Work decision over funded and delivered commitment.
use super::Account;
use crate::error::{CapacityError, ConstraintKind, Refusal};
use crate::ids::{AccountId, PolicyVersion};
use crate::lane::DeliveryAccount;
use crate::policy::LimitDimension;
use crate::sync::{Mutex, Ordering};
use std::num::NonZeroU64;

#[cfg(not(loom))]
use crate::lane::{DeliveryError, DeliveryGroup, PreparedDelivery};

#[derive(Debug)]
pub(crate) struct WorkBudget {
    // This cell survives through the final ordinary backing refund.
    commitment: DeliveryAccount,
    limit: NonZeroU64,
    leaf: Mutex<Decision>,
}

#[derive(Debug, Default)]
struct Decision {
    revision: u64,
    stopped: Option<CapacityError>,
}

impl WorkBudget {
    pub(crate) fn new(limit: NonZeroU64) -> Self {
        Self {
            commitment: DeliveryAccount::governed(),
            limit,
            leaf: Mutex::new(Decision::default()),
        }
    }

    fn refusal(
        &self,
        owner: &Account,
        request: AccountId,
        decision: &Decision,
        checked: u64,
        requested: u64,
        growth: u64,
    ) -> CapacityError {
        CapacityError::QueryLimit(Refusal {
            request_account: request,
            constraint_account: owner.id(),
            constraint_kind: if request == owner.id() {
                ConstraintKind::AccountPolicy
            } else {
                ConstraintKind::AncestorPolicy
            },
            dimension: Some(LimitDimension::Work),
            requested,
            required_growth: growth,
            ledger_revision: decision.revision,
            limit: self.limit.get(),
            committed: checked,
            policy_revision: PolicyVersion::new(1),
            capacity_revision: owner.0.shared.capacity_revision.load(Ordering::Acquire),
        })
    }

    fn can_produce(&self, leaf: &mut Decision) -> Result<(), CapacityError> {
        if let Some(error) = &leaf.stopped {
            return Err(error.clone());
        }
        if self.commitment.coverage_faults() != 0 {
            let error = CapacityError::Invalid {
                detail: "ordinary delivery did not cover all growth",
            };
            self.stop(leaf, error.clone());
            return Err(error);
        }
        Ok(())
    }

    fn stop(&self, leaf: &mut Decision, error: CapacityError) {
        self.commitment.close_scopes();
        leaf.stopped.get_or_insert(error);
    }

    pub(crate) fn has_active_scopes(&self) -> bool {
        self.commitment.has_active_scopes()
    }

    /// Funded qualification is reversible until this point. Reject only this
    /// operation and leave the original funded ledger untouched.
    pub(crate) fn authorize_funded(
        &self,
        owner: &Account,
        request: AccountId,
        requested: u64,
        growth: u64,
    ) -> Result<(), CapacityError> {
        let mut leaf = self.leaf.lock().unwrap();
        self.can_produce(&mut leaf)?;
        if growth == 0 {
            return Ok(());
        }
        self.commitment
            .charge(growth, self.limit.get())
            .map_err(|checked| self.refusal(owner, request, &leaf, checked, requested, growth))?;
        leaf.revision += 1;
        Ok(())
    }

    /// Successful physical work is accounted before deciding whether another
    /// step is eligible. The first terminal observation stays stable.
    pub(crate) fn settle_funded(
        &self,
        owner: &Account,
        request: AccountId,
        old: u64,
        new: u64,
    ) -> Option<CapacityError> {
        let mut leaf = self.leaf.lock().unwrap();
        let checked = if new >= old {
            self.commitment
                .charge(new - old, u64::MAX)
                .expect("real funded and delivered bytes fit the process")
        } else {
            self.commitment.refund(old - new);
            self.commitment.committed_bytes()
        };
        leaf.revision += u64::from(old != new);
        if self.can_produce(&mut leaf).is_ok() && checked > self.limit.get() {
            let error = self.refusal(owner, request, &leaf, checked, 0, new.saturating_sub(old));
            self.stop(&mut leaf, error);
        }
        leaf.stopped.clone()
    }

    pub(crate) fn refund_funded(&self, bytes: u64) {
        self.commitment.refund(bytes);
    }

    pub(crate) fn close(&self, account: AccountId) {
        let mut leaf = self.leaf.lock().unwrap();
        self.stop(&mut leaf, CapacityError::Closed { account });
    }

    pub(crate) fn terminal_failure(&self) -> Option<CapacityError> {
        self.leaf.lock().unwrap().stopped.clone()
    }

    pub(crate) fn committed_bytes(&self) -> u64 {
        self.commitment.committed_bytes()
    }

    #[cfg(not(loom))]
    fn prepare_group(&self) -> Result<DeliveryGroup, WorkPublicationError> {
        // Preallocate control storage outside the Work leaf. If the stop
        // decision won, drop this empty, still-uninstalled group.
        let group = DeliveryGroup::prepare(&self.commitment)?;
        self.can_produce(&mut self.leaf.lock().unwrap())?;
        Ok(group)
    }

    #[cfg(not(loom))]
    fn publish(
        &self,
        owner: &Account,
        publication: PreparedPublication,
    ) -> Result<u64, WorkPublicationError> {
        let mut groups = publication.groups;
        if groups
            .iter()
            .any(|group| !group.source.belongs_to(&self.commitment))
        {
            return Err(CapacityError::Invalid {
                detail: "prepared delivery belongs to a different Work",
            }
            .into());
        }
        let mut leaf = self.leaf.lock().unwrap();
        self.can_produce(&mut leaf)?;
        let growth = groups
            .iter_mut()
            .try_fold(0_u64, |sum, group| {
                group.reserved = group.source.live_bytes();
                sum.checked_add(group.reserved)
            })
            .ok_or(DeliveryError::CommitmentOverflow)?;
        let checked = match self.commitment.charge(growth, self.limit.get()) {
            Ok(checked) => checked,
            Err(checked) => {
                let error = self.refusal(owner, owner.id(), &leaf, checked, 0, growth);
                self.stop(&mut leaf, error.clone());
                return Err(error.into());
            }
        };
        // The exact sealed obligations are unique. Refunds can run in the hook
        // while the leaf is held. No parent, allocator or application callback
        // runs until all precharged commitments have reached their sources.
        let mut unconverted = groups.drain(..);
        while let Some(group) = unconverted.next() {
            if let Err(error) = group.source.commit_reserved(group.reserved) {
                let remaining = unconverted.map(|group| group.reserved).sum();
                self.commitment.refund(remaining);
                self.stop(
                    &mut leaf,
                    CapacityError::Invalid {
                        detail: "ordinary commitment cannot represent the actual backing",
                    },
                );
                return Err(error.into());
            }
        }
        leaf.revision += 1;
        Ok(checked)
    }
}

/// Typed outcome at an original ordinary-publication boundary.
#[cfg(not(loom))]
#[derive(Debug)]
pub enum WorkPublicationError {
    Capacity(CapacityError),
    Delivery(DeliveryError),
}
#[cfg(not(loom))]
impl std::fmt::Display for WorkPublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Capacity(error) => error.fmt(f),
            Self::Delivery(error) => error.fmt(f),
        }
    }
}
#[cfg(not(loom))]
impl std::error::Error for WorkPublicationError {}

#[cfg(not(loom))]
impl From<CapacityError> for WorkPublicationError {
    fn from(error: CapacityError) -> Self {
        Self::Capacity(error)
    }
}
#[cfg(not(loom))]
impl From<DeliveryError> for WorkPublicationError {
    fn from(error: DeliveryError) -> Self {
        Self::Delivery(error)
    }
}

#[cfg(not(loom))]
struct PublicationGroup {
    source: PreparedDelivery,
    reserved: u64,
}

/// Owning the unique sealed obligations deduplicates submission at the source.
/// Build the set before taking the original publication locks.
#[cfg(not(loom))]
pub struct PreparedPublication {
    groups: Vec<PublicationGroup>,
}
#[cfg(not(loom))]
impl PreparedPublication {
    pub fn new(groups: impl IntoIterator<Item = PreparedDelivery>) -> Self {
        Self {
            groups: groups
                .into_iter()
                .map(|source| PublicationGroup {
                    source,
                    reserved: 0,
                })
                .collect(),
        }
    }
}

impl Account {
    pub fn work_limit_bytes(&self) -> Option<u64> {
        self.0.work.as_ref().map(|work| work.limit.get())
    }

    pub fn work_committed_bytes(&self) -> Option<u64> {
        self.0.work.as_ref().map(WorkBudget::committed_bytes)
    }

    pub fn work_terminal_failure(&self) -> Option<CapacityError> {
        self.0.work.as_ref()?.terminal_failure()
    }

    #[cfg(not(loom))]
    fn require_work_budget(&self) -> Result<&WorkBudget, CapacityError> {
        self.0.work.as_ref().ok_or(CapacityError::Invalid {
            detail: "account does not own a governed Work decision",
        })
    }

    #[cfg(not(loom))]
    pub fn prepare_delivery_group(&self) -> Result<DeliveryGroup, WorkPublicationError> {
        self.require_work_budget()?.prepare_group()
    }

    #[cfg(not(loom))]
    pub fn publish_delivery(
        &self,
        publication: PreparedPublication,
    ) -> Result<u64, WorkPublicationError> {
        self.require_work_budget()?.publish(self, publication)
    }
}
