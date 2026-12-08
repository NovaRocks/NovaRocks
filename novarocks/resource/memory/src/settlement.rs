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

//! Local fact acceptance and the separate decision to continue.
use crate::sync::Ordering;
use crate::{
    account::{MAX_DEPTH, Path, node_publish},
    domain::{FundingDomain, FundingState},
    error::{CapacityError, FundingAdmissionError},
    stock::FundingScope,
};
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepReceipt {
    pub generation: u64,
    pub accepted_live: u64,
    pub debt: u64,
    pub committed: u64,
    pub next_step: Result<(), CapacityError>,
}

#[derive(Clone, Copy)]
enum RefillKind {
    Ordinary,
    External,
    OptionalScope,
}

impl FundingDomain {
    /// Accepts facts even if the next step is denied. A funded conversion is
    /// local; debt and a real commitment reduction are hierarchical events.
    pub fn settle(&self) -> StepReceipt {
        {
            let mut s = self.0.state.lock().unwrap();
            let live = self.0.lane.live_bytes();
            let desired = s
                .authorized
                .max(live.checked_add(s.external).expect("valid live+external"));
            if desired == s.committed
                && (s.blocked.is_none()
                    || self.0.lane.production_state() != crate::lane::ProductionState::Producing)
            {
                s.settled_live = live;
                let account = self.affiliation();
                let path = Path::new(&account);
                let stopped = path.work().and_then(|(_, owner, work)| {
                    work.settle_funded(owner, account.id(), desired, desired)
                });
                return receipt(
                    &s,
                    live,
                    if let Some(error) = stopped {
                        Err(error)
                    } else if self.0.lane.production_state()
                        != crate::lane::ProductionState::Producing
                    {
                        Err(CapacityError::Closed {
                            account: account.id(),
                        })
                    } else {
                        s.blocked.clone().map_or(Ok(()), Err)
                    },
                );
            }
        }
        loop {
            // Never acquire a qualification gate from under the domain lock.
            let account = self.affiliation();
            let path = Path::new(&account);
            let _gates = path.exclusive_gates();
            let mut s = self.0.state.lock().unwrap();
            if self.affiliation().id() != account.id() {
                continue;
            }
            let mut states = path.locks();
            let live = self.0.lane.live_bytes();
            let desired = s
                .authorized
                .max(live.checked_add(s.external).expect("valid live+external"));
            let work_stop = adjust_commitment(&path, &mut states, s.committed, desired);
            s.committed = desired;
            s.settled_live = live;
            let next = if let Some(error) = work_stop {
                Err(error)
            } else if self.0.lane.production_state() != crate::lane::ProductionState::Producing {
                Err(CapacityError::Closed {
                    account: account.id(),
                })
            } else {
                path.nodes
                    .iter()
                    .flatten()
                    .find_map(|node| {
                        let index = path
                            .nodes
                            .iter()
                            .position(|n| n.as_ref().is_some_and(|n| n.id() == node.id()))
                            .unwrap();
                        let state = states[index].as_ref().unwrap();
                        let limit = if node.0.parent.is_none() {
                            node.0.shared.target.load(Ordering::Acquire)
                        } else {
                            node.0.limit.load(Ordering::Acquire)
                        };
                        (state.committed > limit).then(|| account.refusal(node, state, 0, true))
                    })
                    .map_or(Ok(()), Err)
            };
            s.blocked = next.clone().err();
            return receipt(&s, live, next);
        }
    }
    /// Reclassify existing uncovered facts using exclusive account slack.
    /// It creates no spare redemption right and remains legal while frozen.
    pub fn cover_debt(&self) -> u64 {
        loop {
            let account = self.affiliation();
            let path = Path::new(&account);
            let _gates = path.exclusive_gates();
            let mut s = self.0.state.lock().unwrap();
            if self.affiliation().id() != account.id() {
                continue;
            }
            let mut states = path.locks();
            let live = self.0.lane.live_bytes();
            let desired = s
                .authorized
                .max(live.checked_add(s.external).expect("valid live+external"));
            let _ = adjust_commitment(&path, &mut states, s.committed, desired);
            s.committed = desired;
            s.settled_live = live;
            let debt = live.saturating_add(s.external).saturating_sub(s.authorized);
            let amount = debt.min(states[0].as_ref().unwrap().slack);
            s.authorized += amount;
            if amount != 0 {
                self.0.lane.bump_sequence();
            }
            states[0].as_mut().unwrap().slack -= amount;
            // The domain's existing commitment is unchanged; revoking account
            // slack removes a distinct obligation, rather than minting F.
            let _ = adjust_commitment(&path, &mut states, amount, 0);
            return amount;
        }
    }
    /// Issue new local rights under all ancestor qualifications. The amount
    /// transferred from account slack has exactly one redeeming domain.
    pub fn refill(&self, bytes: u64) -> Result<(), CapacityError> {
        self.refill_rights(bytes, RefillKind::Ordinary, |_| Ok(()))
            .map_err(|error| error.into_cause().with_requested(bytes))
    }

    /// Refill and protect optional backing from the same ledger transaction.
    /// A prospective decline never enters or settles a production scope.
    pub fn activate_optional(&self, bytes: u64) -> Result<FundingScope, FundingAdmissionError> {
        let owner = self.affiliation();
        owner.check_optional_funding()?;
        self.refill_rights(bytes, RefillKind::OptionalScope, |state| {
            self.activate_locked(state, 0)
                .map_err(FundingAdmissionError::Failed)
        })
        .map_err(|error| {
            if matches!(error, FundingAdmissionError::Failed(_)) {
                // A real lifecycle failure may occur after the positive
                // qualification and before the exact writer can enter.
                self.trim_idle_to(0);
            }
            owner
                .check_optional_funding()
                .err()
                .unwrap_or_else(|| error.with_requested(bytes))
        })
    }

    /// Fund an increment and immediately bind it to existing external backing
    /// under the same domain lock. Idle reclamation cannot separate the two.
    pub(crate) fn refill_external(&self, bytes: u64) -> Result<(), CapacityError> {
        self.refill_rights(bytes, RefillKind::External, |_| Ok(()))
            .map_err(|error| error.into_cause().with_requested(bytes))
    }

    fn refill_rights<T>(
        &self,
        bytes: u64,
        kind: RefillKind,
        ready: impl FnOnce(&mut FundingState) -> Result<T, FundingAdmissionError>,
    ) -> Result<T, FundingAdmissionError> {
        loop {
            let account = self.affiliation();
            let path = Path::new(&account);
            let _gates = path.shared_gates();
            let protected = account.0.control.load(Ordering::Acquire) != 0
                && account.local_free_bytes() >= bytes;
            crate::account::qualify(&account, &path, bytes, !protected)?;
            let mut s = self.0.state.lock().unwrap();
            if self.affiliation().id() != account.id() {
                continue;
            }
            if self.0.lane.production_state() != crate::lane::ProductionState::Producing {
                return Err(FundingAdmissionError::Failed(CapacityError::Closed {
                    account: account.id(),
                }));
            }
            let external = matches!(kind, RefillKind::External);
            if external && (s.active || s.external_handles == 0) {
                return Err(FundingAdmissionError::Failed(CapacityError::Invalid {
                    detail: "external growth needs its original inactive backing domain",
                }));
            }
            let debt = s.committed.saturating_sub(s.authorized);
            if debt != 0 {
                return Err(FundingAdmissionError::Failed(CapacityError::Invalid {
                    detail: "settle and cover existing debt before requesting spare rights",
                }));
            }
            let mut states = path.requirement_locks(bytes);
            let growth = bytes.saturating_sub(states[0].as_ref().unwrap().slack);
            let work_pressure = match kind {
                RefillKind::OptionalScope => crate::account::WorkPressure::Optional,
                _ => crate::account::WorkPressure::Excluded,
            };
            crate::account::grow_locked(&account, &path, &mut states, growth, true, work_pressure)?;
            states[0].as_mut().unwrap().slack -= bytes;
            s.authorized = s
                .authorized
                .checked_add(bytes)
                .expect("validated authorized growth");
            s.committed += bytes;
            if external {
                s.external += bytes;
            }
            if bytes != 0 {
                self.0.lane.bump_sequence();
            }
            return ready(&mut s);
        }
    }
}
pub(crate) fn adjust_commitment(
    path: &Path,
    states: &mut [Option<crate::account::LedgerGuard<'_>>; MAX_DEPTH],
    old: u64,
    new: u64,
) -> Option<CapacityError> {
    let stopped = path
        .work()
        .and_then(|(_, owner, work)| work.settle_funded(owner, path.node(0).id(), old, new));
    if old == new {
        return stopped;
    }
    for (i, state) in states.iter_mut().enumerate().take(path.len) {
        let state = state.as_mut().unwrap();
        state.committed = state
            .committed
            .checked_sub(old)
            .and_then(|n| n.checked_add(new))
            .expect("commitment invariant");
        state.peak = state.peak.max(state.committed);
        state.revision += 1;
        node_publish(path.node(i), state.committed);
        path.node(i).0.interactions.fetch_add(1, Ordering::Relaxed);
    }
    stopped
}
fn receipt(s: &FundingState, live: u64, next_step: Result<(), CapacityError>) -> StepReceipt {
    StepReceipt {
        generation: s.generation,
        accepted_live: live,
        debt: live.saturating_add(s.external).saturating_sub(s.authorized),
        committed: s.committed,
        next_step,
    }
}
