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

//! Synchronous, same-thread attribution steps with structural restoration.
use super::binding;
use crate::lane::{Lane, RecordRef};
use std::{marker::PhantomData, rc::Rc};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AmbientExitObservation {
    #[default]
    NotExited,
    EntryWasUnbound,
    Restored,
    RestoreTlsUnavailable,
}
/// Unavailable service coverage shadows the outer attribution owner.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum OwnerEntryObservation {
    #[default]
    NotAttempted,
    Bound,
    UncoveredShadow,
    SealedShadow,
    TlsUnavailable,
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct OwnerStepObservation {
    entry: OwnerEntryObservation,
    exit: AmbientExitObservation,
}
impl OwnerStepObservation {
    pub const fn entry(&self) -> OwnerEntryObservation {
        self.entry
    }
    pub const fn exit(&self) -> AmbientExitObservation {
        self.exit
    }
}

pub(crate) struct AmbientStep<'lane, 'observation> {
    lane: Option<&'lane Lane>,
    previous: RecordRef,
    observation: Option<&'observation mut OwnerStepObservation>,
    _thread: PhantomData<Rc<()>>,
}
impl<'lane, 'observation> AmbientStep<'lane, 'observation> {
    fn enter(
        lane: &'lane Lane,
        mut observation: Option<&'observation mut OwnerStepObservation>,
    ) -> Option<Self> {
        if let Some(facts) = observation.as_mut() {
            **facts = OwnerStepObservation::default();
        }
        if !lane.enter() {
            lane.store().faults.binding_failed();
            return Self::shadow(observation, OwnerEntryObservation::SealedShadow);
        }
        // SAFETY: the lane and outer guards retain their global-store owners;
        // this private guard restores on the same synchronous stack.
        let Some(previous) = (unsafe { binding::try_install_ambient(lane.reference()) }) else {
            lane.leave();
            lane.store().faults.binding_failed();
            if let Some(facts) = observation.as_mut() {
                facts.entry = OwnerEntryObservation::TlsUnavailable;
                facts.exit = AmbientExitObservation::EntryWasUnbound;
            }
            return None;
        };
        if let Some(facts) = observation.as_mut() {
            facts.entry = OwnerEntryObservation::Bound;
        }
        Some(Self {
            lane: Some(lane),
            previous,
            observation,
            _thread: PhantomData,
        })
    }
    fn shadow(
        mut observation: Option<&'observation mut OwnerStepObservation>,
        entry: OwnerEntryObservation,
    ) -> Option<Self> {
        if let Some(facts) = observation.as_mut() {
            **facts = OwnerStepObservation::default();
        }
        // SAFETY: SHADOW denotes no record. The guard restores the exact outer
        // binding on the same stack while every outer owner is still held.
        let Some(previous) = (unsafe { binding::try_install_ambient(RecordRef::SHADOW) }) else {
            crate::lane::global_store().faults.binding_failed();
            if let Some(facts) = observation.as_mut() {
                facts.entry = OwnerEntryObservation::TlsUnavailable;
                facts.exit = AmbientExitObservation::EntryWasUnbound;
            }
            return None;
        };
        if let Some(facts) = observation.as_mut() {
            facts.entry = entry;
        }
        Some(Self {
            lane: None,
            previous,
            observation,
            _thread: PhantomData,
        })
    }
}
impl Drop for AmbientStep<'_, '_> {
    fn drop(&mut self) {
        // SAFETY: same thread and exact saved binding; all owners are still held.
        let restored = unsafe { binding::try_restore_ambient(self.previous) };
        if let Some(lane) = self.lane {
            lane.leave();
        }
        if let Some(facts) = self.observation.as_mut() {
            facts.exit = if restored {
                AmbientExitObservation::Restored
            } else {
                AmbientExitObservation::RestoreTlsUnavailable
            };
        }
    }
}
impl Lane {
    pub(crate) fn run_or_shadow<T>(&self, step: impl FnOnce() -> T) -> T {
        let _guard = AmbientStep::enter(self, None);
        step()
    }
    pub(crate) fn run_or_shadow_observed<T>(
        &self,
        observation: &mut OwnerStepObservation,
        step: impl FnOnce() -> T,
    ) -> T {
        let _guard = AmbientStep::enter(self, Some(observation));
        step()
    }
}
pub(crate) fn run_shadowed<T>(step: impl FnOnce() -> T) -> T {
    let _guard = AmbientStep::shadow(None, OwnerEntryObservation::UncoveredShadow);
    step()
}
pub(crate) fn run_shadowed_observed<T>(
    observation: &mut OwnerStepObservation,
    step: impl FnOnce() -> T,
) -> T {
    let _guard = AmbientStep::shadow(Some(observation), OwnerEntryObservation::UncoveredShadow);
    step()
}

#[cfg(test)]
mod shadow_tests {
    use super::*;
    use crate::attribution::AttributingAllocator;
    use crate::lane::{ATTRIBUTION_THRESHOLD_BYTES, UNATTRIBUTED_SHARDS};

    use std::alloc::{GlobalAlloc, Layout, System};
    use std::panic::{AssertUnwindSafe, catch_unwind};

    fn allocation_owner(allocator: &AttributingAllocator<System>) -> RecordRef {
        let layout = Layout::from_size_align(ATTRIBUTION_THRESHOLD_BYTES, 8).unwrap();
        // SAFETY: one genuine allocation, its reserved token, then its exact free.
        unsafe {
            let pointer = allocator.alloc(layout);
            assert!(!pointer.is_null());
            let reference = RecordRef::read(pointer.add(layout.size()));
            allocator.dealloc(pointer, layout);
            reference
        }
    }

    #[test]
    fn shadow_masks_ambient_and_restores_it_after_return_and_unwind() {
        let manager = crate::LocalMemoryManager::for_coordinator(1 << 20);
        let owner = manager.create_service_observation();
        let allocator = AttributingAllocator::new(System);
        owner.run(|| {
            assert_eq!(
                allocation_owner(&allocator),
                owner.explicit_owner().reference().unwrap()
            );
            let mut observation = OwnerStepObservation::default();
            run_shadowed_observed(&mut observation, || {
                let reference = allocation_owner(&allocator);
                assert!(reference.index < UNATTRIBUTED_SHARDS);
                assert!(!reference.is_shadow());
                assert_eq!(
                    crate::lane::global_store()
                        .snapshot_ref(reference)
                        .unwrap()
                        .slot_pins,
                    0
                );
            });
            assert_eq!(observation.entry(), OwnerEntryObservation::UncoveredShadow);
            assert_eq!(observation.exit(), AmbientExitObservation::Restored);
            assert_eq!(
                allocation_owner(&allocator),
                owner.explicit_owner().reference().unwrap()
            );
            assert!(
                catch_unwind(AssertUnwindSafe(|| run_shadowed(|| panic!(
                    "shadow unwind"
                ))))
                .is_err()
            );
            assert_eq!(
                allocation_owner(&allocator),
                owner.explicit_owner().reference().unwrap()
            );
        });
    }
}
