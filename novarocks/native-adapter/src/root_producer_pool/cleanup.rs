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
//! Return one original potentially blocking call to its paid Root slot.

use super::*;

/// Only a matching stage can consume this return. Weak identity does not keep
/// a retired pool, slot or job alive through a stale notification.
#[derive(Clone)]
pub(crate) struct RootCleanupCompletion {
    pub(super) core: Weak<Core>,
    pub(super) ticket: Ticket,
    pub(super) ordinal: usize,
}

impl RootCleanupCompletion {
    pub(super) fn complete(&self, result: RootCleanupProgress) -> bool {
        if result == RootCleanupProgress::Pending {
            return false;
        }
        let Some(core) = self.core.upgrade() else {
            return false;
        };
        let report = {
            let mut state = core.state.lock().expect("root producer cleanup receipt");
            let Some(slot) = state.slots.get_mut(self.ticket.index) else {
                return false;
            };
            if slot.generation != self.ticket.generation
                || slot.phase != Phase::Cleanup
                || slot.next_cleanup != self.ordinal
                || slot.cleanup_result != Some(RootCleanupProgress::Pending)
            {
                return false;
            }
            let report = if result == RootCleanupProgress::Unresolved && !slot.execution_failed {
                slot.execution_failed = true;
                if let Some(work) = &slot.local_work {
                    work.unresolved();
                }
                slot.exit.clone()
            } else {
                None
            };
            slot.cleanup_result = Some(result);
            // An early callback leaves its receipt for the original caller.
            // A parked callback owns the wake. Never call the phase again.
            if !slot.running {
                queue(&mut state, self.ticket);
            }
            report
        };
        if let Some(exit) = report {
            exit.report(RootProducerPoolFailure::Cleanup);
        }
        core.changed.notify_all();
        true
    }

    pub(crate) fn defer(
        self,
        observation: LaneShards,
        action: impl FnOnce() -> RootCleanupProgress + Send + 'static,
    ) -> RootCleanupProgress {
        let Some(core) = self.core.upgrade() else {
            return RootCleanupProgress::Unresolved;
        };
        let return_to = self.clone();
        dispatch(&core, LostCall::Cleanup(self), move || {
            let result = catch_unwind(AssertUnwindSafe(|| observation.run(action)));
            let receipt = match result {
                Ok(RootCleanupProgress::Exited) => RootCleanupProgress::Exited,
                Ok(_) => RootCleanupProgress::Unresolved,
                Err(payload) => {
                    if let Some(core) = return_to.core.upgrade() {
                        execution_fault(
                            &core,
                            return_to.ticket,
                            RootProducerPoolFailure::Cleanup,
                            return_to.ordinal + 2,
                            payload,
                            &observation,
                        );
                    }
                    RootCleanupProgress::Unresolved
                }
            };
            drop(observation);
            return_to.complete(receipt);
        });
        RootCleanupProgress::Pending
    }
}

enum LostCall {
    Cleanup(RootCleanupCompletion),
    RetireTurn(Arc<Core>, Ticket),
    Dispose(Arc<Core>, Ticket),
}
struct BlockingReturn(Option<LostCall>);
impl Drop for BlockingReturn {
    fn drop(&mut self) {
        // Runtime shutdown may reject a queued blocking action before its
        // first instruction. The slot still owns the original rich captures.
        match self.0.take() {
            Some(LostCall::Cleanup(receipt)) => {
                receipt.complete(RootCleanupProgress::Unresolved);
            }
            Some(LostCall::RetireTurn(core, ticket)) => {
                execution_unresolved(&core, ticket, RootProducerPoolFailure::Cleanup);
                finish_call(&core, ticket, true);
            }
            Some(LostCall::Dispose(core, ticket)) => {
                execution_unresolved(&core, ticket, RootProducerPoolFailure::JobDrop);
                let exit = core.state.lock().expect("original Root disposal").slots[ticket.index]
                    .exit
                    .clone()
                    .unwrap();
                settle_exit(&core, ticket, exit, RootProducerExitStatus::Unresolved);
            }
            None => {}
        }
    }
}
impl BlockingReturn {
    fn run(mut self, action: impl FnOnce()) {
        let pool = match self.0.as_ref().unwrap() {
            LostCall::Cleanup(receipt) => receipt.core.as_ptr(),
            LostCall::RetireTurn(core, _) | LostCall::Dispose(core, _) => Arc::as_ptr(core),
        };
        let previous = CURRENT_POOL.with(|p| p.replace(pool as usize));
        let result = catch_unwind(AssertUnwindSafe(action));
        CURRENT_POOL.with(|p| p.set(previous));
        if let Err(payload) = result {
            std::mem::forget(payload);
            novarocks_process_stop::stop(
                novarocks_process_stop::Category::SharedCorruption,
                "root_producer_worker",
                "Blocking return failed outside the Root job boundary",
            );
        }
        self.0 = None;
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "The original Root slot owns this call until its receipt, including runtime refusal. See ADR-0218."
)]
fn dispatch(core: &Core, lost: LostCall, action: impl FnOnce() + Send + 'static) {
    let guard = BlockingReturn(Some(lost));
    // The blocking pool can grow its queue or start a thread here, while
    // the caller is inside the producer's observation. Only submission is
    // service work. The callback and its owners run on the original lanes.
    core.service.run_service(|| {
        drop(core.blocking.spawn_blocking(move || guard.run(action)));
    });
}

pub(super) fn dispose(core: &Arc<Core>, ticket: Ticket) {
    let original = core.clone();
    dispatch(core, LostCall::Dispose(core.clone(), ticket), move || {
        dispose_on_host(&original, ticket)
    });
}

/// The slot remains running across this single handoff. An input's physical
/// exit may wake the next turn or race cancellation. The normal return path
/// consumes both under the same lock after the original borrow ends.
pub(super) fn retire_turn(core: &Arc<Core>, ticket: Ticket, job: Arc<dyn RootProducerJob>) {
    let original = core.clone();
    dispatch(
        core,
        LostCall::RetireTurn(core.clone(), ticket),
        move || {
            let observation = job.memory_observation();
            match catch_unwind(AssertUnwindSafe(|| observation.run(|| job.retire_turn()))) {
                Ok(RootCleanupProgress::Exited) => {}
                Ok(_) => execution_unresolved(&original, ticket, RootProducerPoolFailure::Cleanup),
                Err(payload) => {
                    execution_fault(
                        &original,
                        ticket,
                        RootProducerPoolFailure::Turn,
                        0,
                        payload,
                        observation,
                    );
                    original.state.lock().expect("original Root turn").slots[ticket.index]
                        .cancel_requested = true;
                }
            }
            drop(job);
            finish_call(&original, ticket, true);
        },
    );
}
