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

pub(crate) mod ingress;
mod ready_queue;
use ingress::{MountedInput, SharedIngress};
use ready_queue::ReadyQueue;

use crate::{WorkError, WorkId, WorkOwner, WorkloadControl, scope::Inner};
use std::collections::BTreeMap;
use std::{
    any::Any,
    future::Future,
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};
use tokio::sync::{Notify, futures::OwnedNotified};

struct PollWake {
    queued: AtomicBool,
    work: WorkId,
    changed: Weak<ReadyQueue>,
}
impl Wake for PollWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if let Some(queue) = self.changed.upgrade()
            && queue.publish(self)
        {
            queue.notify();
        }
    }
}

// Root-owned frame and result are destroyed before the actual mount footer.
struct Position<F: Future, C = ()> {
    frame: Option<Pin<Box<Option<F>>>>,
    output: Option<F::Output>,
    // Context remains strong through factory/poll/frame cleanup, including
    // unwind. It is never passed to the business factory or future.
    context: Option<C>,
    footer: Option<Footer>,
    // A receiving owner can decline a completed packet. Keep that SAME outer
    // completion in this original position instead of discarding its source.
    retained: Option<PollTurnCompletion<C, F::Output>>,
}
struct Footer {
    wake: Arc<PollWake>,
    _pin: MountPin,
}
struct MountPin {
    inner: Arc<Inner>,
    work: WorkId,
    role: usize,
    registration: Arc<()>,
}
impl Drop for MountPin {
    fn drop(&mut self) {
        self.inner.update_facts(|state| {
            let node = state.nodes.get_mut(&self.work).expect("mounted work");
            assert!(node.mounted);
            node.mounted = false;
            state.collect(self.work);
        });
    }
}

/// A completed value keeps its original footer until the value actually exits.
/// There is no consuming callback or raw take API.
pub struct PollOutput<O> {
    value: O,
    footer: Footer,
}
impl<O> PollOutput<O> {
    pub fn value(&self) -> &O {
        &self.value
    }
}
/// The two real catch sites retain their original payloads. If frame cleanup
/// fails after Ready, the original output remains under this same footer too.
/// Borrowing reveals facts; it cannot detach an owned value from its custody.
pub struct PollFailure<O> {
    primary: Box<dyn Any + Send>,
    cleanup: Option<Box<dyn Any + Send>>,
    output: Option<O>,
}
impl<O> PollFailure<O> {
    pub fn primary(&self) -> &(dyn Any + Send) {
        self.primary.as_ref()
    }
    pub fn cleanup(&self) -> Option<&(dyn Any + Send)> {
        self.cleanup.as_deref()
    }
    pub fn output(&self) -> Option<&O> {
        self.output.as_ref()
    }
}
pub enum PollCompletion<O> {
    Ready(PollOutput<O>),
    Panicked(PollOutput<PollFailure<O>>),
}
/// A completion's association is outside the unchanged original value/failure
/// packet. Receiving owners must remove this outer context before storing that
/// packet in the context's own source cell, otherwise they could create a cycle.
/// No source-exit fact follows from dropping the association or its absence.
pub struct PollTurnCompletion<C, O> {
    completion: PollCompletion<O>,
    context: C,
    // The packet leaves first, then C. This same original Wake keeps the slot
    // unreapable through C's actual destructor, without a new allocation.
    _context_backing: Arc<PollWake>,
}
impl<C, O> PollTurnCompletion<C, O> {
    /// Borrows the same association without cloning or granting source rights.
    pub fn context(&self) -> &C {
        &self.context
    }

    /// Borrows the unchanged packet; no value, cause or footer can be detached.
    pub fn completion(&self) -> &PollCompletion<O> {
        &self.completion
    }

    /// Separates the association from the original packet without changing
    /// that packet's value, failure payloads or footer. The receiving owner
    /// must keep their custody related after the move. The packet still owns
    /// its original footer when this outer temporary Wake alias leaves.
    pub fn into_parts(self) -> (C, PollCompletion<O>) {
        let Self {
            completion,
            context,
            _context_backing,
        } = self;
        drop(_context_backing);
        (context, completion)
    }
}
pub struct RolePollBank<I, F: Future, M, C = ()> {
    inner: Arc<Inner>,
    role: usize,
    make: M,
    changed: Arc<Notify>,
    ready: Arc<ReadyQueue>,
    waiter: Pin<Box<OwnedNotified>>,
    positions: BTreeMap<WorkId, Position<F, C>>,
    // The original receiving cells/registration leave after every root field.
    shared: Arc<SharedIngress<I, C>>,
}
impl<I, F: Future, M: Fn(WorkOwner, I) -> F, C> RolePollBank<I, F, M, C> {
    pub fn install_with_context(
        control: &mut WorkloadControl,
        role: usize,
        make: M,
    ) -> Result<Self, WorkError> {
        let inner = &control.inner;
        {
            let mut state = inner.state.lock().unwrap();
            if state.ready || state.closed || !state.roles.insert(role) {
                return Err(WorkError::Conflict);
            }
        }
        let changed = Arc::new(Notify::new());
        let ready = ReadyQueue::new(changed.clone());
        let shared = Arc::new(SharedIngress {
            inner: inner.clone(),
            role,
            ready: ready.clone(),
            inputs: Default::default(),
            stopped: AtomicBool::new(false),
            _registration: BankRegistration {
                inner: inner.clone(),
                role,
                live: Arc::new(()),
            },
        });
        Ok(Self {
            inner: inner.clone(),
            role,
            make,
            ready,
            waiter: Box::pin(changed.clone().notified_owned()),
            changed,
            positions: Default::default(),
            shared,
        })
    }
    pub fn retirement_observer(&self) -> RoleBackingRetirementObserver {
        RoleBackingRetirementObserver {
            live: Arc::downgrade(&self.shared._registration.live),
        }
    }
    pub fn ingress(&self) -> Result<ingress::RoleIngress<I, C>, WorkError> {
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(WorkError::Closed);
        }
        Ok(ingress::RoleIngress {
            shared: Arc::downgrade(&self.shared),
        })
    }

    /// Retain a declined, still-whole completion in its SAME original position.
    /// Refusal leaves the source unchanged. This does not run foreign Drop,
    /// poll a future, notify or create an exit/settlement fact. The caller must
    /// not split the association from its packet before this transaction.
    /// Retained failure custody prevents an ordinary successful root shutdown;
    /// loss of the bank itself is not a substitute for external root custody.
    pub fn retain_completion_in(
        &mut self,
        source: &mut Option<PollTurnCompletion<C, F::Output>>,
    ) -> Result<(), WorkError> {
        let original = source.as_ref().ok_or(WorkError::Released)?;
        let footer = match &original.completion {
            PollCompletion::Ready(output) => &output.footer,
            PollCompletion::Panicked(output) => &output.footer,
        };
        if !Arc::ptr_eq(&footer._pin.inner, &self.inner) {
            return Err(WorkError::ForeignAuthority);
        }
        if footer._pin.role != self.role {
            return Err(WorkError::Conflict);
        }
        if !Arc::ptr_eq(&footer._pin.registration, &self.shared._registration.live)
            || self.positions.contains_key(&footer._pin.work)
        {
            return Err(WorkError::Conflict);
        }
        self.positions.insert(
            footer._pin.work,
            Position {
                frame: None,
                output: None,
                context: None,
                footer: None,
                retained: source.take(),
            },
        );
        Ok(())
    }

    pub fn stop_ingress(&self) {
        self.shared.stop();
    }

    /// Observes only sources still owned by this bank after its ingress cut.
    /// This excludes PollOutput packets already handed to a receiving owner,
    /// stale Wakers, sender tails and the root task itself. It is not a reclaim
    /// proof. Join the root and observe retirement separately.
    pub fn has_owned_sources_after_stop(&self) -> Result<bool, WorkError> {
        let inputs = self.shared.inputs.lock().unwrap();
        if !self.shared.stopped.load(Ordering::Acquire) {
            return Err(WorkError::NotReady);
        }
        Ok(!inputs.is_empty() || !self.positions.is_empty())
    }

    /// Level-triggered readiness. Register before reading the real queue;
    /// a consumed Notify permit never stands in for the queue's contents.
    pub fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.waiter.as_mut().enable();
        if !self.ready.is_empty() {
            return Poll::Ready(());
        }
        match self.waiter.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(()) => {
                self.waiter
                    .as_mut()
                    .set(Arc::clone(&self.changed).notified_owned());
                // A stale signal can cause one finite empty service turn.
                Poll::Ready(())
            }
        }
    }

    /// Poll at most the given number of actual ready hints. None means no
    /// completion in this turn; poll_ready still checks any remaining items.
    pub fn progress_turn(
        &mut self,
        budget: NonZeroUsize,
    ) -> Option<PollTurnCompletion<C, F::Output>> {
        for _ in 0..budget.get() {
            let Some(wake) = self.ready.pop() else {
                break;
            };
            let mounted = self.shared.take_input(wake.work);
            if mounted.is_some() {
                assert!(
                    self.positions
                        .insert(
                            wake.work,
                            Position {
                                frame: None,
                                output: None,
                                footer: None,
                                context: None,
                                retained: None
                            }
                        )
                        .is_none()
                );
            }
            let Some(position) = self.positions.get_mut(&wake.work) else {
                continue;
            };
            let input = mounted.map(
                |MountedInput {
                     owner,
                     input,
                     context,
                     footer,
                 }| {
                    assert!(position.footer.is_none());
                    assert!(position.output.is_none());
                    assert!(position.context.is_none());
                    assert!(position.retained.is_none());
                    position.context = Some(context);
                    position.footer = Some(footer);
                    (owner, input)
                },
            );
            let Some(footer) = position.footer.as_ref() else {
                // A completed role can still have a queued stale wake. Its
                // actual Arc exits here, outside the queue and State locks.
                continue;
            };
            assert!(
                Arc::ptr_eq(&footer.wake, &wake),
                "ready hint retains its original anchor"
            );
            let construction = if let Some((owner, input)) = input {
                catch_unwind(AssertUnwindSafe(|| {
                    let frame = position.frame.get_or_insert_with(|| Box::pin(None));
                    frame.as_mut().set(Some((self.make)(owner, input)))
                }))
            } else {
                Ok(())
            };
            let mut primary = construction.err();
            if primary.is_none() {
                let waker = Waker::from(Arc::clone(&position.footer.as_ref().unwrap().wake));
                let mut context = Context::from_waker(&waker);
                let polled = catch_unwind(AssertUnwindSafe(|| {
                    position
                        .frame
                        .as_mut()
                        .unwrap()
                        .as_mut()
                        .as_pin_mut()
                        .unwrap()
                        .poll(&mut context)
                }));
                match polled {
                    Ok(Poll::Pending) => continue,
                    Ok(Poll::Ready(value)) => position.output = Some(value),
                    Err(payload) => primary = Some(payload),
                }
            }
            // All frame/input temporaries and callbacks leave before the footer.
            let cleared = catch_unwind(AssertUnwindSafe(|| {
                if let Some(frame) = &mut position.frame {
                    frame.as_mut().set(None);
                }
            }));
            let mut cleanup = cleared.err();
            if primary.is_none() {
                primary = cleanup.take();
            }
            let mut position = self.positions.remove(&wake.work).unwrap();
            let context = position.context.take().unwrap();
            let footer = position.footer.take().unwrap();
            let context_backing = Arc::clone(&footer.wake);
            let completion = if let Some(primary) = primary {
                PollCompletion::Panicked(PollOutput {
                    value: PollFailure {
                        primary,
                        cleanup,
                        output: position.output.take(),
                    },
                    footer,
                })
            } else {
                PollCompletion::Ready(PollOutput {
                    value: position.output.take().unwrap(),
                    footer,
                })
            };
            return Some(PollTurnCompletion {
                completion,
                context,
                _context_backing: context_backing,
            });
        }
        None
    }
}

impl<I, F: Future, M, C> Drop for RolePollBank<I, F, M, C> {
    fn drop(&mut self) {
        self.shared.stop();
    }
}

struct BankRegistration {
    inner: Arc<Inner>,
    role: usize,
    live: Arc<()>,
}
impl Drop for BankRegistration {
    fn drop(&mut self) {
        self.inner
            .update_facts(|state| assert!(state.roles.remove(&self.role)));
    }
}
/// The observation covers the bank, sender tails and delivered packets.
/// The caller joins the actual root independently.
pub struct RoleBackingRetirementObserver {
    live: Weak<()>,
}
impl RoleBackingRetirementObserver {
    pub fn is_reclaimed(&self) -> Result<bool, WorkError> {
        Ok(self.live.strong_count() == 0)
    }
}

#[cfg(test)]
mod tests;
