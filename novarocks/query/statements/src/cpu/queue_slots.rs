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

//! The fixed CPU owner's physical queue positions and waiter order.

use std::{
    collections::{BTreeMap, VecDeque},
    future::{Future, pending},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

use tokio::time::Instant;

use crate::cancellation::{QueryCancellationReason, QueryCancellationView};

use super::bounded_worker::QueueReserveRefusal;

#[derive(Clone, Copy)]
pub(super) enum CpuQueueClass {
    InternalResult,
    #[cfg(test)]
    Secondary,
}

const CLASSES: usize = if cfg!(test) { 2 } else { 1 };

fn wrapped_class(position: usize) -> usize {
    // The current class plus an offset within one rotation can wrap at most once.
    if position < CLASSES {
        position
    } else {
        position - CLASSES
    }
}

#[derive(Clone, Default)]
pub(super) struct QueueWaitControl {
    pub cancellation: Option<QueryCancellationView>,
    pub deadline: Option<Instant>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CpuQueueWaitError {
    Closed,
    FactoryMismatch,
    Cancelled(QueryCancellationReason),
    DeadlineExceeded,
}

impl QueueWaitControl {
    fn check(&self) -> Result<(), CpuQueueWaitError> {
        if let Some(reason) = self
            .cancellation
            .as_ref()
            .and_then(QueryCancellationView::check_reason)
        {
            return Err(CpuQueueWaitError::Cancelled(reason));
        }
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(CpuQueueWaitError::DeadlineExceeded);
        }
        Ok(())
    }
}

pub(super) struct CpuQueueSlots {
    state: Mutex<State>,
}

struct State {
    closed: bool,
    available: usize,
    next_id: u64,
    next_class: usize,
    queues: [VecDeque<u64>; CLASSES],
    waiters: BTreeMap<u64, Waiter>,
}

struct Waiter {
    class: CpuQueueClass,
    control: QueueWaitControl,
    assigned: bool,
    waker: Option<Waker>,
}

impl CpuQueueSlots {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(State {
                closed: false,
                available: capacity,
                next_id: 0,
                next_class: 0,
                queues: Default::default(),
                waiters: BTreeMap::new(),
            }),
        }
    }

    pub(super) fn available_permits(&self) -> usize {
        self.state.lock().unwrap().available
    }

    #[cfg(test)]
    pub(super) fn try_acquire_owned(
        self: &Arc<Self>,
    ) -> Result<CpuQueuePermit, QueueReserveRefusal> {
        let mut state = self.state.lock().unwrap();
        state.try_acquire()?;
        state.next_class = wrapped_class(1);
        Ok(CpuQueuePermit(self.clone()))
    }

    pub(super) async fn acquire(
        self: &Arc<Self>,
        class: CpuQueueClass,
        control: QueueWaitControl,
    ) -> Result<CpuQueuePermit, CpuQueueWaitError> {
        control.check()?;
        let wait = SlotWait {
            owner: self,
            class,
            control: &control,
            id: None,
        };
        let cancelled = async {
            match &control.cancellation {
                Some(view) => view.cancelled().await,
                None => pending().await,
            }
        };
        let expired = async {
            match control.deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => pending::<()>().await,
            }
        };
        tokio::select! {
            biased;
            reason = cancelled => Err(CpuQueueWaitError::Cancelled(reason)),
            () = expired => Err(CpuQueueWaitError::DeadlineExceeded),
            slot = wait => slot,
        }
    }

    /// Close capacity admission with the owner's queue still locked. Notify
    /// the original waiters only after returning to the outer lock boundary.
    pub(super) fn close(&self) -> Vec<Waker> {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        state
            .waiters
            .values_mut()
            .filter_map(|waiter| waiter.waker.take())
            .collect()
    }

    fn return_slot(&self) {
        let wakes = {
            let mut state = self.state.lock().unwrap();
            state.available += 1;
            state.assign()
        };
        for waker in wakes {
            waker.wake();
        }
    }
}

impl State {
    fn try_acquire(&mut self) -> Result<(), QueueReserveRefusal> {
        if self.closed {
            return Err(QueueReserveRefusal::Closed);
        }
        if self.available == 0 {
            return Err(QueueReserveRefusal::Full);
        }
        self.available -= 1;
        Ok(())
    }

    fn assign(&mut self) -> Vec<Waker> {
        let mut wakes = Vec::new();
        while !self.closed && self.available > 0 {
            let Some(class) = (0..CLASSES)
                .map(|offset| wrapped_class(self.next_class + offset))
                .find(|&class| !self.queues[class].is_empty())
            else {
                break;
            };
            let id = self.queues[class].pop_front().unwrap();
            let waiter = self.waiters.get_mut(&id).unwrap();
            wakes.extend(waiter.waker.take());
            if waiter.control.check().is_ok() {
                waiter.assigned = true;
                self.available -= 1;
                self.next_class = wrapped_class(class + 1);
            }
        }
        wakes
    }
}

pub(super) struct CpuQueuePermit(Arc<CpuQueueSlots>);

impl Drop for CpuQueuePermit {
    fn drop(&mut self) {
        self.0.return_slot();
    }
}

struct SlotWait<'a> {
    owner: &'a Arc<CpuQueueSlots>,
    class: CpuQueueClass,
    control: &'a QueueWaitControl,
    id: Option<u64>,
}

impl Future for SlotWait<'_> {
    type Output = Result<CpuQueuePermit, CpuQueueWaitError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let current = cx.waker().clone();
        let mut state = self.owner.state.lock().unwrap();
        self.control.check()?;
        if state.closed {
            return Poll::Ready(Err(CpuQueueWaitError::Closed));
        }
        if let Some(id) = self.id {
            let waiter = state.waiters.get_mut(&id).unwrap();
            if waiter.assigned {
                let retired = state.waiters.remove(&id);
                drop(state);
                self.id = None;
                drop(retired);
                return Poll::Ready(Ok(CpuQueuePermit(self.owner.clone())));
            }
            let previous = waiter.waker.replace(current);
            drop(state);
            drop(previous);
            return Poll::Pending;
        }

        if state.try_acquire().is_ok() {
            state.next_class = wrapped_class(self.class as usize + 1);
            return Poll::Ready(Ok(CpuQueuePermit(self.owner.clone())));
        }
        let id = state.next_id;
        state.next_id = id
            .checked_add(1)
            .expect("CPU queue waiter identity exhausted");
        state.queues[self.class as usize].push_back(id);
        state.waiters.insert(
            id,
            Waiter {
                class: self.class,
                control: self.control.clone(),
                assigned: false,
                waker: Some(current),
            },
        );
        drop(state);
        self.id = Some(id);
        Poll::Pending
    }
}

impl Drop for SlotWait<'_> {
    fn drop(&mut self) {
        let Some(id) = self.id else { return };
        let (retired, wakes) = {
            let mut state = self.owner.state.lock().unwrap();
            let waiter = state.waiters.remove(&id).unwrap();
            if waiter.assigned {
                state.available += 1;
            } else {
                state.queues[waiter.class as usize].retain(|&queued| queued != id);
            }
            (waiter, state.assign())
        };
        drop(retired);
        for waker in wakes {
            waker.wake();
        }
    }
}
