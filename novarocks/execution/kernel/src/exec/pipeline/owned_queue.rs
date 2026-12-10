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
//! Original bounded single-consumer mailbox. Positions and payload storage are
//! independent, so publishing an admitted value never allocates a new block.
use super::driver_step::{check_work, run_work};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use futures::task::AtomicWaker;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
pub(crate) use tokio::sync::mpsc::error;

struct State<T> {
    ready: bool,
    values: VecDeque<T>,
    senders: usize,
    reserved: usize,
    accepting: bool,
}
struct Queue<T> {
    capacity: usize,
    state: Mutex<State<T>>,
    waiter: AtomicWaker,
}
pub(crate) struct Sender<T>(Arc<Queue<T>>);
pub(crate) struct Receiver<T>(Arc<Queue<T>>);
pub(crate) struct OwnedPermit<T>(Option<Sender<T>>);

pub(crate) fn channel<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    assert!(capacity > 0, "a mailbox must offer a position");
    let queue = Arc::new(Queue {
        capacity,
        state: Mutex::new(State {
            ready: false,
            values: VecDeque::new(),
            senders: 1,
            reserved: 0,
            accepting: true,
        }),
        waiter: AtomicWaker::new(),
    });
    (Sender(Arc::clone(&queue)), Receiver(queue))
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.0.state.lock().unwrap().senders += 1;
        Self(Arc::clone(&self.0))
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let last = {
            let mut state = self.0.state.lock().unwrap();
            state.senders -= 1;
            state.senders == 0
        };
        if last {
            self.0.waiter.wake();
        }
    }
}

impl<T> Sender<T> {
    pub(crate) fn prepare(
        &self,
        account: Option<&novarocks_memory::Account>,
        memory: Option<&novarocks_memory::MemoryScope>,
    ) -> ExecutionResult<()> {
        if self.0.state.lock().unwrap().ready {
            return Ok(());
        }
        let mut state = self.0.state.lock().unwrap();
        if !state.ready {
            let mut values = VecDeque::new();
            let allocate = || {
                values.try_reserve_exact(self.0.capacity).map_err(|source| {
                    ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Allocation {
                        requested: self.0.capacity.saturating_mul(size_of::<T>()),
                        source,
                    })
                })
            };
            if let Some(scope) = memory {
                scope.run(allocate).map_err(|cause| {
                    ExecutionFailure::pooled_memory_refusal(scope, cause.into())
                })??;
                scope
                    .check_limit()
                    .map_err(|cause| ExecutionFailure::task_memory_limit(scope, cause))?;
            } else {
                run_work(account, allocate)?;
                check_work(account)?;
            }
            state.values = values;
            state.ready = true;
        }
        Ok(())
    }

    pub(crate) fn try_reserve_owned(self) -> Result<OwnedPermit<T>, error::TrySendError<Self>> {
        let available = {
            let mut state = self.0.state.lock().unwrap();
            if !state.accepting {
                None
            } else if state.values.len() + state.reserved == self.0.capacity {
                Some(false)
            } else {
                state.reserved += 1;
                Some(true)
            }
        };
        match available {
            None => Err(error::TrySendError::Closed(self)),
            Some(false) => Err(error::TrySendError::Full(self)),
            Some(true) => Ok(OwnedPermit(Some(self))),
        }
    }

    #[cfg(test)]
    pub(crate) fn try_send(&self, value: T) -> Result<(), error::TrySendError<T>> {
        let mut state = self.0.state.lock().unwrap();
        if !state.accepting {
            return Err(error::TrySendError::Closed(value));
        }
        if state.values.len() + state.reserved == self.0.capacity {
            return Err(error::TrySendError::Full(value));
        }
        assert!(state.ready, "the original queue owner must prepare storage");
        state.values.push_back(value);
        drop(state);
        self.0.waiter.wake();
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        let state = self.0.state.lock().unwrap();
        self.0.capacity - state.values.len() - state.reserved
    }
}

impl<T> OwnedPermit<T> {
    /// Returns false when the receiver already closed. The original publish
    /// action runs with the exact position still owned and the queue guarded.
    pub(crate) fn publish<E>(
        mut self,
        value: T,
        before_visibility: impl FnOnce() -> Result<(), E>,
    ) -> Result<bool, E> {
        let sender = self.0.as_ref().expect("one queue position");
        let mut state = sender.0.state.lock().unwrap();
        if !state.accepting {
            return Ok(false);
        }
        assert!(state.ready, "the original queue owner must prepare storage");
        before_visibility()?;
        state.reserved -= 1;
        state.values.push_back(value);
        drop(state);
        sender.0.waiter.wake();
        // Send consumes the permit, but not the sender count stored with it.
        // Drop the sender outside the queue lock.
        drop(self.0.take());
        Ok(true)
    }
}

impl<T> Drop for OwnedPermit<T> {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            sender.0.state.lock().unwrap().reserved -= 1;
            sender.0.waiter.wake();
        }
    }
}

impl<T> Receiver<T> {
    pub(crate) fn close(&mut self) {
        self.0.state.lock().unwrap().accepting = false;
    }

    pub(crate) fn try_recv(&mut self) -> Result<T, error::TryRecvError> {
        let mut state = self.0.state.lock().unwrap();
        if let Some(value) = state.values.pop_front() {
            return Ok(value);
        }
        if state.senders == 0 || !state.accepting {
            return Err(error::TryRecvError::Disconnected);
        }
        Err(error::TryRecvError::Empty)
    }

    pub(crate) fn poll_recv(&mut self, context: &mut Context<'_>) -> Poll<Option<T>> {
        self.0.waiter.register(context.waker());
        match self.try_recv() {
            Ok(value) => Poll::Ready(Some(value)),
            Err(error::TryRecvError::Disconnected) => Poll::Ready(None),
            Err(error::TryRecvError::Empty) => Poll::Pending,
        }
    }

    pub(crate) async fn recv(&mut self) -> Option<T> {
        std::future::poll_fn(|context| self.poll_recv(context)).await
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let values = {
            let mut state = self.0.state.lock().unwrap();
            state.accepting = false;
            std::mem::take(&mut state.values)
        };
        drop(values);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refused_publication_hides_value_and_returns_reserved_position() {
        let (sender, mut receiver) = channel(1);
        sender.prepare(None, None).unwrap();
        let permit = sender.clone().try_reserve_owned().ok().unwrap();
        assert_eq!(sender.capacity(), 0);
        assert_eq!(permit.publish(7, || Err("refused")), Err("refused"));
        assert_eq!(receiver.try_recv(), Err(error::TryRecvError::Empty));
        assert_eq!(sender.capacity(), 1);
        let permit = sender.clone().try_reserve_owned().ok().unwrap();
        assert_eq!(permit.publish(9, || Ok::<_, ()>(())), Ok(true));
        assert_eq!(receiver.try_recv(), Ok(9));
        assert_eq!(sender.capacity(), 1);
    }

    #[test]
    fn guarded_work_handoff_wakes_readers_and_preserves_earlier_publication_on_refusal() {
        use futures::task::{ArcWake, waker};
        use novarocks_memory::attribution::AttributingAllocator;
        use novarocks_memory::{CapacityError, ExternalRef};
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::num::NonZeroU64;
        use std::sync::mpsc::{Receiver as Signal, Sender as SendSignal, channel as signal};
        use std::time::Duration;

        struct PublicationObserver {
            available: SendSignal<()>,
            read: Mutex<Signal<()>>,
        }
        impl ArcWake for PublicationObserver {
            fn wake_by_ref(observer: &Arc<Self>) {
                observer.available.send(()).unwrap();
                observer
                    .read
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
        }

        let authority = crate::runtime::execution_runtime::test_memory_authority();
        let work = authority
            .create_governed_work(ExternalRef::NONE, NonZeroU64::new(1024).unwrap())
            .unwrap();
        let (sender, mut receiver) = channel(2);
        sender.prepare(Some(&work), None).unwrap();
        let (available, observed) = signal();
        let (release, read) = signal();
        let waker = waker(Arc::new(PublicationObserver {
            available,
            read: Mutex::new(read),
        }));
        assert!(
            receiver
                .poll_recv(&mut Context::from_waker(&waker))
                .is_pending()
        );
        std::thread::scope(|scope| {
            let permit = sender.clone().try_reserve_owned().ok().unwrap();
            let work = &work;
            let publish = scope.spawn(move || permit.publish(7, || check_work(Some(work))));
            observed.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(receiver.try_recv(), Ok(7));
            release.send(()).unwrap();
            assert!(matches!(publish.join().unwrap(), Ok(true)));
        });

        let accepted = sender.clone().try_reserve_owned().ok().unwrap();
        assert!(matches!(
            accepted.publish(9, || check_work(Some(&work))),
            Ok(true)
        ));
        let refused = sender.clone().try_reserve_owned().ok().unwrap();
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align(1024, 8).unwrap();
        // SAFETY: the test owns this exact backing until its matching deallocation.
        let backing = work
            .run_work_scope(|| unsafe { allocator.alloc(layout) })
            .unwrap();
        assert!(!backing.is_null());
        assert!(refused.publish(11, || check_work(Some(&work))).is_err());
        assert!(matches!(
            work.work_terminal_failure(),
            Some(CapacityError::QueryLimit(_))
        ));
        assert_eq!(receiver.try_recv(), Ok(9));
        assert_eq!(receiver.try_recv(), Err(error::TryRecvError::Empty));
        assert_eq!(sender.capacity(), 2);
        unsafe { allocator.dealloc(backing, layout) };
        assert_eq!(work.work_committed_bytes(), Some(0));
    }

    #[test]
    fn receiver_close_wins_before_original_publication_callback() {
        let (sender, mut receiver) = channel(1);
        sender.prepare(None, None).unwrap();
        let permit = sender.clone().try_reserve_owned().ok().unwrap();
        receiver.close();
        assert_eq!(
            permit.publish(7, || panic!("closed queue attempted publication")),
            Ok::<_, ()>(false)
        );
        assert_eq!(receiver.try_recv(), Err(error::TryRecvError::Disconnected));
        assert_eq!(sender.capacity(), 1);
    }
}
