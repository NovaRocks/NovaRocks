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

//! One-way stop signals for scoped work.
//!
//! The owner can stop its own subtree. A view can only observe that decision;
//! neither Tokio's token nor a task registry becomes part of the connector
//! contract. Cancellation is a wakeup, not a typed failure cause or evidence
//! that started work has drained.

#[cfg(all(test, loom))]
use loom::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
#[cfg(not(all(test, loom)))]
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll, Waker};

// Registrations belong only to polled, live StopWait futures. There is no
// child registry, detached relay task, or history of dropped observers.
#[derive(Default)]
struct StopSignal {
    stopped: AtomicBool,
    waiters: Mutex<BTreeMap<usize, Waker>>,
}

// A live allocation identifies one observer registration. It is process-local
// bookkeeping only; neither addresses nor IDs cross a Connector boundary.
struct WaiterIdentity;

struct StopWait {
    signal: Arc<StopSignal>,
    identity: Arc<WaiterIdentity>,
}

impl Future for StopWait {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.signal.stopped.load(Ordering::Acquire) {
            return Poll::Ready(());
        }
        // Cloning and dropping an arbitrary Waker may invoke user callbacks.
        // Neither action, nor waking, is permitted under the signal mutex.
        let mut next_waker = Some(cx.waker().clone());
        let key = Arc::as_ptr(&self.identity) as usize;
        let (stopped, previous) = {
            let mut waiters = self
                .signal
                .waiters
                .lock()
                .expect("stop signal mutex poisoned");
            if self.signal.stopped.load(Ordering::Acquire) {
                (true, None)
            } else {
                (
                    false,
                    waiters.insert(key, next_waker.take().expect("registered waker exists")),
                )
            }
        };
        drop(previous);
        drop(next_waker);
        if stopped {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl Drop for StopWait {
    fn drop(&mut self) {
        let key = Arc::as_ptr(&self.identity) as usize;
        let previous = {
            self.signal
                .waiters
                .lock()
                .expect("stop signal mutex poisoned")
                .remove(&key)
        };
        drop(previous);
    }
}

/// The only capability allowed to request a stop for one operation subtree.
#[derive(Clone, Default)]
pub struct StopSource {
    signal: Arc<StopSignal>,
    parent: Option<StopToken>,
}

/// A read-only view of one operation's stop state.
#[derive(Clone)]
pub struct StopToken {
    inner: StopViewInner,
}

#[derive(Clone)]
enum StopViewInner {
    Signal(Arc<StopSignal>),
    Any(Arc<[StopToken]>),
}

impl StopSource {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn view(&self) -> StopToken {
        let own = StopToken {
            inner: StopViewInner::Signal(self.signal.clone()),
        };
        match &self.parent {
            Some(parent) => StopToken::any_of(parent.clone(), [own]),
            None => own,
        }
    }

    /// Derive a child that the caller may stop without stopping this owner.
    pub fn child(&self) -> Self {
        Self {
            signal: Arc::new(StopSignal::default()),
            parent: Some(self.view()),
        }
    }

    pub fn request_stop(&self) {
        for waker in self.take_stop_waiters() {
            waker.wake();
        }
    }

    /// Publish the stop before handing the original waiters to a supervised
    /// dispatcher. Subsequent registrations observe the stop immediately.
    pub fn take_stop_waiters(&self) -> impl ExactSizeIterator<Item = Waker> + use<> {
        let mut waiters = self
            .signal
            .waiters
            .lock()
            .expect("stop signal mutex poisoned");
        self.signal.stopped.store(true, Ordering::Release);
        std::mem::take(&mut *waiters).into_values()
    }

    pub fn is_stopped(&self) -> bool {
        self.signal.stopped.load(Ordering::Acquire)
            || self.parent.as_ref().is_some_and(StopToken::is_stopped)
    }
}

impl StopToken {
    /// Combine independent, already-admitted stop authorities. Constructing a
    /// view installs no task or subscription; awaiting it registers with each
    /// source and observes a stop that happened before the await as well.
    pub fn any_of(first: Self, others: impl IntoIterator<Item = Self>) -> Self {
        let mut views = vec![first];
        views.extend(others);
        Self {
            inner: StopViewInner::Any(Arc::from(views)),
        }
    }

    pub fn is_stopped(&self) -> bool {
        match &self.inner {
            StopViewInner::Signal(signal) => signal.stopped.load(Ordering::Acquire),
            StopViewInner::Any(views) => views.iter().any(Self::is_stopped),
        }
    }

    /// This future is safe to create before or after a stop request and does
    /// not need a running Tokio executor merely to observe the flag.
    pub fn stopped(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        match &self.inner {
            StopViewInner::Signal(signal) => Box::pin(StopWait {
                signal: signal.clone(),
                identity: Arc::new(WaiterIdentity),
            }),
            StopViewInner::Any(views) => {
                let mut waits: Vec<_> = views.iter().map(Self::stopped).collect();
                Box::pin(async move {
                    std::future::poll_fn(move |context| {
                        for wait in &mut waits {
                            if wait.as_mut().poll(context).is_ready() {
                                return Poll::Ready(());
                            }
                        }
                        Poll::Pending
                    })
                    .await
                })
            }
        }
    }
}

impl std::fmt::Debug for StopSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StopSource")
            .field("stopped", &self.is_stopped())
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for StopToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StopToken")
            .field("stopped", &self.is_stopped())
            .finish_non_exhaustive()
    }
}

#[cfg(all(test, loom))]
mod loom_tests;
#[cfg(all(test, not(loom)))]
mod tests;
