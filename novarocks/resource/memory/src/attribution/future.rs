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

//! Construction, every poll, and in-place destruction share one owner policy.
// Design: ADR-0197 (docs/adr/ADR-0197-observation-owner-shards-and-coverage-shadow.md)
use crate::lane::LaneShards;
use std::{
    future::Future,
    mem::ManuallyDrop,
    pin::Pin,
    task::{Context, Poll},
};

pub struct AttributedFuture<F> {
    owner: LaneShards,
    binding: Binding,
    future: ManuallyDrop<F>,
}

#[derive(Clone, Copy)]
enum Binding {
    Observation,
    Service,
}

impl Binding {
    fn run<T>(self, owner: &LaneShards, step: impl FnOnce() -> T) -> T {
        match self {
            Self::Observation => owner.run(step),
            Self::Service => owner.run_service(step),
        }
    }
}

impl<F: Future> AttributedFuture<F> {
    pub fn new(owner: LaneShards, make: impl FnOnce() -> F) -> Self {
        Self::bind(owner, Binding::Observation, make)
    }

    /// Process-owned work keeps its original Service lanes through construction,
    /// polling and destruction, including inside a Task that calls the service.
    pub fn new_service(owner: LaneShards, make: impl FnOnce() -> F) -> Self {
        Self::bind(owner, Binding::Service, make)
    }

    fn bind(owner: LaneShards, binding: Binding, make: impl FnOnce() -> F) -> Self {
        let future = binding.run(&owner, make);
        Self {
            owner,
            binding,
            future: ManuallyDrop::new(future),
        }
    }
}
impl<F: Future> Future for AttributedFuture<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: the future is structurally pinned. Neither poll nor Drop
        // moves it; projecting the owner does not pin the owner.
        let this = unsafe { self.get_unchecked_mut() };
        this.binding.run(&this.owner, || {
            unsafe { Pin::new_unchecked(&mut *this.future) }.poll(cx)
        })
    }
}
impl<F> Drop for AttributedFuture<F> {
    fn drop(&mut self) {
        // SAFETY: the structurally pinned field is destroyed exactly once in
        // place, including when its destructor unwinds. ManuallyDrop prevents
        // automatic destruction from running it a second time.
        self.binding.run(&self.owner, || unsafe {
            ManuallyDrop::drop(&mut self.future)
        });
    }
}

/// One Task's original memory handle stays open through construction, polling,
/// and destruction. Each poll publishes its thread's balance before returning
/// to the executor, including when the future unwinds.
pub struct TaskAttributedFuture<F> {
    owner: crate::MemoryTrackingContext,
    future: ManuallyDrop<F>,
}

impl<F: Future> TaskAttributedFuture<F> {
    pub fn try_new(
        owner: crate::MemoryTrackingContext,
        make: impl FnOnce() -> F,
    ) -> Result<Self, crate::lane::CoverageError> {
        let future = owner.run(make)?;
        Ok(Self {
            owner,
            future: ManuallyDrop::new(future),
        })
    }
}

impl<F: Future> Future for TaskAttributedFuture<F> {
    type Output = Result<F::Output, crate::lane::CoverageError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: the future field stays pinned until in-place destruction.
        let this = unsafe { self.get_unchecked_mut() };
        let result = this
            .owner
            .run(|| unsafe { Pin::new_unchecked(&mut *this.future) }.poll(cx));
        match result {
            Ok(polled) => polled.map(Ok),
            Err(error) => Poll::Ready(Err(error)),
        }
    }
}

impl<F> Drop for TaskAttributedFuture<F> {
    fn drop(&mut self) {
        let mut future = Some(&mut self.future);
        let _ = self.owner.run(|| {
            // SAFETY: the pinned future is destroyed without being moved and
            // the sole destructor is taken before it can unwind.
            unsafe { ManuallyDrop::drop(future.take().expect("original future")) };
        });
        if let Some(future) = future {
            // TLS can be unavailable during thread teardown. Actual destruction
            // still runs and existing allocation tails identify their sources.
            unsafe { ManuallyDrop::drop(future) };
        }
    }
}
