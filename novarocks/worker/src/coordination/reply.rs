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

use std::{
    future::Future,
    mem,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

enum State<T> {
    Waiting(Option<Waker>),
    Committed(T),
    Taken,
}

/// The writer and its supervisor commit to the same original slot.
pub(crate) struct ReplySlot<T>(Arc<Mutex<State<T>>>);

/// One caller's interest in the result. Dropping it never cancels the work.
pub(crate) struct ReplyWait<T> {
    slot: ReplySlot<T>,
    dispose: Option<Box<dyn FnOnce(T) + Send>>,
}

impl<T> Clone for ReplySlot<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> ReplySlot<T> {
    pub fn pair() -> (Self, ReplyWait<T>) {
        let slot = Self(Arc::new(Mutex::new(State::Waiting(None))));
        let waiter = ReplyWait {
            slot: slot.clone(),
            dispose: None,
        };
        (slot, waiter)
    }

    /// A losing writer keeps its own value for disposal. Wake only after
    /// unlocking, including when a custom waker polls the receiver inline.
    pub fn commit(&self, value: T) -> Result<(), T> {
        let mut state = self.0.lock().expect("reply slot");
        let State::Waiting(waker) = &mut *state else {
            return Err(value);
        };
        let wake = waker.take();
        *state = State::Committed(value);
        drop(state);
        if let Some(waker) = wake {
            waker.wake();
        }
        Ok(())
    }
}

impl<T> ReplyWait<T> {
    /// Arrange cleanup of a rich reply committed just before the caller left.
    pub fn dispose_on_drop(mut self, dispose: impl FnOnce(T) + Send + 'static) -> Self {
        self.dispose = Some(Box::new(dispose));
        self
    }
}

impl<T> Future for ReplyWait<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let waiting = State::Waiting(Some(cx.waker().clone()));
        let mut state = self.slot.0.lock().expect("reply slot");
        let next = if matches!(*state, State::Waiting(_)) {
            waiting
        } else {
            State::Taken
        };
        let previous = mem::replace(&mut *state, next);
        drop(state);
        match previous {
            State::Waiting(_) => Poll::Pending,
            State::Committed(value) => Poll::Ready(value),
            State::Taken => panic!("reply polled after completion"),
        }
    }
}

impl<T> Drop for ReplyWait<T> {
    fn drop(&mut self) {
        // Taking interest and publishing a reply race on the same lock.
        // A committed reply remains final even if nobody consumes it.
        let previous = mem::replace(&mut *self.slot.0.lock().expect("reply slot"), State::Taken);
        if let State::Committed(value) = previous
            && let Some(dispose) = self.dispose.take()
        {
            dispose(value);
        }
    }
}

#[cfg(test)]
mod tests;
