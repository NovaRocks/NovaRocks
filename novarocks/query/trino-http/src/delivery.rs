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

//! The first terminal response, active requests and cached bytes have distinct lifetimes.
use crate::entry::QueryEntry;
use axum::http::StatusCode;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::time::Instant;

/// Attach a fresh instance to each GET before dispatching it to the SQL router.
/// Once accepted, the original handler owns the response even during route removal.
#[derive(Clone, Default)]
pub struct ResultRequest(Arc<AtomicBool>);

impl ResultRequest {
    pub fn with_registration(marker: Arc<AtomicBool>) -> Self {
        Self(marker)
    }

    pub fn registered(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Internal response extension consumed by the listener before writing HTTP bytes.
#[derive(Clone, Copy, Debug)]
pub struct InterruptResultRequest;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum GetError {
    Status(StatusCode),
    Interrupt,
}

impl From<StatusCode> for GetError {
    fn from(value: StatusCode) -> Self {
        Self::Status(value)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FirstDelivery {
    Unsettled,
    Pending,
    Delivered,
    Abandoned,
    Stopped,
}

pub(crate) struct Delivery {
    pub(crate) activity: Instant,
    cached: Option<Instant>,
    pub(crate) waiting: usize,
    pub(crate) first: FirstDelivery,
    interrupted: bool,
}

impl Default for Delivery {
    fn default() -> Self {
        Self {
            activity: Instant::now(),
            cached: None,
            waiting: 0,
            first: FirstDelivery::Unsettled,
            interrupted: false,
        }
    }
}

impl Delivery {
    /// While any valid GET is parked, wait for the last departure rather
    /// than repeatedly polling an already expired deadline.
    pub(crate) fn deadline(&self, timeout: Duration) -> Option<Instant> {
        if self.waiting != 0 {
            return None;
        }
        match self.first {
            FirstDelivery::Pending | FirstDelivery::Unsettled => Some(self.activity + timeout),
            _ => self.cached.map(|ready| ready.max(self.activity) + timeout),
        }
    }
}

impl QueryEntry {
    /// Called before the application removes this original from its live table.
    pub(crate) fn begin_terminal_delivery(&self) {
        let mut delivery = self.delivery.lock().expect("result delivery");
        if delivery.first == FirstDelivery::Unsettled {
            delivery.first = FirstDelivery::Pending;
            self.observation.add_terminal();
        }
    }

    pub(crate) fn finish_terminal_delivery(&self, reason: FirstDelivery) {
        let mut delivery = self.delivery.lock().expect("result delivery");
        match delivery.first {
            FirstDelivery::Pending => {
                delivery.first = reason;
                self.observation.remove_terminal();
            }
            FirstDelivery::Unsettled => delivery.first = reason,
            _ => return,
        }
        drop(delivery);
        self.requests.notify_one();
    }

    pub(crate) fn cache_terminal(&self) {
        self.delivery.lock().expect("result delivery").cached = Some(Instant::now());
        self.requests.notify_one();
    }

    pub(crate) fn interrupt_requests(&self) {
        self.delivery.lock().expect("result delivery").interrupted = true;
        self.finish_terminal_delivery(FirstDelivery::Stopped);
        self.progress.notify_waiters();
    }

    pub(crate) fn check_interrupted(&self) -> Result<(), GetError> {
        if self.delivery.lock().expect("result delivery").interrupted {
            Err(GetError::Interrupt)
        } else {
            Ok(())
        }
    }

    pub(crate) fn waiting_gets(&self) -> usize {
        self.delivery.lock().expect("result delivery").waiting
    }
}

/// The entry state lock orders first acceptance with idle expiry and drain.
/// This guard survives all rechecks, including the transition to Finishing.
pub(crate) struct WaitingGet<'a>(&'a QueryEntry);

impl<'a> WaitingGet<'a> {
    pub(crate) fn accept(entry: &'a QueryEntry, marker: Option<&ResultRequest>) -> Self {
        let mut delivery = entry.delivery.lock().expect("result delivery");
        delivery.waiting += 1;
        delivery.activity = Instant::now();
        if let Some(request) = marker {
            request.0.store(true, Ordering::Release);
        }
        drop(delivery);
        entry.requests.notify_one();
        Self(entry)
    }
}

impl Drop for WaitingGet<'_> {
    fn drop(&mut self) {
        let mut delivery = self.0.delivery.lock().expect("result delivery");
        delivery.waiting -= 1;
        if delivery.waiting == 0 {
            drop(delivery);
            self.0.requests.notify_one();
            self.0.progress.notify_waiters();
        }
    }
}
