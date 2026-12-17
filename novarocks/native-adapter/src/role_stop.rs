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

use std::sync::{Arc, Mutex};
use std::time::Instant;

/// The process owner observes role deadlines synchronously. No join or
/// request callback runs on this path.
#[derive(Clone)]
pub struct FinalStop {
    pub deadline: Instant,
    pub failure: bool,
    pub termination: novarocks_execution::runtime::termination::Termination,
    pub activity: Option<novarocks_worker::WorkerLocalActivity>,
}

type Report = Arc<dyn Fn(FinalStop) + Send + Sync>;

use tokio::sync::watch;

/// A process owner's one-way request to stop this role.
#[derive(Clone)]
pub struct RoleStopRequest(watch::Sender<Option<Instant>>);

#[derive(Clone)]
pub struct RoleStop(
    watch::Receiver<Option<Instant>>,
    Arc<Mutex<Option<FinalStop>>>,
    Option<Report>,
);

pub fn role_stop_channel() -> (RoleStopRequest, RoleStop) {
    let (request, stop) = watch::channel(None);
    (
        RoleStopRequest(request),
        RoleStop(stop, Default::default(), None),
    )
}

impl RoleStopRequest {
    pub fn request(&self) {
        self.0.send_if_modified(|requested| {
            if requested.is_some() {
                return false;
            }
            *requested = Some(Instant::now());
            true
        });
    }
}

impl RoleStop {
    pub fn report_to(&mut self, report: impl Fn(FinalStop) + Send + Sync + 'static) {
        self.2 = Some(Arc::new(report));
    }

    /// Before any blocking join, publish the absolute upper bound. A role
    /// finishing drain early can tighten it, but no caller can renew it.
    pub fn begin_final(&self, mut stop: FinalStop) -> Instant {
        {
            let mut current = self.1.lock().unwrap();
            if let Some(previous) = current.as_ref() {
                stop.failure |= previous.failure;
                stop.deadline = stop.deadline.min(previous.deadline);
            }
            *current = Some(stop.clone());
        }
        let deadline = stop.deadline;
        if let Some(report) = &self.2 {
            report(stop);
        }
        deadline
    }

    pub fn has_detached_work(&self) -> bool {
        self.1
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|window| window.termination.has_detached_work())
    }

    pub fn final_deadline(&self) -> Option<Instant> {
        self.1.lock().unwrap().as_ref().map(|s| s.deadline)
    }

    pub fn requested_at(&self) -> Option<Instant> {
        *self.0.borrow()
    }

    /// Orders the role's final publication against acceptance of a stop.
    /// The publication must be synchronous and must not call back into RoleStop.
    pub fn before_stop<T>(&self, publish: impl FnOnce() -> T) -> Option<T> {
        let request = self.0.borrow();
        request.is_none().then(publish)
    }

    pub async fn wait(&self) {
        let mut stop = self.0.clone();
        if stop.wait_for(Option::is_some).await.is_err() {
            // Dropping the sending owner is not a stop decision.
            std::future::pending::<()>().await;
        }
    }
}
