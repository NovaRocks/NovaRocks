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

use std::time::Instant;

use tokio::sync::watch;

/// A process owner's one-way request to stop this role.
#[derive(Clone)]
pub struct RoleStopRequest(watch::Sender<Option<Instant>>);

#[derive(Clone)]
pub struct RoleStop(watch::Receiver<Option<Instant>>);

pub fn role_stop_channel() -> (RoleStopRequest, RoleStop) {
    let (request, stop) = watch::channel(None);
    (RoleStopRequest(request), RoleStop(stop))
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
