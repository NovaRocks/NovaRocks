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

//! Service-owned reads can outlive individual HTTP requests. Admission and
//! closing share one lock because closing a TaskTracker alone permits new work.

use novarocks_http_access::AuthenticationError;
use std::sync::Mutex;
use tokio_util::task::TaskTracker;

pub struct FileTasks {
    // A file-free authenticator can be started without a runtime. Actual file
    // work must always run on the runtime that started the service.
    runtime: Option<tokio::runtime::Handle>,
    reads: Mutex<TaskTracker>,
    observation: Option<novarocks_memory::LaneShards>,
}

impl Default for FileTasks {
    fn default() -> Self {
        Self::with_observation(None)
    }
}

impl FileTasks {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn with_observation(observation: Option<novarocks_memory::LaneShards>) -> Self {
        Self {
            runtime: tokio::runtime::Handle::try_current().ok(),
            reads: Mutex::default(),
            observation,
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The role tracks blocking file work through completion even after request cancellation."
    )]
    pub async fn run<T: Send + 'static>(
        &self,
        read: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, AuthenticationError> {
        let task = {
            let reads = self.reads.lock().expect("authentication file work");
            if reads.is_closed() {
                return Err(AuthenticationError::Unavailable);
            }
            let observation = self.observation.clone();
            reads.spawn_blocking_on(
                move || match observation {
                    Some(owner) => owner.run_service(read),
                    None => read(),
                },
                self.runtime
                    .as_ref()
                    .ok_or(AuthenticationError::Unavailable)?,
            )
        };
        task.await.map_err(|_| AuthenticationError::Unavailable)
    }

    pub async fn shutdown(&self) {
        let reads = {
            let reads = self.reads.lock().expect("authentication file work");
            reads.close();
            reads.clone()
        };
        reads.wait().await;
    }
}

#[cfg(test)]
mod tests;
