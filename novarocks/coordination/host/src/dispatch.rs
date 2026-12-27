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

//! One synchronous computation on the statement's dispatch executor.

use std::future::Future;
use std::pin::Pin;

pub type DispatchJob = Box<dyn FnOnce() + Send>;
pub type DispatchResult<'a, E> = Pin<Box<dyn Future<Output = Result<(), E>> + Send + 'a>>;

/// Bound to the original cancellation source. Success means the job returned.
/// Cancellation can release the waiter while the worker still owns its inputs.
pub trait Dispatch: Send + Sync {
    type Error;

    fn submit(&self, job: DispatchJob) -> DispatchResult<'_, Self::Error>;
}

/// Keep the typed reply with the caller. The worker has no authority to install
/// a late result after this waiter has gone away.
pub async fn run_dispatch_job<T: Send + 'static, E>(
    dispatcher: &dyn Dispatch<Error = E>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, E> {
    let (reply, mut result) = tokio::sync::oneshot::channel();
    dispatcher
        .submit(Box::new(move || {
            let _ = reply.send(work());
        }))
        .await?;
    Ok(result
        .try_recv()
        .expect("a successful dispatch returned without running the job"))
}

/// The host observes cancellation on its original work scope. The dispatcher
/// projects submission and thread failures at the point where they occur.
pub enum PlacementFailure {
    Cancelled,
    Failed(novarocks_coordination_types::QueryExecutionError),
}
