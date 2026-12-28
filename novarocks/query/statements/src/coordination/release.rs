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

//! Retain the original attempt resources until their release job runs.
use crate::{
    attempt_handoff::resources::AttemptHandoffProducer,
    attempt_initialization::AttemptReady,
    preparation::{
        artifact::{ManifestBoundAttemptOriginals, TaskExecutionPreparedQuery},
        credentials::AttemptCredentialStorage,
    },
};
use novarocks_coordination::diagnostics::profile::ProfileDiagnosticObserver;
use std::sync::Arc;
/// Only the activation and release jobs may touch these values. An unwind
/// during disposal leaves every remaining field in the original slot.
#[derive(Default)]
pub struct BackendOriginals<C> {
    #[cfg(feature = "test-support")]
    pub disposal_gate: Option<std::sync::Weak<testing::HoldGate>>,
    pub inputs: Option<ManifestBoundAttemptOriginals>,
    pub prepared: Option<TaskExecutionPreparedQuery<C>>,
    pub credentials: Option<Arc<AttemptCredentialStorage>>,
    pub ready: Option<AttemptReady>,
    pub handoff: Option<AttemptHandoffProducer>,
    pub profile: Option<ProfileDiagnosticObserver>,
}

impl<C: Send + Sync + Default + 'static> novarocks_coordination::runtime::ports::ReleaseOriginals
    for BackendOriginals<C>
{
    fn release(&mut self) {
        #[cfg(feature = "test-support")]
        if let Some(gate) = self.disposal_gate.take().and_then(|gate| gate.upgrade()) {
            tokio::task::block_in_place(|| gate.wait());
        }
        if let Some(handoff) = &mut self.handoff {
            handoff.retire_unclaimed();
        }
        drop(self.inputs.take());
        drop(self.prepared.take());
        drop(self.credentials.take());
        drop(self.ready.take());
        drop(self.handoff.take());
        drop(self.profile.take());
    }
}

#[cfg(feature = "test-support")]
pub mod testing {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };
    /// Blocks the caller of `wait` until the test releases it.
    #[derive(Default)]
    pub struct HoldGate {
        entered: AtomicBool,
        calls: std::sync::atomic::AtomicUsize,
        released: Mutex<bool>,
        changed: std::sync::Condvar,
    }
    impl HoldGate {
        pub fn entered(&self) -> bool {
            self.entered.load(Ordering::Acquire)
        }
        pub fn calls(&self) -> usize {
            self.calls.load(Ordering::Acquire)
        }
        pub fn release(&self) {
            *self.released.lock().unwrap() = true;
            self.changed.notify_all();
        }
        pub fn release_guard(self: &Arc<Self>) -> HoldRelease {
            HoldRelease(self.clone())
        }
        pub fn wait(&self) {
            self.calls.fetch_add(1, Ordering::AcqRel);
            self.entered.store(true, Ordering::Release);
            let mut released = self.released.lock().unwrap();
            while !*released {
                released = self.changed.wait(released).unwrap();
            }
        }
    }
    pub struct HoldRelease(Arc<HoldGate>);
    impl Drop for HoldRelease {
        fn drop(&mut self) {
            self.0.release();
        }
    }
}
