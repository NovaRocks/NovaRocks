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
//! Repeated progress notification.
//!
//! A notification fault disables this endpoint and is reported once per call
//! site. It neither fails the Task nor delays the driver's exit.

use super::super::operator_exit::dispose_payload;
use crate::runtime::{
    runtime_state::RuntimeErrorState,
    task::{
        ExecutionFailure, ExecutionReason,
        io::{TaskEvent, TaskEventSink},
    },
};
use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

#[derive(Clone, Copy, Debug)]
enum Phase {
    Call,
    CaptureDrop,
}
#[derive(Debug)]
struct ProgressFailure(Phase);
impl std::fmt::Display for ProgressFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "driver progress {:?} panicked", self.0)
    }
}
impl std::error::Error for ProgressFailure {}
impl FailureProjection for ProgressFailure {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Unexpected,
            match self.0 {
                Phase::Call => ExecutionReason::ProgressCallPanicked.reason(),
                Phase::CaptureDrop => ExecutionReason::ProgressCaptureDropPanicked.reason(),
            },
        )
    }
}

pub(super) struct ProgressEndpoint {
    disabled: bool,
    control: Arc<RuntimeErrorState>,
}
impl ProgressEndpoint {
    pub(super) fn new(control: Arc<RuntimeErrorState>) -> Self {
        Self {
            disabled: false,
            control,
        }
    }
    pub(super) fn record(&mut self, sink: &dyn TaskEventSink, event: TaskEvent) {
        if !self.disabled {
            self.disabled = !self.supervise(Phase::Call, || sink.record(event));
        }
    }
    /// The driver gives up its progress holder when it is destroyed.
    pub(super) fn retire(&mut self, sink: Arc<dyn TaskEventSink>) {
        self.disabled = true;
        self.supervise(Phase::CaptureDrop, || drop(sink));
    }
    fn supervise(&self, phase: Phase, call: impl FnOnce()) -> bool {
        let Err(payload) = catch_unwind(AssertUnwindSafe(call)) else {
            return true;
        };
        self.control
            .report_cleanup(&ExecutionFailure::from_domain(ProgressFailure(phase)));
        dispose_payload(payload);
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::task::io::TaskProgress;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Opaque {
        drops: Arc<AtomicUsize>,
        _data: Arc<Vec<u8>>,
    }
    impl Drop for Opaque {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct Sink {
        calls: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
        payload_drops: Arc<AtomicUsize>,
        data: Arc<Vec<u8>>,
        call_panic: bool,
        drop_panic: bool,
    }
    impl TaskEventSink for Sink {
        fn record(&self, _: TaskEvent) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.call_panic {
                std::panic::panic_any(Opaque {
                    drops: self.payload_drops.clone(),
                    _data: self.data.clone(),
                });
            }
        }
    }
    impl Drop for Sink {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
            if self.drop_panic {
                std::panic::panic_any(Opaque {
                    drops: self.payload_drops.clone(),
                    _data: self.data.clone(),
                });
            }
        }
    }
    fn event() -> TaskEvent {
        TaskEvent::Progress(TaskProgress::new(
            novarocks_cluster_types::UniqueId::new(77, 88),
            1,
            2,
            3,
        ))
    }
    #[test]
    fn healthy_progress_keeps_reporting_and_releases_its_actual_holder() {
        let control = Arc::new(RuntimeErrorState::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let payload_drops = Arc::new(AtomicUsize::new(0));
        let data = Arc::new(vec![7u8; 4096]);
        let weak = Arc::downgrade(&data);
        let sink: Arc<dyn TaskEventSink> = Arc::new(Sink {
            calls: calls.clone(),
            drops: drops.clone(),
            payload_drops,
            data,
            call_panic: false,
            drop_panic: false,
        });
        let mut endpoint = ProgressEndpoint::new(control.clone());
        endpoint.record(sink.as_ref(), event());
        endpoint.record(sink.as_ref(), event());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        endpoint.retire(sink);
        drop(endpoint);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(weak.upgrade().is_none());
        assert!(control.error().is_none());
    }
    #[test]
    fn a_progress_panic_disables_only_the_endpoint_and_releases_its_payload() {
        for (call_panic, drop_panic) in [(true, false), (false, true), (true, true)] {
            let control = Arc::new(RuntimeErrorState::default());
            let calls = Arc::new(AtomicUsize::new(0));
            let drops = Arc::new(AtomicUsize::new(0));
            let payload_drops = Arc::new(AtomicUsize::new(0));
            let data = Arc::new(vec![9u8; 4096]);
            let weak = Arc::downgrade(&data);
            let sink: Arc<dyn TaskEventSink> = Arc::new(Sink {
                calls: calls.clone(),
                drops: drops.clone(),
                payload_drops: payload_drops.clone(),
                data,
                call_panic,
                drop_panic,
            });
            let weak_control = Arc::downgrade(&control);
            let mut endpoint = ProgressEndpoint::new(control.clone());
            endpoint.record(sink.as_ref(), event());
            endpoint.record(sink.as_ref(), event());
            assert_eq!(calls.load(Ordering::SeqCst), if call_panic { 1 } else { 2 });
            endpoint.retire(sink);
            drop(endpoint);
            assert_eq!(drops.load(Ordering::SeqCst), 1);
            assert_eq!(
                payload_drops.load(Ordering::SeqCst),
                usize::from(call_panic) + usize::from(drop_panic)
            );
            assert!(weak.upgrade().is_none(), "a caught payload is released");
            assert!(
                control.error().is_none(),
                "progress never accepts a Task failure"
            );
            assert_eq!(
                control.local_cleanup_count(),
                u64::from(call_panic) + u64::from(drop_panic)
            );
            drop(control);
            assert!(
                weak_control.upgrade().is_none(),
                "the endpoint does not retain the Task control"
            );
        }
    }
}
