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

//! White-box tests of one scan's read-ahead window: pause and rearm timing, and
//! the exits that its drain collects.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use super::*;

#[derive(Default)]
struct ProbeControl {
    pauses: AtomicUsize,
    resumes: AtomicUsize,
    reclaims: AtomicUsize,
    panic_reclaim: AtomicBool,
    stops: AtomicUsize,
    drained: AtomicBool,
    changed: tokio::sync::Notify,
}

impl ConnectorPreparationControl for ProbeControl {
    fn request_pause(&self) {
        self.pauses.fetch_add(1, Ordering::AcqRel);
    }
    fn request_resume(&self) {
        self.resumes.fetch_add(1, Ordering::AcqRel);
    }
    fn request_reclaim(&self) {
        self.reclaims.fetch_add(1, Ordering::AcqRel);
        self.changed.notify_one();
        assert!(
            !self.panic_reclaim.load(Ordering::Acquire),
            "injected reclaim failure"
        );
    }
    fn request_stop(&self) {
        self.stops.fetch_add(1, Ordering::AcqRel);
        self.drained.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }
    fn retained_input_bytes(&self) -> u64 {
        8
    }
    fn is_drained(&self) -> bool {
        self.drained.load(Ordering::Acquire)
    }
    fn wait_drained(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<(), ConnectorError>> + Send + '_>> {
        Box::pin(async move {
            loop {
                let changed = self.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if self.drained.load(Ordering::Acquire) {
                    return Ok(());
                }
                changed.await;
            }
        })
    }
}

fn test_timer() -> ScanPreparationTimerService {
    static MEMORY: std::sync::OnceLock<novarocks_memory::LocalMemoryManager> =
        std::sync::OnceLock::new();
    let memory =
        MEMORY.get_or_init(|| novarocks_memory::LocalMemoryManager::for_coordinator(64 << 20));
    ScanPreparationTimerService::start(memory.create_service_observation()).unwrap()
}

fn config() -> ScanPreparationConfig {
    ScanPreparationConfig::try_new(
        64,
        2,
        Duration::from_secs(60),
        Duration::from_millis(300),
        Duration::from_millis(100),
    )
    .expect("valid test preparation configuration")
}

#[test]
fn short_pause_retains_input_and_resume_keeps_generation() {
    let service = test_timer();
    let flow = StreamPreparationFlow::new(config(), service.scheduler(), 1);
    let control = Arc::new(ProbeControl::default());
    flow.register(control.clone());
    flow.on_backpressure(0, true);
    let epoch = flow.state.lock().expect("flow").pause_epoch;
    flow.on_backpressure(0, true);
    assert_eq!(flow.state.lock().expect("flow").pause_epoch, epoch);
    assert!(!flow.may_prepare());
    flow.on_backpressure(0, false);
    flow.expire_pause(epoch, Instant::now() + Duration::from_secs(61));
    assert!(flow.may_prepare());
    assert_eq!(flow.retained_input_bytes(), 8);
    assert_eq!(control.pauses.load(Ordering::Acquire), 1);
    assert_eq!(control.resumes.load(Ordering::Acquire), 2);
    assert_eq!(control.reclaims.load(Ordering::Acquire), 0);
}

#[test]
fn only_the_last_resuming_driver_restarts_the_group_window() {
    let service = test_timer();
    let flow = StreamPreparationFlow::new(config(), service.scheduler(), 2);
    let control = Arc::new(ProbeControl::default());
    flow.register(control.clone());
    flow.on_backpressure(0, true);
    let epoch = flow.state.lock().unwrap().pause_epoch;
    flow.on_backpressure(1, true);
    flow.on_backpressure(0, false);
    flow.on_backpressure(0, false);
    assert!(!flow.may_prepare());
    assert_eq!(control.pauses.load(Ordering::Acquire), 1);
    assert_eq!(control.resumes.load(Ordering::Acquire), 1);
    assert_eq!(flow.state.lock().unwrap().pause_epoch, epoch);
    flow.expire_pause(epoch, Instant::now() + Duration::from_secs(61));
    assert_eq!(control.reclaims.load(Ordering::Acquire), 1);
    assert!(flow.state.lock().unwrap().recovery_started.is_none());
    flow.on_backpressure(1, false);
    assert!(flow.state.lock().unwrap().recovery_started.is_some());
    assert!(!flow.may_prepare(), "long pressure still requires recovery");
}

#[test]
fn a_control_failure_wakes_every_registered_driver_and_is_consumed_once() {
    #[derive(Default)]
    struct Wake(AtomicBool);
    impl std::task::Wake for Wake {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }
    let service = test_timer();
    let flow = StreamPreparationFlow::new(config(), service.scheduler(), 2);
    let control = Arc::new(ProbeControl::default());
    control.panic_reclaim.store(true, Ordering::Release);
    flow.register(control);
    let waiters = [Arc::new(Wake::default()), Arc::new(Wake::default())];
    for (slot, waiter) in waiters.iter().enumerate() {
        let waker = std::task::Waker::from(waiter.clone());
        assert!(flow.poll_failure(slot, &waker).is_none());
    }
    flow.on_backpressure(0, true);
    let epoch = flow.state.lock().unwrap().pause_epoch;
    flow.expire_pause(epoch, Instant::now() + Duration::from_secs(61));
    assert!(waiters.iter().all(|wake| wake.0.load(Ordering::Acquire)));
    assert!(flow.poll_failure(1, std::task::Waker::noop()).is_some());
    assert!(flow.poll_failure(0, std::task::Waker::noop()).is_none());
}

#[test]
fn long_pause_reclaims_once_and_requires_bucketed_consumption_and_drain() {
    let service = test_timer();
    let flow = StreamPreparationFlow::new(config(), service.scheduler(), 1);
    let control = Arc::new(ProbeControl::default());
    flow.register(control.clone());
    flow.on_backpressure(0, true);
    let (epoch, since) = {
        let state = flow.state.lock().expect("flow");
        (state.pause_epoch, state.paused_since.expect("paused"))
    };
    flow.expire_pause(epoch, since + Duration::from_secs(60));
    flow.expire_pause(epoch, since + Duration::from_secs(61));
    assert_eq!(control.reclaims.load(Ordering::Acquire), 1);
    flow.on_backpressure(0, false);
    assert_eq!(control.resumes.load(Ordering::Acquire), 1);
    let started = flow
        .state
        .lock()
        .expect("flow")
        .recovery_started
        .expect("recovery");
    for ms in [10, 110, 210, 310] {
        flow.record_consumption(started + Duration::from_millis(ms));
    }
    assert!(!flow.may_prepare(), "retiring input has not drained");
    control.drained.store(true, Ordering::Release);
    assert!(flow.may_prepare());
    assert_eq!(control.resumes.load(Ordering::Acquire), 2);
}

#[test]
fn missing_progress_bucket_resets_rearm_observation() {
    let service = test_timer();
    let flow = StreamPreparationFlow::new(config(), service.scheduler(), 1);
    flow.on_backpressure(0, true);
    let (epoch, since) = {
        let state = flow.state.lock().expect("flow");
        (state.pause_epoch, state.paused_since.expect("paused"))
    };
    flow.expire_pause(epoch, since + Duration::from_secs(60));
    flow.on_backpressure(0, false);
    let started = flow
        .state
        .lock()
        .expect("flow")
        .recovery_started
        .expect("recovery");
    for ms in [10, 210, 310] {
        flow.record_consumption(started + Duration::from_millis(ms));
    }
    assert!(!flow.may_prepare());
    flow.record_consumption(started + Duration::from_millis(410));
    assert!(flow.may_prepare());
}

#[test]
fn repeated_one_slot_pause_consumption_rearms_after_long_reclaim() {
    let service = test_timer();
    let flow = StreamPreparationFlow::new(config(), service.scheduler(), 1);
    flow.on_backpressure(0, true);
    let (epoch, since) = {
        let state = flow.state.lock().expect("flow");
        (state.pause_epoch, state.paused_since.expect("paused"))
    };
    flow.expire_pause(epoch, since + Duration::from_secs(60));
    flow.on_backpressure(0, false);
    let started = flow
        .state
        .lock()
        .expect("flow")
        .recovery_started
        .expect("recovery");
    for ms in [10, 110, 210, 310] {
        flow.on_backpressure(0, true);
        flow.record_consumption(started + Duration::from_millis(ms));
        flow.on_backpressure(0, false);
    }
    assert!(flow.may_prepare());
}

#[test]
fn resume_after_timer_delay_still_reclaims_long_pause() {
    let service = test_timer();
    let flow = StreamPreparationFlow::new(config(), service.scheduler(), 1);
    let control = Arc::new(ProbeControl::default());
    flow.register(control.clone());
    flow.on_backpressure(0, true);
    flow.state.lock().expect("flow").paused_since = Some(Instant::now() - Duration::from_secs(61));
    flow.on_backpressure(0, false);
    assert_eq!(control.reclaims.load(Ordering::Acquire), 1);
    assert!(!flow.may_prepare());
}

#[test]
fn promoted_operation_keeps_b_and_n_until_actual_drain() {
    let service = test_timer();
    let flow = StreamPreparationFlow::new(config(), service.scheduler(), 1);
    let control = Arc::new(ProbeControl::default());
    let id = flow.register(control.clone());
    flow.retire(id);
    assert_eq!(flow.retired_count(), 1);
    assert_eq!(flow.retained_input_bytes(), 8);
    control.drained.store(true, Ordering::Release);
    assert_eq!(flow.retired_count(), 0);
    assert_eq!(flow.retained_input_bytes(), 0);
}
// This owner deliberately separates stop metadata from its real backing's
// destruction; no fixture stop flag is treated as a physical exit receipt.
struct GatedExitControl {
    stops: AtomicUsize,
    polls: AtomicUsize,
    backing: Mutex<Option<Arc<Vec<u8>>>>,
    outcome: Mutex<Option<Result<(), ConnectorError>>>,
    changed: tokio::sync::Notify,
}
impl GatedExitControl {
    fn new() -> (Arc<Self>, std::sync::Weak<Vec<u8>>) {
        let backing = Arc::new(vec![7_u8; 8]);
        let weak = Arc::downgrade(&backing);
        (
            Arc::new(Self {
                stops: AtomicUsize::new(0),
                polls: AtomicUsize::new(0),
                backing: Mutex::new(Some(backing)),
                outcome: Mutex::new(None),
                changed: tokio::sync::Notify::new(),
            }),
            weak,
        )
    }
    fn finish(&self) {
        let backing = self.backing.lock().unwrap().take();
        drop(backing);
        *self.outcome.lock().unwrap() = Some(Ok(()));
        self.changed.notify_waiters();
    }
    fn fail(&self, cause: ConnectorError) {
        let backing = self.backing.lock().unwrap().take();
        drop(backing);
        *self.outcome.lock().unwrap() = Some(Err(cause));
        self.changed.notify_waiters();
    }
}
impl ConnectorPreparationControl for GatedExitControl {
    fn request_pause(&self) {}
    fn request_resume(&self) {}
    fn request_reclaim(&self) {}
    fn request_stop(&self) {
        self.stops.fetch_add(1, Ordering::SeqCst);
    }
    fn retained_input_bytes(&self) -> u64 {
        self.backing
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |v| v.len() as u64)
    }
    fn is_drained(&self) -> bool {
        self.outcome.lock().unwrap().is_some()
    }
    fn wait_drained(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<(), ConnectorError>> + Send + '_>> {
        Box::pin(async move {
            loop {
                let notified = self.changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                self.polls.fetch_add(1, Ordering::SeqCst);
                if let Some(outcome) = self.outcome.lock().unwrap().clone() {
                    return outcome;
                }
                notified.await;
            }
        })
    }
}
#[tokio::test]
async fn active_empty_exit_observer_waits_for_close_and_late_registered_real_backing() {
    let service = test_timer();
    let flow = StreamPreparationFlow::new(config(), service.scheduler(), 1);
    let mut observer = Box::pin(flow.drain());
    assert!(
        futures::poll!(observer.as_mut()).is_pending(),
        "an active empty set is not a whole-scope proof"
    );
    let (control, backing) = GatedExitControl::new();
    flow.register(control.clone());
    flow.stop();
    let after_stop = futures::poll!(observer.as_mut()).is_pending();
    let owned_before_exit = backing.upgrade().is_some();
    let stop_calls = control.stops.load(Ordering::SeqCst);
    control.finish();
    let outcome = tokio::time::timeout(Duration::from_secs(1), observer)
        .await
        .expect("actual backing exit");
    assert!(after_stop && owned_before_exit);
    assert_eq!(stop_calls, 1);
    assert!(outcome.is_empty());
    assert!(backing.upgrade().is_none());
}
#[tokio::test]
async fn failed_child_never_short_circuits_healthy_sibling_or_new_closed_epoch() {
    let error = |detail: &str| {
        ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Internal,
            detail,
        )
    };
    let service = test_timer();
    let flow = StreamPreparationFlow::new(config(), service.scheduler(), 1);
    let (retired, _) = GatedExitControl::new();
    let (failed, _) = GatedExitControl::new();
    let (healthy, healthy_backing) = GatedExitControl::new();
    let retired_id = flow.register(retired.clone());
    flow.register(failed.clone());
    flow.register(healthy.clone());
    retired.fail(error("retired before the stop"));
    flow.retire(retired_id);
    assert_eq!(flow.retired_count(), 0, "a failed exit frees its slot");
    failed.fail(error("failed at the stop"));
    flow.stop();
    let mut drain = Box::pin(flow.drain());
    assert!(
        futures::poll!(drain.as_mut()).is_pending(),
        "a failed candidate does not end the wait for its sibling"
    );
    assert!(healthy.polls.load(Ordering::SeqCst) > 0);
    let (late, late_backing) = GatedExitControl::new();
    flow.register(late.clone());
    healthy.finish();
    assert!(futures::poll!(drain.as_mut()).is_pending());
    assert!(late.polls.load(Ordering::SeqCst) > 0);
    late.finish();
    let errors = tokio::time::timeout(Duration::from_secs(1), drain)
        .await
        .expect("all candidates exited");
    assert_eq!(
        errors,
        [
            error("retired before the stop"),
            error("failed at the stop")
        ]
    );
    assert!(healthy_backing.upgrade().is_none() && late_backing.upgrade().is_none());
    assert_eq!(late.stops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn one_reclaim_panic_does_not_lose_another_streams_deadline() {
    let mut timer = test_timer();
    let mut config = config();
    config.pause_release = Duration::from_millis(1);
    let failed = StreamPreparationFlow::new(config, timer.scheduler(), 1);
    let healthy = StreamPreparationFlow::new(config, timer.scheduler(), 1);
    let broken = Arc::new(ProbeControl::default());
    broken.panic_reclaim.store(true, Ordering::Release);
    failed.register(broken.clone());
    let good = Arc::new(ProbeControl::default());
    healthy.register(good.clone());
    failed.on_backpressure(0, true);
    healthy.on_backpressure(0, true);
    tokio::time::timeout(Duration::from_secs(5), good.changed.notified())
        .await
        .unwrap();
    assert_eq!(good.reclaims.load(Ordering::Acquire), 1);
    assert_eq!(broken.reclaims.load(Ordering::Acquire), 1);
    assert_eq!(broken.stops.load(Ordering::Acquire), 1);
    let cause = failed.poll_failure(0, std::task::Waker::noop()).unwrap();
    assert_eq!(
        cause.kind(),
        novarocks_connector_types::ConnectorErrorKind::Internal
    );
    assert!(
        failed.drain().await.is_empty(),
        "the scan already received the failure"
    );
    healthy.stop();
    assert!(healthy.drain().await.is_empty());
    assert!(timer.poll_failure().is_none());
    timer
        .shutdown_before(Some(Instant::now() + Duration::from_secs(5)))
        .unwrap()
        .unwrap();
}

#[test]
fn a_closed_timer_wakes_without_waiting_for_and_rejects_late_deadlines() {
    let mut timer = test_timer();
    let scheduler = timer.scheduler();
    let first = StreamPreparationFlow::new(config(), scheduler.clone(), 1);
    first.on_backpressure(0, true);
    timer
        .shutdown_before(Some(Instant::now() + Duration::from_secs(5)))
        .unwrap()
        .unwrap();
    assert!(timer.thread.is_none());
    let late = StreamPreparationFlow::new(config(), scheduler, 1);
    let control = Arc::new(ProbeControl::default());
    late.register(control.clone());
    late.on_backpressure(0, true);
    assert_eq!(control.stops.load(Ordering::Acquire), 1);
    assert!(!late.may_prepare());
    assert!(timer.poll_failure().is_none());
}

#[test]
fn rollback_collects_the_thread_while_the_scheduler_is_still_held() {
    let timer = test_timer();
    let scheduler = timer.scheduler();
    let pending = StreamPreparationFlow::new(config(), scheduler.clone(), 1);
    pending.on_backpressure(0, true);
    drop(timer);
    assert!(!scheduler.schedule(&pending, 1, Instant::now()));
}
