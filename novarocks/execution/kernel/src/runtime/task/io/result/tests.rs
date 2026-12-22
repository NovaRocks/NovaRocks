use super::*;

#[test]
fn retained_readiness_backing_follows_observable_and_late_subscription() {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_result_types::{FrozenRootOutput, RootOutputContract, RootProfileId};
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Owner(Arc<AtomicBool>);
    impl Drop for Owner {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let dropped = Arc::new(AtomicBool::new(false));
    let owner = Arc::new(Owner(Arc::clone(&dropped)));
    let spec = RootResultWriteSpec {
        task: TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        contract: Arc::new(RootOutputContract::new(
            RootProfileId::V1,
            FrozenRootOutput::CountOnly,
        )),
    };
    let authority =
        RootInputAuthority::try_new_retained(&spec, local_health(), owner.clone()).unwrap();
    let observable = authority.observable();
    let subscription = observable.try_subscribe(Arc::new(|| {})).unwrap();
    drop(owner);
    drop(authority);
    assert!(!dropped.load(Ordering::Acquire));
    observable.notify_observers();
    drop(observable);
    assert!(!dropped.load(Ordering::Acquire));
    drop(subscription);
    assert!(dropped.load(Ordering::Acquire));
}

#[test]
fn root_input_is_issuer_bound_single_position_and_retained_until_actual_drop() {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_result_types::{FrozenRootOutput, RootOutputContract, RootProfileId};
    let task = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let spec = RootResultWriteSpec {
        task,
        contract: Arc::new(RootOutputContract::new(
            RootProfileId::V1,
            FrozenRootOutput::CountOnly,
        )),
    };
    let authority = RootInputAuthority::new(&spec, local_health());
    let reconstructed = RootInputAuthority::new(&spec, local_health());
    let RootInputAdmission::Granted(permit) = authority.try_acquire().unwrap() else {
        panic!("first input")
    };
    assert!(authority.owns_original(&permit));
    assert!(
        !reconstructed.owns_original(&permit),
        "exact Task identity does not forge an issuer"
    );
    assert!(matches!(
        authority.try_acquire().unwrap(),
        RootInputAdmission::Blocked
    ));
    let first_generation = permit.generation();
    drop(permit);
    let RootInputAdmission::Granted(next) = authority.try_acquire().unwrap() else {
        panic!("next input")
    };
    assert!(next.generation() > first_generation);
    authority.close();
    assert!(
        authority.owns_original(&next),
        "closing admission does not revoke the original input responsibility"
    );
    assert!(authority.try_acquire().is_err());
    drop(next);
    assert!(reconstructed.is_available());
}

fn local_health() -> Arc<crate::runtime::execution_health::ExecutionHealth> {
    Arc::new(crate::runtime::execution_health::ExecutionHealth::new())
}
fn test_spec() -> RootResultWriteSpec {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_result_types::{FrozenRootOutput, RootOutputContract, RootProfileId};
    RootResultWriteSpec {
        task: TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        contract: Arc::new(RootOutputContract::new(
            RootProfileId::V1,
            FrozenRootOutput::CountOnly,
        )),
    }
}
struct HeldOriginal {
    _data: std::mem::ManuallyDrop<Arc<Vec<u8>>>,
}
struct OpaqueDrop {
    data: std::mem::ManuallyDrop<Arc<Vec<u8>>>,
    drops: Arc<std::sync::atomic::AtomicUsize>,
}
impl Drop for OpaqueDrop {
    fn drop(&mut self) {
        self.drops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let data = unsafe { std::mem::ManuallyDrop::take(&mut self.data) };
        std::panic::panic_any(HeldOriginal {
            _data: std::mem::ManuallyDrop::new(data),
        });
    }
}
#[test]
fn gated_old_notification_cannot_rewrite_new_generation_or_old_receipt() {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    };
    struct ReleaseGate(Option<mpsc::Sender<()>>);
    impl Drop for ReleaseGate {
        fn drop(&mut self) {
            if let Some(send) = self.0.take() {
                let _ = send.send(());
            }
        }
    }
    let health = local_health();
    let authority = RootInputAuthority::new(&test_spec(), Arc::clone(&health));
    let RootInputAdmission::Granted(mut first) = authority.try_acquire().unwrap() else {
        panic!("first input")
    };
    let first_generation = first.generation();
    let (entered_send, entered) = mpsc::channel();
    let (release_send, release) = mpsc::channel();
    let mut gate = ReleaseGate(Some(release_send));
    let release = Mutex::new(release);
    let observations = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&observations);
    let subscription = authority
        .observable()
        .try_subscribe(Arc::new(move || {
            if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                entered_send.send(()).unwrap();
                release.lock().unwrap().recv().unwrap();
                std::panic::panic_any(17_u64);
            }
        }))
        .unwrap();
    let join = std::thread::spawn(move || {
        let receipt = first.retire();
        (first, receipt)
    });
    entered.recv().unwrap();
    // The old grant actually ended, but its foreign notification is gated.
    let while_notifying = authority.input_exit_progress();
    let next = authority.try_acquire();
    if let Some(send) = gate.0.take() {
        let _ = send.send(());
    }
    drop(gate);
    let joined = join.join();
    let (mut first, first_receipt) = joined.unwrap();
    let RootInputAdmission::Granted(mut next) = next.unwrap() else {
        panic!("next generation")
    };
    assert_eq!(while_notifying, RootWorkExitProgress::Pending);
    assert_eq!(first_receipt, RootWorkExitProgress::Exited);
    assert!(next.generation() > first_generation);
    assert!(
        authority.owns_original(&next),
        "late old notification never clears the newer position"
    );
    assert_eq!(first.retire(), RootWorkExitProgress::Exited);
    assert_eq!(next.retire(), RootWorkExitProgress::Exited);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Unresolved
    );
    assert!(!health.is_healthy());
    assert_eq!(observations.load(Ordering::SeqCst), 1);
    drop(first);
    drop(next);
    drop(subscription);
}

#[test]
fn position_notify_can_acquire_new_generation_inline() {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    let authority = RootInputAuthority::new(&test_spec(), local_health());
    let RootInputAdmission::Granted(mut first) = authority.try_acquire().unwrap() else {
        panic!("first input")
    };
    let next = Arc::new(Mutex::new(None));
    let next_slot = Arc::clone(&next);
    let observations = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&observations);
    let weak_issuer = Arc::downgrade(&authority.inner);
    let subscription = authority
        .observable()
        .try_subscribe(Arc::new(move || {
            if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                let issuer = RootInputAuthority {
                    inner: weak_issuer.upgrade().unwrap(),
                };
                let RootInputAdmission::Granted(permit) = issuer.try_acquire().unwrap() else {
                    panic!("record was actually returned before readiness")
                };
                *next_slot.lock().unwrap() = Some(permit);
            }
        }))
        .unwrap();
    let generation = first.generation();
    assert_eq!(first.retire(), RootWorkExitProgress::Exited);
    let mut next = next.lock().unwrap().take().unwrap();
    assert!(next.generation() > generation);
    assert!(authority.owns_original(&next));
    assert_eq!(first.retire(), RootWorkExitProgress::Exited);
    assert!(authority.owns_original(&next));
    assert_eq!(next.retire(), RootWorkExitProgress::Exited);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Exited
    );
    assert_eq!(observations.load(Ordering::SeqCst), 2);
    drop(subscription);
}

#[test]
fn permit_drop_during_existing_unwind_preserves_original_failure_occurrence() {
    use crate::runtime::task::ExecutionFailure;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let health = local_health();
    let authority = RootInputAuthority::new(&test_spec(), Arc::clone(&health));
    let original = ExecutionFailure::from_domain(TaskIoError::new(
        super::super::TaskIoOperation::ResultWrite,
        super::super::TaskIoErrorKind::RemoteRejected,
        "original required result failure",
    ));
    let original_alias = original.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let called = Arc::clone(&calls);
    let _subscription = authority
        .observable()
        .try_subscribe(Arc::new(move || {
            called.fetch_add(1, Ordering::SeqCst);
            std::panic::panic_any(17_u64);
        }))
        .unwrap();
    let RootInputAdmission::Granted(permit) = authority.try_acquire().unwrap() else {
        panic!("input")
    };
    let observed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _original_permit_owner = permit;
        std::panic::panic_any(original);
    }))
    .unwrap_err();
    let observed = observed.downcast::<ExecutionFailure>().unwrap();
    assert!(observed.same_occurrence(&original_alias));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Unresolved
    );
    assert!(!health.is_healthy());
}

struct ReceiptWake {
    calls: Arc<std::sync::atomic::AtomicUsize>,
    original: Arc<Vec<u8>>,
    panic_wake: bool,
    payload_drops: Arc<std::sync::atomic::AtomicUsize>,
}
impl std::task::Wake for ReceiptWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.panic_wake {
            std::panic::panic_any(OpaqueDrop {
                data: std::mem::ManuallyDrop::new(Arc::clone(&self.original)),
                drops: Arc::clone(&self.payload_drops),
            });
        }
    }
}
#[test]
fn position_exit_wakes_receipt_and_readiness_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let authority = RootInputAuthority::new(&test_spec(), local_health());
    let RootInputAdmission::Granted(mut reservation) = authority.try_acquire().unwrap() else {
        panic!("actual pending reservation")
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let data = Arc::new(vec![71_u8; 4096]);
    let weak = Arc::downgrade(&data);
    let waker = std::task::Waker::from(Arc::new(ReceiptWake {
        calls: Arc::clone(&calls),
        original: data,
        panic_wake: false,
        payload_drops: Arc::new(AtomicUsize::new(0)),
    }));
    let data_generation = authority.observable().generation();
    assert_eq!(
        authority.poll_input_exit(&waker),
        RootWorkExitProgress::Pending
    );
    drop(waker);
    assert!(weak.upgrade().is_some());
    assert_eq!(reservation.retire(), RootWorkExitProgress::Exited);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(authority.observable().generation(), data_generation + 1);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Exited
    );
    assert!(
        weak.upgrade().is_none(),
        "the healthy registered Waker really dropped"
    );
}
#[test]
fn post_body_receipt_wake_opaque_fault_preserves_original_data_without_undoing_proof() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let health = local_health();
    let authority = RootInputAuthority::new(&test_spec(), Arc::clone(&health));
    let RootInputAdmission::Granted(mut reservation) = authority.try_acquire().unwrap() else {
        panic!("actual reservation")
    };
    let data = Arc::new(vec![37_u8; 8192]);
    let weak = Arc::downgrade(&data);
    let calls = Arc::new(AtomicUsize::new(0));
    let payload_drops = Arc::new(AtomicUsize::new(0));
    let waker = std::task::Waker::from(Arc::new(ReceiptWake {
        calls: Arc::clone(&calls),
        original: data,
        panic_wake: true,
        payload_drops: Arc::clone(&payload_drops),
    }));
    assert_eq!(
        authority.poll_input_exit(&waker),
        RootWorkExitProgress::Pending
    );
    assert_eq!(reservation.retire(), RootWorkExitProgress::Exited);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Exited
    );
    assert_eq!(
        authority.poll_input_exit(&waker),
        RootWorkExitProgress::Exited
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(payload_drops.load(Ordering::SeqCst), 1);
    assert!(!health.is_healthy());
    drop(waker);
    drop(authority);
    assert_eq!(weak.upgrade().unwrap().as_slice(), &[37_u8; 8192]);
}
struct ReceiptDrop {
    data: std::mem::ManuallyDrop<Arc<Vec<u8>>>,
    drops: Arc<std::sync::atomic::AtomicUsize>,
    payload_drops: Arc<std::sync::atomic::AtomicUsize>,
    wakes: Arc<std::sync::atomic::AtomicUsize>,
}
impl std::task::Wake for ReceiptDrop {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
impl Drop for ReceiptDrop {
    fn drop(&mut self) {
        self.drops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let data = unsafe { std::mem::ManuallyDrop::take(&mut self.data) };
        std::panic::panic_any(OpaqueDrop {
            data: std::mem::ManuallyDrop::new(data),
            drops: Arc::clone(&self.payload_drops),
        });
    }
}
#[test]
fn registered_waker_actual_capture_drop_unknown_keeps_stable_body_exit() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let health = local_health();
    let authority = RootInputAuthority::new(&test_spec(), Arc::clone(&health));
    let RootInputAdmission::Granted(mut reservation) = authority.try_acquire().unwrap() else {
        panic!("reservation")
    };
    let data = Arc::new(vec![43_u8; 8192]);
    let weak = Arc::downgrade(&data);
    let drops = Arc::new(AtomicUsize::new(0));
    let payload_drops = Arc::new(AtomicUsize::new(0));
    let wakes = Arc::new(AtomicUsize::new(0));
    let waker = std::task::Waker::from(Arc::new(ReceiptDrop {
        data: std::mem::ManuallyDrop::new(data),
        drops: Arc::clone(&drops),
        payload_drops: Arc::clone(&payload_drops),
        wakes: Arc::clone(&wakes),
    }));
    assert_eq!(
        authority.poll_input_exit(&waker),
        RootWorkExitProgress::Pending
    );
    drop(waker);
    assert_eq!(reservation.retire(), RootWorkExitProgress::Exited);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Exited
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(payload_drops.load(Ordering::SeqCst), 1);
    assert!(!health.is_healthy());
    drop(authority);
    assert_eq!(weak.upgrade().unwrap().as_slice(), &[43_u8; 8192]);
}

struct GatedReceiptWake {
    calls: Arc<std::sync::atomic::AtomicUsize>,
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    original: Arc<Vec<u8>>,
}
impl std::task::Wake for GatedReceiptWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        std::hint::black_box(&self.original);
        if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            self.entered.send(()).unwrap();
            self.release.lock().unwrap().recv().unwrap();
        }
    }
}
#[test]
fn active_old_publisher_does_not_lose_new_actual_grant_observation_epoch() {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    };
    struct Gate(Option<mpsc::Sender<()>>);
    impl Drop for Gate {
        fn drop(&mut self) {
            if let Some(send) = self.0.take() {
                let _ = send.send(());
            }
        }
    }
    let authority = RootInputAuthority::new(&test_spec(), local_health());
    let RootInputAdmission::Granted(mut first) = authority.try_acquire().unwrap() else {
        panic!("first grant")
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let original = Arc::new(vec![89_u8; 8192]);
    let weak = Arc::downgrade(&original);
    let (entered_send, entered) = mpsc::channel();
    let (release_send, release) = mpsc::channel();
    let mut gate = Gate(Some(release_send));
    let waker = std::task::Waker::from(Arc::new(GatedReceiptWake {
        calls: Arc::clone(&calls),
        entered: entered_send,
        release: Mutex::new(release),
        original,
    }));
    assert_eq!(
        authority.poll_input_exit(&waker),
        RootWorkExitProgress::Pending
    );
    let first_exit = std::thread::spawn(move || first.retire());
    entered.recv().unwrap();
    let second = authority.try_acquire();
    let observed = authority.poll_input_exit(&waker);
    let second_exit = match second {
        Ok(RootInputAdmission::Granted(mut second)) => Some(second.retire()),
        _ => None,
    };
    if let Some(send) = gate.0.take() {
        let _ = send.send(());
    }
    drop(gate);
    let first_exit = first_exit.join();
    drop(waker);
    assert_eq!(first_exit.unwrap(), RootWorkExitProgress::Exited);
    assert_eq!(second_exit, Some(RootWorkExitProgress::Exited));
    assert_eq!(observed, RootWorkExitProgress::Pending);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the second real observation epoch receives its own covered wake"
    );
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Exited
    );
    assert!(
        weak.upgrade().is_none(),
        "both actual Waker captures have exited after real join"
    );
}

#[test]
fn pending_epoch_rejects_another_live_observer_without_replacing_original() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let health = local_health();
    let authority = RootInputAuthority::new(&test_spec(), Arc::clone(&health));
    let RootInputAdmission::Granted(mut reservation) = authority.try_acquire().unwrap() else {
        panic!("actual grant")
    };
    let original = Arc::new(vec![23_u8; 4096]);
    let weak = Arc::downgrade(&original);
    let old_calls = Arc::new(AtomicUsize::new(0));
    let new_calls = Arc::new(AtomicUsize::new(0));
    let first = std::task::Waker::from(Arc::new(ReceiptWake {
        calls: Arc::clone(&old_calls),
        original,
        panic_wake: false,
        payload_drops: Arc::new(AtomicUsize::new(0)),
    }));
    let second = std::task::Waker::from(Arc::new(ReceiptWake {
        calls: Arc::clone(&new_calls),
        original: Arc::new(vec![29_u8; 4096]),
        panic_wake: false,
        payload_drops: Arc::new(AtomicUsize::new(0)),
    }));
    assert_eq!(
        authority.poll_input_exit(&first),
        RootWorkExitProgress::Pending
    );
    assert_eq!(
        authority.poll_input_exit(&second),
        RootWorkExitProgress::Pending
    );
    let fault = health.failure().unwrap();
    assert_eq!(
        fault.fact().class(),
        novarocks_failure_types::FailureClass::Invariant
    );
    assert_eq!(
        fault.fact().reason(),
        crate::runtime::task::ExecutionReason::RootInputExitObserverChanged.reason()
    );
    assert_eq!(reservation.retire(), RootWorkExitProgress::Exited);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Exited
    );
    assert_eq!(old_calls.load(Ordering::SeqCst), 0);
    assert_eq!(new_calls.load(Ordering::SeqCst), 0);
    assert!(matches!(
        authority.try_acquire().unwrap(),
        RootInputAdmission::Blocked
    ));
    drop(first);
    drop(second);
    drop(authority);
    assert!(
        weak.upgrade().is_some(),
        "failed endpoint retains the exact original observer, not the replacement"
    );
}

#[test]
fn observer_mismatch_freezes_original_epoch_before_unlocked_fault_publication() {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    };
    struct ReleaseGate(Option<mpsc::Sender<()>>);
    impl Drop for ReleaseGate {
        fn drop(&mut self) {
            if let Some(send) = self.0.take() {
                let _ = send.send(());
            }
        }
    }
    let health = local_health();
    let authority = RootInputAuthority::new(&test_spec(), Arc::clone(&health));
    let RootInputAdmission::Granted(mut first_grant) = authority.try_acquire().unwrap() else {
        panic!("actual first reservation")
    };
    let original = Arc::new(vec![53_u8; 8192]);
    let weak = Arc::downgrade(&original);
    let calls = Arc::new(AtomicUsize::new(0));
    let original_waker = std::task::Waker::from(Arc::new(ReceiptWake {
        calls: Arc::clone(&calls),
        original,
        panic_wake: false,
        payload_drops: Arc::new(AtomicUsize::new(0)),
    }));
    assert_eq!(
        authority.poll_input_exit(&original_waker),
        RootWorkExitProgress::Pending
    );
    drop(original_waker);
    let (entered_send, entered) = mpsc::channel();
    let (release_send, release) = mpsc::channel();
    let mut gate = ReleaseGate(Some(release_send));
    authority
        .inner
        .runtime_receipt
        .lock()
        .unwrap()
        .mismatch_gate = Some(Arc::new(RootInputReceiptMismatchGate {
        entered: entered_send,
        release: Mutex::new(release),
    }));
    let mismatch_authority = authority.clone();
    let mismatch = std::thread::spawn(move || {
        let different_waker = std::task::Waker::from(Arc::new(ReceiptWake {
            calls: Arc::new(AtomicUsize::new(0)),
            original: Arc::new(vec![59_u8; 4096]),
            panic_wake: false,
            payload_drops: Arc::new(AtomicUsize::new(0)),
        }));
        mismatch_authority.poll_input_exit(&different_waker)
    });
    entered.recv().unwrap();
    // The real first body exits while fault publication is still gated.
    // Neither its publisher nor another registrar may take the old epoch.
    let first_exit = first_grant.retire();
    let before_report = health.failure();
    let second = authority.try_acquire();
    let (blocked, unexpected_exit) = match second {
        Ok(RootInputAdmission::PoolBlocked) => {
            panic!("the position issuer does not consult the Task pool")
        }
        Ok(RootInputAdmission::Blocked) => (true, None),
        Ok(RootInputAdmission::Granted(mut second)) => (false, Some(second.retire())),
        Err(_) => (false, None),
    };
    let retained_before_report = weak.upgrade().is_some();
    let calls_before_report = calls.load(Ordering::SeqCst);
    if let Some(send) = gate.0.take() {
        let _ = send.send(());
    }
    drop(gate);
    let observed = mismatch.join();
    // Negative assertions follow the actual thread join, never a sleep or
    // a count standing in for completion of the foreign continuation.
    assert_eq!(observed.unwrap(), RootWorkExitProgress::Exited);
    assert_eq!(first_exit, RootWorkExitProgress::Exited);
    assert!(before_report.is_none());
    assert!(
        blocked,
        "mismatch closes admission before releasing its lock"
    );
    assert_eq!(unexpected_exit, None);
    assert!(retained_before_report);
    assert_eq!(calls_before_report, 0);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Exited
    );
    let fault = health.failure().unwrap();
    assert_eq!(
        fault.fact().class(),
        novarocks_failure_types::FailureClass::Invariant
    );
    assert_eq!(
        fault.fact().reason(),
        crate::runtime::task::ExecutionReason::RootInputExitObserverChanged.reason()
    );
    assert!(matches!(
        authority.try_acquire().unwrap(),
        RootInputAdmission::Blocked
    ));
    drop(authority);
    assert_eq!(weak.upgrade().unwrap().as_slice(), &[53_u8; 8192]);
    assert_eq!(health.failure(), Some(fault));
}

#[test]
fn raw_waker_clone_fault_has_original_finite_custody_and_does_not_repeat_clone() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{RawWaker, RawWakerVTable, Waker};
    struct CloneSource {
        original: Arc<Vec<u8>>,
        clones: Arc<AtomicUsize>,
        payload_drops: Arc<AtomicUsize>,
    }
    unsafe fn clone_fault(pointer: *const ()) -> RawWaker {
        let source = unsafe { &*pointer.cast::<CloneSource>() };
        source.clones.fetch_add(1, Ordering::SeqCst);
        std::panic::panic_any(OpaqueDrop {
            data: std::mem::ManuallyDrop::new(Arc::clone(&source.original)),
            drops: Arc::clone(&source.payload_drops),
        });
    }
    unsafe fn consume(pointer: *const ()) {
        drop(unsafe { Arc::from_raw(pointer.cast::<CloneSource>()) });
    }
    unsafe fn by_ref(_: *const ()) {}
    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_fault, consume, by_ref, consume);
    let health = local_health();
    let authority = RootInputAuthority::new(&test_spec(), Arc::clone(&health));
    let RootInputAdmission::Granted(mut reservation) = authority.try_acquire().unwrap() else {
        panic!("real pending grant")
    };
    let original = Arc::new(vec![19_u8; 8192]);
    let weak = Arc::downgrade(&original);
    let clones = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let source = Arc::new(CloneSource {
        original,
        clones: Arc::clone(&clones),
        payload_drops: Arc::clone(&drops),
    });
    // SAFETY: the initial Waker owns this real Arc; only normal Drop/wake
    // consumes it. Its deliberately failing clone creates no new raw owner.
    let waker = unsafe { Waker::from_raw(RawWaker::new(Arc::into_raw(source).cast(), &VTABLE)) };
    assert_eq!(
        authority.poll_input_exit(&waker),
        RootWorkExitProgress::Pending
    );
    assert_eq!(
        authority.poll_input_exit(&waker),
        RootWorkExitProgress::Pending
    );
    assert_eq!(clones.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(!health.is_healthy());
    assert_eq!(reservation.retire(), RootWorkExitProgress::Exited);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Exited
    );
    drop(waker);
    drop(authority);
    assert_eq!(weak.upgrade().unwrap().as_slice(), &[19_u8; 8192]);
}

// Correctness oracles for the original bounded readiness author. These run
// entirely in-process and join no detached work or external fixture.
#[test]
fn bounded_readiness_reentry_reuses_all_original_slots_and_weak_port() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let health = local_health();
    let authority = RootInputAuthority::new(&test_spec(), health.clone());
    let weak = Arc::downgrade(&authority.inner);
    let port = authority.readiness_notifier();
    let calls = Arc::new(AtomicUsize::new(0));
    let reentered = Arc::new(AtomicUsize::new(0));
    let mut subscriptions = Vec::new();
    for index in 0..ROOT_READINESS_CAPACITY {
        let calls = calls.clone();
        let reentered = reentered.clone();
        let port = port.clone();
        subscriptions.push(
            authority
                .observable()
                .try_subscribe(Arc::new(move || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    if index == 0 && reentered.fetch_add(1, Ordering::SeqCst) == 0 {
                        port.notify();
                    }
                }))
                .unwrap(),
        );
    }
    port.notify();
    assert_eq!(calls.load(Ordering::SeqCst), 2 * ROOT_READINESS_CAPACITY);
    assert_eq!(authority.observable().generation(), 2);
    port.notify();
    assert_eq!(calls.load(Ordering::SeqCst), 3 * ROOT_READINESS_CAPACITY);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Exited
    );
    assert!(
        authority
            .inner
            .notification
            .lock()
            .unwrap()
            .work
            .as_ref()
            .unwrap()
            .batch
            .is_empty()
    );
    assert!(health.is_healthy());
    drop(subscriptions);
    drop(authority);
    assert!(weak.upgrade().is_none(), "metadata notifier is only weak");
    port.notify();
    assert_eq!(calls.load(Ordering::SeqCst), 3 * ROOT_READINESS_CAPACITY);
}

#[test]
fn readiness_call_and_capture_drop_keep_secondary_and_progress_other_entries() {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    struct Payload {
        owner: std::sync::Weak<RootInputAuthorityInner>,
        data: std::mem::ManuallyDrop<Arc<Vec<u8>>>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Payload {
        fn drop(&mut self) {
            let owner = self.owner.upgrade().unwrap();
            assert!(
                owner.notification.try_lock().is_ok(),
                "foreign Drop is outside author mutex"
            );
            self.drops.fetch_add(1, Ordering::SeqCst);
            owner.request_notify(); // Actual reentry while the original owner is active.
            let data = unsafe { std::mem::ManuallyDrop::take(&mut self.data) };
            std::panic::panic_any(HeldOriginal {
                _data: std::mem::ManuallyDrop::new(data),
            });
        }
    }
    struct Capture {
        fault: bool,
        owner: std::sync::Weak<RootInputAuthorityInner>,
        data: std::mem::ManuallyDrop<Arc<Vec<u8>>>,
        drops: Arc<AtomicUsize>,
        payload_drops: Arc<AtomicUsize>,
    }
    impl Drop for Capture {
        fn drop(&mut self) {
            if !self.fault {
                unsafe { std::mem::ManuallyDrop::drop(&mut self.data) };
                return;
            }
            let owner = self.owner.upgrade().unwrap();
            assert!(owner.notification.try_lock().is_ok());
            self.drops.fetch_add(1, Ordering::SeqCst);
            let data = unsafe { std::mem::ManuallyDrop::take(&mut self.data) };
            std::panic::panic_any(Payload {
                owner: self.owner.clone(),
                data: std::mem::ManuallyDrop::new(data),
                drops: self.payload_drops.clone(),
            });
        }
    }
    for capture_fault in [false, true] {
        let health = local_health();
        let spec = test_spec();
        let authority = RootInputAuthority::new(&spec, health.clone());
        let issuer = Arc::downgrade(&authority.inner);
        let payload_drops = Arc::new(AtomicUsize::new(0));
        let capture_drops = Arc::new(AtomicUsize::new(0));
        let resource = Arc::new(vec![43_u8; 8192]);
        let weak_resource = Arc::downgrade(&resource);
        let callback_calls = Arc::new(AtomicUsize::new(0));
        let subscription = Arc::new(Mutex::new(None));
        let subscribed: Arc<Mutex<Option<crate::runtime::observable::ObserverSubscription>>> =
            subscription.clone();
        let calls = callback_calls.clone();
        let capture = Capture {
            fault: capture_fault,
            owner: issuer.clone(),
            data: std::mem::ManuallyDrop::new(resource),
            drops: capture_drops.clone(),
            payload_drops: payload_drops.clone(),
        };
        let observer: Arc<dyn Fn() + Send + Sync> = if capture_fault {
            Arc::new(move || {
                std::hint::black_box(&capture);
                calls.fetch_add(1, Ordering::SeqCst);
                drop(subscribed.lock().unwrap().take());
            })
        } else {
            // Retain the original data in the registration; the actual
            // primary carries another alias, whose Drop creates secondary.
            Arc::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                std::panic::panic_any(Payload {
                    owner: capture.owner.clone(),
                    data: std::mem::ManuallyDrop::new(Arc::clone(&capture.data)),
                    drops: capture.payload_drops.clone(),
                });
            })
        };
        *subscription.lock().unwrap() =
            Some(authority.observable().try_subscribe(observer).unwrap());
        let sibling_calls = Arc::new(AtomicUsize::new(0));
        let actual_calls = sibling_calls.clone();
        let sibling = authority
            .observable()
            .try_subscribe(Arc::new(move || {
                actual_calls.fetch_add(1, Ordering::SeqCst);
            }))
            .unwrap();
        let RootInputAdmission::Granted(mut permit) = authority.try_acquire().unwrap() else {
            panic!("original position")
        };
        assert_eq!(
            permit.retire(),
            RootWorkExitProgress::Exited,
            "physical grant receipt survives metadata failure"
        );
        assert_eq!(
            authority.input_exit_progress(),
            RootWorkExitProgress::Unresolved
        );
        assert_eq!(callback_calls.load(Ordering::SeqCst), 1);
        assert_eq!(sibling_calls.load(Ordering::SeqCst), 1);
        assert_eq!(payload_drops.load(Ordering::SeqCst), 1);
        assert_eq!(
            capture_drops.load(Ordering::SeqCst),
            usize::from(capture_fault)
        );
        let fault = health.failure().unwrap();
        assert_eq!(
            fault.fact().class(),
            novarocks_failure_types::FailureClass::Unexpected
        );
        assert_eq!(
            fault.fact().reason(),
            crate::runtime::task::ExecutionReason::RootReadinessNotificationPanicked.reason()
        );
        assert_eq!(
            fault.origin(),
            crate::runtime::execution_health::ExecutionExitOrigin::Task {
                identity: spec.task,
                phase: novarocks_execution_types::TaskFailurePhase::Execution
            }
        );
        // Global health is diagnostic: a separately owned original issuer
        // still retires its actual position on the same health latch.
        let safe = RootInputAuthority::new(&test_spec(), health.clone());
        let RootInputAdmission::Granted(mut safe_permit) = safe.try_acquire().unwrap() else {
            panic!("safe sibling position")
        };
        assert_eq!(safe_permit.retire(), RootWorkExitProgress::Exited);
        assert_eq!(safe.input_exit_progress(), RootWorkExitProgress::Exited);
        assert_eq!(health.failure(), Some(fault));
        // The call-fault registration has an ordinary non-panicking final
        // capture Drop; the capture-fault callback already withdrew its
        // token and retained its dependent snapshot fields in the author.
        drop(sibling);
        drop(subscription.lock().unwrap().take());
        drop(subscription);
        drop(permit);
        drop(authority);
        assert!(issuer.upgrade().is_some());
        assert_eq!(weak_resource.upgrade().unwrap().as_slice(), &[43_u8; 8192]);
    }
}

use novarocks_execution_types::failure::{FailureClass, FailureFact};

#[test]
fn root_failure_observation_does_not_retain_a_callers_oversized_text_backing() {
    let mut original =
        String::with_capacity(8 * novarocks_execution_types::status::SAFE_DETAIL_MAX_BYTES);
    original.push_str("root failure");
    let original_pointer = original.as_ptr();
    let fact = FailureFact::new(
        FailureClass::Invariant,
        crate::runtime::task::ExecutionReason::RootInvalidDop.reason(),
    );
    let observation = RootFailureObservation::new(
        fact,
        novarocks_execution_types::status::SafeDetail::new(original).unwrap(),
    );
    assert_eq!(observation.fact(), fact);
    assert_eq!(observation.detail().as_str(), "root failure");
    assert_ne!(observation.detail().as_str().as_ptr(), original_pointer);
}
