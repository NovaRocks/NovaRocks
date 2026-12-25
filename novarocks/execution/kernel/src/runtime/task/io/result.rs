use std::sync::Arc;

use crate::exec::chunk::Chunk;
use crate::runtime::observable::{BoundedNotification, Observable};
use novarocks_execution_types::TaskIdentity;

use super::TaskIoError;
use crate::runtime::task::ExecutionResult;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ResultAbort {
    PrepareRollback,
    NeverStarted,
    Failed(String),
    Cancelled(String),
}

/// Exact root facts are mandatory before opening a bounded producer. The
/// contract stays separate from carrier/hydration capabilities and contains
/// no runtime writer, Arrow array or transport handle.
#[derive(Clone, Debug)]
pub struct RootResultWriteSpec {
    pub task: TaskIdentity,
    pub contract: Arc<novarocks_result_types::RootOutputContract>,
}

/// Owns one input position and its independent readiness notification.
#[derive(Clone)]
pub struct RootInputAuthority {
    inner: Arc<RootInputAuthorityInner>,
}

type RootInputPanic = Box<dyn std::any::Any + Send + 'static>;
// One compiled sink driver: control, data wait and the host observer.
const ROOT_READINESS_CAPACITY: usize = 3;

struct RootInputAuthorityInner {
    task: TaskIdentity,
    health: Arc<crate::runtime::execution_health::ExecutionHealth>,
    state: std::sync::Mutex<RootInputPosition>,
    notification: std::sync::Mutex<RootInputNotification>,
    // A refused submit drains the stopped sink while preparation still owns
    // rollback. Each can wait on the same notification tail with its own Waker.
    preparation_receipt: std::sync::Mutex<RootInputReceiptObserver>,
    runtime_receipt: std::sync::Mutex<RootInputReceiptObserver>,
    notifying: std::sync::atomic::AtomicBool,
    notify_pending: std::sync::atomic::AtomicBool,
    unresolved: std::sync::atomic::AtomicBool,
    // A fault at either endpoint closes admission. The other observer must
    // still receive its own physical exit notification.
    receipt_failed: std::sync::atomic::AtomicBool,
    observable: Arc<Observable>,
}
#[derive(Default)]
struct RootInputPosition {
    generation: u64,
    occupied: bool,
    closed: bool,
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum RootExitAction {
    #[default]
    NotStarted,
    Started,
    Exited,
    Unresolved,
}
// Snapshot, invocation, and three dependent holder destructors are separate
// original once roles. No callback or opaque is implicitly disposed on unwind.
const ROOT_READINESS_PHASES: usize = 1 + 4 * ROOT_READINESS_CAPACITY;
#[derive(Default)]
struct RootReadinessFault {
    primary: Option<std::mem::ManuallyDrop<RootInputPanic>>,
    secondary: Option<std::mem::ManuallyDrop<RootInputPanic>>,
}
struct RootReadinessWork {
    batch: BoundedNotification<ROOT_READINESS_CAPACITY>,
    phases: [RootExitAction; ROOT_READINESS_PHASES],
    faults: [RootReadinessFault; ROOT_READINESS_PHASES],
    failed: bool,
}
impl Default for RootReadinessWork {
    fn default() -> Self {
        Self {
            batch: BoundedNotification::new(),
            phases: [RootExitAction::NotStarted; ROOT_READINESS_PHASES],
            faults: std::array::from_fn(|_| RootReadinessFault::default()),
            failed: false,
        }
    }
}
impl RootReadinessWork {
    fn run(
        &mut self,
        owner: &RootInputAuthorityInner,
        phase: usize,
        action: impl FnOnce(&mut BoundedNotification<ROOT_READINESS_CAPACITY>),
    ) -> bool {
        if self.phases[phase] != RootExitAction::NotStarted {
            return false;
        }
        self.phases[phase] = RootExitAction::Started;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| action(&mut self.batch))) {
            Ok(()) => {
                self.phases[phase] = RootExitAction::Exited;
                true
            }
            Err(payload) => {
                self.phases[phase] = RootExitAction::Unresolved;
                self.failed = true;
                self.faults[phase].primary = Some(std::mem::ManuallyDrop::new(payload));
                owner.report_readiness_fault(false);
                // This original synchronous borrower holds the opaque slot,
                // while the author mutex is free during foreign destruction.
                let disposed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
                    std::mem::ManuallyDrop::drop(self.faults[phase].primary.as_mut().unwrap());
                }));
                unsafe { std::ptr::write(&mut self.faults[phase].primary, None) };
                if let Err(secondary) = disposed {
                    self.faults[phase].secondary = Some(std::mem::ManuallyDrop::new(secondary));
                }
                false
            }
        }
    }
    fn notify(&mut self, owner: &RootInputAuthorityInner) {
        let mut valid = true;
        self.run(owner, 0, |batch| {
            if owner
                .observable
                .snapshot_bounded_notification(batch)
                .is_err()
            {
                valid = false;
            }
        });
        if !valid {
            self.phases[0] = RootExitAction::Unresolved;
            self.failed = true;
            owner.report_readiness_fault(true);
        }
        for index in 0..ROOT_READINESS_CAPACITY {
            if !self.batch.occupied(index) {
                continue;
            }
            let base = 1 + 4 * index;
            self.run(owner, base, |batch| batch.invoke(index));
            // Invocation unwind does not destroy the still-owned callback.
            // An unknown destructor keeps its own dependent registration and
            // backing; other snapshot entries continue independently.
            if !self.run(owner, base + 1, |batch| batch.drop_callback(index)) {
                continue;
            }
            if !self.run(owner, base + 2, |batch| batch.drop_registration(index)) {
                continue;
            }
            self.run(owner, base + 3, |batch| batch.drop_retained_owner(index));
        }
        if !self.failed {
            self.batch.reset_after_exit();
            self.phases.fill(RootExitAction::NotStarted);
        }
    }
}
struct RootInputNotification {
    work: Option<RootReadinessWork>,
    unknown: bool,
    self_pin: Option<Arc<RootInputAuthorityInner>>,
}
impl Default for RootInputNotification {
    fn default() -> Self {
        Self {
            work: Some(RootReadinessWork::default()),
            unknown: false,
            self_pin: None,
        }
    }
}
// The original finite storage is temporarily borrowed, not transferred to an
// unowned local snapshot. Unwind returns inert fields to that same issuer.
struct RootReadinessRun {
    owner: Arc<RootInputAuthorityInner>,
    work: Option<RootReadinessWork>,
    completed: bool,
}
impl Drop for RootReadinessRun {
    fn drop(&mut self) {
        let failed = !self.completed || self.work.as_ref().is_none_or(|work| work.failed);
        let pin = {
            let mut slot = self
                .owner
                .notification
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            slot.unknown |= failed;
            slot.work = self.work.take();
            if failed { None } else { slot.self_pin.take() }
        };
        if !self.completed {
            self.owner.report_readiness_fault(true);
            self.owner
                .notifying
                .store(false, std::sync::atomic::Ordering::Release);
        }
        // The borrower still owns the issuer, so a healthy pin cannot be its
        // final strong reference and cannot invoke foreign backing destruction.
        drop(pin);
    }
}

/// Metadata-only entrance to the original issuer's bounded readiness owner.
/// It retains no Task control, input or producer capability.
#[derive(Clone)]
pub struct RootInputReadinessNotifier(std::sync::Weak<RootInputAuthorityInner>);
impl RootInputReadinessNotifier {
    pub fn notify(&self) {
        if let Some(owner) = self.0.upgrade() {
            owner.request_notify();
        }
    }
}
impl RootInputAuthorityInner {
    fn request_notify(self: &Arc<Self>) {
        self.request_notify_body();
        self.publish_receipt();
    }
    fn report_readiness_fault(&self, invariant: bool) {
        use crate::runtime::{
            execution_health::{ExecutionExitOrigin, ExecutionExitStage},
            task::ExecutionReason,
        };
        use novarocks_failure_types::{FailureClass, FailureFact};
        self.unresolved
            .store(true, std::sync::atomic::Ordering::Release);
        self.health.report_unresolved(
            ExecutionExitOrigin::Task {
                identity: self.task,
                phase: novarocks_execution_types::TaskFailurePhase::Execution,
            },
            ExecutionExitStage::Cleanup,
            FailureFact::new(
                if invariant {
                    FailureClass::Invariant
                } else {
                    FailureClass::Unexpected
                },
                if invariant {
                    ExecutionReason::RootReadinessNotificationInvariant.reason()
                } else {
                    ExecutionReason::RootReadinessNotificationPanicked.reason()
                },
            ),
        );
    }
    fn request_notify_body(self: &Arc<Self>) {
        use std::sync::atomic::Ordering;
        self.notify_pending.store(true, Ordering::Release);
        if self
            .notifying
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            // Reentry coalesces into this original synchronous continuation.
            return;
        }
        loop {
            self.notify_pending.store(false, Ordering::Release);
            let work = {
                let mut slot = self.notification.lock().unwrap_or_else(|p| p.into_inner());
                if slot.unknown {
                    self.notifying.store(false, Ordering::Release);
                    return;
                }
                // Keep the original position/backing before any foreign call.
                slot.self_pin = Some(self.clone());
                slot.work.take()
            };
            let mut run = RootReadinessRun {
                owner: self.clone(),
                work,
                completed: false,
            };
            if let Some(work) = run.work.as_mut() {
                work.notify(self);
            } else {
                self.report_readiness_fault(true);
            }
            let failed = run.work.as_ref().is_none_or(|work| work.failed);
            run.completed = run.work.is_some();
            drop(run);
            self.notifying.store(false, Ordering::Release);
            if failed
                || !self.notify_pending.load(Ordering::Acquire)
                || self
                    .notifying
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
            {
                return;
            }
        }
    }
}

#[derive(Default)]
struct RootInputReceiptObserver {
    registered: Option<std::mem::ManuallyDrop<std::task::Waker>>,
    publishing: Option<std::mem::ManuallyDrop<std::task::Waker>>,
    registering: bool,
    active: bool,
    again: bool,
    failed: bool,
    primary: [Option<std::mem::ManuallyDrop<RootInputPanic>>; 3],
    secondary: [Option<std::mem::ManuallyDrop<RootInputPanic>>; 3],
    self_pin: Option<Arc<RootInputAuthorityInner>>,
    #[cfg(test)]
    mismatch_gate: Option<Arc<RootInputReceiptMismatchGate>>,
}
#[cfg(test)]
struct RootInputReceiptMismatchGate {
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}
#[derive(Clone, Copy)]
enum RootInputReceiptPhase {
    Clone = 0,
    Wake = 1,
    Drop = 2,
}

impl RootInputAuthorityInner {
    fn progress(&self) -> RootWorkExitProgress {
        use std::sync::atomic::Ordering;
        if self.unresolved.load(Ordering::Acquire) {
            return RootWorkExitProgress::Unresolved;
        }
        let state = self.state.lock().unwrap();
        if state.occupied
            || self.notifying.load(Ordering::Acquire)
            || self.notify_pending.load(Ordering::Acquire)
        {
            RootWorkExitProgress::Pending
        } else {
            RootWorkExitProgress::Exited
        }
    }
    fn receipt_fault(
        self: &Arc<Self>,
        slot: &std::sync::Mutex<RootInputReceiptObserver>,
        phase: RootInputReceiptPhase,
        payload: Option<RootInputPanic>,
        changed: bool,
        publishing: Option<std::mem::ManuallyDrop<std::task::Waker>>,
    ) {
        use crate::runtime::{
            execution_health::{ExecutionExitOrigin, ExecutionExitStage},
            task::ExecutionReason,
        };
        use novarocks_failure_types::{FailureClass, FailureFact};
        let index = phase as usize;
        {
            let mut observer = slot.lock().unwrap();
            observer.failed = true;
            self.receipt_failed
                .store(true, std::sync::atomic::Ordering::Release);
            if let Some(publishing) = publishing {
                observer.publishing = Some(publishing);
            }
            observer.self_pin = Some(Arc::clone(self));
            observer.primary[index] = payload.map(std::mem::ManuallyDrop::new);
        }
        self.health.report_unresolved(
            ExecutionExitOrigin::Task {
                identity: self.task,
                phase: novarocks_execution_types::TaskFailurePhase::Execution,
            },
            ExecutionExitStage::Cleanup,
            FailureFact::new(
                if changed {
                    FailureClass::Invariant
                } else {
                    FailureClass::Unexpected
                },
                if changed {
                    ExecutionReason::RootInputExitObserverChanged.reason()
                } else {
                    ExecutionReason::RootInputExitObserverPanicked.reason()
                },
            ),
        );
        // The primary was addressable before publication. This same original
        // synchronous continuation now owns its one disposal; it cannot await
        // or unwind a raw payload through another foreign operation.
        let mut primary = slot.lock().unwrap().primary[index].take();
        if primary.is_some() {
            let disposed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
                std::mem::ManuallyDrop::drop(primary.as_mut().unwrap());
            }));
            unsafe { std::ptr::write(&mut primary, None) };
            if let Err(secondary) = disposed {
                slot.lock().unwrap().secondary[index] =
                    Some(std::mem::ManuallyDrop::new(secondary));
            }
        }
        // A metadata endpoint failure never rewrites a physical body receipt.
    }
    fn poll_receipt(
        self: &Arc<Self>,
        slot: &std::sync::Mutex<RootInputReceiptObserver>,
        waker: &std::task::Waker,
    ) -> RootWorkExitProgress {
        let progress = self.progress();
        if progress != RootWorkExitProgress::Pending {
            return progress;
        }
        let clone = {
            let mut observer = slot.lock().unwrap();
            if observer.failed {
                return progress;
            }
            if observer.registering {
                return self.progress();
            }
            if let Some(existing) = observer.registered.as_ref() {
                if !existing.will_wake(waker) {
                    // Freeze the epoch before unlocking: neither the publisher
                    // nor a new registrar may reuse this phase's opaque slots.
                    observer.failed = true;
                    self.receipt_failed
                        .store(true, std::sync::atomic::Ordering::Release);
                    #[cfg(test)]
                    let mismatch_gate = observer.mismatch_gate.clone();
                    drop(observer);
                    #[cfg(test)]
                    if let Some(gate) = mismatch_gate {
                        gate.entered.send(()).unwrap();
                        gate.release.lock().unwrap().recv().unwrap();
                    }
                    self.receipt_fault(slot, RootInputReceiptPhase::Clone, None, true, None);
                    return self.progress();
                }
                false
            } else {
                observer.registering = true;
                true
            }
        };
        if clone {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.clone())) {
                Ok(cloned) => {
                    let mut observer = slot.lock().unwrap();
                    observer.registered = Some(std::mem::ManuallyDrop::new(cloned));
                    observer.registering = false;
                }
                Err(payload) => {
                    self.receipt_fault(
                        slot,
                        RootInputReceiptPhase::Clone,
                        Some(payload),
                        false,
                        None,
                    );
                    slot.lock().unwrap().registering = false;
                }
            }
        }
        let progress = self.progress();
        if progress != RootWorkExitProgress::Pending {
            self.publish_to(slot);
        }
        progress
    }
    fn publish_receipt(self: &Arc<Self>) {
        self.publish_to(&self.runtime_receipt);
        self.publish_to(&self.preparation_receipt);
    }
    /// A readiness notification still runs foreign callbacks.
    fn notification_running(&self) -> bool {
        use std::sync::atomic::Ordering;
        !self.unresolved.load(Ordering::Acquire)
            && (self.notifying.load(Ordering::Acquire)
                || self.notify_pending.load(Ordering::Acquire))
    }
    /// Also wake while the position is held: an exiting Root waits only for
    /// the notification once its producer has ended.
    fn publish_to(self: &Arc<Self>, slot: &std::sync::Mutex<RootInputReceiptObserver>) {
        loop {
            if self.notification_running() {
                return;
            }
            let mut publishing = {
                let mut observer = slot.lock().unwrap();
                if observer.failed {
                    return;
                }
                if observer.active || observer.registering {
                    observer.again = true;
                    return;
                }
                let Some(waker) = observer.registered.take() else {
                    return;
                };
                observer.active = true;
                observer.again = false;
                Some(waker)
            };
            // One synchronous original-issuer continuation owns this Waker.
            // New epochs touch only registered; no MutexGuard field pointer or
            // foreign callback crosses the state lock, await or ownership scope.
            let woke = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                publishing.as_ref().unwrap().wake_by_ref();
            }));
            if let Err(payload) = woke {
                self.receipt_fault(
                    slot,
                    RootInputReceiptPhase::Wake,
                    Some(payload),
                    false,
                    publishing.take(),
                );
                slot.lock().unwrap().active = false;
                return;
            }
            let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
                std::mem::ManuallyDrop::drop(publishing.as_mut().unwrap());
            }));
            // Its old shell is invalid on either return. Clear in place before
            // any further publication; moving a dropped Box/Waker is forbidden.
            unsafe { std::ptr::write(&mut publishing, None) };
            if let Err(payload) = dropped {
                self.receipt_fault(
                    slot,
                    RootInputReceiptPhase::Drop,
                    Some(payload),
                    false,
                    None,
                );
                slot.lock().unwrap().active = false;
                return;
            }
            let mut observer = slot.lock().unwrap();
            observer.active = false;
            if !observer.again {
                return;
            }
        }
    }
}

impl RootInputAuthority {
    pub fn new(
        spec: &RootResultWriteSpec,
        health: Arc<crate::runtime::execution_health::ExecutionHealth>,
    ) -> Self {
        Self::try_new(spec, health).expect("root input readiness allocation")
    }
    pub fn try_new(
        spec: &RootResultWriteSpec,
        health: Arc<crate::runtime::execution_health::ExecutionHealth>,
    ) -> Result<Self, TaskIoError> {
        Self::try_new_with_owner(spec, health, None)
    }
    pub fn try_new_retained(
        spec: &RootResultWriteSpec,
        health: Arc<crate::runtime::execution_health::ExecutionHealth>,
        owner: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Result<Self, TaskIoError> {
        Self::try_new_with_owner(spec, health, Some(owner))
    }
    fn try_new_with_owner(
        spec: &RootResultWriteSpec,
        health: Arc<crate::runtime::execution_health::ExecutionHealth>,
        owner: Option<Arc<dyn std::any::Any + Send + Sync>>,
    ) -> Result<Self, TaskIoError> {
        let observable = match owner {
            Some(owner) => Observable::try_bounded_retained(ROOT_READINESS_CAPACITY, owner),
            None => Observable::try_bounded(ROOT_READINESS_CAPACITY),
        }
        .map_err(|_| {
            TaskIoError::new(
                super::TaskIoOperation::ResultOpen,
                super::TaskIoErrorKind::Unavailable,
                "root input readiness backing allocation failed",
            )
        })?;
        let authority = Self {
            inner: Arc::new(RootInputAuthorityInner {
                task: spec.task,
                health,
                state: std::sync::Mutex::new(RootInputPosition::default()),
                notification: std::sync::Mutex::new(RootInputNotification::default()),
                preparation_receipt: Default::default(),
                runtime_receipt: Default::default(),
                notifying: std::sync::atomic::AtomicBool::new(false),
                notify_pending: std::sync::atomic::AtomicBool::new(false),
                unresolved: std::sync::atomic::AtomicBool::new(false),
                receipt_failed: std::sync::atomic::AtomicBool::new(false),
                observable: Arc::new(observable),
            }),
        };
        drop(authority.inner.state.lock().unwrap());
        drop(authority.inner.notification.lock().unwrap());
        drop(authority.inner.preparation_receipt.lock().unwrap());
        drop(authority.inner.runtime_receipt.lock().unwrap());
        Ok(authority)
    }
    pub fn observable(&self) -> Arc<Observable> {
        Arc::clone(&self.inner.observable)
    }
    pub fn readiness_notifier(&self) -> RootInputReadinessNotifier {
        RootInputReadinessNotifier(Arc::downgrade(&self.inner))
    }
    pub fn notify_readiness(&self) {
        self.inner.request_notify();
    }

    pub fn is_available(&self) -> bool {
        let state = self.inner.state.lock().unwrap();
        !self
            .inner
            .unresolved
            .load(std::sync::atomic::Ordering::Acquire)
            && !self
                .inner
                .receipt_failed
                .load(std::sync::atomic::Ordering::Acquire)
            && !state.closed
            && !state.occupied
    }
    pub fn try_acquire(&self) -> Result<RootInputAdmission, TaskIoError> {
        let mut state = self.inner.state.lock().unwrap();
        if self
            .inner
            .unresolved
            .load(std::sync::atomic::Ordering::Acquire)
            || self
                .inner
                .receipt_failed
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(RootInputAdmission::Blocked);
        }
        if state.closed {
            return Err(TaskIoError::new(
                super::TaskIoOperation::ResultWrite,
                super::TaskIoErrorKind::Cancelled,
                "root input issuer is closed",
            ));
        }
        if state.occupied {
            return Ok(RootInputAdmission::Blocked);
        }
        let generation = state.generation.checked_add(1).ok_or_else(|| {
            TaskIoError::new(
                super::TaskIoOperation::ResultWrite,
                super::TaskIoErrorKind::Internal,
                "root input generation overflow",
            )
        })?;
        state.generation = generation;
        state.occupied = true;
        Ok(RootInputAdmission::Granted(RootInputPermit {
            issuer: Arc::clone(&self.inner),
            generation,
            receipt: None,
        }))
    }
    pub fn owns_original(&self, permit: &RootInputPermit) -> bool {
        if !Arc::ptr_eq(&self.inner, &permit.issuer) || permit.receipt.is_some() {
            return false;
        }
        let state = self.inner.state.lock().unwrap();
        state.occupied && state.generation == permit.generation
    }
    /// Whole issuer proof includes the independent notification continuation.
    /// It cannot be inferred from an individual permit receipt.
    pub fn input_exit_progress(&self) -> RootWorkExitProgress {
        self.inner.progress()
    }
    /// Whether a readiness notification is still running, regardless of who
    /// holds the position.
    pub fn notification_running(&self) -> bool {
        self.inner.notification_running()
    }
    /// Registers the one original factory's qualified metadata Waker, then
    /// rechecks physical progress. The Waker must own no Task/input authority.
    /// Its clone/wake/drop failure is an independent supervision incident and
    /// never rolls back a body receipt already established before publication.
    pub fn poll_input_exit(&self, waker: &std::task::Waker) -> RootWorkExitProgress {
        self.inner.poll_receipt(&self.inner.runtime_receipt, waker)
    }
    /// The original preparation owner can observe rollback concurrently with
    /// the sink factory. Its metadata Waker has the same lifetime restrictions.
    pub fn poll_preparation_input_exit(&self, waker: &std::task::Waker) -> RootWorkExitProgress {
        self.inner
            .poll_receipt(&self.inner.preparation_receipt, waker)
    }
    pub fn close(&self) {
        {
            let mut state = self.inner.state.lock().unwrap();
            state.closed = true;
            self.inner
                .notify_pending
                .store(true, std::sync::atomic::Ordering::Release);
        }
        self.inner.request_notify();
    }
}

/// Unique permission to hand off one original input to this issuer.
pub struct RootInputPermit {
    issuer: Arc<RootInputAuthorityInner>,
    generation: u64,
    receipt: Option<RootWorkExitProgress>,
}
impl RootInputPermit {
    pub fn task(&self) -> TaskIdentity {
        self.issuer.task
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    /// Exact-once ticket exit, cached before any caller can reuse this object.
    /// Drop returning normally is not a physical receipt; use this result.
    pub fn retire(&mut self) -> RootWorkExitProgress {
        if let Some(receipt) = self.receipt {
            return receipt;
        }
        {
            let mut state = self.issuer.state.lock().unwrap();
            assert!(
                state.occupied && state.generation == self.generation,
                "foreign root input position"
            );
            state.occupied = false;
            // A readiness callback may acquire the next generation inline.
            self.receipt = Some(RootWorkExitProgress::Exited);
            self.issuer
                .notify_pending
                .store(true, std::sync::atomic::Ordering::Release);
        }
        self.issuer.request_notify();
        RootWorkExitProgress::Exited
    }
}
impl Drop for RootInputPermit {
    fn drop(&mut self) {
        self.retire();
    }
}

pub enum RootInputAdmission {
    Granted(RootInputPermit),
    Blocked,
    PoolBlocked,
}

/// Bounded metadata about a producer's failure. The original source belongs
/// to its actual Task owner; retaining this value grants no execution or
/// source-retention capability and cannot manufacture an originating failure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootFailureObservation {
    fact: novarocks_execution_types::failure::FailureFact,
    detail: novarocks_execution_types::status::SafeDetail,
}
impl RootFailureObservation {
    pub fn new(
        fact: novarocks_execution_types::failure::FailureFact,
        detail: novarocks_execution_types::status::SafeDetail,
    ) -> Self {
        // SafeDetail bounds text length, but a caller-supplied String may
        // retain a much larger backing. A retained root record owns only its
        // bounded text, independently of that caller's original allocation.
        let detail = novarocks_execution_types::status::SafeDetail::truncating(detail.as_str());
        Self { fact, detail }
    }
    /// Freeze outside host/ingress locks: projecting a domain source is the
    /// originating owner's operation, never a retained metadata getter's job.
    pub fn from_failure(cause: &crate::runtime::task::ExecutionFailure) -> Self {
        use novarocks_execution_types::failure::FailureProjection;
        let fact = cause.failure_fact();
        Self::new(fact, cause.safe_detail_for_fact(fact))
    }
    pub const fn fact(&self) -> novarocks_execution_types::failure::FailureFact {
        self.fact
    }
    pub fn detail(&self) -> &novarocks_execution_types::status::SafeDetail {
        &self.detail
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootProducerState {
    Accepting,
    /// No more input is allowed; encoding/publication may still be running.
    Finishing,
    /// End is published, the encoder actually exited, and its exact context
    /// holds every retained result owner. Consumer progress is independent.
    NodeExecutionHeld,
    /// The producer is closed or has formed a failure whose original Task
    /// handoff/publication is still pending. Absence of that receipt is never
    /// normal completion; live drivers wait on their actual Task stop signal.
    AwaitTerminalControl,
    Failed(RootFailureObservation),
}

/// Physical completion of the entire accepted producer job. Logical End,
/// cancellation, and encoder handoff do not establish this fact. An unresolved
/// owner retains its original obligation and cannot subsequently become Exited.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootWorkExitProgress {
    Pending,
    Exited,
    Unresolved,
}

/// Original data and its exact protection grant. Field order alone does not
/// prove exit on unwind: the Sink retains this value in its continuation until
/// a host explicitly takes it, and each owner retires data before its permit.
/// Do not drop this combined value as a rejection or cleanup operation.
pub struct RootResultInput {
    chunk: Chunk,
    permit: RootInputPermit,
}
impl RootResultInput {
    pub fn new(chunk: Chunk, permit: RootInputPermit) -> Self {
        Self { chunk, permit }
    }
    pub fn chunk(&self) -> &Chunk {
        &self.chunk
    }
    pub fn permit(&self) -> &RootInputPermit {
        &self.permit
    }
    /// Moves the original owners without releasing either responsibility.
    /// The host stores both in its cleanup continuation before running any
    /// destructor, and retires the permit only after every data holder exited.
    pub fn into_cleanup_parts(self) -> (Chunk, RootInputPermit) {
        (self.chunk, self.permit)
    }
}

/// Host-owned bounded root producer. Driver methods never synchronously
/// hydrate, count, render or wait for consumer acknowledgement. A dedicated
/// finite producer advances the one admitted input/cursor under its quantum.
pub trait RootResultSession: Send + Sync + 'static {
    fn spec(&self) -> &RootResultWriteSpec;
    /// Attribute new factory and sink storage to this original Root.
    fn root_memory(&self) -> Option<&novarocks_memory::MemoryTrackingContext> {
        None
    }
    fn try_acquire_input(&self) -> Result<RootInputAdmission, TaskIoError>;
    fn writable_observable(&self) -> Arc<Observable>;
    /// Before acceptance the caller retains its original slot, including on
    /// rejection or panic. The host validates by borrowing it, then performs
    /// only a pure move into its original protected input owner under its lock.
    /// Once taken, even a later error leaves ownership with that host. None
    /// acknowledges transfer only; it is never an actual-exit observation.
    fn submit_input(&self, input: &mut Option<RootResultInput>) -> Result<(), TaskIoError>;
    /// This requests finish. Only ContextHeld permits a successful root
    /// Task terminal; callers continue observing the producer until then.
    fn finish_input(&self) -> Result<(), TaskIoError>;
    fn producer_state(&self) -> RootProducerState;
    /// Wait until the producer job and the input notification no longer run.
    /// `Ready` includes a job that ended with an error, which its own owner
    /// reports. A failed registration or notification does not end a running
    /// job. Every call must pass the same metadata-only waker.
    fn poll_producer_exit(&self, waker: &std::task::Waker) -> std::task::Poll<()>;
    fn abort(&self, reason: ResultAbort);
}

/// Encodes a Root's rows on the driver that produced them. One Root Sink owns
/// one writer. The host behind it keeps the published segments for readers.
pub trait RootResultWriter: Send {
    /// The executor admitted the driver and runs it. A writer that stops
    /// without this belonged to a preparation that was rolled back.
    fn start(&mut self);
    /// Whether another batch may be taken. Ask only while no batch is held.
    fn gate(&mut self) -> ExecutionResult<RootInputGate>;
    fn accept(&mut self, input: Chunk) -> ExecutionResult<()>;
    /// Run one bounded encoding step, or publish End after `finish`.
    fn advance(&mut self) -> ExecutionResult<RootWriterStep>;
    /// No batch will follow. Later steps publish the last segment and End.
    fn finish(&mut self);
    /// Discard what was not published and tell readers that nothing follows.
    /// Published segments stay readable. Calling it again has no effect.
    fn stop(&mut self);
    /// Notified when retained output drains, reads close or the pool recovers.
    fn writable(&self) -> Arc<Observable>;
}

/// A refusal carries the generation of `writable` read before the decision,
/// so a notification that raced the decision ends the wait at once.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootInputGate {
    Open,
    /// Unacknowledged output is at its watermark.
    Full(u64),
    /// The worker pool restricts this Task's new input.
    Restricted(u64),
    /// Reads are closed. The Task's own stop signal follows.
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootWriterStep {
    /// The held batch has more to encode.
    Progress,
    /// The held batch is encoded and released.
    InputDone,
    /// The next segment waits for `writable`, as in `RootInputGate::Full`.
    Full(u64),
    /// End is published.
    Complete,
    Closed,
}

#[cfg(test)]
mod tests;
