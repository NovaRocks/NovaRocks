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

use std::{cell::Cell, ptr::NonNull};

/// An inline link in an already admitted record. Once its last live handle
/// relinquishes the record, the same thread may schedule its future steps.
pub(crate) struct ReleaseLink {
    next: Option<NonNull<Self>>,
    advance: unsafe fn(NonNull<Self>),
}

// SAFETY: the queue link has no shared mutation API. Sending an owned record
// across threads is safe, and linking is allowed only after exclusive handoff.
unsafe impl Send for ReleaseLink {}
// SAFETY: shared references cannot read or write the link after handoff.
unsafe impl Sync for ReleaseLink {}

impl ReleaseLink {
    pub(crate) const fn new(advance: unsafe fn(NonNull<Self>)) -> Self {
        Self {
            next: None,
            advance,
        }
    }
}

/// One stage takes one owned field before invoking its potentially panicking
/// destructor. Release stages leave no owned fields when they report completion.
pub(crate) trait CustodyRelease {
    /// Inspect only the local stage state, without invoking a destructor.
    fn is_released(&self) -> bool;
    fn release_one(&mut self);
}

/// An original value whose destructor has a single release stage.
pub(crate) struct DropValue<T>(Option<T>);

impl<T> DropValue<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(Some(value))
    }

    pub(crate) fn get(&self) -> &T {
        self.0.as_ref().expect("live custody still holds its value")
    }
}

impl<T> CustodyRelease for DropValue<T> {
    fn is_released(&self) -> bool {
        self.0.is_none()
    }

    fn release_one(&mut self) {
        drop(self.0.take());
    }
}

struct PendingRelease {
    head: Cell<Option<NonNull<ReleaseLink>>>,
    active: Cell<bool>,
}

thread_local! {
    // Neither TLS cell owns a destructor. The outer submitter keeps the
    // active list on the original thread, including while TLS values exit.
    static PENDING: PendingRelease = const {
        PendingRelease {
            head: Cell::new(None),
            active: Cell::new(false),
        }
    };
}

impl PendingRelease {
    unsafe fn push(&self, link: NonNull<ReleaseLink>) {
        // SAFETY: only the exclusive release owner can link a detached node.
        unsafe { (*link.as_ptr()).next = self.head.replace(Some(link)) };
    }

    fn drain(&self) {
        while let Some(link) = self.head.get() {
            // SAFETY: the list owns all queued release records. Detach this
            // link before advancing it, which may safely queue it again.
            let advance = unsafe {
                let node = link.as_ptr();
                self.head.set((*node).next.take());
                (*node).advance
            };
            // SAFETY: the producer initialized this callback for this exact
            // record and transferred exclusive release responsibility.
            unsafe { advance(link) };
        }
    }
}

struct ActiveRelease<'a>(&'a PendingRelease);

impl Drop for ActiveRelease<'_> {
    fn drop(&mut self) {
        struct Deactivate<'a>(&'a Cell<bool>);
        impl Drop for Deactivate<'_> {
            fn drop(&mut self) {
                self.0.set(false);
            }
        }

        let _deactivate = Deactivate(&self.0.active);
        // A callback registers its remaining stages before calling a foreign
        // destructor. If it panics, the same stack drains before unwinding.
        self.0.drain();
    }
}

/// Submit one detached original record. A nested submit only links it. The
/// outer submitter drains synchronously before returning to its caller.
///
/// # Safety
///
/// The caller transfers exclusive ownership of a live, unlinked record. Its
/// callback must either requeue the same record or dispose of it.
pub(crate) unsafe fn submit(link: NonNull<ReleaseLink>) {
    PENDING.with(|pending| {
        // SAFETY: submit's caller transfers the detached record to this list.
        unsafe { pending.push(link) };
        if pending.active.replace(true) {
            return;
        }
        let _active = ActiveRelease(pending);
        pending.drain();
    });
}

/// Requeue the current record before releasing one child. Any child enqueued
/// by that Drop is processed ahead of the parent's next stage.
///
/// # Safety
///
/// Only the current release callback may requeue its detached record, once
/// per callback. It must stop using the record before giving up control.
pub(crate) unsafe fn resume(link: NonNull<ReleaseLink>) {
    PENDING.with(|pending| {
        debug_assert!(pending.active.get());
        // SAFETY: the active callback still has exclusive release ownership.
        unsafe { pending.push(link) };
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::RefCell, panic::AssertUnwindSafe, rc::Rc};

    #[repr(C)]
    struct Record {
        link: ReleaseLink,
        child: Option<Box<Self>>,
        ordinal: usize,
        releases: Rc<RefCell<Vec<usize>>>,
        panic_after_child: bool,
    }

    impl Record {
        fn new(
            child: Option<Box<Self>>,
            ordinal: usize,
            releases: Rc<RefCell<Vec<usize>>>,
            panic_after_child: bool,
        ) -> Box<Self> {
            Box::new(Self {
                link: ReleaseLink::new(Self::advance),
                child,
                ordinal,
                releases,
                panic_after_child,
            })
        }

        fn release(record: Box<Self>) {
            let pointer = Box::into_raw(record).cast::<ReleaseLink>();
            // SAFETY: repr(C) makes the link the first field of this nonnull
            // Box. The queue takes that exact record and its callback.
            unsafe { submit(NonNull::new_unchecked(pointer)) };
        }

        unsafe fn advance(link: NonNull<ReleaseLink>) {
            let pointer = link.cast::<Self>().as_ptr();
            // SAFETY: the active callback has sole access to the Box record.
            let (child, panic_after_child) =
                unsafe { ((*pointer).child.take(), (*pointer).panic_after_child) };
            if let Some(child) = child {
                // SAFETY: this callback owns its unlinked record and
                // registers the parent before submitting the actual child.
                unsafe { resume(link) };
                Self::release(child);
                assert!(!panic_after_child, "release callback fixture panic");
            } else {
                // SAFETY: the final detached stage restores its original Box.
                let record = unsafe { Box::from_raw(pointer) };
                record.releases.borrow_mut().push(record.ordinal);
            }
        }
    }

    #[test]
    fn deep_releases_finish_children_before_parents_on_the_original_stack() {
        const DEPTH: usize = 16_384;
        std::thread::Builder::new()
            .stack_size(128 * 1024)
            .spawn(|| {
                let releases = Rc::new(RefCell::new(Vec::with_capacity(DEPTH)));
                let mut root = None;
                for ordinal in (0..DEPTH).rev() {
                    root = Some(Record::new(root, ordinal, releases.clone(), false));
                }
                Record::release(root.unwrap());
                assert!(releases.borrow().iter().copied().eq((0..DEPTH).rev()));
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn unwind_drains_queued_originals_and_allows_the_next_release() {
        let releases = Rc::new(RefCell::new(Vec::with_capacity(3)));
        let child = Record::new(None, 0, releases.clone(), false);
        let root = Record::new(Some(child), 1, releases.clone(), true);
        assert!(std::panic::catch_unwind(AssertUnwindSafe(|| Record::release(root))).is_err());
        assert_eq!(releases.borrow().as_slice(), [0, 1]);
        Record::release(Record::new(None, 2, releases.clone(), false));
        assert_eq!(releases.borrow().as_slice(), [0, 1, 2]);
    }
}
