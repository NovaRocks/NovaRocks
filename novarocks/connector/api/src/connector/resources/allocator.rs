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

//! Fallible container allocations charged to the original Task.

use super::{ConnectorError, ConnectorErrorKind, ConnectorExecutionResources};
use allocator_api2::alloc::{AllocError, Allocator, Global};
use std::alloc::Layout;
use std::cell::Cell;
use std::ptr::NonNull;

#[derive(Clone)]
pub struct ConnectorAllocator(ConnectorExecutionResources);

// Allocator can only return AllocError. Carry the first original failure
// through one synchronous reserve, restoring any enclosing operation on unwind.
struct Scope {
    ledger: *const (),
    error: Option<ConnectorError>,
}
thread_local! {
    static CURRENT: Cell<Option<Scope>> = const { Cell::new(None) };
}
struct Restore(Option<Scope>);
impl Drop for Restore {
    fn drop(&mut self) {
        CURRENT.set(self.0.take());
    }
}

impl ConnectorAllocator {
    pub fn new(resources: ConnectorExecutionResources) -> Self {
        Self(resources)
    }

    fn owner(&self) -> *const () {
        std::sync::Arc::as_ptr(&self.0.ledger).cast()
    }

    pub fn reserve<E>(
        &self,
        step: impl FnOnce() -> Result<(), E>,
        container_error: impl FnOnce(E) -> ConnectorError,
    ) -> Result<(), ConnectorError> {
        let _restore = Restore(CURRENT.replace(Some(Scope {
            ledger: self.owner(),
            error: None,
        })));
        step().map_err(|error| {
            CURRENT
                .take()
                .and_then(|s| s.error)
                .unwrap_or_else(|| container_error(error))
        })
    }

    fn try_allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, ConnectorError> {
        let mut block = None;
        let admission = self.0.ledger.allocate_required(layout, &mut || {
            assert!(block.is_none());
            block = Global.allocate(layout).ok();
            block.is_some()
        });
        let Some(block) = block else {
            admission?;
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "underlying connector allocation failed",
            ));
        };
        if let Err(error) = admission {
            // SAFETY: the new allocation was never returned to the caller.
            unsafe { self.deallocate(block.cast(), layout) };
            return Err(error);
        }
        Ok(block)
    }
}

// SAFETY: storage comes exclusively from Global. Clones retain the same
// ledger and can return any live block to its original allocator.
unsafe impl Allocator for ConnectorAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        self.try_allocate(layout).map_err(|error| {
            if let Some(mut scope) = CURRENT.take() {
                if scope.ledger == self.owner() && scope.error.is_none() {
                    scope.error = Some(error);
                }
                CURRENT.set(Some(scope));
            }
            AllocError
        })
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        let mut block = Some(ptr);
        // SAFETY: caller returns the one live Global allocation with its layout.
        unsafe {
            self.0.ledger.release_required(layout, &mut || {
                Global.deallocate(block.take().expect("single block release"), layout)
            });
        }
    }
}
