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

//! Pressure invalidates the current scan across all directories. A subsequent
//! scan gets its own cancellation flag and cannot revive earlier work.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use super::store::Directory;

pub(super) struct Recovery {
    // None is terminal. Only transitions take this lock, never inventory I/O.
    current: Mutex<Option<Arc<AtomicBool>>>,
}

impl Recovery {
    pub(super) fn new() -> Self {
        Self {
            current: Mutex::new(Some(Arc::new(AtomicBool::new(true)))),
        }
    }

    pub(super) fn run_if<'a>(
        &self,
        directories: impl IntoIterator<Item = &'a Arc<Directory>>,
        accepted: impl Fn() -> bool,
    ) -> io::Result<()> {
        let flag = self.current.lock().expect("disk recovery").clone();
        let Some(active) = flag else {
            return Ok(());
        };
        let proceed = || active.load(Ordering::Acquire) && accepted();
        let mut failure = None;
        for dir in directories {
            if !proceed() {
                break;
            }
            // A broken directory stays unavailable. Other directories may
            // still finish inventory and accept fills in this same pass.
            if let Err(error) = dir.recover_while(proceed) {
                failure.get_or_insert(error);
            }
            if proceed() {
                dir.reap();
            }
        }
        failure.map_or(Ok(()), Err)
    }

    pub(super) fn suspend(&self, directories: &[Arc<Directory>], stop: bool) {
        let mut current = self.current.lock().expect("disk recovery");
        let Some(active) = current.take() else {
            return;
        };
        active.store(false, Ordering::Release);
        for dir in directories {
            if stop {
                dir.stop();
            } else {
                dir.shrink();
            }
        }
        if !stop {
            *current = Some(Arc::new(AtomicBool::new(true)));
        }
    }
}
