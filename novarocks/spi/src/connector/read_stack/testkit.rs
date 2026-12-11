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

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::Instant;

use super::{ConnectorTurn, ConnectorTurnPort};

#[derive(Default)]
struct TurnPort {
    end: Mutex<Option<Instant>>,
    yields: AtomicU64,
}

impl ConnectorTurnPort for TurnPort {
    fn is_elapsed(&self) -> bool {
        self.end
            .lock()
            .unwrap()
            .is_some_and(|end| Instant::now() >= end)
    }

    fn try_yield(&self, already_elapsed: bool) -> bool {
        if already_elapsed || self.is_elapsed() {
            self.yields.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }
}

#[derive(Clone)]
pub struct ConnectorTurnTestControl(Arc<TurnPort>);

impl ConnectorTurnTestControl {
    pub fn new() -> (Self, ConnectorTurn) {
        let port = Arc::new(TurnPort::default());
        (Self(port.clone()), ConnectorTurn::new(port))
    }

    pub fn begin(&mut self, end: Instant) {
        *self.0.end.lock().unwrap() = Some(end);
    }

    pub fn observation(&self) -> Self {
        self.clone()
    }

    pub fn yields(&self) -> u64 {
        self.0.yields.load(Ordering::Relaxed)
    }
}
