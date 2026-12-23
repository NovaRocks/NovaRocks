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

//! Readiness is cancellable. Once the local check wins, submission can no
//! longer be ruled out by a withdrawal, even if its callback has not run.

use std::sync::Mutex;
use tokio::sync::Notify;

#[derive(Default, PartialEq)]
enum Phase {
    #[default]
    Waiting,
    Started,
    Withdrawn,
}

#[derive(Default)]
pub(super) struct SendGate {
    phase: Mutex<Phase>,
    cancelled: Notify,
}

impl SendGate {
    pub(super) fn withdraw(&self) -> bool {
        let mut phase = self.phase.lock().unwrap();
        if *phase == Phase::Started {
            return false;
        }
        *phase = Phase::Withdrawn;
        drop(phase);
        self.cancelled.notify_one();
        true
    }

    pub(super) fn withdrawn(&self) -> bool {
        *self.phase.lock().unwrap() == Phase::Withdrawn
    }

    pub(super) async fn wait<T>(&self, ready: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            () = self.cancelled.notified() => None,
            result = ready => {
                let mut phase = self.phase.lock().unwrap();
                if *phase == Phase::Withdrawn { return None; }
                *phase = Phase::Started;
                Some(result)
            }
        }
    }
}
