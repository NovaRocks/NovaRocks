// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Notification ownership leaves both locks before executing or dropping a waker.
use std::task::Waker;
#[derive(Default)]
pub(super) struct Notifications {
    pub wake: Vec<Waker>,
    #[cfg(any(test, novarocks_dev_controls))]
    pub quotas: Vec<(super::tree::observation::Observer, super::QuotaEvent)>,
    #[cfg(any(test, novarocks_dev_controls))]
    pub memory: Vec<(super::tree::observation::MemoryObserver, super::MemoryEvent)>,
}

impl Notifications {
    pub fn deliver(self, dispatch: &dyn Fn(Waker)) {
        #[cfg(any(test, novarocks_dev_controls))]
        for (report, event) in self.memory {
            report(&event);
        }
        for waiter in self.wake {
            dispatch(waiter);
        }
        #[cfg(any(test, novarocks_dev_controls))]
        for (observer, event) in self.quotas {
            if let Some(report) = observer.get() {
                report(&event);
            }
        }
    }
}
