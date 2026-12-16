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

//! Observe the original work without keeping it alive.
use super::*;

pub struct WorkRetirementObserver {
    inner: Weak<Inner>,
    cancellation: Weak<crate::cancellation::Cancellation>,
}
impl WorkOwner {
    pub fn retirement_observer(&self) -> Result<WorkRetirementObserver, WorkError> {
        let scope = self.scope.as_ref().ok_or(WorkError::Released)?;
        let state = scope.inner.state.lock().unwrap();
        let node = state.nodes.get(&scope.id).ok_or(WorkError::Released)?;
        Ok(WorkRetirementObserver {
            inner: Arc::downgrade(&scope.inner),
            cancellation: Arc::downgrade(state.cancellations.cell(node.cancellation)),
        })
    }
}
impl WorkRetirementObserver {
    pub fn is_reclaimed(&self) -> Result<bool, WorkError> {
        let _authority = self.inner.upgrade().ok_or(WorkError::Released)?;
        Ok(self.cancellation.strong_count() == 0)
    }
}

#[cfg(test)]
mod tests;
