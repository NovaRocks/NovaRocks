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

use std::sync::{Arc, Mutex};

use crate::query_execution::lifecycle_diagnostics::{
    QueryLifecycleConvergenceReader, QueryLifecycleConvergenceSnapshot,
};

/// Preserves the debug route shape while the management listener starts before
/// the coordinator exists. Installing the real reader is one-way.
#[derive(Default)]
pub(crate) struct LateBoundQueryLifecycleConvergenceReader {
    reader: Mutex<Option<Arc<dyn QueryLifecycleConvergenceReader>>>,
}

impl LateBoundQueryLifecycleConvergenceReader {
    pub(crate) fn install(
        &self,
        reader: Arc<dyn QueryLifecycleConvergenceReader>,
    ) -> Result<(), String> {
        let mut slot = self
            .reader
            .lock()
            .expect("late-bound convergence reader lock poisoned");
        if slot.is_some() {
            return Err(
                "coordinator lifecycle convergence reader is already installed".to_string(),
            );
        }
        *slot = Some(reader);
        Ok(())
    }
}

impl QueryLifecycleConvergenceReader for LateBoundQueryLifecycleConvergenceReader {
    fn latest_convergence_snapshot(&self) -> Option<QueryLifecycleConvergenceSnapshot> {
        self.reader
            .lock()
            .expect("late-bound convergence reader lock poisoned")
            .as_ref()
            .and_then(|reader| reader.latest_convergence_snapshot())
    }
}
