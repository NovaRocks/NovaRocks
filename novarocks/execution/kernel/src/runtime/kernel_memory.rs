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

//! Task-owned funding capability and one synchronous Ready continuation.
//! Exchange callers provide the complete coexistence peak for the funded
//! operation. The actual backing can outlive its synchronous writer.
use novarocks_memory::{
    CapacityError, MemoryScope, PooledFundingDomain, PooledFundingError, PrepaidMemoryError,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// The writer can start only once the pool grants the complete backing.
#[derive(Debug)]
pub enum KernelMemoryAdmission {
    Granted(ReadyKernelMemory),
    PoolPending,
    PooledRefused(PooledFundingError),
    Refused(CapacityError),
}

/// The caller supplies the original Task and names the backing consumer.
pub(crate) fn request_pooled_operation(
    scope: &MemoryScope,
    consumer: &'static str,
    actual_peak: usize,
) -> KernelMemoryAdmission {
    let Ok(bytes) = u64::try_from(actual_peak) else {
        return KernelMemoryAdmission::Refused(CapacityError::Invalid {
            detail: "complete kernel operation backing exceeds funding width",
        });
    };
    match PooledFundingDomain::open(scope, consumer, bytes) {
        Ok(domain) => KernelMemoryAdmission::Granted(ReadyKernelMemory {
            domain,
            prepaid_bytes: bytes,
            sealed: AtomicBool::new(false),
        }),
        Err(PooledFundingError::Credit(PrepaidMemoryError::PoolFull)) => {
            KernelMemoryAdmission::PoolPending
        }
        Err(error) => KernelMemoryAdmission::PooledRefused(error),
    }
}

fn invalid_pooled_backing(cause: PooledFundingError) -> CapacityError {
    let detail = match cause {
        PooledFundingError::UnfundedBacking { .. } => {
            "physical kernel backing exceeded its prepaid peak"
        }
        PooledFundingError::Coverage(_) => "prepaid kernel attribution is unavailable",
        PooledFundingError::Closed => "prepaid kernel backing is closed",
        PooledFundingError::WriterActive => "prepaid kernel backing has an active writer",
        PooledFundingError::Credit(_) => "prepared kernel backing lost its prepaid rights",
    };
    CapacityError::Invalid { detail }
}

#[derive(Debug)]
pub struct ReadyKernelMemory {
    domain: PooledFundingDomain,
    prepaid_bytes: u64,
    sealed: AtomicBool,
}

/// Retains the original funding until the last actual backing exits.
pub(crate) struct KernelBackingSettlement(PooledFundingDomain);

impl novarocks_type_contract::ValueTypeStorageHold for KernelBackingSettlement {}

impl Drop for KernelBackingSettlement {
    fn drop(&mut self) {
        novarocks_memory::attribution::binding::flush_current();
        self.0.trim_idle();
    }
}

impl ReadyKernelMemory {
    /// Retained backing can settle its original funding on a later owner
    /// boundary, after the synchronous writer has stopped.
    pub(crate) fn backing_settlement(&self) -> KernelBackingSettlement {
        KernelBackingSettlement(self.domain.clone())
    }

    pub(crate) fn backing_storage(&self) -> novarocks_type_contract::ValueTypeStorageLifetime {
        novarocks_type_contract::ValueTypeStorageLifetime::held(Arc::new(self.backing_settlement()))
    }

    /// Bind and redeem the original prepayment for one synchronous writer.
    pub fn run<T>(&self, body: impl FnOnce() -> T) -> Result<T, CapacityError> {
        let turn = self
            .domain
            .prepay(self.prepaid_bytes)
            .map_err(invalid_pooled_backing)?;
        let result = turn.run(body).map_err(invalid_pooled_backing);
        drop(turn);
        self.domain.seal().map_err(invalid_pooled_backing)?;
        self.sealed.store(true, Ordering::Release);
        result
    }
}

impl Drop for ReadyKernelMemory {
    fn drop(&mut self) {
        if !*self.sealed.get_mut() {
            // An unused or unwound writer returns its idle payment. The
            // domain retains real backing until the last physical owner exits.
            let _ = self.domain.seal();
        }
    }
}

#[cfg(test)]
mod tests;
