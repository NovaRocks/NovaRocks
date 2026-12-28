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

//! Quota arithmetic for one configured group. The scheduler owns elapsed
//! time and propagates each statement delta to every group on its path.

/// Limits in the file manager's validated units. By default neither resource
/// limits admission. Each enabled resource has its own recovery rate.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct QuotaSettings {
    pub(crate) cpu: Option<CpuQuota>,
    pub(crate) scan: Option<ScanQuota>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CpuQuota {
    pub soft_ms: u64,
    pub hard_ms: u64,
    pub per_second: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ScanQuota {
    pub hard_bytes: u64,
    pub per_second: i64,
}

impl QuotaSettings {
    #[must_use]
    pub fn with_cpu(mut self, soft_ms: Option<u64>, hard_ms: u64, period_ms: u64) -> Self {
        self.cpu = Some(CpuQuota {
            soft_ms: soft_ms.unwrap_or(hard_ms),
            hard_ms,
            per_second: recovery_rate(hard_ms, period_ms),
        });
        self
    }

    #[must_use]
    pub fn with_scan(mut self, hard_bytes: u64, period_ms: u64) -> Self {
        self.scan = Some(ScanQuota {
            hard_bytes,
            per_second: recovery_rate(hard_bytes, period_ms),
        });
        self
    }
}

fn recovery_rate(limit: u64, period_ms: u64) -> i64 {
    // Like Java's double-to-long conversion, this cast truncates, saturates
    // positive infinity and maps 0/0 to zero. f64::min would discard NaN.
    let rate = 1000.0 * limit as f64 / period_ms as f64;
    (rate as i64).max(1)
}

/// Outstanding usage can exceed either hard limit. It never accrues credit.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct GroupUsage {
    pub cpu_ms: i64,
    pub physical_bytes: i64,
}

impl GroupUsage {
    pub fn add(&mut self, cpu_ms: u64, physical_bytes: u64) {
        self.cpu_ms = self.cpu_ms.saturating_add_unsigned(cpu_ms);
        self.physical_bytes = self.physical_bytes.saturating_add_unsigned(physical_bytes);
    }

    pub fn is_zero(self) -> bool {
        self.cpu_ms == 0 && self.physical_bytes == 0
    }

    pub fn recover(&mut self, settings: QuotaSettings, seconds: u64) {
        if seconds == 0 {
            return;
        }
        let seconds = i64::try_from(seconds).unwrap_or(i64::MAX);
        let remaining =
            |used: i64, rate: i64| used.saturating_sub(rate.saturating_mul(seconds)).max(0);
        self.cpu_ms = settings
            .cpu
            .map_or(0, |cpu| remaining(self.cpu_ms, cpu.per_second));
        self.physical_bytes = settings
            .scan
            .map_or(0, |scan| remaining(self.physical_bytes, scan.per_second));
    }

    pub fn restrictions(
        self,
        settings: QuotaSettings,
        hard_concurrency: u32,
        running: u32,
    ) -> Restrictions {
        let used_ms = self.cpu_ms as u64;
        let cpu_blocked = settings.cpu.is_some_and(|cpu| used_ms >= cpu.hard_ms);
        let scan_blocked = settings
            .scan
            .is_some_and(|scan| self.physical_bytes as u64 >= scan.hard_bytes);
        let mut effective_concurrency = hard_concurrency;
        if let Some(cpu) = settings.cpu
            && !cpu_blocked
            && !scan_blocked
            && used_ms >= cpu.soft_ms
        {
            let penalty = (used_ms - cpu.soft_ms) as f64 / (cpu.hard_ms - cpu.soft_ms) as f64;
            let reduced = (f64::from(hard_concurrency) * (1.0 - penalty)).floor() as i64;
            // Trino 484 applies the lower bound even when the configured
            // concurrency is zero and the signed upper bound is -1.
            effective_concurrency = reduced.min(i64::from(hard_concurrency) - 1).max(1) as u32;
        }
        Restrictions {
            hard_concurrency,
            effective_concurrency,
            cpu_blocked,
            scan_blocked,
            concurrency_full: running >= effective_concurrency,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Restrictions {
    pub hard_concurrency: u32,
    pub effective_concurrency: u32,
    pub cpu_blocked: bool,
    pub scan_blocked: bool,
    pub concurrency_full: bool,
}

impl Restrictions {
    pub fn can_run(self) -> bool {
        !(self.cpu_blocked || self.scan_blocked || self.concurrency_full)
    }
}

#[cfg(test)]
mod tests;
