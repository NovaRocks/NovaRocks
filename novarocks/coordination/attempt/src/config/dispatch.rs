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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DispatchLane {
    Ordinary,
    Control,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoordinationBudgets {
    /// Host report storage reservation. Never a grant for dispatch.
    pub control_permits: usize,
    pub status_subscription_error_budget: u32,
}
impl CoordinationBudgets {
    pub const DEFAULT: Self = Self {
        control_permits: 4,
        status_subscription_error_budget: DEFAULT_STATUS_SUBSCRIPTION_ERROR_BUDGET,
    };
}
pub const DEFAULT_STATUS_SUBSCRIPTION_ERROR_BUDGET: u32 = 8;

#[cfg(test)]
mod tests;
