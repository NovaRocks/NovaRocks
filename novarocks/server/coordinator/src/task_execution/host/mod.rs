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

pub(crate) mod adapter;
pub(crate) mod observations;
pub(crate) mod startup;
pub(crate) mod subscriptions;

pub(crate) mod publication;
pub(crate) mod pumps;

pub(crate) mod auxiliary;
pub(crate) mod custody;
pub(crate) mod failure_lifecycle;
pub(crate) mod failure_publication;
pub(crate) mod failure_residual;
pub(crate) mod failure_supervisor;
pub(crate) mod funding;
pub(crate) mod geometry;
pub(crate) mod install;

pub(crate) mod transport;

/// A paid pass resumes across turns. A new mark arriving during a pass
/// survives until the next pass, since it may concern an earlier position.
#[derive(Default)]
struct RetirementScan {
    remaining: usize,
    requested: bool,
}

impl RetirementScan {
    fn request(&mut self) {
        self.requested = true;
    }

    fn take_visits(&mut self, inventory: usize, budget: usize) -> usize {
        if self.remaining == 0 && std::mem::take(&mut self.requested) {
            self.remaining = inventory;
        }
        let visits = self.remaining.min(budget);
        self.remaining -= visits;
        visits
    }

    fn continue_visit(&mut self) {
        self.remaining += 1;
    }

    fn has_work(&self, inventory: usize) -> bool {
        self.remaining != 0 || self.requested && inventory != 0
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
use super::tests::chain_queues;

pub(crate) mod port;
