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

//! Frozen Task graphs, Backend intents and jobs for one logical execution.
//!
//! The writer in `crate::coordination` drives both protocol cores and orders
//! their effects. Jobs here perform I/O and return facts to that writer.
//! The enclosing supervisor retains the original joins and node cleanup
//! requests so it can finish outstanding work if the writer fails.
//!
// Design: ADR-0370 (docs/adr/ADR-0370-run-each-logical-execution-with-one-writer.md)
// Design: ADR-0161 (docs/adr/ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md)

pub(crate) mod activation;
pub(crate) mod blocking_io;
pub(crate) mod clock;
pub(crate) mod creation;
#[cfg(test)]
pub(crate) mod diagnostics;
#[cfg(test)]
mod error;
pub(crate) mod filters;
pub(crate) mod manifest_projection;
pub(crate) use novarocks_coordination::diagnostics::profile as profile_diagnostics;
pub(crate) mod publish;
#[cfg(test)]
pub(crate) mod send;
#[cfg(test)]
mod sources;
#[cfg(test)]
pub(crate) mod statement;
pub(crate) mod statement_plan;
#[cfg(test)]
mod subscription;

#[cfg(test)]
pub(crate) mod tests;
