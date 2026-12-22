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
// Design: ADR-0369 (docs/adr/ADR-0369-run-each-logical-execution-with-one-writer.md)
// Design: ADR-0161 (docs/adr/ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md)

pub(crate) mod activation;
pub(crate) mod blocking_io;
pub(crate) mod clock;
pub(crate) mod closing;
pub(crate) mod completion;
pub(crate) mod creation;
pub(crate) mod diagnostics;
pub(crate) mod error;
pub(crate) mod filters;
pub(crate) mod graph;
pub(crate) mod intent;
pub(crate) mod manifest_projection;
pub(crate) mod members;
pub(crate) mod operation;
pub(crate) mod profile_diagnostics;
pub(crate) mod protocol_facts;
pub(crate) mod publish;
pub(crate) mod pump_health;
pub(crate) mod send;
pub(crate) mod sources;
pub(crate) mod split;
pub(crate) mod statement;
pub(crate) mod subscription;

#[cfg(test)]
pub(crate) mod tests;
