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

//! The core tracks exact dispatch history and accepted observation watermarks.

use super::*;
use fixtures::*;
mod fixtures;
mod node_execution;
mod observation;
mod tasks;

fn converge(core: &mut Core, mode: Mode) {
    core.command(novarocks_coordination_types::LogicalToAttempt {
        activation: core.activation,
        body: Command::BeginConvergence {
            mode,
            remote_deadline: core.now.saturating_add(core.budget),
            computation_ready: None,
            retain_diagnostics: false,
        },
    })
    .unwrap();
}
