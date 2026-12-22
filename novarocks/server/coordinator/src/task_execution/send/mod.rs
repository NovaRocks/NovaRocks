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

//! Binding and dispatch of backend operations.

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "The execution writer will install these jobs at the production switch."
    )
)]

mod gate;
mod header;
pub(crate) mod job;
mod payloads;
pub(super) mod plan;
pub(crate) mod report;
mod settlement;

pub(crate) use header::{AttemptCreationHeaderMaterial, CreationHeaderMaterialPreparation};
pub(crate) use payloads::SendPayloads;
pub(crate) use plan::{FrozenSendRequests, PreparedSendBatch, SendBindingError};

#[cfg(test)]
pub(crate) mod tests;
