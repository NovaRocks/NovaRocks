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

//! Trino direct client protocol. Query semantics remain application-owned.
mod error_mapping;
mod server;
mod settings;
mod update_type;
pub use request::QueryTextLimit;
pub use server::TrinoService;
pub use settings::TrinoServiceSettings;

mod body;
mod columns;
pub use columns::{described_type_name, described_type_name_bytes};
mod delivery;
pub use delivery::{InterruptResultRequest, ResultRequest};
mod driver;
mod entry;
mod envelope;
mod paging;
mod prepared;
mod query_detail;
mod registry;
mod request;
mod routes;
mod settlement;
mod transport;

mod observation;
pub use observation::TrinoProtocolObservation;

#[cfg(test)]
mod fixtures;

mod diagnostics;

mod json_bytes;

#[cfg(novarocks_dev_controls)]
pub mod testkit;
