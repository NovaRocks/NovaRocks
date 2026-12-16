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

//! Shared numerical request projections and borrowed compile-work copying.
//! These source models provide no allocator, live-byte, CPU or MEM grant.
//! Admission and truthful retained-source invoices belong to each caller.

// Design: ADR-0338 (docs/adr/ADR-0338-base-resource-limits-on-public-inputs.md)
pub mod arrow_metadata;
pub mod btree;
#[cfg(test)]
mod bytes_profile;
pub mod copy;
pub mod hashmap;
pub mod layout;
pub mod metadata_request;
pub mod profile;
pub mod type_validation;
pub mod vec;

pub mod metadata_materialization;

pub mod arrow_union;

pub mod type_representation;
