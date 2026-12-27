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

//! Shared physical-plan inputs for checked API tests and private validation tests.

pub mod aggregate;
pub mod borrowed_package;
pub mod constant_fixture;
pub mod constants;
pub mod content_apply;
pub mod frozen_calls;
pub mod mark_join;
pub mod ordered_window;
pub mod ordering;
pub(crate) mod original_call_requests;
pub mod package;
pub mod plan;
pub mod replica;
pub mod router_writer;
pub mod runtime_filter;
pub mod runtime_filter_binding;
pub mod runtime_filter_wait;
pub mod structure;
pub mod unit_fixture;

pub mod call_requests;
