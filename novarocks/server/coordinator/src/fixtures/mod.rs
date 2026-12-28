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

//! Test-only protocol operands and the production execution writer.
mod logical;
pub(crate) use logical::{CoordinatorFixture, drive_until, drive_until_with_original_clock};
pub(crate) mod events;
pub(crate) mod facts;
pub(crate) mod functions;
pub(crate) mod recipe;
pub(crate) mod splits;
pub(crate) mod statement;

pub(crate) mod static_fragments;
