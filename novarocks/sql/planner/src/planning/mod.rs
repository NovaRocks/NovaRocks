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

//! Typed SQL-owned planning entry points.
//!
//! This module owns construction and planning decisions. Application crates
//! use only the narrowly scoped contracts exposed by its children; they never
//! import the SQL planner implementation.

pub mod catalog;
pub mod dml;
pub mod mv;
pub mod mv_aggregate_layout;
pub(crate) mod mv_persistence;
pub mod query_execution;
pub mod statistics_bounds;

/// Proof of a new binding authored after SQL analysis.
pub(crate) struct BindingAuthority(());

const BINDING_AUTHORITY: crate::binding::PlanBindingAuthority =
    crate::binding::PlanBindingAuthority::Planning(crate::planning::BindingAuthority(()));
