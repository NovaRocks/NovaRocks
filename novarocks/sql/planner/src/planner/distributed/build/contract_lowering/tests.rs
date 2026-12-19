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

//! Exercise planner-private nodes, source bindings and unpublished drafts before contract publication.

mod aggregate;
mod aggregate_binding;
mod assertions;
mod change_stream;
mod connector;
mod constant_limit_category;
mod control;
mod conversion;
mod cte_multicast;
mod exchange;
mod fixtures;
mod join_distribution;
mod literals;
mod logical_projection;
mod mv_rewrite;
mod ordering;
mod outer_join;
mod projection;
mod relational;
mod result_layout;
mod runtime_filter;
pub(in crate::planner::distributed::build) mod scalar;
mod set_operations;
mod values;
pub(in crate::planner::distributed::build) mod window_table;
mod writer;
mod writer_sources;
pub(in crate::planner::distributed::build) mod writer_state;
