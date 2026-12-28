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

//! Explicit ANALYZE collection and SHOW STATS under the original statement.
pub mod analyze_property_computation;
pub mod collection;
pub mod decoded;

mod computation;
type StatisticsBindings = novarocks_query::preparation::bindings::BindingScope<
    novarocks_catalog::query_bindings::StatementCatalog,
    (),
>;
pub mod command;

pub mod show_stats;

pub mod application;
pub mod attempt_executor;
pub mod publication;
pub mod read;
pub mod service;
