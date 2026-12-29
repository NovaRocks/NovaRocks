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

//! Table writes, from the original write session through publication.
pub mod consumer;
pub mod write_result;
pub mod write_session;

pub mod actions;
pub mod attempt;
pub mod backend;
pub mod compiler;
pub mod data_mutation;
pub mod dml;
pub mod dml_publication;
pub mod execution;
pub mod kernel;
mod observability;
mod package_writes;
pub mod planning;
pub mod protection;
pub mod selection;
pub mod statement_publication;
pub mod target_facts;
pub mod write_target;

#[cfg(test)]
mod test_functions;

pub mod rewrite;

pub mod table_procedure;

pub mod explain_delete;
mod explain_insert;

pub mod description;

pub mod statements;
