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

//! Read-only Apache Paimon connector with managed filesystem metadata.

pub const CONNECTOR_NAME: &str = "paimon";

pub mod access;
mod catalog;
pub mod domain;
mod file_io;
mod history;
pub mod hms;
mod options;
mod pages;
mod pushdown;
mod read;
mod read_compiler;
mod system_read;
pub use read::read_io_geometry;
pub use read_compiler::ReadCompiler;
mod read_layout;
mod recipe;
pub mod resources;
pub mod restore;
pub mod role_binding;
pub mod schema;
mod sdk;
pub mod split_source;
pub mod wire;
