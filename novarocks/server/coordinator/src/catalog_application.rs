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

//! Catalog commands and cross-product wiring.

pub use novarocks_catalog::{CatalogAdmissionObserver, CatalogRuntimeProjection};
pub use novarocks_catalog::{command, iceberg_ref_command, statement, statement_action};
#[cfg(test)]
pub(crate) mod listing;
pub use novarocks_catalog::create_table_ddl;
#[cfg(test)]
mod create_table_tests;
pub(crate) mod drop_action;

pub mod query_bindings;
pub mod query_catalog;
pub mod query_materializer;

pub use novarocks_catalog::resolver;

#[cfg(all(test, novarocks_dev_controls))]
#[path = "catalog_drop_reference_tests.rs"]
mod drop_reference_tests;
