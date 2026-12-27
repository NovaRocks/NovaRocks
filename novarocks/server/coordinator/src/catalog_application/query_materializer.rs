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

pub use novarocks_catalog::query_materializer::*;
pub type CatalogServiceMaterializer<'a> =
    novarocks_catalog::query_materializer::CatalogServiceMaterializer<
        'a,
        crate::mv::bindings::MvBindings,
    >;

#[cfg(test)]
mod system_tests;
#[cfg(test)]
pub(super) use novarocks_catalog::test_support::catalog_admissions;
#[cfg(test)]
use {
    crate::catalog_application::{
        query_bindings::QueryTableBindingStore, query_catalog::QueryCatalogService,
    },
    novarocks_query::preparation::bindings::{CatalogResolutionResult, QueryTableBinding},
    novarocks_sql::binding::SqlTableBindingId,
    std::sync::Arc,
};
