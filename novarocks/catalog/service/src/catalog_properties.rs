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

//! CREATE CATALOG property computation on the original supervised planning CPU.

use novarocks_query::preparation::property_cpu_context::PropertyCpuContext;
use novarocks_query::{
    session_error::QueryServiceError, sql::property_evaluation::prepare_trino_create_catalog,
};
use novarocks_sql::semantic::command::CatalogCreateCommand;
use novarocks_sql_parser::ast::TrinoCreateCatalog;
use std::sync::Arc;

pub struct CatalogPropertyCpuInput {
    pub source: Arc<str>,
    pub statement: TrinoCreateCatalog,
    pub context: PropertyCpuContext,
}
impl CatalogPropertyCpuInput {
    pub fn run(self) -> Result<CatalogCreateCommand, QueryServiceError> {
        let mut port = self.context.constant_port();
        prepare_trino_create_catalog(
            &self.source,
            &self.statement,
            &mut port,
            &self.context.control,
        )
    }
}
