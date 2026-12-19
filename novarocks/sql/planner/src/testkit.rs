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

//! Inputs shared between the analyzer and external compiler contract tests.
use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable, SqlViewDefinition};
use crate::compiler::SqlCatalogSnapshot;

mod aggregate;
pub mod completion;
pub mod selected_preparation;
pub use aggregate::test_exact_aggregate_catalog;

/// Use the same limits as the analyzer's internal entry point.
pub fn test_constant_policy() -> novarocks_constant_types::ConstantValidation {
    crate::constant::test_constant_policy()
}

/// Capability diagnostics must be decided without looking up a table or view.
pub struct NoCatalog;

impl PlannerTableProvider for NoCatalog {
    fn resolve_table_for_analysis(
        &self,
        _: Option<&str>,
        _: &str,
        _: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        panic!("a capability rejection must not require a table lookup")
    }

    fn resolve_view_for_analysis(
        &self,
        _: Option<&str>,
        _: &str,
        _: &str,
    ) -> Result<Option<&SqlViewDefinition>, crate::analyze_error::AnalyzeError> {
        panic!("a capability rejection must not require a view lookup")
    }
}

impl SqlCatalogSnapshot for NoCatalog {
    fn planner_table_provider(&self) -> &dyn PlannerTableProvider {
        self
    }
}

/// Resolve all ordinary tables as missing, keeping the requested table name.
pub struct EmptyCatalog;

impl PlannerTableProvider for EmptyCatalog {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        _database: &str,
        table: &str,
    ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
        let _ = catalog;
        Err(format!("table not found: {table}"))
    }
}

/// Return the diagnostic of a known declaration without an installed implementation.
pub fn unavailable_message(name: &str, arguments: &[novarocks_scalar_types::ValueKind]) -> String {
    use novarocks_functions::{
        FunctionBindingError,
        authoring::{ScalarCallDiagnostic, diagnose_unmatched_scalar},
    };
    let Some(ScalarCallDiagnostic::Binding(
        error @ FunctionBindingError::UnavailableImplementation(_),
    )) = diagnose_unmatched_scalar(name, None, arguments.iter())
    else {
        panic!("expected unavailable declaration for {name}");
    };
    error.to_string()
}
