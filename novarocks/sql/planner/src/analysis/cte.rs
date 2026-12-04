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

//! CTE (Common Table Expression) metadata types.
//!
//! The registry stores the analyzed CTE definitions and private recursion
//! inputs. The analyzer owns lexical visibility.

use super::{AnalyzedOutputField as OutputColumn, ResolvedQuery};
use crate::analyze_error::AnalyzeError;
use novarocks_sql_parser::Span;
use novarocks_type_contract::CompileControlError;
use std::sync::Arc;

/// Unique identifier for a CTE within a query.
pub(crate) use crate::common::CteId;

/// The planner turns named entries into regular CTE producers. A private
/// prior-round entry carries the independently evaluated input at one use.
#[derive(Clone, Debug, Default)]
pub(crate) struct CTERegistry {
    pub entries: Vec<Arc<CTEEntry>>,
    recursive_references: Vec<RecursiveReferences>,
}

/// The visible name still participates in normal lexical CTE resolution.
/// Each recursive self-reference can designate its own producer within that scope.
#[derive(Clone, Debug)]
pub(crate) struct RecursiveReferences {
    pub visible: CteId,
    pub producers: Arc<[(RecursiveReferenceSite, CteId)]>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RecursiveReferenceSite {
    address: usize,
    span: Span,
}

impl RecursiveReferenceSite {
    pub fn new(table: &novarocks_sql_parser::ast::Table) -> Self {
        Self {
            address: std::ptr::from_ref(table).addr(),
            span: table.span,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CteDefinitionKind {
    Named,
    IndependentRecursiveInput,
    RepeatableRecursiveInput,
}

impl CTERegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a CTE and return its ID.
    pub fn register(
        &mut self,
        name: String,
        resolved_query: ResolvedQuery,
        output_columns: Vec<OutputColumn>,
    ) -> Result<CteId, AnalyzeError> {
        self.register_definition(
            name,
            resolved_query,
            output_columns,
            CteDefinitionKind::Named,
        )
    }

    pub fn register_recursive_input(
        &mut self,
        resolved_query: ResolvedQuery,
        output_columns: Vec<OutputColumn>,
        kind: CteDefinitionKind,
    ) -> Result<CteId, AnalyzeError> {
        debug_assert_ne!(kind, CteDefinitionKind::Named);
        self.register_definition(String::new(), resolved_query, output_columns, kind)
    }

    fn register_definition(
        &mut self,
        name: String,
        resolved_query: ResolvedQuery,
        output_columns: Vec<OutputColumn>,
        kind: CteDefinitionKind,
    ) -> Result<CteId, AnalyzeError> {
        let exhausted = |_| AnalyzeError::control(CompileControlError::ResourceExhausted);
        let id = CteId::try_from(self.entries.len()).map_err(exhausted)?;
        self.entries
            .try_reserve(1)
            .map_err(|_| AnalyzeError::control(CompileControlError::ResourceExhausted))?;
        self.entries.push(Arc::new(CTEEntry {
            id,
            name,
            resolved_query,
            output_columns,
            kind,
        }));
        Ok(id)
    }

    pub fn get(&self, id: CteId) -> Option<&CTEEntry> {
        self.entries.get(id as usize).map(Arc::as_ref)
    }

    pub fn push_recursive_references(
        &mut self,
        references: RecursiveReferences,
    ) -> Result<(), AnalyzeError> {
        self.recursive_references
            .try_reserve(1)
            .map_err(|_| AnalyzeError::control(CompileControlError::ResourceExhausted))?;
        self.recursive_references.push(references);
        Ok(())
    }

    pub fn pop_recursive_references(&mut self) {
        self.recursive_references.pop();
    }

    pub fn reference_producer(
        &self,
        visible: CteId,
        table: &novarocks_sql_parser::ast::Table,
    ) -> Result<CteId, AnalyzeError> {
        let scope = self
            .recursive_references
            .iter()
            .rev()
            .find(|scope| scope.visible == visible);
        let Some(scope) = scope else {
            return Ok(visible);
        };
        let actual = RecursiveReferenceSite::new(table);
        if let Some((_, producer)) = scope
            .producers
            .iter()
            .find(|(site, _)| site.address == actual.address)
        {
            return Ok(*producer);
        }
        // Subquery discovery can replay a cloned AST. Its original single
        // source occurrence still identifies the recipe inside this scope.
        let mut matches = scope
            .producers
            .iter()
            .filter(|(site, _)| site.span == actual.span);
        match (matches.next(), matches.next()) {
            (Some((_, producer)), None) => Ok(*producer),
            _ => Err(AnalyzeError::internal(
                "recursive CTE reference has no unique prior-round binding",
            )),
        }
    }
}

/// A single analyzed CTE definition in the current query scope.
#[derive(Clone, Debug)]
pub(crate) struct CTEEntry {
    pub id: CteId,
    #[allow(dead_code)] // kept for debugging and plan display
    pub name: String,
    pub resolved_query: ResolvedQuery,
    pub output_columns: Vec<OutputColumn>,
    pub kind: CteDefinitionKind,
}
