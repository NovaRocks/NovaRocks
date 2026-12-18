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

//! Correspondence between an actual local graph and diagnostic provenance.
//! This is a source-reference/identity check, not proof of lowering semantics.
//! Synthetic operators with no lowered nodes retain the existing author's
//! permission; the compiler still proves that such an actual entity exists.

use crate::{
    DiagnosticSourceNodeId, LocalOperatorProvenance, LocalProgramGraph, MAX_PROFILE_REFERENCES,
    ProgramProvenance, ProvenanceError,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::{collections::BTreeSet, fmt};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompiledOriginsError {
    Control(CompileControlError),
    Provenance(ProvenanceError),
    SourceMismatch,
}
impl From<CompileControlError> for CompiledOriginsError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl From<ProvenanceError> for CompiledOriginsError {
    fn from(error: ProvenanceError) -> Self {
        match error {
            ProvenanceError::Control(cause) => Self::Control(cause),
            other => Self::Provenance(other),
        }
    }
}
impl fmt::Display for CompiledOriginsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(error) => error.fmt(f),
            Self::Provenance(error) => error.fmt(f),
            Self::SourceMismatch => {
                f.write_str("operator sources differ from the actual lowered nodes")
            }
        }
    }
}
impl std::error::Error for CompiledOriginsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(error) => Some(error),
            Self::Provenance(error) => Some(error),
            Self::SourceMismatch => None,
        }
    }
}

/// Borrow the actual graph: a count-equivalent receipt is not correspondence.
/// Graph source references and the original operator-reference table keep
/// their existing independent bounds. BTree key operations and destruction
/// are not allocation authorization or an internal library cost proof.
pub(crate) fn compile_origins(
    graph: &LocalProgramGraph,
    operators: Vec<LocalOperatorProvenance>,
    allowed_sources: &BTreeSet<DiagnosticSourceNodeId>,
    control: &dyn PureCompileControl,
) -> Result<ProgramProvenance, CompiledOriginsError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let result = compile_origins_core(graph, operators, allowed_sources, &mut work);
    if matches!(&result, Err(CompiledOriginsError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}
fn compile_origins_core(
    graph: &LocalProgramGraph,
    operators: Vec<LocalOperatorProvenance>,
    allowed_sources: &BTreeSet<DiagnosticSourceNodeId>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ProgramProvenance, CompiledOriginsError> {
    let mut count = 0usize;
    // Preflight all source lengths before allocating per-node sets.
    for node in graph.nodes() {
        let next = count.checked_add(node.physical_sources().len());
        work.step()?;
        count = next
            .filter(|n| *n <= MAX_PROFILE_REFERENCES)
            .ok_or(CompileControlError::ResourceExhausted)?;
    }
    for node in graph.nodes() {
        let mut sources = BTreeSet::new();
        for source in node.physical_sources() {
            let allowed = allowed_sources.contains(source);
            work.step()?;
            if !allowed {
                return Err(ProvenanceError::InvalidSource.into());
            }
            let unique = sources.insert(*source);
            work.step()?;
            if !unique {
                return Err(ProvenanceError::DuplicateSource.into());
            }
        }
    }
    // Use the sole original normalization/coverage/cost-owner author with the
    // actual graph length. Its checked output supplies valid canonical node
    // references; no independently supplied lowered-node count is accepted.
    work.flush()?;
    let provenance = ProgramProvenance::try_new(
        operators,
        graph.nodes().len(),
        allowed_sources,
        work.control(),
    )
    .map_err(CompiledOriginsError::from)?;
    for operator in provenance.operators().values() {
        let empty = operator.lowered_nodes.is_empty();
        work.step()?;
        if empty {
            continue;
        }
        let mut expected = BTreeSet::new();
        for node in &operator.lowered_nodes {
            let actual = &graph.nodes()[node.index()];
            work.step()?;
            for source in actual.physical_sources() {
                expected.insert(*source);
                work.step()?;
            }
        }
        let same_length = expected.len() == operator.sources.len();
        work.step()?;
        if !same_length {
            return Err(CompiledOriginsError::SourceMismatch);
        }
        for (actual, claimed) in expected.iter().zip(operator.sources.iter()) {
            let same = actual == claimed;
            work.step()?;
            if !same {
                return Err(CompiledOriginsError::SourceMismatch);
            }
        }
    }
    Ok(provenance)
}

#[cfg(test)]
mod tests;
