// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Refresh classification over exact observed binding and layout evidence.

use super::codec::BindingDigests;
use super::identity::DocumentRevision;
use super::keyed_documents::MvKeyedVersions;
use crate::freshness::{MvIneligibleReason, MvSourceMappings};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RebuildEvidence {
    pub binding: BindingDigests,
    pub source_mappings: MvSourceMappings,
    pub interpretation: DocumentRevision,
    pub mapping: DocumentRevision,
}

impl From<&MvKeyedVersions> for RebuildEvidence {
    fn from(versions: &MvKeyedVersions) -> Self {
        Self {
            binding: versions.binding_document.digests(),
            source_mappings: MvSourceMappings::from_binding(&versions.binding_document),
            interpretation: versions.interpretation_revision(),
            mapping: DocumentRevision::try_from_bytes(&versions.mapping.identity().to_bytes())
                .expect("connector document identities have 32 bytes"),
        }
    }
}

pub enum DefinitionAnalysisFailure<E> {
    Deterministic(E),
    Transient(E),
}

pub enum ReplacementEvidence<E> {
    Complete(RebuildEvidence),
    ChangedOutput(BindingDigests),
    IncompatibleStorage { binding: BindingDigests, cause: E },
}

/// A compatible replacement can still require computing the entire result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CurrentBinding {
    Unchanged,
    FullRefresh,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BindingRefusal<E> {
    Analysis(E),
    Transient(E),
    ChangedOutput,
    IncompatibleStorage(E),
}

/// Classify the facts of this analysis alone. Keep the original error for
/// diagnostics and cancellation, including when there is no publication yet.
pub fn classify_current_binding<E>(
    observed: RebuildEvidence,
    replacement: Result<ReplacementEvidence<E>, DefinitionAnalysisFailure<E>>,
) -> Result<CurrentBinding, BindingRefusal<E>> {
    let replacement = match replacement {
        Err(DefinitionAnalysisFailure::Deterministic(cause)) => {
            return Err(BindingRefusal::Analysis(cause));
        }
        Err(DefinitionAnalysisFailure::Transient(cause)) => {
            return Err(BindingRefusal::Transient(cause));
        }
        Ok(ReplacementEvidence::ChangedOutput(_)) => return Err(BindingRefusal::ChangedOutput),
        Ok(ReplacementEvidence::IncompatibleStorage { binding, cause, .. }) => {
            if binding.outputs != observed.binding.outputs {
                return Err(BindingRefusal::ChangedOutput);
            }
            return Err(BindingRefusal::IncompatibleStorage(cause));
        }
        Ok(ReplacementEvidence::Complete(replacement)) => replacement,
    };
    match observed.source_mappings.difference(
        observed.binding,
        &replacement.source_mappings,
        replacement.binding,
    ) {
        Some(MvIneligibleReason::OutputChanged) => Err(BindingRefusal::ChangedOutput),
        None if observed.interpretation == replacement.interpretation
            && observed.mapping == replacement.mapping =>
        {
            Ok(CurrentBinding::Unchanged)
        }
        _ => Ok(CurrentBinding::FullRefresh),
    }
}

#[cfg(test)]
mod tests;
