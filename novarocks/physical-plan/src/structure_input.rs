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

//! Owned receiving input for the original unpublished structural stage.

use crate::validation::{
    ValidationContext, finish_fragment_construction, validate_fragment_construction_observed,
    validate_fragment_structure_into_in,
};
use crate::{
    Fragment, FragmentId, FragmentParts, FragmentSink, FragmentStructureError, NodeId,
    PhysicalNode, PipelineDopDomain, PlanLimits, RuntimeFilterId, ValidationError,
    ValidationErrors, ValueDef, ValueId,
};
use novarocks_type_contract::{
    CompileCheckpoints, CompileControlError, CompilePhase, ControlOwnedResourceFacts,
    ControlResourceCounter, PureCompileControl,
};
use std::collections::BTreeMap;

type StructureAdmission<'a> =
    dyn FnMut(&ControlOwnedResourceFacts) -> Result<(), CompileControlError> + 'a;

/// Exact sparse owners produced by a receiving composition. This input is not
/// a published Package or a substitute for its original requests and proofs.
/// The caller admits these maps, arrays and validator scratch before entry.
#[derive(Clone, Debug)]
pub struct FragmentStructureInput {
    pub id: FragmentId,
    pub root: NodeId,
    pub values: BTreeMap<ValueId, ValueDef>,
    pub nodes: BTreeMap<NodeId, PhysicalNode>,
    pub sink: FragmentSink,
    pub summaries: Box<[crate::SummaryOutput]>,
    pub dop_domain: PipelineDopDomain,
    pub stage_placement: crate::StagePlacementPolicy,
    pub input_completion: crate::FragmentInputCompletion,
    pub runtime_filters: Box<[RuntimeFilterId]>,
}

impl Fragment {
    /// Move original sparse namespaces into the same checked construction stage.
    /// No next-ID allocator or guessed definition is involved. As with a
    /// builder's structural finish, exact call requests must be installed and
    /// complete roots/calls/properties/cuts validated before Package publication.
    /// The original resource and graph laws still apply. This entry observes
    /// value origins and port indexing but grants no host allocation capacity.
    pub fn try_from_structure_observed(
        input: FragmentStructureInput,
        limits: PlanLimits,
        control: &dyn PureCompileControl,
    ) -> Result<Self, FragmentStructureError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let result = Self::try_from_structure_in(input, limits, &mut work);
        if matches!(&result, Err(FragmentStructureError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    }

    /// Move the same sparse source through the original structural laws in the
    /// caller's scope. That scope owns the supplied maps and any existing
    /// allocation obligations. Full Package publication remains mandatory.
    pub fn try_from_structure_in(
        input: FragmentStructureInput,
        limits: PlanLimits,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, FragmentStructureError> {
        Self::try_from_structure_core(input, limits, work, None)
    }

    /// Move the same sparse source and admit actual structural scratch on the
    /// caller's original creation scope before building the validator indexes.
    pub fn try_from_structure_with_admission_in(
        input: FragmentStructureInput,
        limits: PlanLimits,
        admit: &mut dyn FnMut(&ControlOwnedResourceFacts) -> Result<(), CompileControlError>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, FragmentStructureError> {
        Self::try_from_structure_core(input, limits, work, Some(admit))
    }

    fn try_from_structure_core(
        input: FragmentStructureInput,
        limits: PlanLimits,
        work: &mut CompileCheckpoints<'_>,
        mut admit: Option<&mut StructureAdmission<'_>>,
    ) -> Result<Self, FragmentStructureError> {
        let mut errors = ValidationContext::for_construction(limits);
        // Public maps preserve sparse keys, but each key must still name
        // its original definition. Mutable builders established this while
        // inserting; receiving ownership establishes it here before use.
        for (id, value) in &input.values {
            let matches = *id == value.id;
            work.step()?;
            if !matches {
                errors.push(ValidationError::new(
                    "fragment.structure.values",
                    "value map key differs from its definition identity",
                ));
            }
            if errors.is_saturated() {
                break;
            }
        }
        for (id, node) in &input.nodes {
            let matches = *id == node.id;
            work.step()?;
            if !matches {
                errors.push(ValidationError::new(
                    "fragment.structure.nodes",
                    "node map key differs from its definition identity",
                ));
            }
            if errors.is_saturated() {
                break;
            }
        }
        if !errors.is_empty() {
            return Err(FragmentStructureError::Structure(
                ValidationErrors::from_collector(errors),
            ));
        }
        work.flush()?;
        let mut resources = ControlResourceCounter::default();
        if let Some(admit) = admit.as_deref_mut() {
            let holder =
                Self::definition_holder_layout().map_err(CompileControlError::from_domain)?;
            resources.layout(holder, 1)?;
            admit(&resources.facts())?;
        }
        let fragment = Fragment::from(FragmentParts {
            id: input.id,
            root: input.root,
            values: input.values,
            nodes: input.nodes,
            sink: input.sink,
            summaries: input.summaries,
            dop_domain: input.dop_domain,
            stage_placement: input.stage_placement,
            input_completion: input.input_completion,
            runtime_filters: input.runtime_filters,
            call_requests: crate::FragmentCallRequests::unpublished_empty(input.id),
            calls: crate::FrozenFragmentCalls::unpublished_empty(input.id),
        });
        work.flush()?;
        let mut usage = crate::resource::CutResourcePreflight::new();
        usage.add_fragment_observed(&fragment, &mut errors, work)?;
        usage.validate("fragment.structure.resources", &mut errors);
        work.step()?;
        work.flush()?;
        if !errors.is_empty() {
            return Err(FragmentStructureError::Structure(
                ValidationErrors::from_collector(errors),
            ));
        }
        work.flush()?;
        let validation = (|| {
            if let Some(admit) = admit {
                let mut errors = ValidationContext::for_construction(limits);
                validate_fragment_structure_into_in(
                    &fragment,
                    &mut errors,
                    &mut resources,
                    admit,
                    work,
                )?;
                finish_fragment_construction(&fragment, errors)?;
                Ok(())
            } else {
                validate_fragment_construction_observed(&fragment, limits, work)
            }
        })();
        if let Err(error @ FragmentStructureError::Control(_)) = validation {
            return Err(error);
        }
        work.step()?;
        work.flush()?;
        validation?;
        Ok(fragment)
    }
}

#[cfg(test)]
#[path = "structure_input/tests.rs"]
mod tests;
