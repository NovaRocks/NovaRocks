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

mod aggregate;
mod content_apply;
mod cuts;
mod error;
mod expr;
mod graph;
mod guarantee;
mod index;
mod io_cuts;
mod limits;
mod node;
mod node_units;
mod package;
mod properties;
mod runtime_filter;
mod summary;

#[cfg(test)]
mod tests;

pub(crate) use aggregate::*;
pub use cuts::*;
pub use error::*;
pub(crate) use expr::*;
pub(crate) use graph::*;
pub(crate) use index::*;
pub use io_cuts::*;
pub use limits::*;
pub(crate) use node::*;
use node_units::validate_node_unit_in;
pub(crate) use package::*;
pub(crate) use properties::*;
pub use properties::{
    FragmentPropertyError, derive_fragment_output_properties_in,
    derive_fragment_output_properties_observed,
    derive_replica_sensitive_output_properties_observed, validate_fragment_output_properties_in,
    validate_fragment_output_properties_observed,
};
pub(crate) use runtime_filter::*;
pub(crate) use summary::*;

use std::collections::{BTreeMap, BTreeSet};

use novarocks_type_contract::{
    CompileCheckpoints, CompileControlError, SemanticParameterRef, SemanticParameters,
};

use crate::resource::{
    MAX_PLAN_DERIVED_CUT_BYTES, MAX_PLAN_DERIVED_CUT_ITEMS, validate_fragment_cut_resources,
    validate_fragment_resources, validate_plan_resources,
};
use crate::{
    AnnotationSubject, Fragment, FragmentCuts, FragmentId, NodeId, NodeKind,
    PLAN_CONTRACT_REVISION, PhysicalPlan, RequiredContracts, ValueId,
};

// Guard rails, not operational bounds: these fence off values no
// legitimate plan produces. Counting them as structural protection would
// overstate what is actually bounded. Real bounds live in `PlanLimits`.
pub const MAX_RUNTIME_FILTER_ARTIFACT_BYTES: u64 = 1 << 30;
pub const MAX_RUNTIME_FILTER_DEADLINE_MS: u64 = 86_400_000;
pub const MAX_RUNTIME_FILTER_RETRIES: u32 = 100;
pub const MAX_PROVIDER_PRIVATE_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_METADATA_COVERAGE_EVIDENCE_BYTES: usize = 1024 * 1024;
pub const MAX_ARTIFACT_REFERENCE_BYTES: u32 = 16 * 1024 * 1024;
pub const MAX_PARTITION_COUNT: u32 = 1 << 20;
pub const MAX_PIPELINE_DOP: u32 = 1 << 20;

pub fn validate_fragment(fragment: &Fragment, cuts: &FragmentCuts) -> Result<(), ValidationErrors> {
    let mut errors = ValidationContext::new();
    validate_fragment_into(fragment, &mut errors, None)
        .expect("plain fragment validation has no caller control");
    validate_fragment_cut_resources(fragment, cuts, &mut errors);
    if !errors.is_empty() {
        return Err(ValidationErrors::from_collector(errors));
    }
    PlainPlanValidation
        .observe(|work| validate_fragment_cuts_into_in(fragment, cuts, &mut errors, work))?;
    validate_fragment_partition_identities(fragment, cuts, &mut errors);
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ValidationErrors::from_collector(errors))
    }
}

pub(crate) fn validate_fragment_definition(fragment: &Fragment) -> Result<(), ValidationErrors> {
    let mut errors = ValidationContext::new();
    validate_fragment_into(fragment, &mut errors, None)
        .expect("plain fragment validation has no caller control");
    validate_fragment_partition_identities(fragment, &FragmentCuts::default(), &mut errors);
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ValidationErrors::from_collector(errors))
    }
}

/// The sole caller admits this same owned source and its exact pending
/// runtime-filter count before creating the reference array. Do not repeat
/// that resource walk after the array has been installed.
pub(crate) fn validate_fragment_construction_after_admission(
    fragment: &Fragment,
    limits: PlanLimits,
) -> Result<(), ValidationErrors> {
    let mut errors = ValidationContext::for_construction(limits);
    validate_fragment_structure_into(fragment, &mut errors);
    finish_fragment_construction(fragment, errors)
}

pub(crate) fn validate_fragment_construction_observed(
    fragment: &Fragment,
    limits: PlanLimits,
    work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
) -> Result<(), crate::FragmentStructureError> {
    let mut errors = ValidationContext::for_construction(limits);
    validate_fragment_structure_into_core(
        fragment,
        &mut errors,
        &mut PlainFragmentScratch { work: Some(work) },
    )?;
    finish_fragment_construction(fragment, errors)?;
    Ok(())
}

pub(crate) fn finish_fragment_construction(
    fragment: &Fragment,
    mut errors: ValidationContext,
) -> Result<(), ValidationErrors> {
    validate_fragment_partition_identities(fragment, &FragmentCuts::default(), &mut errors);
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ValidationErrors::from_collector(errors))
    }
}

/// The same complete construction laws with the caller's original scratch
/// counter and meter. Other expression/type/diagnostic owners remain separate.
pub(crate) fn validate_fragment_construction_after_admission_in(
    fragment: &Fragment,
    limits: PlanLimits,
    resources: &mut novarocks_type_contract::ControlResourceCounter,
    admit: &mut dyn FnMut(
        &novarocks_type_contract::ControlOwnedResourceFacts,
    ) -> Result<(), novarocks_type_contract::CompileControlError>,
    work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
) -> Result<(), FragmentPropertyError> {
    let mut errors = ValidationContext::for_construction(limits);
    validate_fragment_structure_into_in(fragment, &mut errors, resources, admit, work)?;
    validate_fragment_partition_identities(fragment, &FragmentCuts::default(), &mut errors);
    if errors.is_empty() {
        Ok(())
    } else {
        Err(FragmentPropertyError::Structure(
            ValidationErrors::from_collector(errors),
        ))
    }
}

pub fn validate_plan(plan: &PhysicalPlan) -> Result<(), ValidationErrors> {
    validate_plan_with_limits(plan, PlanLimits::FROZEN)
}

/// Validates against caller-supplied bounds.
///
/// A refused plan is a user-visible refusal, so the bounds that produce one
/// are a deployment decision rather than a property of this build.
pub fn validate_plan_with_limits(
    plan: &PhysicalPlan,
    limits: PlanLimits,
) -> Result<(), ValidationErrors> {
    validate_plan_with_limits_core(plan, limits, &mut PlainPlanValidation)
}

/// The original caller lends its control to the shared wait and semantic
/// proof stages. Other structural owners keep their existing entry points.
pub(crate) fn validate_plan_with_limits_in(
    plan: &PhysicalPlan,
    limits: PlanLimits,
    work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
) -> Result<(), crate::PlanConstructionError> {
    validate_plan_with_limits_core(plan, limits, &mut CallerPlanValidation { work })
}

trait PlanValidationObservation {
    type Error: From<ValidationErrors>;
    fn observe<T>(
        &mut self,
        validate: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, CompileControlError>,
    ) -> Result<T, Self::Error>;
}

// The public plain validator has no caller control. This closed adapter is
// never selected by caller-observed publication and grants no resources.
struct PlainValidationControl;
impl novarocks_type_contract::PureCompileControl for PlainValidationControl {
    fn checkpoint(
        &self,
        _phase: novarocks_type_contract::CompilePhase,
        _work: u32,
    ) -> Result<(), novarocks_type_contract::CompileControlError> {
        Ok(())
    }
}
struct PlainPlanValidation;
impl PlanValidationObservation for PlainPlanValidation {
    type Error = ValidationErrors;
    fn observe<T>(
        &mut self,
        validate: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, CompileControlError>,
    ) -> Result<T, Self::Error> {
        let mut work = novarocks_type_contract::CompileCheckpoints::try_new(
            &PlainValidationControl,
            novarocks_type_contract::CompilePhase::Validate,
        )
        .expect("plain validation control cannot refuse");
        let result = validate(&mut work);
        work.finish_result(result, std::convert::identity)
            .map_err(|cause| {
                let mut errors = ValidationContext::new();
                errors.push(ValidationError::resource_limit(
                    "plan.semantic_proof",
                    cause.to_string(),
                ));
                ValidationErrors::from_collector(errors)
            })
    }
}

struct CallerPlanValidation<'work, 'control> {
    work: &'work mut novarocks_type_contract::CompileCheckpoints<'control>,
}
impl PlanValidationObservation for CallerPlanValidation<'_, '_> {
    type Error = crate::PlanConstructionError;
    fn observe<T>(
        &mut self,
        validate: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, CompileControlError>,
    ) -> Result<T, Self::Error> {
        validate(self.work).map_err(|cause| crate::ConstantReferenceError::from(cause).into())
    }
}

fn observe_cut<T, V: PlanValidationObservation>(
    observation: &mut V,
    derive: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, CutDerivationError>,
) -> Result<Option<T>, V::Error> {
    observation.observe(|work| {
        let value = match derive(work) {
            Ok(value) => Some(value),
            Err(CutDerivationError::Invalid) => None,
            Err(CutDerivationError::Control(cause)) => return Err(cause),
        };
        work.flush()?;
        Ok(value)
    })
}

pub(crate) fn validate_fragment_parameters_in(
    fragment: &Fragment,
    parameters: &SemanticParameters,
    errors: &mut ValidationContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), CompileControlError> {
    let mut require_environment =
        |environment: &[SemanticParameterRef], work: &mut CompileCheckpoints<'_>| {
            work.step()?;
            for &reference in environment {
                work.step()?;
                if let Err(error) = parameters.require(reference) {
                    errors.push(ValidationError::new(
                        format!("fragments[{}].parameters", fragment.id().get()),
                        error.to_string(),
                    ));
                }
                if errors.is_saturated() {
                    return Ok(false);
                }
            }
            Ok::<_, CompileControlError>(true)
        };
    for call in fragment.calls().entries().values() {
        if !require_environment(&call.effects.environment, work)? {
            return work.flush();
        }
    }
    for node in fragment.nodes().values() {
        work.step()?;
        if let Some(unit) = &node.expressions {
            for call in unit.claims().values() {
                if !require_environment(&call.effects.environment, work)? {
                    return work.flush();
                }
            }
        }
    }
    work.flush()
}

fn validate_plan_with_limits_core<V: PlanValidationObservation>(
    plan: &PhysicalPlan,
    limits: PlanLimits,
    observation: &mut V,
) -> Result<(), V::Error> {
    let mut errors = ValidationContext::with_limits(limits);
    validate_plan_resources(plan, &mut errors);
    if !errors.is_empty() {
        return Err(ValidationErrors::from_collector(errors).into());
    }
    if plan.required().plan_contract_revision != PLAN_CONTRACT_REVISION {
        errors.push(ValidationError::new(
            "required.plan_contract_revision",
            format!(
                "expected {PLAN_CONTRACT_REVISION}, got {}",
                plan.required().plan_contract_revision
            ),
        ));
    }
    bounded_count(
        &mut errors,
        "fragments",
        plan.fragments().len(),
        limits.plan_fragments,
    );
    bounded_count(&mut errors, "edges", plan.edges().len(), limits.plan_edges);
    bounded_count(
        &mut errors,
        "runtime_filters",
        plan.runtime_filters().len(),
        limits.plan_runtime_filters,
    );
    if plan.fragments().is_empty() {
        errors.push(ValidationError::new("fragments", "plan has no fragments"));
    }

    for fragment in plan.fragments().values() {
        observation.observe(|work| validate_fragment_into(fragment, &mut errors, Some(work)))?;
        observation.observe(|work| {
            validate_fragment_parameters_in(fragment, plan.parameters(), &mut errors, work)
        })?;
        if errors.is_saturated() {
            errors.mark_truncated();
            return Err(ValidationErrors::from_collector(errors).into());
        }
    }
    macro_rules! run_validation_stage {
        ($stage:expr) => {{
            $stage;
            if errors.is_saturated() {
                errors.mark_truncated();
                return Err(ValidationErrors::from_collector(errors).into());
            }
        }};
    }
    run_validation_stage!(observation.observe(|work| validate_edges_in(
        plan,
        &mut errors,
        work
    ))?);
    run_validation_stage!(observation.observe(|work| validate_fragment_graph_in(
        plan,
        &mut errors,
        work
    ))?);
    run_validation_stage!(observation.observe(|work| validate_sinks_in(
        plan,
        &mut errors,
        work
    ))?);
    run_validation_stage!(observation.observe(|work| validate_writer_flows_in(
        plan,
        &mut errors,
        work
    ))?);
    for fragment in plan.fragments().values() {
        graph::validate_write_layout_recipes(
            fragment,
            plan.write_layouts()
                .range((fragment.id(), NodeId::new(0))..=(fragment.id(), NodeId::new(u32::MAX)))
                .map(|((_, node), recipe)| (*node, recipe)),
            &mut errors,
        );
    }
    if plan
        .write_layouts()
        .keys()
        .any(|(id, _)| !plan.fragments().contains_key(id))
    {
        errors.push(ValidationError::new(
            "layouts",
            "write layout recipe has no fragment owner",
        ));
    }
    run_validation_stage!(observation.observe(|work| validate_result_in(
        plan,
        &mut errors,
        work
    ))?);
    run_validation_stage!(observation.observe(|work| validate_runtime_filters_in(
        plan,
        &mut errors,
        work
    ))?);
    if errors.is_empty() {
        run_validation_stage!(
            observation.observe(|work| validate_runtime_filter_wait_graph_in(
                plan,
                &mut errors,
                work
            ))?
        );
    }
    run_validation_stage!(observation.observe(|work| validate_annotations_in(
        plan,
        &mut errors,
        work
    ))?);
    run_validation_stage!(
        observation.observe(|work| validate_cross_fragment_value_origins_in(
            plan,
            &mut errors,
            work
        ))?
    );
    run_validation_stage!(
        observation.observe(|work| validate_json_join_key_lineage_in(plan, &mut errors, work))?
    );
    run_validation_stage!(validate_provider_read_occurrences(plan, &mut errors));
    run_validation_stage!(validate_partition_identities(plan, &mut errors));
    if errors.is_empty() {
        // Both walks consume the DAG proven by the original node and fragment
        // graph owners. A malformed graph cannot enter their bounded proofs.
        run_validation_stage!(observation.observe(|work| validate_aggregate_sequences_in(
            plan,
            &mut errors,
            work
        ))?);
        run_validation_stage!(observation.observe(|work| validate_topn_reductions_in(
            plan,
            &mut errors,
            work
        ))?);
    }

    if errors.is_empty() {
        let Some(derivation) = observe_cut(observation, |work| {
            FragmentCutDerivation::new_in(plan, work)
        })?
        else {
            errors.push(ValidationError::new(
                "fragments.cuts",
                "cannot index the complete fragment cut graph",
            ));
            return Err(ValidationErrors::from_collector(errors).into());
        };
        let mut total_cut_items = 0usize;
        let mut total_cut_bytes = 0usize;
        for fragment in plan.fragments().values() {
            let Some(usage) = observe_cut(observation, |work| {
                cuts::preflight_fragment_cut_resources_in(
                    plan,
                    fragment.id(),
                    &derivation,
                    &mut errors,
                    work,
                )
            })?
            else {
                errors.push(ValidationError::new(
                    format!("fragments[{}].cuts", fragment.id().get()),
                    "cannot preflight the complete fragment cuts",
                ));
                return Err(ValidationErrors::from_collector(errors).into());
            };
            total_cut_items = total_cut_items.saturating_add(usage.items);
            total_cut_bytes = total_cut_bytes.saturating_add(usage.bytes);
            if total_cut_items > MAX_PLAN_DERIVED_CUT_ITEMS
                || total_cut_bytes > MAX_PLAN_DERIVED_CUT_BYTES
            {
                errors.push(ValidationError::resource_limit(
                    "fragments.cuts.resources",
                    "aggregate derived fragment cuts exceed the plan publication budget",
                ));
            }
            if !errors.is_empty() {
                return Err(ValidationErrors::from_collector(errors).into());
            }
            let Some(cuts) = observe_cut(observation, |work| {
                derivation.derive_preflighted_in(plan, fragment.id(), work)
            })?
            else {
                errors.push(ValidationError::new(
                    format!("fragments[{}].cuts", fragment.id().get()),
                    "cannot derive complete fragment cuts",
                ));
                return Err(ValidationErrors::from_collector(errors).into());
            };
            observation.observe(|work| {
                validate_fragment_cuts_into_in(fragment, &cuts, &mut errors, work)
            })?;
            validate_fragment_partition_identities(fragment, &cuts, &mut errors);
            if !errors.is_empty() {
                return Err(ValidationErrors::from_collector(errors).into());
            }
        }
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(ValidationErrors::from_collector(errors).into())
    }
}

pub(crate) fn validate_provider_read_occurrences(
    plan: &PhysicalPlan,
    errors: &mut ValidationContext,
) {
    let mut occurrences = BTreeMap::new();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            let NodeKind::Scan { occurrence, .. } = &node.kind else {
                continue;
            };
            if let Some((first_fragment, first_node)) =
                occurrences.insert(*occurrence, (fragment.id(), node.id))
            {
                errors.push(ValidationError::new(
                    format!(
                        "fragments[{}].nodes[{}].occurrence",
                        fragment.id().get(),
                        node.id.get()
                    ),
                    format!(
                        "provider read occurrence {} is already owned by fragment {} node {}",
                        occurrence.get(),
                        first_fragment.get(),
                        first_node.get()
                    ),
                ));
            }
        }
    }
}

pub(crate) fn validate_fragment_into(
    fragment: &Fragment,
    errors: &mut ValidationContext,
    work: Option<&mut CompileCheckpoints<'_>>,
) -> Result<(), CompileControlError> {
    let previous_errors = errors.len();
    validate_fragment_resources(fragment, errors);
    if errors.len() != previous_errors {
        return Ok(());
    }
    validate_fragment_structure_into_core(fragment, errors, &mut PlainFragmentScratch { work })?;
    if errors.checks_output_and_effect_proofs()
        && let Err(error) = fragment
            .calls()
            .validate_fragment(fragment, &PlainValidationControl)
    {
        let error = match error {
            crate::FrozenCallError::TooManyItems
            | crate::FrozenCallError::Control(
                novarocks_type_contract::CompileControlError::ResourceExhausted,
            ) => ValidationError::resource_limit("fragment.calls", error.to_string()),
            _ => ValidationError::new("fragment.calls", error.to_string()),
        };
        errors.push(error);
    }
    Ok(())
}

// The original structure body chooses only owned scratch operations. All
// reference, expression, node and error-order laws remain in that one body.
trait FragmentStructureScratch {
    type Error;
    fn step(&mut self) -> Result<(), Self::Error>;
    fn flush(&mut self) -> Result<(), Self::Error>;
    fn indexes(&mut self, fragment: &Fragment) -> Result<FragmentValidationIndexes, Self::Error>;
    fn scan_output_matches(
        &mut self,
        node: &crate::PhysicalNode,
        indexes: &FragmentValidationIndexes,
        values: impl ExactSizeIterator<Item = ValueId>,
    ) -> Result<bool, Self::Error>;
    fn unit(
        &mut self,
        fragment: &Fragment,
        node: &crate::PhysicalNode,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error>;
    fn node_graph(
        &mut self,
        fragment: &Fragment,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error>;
}
struct PlainFragmentScratch<'work, 'control> {
    work: Option<&'work mut novarocks_type_contract::CompileCheckpoints<'control>>,
}
impl FragmentStructureScratch for PlainFragmentScratch<'_, '_> {
    type Error = novarocks_type_contract::CompileControlError;
    fn step(&mut self) -> Result<(), Self::Error> {
        if let Some(work) = self.work.as_deref_mut() {
            work.step()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        if let Some(work) = self.work.as_deref_mut() {
            work.flush()?;
        }
        Ok(())
    }

    fn unit(
        &mut self,
        fragment: &Fragment,
        node: &crate::PhysicalNode,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        let mut work = novarocks_type_contract::CompileCheckpoints::try_new(
            &PlainValidationControl,
            novarocks_type_contract::CompilePhase::Validate,
        )
        .expect("plain validation control is infallible");
        if let Err(error) = validate_node_unit_in(fragment, node, errors, &mut work) {
            errors.push(ValidationError::resource_limit(
                "node.expressions",
                error.to_string(),
            ));
        }
        Ok(())
    }

    fn indexes(&mut self, fragment: &Fragment) -> Result<FragmentValidationIndexes, Self::Error> {
        match self.work.as_deref_mut() {
            Some(work) => FragmentValidationIndexes::new_observed(fragment, work),
            None => Ok(FragmentValidationIndexes::new(fragment)),
        }
    }
    fn scan_output_matches(
        &mut self,
        node: &crate::PhysicalNode,
        indexes: &FragmentValidationIndexes,
        values: impl ExactSizeIterator<Item = ValueId>,
    ) -> Result<bool, Self::Error> {
        indexes.scan_output_matches(node, values, self.work.as_deref_mut())
    }
    fn node_graph(
        &mut self,
        fragment: &Fragment,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        validate_node_graph(fragment, errors);
        Ok(())
    }
}
struct CallerFragmentScratch<'a, 'control> {
    resources: &'a mut novarocks_type_contract::ControlResourceCounter,
    admit: &'a mut dyn FnMut(
        &novarocks_type_contract::ControlOwnedResourceFacts,
    ) -> Result<(), novarocks_type_contract::CompileControlError>,
    work: &'a mut novarocks_type_contract::CompileCheckpoints<'control>,
}
impl FragmentStructureScratch for CallerFragmentScratch<'_, '_> {
    type Error = novarocks_type_contract::ControlResourceError;
    fn step(&mut self) -> Result<(), Self::Error> {
        self.work.step()?;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        self.work.flush()?;
        Ok(())
    }

    fn unit(
        &mut self,
        fragment: &Fragment,
        node: &crate::PhysicalNode,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        if let Some(unit) = &node.expressions {
            self.resources
                .tree::<crate::RootOrdinal, ()>(unit.roots().len())?;
            for port in unit.ports() {
                self.resources.tree::<ValueId, ()>(port.values.len())?;
            }
            (self.admit)(&self.resources.facts())?;
        }
        validate_node_unit_in(fragment, node, errors, self.work)?;
        Ok(())
    }

    fn indexes(&mut self, fragment: &Fragment) -> Result<FragmentValidationIndexes, Self::Error> {
        FragmentValidationIndexes::new_in(fragment, self.resources, self.admit, self.work)
    }
    fn scan_output_matches(
        &mut self,
        node: &crate::PhysicalNode,
        indexes: &FragmentValidationIndexes,
        values: impl ExactSizeIterator<Item = ValueId>,
    ) -> Result<bool, Self::Error> {
        indexes.scan_output_matches_in(node, values, self.resources, self.admit, self.work)
    }
    fn node_graph(
        &mut self,
        fragment: &Fragment,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        graph::validate_node_graph_in(fragment, errors, self.resources, self.admit, self.work)
    }
}

pub(crate) fn validate_fragment_structure_into(
    fragment: &Fragment,
    errors: &mut ValidationContext,
) {
    validate_fragment_structure_into_core(
        fragment,
        errors,
        &mut PlainFragmentScratch { work: None },
    )
    .expect("plain fragment structure has no caller control");
}

pub(crate) fn validate_fragment_structure_into_in(
    fragment: &Fragment,
    errors: &mut ValidationContext,
    resources: &mut novarocks_type_contract::ControlResourceCounter,
    admit: &mut dyn FnMut(
        &novarocks_type_contract::ControlOwnedResourceFacts,
    ) -> Result<(), novarocks_type_contract::CompileControlError>,
    work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
) -> Result<(), novarocks_type_contract::ControlResourceError> {
    validate_fragment_structure_into_core(
        fragment,
        errors,
        &mut CallerFragmentScratch {
            resources,
            admit,
            work,
        },
    )
}

fn validate_fragment_structure_into_core<S: FragmentStructureScratch>(
    fragment: &Fragment,
    errors: &mut ValidationContext,
    scratch: &mut S,
) -> Result<(), S::Error> {
    let prefix = format!("fragments[{}]", fragment.id().get());
    if !fragment.nodes().contains_key(&fragment.root()) {
        errors.push(ValidationError::new(
            format!("{prefix}.root"),
            format!("node {} is not defined", fragment.root().get()),
        ));
    }
    let dop = fragment.dop_domain();
    match fragment.stage_placement() {
        crate::StagePlacementPolicy::FollowSources { sources } => {
            if sources.is_empty()
                || sources.windows(2).any(|pair| pair[0] >= pair[1])
                || sources.contains(&fragment.id())
            {
                errors.push(ValidationError::new(
                    format!("{prefix}.stage_placement"),
                    "placement sources must be nonempty, strictly ordered and exclude self",
                ));
            }
        }
        crate::StagePlacementPolicy::ScanWork => {
            if !fragment
                .nodes()
                .values()
                .any(|node| matches!(node.kind, crate::NodeKind::Scan { .. }))
            {
                errors.push(ValidationError::new(
                    format!("{prefix}.stage_placement"),
                    "scan-work placement requires an actual scan",
                ));
            }
        }
        crate::StagePlacementPolicy::Singleton | crate::StagePlacementPolicy::Spread { .. } => {}
    }
    if dop.min == 0 || dop.min > dop.max || dop.max > MAX_PIPELINE_DOP {
        errors.push(ValidationError::new(
            format!("{prefix}.dop_domain"),
            "DOP bounds must be non-zero, ordered and bounded",
        ));
    }
    if dop.requires_power_of_two
        && dop
            .min
            .checked_next_power_of_two()
            .is_none_or(|first| first > dop.max)
    {
        errors.push(ValidationError::new(
            format!("{prefix}.dop_domain"),
            "power-of-two DOP domain has no admissible member",
        ));
    }
    let mut aggregate_calls = BTreeMap::new();
    for node in fragment.nodes().values() {
        let Some((_, calls)) = node.kind.aggregate_contract() else {
            continue;
        };
        for call in calls {
            if aggregate_calls
                .insert(call.id, call.binding.phase)
                .is_some()
            {
                errors.push(ValidationError::new(
                    format!("{prefix}.aggregate_calls[{}]", call.id.get()),
                    "aggregate call identity must be unique within its fragment",
                ));
            }
            if errors.is_saturated() {
                errors.mark_truncated();
                return Ok(());
            }
        }
    }
    for value in fragment.values().values() {
        scratch.step()?;
        validate_value(fragment, value, &aggregate_calls, errors);
        if errors.is_saturated() {
            errors.mark_truncated();
            return Ok(());
        }
    }
    scratch.flush()?;
    let indexes = scratch.indexes(fragment)?;
    for value in fragment.values().values() {
        scratch.step()?;
        if let crate::ValueOrigin::WriterDerived {
            writer_node,
            kind: crate::WriterDerivedKind::ProjectedInput,
        } = value.origin
            && indexes.projected_inputs.get(&value.id) != Some(&(writer_node, 1))
        {
            errors.push(ValidationError::new(
                format!("{prefix}.values[{}]", value.id.get()),
                "writer projected value has no unique field in its exact writer",
            ));
            if errors.is_saturated() {
                errors.mark_truncated();
                return Ok(());
            }
        }
    }
    scratch.flush()?;
    for node in fragment.nodes().values() {
        scratch.unit(fragment, node, errors)?;
        validate_node(fragment, node, &indexes, errors, scratch)?;
        if errors.is_saturated() {
            errors.mark_truncated();
            return Ok(());
        }
    }
    scratch.node_graph(fragment, errors)?;
    validate_fragment_sink(fragment, errors);
    Ok(())
}

fn validate_annotations_in(
    plan: &PhysicalPlan,
    errors: &mut ValidationContext,
    work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
) -> Result<(), novarocks_type_contract::CompileControlError> {
    validate_annotation_table_in(
        plan.annotations(),
        |subject| match subject {
            AnnotationSubject::Plan => true,
            AnnotationSubject::Fragment(fragment) => plan.fragments().contains_key(&fragment),
            AnnotationSubject::Node(fragment, node) => plan
                .fragments()
                .get(&fragment)
                .is_some_and(|fragment| fragment.nodes().contains_key(&node)),
            AnnotationSubject::Value(fragment, value) => plan
                .fragments()
                .get(&fragment)
                .is_some_and(|fragment| fragment.values().contains_key(&value)),
        },
        errors,
        work,
    )
}

pub(crate) fn validate_annotation_table_in(
    annotations: &[crate::PlanAnnotation],
    valid_subject: impl Fn(AnnotationSubject) -> bool,
    errors: &mut ValidationContext,
    work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
) -> Result<(), novarocks_type_contract::CompileControlError> {
    for (index, annotation) in annotations.iter().enumerate() {
        work.step()?;
        let valid = valid_subject(annotation.subject);
        let fault = if !valid {
            Some(format!(
                "names a subject this plan does not have: {:?}",
                annotation.subject
            ))
        } else if annotation.key.is_empty() {
            Some("has an empty key".to_string())
        } else {
            None
        };
        if let Some(fault) = fault {
            errors.push(ValidationError::new(
                format!("annotations[{index}]"),
                format!("annotation `{:.256}` {fault}", annotation.key),
            ));
        }
    }
    work.flush()
}

pub(crate) fn require_node(
    fragment: &Fragment,
    node: NodeId,
    path: &str,
    errors: &mut ValidationContext,
) {
    if !fragment.nodes().contains_key(&node) {
        errors.push(ValidationError::new(
            path,
            format!("node {} is not defined", node.get()),
        ));
    }
}

pub(crate) fn require_value(
    fragment: &Fragment,
    value: ValueId,
    path: &str,
    errors: &mut ValidationContext,
) {
    if !fragment.values().contains_key(&value) {
        errors.push(ValidationError::new(
            path,
            format!("value {} is not defined", value.get()),
        ));
    }
}

#[allow(dead_code)]
pub(crate) fn _assert_required_contract_is_copy(_: RequiredContracts) {}

#[allow(dead_code)]
pub(crate) fn _assert_maps_are_deterministic(_: BTreeMap<FragmentId, Fragment>) {}

pub use aggregate::{
    aggregate_bindings_match_observed, aggregate_topn_grouped_parent_matches_observed,
};

/// Frozen executable transport/projection identity, with root NULL admission
/// delegated to the association owner. Semantic overload identity is separate.
fn value_bindings_match_ignoring_root_nullability(
    left: &crate::ValueType,
    right: &crate::ValueType,
) -> bool {
    left.same_value_domain(right) && left.typed_binding().layout() == right.typed_binding().layout()
}

/// A write assignment keeps its actual source declaration separately from the
/// target requirement. Its constructing operator checks required values before
/// publishing the exact target carrier; every fact except NULL remains exact.
fn write_assignment_bindings_match(left: &crate::ValueType, right: &crate::ValueType) -> bool {
    left.typed_binding()
        .borrowed()
        .same_physical_binding_ignoring_nullability_observed(
            right.typed_binding().borrowed(),
            || Ok::<(), std::convert::Infallible>(()),
        )
        .unwrap_or(false)
}

fn write_assignment_projection_matches(
    source: &crate::ValueType,
    input: &crate::ValueType,
    storage: Option<&crate::ValueType>,
) -> bool {
    novarocks_type_contract::CheckedWriteInputProjection::try_new_observed(
        source.typed_binding().borrowed(),
        input.typed_binding().borrowed(),
        storage.map(|value| value.typed_binding().borrowed()),
        || Ok::<(), std::convert::Infallible>(()),
    )
    .is_ok_and(|proof| proof.is_some())
}

/// Borrow a canonical primitive requirement without allocating a fake source
/// FunctionValueType, semantic holder or layout projection for comparison.
fn value_binding_is_primitive(
    value: &crate::ValueType,
    expected: &arrow_schema::DataType,
    nullable: bool,
) -> bool {
    use arrow_schema::DataType;
    use novarocks_type_contract::ValueKind;
    value.nullable() == nullable
        && value.data_type() == expected
        && match value.value_type().kind() {
            ValueKind::Scalar(actual) => actual == expected,
            ValueKind::String => matches!(
                expected,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ),
            ValueKind::Binary => matches!(
                expected,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            ),
            _ => false,
        }
}

fn value_has_plain_string_map_semantics(value: &crate::ValueType) -> bool {
    use novarocks_type_contract::ValueKind;
    matches!(value.value_type().kind(),ValueKind::Map{key,value}
        if matches!(key.kind(),ValueKind::String) && matches!(value.kind(),ValueKind::String))
}

#[cfg(test)]
mod mark_join_tests;
