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

#[cfg(test)]
use crate::testkit::unit_fixture::DefinitionFixture;
use arrow_schema::{
    DECIMAL32_MAX_PRECISION, DECIMAL32_MAX_SCALE, DECIMAL64_MAX_PRECISION, DECIMAL64_MAX_SCALE,
    DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE, DECIMAL256_MAX_PRECISION, DECIMAL256_MAX_SCALE,
    DataType, Field, TimeUnit,
};
use novarocks_connector_types::ConnectorEncodedPayload;
use novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH;
use novarocks_scalar_types::{
    ArrowTypeProfile, CompileCheckpoints, CompileControlError, ValueTypeError, ValueTypeVisit,
    validate_arrow_layout_structure_with_profile_observed,
};
use std::collections::BTreeSet;

use crate::validation::ValidationContext;
use crate::{
    AggregateBinding, BoundFunction, BoundTableFunction, ConnectorReadReference, ExprKind,
    Fragment, FragmentCuts, FragmentSink, FunctionArgumentType, NodeKind, PhysicalPlan, Relation,
    RuntimeFilter, RuntimeFilterCoverage, RuntimeFilterCoverageNode, RuntimeFilterDomain, SortMode,
    UnpivotConstant, ValidationError, ValueType, WriterFinishSpec, WriterRelationSchema,
};

pub const MAX_ANNOTATIONS: usize = 4_096;
pub const MAX_ANNOTATION_KEY_BYTES: usize = 256;
pub const MAX_ANNOTATION_VALUE_BYTES: usize = 16 * 1024;
pub const MAX_ANNOTATION_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_FRAGMENT_DYNAMIC_ITEMS: usize = 4 * 1024 * 1024;
pub const MAX_FRAGMENT_DYNAMIC_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_PLAN_DYNAMIC_ITEMS: usize = 16 * 1024 * 1024;
pub const MAX_PLAN_DYNAMIC_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_PLAN_DERIVED_CUT_ITEMS: usize = 32 * 1024 * 1024;
pub const MAX_PLAN_DERIVED_CUT_BYTES: usize = 512 * 1024 * 1024;

#[derive(Clone, Copy, Debug)]
struct ResourceUsage {
    items: usize,
    bytes: usize,
    max_items: usize,
    max_bytes: usize,
}

pub(crate) struct CutResourcePreflight {
    usage: ResourceUsage,
}

#[derive(Clone, Copy)]
pub(crate) struct CutResourceUsage {
    pub(crate) items: usize,
    pub(crate) bytes: usize,
}

impl CutResourcePreflight {
    pub(crate) fn new() -> Self {
        Self {
            usage: ResourceUsage::limited(MAX_FRAGMENT_DYNAMIC_ITEMS, MAX_FRAGMENT_DYNAMIC_BYTES),
        }
    }

    pub(crate) fn add_fragment(&mut self, fragment: &Fragment, errors: &mut ValidationContext) {
        self.usage.merge(fragment_usage(fragment, errors));
    }

    pub(crate) fn add_cuts(
        &mut self,
        fragment: &Fragment,
        cuts: &FragmentCuts,
        errors: &mut ValidationContext,
    ) {
        self.usage.merge(fragment_cut_usage(fragment, cuts, errors));
    }

    /// Each original fragment type occurrence uses the caller's same two-law author.
    /// Paths, non-type diagnostics, and mandatory call requests retain Plain authors.
    pub(crate) fn add_fragment_in(
        &mut self,
        fragment: &Fragment,
        errors: &mut ValidationContext,
        _source_retained_bytes: usize,
        resources: &mut ControlResourceCounter,
        admit: &mut TypeAdmission<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), ControlResourceError> {
        self.usage.merge(fragment_usage_core(
            fragment,
            errors,
            &mut CallerTypeValidation {
                resources,
                admit,
                work,
            },
        )?);
        Ok(())
    }
    pub(crate) fn add_cuts_in(
        &mut self,
        fragment: &Fragment,
        cuts: &FragmentCuts,
        errors: &mut ValidationContext,
        _source_retained_bytes: usize,
        resources: &mut ControlResourceCounter,
        admit: &mut TypeAdmission<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), ControlResourceError> {
        self.usage.merge(fragment_cut_usage_core(
            fragment,
            cuts,
            errors,
            &mut CallerTypeValidation {
                resources,
                admit,
                work,
            },
        )?);
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn add_filter_in(
        &mut self,
        filter: &RuntimeFilter,
        path: &str,
        errors: &mut ValidationContext,
        _source_retained_bytes: usize,
        resources: &mut ControlResourceCounter,
        admit: &mut TypeAdmission<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), ControlResourceError> {
        add_runtime_filter_usage_core(
            filter,
            path,
            &mut self.usage,
            errors,
            &mut CallerTypeValidation {
                resources,
                admit,
                work,
            },
        )
    }

    /// Count sparse addresses individually and immutable backings once in the
    /// same package envelope. These are source facts, not allocation grants.
    pub(crate) fn add_constants_observed(
        &mut self,
        pools: &crate::ConstantPools,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), CompileControlError> {
        add_constant_pool_usage(pools, &mut self.usage, work)
    }
    pub(crate) fn add_unpivot_sources_observed(
        &mut self,
        fragment: &Fragment,
        pools: &crate::ConstantPools,
        limits: crate::PlanLimits,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), crate::ConstantReferenceError> {
        add_unpivot_source_usage(
            fragment,
            pools,
            limits,
            &mut self.usage,
            crate::constants::ConstantValidationMode::Plain,
            work,
        )
    }

    pub(crate) fn add_unpivot_sources_in(
        &mut self,
        fragment: &Fragment,
        pools: &crate::ConstantPools,
        limits: crate::PlanLimits,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), crate::ConstantReferenceError> {
        add_unpivot_source_usage(
            fragment,
            pools,
            limits,
            &mut self.usage,
            crate::constants::ConstantValidationMode::Caller,
            work,
        )
    }

    pub(crate) fn add_items(&mut self, count: usize) {
        self.usage.add_items(count);
    }

    pub(crate) fn add_bytes(&mut self, count: usize) {
        self.usage.add_bytes(count);
    }

    pub(crate) fn add_distribution(&mut self, distribution: &crate::Distribution) {
        add_distribution_usage(distribution, &mut self.usage);
    }

    pub(crate) fn add_filter(
        &mut self,
        filter: &RuntimeFilter,
        path: &str,
        errors: &mut ValidationContext,
    ) {
        add_runtime_filter_usage(filter, path, &mut self.usage, errors);
    }

    pub(crate) fn add_value_type(
        &mut self,
        ty: &ValueType,
        path: &str,
        errors: &mut ValidationContext,
    ) {
        validate_value_type(ty, path, &mut self.usage, errors);
    }

    /// The same original two type laws on caller-owned resource/work loans.
    /// This port owns no entry/footer or whole-Package source certificate.
    pub(crate) fn add_value_type_in(
        &mut self,
        ty: &ValueType,
        path: &str,
        errors: &mut ValidationContext,
        _source_retained_bytes: usize,
        resources: &mut ControlResourceCounter,
        admit: &mut TypeAdmission<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), ControlResourceError> {
        validate_value_type_in(
            ty,
            path,
            &mut self.usage,
            errors,
            &mut CallerTypeValidation {
                resources,
                admit,
                work,
            },
        )
    }

    pub(crate) fn validate(self, path: &str, errors: &mut ValidationContext) -> CutResourceUsage {
        let result = CutResourceUsage {
            items: self.usage.items,
            bytes: self.usage.bytes,
        };
        validate_usage(
            path,
            self.usage,
            MAX_FRAGMENT_DYNAMIC_ITEMS,
            MAX_FRAGMENT_DYNAMIC_BYTES,
            errors,
        );
        result
    }
}

impl ResourceUsage {
    const fn limited(max_items: usize, max_bytes: usize) -> Self {
        Self {
            items: 0,
            bytes: 0,
            max_items,
            max_bytes,
        }
    }

    fn add_items(&mut self, count: usize) {
        self.items = self
            .items
            .saturating_add(count)
            .min(self.max_items.saturating_add(1));
    }

    fn add_bytes(&mut self, count: usize) {
        self.bytes = self
            .bytes
            .saturating_add(count)
            .min(self.max_bytes.saturating_add(1));
    }

    fn add_item_counts<const N: usize>(&mut self, counts: [usize; N]) {
        for count in counts {
            self.add_items(count);
            if self.exhausted() {
                return;
            }
        }
    }

    fn add_byte_counts<const N: usize>(&mut self, counts: [usize; N]) {
        for count in counts {
            self.add_bytes(count);
            if self.exhausted() {
                return;
            }
        }
    }

    fn merge(&mut self, other: Self) {
        self.add_items(other.items);
        self.add_bytes(other.bytes);
    }

    const fn exhausted(self) -> bool {
        self.items > self.max_items || self.bytes > self.max_bytes
    }
}

pub(crate) fn validate_fragment_resources(fragment: &Fragment, errors: &mut ValidationContext) {
    let path = format!("fragments[{}].resources", fragment.id().get());
    let usage = fragment_usage(fragment, errors);
    validate_usage(
        &path,
        usage,
        MAX_FRAGMENT_DYNAMIC_ITEMS,
        MAX_FRAGMENT_DYNAMIC_BYTES,
        errors,
    );
}

pub(crate) fn validate_fragment_cut_resources(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    errors: &mut ValidationContext,
) {
    let usage = fragment_cut_usage(fragment, cuts, errors);
    validate_usage(
        "fragment.cuts.resources",
        usage,
        MAX_FRAGMENT_DYNAMIC_ITEMS,
        MAX_FRAGMENT_DYNAMIC_BYTES,
        errors,
    );
}

// Plain entry points keep their original scopes and diagnostic order.
fn fragment_usage(fragment: &Fragment, errors: &mut ValidationContext) -> ResourceUsage {
    match fragment_usage_core(fragment, errors, &mut PlainTypeValidation) {
        Ok(usage) => usage,
        Err(never) => match never {},
    }
}
fn fragment_cut_usage(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    errors: &mut ValidationContext,
) -> ResourceUsage {
    match fragment_cut_usage_core(fragment, cuts, errors, &mut PlainTypeValidation) {
        Ok(usage) => usage,
        Err(never) => match never {},
    }
}
fn plan_usage(plan: &PhysicalPlan, errors: &mut ValidationContext) -> ResourceUsage {
    match plan_usage_core(plan, errors, &mut PlainTypeValidation) {
        Ok(usage) => usage,
        Err(never) => match never {},
    }
}
fn add_runtime_filter_usage(
    filter: &RuntimeFilter,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
) {
    match add_runtime_filter_usage_core(filter, path, usage, errors, &mut PlainTypeValidation) {
        Ok(()) => (),
        Err(never) => match never {},
    }
}
#[cfg(test)]
fn add_aggregate_binding_usage(
    binding: &AggregateBinding,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
) {
    match add_aggregate_binding_usage_core(binding, path, usage, errors, &mut PlainTypeValidation) {
        Ok(()) => (),
        Err(never) => match never {},
    }
}

fn fragment_cut_usage_core<P: TypeValidationPolicy>(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<ResourceUsage, P::Error> {
    let prefix = format!("fragments[{}].cuts", fragment.id().get());
    let mut usage = ResourceUsage::limited(MAX_FRAGMENT_DYNAMIC_ITEMS, MAX_FRAGMENT_DYNAMIC_BYTES);
    usage.add_item_counts([cuts.inbound.len(), cuts.outbound.len()]);
    for (index, cut) in cuts.inbound.iter().enumerate() {
        if usage.exhausted() {
            break;
        }
        usage.add_items(cut.imports.len());
        match &cut.payload {
            crate::ExchangePayloadContract::Relational => {}
            crate::ExchangePayloadContract::ConnectorRoute(writer) => {
                usage.add_items(writer.fields.len())
            }
            crate::ExchangePayloadContract::PositionContribution { group, route } => {
                usage.add_items(route.fields.len());
                usage.add_bytes(group.to_bytes().len());
            }
            crate::ExchangePayloadContract::PositionShards { group, .. } => {
                usage.add_bytes(group.to_bytes().len());
            }
            crate::ExchangePayloadContract::WriterResults(writer) => {
                add_writer_result_cut_usage_core(
                    writer,
                    &format!("{prefix}.inbound[{index}].writer_result"),
                    &mut usage,
                    errors,
                    policy,
                )?
            }
            crate::ExchangePayloadContract::Summary(proof) => {
                usage.add_item_counts([
                    proof.source.values().len(),
                    proof.destination.values().len(),
                ]);
            }
        }
        usage.add_items(cut.partitioning.routing_only.len());
        usage.add_bytes(std::mem::size_of_val(
            cut.partitioning.routing_only.as_ref(),
        ));
        add_distribution_usage(&cut.partitioning.source, &mut usage);
        add_distribution_usage(&cut.partitioning.destination, &mut usage);
        for (ordinal, import) in cut.imports.iter().enumerate() {
            if usage.exhausted() {
                break;
            }
            validate_value_type_core(
                &import.source.ty,
                &format!("{prefix}.inbound[{index}].imports[{ordinal}].type"),
                &mut usage,
                errors,
                policy,
            )?;
        }
    }
    for (index, cut) in cuts.outbound.iter().enumerate() {
        if usage.exhausted() {
            break;
        }
        usage.add_item_counts([cut.projection.len(), cut.destination_imports.len()]);
        match &cut.payload {
            crate::ExchangePayloadContract::Relational => {}
            crate::ExchangePayloadContract::ConnectorRoute(writer) => {
                usage.add_items(writer.fields.len())
            }
            crate::ExchangePayloadContract::PositionContribution { group, route } => {
                usage.add_items(route.fields.len());
                usage.add_bytes(group.to_bytes().len());
            }
            crate::ExchangePayloadContract::PositionShards { group, .. } => {
                usage.add_bytes(group.to_bytes().len());
            }
            crate::ExchangePayloadContract::WriterResults(writer) => {
                add_writer_result_cut_usage_core(
                    writer,
                    &format!("{prefix}.outbound[{index}].writer_result"),
                    &mut usage,
                    errors,
                    policy,
                )?
            }
            crate::ExchangePayloadContract::Summary(proof) => {
                usage.add_item_counts([
                    proof.source.values().len(),
                    proof.destination.values().len(),
                ]);
            }
        }
        usage.add_items(cut.partitioning.routing_only.len());
        usage.add_bytes(std::mem::size_of_val(
            cut.partitioning.routing_only.as_ref(),
        ));
        add_distribution_usage(&cut.partitioning.source, &mut usage);
        add_distribution_usage(&cut.partitioning.destination, &mut usage);
        for (ordinal, value) in cut.projection.iter().enumerate() {
            if usage.exhausted() {
                break;
            }
            validate_value_type_core(
                &value.ty,
                &format!("{prefix}.outbound[{index}].projection[{ordinal}].type"),
                &mut usage,
                errors,
                policy,
            )?;
        }
        for (ordinal, import) in cut.destination_imports.iter().enumerate() {
            if usage.exhausted() {
                break;
            }
            validate_value_type_core(
                &import.source.ty,
                &format!("{prefix}.outbound[{index}].destination_imports[{ordinal}].type"),
                &mut usage,
                errors,
                policy,
            )?;
        }
    }
    usage.add_item_counts([
        cuts.runtime_filters.len(),
        cuts.runtime_filter_bindings.len(),
    ]);
    for (index, filter) in cuts.runtime_filters.iter().enumerate() {
        if usage.exhausted() {
            break;
        }
        add_runtime_filter_usage_core(
            filter,
            &format!("{prefix}.runtime_filters[{index}]"),
            &mut usage,
            errors,
            policy,
        )?;
    }
    Ok(usage)
}

fn add_writer_result_cut_usage_core<P: TypeValidationPolicy>(
    writer: &crate::WriterResultCut,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    usage.add_items(writer.fields.len());
    for (ordinal, field) in writer.fields.iter().enumerate() {
        if usage.exhausted() {
            break;
        }
        usage.add_bytes(field.name.len());
        validate_value_type_core(
            &field.ty,
            &format!("{path}.fields[{ordinal}].type"),
            usage,
            errors,
            policy,
        )?;
    }
    Ok(())
}

pub(crate) fn validate_plan_resources(plan: &PhysicalPlan, errors: &mut ValidationContext) {
    let usage = plan_usage(plan, errors);
    validate_usage(
        "resources",
        usage,
        MAX_PLAN_DYNAMIC_ITEMS,
        MAX_PLAN_DYNAMIC_BYTES,
        errors,
    );
}

/// The caller owns entry/completion and keeps the original control. The old
/// structure collector is shared; only this explicit port admits pool facts.
pub(crate) fn validate_plan_resources_observed(
    plan: &PhysicalPlan,
    errors: &mut ValidationContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), crate::ConstantReferenceError> {
    validate_plan_resources_core(
        plan,
        errors,
        crate::constants::ConstantValidationMode::Plain,
        work,
    )
}

pub(crate) fn validate_plan_resources_in(
    plan: &PhysicalPlan,
    errors: &mut ValidationContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), crate::ConstantReferenceError> {
    validate_plan_resources_core(
        plan,
        errors,
        crate::constants::ConstantValidationMode::Caller,
        work,
    )
}

fn validate_plan_resources_core(
    plan: &PhysicalPlan,
    errors: &mut ValidationContext,
    mode: crate::constants::ConstantValidationMode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), crate::ConstantReferenceError> {
    let mut usage = plan_usage(plan, errors);
    add_constant_pool_usage(plan.constants(), &mut usage, work)?;
    for fragment in plan.fragments().values() {
        // Reuse the original fragment author for its baseline. Only selected
        // consumer expansion is added to the already counted plan baseline;
        // checked retained backing remains counted once by the pool author.
        work.flush()?;
        let mut fragment_usage = fragment_usage(fragment, errors);
        work.flush()?;
        let before = fragment_usage;
        add_unpivot_source_usage(
            fragment,
            plan.constants(),
            crate::PlanLimits::FROZEN,
            &mut fragment_usage,
            mode,
            work,
        )?;
        validate_usage(
            "constants.fragment.resources",
            fragment_usage,
            MAX_FRAGMENT_DYNAMIC_ITEMS,
            MAX_FRAGMENT_DYNAMIC_BYTES,
            errors,
        );
        usage.add_items(fragment_usage.items.saturating_sub(before.items));
        usage.add_bytes(fragment_usage.bytes.saturating_sub(before.bytes));
        work.step()?;
        if usage.exhausted() {
            break;
        }
    }
    validate_usage(
        "resources",
        usage,
        MAX_PLAN_DYNAMIC_ITEMS,
        MAX_PLAN_DYNAMIC_BYTES,
        errors,
    );
    Ok(())
}

fn add_unpivot_source_usage(
    fragment: &Fragment,
    pools: &crate::ConstantPools,
    limits: crate::PlanLimits,
    usage: &mut ResourceUsage,
    mode: crate::constants::ConstantValidationMode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), crate::ConstantReferenceError> {
    if usage.exhausted() {
        return Ok(());
    }
    let resource =
        || crate::ConstantReferenceError::Control(CompileControlError::ResourceExhausted);
    let mut previous = None;
    let mut node_items = 0_usize;
    let mut node_bytes = 0_u64;
    crate::constants::visit_unpivot_constants_observed(
        fragment,
        work,
        |node, constant, output, work| {
            if crate::constants::collection_reference(constant).is_none() {
                return Ok(());
            }
            if previous != Some(node) {
                previous = Some(node);
                node_items = 0;
                node_bytes = 0;
            }
            let item_bound = limits
                .unpivot_collection_items
                .checked_sub(node_items)
                .ok_or_else(resource)?
                .min(
                    usage
                        .max_items
                        .checked_sub(usage.items)
                        .ok_or_else(resource)?,
                );
            let byte_bound = (crate::MAX_UNPIVOT_LITERAL_BYTES as u64)
                .checked_sub(node_bytes)
                .ok_or_else(resource)?
                .min(
                    u64::try_from(
                        usage
                            .max_bytes
                            .checked_sub(usage.bytes)
                            .ok_or_else(resource)?,
                    )
                    .map_err(|_| resource())?,
                );
            let selected = match mode {
                crate::constants::ConstantValidationMode::Plain => {
                    crate::constants::unpivot_collection_usage_observed(
                        pools, constant, output, item_bound, byte_bound, work,
                    )?
                }
                crate::constants::ConstantValidationMode::Caller => {
                    crate::constants::unpivot_collection_usage_in(
                        pools, constant, output, item_bound, byte_bound, work,
                    )?
                }
            };
            node_items = node_items
                .checked_add(selected.items)
                .ok_or_else(resource)?;
            node_bytes = node_bytes
                .checked_add(selected.payload_bytes)
                .ok_or_else(resource)?;
            // Preserve the original per-occurrence expansion invoice, even for
            // repeated addresses or alias pool keys. This conservative request
            // bound is separate from once-per-backing retained pool storage.
            usage.add_items(selected.items);
            usage.add_bytes(usize::try_from(selected.payload_bytes).map_err(|_| resource())?);
            work.step()?;
            Ok(())
        },
    )
}

fn plan_usage_core<P: TypeValidationPolicy>(
    plan: &PhysicalPlan,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<ResourceUsage, P::Error> {
    let mut usage = ResourceUsage::limited(MAX_PLAN_DYNAMIC_ITEMS, MAX_PLAN_DYNAMIC_BYTES);
    usage.add_item_counts([
        plan.fragments().len(),
        plan.edges().len(),
        plan.runtime_filters().len(),
        plan.annotations().len(),
        plan.write_layouts().len(),
    ]);
    for recipe in plan.write_layouts().values() {
        if usage.exhausted() {
            break;
        }
        usage.add_items(recipe.inputs().len());
        usage.add_bytes(std::mem::size_of_val(recipe.inputs()));
        add_encoded_payload_usage(recipe.payload(), &mut usage);
    }
    for fragment in plan.fragments().values() {
        if usage.exhausted() {
            break;
        }
        usage.merge(fragment_usage_core(fragment, errors, policy)?);
    }
    for edge in plan.edges().values() {
        if usage.exhausted() {
            break;
        }
        usage.add_item_counts([
            edge.source.projection.len(),
            edge.destination.receive_mapping.len(),
            edge.partitioning.routing_only.len(),
            distribution_items(&edge.partitioning.source),
            distribution_items(&edge.partitioning.destination),
        ]);
    }
    if let Some(result) = plan.result_port() {
        usage.add_item_counts([result.output.columns.len(), result.fields.len()]);
        for (index, field) in result.fields.iter().enumerate() {
            if usage.exhausted() {
                break;
            }
            usage.add_byte_counts([field.name.len(), field.alias.as_deref().map_or(0, str::len)]);
            validate_value_type_core(
                &field.ty,
                &format!("result.fields[{index}].type"),
                &mut usage,
                errors,
                policy,
            )?;
        }
    }
    for (id, filter) in plan.runtime_filters() {
        if usage.exhausted() {
            break;
        }
        add_runtime_filter_usage_core(
            filter,
            &format!("runtime_filters[{}]", id.get()),
            &mut usage,
            errors,
            policy,
        )?;
    }
    for annotation in plan.annotations() {
        if usage.exhausted() {
            break;
        }
        usage.add_byte_counts([annotation.key.len(), annotation.value.len()]);
    }
    Ok(usage)
}

fn add_constant_pool_usage(
    pools: &crate::ConstantPools,
    usage: &mut ResourceUsage,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), CompileControlError> {
    // This O(1) count occurs before any deduplication scratch allocation. It
    // shares the existing plan/package item limit with all earlier facts.
    usage.add_items(pools.entries().len());
    work.step()?;
    if usage.exhausted() {
        return Ok(());
    }
    let mut retained = BTreeSet::new();
    for pool in pools.entries().values() {
        let first = retained.insert(pool.backing_identity());
        work.step()?;
        if first {
            let facts = pool.resource_facts();
            // Rows describe addressable source items; nodes and descriptors
            // describe backing structure. The expanded validation work bound
            // is not retained data and is not charged as another item table.
            usage.add_item_counts([
                resource_count(facts.rows),
                resource_count(facts.array_nodes),
                resource_count(facts.buffer_count),
            ]);
            usage.add_byte_counts([
                resource_count(facts.retained_buffer_capacity_bytes),
                resource_count(facts.metadata_bytes),
            ]);
            work.step()?;
        }
        if usage.exhausted() {
            break;
        }
    }
    // The scratch tree is bounded by the admitted sparse table and stores
    // opaque owner retention identities, never max-ID-indexed slots or CV Eq.
    // Its allocation is not a MEM-accounted grant/free protocol.
    Ok(())
}

fn resource_count(count: u64) -> usize {
    usize::try_from(count).unwrap_or(usize::MAX)
}

fn validate_usage(
    path: &str,
    usage: ResourceUsage,
    max_items: usize,
    max_bytes: usize,
    errors: &mut ValidationContext,
) {
    if usage.items > max_items {
        errors.push(ValidationError::resource_limit(
            path,
            format!(
                "contains {} dynamic items, exceeding {max_items}",
                usage.items
            ),
        ));
    }
    if usage.bytes > max_bytes {
        errors.push(ValidationError::resource_limit(
            path,
            format!(
                "contains {} dynamic bytes, exceeding {max_bytes}",
                usage.bytes
            ),
        ));
    }
}

fn fragment_usage_core<P: TypeValidationPolicy>(
    fragment: &Fragment,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<ResourceUsage, P::Error> {
    let prefix = format!("fragments[{}]", fragment.id().get());
    let mut usage = ResourceUsage::limited(MAX_FRAGMENT_DYNAMIC_ITEMS, MAX_FRAGMENT_DYNAMIC_BYTES);
    usage.add_item_counts([
        fragment.values().len(),
        fragment.nodes().len(),
        fragment.runtime_filters().len(),
    ]);
    if let crate::StagePlacementPolicy::FollowSources { sources } = fragment.stage_placement() {
        usage.add_item_counts([sources.len()]);
        usage.add_byte_counts([sources
            .len()
            .saturating_mul(std::mem::size_of::<crate::FragmentId>())]);
    }
    // Mandatory request type validation remains the original Plain author.
    add_call_request_table_usage(fragment.call_requests(), &mut usage, errors);
    for (id, value) in fragment.values() {
        if usage.exhausted() {
            return Ok(usage);
        }
        if let crate::ValueOrigin::ConnectorField { field, .. } = &value.origin {
            add_payload_header_usage(&field.column_payload, &mut usage);
        }
        validate_value_type_core(
            &value.ty,
            &format!("{prefix}.values[{}].type", id.get()),
            &mut usage,
            errors,
            policy,
        )?;
    }
    for node in fragment.nodes().values() {
        let Some(unit) = &node.expressions else {
            continue;
        };
        usage.add_item_counts([
            unit.definitions().len(),
            unit.ports().len(),
            unit.roots().len(),
            unit.root_use_ids().len(),
            unit.control_flow().regions().len(),
            unit.control_flow().use_reference_count(),
            unit.claims().len(),
            unit.requests().len(),
            unit.control_expansions().records().len(),
        ]);
        usage.add_bytes(std::mem::size_of_val(unit.control_expansions().records()));
        if !unit.control_expansions().records().is_empty() {
            usage.add_bytes(
                unit.definitions()
                    .len()
                    .saturating_mul(std::mem::size_of::<Option<crate::ExprId>>()),
            );
        }
        for port in unit.ports() {
            usage.add_items(port.values.len());
            for (value, ty) in &port.values {
                if usage.exhausted() {
                    return Ok(usage);
                }
                validate_value_type_core(
                    ty,
                    &format!(
                        "{prefix}.nodes[{}].ports.value[{}]",
                        node.id.get(),
                        value.get()
                    ),
                    &mut usage,
                    errors,
                    policy,
                )?;
            }
        }
        for expression in unit.definitions() {
            if usage.exhausted() {
                return Ok(usage);
            }
            let path = format!(
                "{prefix}.nodes[{}].expressions[{}]",
                node.id.get(),
                expression.id.get()
            );
            validate_value_type_core(
                &expression.ty,
                &format!("{path}.type"),
                &mut usage,
                errors,
                policy,
            )?;
            add_expression_usage_core(&expression.kind, &path, &mut usage, errors, policy)?;
        }
        for claim in unit.claims().values() {
            usage.add_item_counts([
                claim.effects.environment.len(),
                claim.effects.null_behavior.strict_positions().len(),
            ]);
        }
        for request in unit.requests().values() {
            if usage.exhausted() {
                return Ok(usage);
            }
            if let Some(path) = &request.json_path {
                use novarocks_function_types::json_path::JsonPathSourceFact;
                path.visit_source_facts(|fact| {
                    policy.visit()?;
                    if usage.exhausted() {
                        return Ok(());
                    }
                    match fact {
                        JsonPathSourceFact::Storage { layout, items } => {
                            usage.add_items(items);
                            usage.add_bytes(layout.map_or(usize::MAX, |layout| layout.size()));
                        }
                        JsonPathSourceFact::ValueType(ty) => validate_value_type_core(
                            ty,
                            "requests.json_path.type",
                            &mut usage,
                            errors,
                            policy,
                        )?,
                        _ => {}
                    }
                    Ok::<_, P::Error>(())
                })?;
            }
            let result = add_call_request_usage(request, &mut usage, errors, &mut |_| {
                Ok::<(), std::convert::Infallible>(())
            });
            match result {
                Ok(()) => {}
                Err(never) => match never {},
            }
        }
    }
    for (id, node) in fragment.nodes() {
        if usage.exhausted() {
            return Ok(usage);
        }
        usage.add_item_counts([
            node.inputs.len(),
            node.required_inputs.len(),
            node.output.columns.len(),
        ]);
        add_properties_usage(&node.output_properties, &mut usage);
        for properties in &node.required_inputs {
            if usage.exhausted() {
                return Ok(usage);
            }
            add_properties_usage(properties, &mut usage);
        }
        add_node_usage_core(
            &node.kind,
            &format!("{prefix}.nodes[{}]", id.get()),
            &mut usage,
            errors,
            policy,
        )?;
    }
    usage.add_items(fragment.summaries().len());
    usage.add_bytes(std::mem::size_of_val(fragment.summaries()));
    for summary in fragment.summaries() {
        if usage.exhausted() {
            return Ok(usage);
        }
        usage.add_items(summary.columns.values().len());
    }
    add_sink_usage(fragment.sink(), &mut usage);
    Ok(usage)
}

fn add_expression_usage_core<P: TypeValidationPolicy>(
    kind: &ExprKind,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    if usage.exhausted() {
        return Ok(());
    }
    match kind {
        // The sparse reference is a leaf. Its selected payload is retained
        // by the enclosing constant table, where backing aliases are deduped.
        ExprKind::Constant(_) => {}
        ExprKind::FunctionCall { function, args } => {
            usage.add_items(args.len());
            add_function_usage_core(function, &format!("{path}.function"), usage, errors, policy)?;
        }
        ExprKind::Lambda {
            parameter_types, ..
        } => {
            usage.add_items(parameter_types.len());
            for (index, ty) in parameter_types.iter().enumerate() {
                if usage.exhausted() {
                    return Ok(());
                }
                validate_value_type_core(
                    ty,
                    &format!("{path}.parameter_types[{index}]"),
                    usage,
                    errors,
                    policy,
                )?;
            }
        }
        ExprKind::Cast { target, .. } => {
            validate_data_type_with_profile_core(
                target,
                ArrowTypeProfile::CanonicalValue,
                &format!("{path}.target"),
                usage,
                errors,
                policy,
            )?;
        }
        ExprKind::Case { when_then, .. } => usage.add_items(when_then.len().saturating_mul(2)),
        _ => {}
    };
    Ok(())
}

fn add_function_usage_core<P: TypeValidationPolicy>(
    function: &BoundFunction,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    usage.add_item_counts([
        function.argument_types.len(),
        function
            .legacy_metadata
            .as_ref()
            .map_or(0, |metadata| metadata.semantic_parameters.len()),
    ]);
    usage.add_byte_counts([
        function.function_id.as_str().len(),
        function.overload.as_str().len(),
    ]);
    add_argument_types_usage_core(&function.argument_types, path, usage, errors, policy)?;
    validate_value_type_core(
        &function.result_type,
        &format!("{path}.result_type"),
        usage,
        errors,
        policy,
    )?;
    Ok(())
}

fn add_table_function_usage_core<P: TypeValidationPolicy>(
    function: &BoundTableFunction,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    usage.add_item_counts([
        function.argument_types.len(),
        function.result_types.len(),
        function
            .legacy_metadata
            .as_ref()
            .map_or(0, |metadata| metadata.semantic_parameters.len()),
    ]);
    usage.add_byte_counts([
        function.function_id.as_str().len(),
        function.overload.as_str().len(),
    ]);
    add_argument_types_usage_core(&function.argument_types, path, usage, errors, policy)?;
    for (index, ty) in function.result_types.iter().enumerate() {
        if usage.exhausted() {
            return Ok(());
        }
        validate_value_type_core(
            ty,
            &format!("{path}.result_types[{index}]"),
            usage,
            errors,
            policy,
        )?;
    }
    Ok(())
}

fn add_argument_types_usage_core<P: TypeValidationPolicy>(
    argument_types: &[FunctionArgumentType],
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    for (index, argument) in argument_types.iter().enumerate() {
        if usage.exhausted() {
            return Ok(());
        }
        match argument {
            FunctionArgumentType::Value(ty) => validate_value_type_core(
                ty,
                &format!("{path}.argument_types[{index}]"),
                usage,
                errors,
                policy,
            )?,
            FunctionArgumentType::CandidateGroup { element_type } => validate_value_type_core(
                element_type,
                &format!("{path}.argument_types[{index}].element_type"),
                usage,
                errors,
                policy,
            )?,
            FunctionArgumentType::Lambda {
                parameter_types,
                result_type,
            } => {
                usage.add_items(parameter_types.len());
                for (parameter, ty) in parameter_types.iter().enumerate() {
                    if usage.exhausted() {
                        return Ok(());
                    }
                    validate_value_type_core(
                        ty,
                        &format!("{path}.argument_types[{index}].parameter_types[{parameter}]"),
                        usage,
                        errors,
                        policy,
                    )?;
                }
                validate_value_type_core(
                    result_type,
                    &format!("{path}.argument_types[{index}].result_type"),
                    usage,
                    errors,
                    policy,
                )?;
            }
        }
    }
    Ok(())
}

fn add_aggregate_binding_usage_core<P: TypeValidationPolicy>(
    binding: &AggregateBinding,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    add_function_usage_core(
        &binding.function,
        &format!("{path}.function"),
        usage,
        errors,
        policy,
    )?;
    if let Some(state) = &binding.merge_state {
        usage.add_bytes(state.state_format.as_str().len());
        if let Some(receipt) = &state.state_interpretation {
            usage.add_items(receipt.order_keys.len());
            usage.add_bytes(receipt.order_keys.len().saturating_mul(std::mem::size_of::<
                novarocks_scalar_types::AggregateStateOrderKey,
            >()));
        }
        validate_value_type_core(
            &state.intermediate_type,
            &format!("{path}.intermediate_type"),
            usage,
            errors,
            policy,
        )?;
    }
    Ok(())
}

fn add_node_usage_core<P: TypeValidationPolicy>(
    kind: &NodeKind,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    if usage.exhausted() {
        return Ok(());
    }
    if let Some((group_by, calls)) = kind.aggregate_contract() {
        usage.add_item_counts([group_by.len(), calls.len()]);
        for (index, call) in calls.iter().enumerate() {
            if usage.exhausted() {
                return Ok(());
            }
            usage.add_item_counts([
                call.arguments.len(),
                call.order_by.len(),
                usize::from(call.filter_root.is_some()),
            ]);
            add_aggregate_binding_usage_core(
                &call.binding,
                &format!("{path}.calls[{index}].binding"),
                usage,
                errors,
                policy,
            )?;
        }
    }
    match kind {
        NodeKind::Scan {
            relation,
            connector_outputs,
            residuals,
            ..
        } => {
            usage.add_item_counts([connector_outputs.len(), residuals.len()]);
            for (column, _) in connector_outputs {
                if usage.exhausted() {
                    return Ok(());
                }
                add_payload_header_usage(&column.column_payload, usage);
            }
            add_relation_usage_core(relation, &format!("{path}.relation"), usage, errors, policy)?;
        }
        NodeKind::Project { expressions } => usage.add_items(expressions.len()),
        NodeKind::Aggregate { .. } => {}
        NodeKind::HashJoin {
            condition,
            null_extended,
            ..
        } => usage.add_item_counts([
            condition.keys().len(),
            condition.scope_keys().map_or(0, |keys| keys.len()),
            null_extended.len(),
        ]),
        NodeKind::NestLoopJoin { null_extended, .. } => usage.add_items(null_extended.len()),
        NodeKind::Sort { order_by, mode } => {
            usage.add_items(order_by.len());
            match mode {
                SortMode::Analytic { partition_by }
                | SortMode::PartitionTopN { partition_by, .. } => {
                    usage.add_items(partition_by.len());
                }
                SortMode::Global => {}
            }
        }
        NodeKind::TopN { order_by, .. } => usage.add_items(order_by.len()),
        NodeKind::Window(spec) => {
            usage.add_item_counts([
                spec.partition_by.len(),
                spec.order_by.len(),
                spec.calls.len(),
            ]);
            for (ordinal, call) in spec.calls.iter().enumerate() {
                if usage.exhausted() {
                    return Ok(());
                }
                usage.add_item_counts([call.arguments.len(), call.order_by.len()]);
                add_function_usage_core(
                    &call.binding,
                    &format!("{path}.calls[{ordinal}].binding"),
                    usage,
                    errors,
                    policy,
                )?;
                if let Some(binding) = &call.aggregate_binding {
                    add_aggregate_binding_usage_core(
                        binding,
                        &format!("{path}.calls[{ordinal}].aggregate_binding"),
                        usage,
                        errors,
                        policy,
                    )?;
                }
            }
        }
        NodeKind::SetOp { input_mappings, .. } => {
            usage.add_items(input_mappings.len());
            for mapping in input_mappings {
                if usage.exhausted() {
                    return Ok(());
                }
                usage.add_items(mapping.len());
            }
        }
        NodeKind::SystemRelation { output_fields, .. } => {
            usage.add_items(output_fields.len());
            for field in output_fields.iter() {
                if usage.exhausted() {
                    return Ok(());
                }
                account_field(field, usage, policy)?;
            }
        }
        NodeKind::Values { rows } => {
            usage.add_items(rows.len());
            for row in rows {
                if usage.exhausted() {
                    return Ok(());
                }
                usage.add_items(row.len());
            }
        }
        NodeKind::Repeat {
            rollup_keys,
            grouping_sets,
            grouping_values,
            grouping_outputs,
        } => {
            usage.add_item_counts([
                rollup_keys.len(),
                grouping_sets.len(),
                grouping_values.len(),
                grouping_outputs.len(),
            ]);
            for set in grouping_sets {
                if usage.exhausted() {
                    return Ok(());
                }
                usage.add_items(set.len());
            }
            for output in grouping_outputs {
                if usage.exhausted() {
                    return Ok(());
                }
                usage.add_items(output.arguments.len());
            }
        }
        NodeKind::Unpivot { spec } => {
            usage.add_item_counts([
                spec.passthrough.len(),
                spec.literal_outputs.len(),
                spec.mappings.len(),
            ]);
            for mapping in &spec.mappings {
                if usage.exhausted() {
                    return Ok(());
                }
                usage.add_items(mapping.constants.len());
                for constant in &mapping.constants {
                    if usage.exhausted() {
                        return Ok(());
                    }
                    add_unpivot_constant_usage(constant, usage);
                }
            }
        }
        NodeKind::TableFunction {
            function,
            arguments,
            outputs,
            ..
        } => {
            usage.add_item_counts([arguments.len(), outputs.len()]);
            add_table_function_usage_core(
                function,
                &format!("{path}.function"),
                usage,
                errors,
                policy,
            )?;
        }
        NodeKind::AssertOneRow(spec) => match spec {
            crate::RowCountAssertionSpec::Global { subject, .. } => usage.add_bytes(subject.len()),
            crate::RowCountAssertionSpec::RecursionProbe { .. } => {}
            crate::RowCountAssertionSpec::PerKeyAtMostOne {
                declared_violation: _,
                keys,
                labels,
                message,
                applicability,
            } => {
                usage.add_item_counts([
                    keys.len(),
                    labels.len(),
                    usize::from(matches!(
                        applicability,
                        crate::AssertionApplicability::WhenTrue(_)
                    )),
                ]);
                usage.add_bytes(message.len());
                for label in labels {
                    if usage.exhausted() {
                        return Ok(());
                    }
                    usage.add_bytes(label.len());
                }
            }
        },
        NodeKind::ChangeEventExpand { events, .. } => {
            usage.add_items(events.len());
            for event in events {
                if usage.exhausted() {
                    return Ok(());
                }
                usage.add_items(event.assignments.len());
                for assignment in &event.assignments {
                    if let Some(declaration) = &assignment.write_input {
                        validate_value_type_core(&declaration.input, path, usage, errors, policy)?;
                        if let Some(storage) = &declaration.storage {
                            validate_value_type_core(storage, path, usage, errors, policy)?;
                        }
                    }
                }
            }
        }
        NodeKind::WriteLayoutKey { key_inputs, .. }
        | NodeKind::PersistentGroupingHash { key_inputs, .. } => {
            usage.add_items(key_inputs.len().saturating_add(1));
        }
        NodeKind::PositionShard(spec) => {
            usage.add_items(spec.inputs.len());
            usage.add_bytes(spec.group.to_bytes().len());
            usage.add_bytes(spec.inputs.len().saturating_mul(32));
        }
        NodeKind::ContentApply(spec) => usage.add_item_counts([
            spec.weighted_content.len(),
            spec.target_content.len(),
            spec.route_keys.len(),
            5,
        ]),
        NodeKind::ExchangeSource { imports, .. } => usage.add_items(imports.len()),
        NodeKind::TableWriter { target } => {
            usage.add_item_counts([
                target.input.len(),
                target.target_fields.len(),
                target.partial_aggregates.len(),
            ]);
            add_distribution_usage(&target.required_distribution, usage);
            add_encoded_payload_usage(&target.handle, usage);
            for (index, field) in target.target_fields.iter().enumerate() {
                if usage.exhausted() {
                    return Ok(());
                }
                usage.add_bytes(field.provider_name.len());
                validate_value_type_core(
                    &field.ty,
                    &format!("{path}.target_fields[{index}].type"),
                    usage,
                    errors,
                    policy,
                )?;
                if let Some(storage) = &field.storage_type {
                    validate_value_type_core(
                        storage,
                        &format!("{path}.target_fields[{index}].storage"),
                        usage,
                        errors,
                        policy,
                    )?;
                }
            }
            add_writer_schema_usage_core(
                &target.output_schema,
                &format!("{path}.output_schema"),
                usage,
                errors,
                policy,
            )?;
            for (index, aggregate) in target.partial_aggregates.iter().enumerate() {
                if usage.exhausted() {
                    return Ok(());
                }
                add_aggregate_binding_usage_core(
                    &aggregate.binding,
                    &format!("{path}.partial_aggregates[{index}].binding"),
                    usage,
                    errors,
                    policy,
                )?;
            }
        }
        NodeKind::TableFinish(spec) => {
            add_writer_finish_usage_core(spec, path, usage, errors, policy)?
        }
        NodeKind::Filter { .. } | NodeKind::Limit { .. } | NodeKind::GenerateSeries { .. } => {}
    };
    Ok(())
}

fn add_writer_finish_usage_core<P: TypeValidationPolicy>(
    spec: &WriterFinishSpec,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    usage.add_item_counts([
        spec.expected_target_ordinals.len(),
        spec.final_aggregates.len(),
        spec.summaries
            .iter()
            .map(|(_, columns)| columns.values().len())
            .sum(),
    ]);
    add_writer_schema_usage_core(
        &spec.input_schema,
        &format!("{path}.input_schema"),
        usage,
        errors,
        policy,
    )?;
    add_writer_schema_usage_core(
        &spec.output_schema,
        &format!("{path}.output_schema"),
        usage,
        errors,
        policy,
    )?;
    for (index, aggregate) in spec.final_aggregates.iter().enumerate() {
        if usage.exhausted() {
            return Ok(());
        }
        add_aggregate_binding_usage_core(
            &aggregate.binding,
            &format!("{path}.final_aggregates[{index}].binding"),
            usage,
            errors,
            policy,
        )?;
    }
    if let Some(grouped) = &spec.grouped_unpivot {
        usage.add_item_counts([
            grouped.statistics_target_ordinals.len(),
            grouped.literal_outputs.len(),
            grouped.mappings.len(),
        ]);
        for mapping in &grouped.mappings {
            if usage.exhausted() {
                return Ok(());
            }
            usage.add_items(mapping.constants.len());
            for constant in &mapping.constants {
                if usage.exhausted() {
                    return Ok(());
                }
                add_unpivot_constant_usage(constant, usage);
            }
        }
    }
    Ok(())
}

fn add_writer_schema_usage_core<P: TypeValidationPolicy>(
    schema: &WriterRelationSchema,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    usage.add_items(schema.fields.len());
    for (index, field) in schema.fields.iter().enumerate() {
        if usage.exhausted() {
            return Ok(());
        }
        usage.add_bytes(field.name.len());
        validate_value_type_core(
            &field.ty,
            &format!("{path}.fields[{index}].type"),
            usage,
            errors,
            policy,
        )?;
    }
    Ok(())
}

fn add_unpivot_constant_usage(_constant: &UnpivotConstant, _usage: &mut ResourceUsage) {
    // All payloads are selected addresses or expression IDs. The sole pool
    // resource author accounts retained checked backing once by identity;
    // observed constant publication accounts repeated consumer work/limits.
}

fn add_relation_usage_core<P: TypeValidationPolicy>(
    relation: &Relation,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    let (schema, guarantees, evidence_bytes, metadata_kind_bytes) = match relation {
        Relation::Data(relation) => (
            relation.schema.as_ref(),
            relation.predicate_guarantees.as_ref(),
            0,
            0,
        ),
        Relation::Metadata(relation) => (
            relation.schema.as_ref(),
            relation.predicate_guarantees.as_ref(),
            relation.coverage_evidence.len(),
            relation.kind.as_str().len(),
        ),
    };
    usage.add_item_counts([schema.len(), guarantees.len()]);
    usage.add_byte_counts([evidence_bytes, metadata_kind_bytes]);
    add_properties_usage(relation.provided_properties(), usage);
    add_read_reference_usage(relation.read(), usage);
    for (index, field) in schema.iter().enumerate() {
        if usage.exhausted() {
            return Ok(());
        }
        add_payload_header_usage(&field.column.column_payload, usage);
        validate_value_type_core(
            &field.ty,
            &format!("{path}.schema[{index}].type"),
            usage,
            errors,
            policy,
        )?;
    }
    Ok(())
}

fn add_encoded_payload_usage(payload: &ConnectorEncodedPayload, usage: &mut ResourceUsage) {
    usage.add_bytes(payload.payload().len());
    add_payload_header_usage(payload, usage);
}

// A scan references the same opaque bytes from value origins, outputs and
// relation fields. The frozen read measures the payload and the transport
// measures the serialized package. Only the header belongs to this structural
// limit. Writer payloads still use add_encoded_payload_usage.
fn add_payload_header_usage(payload: &ConnectorEncodedPayload, usage: &mut ResourceUsage) {
    usage.add_byte_counts([
        payload.header().connector_name().as_str().len(),
        payload.header().catalog().catalog_name().as_str().len(),
    ]);
}

fn add_read_reference_usage(source: &ConnectorReadReference, usage: &mut ResourceUsage) {
    usage.add_byte_counts([
        source.binding.descriptor().connector_name.as_str().len(),
        source.binding.descriptor().catalog_name.as_str().len(),
        source
            .binding
            .catalog_handle()
            .catalog_name()
            .as_str()
            .len(),
        source.input_version.as_bytes().len(),
    ]);
    add_payload_header_usage(source.relation.table(), usage);
    add_payload_header_usage(source.relation.view(), usage);
}

fn add_sink_usage(sink: &FragmentSink, usage: &mut ResourceUsage) {
    match sink {
        FragmentSink::Multicast { edges } => usage.add_items(edges.len()),
        FragmentSink::Router { routes, .. } => {
            usage.add_items(routes.len());
            for route in routes {
                if usage.exhausted() {
                    return;
                }
                usage.add_item_counts([
                    route.accepted_effects.len(),
                    route.input_mapping.len(),
                    route.requirements.colocation_keys().len(),
                    route.requirements.layout_keys().len(),
                ]);
            }
        }
        FragmentSink::RootResult(contract) => {
            if let novarocks_result_types::FrozenRootOutput::ClientRows(schema) = contract.output()
            {
                usage.add_items(schema.columns().len());
                usage.add_bytes(schema.backing_bytes());
            }
        }
        FragmentSink::Result | FragmentSink::Stream { .. } | FragmentSink::Noop => {}
    }
}

fn add_runtime_filter_usage_core<P: TypeValidationPolicy>(
    filter: &RuntimeFilter,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    if usage.exhausted() {
        return Ok(());
    }
    match &filter.domain {
        RuntimeFilterDomain::Membership { ty, .. } => {
            validate_value_type_core(ty, &format!("{path}.domain.type"), usage, errors, policy)?;
        }
        RuntimeFilterDomain::Ordered { key, .. } => {
            usage.add_items(1);
            validate_value_type_core(
                &key.ty,
                &format!("{path}.domain.key.type"),
                usage,
                errors,
                policy,
            )?;
        }
    }
    if usage.exhausted() {
        return Ok(());
    }
    add_runtime_filter_coverage_usage(
        &filter.availability_coverage,
        &format!("{path}.availability_coverage"),
        usage,
        errors,
    );
    if usage.exhausted() {
        return Ok(());
    }
    add_runtime_filter_coverage_usage(
        &filter.terminal_coverage,
        &format!("{path}.terminal_coverage"),
        usage,
        errors,
    );
    usage.add_item_counts([
        filter.equality_witnesses.len(),
        filter.producers.len(),
        filter.consumers.len(),
    ]);
    for producer in &filter.producers {
        if usage.exhausted() {
            return Ok(());
        }
        usage.add_item_counts([
            producer.endpoint.values.len(),
            producer.contribution_kinds.len(),
            producer.progress.build_edges.len(),
            producer.progress.non_build_edges.len(),
        ]);
    }
    for consumer in &filter.consumers {
        if usage.exhausted() {
            return Ok(());
        }
        usage.add_item_counts([consumer.endpoint.values.len(), consumer.capabilities.len()]);
        match &consumer.target {
            crate::RuntimeFilterConsumerTarget::ScanField { lineage, .. }
            | crate::RuntimeFilterConsumerTarget::AggregateTopNScanField { lineage, .. }
            | crate::RuntimeFilterConsumerTarget::ContentDemandScanField { lineage, .. } => {
                usage.add_items(lineage.len());
            }
            crate::RuntimeFilterConsumerTarget::JoinProbeKey { .. }
            | crate::RuntimeFilterConsumerTarget::RequiredScopeScan { .. } => {}
        }
    }
    Ok(())
}

fn add_runtime_filter_coverage_usage(
    coverage: &RuntimeFilterCoverage,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
) {
    if usage.exhausted() {
        return;
    }
    usage.add_items(coverage.nodes.len());
    if coverage.nodes.len() > errors.limits().runtime_filter_coverage_nodes {
        errors.push(ValidationError::resource_limit(
            path,
            format!(
                "contains more than {} arena nodes",
                errors.limits().runtime_filter_coverage_nodes
            ),
        ));
        return;
    }
    let mut child_references = 0_usize;
    for node in &coverage.nodes {
        if usage.exhausted() {
            return;
        }
        if let RuntimeFilterCoverageNode::AllOf { children }
        | RuntimeFilterCoverageNode::AnyOf { children } = node
        {
            child_references = child_references.saturating_add(children.len());
            if child_references > errors.limits().runtime_filter_coverage_nodes {
                errors.push(ValidationError::resource_limit(
                    path,
                    format!(
                        "contains more than {} child references",
                        errors.limits().runtime_filter_coverage_nodes
                    ),
                ));
                return;
            }
        }
    }
    usage.add_items(child_references);
}

fn add_properties_usage(properties: &crate::PhysicalProperties, usage: &mut ResourceUsage) {
    usage.add_item_counts([
        properties.ordering.len(),
        distribution_items(&properties.distribution),
    ]);
}

fn add_distribution_usage(distribution: &crate::Distribution, usage: &mut ResourceUsage) {
    usage.add_items(distribution_items(distribution));
}

fn distribution_items(distribution: &crate::Distribution) -> usize {
    distribution.value_references().count()
}

// The same type laws have two storage/observation policies. ResourceUsage
// remains the original semantic quota; it is not an owned-resource wallet.
use crate::ValidationErrorCategory;
use novarocks_scalar_types::{
    ControlOwnedResourceFacts, ControlResourceCounter, ControlResourceError,
};

type TypeAdmission<'a> =
    dyn FnMut(&ControlOwnedResourceFacts) -> Result<(), CompileControlError> + 'a;
const TYPE_USIZE_WIDTH: usize = usize::MAX.ilog10() as usize + 1;

// These closed reports charge literal and decimal output bytes, at most
// two fragments per argument plus the tail, and the existing validation
// weights per argument and decimal digit. No formatter internals are assumed.
struct TypeMessageBound {
    bytes: usize,
    work: usize,
}
const fn type_message_bound(
    bytes: usize,
    arguments: usize,
    decimal_digits: usize,
) -> TypeMessageBound {
    TypeMessageBound {
        bytes,
        work: bytes + 2 * arguments + 1 + 32 * arguments + 16 * decimal_digits,
    }
}

trait TypeValidationPolicy {
    type Error;
    fn visit(&mut self) -> Result<(), Self::Error>;
    fn message(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        message: &'static str,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error>;
    fn formatted(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        args: std::fmt::Arguments<'_>,
        bound: TypeMessageBound,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error>;
    fn logical(
        &mut self,
        ty: &ValueType,
        path: &str,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error>;
}

struct PlainTypeValidation;
impl TypeValidationPolicy for PlainTypeValidation {
    type Error = std::convert::Infallible;
    fn visit(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
    fn message(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        message: &'static str,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        errors.push(ValidationError::categorized(category, path, message));
        Ok(())
    }
    fn formatted(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        args: std::fmt::Arguments<'_>,
        _: TypeMessageBound,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        errors.push(ValidationError::categorized(
            category,
            path,
            args.to_string(),
        ));
        Ok(())
    }
    fn logical(
        &mut self,
        ty: &ValueType,
        path: &str,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        if let Err(error) = ty.validate() {
            errors.push(ValidationError::new(path, error.to_string()));
        }
        Ok(())
    }
}

struct CallerTypeValidation<'a, 'control> {
    resources: &'a mut ControlResourceCounter,
    admit: &'a mut TypeAdmission<'a>,
    work: &'a mut CompileCheckpoints<'control>,
}
impl CallerTypeValidation<'_, '_> {
    fn gate(&mut self) -> Result<(), ControlResourceError> {
        (self.admit)(&self.resources.facts()).map_err(Into::into)
    }
}

impl TypeValidationPolicy for CallerTypeValidation<'_, '_> {
    type Error = ControlResourceError;
    fn visit(&mut self) -> Result<(), Self::Error> {
        self.resources.work(1)?;
        self.gate()?;
        self.work.step().map_err(Into::into)
    }
    fn message(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        message: &'static str,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        self.formatted(
            category,
            path,
            format_args!("{message}"),
            type_message_bound(message.len(), 1, 0),
            errors,
        )
    }
    fn formatted(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        args: std::fmt::Arguments<'_>,
        bound: TypeMessageBound,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        self.resources.work(bound.work)?;
        // Combine formatter work with the helper's complete known invoice;
        // no callback or formatter runs before that single parent gate.
        errors.report_formatted_in(
            category,
            path,
            args,
            bound.bytes,
            self.resources,
            self.admit,
            self.work,
        )
    }
    fn logical(
        &mut self,
        ty: &ValueType,
        _path: &str,
        _errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        // The immutable semantic author has already validated shape and
        // domains. Observe its actual borrowed tree; metadata grants no type.
        novarocks_scalar_types::visit_value_type_observed(ty.value_type(), |visit| {
            self.resources.work(1)?;
            self.gate()?;
            self.work.step()?;
            if let novarocks_scalar_types::ValueSemanticVisit::NamedField(field) = visit {
                for _ in field.name().bytes() {
                    self.resources.work(1)?;
                    self.gate()?;
                    self.work.step()?;
                }
            }
            Ok::<_, ControlResourceError>(())
        })
    }
}

fn validate_value_type(
    ty: &ValueType,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
) {
    match validate_value_type_core(ty, path, usage, errors, &mut PlainTypeValidation) {
        Ok(()) => {}
        Err(never) => match never {},
    }
}
fn validate_value_type_in(
    ty: &ValueType,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut CallerTypeValidation<'_, '_>,
) -> Result<(), ControlResourceError> {
    validate_value_type_core(ty, path, usage, errors, policy)
}
fn validate_value_type_core<P: TypeValidationPolicy>(
    ty: &ValueType,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    validate_data_type_with_profile_core(
        ty.data_type(),
        ArrowTypeProfile::CanonicalValue,
        path,
        usage,
        errors,
        policy,
    )?;
    if !usage.exhausted() {
        policy.logical(ty, path, errors)?;
    }
    Ok(())
}
#[cfg(test)]
fn validate_data_type_core<P: TypeValidationPolicy>(
    root: &DataType,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    validate_data_type_with_profile_core(
        root,
        ArrowTypeProfile::Physical,
        path,
        usage,
        errors,
        policy,
    )
}

enum TypeWalkFailure<E> {
    Shape(ValueTypeError),
    Caller(E),
    UsageExhausted,
}

impl<E> From<ValueTypeError> for TypeWalkFailure<E> {
    fn from(error: ValueTypeError) -> Self {
        Self::Shape(error)
    }
}

fn validate_data_type_with_profile_core<P: TypeValidationPolicy>(
    root: &DataType,
    profile: ArrowTypeProfile,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    let result = validate_arrow_layout_structure_with_profile_observed(root, profile, |event| {
        if usage.exhausted() {
            return Err(TypeWalkFailure::UsageExhausted);
        }
        match event {
            ValueTypeVisit::TypeNode(data_type) => {
                usage.add_items(1);
                validate_type_node(data_type, path, usage, errors, policy)
            }
            ValueTypeVisit::Field(field) => account_field(field, usage, policy),
            ValueTypeVisit::ChildEdge(_) => Ok(()),
        }
        .map_err(TypeWalkFailure::Caller)
    });
    match result {
        Ok(()) | Err(TypeWalkFailure::UsageExhausted) => Ok(()),
        Err(TypeWalkFailure::Caller(error)) => Err(error),
        Err(TypeWalkFailure::Shape(ValueTypeError::TooDeep)) => policy.formatted(
            ValidationErrorCategory::UnsupportedCapability,
            path,
            format_args!(
                "Arrow data type exceeds the nesting depth limit of {MAX_VALUE_TYPE_DEPTH}"
            ),
            type_message_bound(
                "Arrow data type exceeds the nesting depth limit of ".len() + TYPE_USIZE_WIDTH,
                1,
                TYPE_USIZE_WIDTH,
            ),
            errors,
        ),
        Err(TypeWalkFailure::Shape(error)) => {
            let message = match error {
                ValueTypeError::InvalidType(message) => message,
                _ => "invalid Arrow carrier type",
            };
            policy.message(
                ValidationErrorCategory::StructuralInvariant,
                path,
                message,
                errors,
            )
        }
    }
}

fn validate_type_node<P: TypeValidationPolicy>(
    data_type: &DataType,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    match data_type {
        DataType::Timestamp(_, Some(timezone)) => usage.add_bytes(timezone.len()),
        DataType::FixedSizeBinary(size) | DataType::FixedSizeList(_, size) if *size < 0 => {
            policy.formatted(
                ValidationErrorCategory::StructuralInvariant,
                path,
                format_args!("Arrow fixed-size length {size} is negative"),
                type_message_bound("Arrow fixed-size length  is negative".len() + 11, 1, 11),
                errors,
            )?;
        }
        DataType::Time32(unit) if !matches!(unit, TimeUnit::Second | TimeUnit::Millisecond) => {
            policy.message(
                ValidationErrorCategory::StructuralInvariant,
                path,
                "Arrow Time32 must use second or millisecond units",
                errors,
            )?;
        }
        DataType::Time64(unit) if !matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond) => {
            policy.message(
                ValidationErrorCategory::StructuralInvariant,
                path,
                "Arrow Time64 must use microsecond or nanosecond units",
                errors,
            )?;
        }
        DataType::Struct(fields) => usage.add_items(fields.len()),
        DataType::Union(fields, _) => usage.add_items(fields.len()),
        DataType::Decimal32(precision, scale) => validate_decimal_core(
            path,
            *precision,
            *scale,
            DECIMAL32_MAX_PRECISION,
            DECIMAL32_MAX_SCALE,
            errors,
            policy,
        )?,
        DataType::Decimal64(precision, scale) => validate_decimal_core(
            path,
            *precision,
            *scale,
            DECIMAL64_MAX_PRECISION,
            DECIMAL64_MAX_SCALE,
            errors,
            policy,
        )?,
        DataType::Decimal128(precision, scale) => validate_decimal_core(
            path,
            *precision,
            *scale,
            DECIMAL128_MAX_PRECISION,
            DECIMAL128_MAX_SCALE,
            errors,
            policy,
        )?,
        DataType::Decimal256(precision, scale) => validate_decimal_core(
            path,
            *precision,
            *scale,
            DECIMAL256_MAX_PRECISION,
            DECIMAL256_MAX_SCALE,
            errors,
            policy,
        )?,
        _ => {}
    }
    policy.visit()
}

fn account_field<P: TypeValidationPolicy>(
    field: &Field,
    usage: &mut ResourceUsage,
    policy: &mut P,
) -> Result<(), P::Error> {
    policy.visit()?;
    usage.add_bytes(field.name().len());
    usage.add_items(field.metadata().len());
    // Arrow 60 Metadata iterates actual ordered entries, independent of any
    // previously discarded source HashMap capacity.
    for (key, value) in field.metadata() {
        if usage.exhausted() {
            break;
        }
        policy.visit()?;
        usage.add_byte_counts([key.len(), value.len()]);
    }
    Ok(())
}

fn validate_decimal_core<P: TypeValidationPolicy>(
    path: &str,
    precision: u8,
    scale: i8,
    max_precision: u8,
    max_scale: i8,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    if precision == 0 || precision > max_precision || scale < -max_scale || scale > max_scale {
        policy.formatted(ValidationErrorCategory::StructuralInvariant, path,
            format_args!("Arrow decimal precision/scale ({precision}, {scale}) is outside 1..={max_precision} and -{max_scale}..={max_scale}"),
            // Two u8 and three i8 formatted occurrences, including signs.
            type_message_bound("Arrow decimal precision/scale (, ) is outside 1..= and -..=".len() + 2 * 3 + 3 * 4, 5, 2 * 3 + 3 * 4), errors)?;
    }
    Ok(())
}

// Source and immutable request storage are counted separately. These public
// structural ceilings are not allocator/MEM grants or a BTree node peak model.
fn validate_call_request_type_with<E>(
    ty: &ValueType,
    path: &str,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    observe: &mut impl FnMut(bool) -> Result<(), E>,
) -> Result<(), E> {
    if usage.exhausted() {
        return Ok(());
    }
    // This is the original bounded type author, including its own scratch.
    // Bracketing it does not claim cooperation inside that opaque delegate.
    observe(true)?;
    validate_value_type(ty, path, usage, errors);
    if usage.exhausted() {
        return Ok(());
    }
    observe(false)?;
    observe(true)
}

fn add_call_request_usage<E>(
    request: &crate::PhysicalCallRequest,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    observe: &mut impl FnMut(bool) -> Result<(), E>,
) -> Result<(), E> {
    use novarocks_function_types::{FunctionArgument, FunctionCandidate};
    usage.add_items(request.arguments.len());
    usage.add_bytes(request.arguments.len().saturating_mul(std::mem::size_of::<
        FunctionArgument<crate::ConstantReference>,
    >()));
    for argument in &request.arguments {
        if usage.exhausted() {
            return Ok(());
        }
        observe(false)?;
        match argument {
            FunctionArgument::Value { value_type, .. } => {
                validate_call_request_type_with(
                    value_type,
                    "requests.argument.type",
                    usage,
                    errors,
                    observe,
                )?;
            }
            FunctionArgument::CandidateGroup {
                element_type,
                members,
            } => {
                usage.add_items(members.len());
                usage.add_bytes(members.len().saturating_mul(std::mem::size_of::<
                    FunctionCandidate<crate::ConstantReference>,
                >()));
                validate_call_request_type_with(
                    element_type,
                    "requests.candidates.element_type",
                    usage,
                    errors,
                    observe,
                )?;
                for member in members {
                    if usage.exhausted() {
                        return Ok(());
                    }
                    observe(false)?;
                    validate_call_request_type_with(
                        &member.value_type,
                        "requests.candidates.member.type",
                        usage,
                        errors,
                        observe,
                    )?;
                }
            }
            FunctionArgument::Lambda {
                parameter_types,
                result_type,
            } => {
                usage.add_items(parameter_types.len());
                usage.add_bytes(
                    parameter_types
                        .len()
                        .saturating_mul(std::mem::size_of::<ValueType>()),
                );
                for ty in parameter_types {
                    if usage.exhausted() {
                        return Ok(());
                    }
                    observe(false)?;
                    validate_call_request_type_with(
                        ty,
                        "requests.lambda.parameter",
                        usage,
                        errors,
                        observe,
                    )?;
                }
                validate_call_request_type_with(
                    result_type,
                    "requests.lambda.result",
                    usage,
                    errors,
                    observe,
                )?;
            }
        }
    }
    if let Some(ty) = &request.expected_result_type {
        validate_call_request_type_with(ty, "requests.constraint.type", usage, errors, observe)?;
    }
    Ok(())
}

fn add_call_request_table_usage(
    requests: &crate::FragmentCallRequests,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
) {
    let result = add_call_request_table_usage_with(requests, usage, errors, &mut |_| {
        Ok::<(), std::convert::Infallible>(())
    });
    match result {
        Ok(()) => {}
        Err(never) => match never {},
    }
}

fn add_call_request_table_usage_with<E>(
    requests: &crate::FragmentCallRequests,
    usage: &mut ResourceUsage,
    errors: &mut ValidationContext,
    observe: &mut impl FnMut(bool) -> Result<(), E>,
) -> Result<(), E> {
    usage.add_items(requests.entries().len());
    usage.add_bytes(
        requests
            .entries()
            .len()
            .saturating_mul(std::mem::size_of::<(
                crate::PhysicalCallSite,
                crate::PhysicalCallRequest,
            )>()),
    );
    for request in requests.entries().values() {
        if usage.exhausted() {
            return Ok(());
        }
        observe(false)?;
        add_call_request_usage(request, usage, errors, observe)?;
    }
    Ok(())
}
pub(crate) fn validate_call_request_source_observed(
    requests: &[(crate::PhysicalCallSite, crate::PhysicalCallRequest)],
    capacity: usize,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), crate::CallRequestError> {
    let mut errors = ValidationContext::new();
    let mut usage = ResourceUsage::limited(MAX_FRAGMENT_DYNAMIC_ITEMS, MAX_FRAGMENT_DYNAMIC_BYTES);
    usage.add_items(requests.len());
    // The caller's original Vec capacity coexists with the destination table.
    usage.add_bytes(
        capacity
            .saturating_add(requests.len())
            .saturating_mul(std::mem::size_of::<(
                crate::PhysicalCallSite,
                crate::PhysicalCallRequest,
            )>()),
    );
    for (_, request) in requests {
        if usage.exhausted() {
            break;
        }
        work.step()?;
        add_call_request_usage(request, &mut usage, &mut errors, &mut |opaque| {
            if opaque { work.flush() } else { work.step() }
        })?;
    }
    if usage.exhausted() {
        return Err(CompileControlError::ResourceExhausted.into());
    }
    if !errors.is_empty() {
        return Err(crate::CallRequestError::Structure(
            crate::ValidationErrors::from_collector(errors),
        ));
    }
    Ok(())
}
pub(crate) fn validate_call_request_table_observed(
    requests: &crate::FragmentCallRequests,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), crate::CallRequestError> {
    let mut errors = ValidationContext::new();
    let mut usage = ResourceUsage::limited(MAX_FRAGMENT_DYNAMIC_ITEMS, MAX_FRAGMENT_DYNAMIC_BYTES);
    add_call_request_table_usage_with(requests, &mut usage, &mut errors, &mut |opaque| {
        if opaque { work.flush() } else { work.step() }
    })?;
    if usage.exhausted() {
        return Err(CompileControlError::ResourceExhausted.into());
    }
    if !errors.is_empty() {
        return Err(crate::CallRequestError::Structure(
            crate::ValidationErrors::from_collector(errors),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
