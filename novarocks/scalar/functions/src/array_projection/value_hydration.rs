// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Value-layer events retain the existing construction observer's ownership.
use super::{ArrayNormalizationStep, ArrayPathStep, ArrayProjectionFailure};
use arrow_array::ArrayRef;
use novarocks_type_contract::{TypedValueBinding, ValueTypeStorageLifetime};
use novarocks_value_arrays::{
    ValueFailure,
    decode::ValueConversionContext,
    hydrate::{HydrateEvent, HydrateOptions, HydratePathStep, HydratePlan},
};

pub fn value_failure<E: From<ArrayProjectionFailure>>(error: ValueFailure<E>) -> E {
    match error {
        ValueFailure::Caller(error) => error,
        ValueFailure::Value(source) => E::from(ArrayProjectionFailure::Value(source)),
    }
}

/// Convert only structure facts. Long value work goes directly to the actual
/// caller control checkpoint, not the metadata construction profile.
pub fn observe_value_hydration<E>(
    event: HydrateEvent<'_>,
    observe: &mut impl for<'a> FnMut(ArrayNormalizationStep<'a>) -> Result<(), E>,
) -> Result<(), E> {
    let mut path_storage = [ArrayPathStep::ListItem; novarocks_type_contract::MAX_VALUE_TYPE_DEPTH];
    let convert_path = |path: &[HydratePathStep], storage: &mut [ArrayPathStep]| {
        for (input, output) in path.iter().zip(storage) {
            *output = match input {
                HydratePathStep::ListItem => ArrayPathStep::ListItem,
                HydratePathStep::UnionField(id) => ArrayPathStep::UnionField(*id),
                HydratePathStep::StructField(i) => ArrayPathStep::StructField(*i),
                HydratePathStep::MapKey => ArrayPathStep::MapKey,
                HydratePathStep::MapValue => ArrayPathStep::MapValue,
            };
        }
    };
    match event {
        HydrateEvent::InspectDictionaryRows {
            source,
            row_start,
            row_count,
        } => observe(ArrayNormalizationStep::InspectDictionaryRows {
            source,
            row_start,
            row_count,
        }),
        HydrateEvent::InspectType(ty) => observe(ArrayNormalizationStep::InspectType(ty)),
        HydrateEvent::InspectField(field) => observe(ArrayNormalizationStep::InspectField {
            source: field,
            name: field.name(),
        }),
        HydrateEvent::SliceArray {
            source,
            offset,
            length,
        } => observe(ArrayNormalizationStep::SliceArray {
            source,
            offset,
            length,
        }),
        HydrateEvent::RebuildArray {
            path,
            source,
            target,
        } => {
            convert_path(path, &mut path_storage);
            observe(ArrayNormalizationStep::RebuildArray {
                path: &path_storage[..path.len()],
                source,
                target,
            })
        }
        HydrateEvent::RebuildType { source, .. } => {
            observe(ArrayNormalizationStep::RebuildType { source })
        }
        HydrateEvent::RebuildField { source, target, .. } => {
            observe(ArrayNormalizationStep::RebuildField {
                source,
                target,
                name: source.name(),
            })
        }
        // The parent Map array observation already covers its entries wrapper.
        HydrateEvent::MapEntries { .. } => Ok(()),
        HydrateEvent::ValueStructure { path, event } => {
            convert_path(path, &mut path_storage);
            observe(ArrayNormalizationStep::ValueStructure {
                path: &path_storage[..path.len()],
                event,
            })
        }
        HydrateEvent::OpaqueOperationFinished => {
            observe(ArrayNormalizationStep::OpaqueOperationFinished)
        }
    }
}

/// The caller supplies its operation context and real creation/source custody.
/// Growth remains the caller's existing capacity policy; it is never translated
/// to one metadata request per payload buffer.
pub fn normalize_typed_array_plain_observed<E, F>(
    source: &ArrayRef,
    binding: &TypedValueBinding,
    context: &mut ValueConversionContext,
    storage: &ValueTypeStorageLifetime,
    growth: &mut novarocks_value_arrays::control::Growth<'_, E>,
    work: &mut novarocks_value_arrays::control::Work<'_, E>,
    observe: &mut F,
) -> Result<ArrayRef, E>
where
    E: From<ArrayProjectionFailure>,
    F: for<'a> FnMut(ArrayNormalizationStep<'a>) -> Result<(), E>,
{
    let mut observer = |event: HydrateEvent<'_>| observe_value_hydration(event, observe);
    let plan = HydratePlan::plan_with_options_and_storage_observed(
        source,
        binding,
        HydrateOptions::default(),
        context,
        storage,
        &mut |_, _| false,
        growth,
        work,
        &mut observer,
    )
    .map_err(value_failure)?;
    plan.require_complete()
        .map_err(|source| E::from(ArrayProjectionFailure::Value(source)))?;
    plan.execute_observed(context, growth, work, &mut observer)
        .map_err(value_failure)
}

/// Hydrate only the physical rows already selected at the original expression
/// Slot. The caller supplied the actual allocator and has already kept its
/// source owner. The normalization body and Arrow stock model are shared with
/// the other existing hydration entrances.
pub fn normalize_selected_expression_container(
    selected: &ArrayRef,
    target: &crate::FunctionValueType,
    allocator: Option<&std::sync::Arc<dyn crate::AggregateStateAllocator>>,
    control: &dyn crate::KernelEvaluationControl,
) -> Result<ArrayRef, crate::KernelFailure> {
    use crate::{
        EvaluationCheckpoints, KernelFailure, SourceBackingOwner,
        opaque_memory::OpaqueRetainedCharge, retain_source_backing,
    };
    use std::{cell::RefCell, sync::Arc};
    let observe_work = |work: &mut EvaluationCheckpoints<'_>, units| {
        if units == 0 {
            return work.flush();
        }
        for _ in 0..units {
            work.step()?;
        }
        Ok(())
    };
    let charge = allocator
        .cloned()
        .map(OpaqueRetainedCharge::try_new)
        .transpose()?;
    let charge = RefCell::new(charge);
    let work = RefCell::new(EvaluationCheckpoints::new(control));
    let reserve = |bytes: usize| -> Result<(), KernelFailure> {
        work.borrow_mut().flush()?;
        if let Some(admitted) = &mut *charge.borrow_mut()
            && bytes != 0
        {
            let total = admitted
                .bytes()
                .checked_add(bytes)
                .ok_or(KernelFailure::ResourceExhausted)?;
            let mut reservation = admitted.reserve_operation(bytes)?;
            admitted.reconcile_under_reservation(total, &mut reservation)?;
        }
        Ok(())
    };
    let mut growth = |layout: std::alloc::Layout| reserve(layout.size());
    let mut step = |units| observe_work(&mut work.borrow_mut(), units);
    let mut observe = |event: HydrateEvent<'_>| {
        observe_value_hydration(event, &mut |step| {
            super::observe_array_normalization_construction(
                step,
                &mut |layout| reserve(layout.size()),
                &mut |bound| {
                    observe_work(&mut work.borrow_mut(), bound.work_upper)?;
                    reserve(bound.bytes_upper)
                },
                &mut |units| observe_work(&mut work.borrow_mut(), units),
            )
        })
    };
    let mut conversions = ValueConversionContext::default();
    let plan = HydratePlan::plan_with_options_observed(
        selected,
        target.typed_binding(),
        HydrateOptions {
            projection:
                novarocks_value_arrays::hydrate::HydrateProjection::PermissivePhysicalNullability {
                    project_byte_layouts: false,
                },
            ..HydrateOptions::default()
        },
        &mut conversions,
        &mut |_, _| false,
        &mut growth,
        &mut step,
        &mut observe,
    )
    .map_err(value_failure::<KernelFailure>)?;
    plan.require_complete()
        .map_err(KernelFailure::from_domain)?;
    let execution_scratch =
        plan.requirements()
            .execution_scratch
            .iter()
            .try_fold(0usize, |total, layout| {
                total
                    .checked_add(layout.size())
                    .ok_or(KernelFailure::ResourceExhausted)
            })?;
    let result = plan
        .execute_observed(&mut conversions, &mut growth, &mut step, &mut observe)
        .map_err(value_failure::<KernelFailure>)?;
    drop(plan);
    drop(conversions);
    work.into_inner().finish()?;
    if let (Some(host), Some(mut charge)) = (allocator, charge.into_inner()) {
        // The plan's explicit execution scratch has retired. Keep the
        // remaining admitted structure and payload upper bound with aliases.
        let retained = charge
            .bytes()
            .checked_sub(execution_scratch)
            .ok_or_else(|| {
                crate::kernel_control::internal("container projection scratch exceeded its charge")
            })?;
        {
            let mut no_growth = charge.reserve_operation(0)?;
            charge.reconcile_under_reservation(retained, &mut no_growth)?;
        }
        let owner = SourceBackingOwner::try_from_owned(charge, Arc::clone(host), control)?;
        retain_source_backing(result, &owner, control)
    } else {
        Ok(result)
    }
}
