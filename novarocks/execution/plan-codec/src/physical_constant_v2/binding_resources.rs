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

//! Admit borrowed exact binding comparisons before entering their original
//! owner. The source invoice continues to cover the original retained pool.

use super::PhysicalConstantCodecError;
use crate::physical_type_v2::TypeCodecError;
use arrow::datatypes::{DataType, Field};
use novarocks_constant_types::ConstantPool;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, NR_LOGICAL_TYPE_KEY, ValueTypeVisit,
    validate_value_type_structure_observed,
};
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
pub(super) struct ConstantBindingResourceFacts {
    work_upper_bound: usize,
    /// The caller must follow this SAME immutable-Arc branch. Pointer equality
    /// proves the whole Field identical, but never skips the FVT comparison.
    pub(super) compare_full_field: bool,
}
impl ConstantBindingResourceFacts {
    pub(super) const fn work_upper_bound(&self) -> usize {
        self.work_upper_bound
    }
}

fn shape(message: &'static str) -> TypeCodecError {
    TypeCodecError::InvalidShape(message)
}
fn add(a: usize, b: usize) -> Result<usize, TypeCodecError> {
    a.checked_add(b)
        .ok_or_else(|| shape("constant binding resource sum overflow"))
}
fn mul(a: usize, b: usize) -> Result<usize, TypeCodecError> {
    a.checked_mul(b)
        .ok_or_else(|| shape("constant binding resource product overflow"))
}
fn cap(bound: usize, limit: usize) -> Result<(), TypeCodecError> {
    if bound > limit {
        return Err(shape("constant binding work envelope exceeded"));
    }
    Ok(())
}

// One numerical contribution on the original caller meter. Plain retains its
// completed-operation error order; the caller path gates known work first.
type Admit<'a> = dyn FnMut(usize) -> Result<(), CompileControlError> + 'a;
struct Admission<'borrow, 'callback> {
    parent: Option<&'borrow mut Admit<'callback>>,
}
impl Admission<'_, '_> {
    fn numeric<T>(&self, result: Result<T, TypeCodecError>) -> Result<T, TypeCodecError> {
        if self.parent.is_some() {
            result.map_err(|_| CompileControlError::ResourceExhausted.into())
        } else {
            result
        }
    }
    fn known(&mut self, bound: usize, limit: usize) -> Result<(), TypeCodecError> {
        if let Some(parent) = &mut self.parent {
            if bound > limit {
                return Err(CompileControlError::ResourceExhausted.into());
            }
            parent(bound)?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Metrics {
    types: usize,
    fields: usize,
    edges: usize,
    entries: usize,
    value_bytes: usize,
    /// Field events precede the sole walker's logical-domain lookup. The root
    /// Field is compared directly and therefore has no walker lookup.
    logical_probes: usize,
    model_visits: usize,
}
impl Metrics {
    fn field(
        &mut self,
        field: &Field,
        logical_probe: bool,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), TypeCodecError> {
        self.fields = add(self.fields, 1)?;
        self.entries = add(self.entries, field.metadata().len())?;
        self.value_bytes = add(self.value_bytes, field.name().len())?;
        if logical_probe {
            // Comparing to the fixed annotation key visits at most this many
            // bytes per candidate, regardless of actual metadata key length.
            self.logical_probes = add(self.logical_probes, field.metadata().len())?;
        }
        for (key, value) in field.metadata() {
            self.value_bytes = add(self.value_bytes, add(key.len(), value.len())?)?;
            work.step()?;
        }
        Ok(())
    }

    fn bound(&self) -> Result<usize, TypeCodecError> {
        // Ordered metadata entries, type parameters, and names are compared
        // by length then bytes. A successful length check bounds both operands
        // by the observed side. Keep allowance for the original field/type
        // comparison and its work checkpoints.
        let bytes = mul(4, self.value_bytes)?;
        let probes = mul(self.logical_probes, NR_LOGICAL_TYPE_KEY.len() + 1)?;
        let entries = mul(8, self.entries)?;
        let headers = add(
            add(mul(4, self.types)?, mul(8, self.fields)?)?,
            mul(2, self.edges)?,
        )?;
        add(
            self.model_visits,
            add(add(bytes, probes)?, add(entries, headers)?)?,
        )
    }

    fn observe(
        &mut self,
        event: ValueTypeVisit<'_>,
        limit: usize,
        admission: &mut Admission<'_, '_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), TypeCodecError> {
        let opaque_boundary = matches!(
            event,
            ValueTypeVisit::Field(_) | ValueTypeVisit::ChildEdge(_)
        );
        match event {
            ValueTypeVisit::TypeNode(ty) => {
                self.types = admission.numeric(add(self.types, 1))?;
                if let DataType::Timestamp(_, Some(zone)) = ty {
                    self.value_bytes = admission.numeric(add(self.value_bytes, zone.len()))?;
                }
            }
            ValueTypeVisit::ChildEdge(_) => self.edges = admission.numeric(add(self.edges, 1))?,
            ValueTypeVisit::Field(field) => self.field(field, true, work)?,
        }
        self.model_visits = admission.numeric(add(self.model_visits, 1))?;
        let bound = admission.numeric(self.bound())?;
        admission.known(bound, limit)?;
        let admitted = cap(bound, limit);
        // One completed constant-size numerical/event operation. This is not
        // a synthetic loop representing predicted bytes or future library work.
        work.step()?;
        admitted?;
        if opaque_boundary {
            // The shared walk performs field_logical_type immediately after
            // this callback. Admit that opaque probe, then observe its actual
            // exit at the following ChildEdge event or ordinary tail.
            work.flush()?;
        }
        Ok(())
    }
}

/// Both shapes are original checked owners. The shared fixed path cursor
/// supplies topology and Field events; no cloned types, shadow grammar, map
/// bucket table or heap-backed pending traversal is introduced. The caller
/// owns ordinary/success finish and the ensuing exact comparison operations.
pub(super) fn preflight_constant_binding_resources(
    pool: &ConstantPool,
    expected_field: &Arc<Field>,
    source_retained_bytes: usize,
    max_work: usize,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ConstantBindingResourceFacts, PhysicalConstantCodecError> {
    preflight_core(
        pool,
        expected_field,
        source_retained_bytes,
        max_work,
        &mut Admission { parent: None },
        work,
    )
}

pub(super) fn preflight_constant_binding_resources_in(
    pool: &ConstantPool,
    expected_field: &Arc<Field>,
    source_retained_bytes: usize,
    max_work: usize,
    admit: &mut Admit<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ConstantBindingResourceFacts, PhysicalConstantCodecError> {
    preflight_core(
        pool,
        expected_field,
        source_retained_bytes,
        max_work,
        &mut Admission {
            parent: Some(admit),
        },
        work,
    )
}

fn preflight_core(
    pool: &ConstantPool,
    expected_field: &Arc<Field>,
    source_retained_bytes: usize,
    max_work: usize,
    admission: &mut Admission<'_, '_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ConstantBindingResourceFacts, PhysicalConstantCodecError> {
    work.flush()?;
    let retained = usize::try_from(pool.resource_facts().retained_buffer_capacity_bytes)
        .map_err(|_| shape("constant binding source retention is not representable"))?;
    let covers_pool = source_retained_bytes >= retained;
    work.step()?;
    if !covers_pool {
        return Err(shape("constant binding source invoice omits checked pool backing").into());
    }
    let mut metrics = Metrics::default();
    validate_value_type_structure_observed::<TypeCodecError>(
        pool.value_type().data_type(),
        |event| metrics.observe(event, max_work, admission, work),
    )?;
    let compare_full_field = !Arc::ptr_eq(pool.field_ref(), expected_field);
    if admission.parent.is_none() {
        work.step()?;
    }
    if compare_full_field {
        metrics.field(pool.field(), false, work)?;
        metrics.model_visits = admission.numeric(add(metrics.model_visits, 1))?;
        let bound = admission.numeric(metrics.bound())?;
        admission.known(bound, max_work)?;
        let admitted = cap(bound, max_work);
        if admission.parent.is_some() {
            work.step()?;
        }
        work.step()?;
        admitted?;
        validate_value_type_structure_observed::<TypeCodecError>(
            pool.field().data_type(),
            |event| metrics.observe(event, max_work, admission, work),
        )?;
    }
    if admission.parent.is_some() && !compare_full_field {
        work.step()?;
    }
    let work_upper_bound = admission.numeric(metrics.bound())?;
    admission.known(work_upper_bound, max_work)?;
    work.flush()?;
    Ok(ConstantBindingResourceFacts {
        work_upper_bound,
        compare_full_field,
    })
}

#[cfg(test)]
mod tests;
