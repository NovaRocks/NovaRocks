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

//! Original checked Package roots and authored occurrence IDs. These views
//! own only loan/ID buffers; stable writer inputs are built in a second stage.
//! All new backing requests and actual visitor steps are admitted before work.
//! Source union invoices and complete-package/host-memory admission remain
//! with the composer. Request bounds do not grant opaque allocator CPU.

use super::type_sources::{
    PackageTypeChannel, PackageTypeOccurrence, PackageTypeOwner, PackageTypeSource,
    PackageTypeSourceSink, visit_package_type_sources_admitted_in,
};
use crate::physical_type_v2::{BorrowedFieldTypeRoot, WriterTypeSource};
use arrow::datatypes::Field;
use novarocks_connector_types::ConnectorWriteRecipeDraft;
use novarocks_physical_plan as p;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, ControlResourceError, PureCompileControl,
    owned_resources::vec::{self as growth, VecPushGrowthFacts},
};
use std::{alloc::Layout, fmt, mem::size_of, ops::Range, sync::Arc};

#[derive(Debug)]
pub enum TypeViewError {
    Control(CompileControlError),
    SourceModel(&'static str),
    InvalidSource(&'static str),
}
impl From<CompileControlError> for TypeViewError {
    fn from(cause: CompileControlError) -> Self {
        Self::Control(cause)
    }
}
impl From<ControlResourceError> for TypeViewError {
    fn from(error: ControlResourceError) -> Self {
        match error {
            ControlResourceError::Control(cause) => Self::Control(cause),
            ControlResourceError::SourceModel(message) => Self::SourceModel(message),
        }
    }
}
impl fmt::Display for TypeViewError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(cause) => cause.fmt(f),
            Self::SourceModel(message) | Self::InvalidSource(message) => f.write_str(message),
        }
    }
}
impl std::error::Error for TypeViewError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(source) => Some(source),
            Self::SourceModel(_) | Self::InvalidSource(_) => None,
        }
    }
}
fn add(a: usize, b: usize) -> Result<usize, TypeViewError> {
    a.checked_add(b)
        .ok_or(CompileControlError::ResourceExhausted.into())
}
fn mul(a: usize, b: usize) -> Result<usize, TypeViewError> {
    a.checked_mul(b)
        .ok_or(CompileControlError::ResourceExhausted.into())
}
fn id(position: usize) -> Result<u32, TypeViewError> {
    u32::try_from(position).map_err(|_| CompileControlError::ResourceExhausted.into())
}

/// Exact extension of an actual input Vec. Capturing this layout requests
/// nothing; all buffers for one source header are admitted together first.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SourceInputReserve<'source> {
    element: Layout,
    len: usize,
    capacity: usize,
    additional: usize,
    next_len: usize,
    old_backing: Option<Layout>,
    requested_backing: Option<Layout>,
    admitted_floor: Option<TypeViewFacts>,
    admitted_package: Option<&'source p::FragmentPackage>,
}
pub(crate) fn capture_source_input_reserve<'source, T>(
    source: &Vec<T>,
    additional: usize,
) -> Result<SourceInputReserve<'source>, TypeViewError> {
    let next_len = add(source.len(), additional)?;
    let capacity = source.capacity();
    let old_backing = if size_of::<T>() == 0 || capacity == 0 {
        None
    } else {
        Some(Layout::array::<T>(capacity).map_err(|_| CompileControlError::ResourceExhausted)?)
    };
    let requested_backing = if size_of::<T>() == 0 || next_len <= capacity {
        None
    } else {
        Some(Layout::array::<T>(next_len).map_err(|_| CompileControlError::ResourceExhausted)?)
    };
    Ok(SourceInputReserve {
        element: Layout::new::<T>(),
        len: source.len(),
        capacity,
        additional,
        next_len,
        old_backing,
        requested_backing,
        admitted_floor: None,
        admitted_package: None,
    })
}

/// The same future exact reserves, extended as source headers become known.
/// Each extension replaces this batch's contribution by its checked delta;
/// final reserves consume the admitted records without billing them again.
pub(crate) struct SourceInputPrefix<'source, 'control, const N: usize> {
    requests: [SourceInputReserve<'source>; N],
    package: &'source p::FragmentPackage,
    control: &'control dyn PureCompileControl,
    floor: TypeViewFacts,
}
fn input_contribution(
    old_backing: Option<Layout>,
    requested_backing: Option<Layout>,
) -> Result<(usize, usize, usize), TypeViewError> {
    match requested_backing {
        None => Ok((0, 0, 0)),
        Some(layout) => {
            let bytes = layout.size();
            let old = old_backing.map_or(0, |layout| layout.size());
            Ok((1, bytes, add(128, mul(add(bytes, old)?, 4)?)?))
        }
    }
}
impl<'source, 'control, const N: usize> SourceInputPrefix<'source, 'control, N> {
    #[cfg(test)]
    #[cfg(test)]
    #[cfg(test)]
    pub(crate) fn new_in(
        requests: [SourceInputReserve<'source>; N],
        budget: &mut TypeViewBudget<'source, 'control, '_>,
        work: &CompileCheckpoints<'control>,
    ) -> Result<Self, TypeViewError> {
        Self::new_with_work_in(requests, 0, budget, work)
    }
    pub(crate) fn new_with_work_in(
        mut requests: [SourceInputReserve<'source>; N],
        completed_work_upper_bound: usize,
        budget: &mut TypeViewBudget<'source, 'control, '_>,
        work: &CompileCheckpoints<'control>,
    ) -> Result<Self, TypeViewError> {
        budget.check(budget.package, work)?;
        budget.admit_input_reserves_in(&mut requests, completed_work_upper_bound)?;
        Ok(Self {
            requests,
            package: budget.package,
            control: work.control(),
            floor: budget.facts(),
        })
    }
    fn check(
        &self,
        budget: &TypeViewBudget<'source, '_, '_>,
        work: &CompileCheckpoints<'_>,
    ) -> Result<(), TypeViewError> {
        budget.check(self.package, work)?;
        if !std::ptr::addr_eq(self.control, work.control()) {
            return Err(TypeViewError::InvalidSource(
                "source input prefix uses a different caller control",
            ));
        }
        budget.require_collection_floor(self.floor)
    }
    #[cfg(test)]
    pub(crate) fn extend_in(
        &mut self,
        requests: [SourceInputReserve<'source>; N],
        budget: &mut TypeViewBudget<'source, '_, '_>,
        work: &CompileCheckpoints<'_>,
    ) -> Result<(), TypeViewError> {
        self.extend_with_work_in(requests, 0, budget, work)
    }
    pub(crate) fn extend_with_work_in(
        &mut self,
        mut requests: [SourceInputReserve<'source>; N],
        additional_completed_work_upper_bound: usize,
        budget: &mut TypeViewBudget<'source, '_, '_>,
        work: &CompileCheckpoints<'_>,
    ) -> Result<(), TypeViewError> {
        self.check(budget, work)?;
        let mut delta = (0, 0, 0);
        for (old, new) in self.requests.iter().zip(&requests) {
            if new.admitted_floor.is_some()
                || old.element != new.element
                || old.len != new.len
                || old.capacity != new.capacity
                || old.old_backing != new.old_backing
                || new.additional < old.additional
            {
                return Err(TypeViewError::InvalidSource(
                    "source input prefix changed its original Vec geometry",
                ));
            }
            let before = input_contribution(old.old_backing, old.requested_backing)?;
            let after = input_contribution(new.old_backing, new.requested_backing)?;
            let difference = |a: usize, b: usize| {
                a.checked_sub(b).ok_or(TypeViewError::InvalidSource(
                    "source input prefix contribution decreased",
                ))
            };
            delta.0 = add(delta.0, difference(after.0, before.0)?)?;
            delta.1 = add(delta.1, difference(after.1, before.1)?)?;
            delta.2 = add(delta.2, difference(after.2, before.2)?)?;
        }
        budget.facts.allocation_requests_upper_bound =
            add(budget.facts.allocation_requests_upper_bound, delta.0)?;
        budget.facts.allocation_request_bytes_upper_bound =
            add(budget.facts.allocation_request_bytes_upper_bound, delta.1)?;
        budget.facts.cumulative_work_upper_bound = add(
            budget.facts.cumulative_work_upper_bound,
            add(delta.2, additional_completed_work_upper_bound)?,
        )?;
        budget.update_coexisting_request_bytes()?;
        budget.gate()?;
        for request in &mut requests {
            request.admitted_floor = Some(budget.facts());
            request.admitted_package = Some(budget.package);
        }
        self.requests = requests;
        self.floor = budget.facts();
        Ok(())
    }
    pub(crate) fn finish_in(
        self,
        budget: &TypeViewBudget<'source, '_, '_>,
        work: &CompileCheckpoints<'_>,
    ) -> Result<[SourceInputReserve<'source>; N], TypeViewError> {
        self.check(budget, work)?;
        Ok(self.requests)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct TypeViewLimits {
    pub max_occurrences: usize,
    pub max_value_roots: usize,
    pub max_field_roots: usize,
    pub max_writer_recipes: usize,
    pub max_allocation_requests: usize,
    pub max_allocation_request_bytes: usize,
    pub max_coexisting_source_and_request_bytes: usize,
    pub max_work: usize,
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct TypeViewFacts {
    pub occurrence_count: usize,
    pub value_root_count: usize,
    pub field_root_count: usize,
    pub writer_recipe_count: usize,
    pub allocation_requests_upper_bound: usize,
    pub allocation_request_bytes_upper_bound: usize,
    pub coexisting_source_and_request_bytes_upper_bound: usize,
    pub cumulative_work_upper_bound: usize,
}

/// One child contribution, retained across collection and input loan creation.
/// Prefix facts replace this child's previous snapshot at the real parent;
/// source B is the parent's exact original union, never an independent wallet.
pub(crate) struct TypeViewBudget<'source, 'control, 'parent> {
    package: &'source p::FragmentPackage,
    control: &'control dyn PureCompileControl,
    admission: Option<(usize, TypeViewLimits)>,
    facts: TypeViewFacts,
    admit: &'parent mut dyn FnMut(&TypeViewFacts) -> Result<(), CompileControlError>,
}
impl<'source, 'control, 'parent> TypeViewBudget<'source, 'control, 'parent> {
    #[cfg(test)]
    pub(crate) fn new_in(
        package: &'source p::FragmentPackage,
        source_retained_bytes: usize,
        limits: TypeViewLimits,
        admit: &'parent mut dyn FnMut(&TypeViewFacts) -> Result<(), CompileControlError>,
        work: &CompileCheckpoints<'control>,
    ) -> Result<Self, TypeViewError> {
        if source_retained_bytes < size_of::<p::FragmentPackage>() {
            return Err(CompileControlError::ResourceExhausted.into());
        }
        Self::from_original_in(package, Some((source_retained_bytes, limits)), admit, work)
    }

    /// Collect concrete source loans and their local allocation facts without
    /// pricing the original package. Its existing owner retains that backing.
    pub(crate) fn new_input_derived_in(
        package: &'source p::FragmentPackage,
        admit: &'parent mut dyn FnMut(&TypeViewFacts) -> Result<(), CompileControlError>,
        work: &CompileCheckpoints<'control>,
    ) -> Result<Self, TypeViewError> {
        Self::from_original_in(package, None, admit, work)
    }

    fn from_original_in(
        package: &'source p::FragmentPackage,
        admission: Option<(usize, TypeViewLimits)>,
        admit: &'parent mut dyn FnMut(&TypeViewFacts) -> Result<(), CompileControlError>,
        work: &CompileCheckpoints<'control>,
    ) -> Result<Self, TypeViewError> {
        let mut model = Self {
            package,
            control: work.control(),
            admission,
            facts: TypeViewFacts {
                coexisting_source_and_request_bytes_upper_bound: admission
                    .map_or(0, |(source, _)| source),
                ..TypeViewFacts::default()
            },
            admit,
        };
        model.gate()?;
        Ok(model)
    }
    pub(crate) fn facts(&self) -> TypeViewFacts {
        self.facts
    }
    fn require_collection_floor(&self, floor: TypeViewFacts) -> Result<(), TypeViewError> {
        let current = self.facts;
        if current.occurrence_count < floor.occurrence_count
            || current.value_root_count < floor.value_root_count
            || current.field_root_count < floor.field_root_count
            || current.writer_recipe_count < floor.writer_recipe_count
            || current.allocation_requests_upper_bound < floor.allocation_requests_upper_bound
            || current.allocation_request_bytes_upper_bound
                < floor.allocation_request_bytes_upper_bound
            || current.coexisting_source_and_request_bytes_upper_bound
                < floor.coexisting_source_and_request_bytes_upper_bound
            || current.cumulative_work_upper_bound < floor.cumulative_work_upper_bound
        {
            return Err(TypeViewError::InvalidSource(
                "writer type loans omit the captured collection contribution",
            ));
        }
        Ok(())
    }
    fn gate(&mut self) -> Result<(), TypeViewError> {
        let f = self.facts;
        if let Some((_, limits)) = self.admission
            && (f.occurrence_count > limits.max_occurrences
                || f.value_root_count > limits.max_value_roots
                || f.field_root_count > limits.max_field_roots
                || f.writer_recipe_count > limits.max_writer_recipes
                || f.allocation_requests_upper_bound > limits.max_allocation_requests
                || f.allocation_request_bytes_upper_bound > limits.max_allocation_request_bytes
                || f.coexisting_source_and_request_bytes_upper_bound
                    > limits.max_coexisting_source_and_request_bytes
                || f.cumulative_work_upper_bound > limits.max_work)
        {
            return Err(CompileControlError::ResourceExhausted.into());
        }
        (self.admit)(&f)?;
        Ok(())
    }
    pub(crate) fn check(
        &self,
        package: &p::FragmentPackage,
        work: &CompileCheckpoints<'_>,
    ) -> Result<(), TypeViewError> {
        if !std::ptr::eq(self.package, package) || !std::ptr::addr_eq(self.control, work.control())
        {
            return Err(TypeViewError::InvalidSource(
                "type views use a different package or caller control",
            ));
        }
        Ok(())
    }
    fn request(&mut self, facts: VecPushGrowthFacts) -> Result<(), TypeViewError> {
        // Actual grows and future exact batches share one contribution author.
        // These closed loan/ID elements have no arbitrary owned Drop body.
        let (requests, bytes, work) =
            input_contribution(facts.old_backing, facts.requested_backing)?;
        self.facts.allocation_requests_upper_bound =
            add(self.facts.allocation_requests_upper_bound, requests)?;
        self.facts.allocation_request_bytes_upper_bound =
            add(self.facts.allocation_request_bytes_upper_bound, bytes)?;
        self.facts.cumulative_work_upper_bound = add(self.facts.cumulative_work_upper_bound, work)?;
        self.update_coexisting_request_bytes()
    }
    fn update_coexisting_request_bytes(&mut self) -> Result<(), TypeViewError> {
        let source = self.admission.map_or(0, |(source, _)| source);
        self.facts.coexisting_source_and_request_bytes_upper_bound =
            add(source, self.facts.allocation_request_bytes_upper_bound)?;
        Ok(())
    }
    pub(crate) fn before_steps(&mut self, count: usize) -> Result<(), TypeViewError> {
        self.facts.cumulative_work_upper_bound =
            add(self.facts.cumulative_work_upper_bound, count)?;
        self.gate()
    }
    /// Charge all exact buffers captured for this original source header
    /// before the first reserve or completed lookup. No element is copied.
    pub(crate) fn admit_input_reserves_in(
        &mut self,
        requests: &mut [SourceInputReserve<'source>],
        completed_work_upper_bound: usize,
    ) -> Result<(), TypeViewError> {
        for request in requests.iter() {
            if request.admitted_floor.is_some() {
                return Err(TypeViewError::InvalidSource(
                    "source input request is already admitted",
                ));
            }
            self.request(VecPushGrowthFacts {
                next_len: request.next_len,
                requested_capacity: request.next_len.max(request.capacity),
                old_backing: request.old_backing,
                requested_backing: request.requested_backing,
            })?;
        }
        self.before_steps(completed_work_upper_bound)?;
        for request in requests {
            request.admitted_floor = Some(self.facts);
            request.admitted_package = Some(self.package);
        }
        Ok(())
    }
    /// Perform an already admitted exact reserve on the same actual Vec
    /// geometry. Closed borrowed/ID elements stay with their source author.
    pub(crate) fn reserve_input_in<T>(
        &mut self,
        source: &mut Vec<T>,
        captured: SourceInputReserve<'source>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), TypeViewError> {
        self.check(self.package, work)?;
        let floor = captured.admitted_floor.ok_or(TypeViewError::InvalidSource(
            "source input reserve was not admitted",
        ))?;
        if !captured
            .admitted_package
            .is_some_and(|package| std::ptr::eq(package, self.package))
        {
            return Err(TypeViewError::InvalidSource(
                "source input reserve belongs to another package",
            ));
        }
        self.require_collection_floor(floor)?;
        let actual = capture_source_input_reserve(source, captured.additional)?;
        if actual.len != captured.len
            || actual.element != captured.element
            || actual.capacity != captured.capacity
            || actual.next_len != captured.next_len
            || actual.old_backing != captured.old_backing
            || actual.requested_backing != captured.requested_backing
        {
            return Err(TypeViewError::InvalidSource(
                "source input Vec changed after its request capture",
            ));
        }
        self.gate()?;
        if captured.requested_backing.is_some() {
            work.flush()?;
            let reserved = source.try_reserve_exact(captured.additional);
            if reserved.is_ok() {
                work.step()?;
            }
            crate::allocation_exit_v2::reserve_exit::<TypeViewError>(reserved, work)?;
        }
        Ok(())
    }
    fn reserve<T>(
        &mut self,
        rows: &mut Vec<T>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), TypeViewError> {
        // The real growth geometry has already been added together with all
        // other requests for this capture before any completed callback.
        growth::reserve_for_push_in(rows, &mut |_| self.gate(), work)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TypeRootReference {
    Value(u32),
    Field(u32),
    SourceField(u32),
    /// A Cast borrows only its target carrier. Its ID is the previously
    /// captured expression Value root; the original Cast validator owns equality.
    CastCarrier {
        expression_value_type_id: u32,
    },
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct TypeOccurrenceRow<'source> {
    pub occurrence: PackageTypeOccurrence,
    pub root: TypeRootReference,
    pub source: PackageTypeSource<'source>,
}
struct WriterRoots<'source> {
    node: p::NodeId,
    recipe: &'source ConnectorWriteRecipeDraft,
    field_ids: Range<usize>,
}

/// Movable owned ID/loan buffers, with no references into their own storage.
/// The package objects remain original loans, including each repeated FVT.
pub(crate) struct PackageTypeViews<'source> {
    package: &'source p::FragmentPackage,
    control: &'source dyn PureCompileControl,
    collection_floor: TypeViewFacts,
    occurrences: Vec<TypeOccurrenceRow<'source>>,
    // Keep traversal order and original loans intact. Break ties by source position.
    by_occurrence: Vec<usize>,
    values: Vec<(u32, &'source p::ValueType)>,
    fields: Vec<BorrowedFieldTypeRoot<'source>>,
    source_fields: Vec<(u32, &'source Arc<Field>)>,
    writer_value_ids: Vec<u32>,
    writer_field_ids: Vec<u32>,
    writer_roots: Vec<WriterRoots<'source>>,
}
impl<'source> PackageTypeViews<'source> {
    #[cfg(test)]
    pub(crate) fn occurrences(&self) -> &[TypeOccurrenceRow<'source>] {
        &self.occurrences
    }
    pub(crate) fn values(&self) -> &[(u32, &'source p::ValueType)] {
        &self.values
    }
    pub(crate) fn fields(&self) -> &[BorrowedFieldTypeRoot<'source>] {
        &self.fields
    }
    pub(crate) fn source_fields(&self) -> &[(u32, &'source Arc<Field>)] {
        &self.source_fields
    }
    pub(crate) fn source_field_root_for_in(
        &self,
        occurrence: PackageTypeOccurrence,
        original: &Arc<Field>,
        budget: &mut TypeViewBudget<'source, '_, '_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<u32, TypeViewError> {
        self.root_for_in(occurrence, budget, work, |row| {
            match (row.root, row.source) {
                (TypeRootReference::SourceField(id), PackageTypeSource::SourceField(field))
                    if std::ptr::eq(field, original) =>
                {
                    Ok(id)
                }
                _ => Err(TypeViewError::InvalidSource(
                    "source field occurrence differs from its original source owner",
                )),
            }
        })
    }
    pub(crate) fn check_package_in(
        &self,
        package: &p::FragmentPackage,
        budget: &TypeViewBudget<'source, '_, '_>,
        work: &CompileCheckpoints<'_>,
    ) -> Result<(), TypeViewError> {
        budget.check(package, work)?;
        if !std::ptr::eq(self.package, package) || !std::ptr::addr_eq(self.control, work.control())
        {
            return Err(TypeViewError::InvalidSource(
                "type source views belong to another package or caller control",
            ));
        }
        budget.require_collection_floor(self.collection_floor)
    }
    /// Find a full root by the exact stored occurrence and original FVT
    /// address. Equal types and repeated pointers cannot choose another ID.
    /// Lookup comparisons acquire their whole numerical contribution before
    /// the first completed observation, without an index or dense-ID scratch.
    pub(crate) fn value_root_for_in(
        &self,
        occurrence: PackageTypeOccurrence,
        expected_original: &p::ValueType,
        budget: &mut TypeViewBudget<'source, '_, '_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<u32, TypeViewError> {
        self.root_for_in(occurrence, budget, work, |row| {
            let (TypeRootReference::Value(id), PackageTypeSource::Value(original)) =
                (row.root, row.source)
            else {
                return Err(TypeViewError::InvalidSource(
                    "type occurrence is not a complete Value root",
                ));
            };
            if !std::ptr::eq(original, expected_original) {
                return Err(TypeViewError::InvalidSource(
                    "type occurrence uses a different original Value type",
                ));
            }
            Ok(id)
        })
    }
    /// Schema inputs retain the exact original Arc loan and strict Field root.
    /// An equal Field or another occurrence cannot select this namespace ID.
    pub(crate) fn field_root_for_in(
        &self,
        occurrence: PackageTypeOccurrence,
        expected_original: &Arc<Field>,
        budget: &mut TypeViewBudget<'source, '_, '_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<u32, TypeViewError> {
        self.root_for_in(occurrence, budget, work, |row| {
            let original = match row.source {
                PackageTypeSource::StrictField(field)
                | PackageTypeSource::ExecutionField { field, .. } => field,
                _ => {
                    return Err(TypeViewError::InvalidSource(
                        "type occurrence is not a Field root",
                    ));
                }
            };
            let TypeRootReference::Field(id) = row.root else {
                return Err(TypeViewError::InvalidSource(
                    "type occurrence is not a strict Field root",
                ));
            };
            if !std::ptr::eq(original, expected_original) {
                return Err(TypeViewError::InvalidSource(
                    "type occurrence uses a different original Field loan",
                ));
            }
            Ok(id)
        })
    }
    fn root_for_in(
        &self,
        occurrence: PackageTypeOccurrence,
        budget: &mut TypeViewBudget<'source, '_, '_>,
        work: &mut CompileCheckpoints<'_>,
        validate: impl Fn(&TypeOccurrenceRow<'source>) -> Result<u32, TypeViewError>,
    ) -> Result<u32, TypeViewError> {
        self.check_package_in(self.package, budget, work)?;
        let mut low = 0;
        let mut high = self.by_occurrence.len();
        // Lower bound, then at most two comparisons and one completed match.
        budget.before_steps((usize::BITS - high.leading_zeros()) as usize + 3)?;
        while low < high {
            let mid = low + (high - low) / 2;
            let row = &self.occurrences[self.by_occurrence[mid]];
            if row.occurrence < occurrence {
                low = mid + 1;
            } else {
                high = mid;
            }
            work.step()?;
        }
        let mut found = None;
        for &i in &self.by_occurrence[low..] {
            let row = &self.occurrences[i];
            let matches = row.occurrence == occurrence;
            work.step()?;
            if !matches {
                break;
            }
            let id = validate(row)?;
            if found.replace(id).is_some() {
                return Err(TypeViewError::InvalidSource(
                    "type occurrence root is ambiguous",
                ));
            }
            work.step()?;
        }
        found.ok_or(TypeViewError::InvalidSource(
            "type occurrence root is absent",
        ))
    }
    /// A separate owned input Vec borrows stable ID slices from these views.
    /// It is a local compose input, never stored back in its borrowed owner.
    pub(crate) fn writer_sources_in<'views>(
        &'views self,
        budget: &mut TypeViewBudget<'source, '_, '_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Vec<WriterTypeSource<'views>>, TypeViewError> {
        budget.check(self.package, work)?;
        budget.require_collection_floor(self.collection_floor)?;
        if !std::ptr::addr_eq(self.control, work.control()) {
            return Err(TypeViewError::InvalidSource(
                "writer type loans use a different caller control",
            ));
        }
        let mut sources = Vec::new();
        let mut position = 0;
        for (node, recipe) in self.package.writes() {
            // Header comparisons and the loan-buffer push are known before
            // the first completed observation for this input.
            let request = growth::push_growth(&sources)?;
            budget.request(request)?;
            budget.before_steps(4)?;
            let range = if let Some(group) = self.writer_roots.get(position)
                && group.node == *node
            {
                if !std::ptr::eq(group.recipe, recipe)
                    || group.field_ids.len() != recipe.input().field_count()
                {
                    return Err(TypeViewError::InvalidSource(
                        "writer type occurrence group differs from its original recipe",
                    ));
                }
                position += 1;
                group.field_ids.clone()
            } else {
                if recipe.input().field_count() != 0 {
                    return Err(TypeViewError::InvalidSource(
                        "writer type occurrence group is absent",
                    ));
                }
                0..0
            };
            work.step()?;
            budget.reserve(&mut sources, work)?;
            sources.push(WriterTypeSource::new_with_value_ids(
                recipe,
                &self.writer_field_ids[range.clone()],
                &self.writer_value_ids[range],
            ));
            work.step()?;
        }
        budget.before_steps(1)?;
        let complete = position == self.writer_roots.len();
        work.step()?;
        if !complete {
            return Err(TypeViewError::InvalidSource(
                "writer type occurrence group is unconsumed",
            ));
        }
        Ok(sources)
    }
}

struct Capture<'source, 'budget, 'control, 'parent> {
    views: PackageTypeViews<'source>,
    budget: &'budget mut TypeViewBudget<'source, 'control, 'parent>,
    next_field_id: usize,
}
impl<'source> PackageTypeSourceSink<'source, TypeViewError> for Capture<'source, '_, '_, '_> {
    fn capture(
        &mut self,
        occurrence: PackageTypeOccurrence,
        source: PackageTypeSource<'source>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), TypeViewError> {
        let row_growth = growth::push_growth(&self.views.occurrences)?;
        self.budget.request(row_growth)?;
        self.budget.facts.occurrence_count = row_growth.next_len;
        let root;
        match source {
            PackageTypeSource::MissingReadSchema => {
                return Err(TypeViewError::InvalidSource(
                    "frozen read must provide complete execution schema and independent source facts",
                ));
            }
            PackageTypeSource::Value(value) => {
                let request = growth::push_growth(&self.views.values)?;
                root = TypeRootReference::Value(id(self.views.values.len())?);
                self.budget.request(request)?;
                self.budget.facts.value_root_count = request.next_len;
                self.budget.before_steps(2)?;
                self.budget.reserve(&mut self.views.occurrences, work)?;
                self.budget.reserve(&mut self.views.values, work)?;
                self.views
                    .values
                    .push((id(self.views.values.len())?, value));
            }
            PackageTypeSource::SourceField(field) => {
                let request = growth::push_growth(&self.views.source_fields)?;
                self.budget.request(request)?;
                self.budget.facts.field_root_count = add(self.budget.facts.field_root_count, 1)?;
                let field_id = id(self.next_field_id)?;
                root = TypeRootReference::SourceField(field_id);
                self.budget.before_steps(2)?;
                self.budget.reserve(&mut self.views.occurrences, work)?;
                self.budget.reserve(&mut self.views.source_fields, work)?;
                self.views.source_fields.push((field_id, field));
                self.next_field_id = add(self.next_field_id, 1)?;
            }
            PackageTypeSource::StrictField(field)
            | PackageTypeSource::ExecutionField { field, .. } => {
                let value_type_id =
                    match source {
                        PackageTypeSource::ExecutionField { value, .. } => {
                            let previous = self.views.occurrences.last().ok_or(
                                TypeViewError::InvalidSource(
                                    "execution field has no preceding Value root",
                                ),
                            )?;
                            let (
                                TypeRootReference::Value(value_id),
                                PackageTypeSource::Value(original),
                            ) = (previous.root, previous.source)
                            else {
                                return Err(TypeViewError::InvalidSource(
                                    "execution field Value root is absent",
                                ));
                            };
                            let PackageTypeChannel::Field(ordinal) = occurrence.channel else {
                                return Err(TypeViewError::InvalidSource(
                                    "execution field has no occurrence ordinal",
                                ));
                            };
                            if previous.occurrence.owner != occurrence.owner
                                || previous.occurrence.channel
                                    != PackageTypeChannel::ScanExecutionValue(ordinal)
                                || !std::ptr::eq(original, value)
                            {
                                return Err(TypeViewError::InvalidSource(
                                    "execution field uses another Value occurrence",
                                ));
                            }
                            Some(value_id)
                        }
                        _ => None,
                    };
                let request = growth::push_growth(&self.views.fields)?;
                let field_id = id(self.next_field_id)?;
                root = TypeRootReference::Field(field_id);
                self.budget.request(request)?;
                self.budget.facts.field_root_count = add(self.budget.facts.field_root_count, 1)?;
                self.budget.before_steps(2)?;
                self.budget.reserve(&mut self.views.occurrences, work)?;
                self.budget.reserve(&mut self.views.fields, work)?;
                self.views.fields.push(BorrowedFieldTypeRoot {
                    id: field_id,
                    field,
                    value_type_id,
                });
                self.next_field_id = add(self.next_field_id, 1)?;
            }
            PackageTypeSource::Carrier => {
                let previous =
                    self.views
                        .occurrences
                        .last()
                        .ok_or(TypeViewError::InvalidSource(
                            "Cast expression Value root is absent",
                        ))?;
                let TypeRootReference::Value(expression_value_type_id) = previous.root else {
                    return Err(TypeViewError::InvalidSource(
                        "Cast expression root is not a complete Value type",
                    ));
                };
                if previous.occurrence.owner != occurrence.owner
                    || previous.occurrence.channel != PackageTypeChannel::Value
                    || !matches!(occurrence.owner, PackageTypeOwner::Expression { .. })
                    || occurrence.channel != PackageTypeChannel::CastTarget
                {
                    return Err(TypeViewError::InvalidSource(
                        "Cast target is not adjacent to its original expression Value root",
                    ));
                }
                root = TypeRootReference::CastCarrier {
                    expression_value_type_id,
                };
                self.budget.before_steps(2)?;
                self.budget.reserve(&mut self.views.occurrences, work)?;
            }
            PackageTypeSource::WriterField {
                recipe,
                role,
                ordinal,
                binding,
            } => {
                if occurrence.channel != (PackageTypeChannel::WriterField { role, ordinal }) {
                    return Err(TypeViewError::InvalidSource(
                        "writer field coordinates differ from its type occurrence",
                    ));
                }
                let PackageTypeOwner::Recipe(node) = occurrence.owner else {
                    return Err(TypeViewError::InvalidSource(
                        "writer field has no original recipe owner",
                    ));
                };
                let field_id = id(self.next_field_id)?;
                root = TypeRootReference::SourceField(field_id);
                let execution = binding
                    .execution_type()
                    .ok_or(TypeViewError::InvalidSource(
                        "writer source lacks its frozen complete execution binding",
                    ))?;
                let value_id = id(self.views.values.len())?;
                self.budget
                    .request(growth::push_growth(&self.views.values)?)?;
                self.budget
                    .request(growth::push_growth(&self.views.writer_value_ids)?)?;
                self.budget.facts.value_root_count = add(self.budget.facts.value_root_count, 1)?;
                let is_new = self
                    .views
                    .writer_roots
                    .last()
                    .is_none_or(|group| group.node != node);
                let ids_growth = growth::push_growth(&self.views.writer_field_ids)?;
                self.budget.request(ids_growth)?;
                if is_new {
                    let groups_growth = growth::push_growth(&self.views.writer_roots)?;
                    self.budget.request(groups_growth)?;
                }
                self.budget.facts.field_root_count = add(self.budget.facts.field_root_count, 1)?;
                // The full checked writes map includes empty shapes as well;
                // reserve its original namespace cardinality once, no guessed count.
                self.budget.facts.writer_recipe_count = self.views.package.writes().len();
                self.budget.before_steps(6)?;
                self.budget.reserve(&mut self.views.occurrences, work)?;
                self.budget
                    .reserve(&mut self.views.writer_field_ids, work)?;
                self.budget.reserve(&mut self.views.values, work)?;
                self.budget
                    .reserve(&mut self.views.writer_value_ids, work)?;
                self.views.values.push((value_id, execution));
                self.views.writer_value_ids.push(value_id);
                if is_new {
                    self.budget.reserve(&mut self.views.writer_roots, work)?;
                    let begin = self.views.writer_field_ids.len();
                    self.views.writer_roots.push(WriterRoots {
                        node,
                        recipe,
                        field_ids: begin..begin,
                    });
                }
                let group =
                    self.views
                        .writer_roots
                        .last_mut()
                        .ok_or(TypeViewError::InvalidSource(
                            "writer group was not captured",
                        ))?;
                if !std::ptr::eq(group.recipe, recipe) {
                    return Err(TypeViewError::InvalidSource(
                        "writer field changed its original recipe owner",
                    ));
                }
                self.views.writer_field_ids.push(field_id);
                group.field_ids.end = self.views.writer_field_ids.len();
                self.next_field_id = add(self.next_field_id, 1)?;
            }
        }
        self.views.occurrences.push(TypeOccurrenceRow {
            occurrence,
            root,
            source,
        });
        work.step()?;
        Ok(())
    }
    fn before_completed(&mut self) -> Result<(), TypeViewError> {
        self.budget.before_steps(1)
    }
}

pub(crate) fn collect_package_type_views_in<'source>(
    budget: &mut TypeViewBudget<'source, 'source, '_>,
    work: &mut CompileCheckpoints<'source>,
) -> Result<PackageTypeViews<'source>, TypeViewError> {
    budget.check(budget.package, work)?;
    // This full namespace count is known even for zero-field writer recipes,
    // before the first namespace or root is observed by the original visitor.
    budget.facts.writer_recipe_count = budget.package.writes().len();
    budget.gate()?;
    let views = PackageTypeViews {
        package: budget.package,
        control: work.control(),
        collection_floor: TypeViewFacts::default(),
        occurrences: Vec::new(),
        by_occurrence: Vec::new(),
        values: Vec::new(),
        fields: Vec::new(),
        source_fields: Vec::new(),
        writer_value_ids: Vec::new(),
        writer_field_ids: Vec::new(),
        writer_roots: Vec::new(),
    };
    let package = budget.package;
    let mut capture = Capture {
        views,
        budget,
        next_field_id: 0,
    };
    visit_package_type_sources_admitted_in(package, &mut capture, work)?;
    let rows = &capture.views.occurrences;
    let index = &mut capture.views.by_occurrence;
    let mut request = capture_source_input_reserve(index, rows.len())?;
    capture
        .budget
        .admit_input_reserves_in(std::slice::from_mut(&mut request), rows.len())?;
    capture.budget.reserve_input_in(index, request, work)?;
    for i in 0..rows.len() {
        index.push(i);
        work.step()?;
    }
    crate::value_type_table::resources::sort_by_id_work_observed(
        index,
        |&i| (rows[i].occurrence, i),
        &mut || -> Result<(), TypeViewError> {
            capture.budget.before_steps(1)?;
            work.step()?;
            Ok(())
        },
    )?;
    capture.views.collection_floor = capture.budget.facts();
    Ok(capture.views)
}

#[cfg(test)]
mod tests;
