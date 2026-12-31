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

use super::{checkpoint_at, invariant, original, shared, vector};
use crate::{
    exec::{
        hash_table::{
            allocation::AggregateAllocator,
            partition_keys::{
                CanonicalTupleStorage, CanonicalTupleView, OccurrenceRows, prepare_canonical_tuple,
                prepare_canonical_tuple_with_byte_layout_projection,
            },
        },
        pipeline::operator::InputConstructionOwner,
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use arrow::{array::ArrayRef, datatypes::DataType};
use novarocks_scalar_types::{FunctionValueType, KeyRelation, ValueTypeStorageLifetime};
use novarocks_value_arrays::{
    ByteLayout, ValueViolation,
    batch::{OwnedPreparedBytes, PreparedBytes},
    decode::ValueConversionContext,
    reachability::{ReachableRows, SelectionSet},
};
use std::{ops::Range, sync::Arc};

/// SQL matching policy, independent of the signed nullable input declaration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NullPolicy {
    /// A logical NULL does not participate in this equality index.
    Unmatchable,
    /// NULL is one equality class (GROUP BY or null-safe equality).
    Equal,
}
/// Equality is selected for each signed column before entering its row loop.
/// Content identity always includes the root NULL class.
// Design: ADR-0223 (docs/adr/ADR-0223-result-content-identity-and-deterministic-fingerprints.md)
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum KeyEquality {
    SqlGrouping(NullPolicy),
    Variant(NullPolicy),
    IeeeFloat,
    ResultContent,
}
impl KeyEquality {
    fn null_policy(self) -> NullPolicy {
        match self {
            Self::SqlGrouping(nulls) | Self::Variant(nulls) => nulls,
            Self::IeeeFloat => NullPolicy::Unmatchable,
            Self::ResultContent => NullPolicy::Equal,
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum IndexPurpose {
    KeyIds,
    PresenceOnly,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) struct KeyId(pub(super) usize);
impl KeyId {
    pub(crate) fn index(self) -> usize {
        self.0
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum KeyStrategy {
    Fixed,
    Bytes,
    Composite,
    Canonical,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ComplexKeyMode {
    Physical,
    Temporal,
    Zoned,
    UnorderedMap,
    Variant,
}

impl ComplexKeyMode {
    fn from_declaration(
        declaration: &novarocks_scalar_types::ValueTypeRef,
        unordered_maps: bool,
        variant_keys: bool,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        use novarocks_scalar_types::{
            TemporalType, ValueKind, ValueSemanticVisit, visit_value_type_observed,
        };

        let mut mode = Self::Physical;
        visit_value_type_observed(declaration, |event| {
            checkpoint()?;
            if let ValueSemanticVisit::Node(value) = event {
                if mode == Self::Variant {
                    return Ok(());
                }
                if variant_keys
                    && matches!(
                        value.kind(),
                        ValueKind::Nominal(novarocks_scalar_types::ValueLogicalType::Variant)
                    )
                {
                    mode = Self::Variant;
                    return Ok(());
                }
                if unordered_maps && matches!(value.kind(), ValueKind::Map { .. }) {
                    mode = Self::UnorderedMap;
                }
                if mode == Self::UnorderedMap {
                    return Ok(());
                }
                mode = match value.temporal() {
                    Some(
                        TemporalType::TimeWithTimeZone(_) | TemporalType::TimestampWithTimeZone(_),
                    ) => Self::Zoned,
                    Some(_) if mode == Self::Physical => Self::Temporal,
                    _ => mode,
                };
            }
            Ok::<(), ExecutionFailure>(())
        })?;
        Ok(mode)
    }
}

#[derive(Clone, Copy)]
enum KeyUse {
    Ordinary,
    Grouping,
    Membership { start: usize, relation: KeyRelation },
}

struct SpecData {
    /// When equality is narrower than identity, the hash lookup is only a
    /// candidate search. Confirm the complete non-null member at the pair.
    confirm_member: Option<usize>,
    types: Vec<FunctionValueType>,
    nulls: Vec<NullPolicy>,
    equalities: Vec<KeyEquality>,
    complex_modes: Vec<ComplexKeyMode>,
    independent_variant_groups: bool,
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Retains the signed logical key strategy independently of actual Arrow carrier."
        )
    )]
    strategy: KeyStrategy,
    _storage: ValueTypeStorageLifetime,
}
#[derive(Clone)]
pub(crate) struct KeySpec(Arc<SpecData>);
impl KeySpec {
    pub(crate) fn new(
        types: &[FunctionValueType],
        nulls: &[NullPolicy],
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        Self::build(
            types,
            nulls.len(),
            |i| KeyEquality::SqlGrouping(nulls[i]),
            KeyUse::Ordinary,
            owner,
            checkpoint,
        )
    }
    /// The grouping and relational deduplication owners opt into unordered
    /// MAP identity. Legacy join, assertion, TopN and content callers keep
    /// their original relation.
    pub(crate) fn for_grouping(
        types: &[FunctionValueType],
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        Self::build(
            types,
            types.len(),
            |_| KeyEquality::SqlGrouping(NullPolicy::Equal),
            KeyUse::Grouping,
            owner,
            checkpoint,
        )
    }

    pub(crate) fn with_equalities(
        types: &[FunctionValueType],
        equalities: &[KeyEquality],
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        Self::build(
            types,
            equalities.len(),
            |i| equalities[i],
            KeyUse::Ordinary,
            owner,
            checkpoint,
        )
    }
    pub(crate) fn for_membership(
        types: &[FunctionValueType],
        equalities: &[KeyEquality],
        start: usize,
        relation: KeyRelation,
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        Self::build(
            types,
            equalities.len(),
            |i| equalities[i],
            KeyUse::Membership { start, relation },
            owner,
            checkpoint,
        )
    }

    pub(crate) fn confirm_member(&self) -> Option<usize> {
        self.0.confirm_member
    }

    fn build(
        types: &[FunctionValueType],
        count: usize,
        equality: impl Fn(usize) -> KeyEquality,
        usage: KeyUse,
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        checkpoint()?;
        if types.is_empty() || types.len() != count {
            return Err(invariant(ValueViolation::Layout));
        }
        let mut copied_types = vector(owner, types.len())?;
        let mut copied_nulls = vector(owner, count)?;
        let mut equalities = vector(owner, count)?;
        let mut complex_modes = vector(owner, count)?;
        let grouping = matches!(usage, KeyUse::Grouping);
        let mut confirm_member = None;
        let mut canonical = false;
        for (i, ty) in types.iter().enumerate() {
            checkpoint_at(i, checkpoint)?;
            copied_types.push(ty.clone_observed(checkpoint)?);
            let policy = equality(i);
            if policy == KeyEquality::IeeeFloat
                && !novarocks_scalar_types::JoinKeyMatch::IeeeFloat.supports(
                    ty.data_type(),
                    ty.logical_type(),
                    false,
                )
            {
                return Err(invariant(ValueViolation::Carrier));
            }
            copied_nulls.push(policy.null_policy());
            equalities.push(policy);
            let member = matches!(usage, KeyUse::Membership { start, .. } if i >= start);
            if let KeyUse::Membership {
                start,
                relation: KeyRelation::Equal,
            } = usage
                && start == i
                && i + 1 == count
                && policy.null_policy() == NullPolicy::Unmatchable
                && (ty.value_type().child_count() > 0
                    || matches!(ty.data_type(), DataType::Float32 | DataType::Float64)
                    || ty.logical_type() == novarocks_scalar_types::ValueLogicalType::Number)
            {
                confirm_member = Some(i);
            }
            let mode = ComplexKeyMode::from_declaration(
                ty.value_type(),
                grouping || member,
                grouping || matches!(policy, KeyEquality::Variant(_)),
                checkpoint,
            )?;
            if matches!(policy, KeyEquality::Variant(_)) && mode != ComplexKeyMode::Variant {
                return Err(invariant(ValueViolation::Carrier));
            }
            complex_modes.push(mode);
            canonical |= mode == ComplexKeyMode::Variant
                || !is_fixed(ty.data_type())
                    && ByteLayout::from_data_type(ty.data_type()).is_none();
        }
        let strategy = if canonical {
            KeyStrategy::Canonical
        } else if types.len() != 1 {
            KeyStrategy::Composite
        } else if ByteLayout::from_data_type(types[0].data_type()).is_some() {
            KeyStrategy::Bytes
        } else {
            KeyStrategy::Fixed
        };
        Ok(Self(shared(
            owner,
            SpecData {
                types: copied_types,
                nulls: copied_nulls,
                equalities,
                complex_modes,
                independent_variant_groups: grouping,
                confirm_member,
                strategy,
                _storage: owner.storage_lifetime(),
            },
        )?))
    }
    pub(super) fn uses_variant(&self, column: usize) -> bool {
        self.0.complex_modes.get(column) == Some(&ComplexKeyMode::Variant)
    }

    pub(super) fn independent_variant_groups(&self) -> bool {
        self.0.independent_variant_groups
    }

    pub(crate) fn equalities(&self) -> &[KeyEquality] {
        &self.0.equalities
    }
    pub(crate) fn types(&self) -> &[FunctionValueType] {
        &self.0.types
    }
    pub(crate) fn fixed_key_width(&self) -> ExecutionResult<Option<u128>> {
        let mut width = 0;
        for ty in self.types() {
            if !is_fixed(ty.data_type()) {
                return Ok(None);
            }
            width += super::fixed_store::fixed_width(ty.data_type())? as u128;
        }
        Ok(Some(width))
    }
    pub(crate) fn nulls(&self) -> &[NullPolicy] {
        &self.0.nulls
    }
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Exposes the frozen signed logical strategy fact used by K property tests."
        )
    )]
    pub(crate) fn strategy(&self) -> KeyStrategy {
        self.0.strategy
    }
    pub(super) fn same_instance(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
pub(super) fn is_fixed(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(..)
            | DataType::Time32(..)
            | DataType::Time64(..)
            | DataType::Duration(..)
            | DataType::FixedSizeBinary(_)
    )
}

/// The original rows offered by one evaluated page. A whole page states only
/// its row count; it never materializes a bitmap or a row-number vector.
#[derive(Clone, Copy)]
enum PageRows<'a> {
    Whole(usize),
    Selected {
        readable: &'a SelectionSet,
        occurrences: &'a [usize],
    },
}
impl PageRows<'_> {
    fn domain(&self) -> usize {
        match self {
            Self::Whole(rows) => *rows,
            Self::Selected { readable, .. } => readable.len(),
        }
    }
}
enum InputRows {
    /// Occurrence, distinct ordinal and physical row are the same number.
    Whole(usize),
    Selected {
        rows: Vec<usize>,
        ordinals: Vec<usize>,
    },
}
/// Ascending distinct physical rows. Consumers match once per batch and then
/// run a range loop or a listed loop.
#[derive(Clone, Copy)]
pub(super) enum DistinctRows<'a> {
    Whole(usize),
    Listed(&'a [usize]),
}

struct InputData {
    arrays: Vec<ArrayRef>,
    bindings: Vec<FunctionValueType>,
    selected: Arc<SelectionSet>,
    rows: InputRows,
    tuples: CanonicalTupleStorage,
    preparation: Option<CapturedPreparation>,
    #[expect(
        dead_code,
        reason = "Retains the actual input directory/selection creator; preserve field order."
    )]
    storage: ValueTypeStorageLifetime,
}
/// One immutable, evaluated page. Saved hashes bind to this actual owner, not
/// to an array address, caller-supplied hash or reconstructed dictionary code.
#[derive(Clone)]
pub(crate) struct KeyInput(Arc<InputData>);
impl KeyInput {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Preserves the tested independent K preparation/task interface in production; current consumers use the shared captured graph path."
        )
    )]
    pub(crate) fn new(
        arrays: &[ArrayRef],
        bindings: &[FunctionValueType],
        readable: &SelectionSet,
        occurrences: &[usize],
        conversions: &mut ValueConversionContext,
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        Self::capture(
            None,
            arrays,
            bindings,
            PageRows::Selected {
                readable,
                occurrences,
            },
            conversions,
            owner,
            checkpoint,
        )
    }
    /// Freeze one page's exact key projection and byte preparation before the
    /// immutable input is shared with bulk tasks. No task borrows a temporary
    /// conversion context or repeats whole-page preparation at each advance.
    pub(crate) fn new_for_spec(
        spec: &KeySpec,
        arrays: &[ArrayRef],
        bindings: &[FunctionValueType],
        readable: &SelectionSet,
        occurrences: &[usize],
        conversions: &mut ValueConversionContext,
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        Self::capture(
            Some(spec),
            arrays,
            bindings,
            PageRows::Selected {
                readable,
                occurrences,
            },
            conversions,
            owner,
            checkpoint,
        )
    }
    /// The same capture for a page whose `rows` are all readable and offered
    /// once each, in physical order.
    pub(crate) fn whole_for_spec(
        spec: &KeySpec,
        arrays: &[ArrayRef],
        bindings: &[FunctionValueType],
        rows: usize,
        conversions: &mut ValueConversionContext,
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        Self::capture(
            Some(spec),
            arrays,
            bindings,
            PageRows::Whole(rows),
            conversions,
            owner,
            checkpoint,
        )
    }
    fn capture(
        spec: Option<&KeySpec>,
        arrays: &[ArrayRef],
        bindings: &[FunctionValueType],
        page: PageRows<'_>,
        conversions: &mut ValueConversionContext,
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        checkpoint()?;
        if arrays.is_empty()
            || arrays.len() != bindings.len()
            || arrays.iter().any(|a| a.len() != page.domain())
        {
            return Err(invariant(ValueViolation::Bounds));
        }
        let mut columns = vector(owner, arrays.len())?;
        let mut types = vector(owner, bindings.len())?;
        for (i, (array, binding)) in arrays.iter().zip(bindings).enumerate() {
            checkpoint_at(i, checkpoint)?;
            columns.push(Arc::clone(array));
            types.push(binding.clone_observed(checkpoint)?);
        }
        let (rows, selected) = match page {
            PageRows::Whole(rows) => (InputRows::Whole(rows), SelectionSet::whole(rows)),
            PageRows::Selected {
                readable,
                occurrences,
            } => select_rows(readable, occurrences, owner, checkpoint)?,
        };
        let selected = shared(owner, selected)?;
        checkpoint()?;
        let tuples = prepare_canonical_tuple(
            &columns,
            &types,
            &ReachableRows::Selection(&selected),
            conversions,
            owner,
            checkpoint,
        )?
        .into_storage();
        let mut data = InputData {
            arrays: columns,
            bindings: types,
            selected,
            rows,
            tuples,
            preparation: None,
            storage: owner.storage_lifetime(),
        };
        if let Some(spec) = spec {
            data.preparation = Some(CapturedPreparation::new(spec, &data, owner, checkpoint)?);
        }
        Ok(Self(shared(owner, data)?))
    }
    pub(crate) fn len(&self) -> usize {
        match &self.0.rows {
            InputRows::Whole(rows) => *rows,
            InputRows::Selected { ordinals, .. } => ordinals.len(),
        }
    }
    pub(crate) fn row(&self, occurrence: usize) -> ExecutionResult<usize> {
        match &self.0.rows {
            InputRows::Whole(rows) => (occurrence < *rows).then_some(occurrence),
            InputRows::Selected { rows, ordinals } => {
                ordinals.get(occurrence).map(|&ordinal| rows[ordinal])
            }
        }
        .ok_or_else(|| invariant(ValueViolation::Bounds))
    }
    /// Observe root SQL NULL through the same already-prepared tuple author,
    /// including dictionary bottom NULL and logical NULL carriers. Occurrence
    /// coordinates retain their original source-row mapping and duplicates.
    #[cfg(test)]
    pub(crate) fn row_has_null_observed(
        &self,
        occurrence: usize,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<bool> {
        checkpoint()?;
        let row = self.row(occurrence)?;
        let storage = self
            .0
            .preparation
            .as_ref()
            .and_then(|p| p.projected.as_ref())
            .map_or(&self.0.tuples, |(storage, _)| storage);
        storage
            .view(self.arrays())
            .row_has_null_observed(row, checkpoint)
    }
    /// Observe only the requested static component range, in original
    /// occurrence order. Output is one root-NULL OR per occurrence; an empty
    /// component range is false. No source preparation or value copy occurs.
    pub(crate) fn component_range_root_nulls_observed(
        &self,
        components: Range<usize>,
        occurrences: Range<usize>,
        output: &mut [bool],
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        checkpoint()?;
        if occurrences.len() != output.len() {
            return Err(invariant(ValueViolation::Bounds));
        }
        let occurrences = match &self.0.rows {
            InputRows::Whole(rows) => (occurrences.start <= occurrences.end
                && occurrences.end <= *rows)
                .then_some(OccurrenceRows::Range(occurrences)),
            InputRows::Selected { rows, ordinals } => ordinals
                .get(occurrences)
                .map(|ordinals| OccurrenceRows::Mapped { rows, ordinals }),
        }
        .ok_or_else(|| invariant(ValueViolation::Bounds))?;
        let storage = self
            .0
            .preparation
            .as_ref()
            .and_then(|p| p.projected.as_ref())
            .map_or(&self.0.tuples, |(storage, _)| storage);
        storage
            .view(self.arrays())
            .component_range_root_nulls_observed(components, occurrences, output, checkpoint)
    }
    pub(crate) fn arrays(&self) -> &[ArrayRef] {
        &self.0.arrays
    }
    pub(crate) fn bindings(&self) -> &[FunctionValueType] {
        &self.0.bindings
    }
    pub(crate) fn selected(&self) -> &SelectionSet {
        &self.0.selected
    }
    pub(super) fn distinct_rows(&self) -> DistinctRows<'_> {
        match &self.0.rows {
            InputRows::Whole(rows) => DistinctRows::Whole(*rows),
            InputRows::Selected { rows, .. } => DistinctRows::Listed(rows),
        }
    }
    /// The distinct-row ordinal of each occurrence, or None when occurrences
    /// already are the distinct rows of a whole page.
    pub(super) fn ordinals(&self) -> Option<&[usize]> {
        match &self.0.rows {
            InputRows::Whole(_) => None,
            InputRows::Selected { ordinals, .. } => Some(ordinals),
        }
    }
    pub(super) fn same_instance(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
/// Keep membership, ascending distinct rows and occurrence order separate for
/// a page that repeats, reorders or omits rows.
fn select_rows(
    readable: &SelectionSet,
    occurrences: &[usize],
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<(InputRows, SelectionSet)> {
    let mut rows = vector(owner, occurrences.len())?;
    let mut ordered = true;
    for (i, &row) in occurrences.iter().enumerate() {
        checkpoint_at(i, checkpoint)?;
        if !readable.contains(row) {
            return Err(invariant(ValueViolation::UndefinedRow));
        }
        ordered &= rows.last().is_none_or(|&previous| previous <= row);
        rows.push(row);
    }
    if !ordered {
        sort_rows(&mut rows, owner, checkpoint)?;
    }
    let mut unique = 0;
    for i in 0..rows.len() {
        checkpoint_at(i, checkpoint)?;
        if unique == 0 || rows[i] != rows[unique - 1] {
            rows[unique] = rows[i];
            unique += 1;
        }
    }
    rows.truncate(unique);
    let mut selected = SelectionSet::try_new_with_control_observed(
        readable.len(),
        &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
        &mut |_| checkpoint(),
    )
    .map_err(original)?;
    for (i, &row) in rows.iter().enumerate() {
        checkpoint_at(i, checkpoint)?;
        selected
            .insert(row)
            .map_err(ExecutionFailure::from_domain)?;
    }
    let mut ordinals = vector(owner, occurrences.len())?;
    for (i, row) in occurrences.iter().enumerate() {
        checkpoint_at(i, checkpoint)?;
        ordinals.push(
            rows.binary_search(row)
                .map_err(|_| invariant(ValueViolation::Bounds))?,
        );
    }
    Ok((InputRows::Selected { rows, ordinals }, selected))
}

/// Coordinate sorting is ordinary fast-path linear for ordered pages. The
/// uncommon reordered occurrence input uses controlled primitive merge passes;
/// no uninterruptible full-input sort or per-key Arrow array is introduced.
pub(super) fn sort_rows(
    rows: &mut [usize],
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    sort_by_key(rows, owner, checkpoint, |row| row)
}
/// The same controlled merge passes also group bounded collision metadata by
/// owned page. Keys are primitive coordinates, never fallible value equality.
pub(super) fn sort_by_key<T: Copy, K: Ord>(
    rows: &mut [T],
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
    key: impl Fn(T) -> K,
) -> ExecutionResult<()> {
    let mut scratch = vector(owner, rows.len())?;
    for (i, &row) in rows.iter().enumerate() {
        checkpoint_at(i, checkpoint)?;
        scratch.push(row);
    }
    crate::exec::hash_table::key_builder::sort_key_references(
        rows,
        &mut scratch,
        checkpoint,
        |a, b| Ok(key(a).cmp(&key(b))),
    )
}

pub(super) enum DomainFailure {
    Type(novarocks_scalar_types::ValueTypeError),
    Caller(ExecutionFailure),
}
impl From<novarocks_scalar_types::ValueTypeError> for DomainFailure {
    fn from(e: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Type(e)
    }
}
impl From<DomainFailure> for ExecutionFailure {
    fn from(e: DomainFailure) -> Self {
        match e {
            DomainFailure::Type(e) => novarocks_functions::KernelFailure::from(e).into(),
            DomainFailure::Caller(e) => e,
        }
    }
}

/// Owns one exact projection and its checked byte receipts. It is constructed
/// before InputData publication and never contains a reference back to KeyInput.
struct CapturedPreparation {
    projected: Option<(CanonicalTupleStorage, Vec<FunctionValueType>)>,
    bytes: Vec<Option<OwnedPreparedBytes>>,
    spec: KeySpec,
    _storage: ValueTypeStorageLifetime,
}
impl CapturedPreparation {
    fn new(
        spec: &KeySpec,
        input: &InputData,
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        let projected = prepare_projection(spec, input, owner, checkpoint)?;
        let mut bytes = vector(owner, spec.types().len())?;
        for column in 0..spec.types().len() {
            checkpoint_at(column, checkpoint)?;
            bytes.push(
                input
                    .tuples
                    .decoded_component(column)
                    .map(|decoded| {
                        OwnedPreparedBytes::new_observed(
                            decoded.clone(),
                            Arc::clone(&input.selected),
                            owner.storage_lifetime(),
                            &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
                            &mut |_| checkpoint(),
                        )
                        .map_err(original)
                    })
                    .transpose()?,
            );
        }
        checkpoint()?;
        Ok(Self {
            projected,
            bytes,
            spec: spec.clone(),
            _storage: owner.storage_lifetime(),
        })
    }
}

/// Both short-lived and captured preparation use this single signed-domain and
/// complex-layout projection author. Ordinary byte columns keep their actual
/// admitted carrier even beside a projected complex column.
fn prepare_projection(
    spec: &KeySpec,
    input: &InputData,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<Option<(CanonicalTupleStorage, Vec<FunctionValueType>)>> {
    checkpoint()?;
    if spec.types().len() != input.bindings.len() {
        return Err(invariant(ValueViolation::Layout));
    }
    for (expected, actual) in spec.types().iter().zip(&input.bindings) {
        if !expected
            .same_value_domain_observed::<DomainFailure>(actual, || {
                checkpoint().map_err(DomainFailure::Caller)
            })
            .map_err(ExecutionFailure::from)?
        {
            return Err(invariant(ValueViolation::Layout));
        }
    }
    // The original codec distinguishes some physical layouts (for example
    // Binary and LargeBinary framing). Normalize complex columns once to
    // this index's exact projection, while keeping each admitted input's
    // own root NULL declaration. Distributed encoders remain unchanged.
    let mut needs_projection = false;
    for (expected, actual) in spec.types().iter().zip(&input.bindings) {
        if !is_fixed(expected.data_type())
            && ByteLayout::from_data_type(expected.data_type()).is_none()
            && !expected
                .typed_binding()
                .layout()
                .equals_observed(actual.typed_binding().layout(), checkpoint)?
        {
            needs_projection = true;
        }
    }
    let projected = if needs_projection {
        let mut bindings = vector(owner, spec.types().len())?;
        for (expected, actual) in spec.types().iter().zip(&input.bindings) {
            checkpoint()?;
            // A complex neighbor does not change an ordinary byte
            // carrier or invalidate its original decoded source.
            if is_fixed(expected.data_type())
                || ByteLayout::from_data_type(expected.data_type()).is_some()
            {
                bindings.push(actual.clone_observed(checkpoint)?);
                continue;
            }
            let value = actual.value_type().clone();
            checkpoint()?;
            let layout = expected.typed_binding().layout().clone();
            let binding = novarocks_scalar_types::TypedValueBinding::try_new_observed::<
                super::store::BindingFailure,
            >(value, layout, |_| {
                checkpoint().map_err(super::store::BindingFailure::Caller)
            })
            .map_err(ExecutionFailure::from)?;
            bindings.push(
                FunctionValueType::try_from_typed_binding(binding).map_err(|e| {
                    ExecutionFailure::from(novarocks_functions::KernelFailure::from(e))
                })?,
            );
        }
        let storage = prepare_canonical_tuple_with_byte_layout_projection(
            input.arrays.as_slice(),
            &bindings,
            &ReachableRows::Selection(input.selected.as_ref()),
            &mut ValueConversionContext::default(),
            owner,
            checkpoint,
        )?
        .into_storage();
        Some((storage, bindings))
    } else {
        None
    };
    Ok(projected)
}

enum Preparation<'a> {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Preserves the tested independent K preparation/task interface in production; current consumers use the shared captured graph path."
        )
    )]
    Temporary {
        projected: Option<(CanonicalTupleStorage, Vec<FunctionValueType>)>,
        bytes: Vec<Option<PreparedBytes<'a>>>,
        _storage: ValueTypeStorageLifetime,
    },
    Captured(&'a CapturedPreparation),
}
impl Preparation<'_> {
    fn projected(&self) -> Option<&(CanonicalTupleStorage, Vec<FunctionValueType>)> {
        match self {
            Self::Temporary { projected, .. } => projected.as_ref(),
            Self::Captured(prepared) => prepared.projected.as_ref(),
        }
    }
    fn bytes(&self, column: usize) -> ExecutionResult<Option<PreparedBytes<'_>>> {
        match self {
            Self::Temporary { bytes, .. } => bytes.get(column).copied(),
            Self::Captured(prepared) => prepared
                .bytes
                .get(column)
                .map(|bytes| bytes.as_ref().map(OwnedPreparedBytes::borrow)),
        }
        .ok_or_else(|| invariant(ValueViolation::Bounds))
    }
}

pub(crate) struct PreparedKeyBatch<'a> {
    pub(super) input: &'a KeyInput,
    pub(super) spec: KeySpec,
    preparation: Preparation<'a>,
    pub(super) allocator: AggregateAllocator,
}
impl<'a> PreparedKeyBatch<'a> {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Preserves the tested independent K preparation/task interface in production; current consumers use the shared captured graph path."
        )
    )]
    pub(crate) fn new(
        spec: &KeySpec,
        input: &'a KeyInput,
        allocator: AggregateAllocator,
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        let projected = prepare_projection(spec, &input.0, owner, checkpoint)?;
        let mut bytes = vector(owner, spec.types().len())?;
        for column in 0..spec.types().len() {
            bytes.push(
                input
                    .0
                    .tuples
                    .decoded_component(column)
                    .map(|decoded| {
                        PreparedBytes::new_observed(decoded, input.selected(), &mut |_| {
                            checkpoint()
                        })
                        .map_err(original)
                    })
                    .transpose()?,
            );
        }
        Ok(Self {
            input,
            spec: spec.clone(),
            preparation: Preparation::Temporary {
                projected,
                bytes,
                _storage: owner.storage_lifetime(),
            },
            allocator,
        })
    }
    /// Constant-time loan of this exact immutable capture. Missing or foreign
    /// preparation is rejected; it never falls back to scanning the whole page.
    pub(crate) fn from_captured(
        spec: &KeySpec,
        input: &'a KeyInput,
        allocator: AggregateAllocator,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        checkpoint()?;
        let captured = input
            .0
            .preparation
            .as_ref()
            .filter(|captured| captured.spec.same_instance(spec))
            .ok_or_else(|| invariant(ValueViolation::Layout))?;
        Ok(Self {
            input,
            spec: spec.clone(),
            preparation: Preparation::Captured(captured),
            allocator,
        })
    }
    pub(super) fn decoded_byte_component(
        &self,
        column: usize,
    ) -> Option<&novarocks_value_arrays::decode::DecodedBytes> {
        self.input.0.tuples.decoded_component(column)
    }
    pub(super) fn tuples(&self) -> CanonicalTupleView<'_> {
        self.preparation
            .projected()
            .map_or(&self.input.0.tuples, |(storage, _)| storage)
            .view(self.input.arrays())
    }
    /// Reuse the prepared tuple's actual normalized component and coordinates.
    /// SQL callers retain their exact original encoder. Content callers select
    /// identity or representative bits before entering their column row loop.
    pub(super) fn encode_component_row<const CONTENT: bool, const REPRESENTATIVE: bool>(
        &self,
        column: usize,
        row: usize,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<crate::exec::hash_table::allocation::AggregateVec<u8>> {
        let mode = self.complex_mode(column)?;
        if mode == ComplexKeyMode::Variant {
            return super::variant::encode_component::<CONTENT, REPRESENTATIVE>(
                self, column, row, checkpoint,
            );
        }
        if mode == ComplexKeyMode::UnorderedMap {
            use crate::exec::hash_table::key_builder::{
                append_map_identity_nullable, append_temporal_nullable_tracked_observed,
                group_key_component_len,
            };
            if CONTENT {
                return Err(invariant(ValueViolation::Layout));
            }
            let declaration = self.component_binding(column)?.value_type();
            let (array, mapping) = self.tuples().physical_component(column)?;
            let physical = super::pairs::physical_row(mapping, row)?;
            let mut out =
                crate::exec::hash_table::allocation::AggregateVec::new_in(self.allocator.clone());
            let dual = REPRESENTATIVE && !array.is_null(physical);
            if dual {
                self.allocator
                    .reserve_operation("reserve MAP representative frame", || {
                        out.try_reserve_exact(5)
                    })?;
                out.extend_from_slice(&[2, 0, 0, 0, 0]);
            }
            append_map_identity_nullable(array, physical, declaration, &mut out, checkpoint)?;
            if dual {
                let length = group_key_component_len(out.len() - 5, "MAP comparison key")?;
                out[1..5].copy_from_slice(&length.to_le_bytes());
                append_temporal_nullable_tracked_observed::<true, true>(
                    array,
                    physical,
                    declaration,
                    &mut out,
                    checkpoint,
                )?;
            }
            return Ok(out);
        }
        if mode != ComplexKeyMode::Physical {
            use crate::exec::hash_table::key_builder::append_temporal_nullable_tracked_observed;
            let declaration = self.component_binding(column)?.value_type();
            let (array, mapping) = self.tuples().physical_component(column)?;
            let physical = super::pairs::physical_row(mapping, row)?;
            let mut out =
                crate::exec::hash_table::allocation::AggregateVec::new_in(self.allocator.clone());
            if REPRESENTATIVE
                && !CONTENT
                && mode == ComplexKeyMode::Zoned
                && !array.is_null(physical)
            {
                // Retain both the comparison bytes and the actually admitted
                // value in the original byte page and its existing budget.
                self.allocator
                    .reserve_operation("reserve temporal representative frame", || {
                        out.try_reserve_exact(5)
                    })?;
                out.extend_from_slice(&[2, 0, 0, 0, 0]);
                append_temporal_nullable_tracked_observed::<false, false>(
                    array,
                    physical,
                    declaration,
                    &mut out,
                    checkpoint,
                )?;
                let key_size = crate::exec::hash_table::key_builder::group_key_component_len(
                    out.len() - 5,
                    "temporal comparison key",
                )?;
                out[1..5].copy_from_slice(&key_size.to_le_bytes());
            }
            append_temporal_nullable_tracked_observed::<CONTENT, REPRESENTATIVE>(
                array,
                physical,
                declaration,
                &mut out,
                checkpoint,
            )?;
            return Ok(out);
        }
        if !CONTENT {
            return self.tuples().encode_component_row(
                column,
                row,
                self.allocator.clone(),
                checkpoint,
            );
        }
        let (array, mapping) = self.tuples().physical_component(column)?;
        let physical = super::pairs::physical_row(mapping, row)?;
        let mut out =
            crate::exec::hash_table::allocation::AggregateVec::new_in(self.allocator.clone());
        crate::exec::hash_table::key_builder::append_content_nullable_tracked_observed::<
            REPRESENTATIVE,
            false,
        >(array, physical, &mut out, checkpoint)?;
        Ok(out)
    }
    fn complex_mode(&self, column: usize) -> ExecutionResult<ComplexKeyMode> {
        self.spec
            .0
            .complex_modes
            .get(column)
            .copied()
            .ok_or_else(|| invariant(ValueViolation::Bounds))
    }

    pub(super) fn uses_unordered_map(&self, column: usize) -> ExecutionResult<bool> {
        Ok(self.complex_mode(column)? == ComplexKeyMode::UnorderedMap)
    }

    pub(super) fn component_equals<const CONTENT: bool>(
        &self,
        column: usize,
        row: usize,
        expected: &[u8],
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<bool> {
        use crate::exec::hash_table::key_builder::{
            canonical_nullable_equals_with_policy_observed, identity_bytes_equal,
        };
        if self.spec.uses_variant(column)
            || self.complex_mode(column)? == ComplexKeyMode::UnorderedMap
        {
            let actual = self.encode_component_row::<CONTENT, false>(column, row, checkpoint)?;
            return identity_bytes_equal(&actual, expected, checkpoint);
        }
        let (array, mapping) = self.tuples().physical_component(column)?;
        let row = super::pairs::physical_row(mapping, row)?;
        canonical_nullable_equals_with_policy_observed::<CONTENT>(
            array,
            row,
            Some(self.component_binding(column)?.value_type()),
            expected,
            checkpoint,
        )
    }

    pub(super) fn component_binding(&self, column: usize) -> ExecutionResult<&FunctionValueType> {
        let bindings = self
            .preparation
            .projected()
            .map_or(self.input.bindings(), |(_, bindings)| bindings.as_slice());
        bindings
            .get(column)
            .ok_or_else(|| invariant(ValueViolation::Bounds))
    }
    pub(crate) fn len(&self) -> usize {
        self.input.len()
    }
    pub(crate) fn bytes(&self, column: usize) -> ExecutionResult<Option<PreparedBytes<'_>>> {
        if self.spec.uses_variant(column) {
            return Ok(None);
        }
        self.preparation.bytes(column)
    }

    /// Value-demand comparison of original signed components, independent of
    /// hash routing and the index's ordinary-NULL exclusion policy.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn compare_value_pairs(
        &self,
        components: std::ops::Range<usize>,
        left_rows: &[usize],
        other: &PreparedKeyBatch<'_>,
        right_rows: &[usize],
        output: &mut [Option<bool>],
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        super::pairs::compare_value_pairs(
            self, components, left_rows, other, right_rows, output, owner, checkpoint,
        )
    }

    /// Bind a materialization subset once, borrowing the same decoded source.
    /// The subset does not authorize rows outside this input's readable domain.
    #[cfg(test)]
    pub(super) fn byte_subset<'b>(
        &'b self,
        column: usize,
        rows: &'b SelectionSet,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<PreparedBytes<'b>> {
        let decoded = self
            .input
            .0
            .tuples
            .decoded_component(column)
            .ok_or_else(|| invariant(ValueViolation::Carrier))?;
        PreparedBytes::new_observed(decoded, rows, &mut |_| checkpoint()).map_err(original)
    }
}
