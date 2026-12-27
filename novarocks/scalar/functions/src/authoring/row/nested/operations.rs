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

//! Operations authorized by paths in the selected signature. Only values in
//! the current row may be addressed through these operations.
use std::{cmp::Ordering, ops::Range, sync::Arc};

use arrow_array::{ArrayRef, Float32Array, Float64Array};
use arrow_schema::DataType;
use novarocks_scalar_types::KeyComparison;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, KeyRelation, PureCompileControl};
use novarocks_value_arrays::{
    ValueFailure,
    hash_eq::{
        BoundKeyArray, ByteHashAlgorithm, JsonKeyStorage, KeyPreparationFailure, KeyRows,
        PreparedKeyOperations,
    },
};

use super::{ArrayView, Element, MapView, Nested, NestedValue, RowWork};
use crate::{
    KernelFailure, ScalarCallContract,
    aggregate_host_allocator::HostAggregateAllocator,
    aggregate_scalar::ExtremaDirection,
    authoring::{
        NestedOperation as Op, TypePath, registration::preparation_error, row::RowFailure,
    },
    comparison::ExtremaOrder,
    element_text::ElementCast,
    json_canonical::JsonPreparedKeys,
    kernel_control::{compile_failure, invalid},
};

const KEY_HASH: ByteHashAlgorithm = ByteHashAlgorithm::Fnv1a64 {
    seed: 0xcbf2_9ce4_8422_2325,
};

struct KeyDeclaration {
    path: TypePath,
    prepared: PreparedKeyOperations,
    hash: bool,
}

#[derive(Default)]
pub(crate) struct PreparedOperations {
    keys: Vec<KeyDeclaration>,
    order: Option<ExtremaOrder>,
    projection: bool,
    project_in_input_order: bool,
    pub(super) text: Option<ElementCast>,
}

impl PreparedOperations {
    pub(crate) fn prepare(
        operations: &[(TypePath, Op)],
        contract: &ScalarCallContract,
        control: &dyn PureCompileControl,
    ) -> Result<Option<Arc<Self>>, KernelFailure> {
        if operations.is_empty() {
            return Ok(None);
        }
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let result = (|| {
            let mut prepared = Self::default();
            let mut arguments = Vec::new();
            for argument in contract.value_argument_types() {
                work.step().map_err(compile_failure)?;
                arguments.push(argument.clone());
            }
            for &(path, op) in operations {
                work.step().map_err(compile_failure)?;
                let ty = path
                    .resolve(&arguments, &mut work)
                    .map_err(preparation_error)?;
                match op {
                    Op::ProjectionOrder => {
                        use novarocks_scalar_types::{ValueKind, ValueLogicalType};
                        prepared.projection = true;
                        // A typed key identity need not define a natural ordering.
                        prepared.project_in_input_order = matches!(
                            ty.value_type().kind(),
                            ValueKind::List(_)
                                | ValueKind::Struct(_)
                                | ValueKind::Map { .. }
                                | ValueKind::Nominal(
                                    ValueLogicalType::Json
                                        | ValueLogicalType::Variant
                                        | ValueLogicalType::Number
                                        | ValueLogicalType::Color
                                )
                        );
                    }
                    Op::NaturalOrder => {
                        let order = ExtremaOrder::prepare(ty.value_type(), ty.data_type(), || {
                            work.step().map_err(compile_failure)
                        })?
                        .ok_or_else(|| invalid("missing order for selected element"))?;
                        if prepared.order.replace(order).is_some() {
                            return Err(invalid("ambiguous element order"));
                        }
                    }
                    Op::CastToVarchar => {
                        work.flush().map_err(compile_failure)?;
                        let cast = ElementCast::for_row(&ty, control).map_err(|err| {
                            match err.control_error() {
                                Some(cause) => compile_failure(cause),
                                None => invalid("unavailable selected element conversion"),
                            }
                        })?;
                        if prepared.text.replace(cast).is_some() {
                            return Err(invalid("ambiguous element conversion"));
                        }
                    }
                    Op::Equal
                    | Op::Identical
                    | Op::Hash
                    | Op::CollectionIndex
                    | Op::MapEqual
                    | Op::MapIdentical
                    | Op::MapHash => {
                        let hash = matches!(op, Op::Hash | Op::MapHash | Op::CollectionIndex);
                        let relation = if matches!(op, Op::Equal | Op::MapEqual) {
                            KeyRelation::Equal
                        } else {
                            KeyRelation::Identical
                        };
                        if let Some(entry) = prepared.keys.iter_mut().find(|entry| {
                            entry.path == path && entry.prepared.relation() == relation
                        }) {
                            entry.hash |= hash;
                            continue;
                        }
                        let mut observe = |steps| {
                            for _ in 0..steps {
                                work.step().map_err(compile_failure)?;
                            }
                            Ok::<_, KernelFailure>(())
                        };
                        let keys = match op {
                            Op::MapIdentical | Op::MapHash => {
                                PreparedKeyOperations::prepare_observed(&ty, relation, &mut observe)
                            }
                            Op::CollectionIndex | Op::MapEqual => {
                                PreparedKeyOperations::prepare_collection_key_observed(
                                    &ty,
                                    relation,
                                    &mut observe,
                                )
                            }
                            _ => PreparedKeyOperations::prepare_with_json_observed(
                                &ty,
                                relation,
                                &mut observe,
                            ),
                        }
                        .map_err(|failure| match failure {
                            KeyPreparationFailure::Caller(error) => error,
                            KeyPreparationFailure::Unsupported(_) => {
                                invalid("missing key operation for selected element")
                            }
                        })?;
                        prepared.keys.push(KeyDeclaration {
                            path,
                            prepared: keys,
                            hash,
                        });
                    }
                }
            }
            Ok(Some(Arc::new(prepared)))
        })();
        work.finish_result(result, compile_failure)
    }
    pub(crate) fn has_json_keys(&self) -> bool {
        self.keys
            .iter()
            .any(|entry| entry.prepared.has_json_leaves())
    }
    pub(crate) fn has_text_cast(&self) -> bool {
        self.text.is_some()
    }
}

impl RowWork<'_> {
    pub(super) fn operations(&self) -> Result<&PreparedOperations, KernelFailure> {
        self.operations
            .ok_or_else(|| invalid("no nested operation was selected"))
    }
    fn observe_key(&self, units: usize) -> Result<(), KernelFailure> {
        if units == 0 {
            self.checkpoints.borrow_mut().flush()
        } else {
            self.charge(units)
        }
    }
    /// Bind keys once per participating column. JSON normalization remains
    /// lazy, so a match can stop before a later unreachable element.
    pub fn with_keys<T>(
        &self,
        run: impl FnOnce(&mut RowKeys<'_, '_>) -> Result<T, RowFailure>,
    ) -> Result<T, RowFailure> {
        let operations = self.operations()?;
        let host = self
            .host
            .ok_or_else(|| invalid("nested keys require an allocation host"))?;
        self.observe_key(0)?;
        let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
        self.observe_key(0)?;
        let mut keys = RowKeys {
            work: self,
            operations,
            scratch: CollectionKeyWork::new(
                &allocator,
                self.checkpoints.borrow().control(),
                operations.has_json_keys(),
            ),
        };
        let result = run(&mut keys);
        if let Some(error) = allocator.take_recorded_failure() {
            return Err(error.into());
        }
        result
    }
}

pub struct RowKeys<'a, 'control> {
    work: &'a RowWork<'control>,
    operations: &'a PreparedOperations,
    scratch: CollectionKeyWork<'a>,
}

/// Transient JSON normalization and VARIANT operations for a selected key domain.
/// The caller holds the input arrays and controls the lifetime of the scratch.
pub struct CollectionKeyWork<'a> {
    allocator: &'a HostAggregateAllocator,
    json: Option<JsonPreparedKeys<'a>>,
}

/// Indices are always relative to the current array, map, or scalar.
pub struct KeyColumn<'a> {
    declaration: &'a KeyDeclaration,
    bound: BoundKeyArray<'a>,
    range: Range<usize>,
}
impl KeyColumn<'_> {
    fn position(&self, index: usize) -> Result<usize, KernelFailure> {
        if index >= self.range.len() {
            return Err(invalid("key outside selected range"));
        }
        Ok(self.range.start + index)
    }
}

fn failure(error: ValueFailure<KernelFailure>) -> KernelFailure {
    match error {
        ValueFailure::Caller(error) => error,
        ValueFailure::Value(error) => KernelFailure::from(
            crate::array_projection::ArrayProjectionFailure::Value(error),
        ),
    }
}
impl<'a> RowKeys<'a, '_> {
    fn bind<'v>(
        &self,
        path: TypePath,
        array: &'v ArrayRef,
        range: Range<usize>,
    ) -> Result<KeyColumn<'v>, KernelFailure>
    where
        'a: 'v,
    {
        let declaration = self
            .operations
            .keys
            .iter()
            .find(|entry| entry.path == path)
            .ok_or_else(|| invalid("no key operation for this argument path"))?;
        let bound = declaration
            .prepared
            .bind_observed(array, KeyRows::Range(range.clone()), &mut |units| {
                self.work.observe_key(units)
            })
            .map_err(failure)?;
        Ok(KeyColumn {
            declaration,
            bound,
            range,
        })
    }
    pub fn array<'v>(
        &self,
        path: TypePath,
        values: &ArrayView<'v, '_, Nested>,
    ) -> Result<KeyColumn<'v>, KernelFailure>
    where
        'a: 'v,
    {
        self.bind(
            path,
            values.value.children[0].column.array,
            values.range.clone(),
        )
    }
    /// Bind one declared field of an ARRAY(ROW(...)) over this parent's range.
    /// The caller must check entry nulls before reading any field.
    pub fn array_field<'v>(
        &self,
        path: TypePath,
        values: &ArrayView<'v, '_, super::Row>,
    ) -> Result<KeyColumn<'v>, KernelFailure>
    where
        'a: 'v,
    {
        use crate::authoring::TypeStep;
        let [TypeStep::Element, TypeStep::Field(index)] = path.steps else {
            return Err(invalid("expected an array field key path"));
        };
        let field = values.value.children[0]
            .children
            .get(*index)
            .ok_or_else(|| invalid("missing array field"))?;
        self.bind(path, field.column.array, values.range.clone())
    }

    pub fn map<'v, V: Element>(
        &self,
        path: TypePath,
        values: &MapView<'v, '_, Nested, V>,
    ) -> Result<KeyColumn<'v>, KernelFailure>
    where
        'a: 'v,
    {
        self.bind(
            path,
            values.value.children[0].column.array,
            values.range.clone(),
        )
    }
    pub fn scalar<'v>(
        &self,
        path: TypePath,
        value: NestedValue<'v, '_>,
    ) -> Result<KeyColumn<'v>, KernelFailure>
    where
        'a: 'v,
    {
        self.bind(path, value.column.array, value.position..value.position + 1)
    }

    pub fn determinate(&self, values: &KeyColumn<'_>, row: usize) -> Result<bool, KernelFailure> {
        values
            .declaration
            .prepared
            .determinate_observed(&values.bound, values.position(row)?, &mut |units| {
                self.work.observe_key(units)
            })
            .map_err(failure)
    }
    pub fn compare(
        &mut self,
        left: &KeyColumn<'_>,
        i: usize,
        right: &KeyColumn<'_>,
        j: usize,
    ) -> Result<KeyComparison, KernelFailure> {
        let rows = (left.position(i)?, right.position(j)?);
        self.scratch.compare(
            &left.declaration.prepared,
            &left.bound,
            &right.bound,
            rows,
            &mut |units| self.work.observe_key(units),
        )
    }
    pub fn hash(&mut self, values: &KeyColumn<'_>, index: usize) -> Result<u64, KernelFailure> {
        let row = values.position(index)?;
        if !values.declaration.hash {
            return Err(invalid("hash not declared for nested key"));
        }
        let keys = &values.declaration.prepared;
        self.scratch.hash(keys, &values.bound, row, &mut |units| {
            self.work.observe_key(units)
        })
    }
}

impl<'a> CollectionKeyWork<'a> {
    pub fn new(
        allocator: &'a HostAggregateAllocator,
        control: &'a dyn crate::KernelEvaluationControl,
        has_json: bool,
    ) -> Self {
        Self {
            allocator,
            json: has_json.then(|| JsonPreparedKeys::new(allocator, control)),
        }
    }
    pub fn probe_hash(
        &mut self,
        keys: &PreparedKeyOperations,
        values: &BoundKeyArray<'_>,
        row: usize,
        observe: &mut dyn FnMut(usize) -> Result<(), KernelFailure>,
    ) -> Result<u64, KernelFailure> {
        let allocator = self.allocator;
        keys.probe_hash(values, row, observe, &mut |input, work| {
            crate::trino_hash::probe_leaf(input, allocator, work)
        })
        .map_err(|error| {
            allocator
                .take_recorded_failure()
                .unwrap_or_else(|| failure(error))
        })
    }
    pub fn compare_probe(
        &mut self,
        keys: &PreparedKeyOperations,
        left: &BoundKeyArray<'_>,
        right: &BoundKeyArray<'_>,
        rows: (usize, usize),
        observe: &mut dyn FnMut(usize) -> Result<(), KernelFailure>,
    ) -> Result<KeyComparison, KernelFailure> {
        let allocator = self.allocator;
        let result = keys.compare_probe_keys(
            left,
            right,
            rows,
            allocator,
            self.json
                .as_mut()
                .map(|json| json as &mut dyn JsonKeyStorage<_>),
            observe,
            &mut |a, b, work| crate::variant_value::relation::equal_in(a, b, allocator, work),
            &mut |value, work| crate::trino_hash::probe_leaf(value, allocator, work),
        );
        result.map_err(|error| {
            self.allocator
                .take_recorded_failure()
                .unwrap_or_else(|| failure(error))
        })
    }
    fn compare(
        &mut self,
        keys: &PreparedKeyOperations,
        left: &BoundKeyArray<'_>,
        right: &BoundKeyArray<'_>,
        rows: (usize, usize),
        observe: &mut dyn FnMut(usize) -> Result<(), KernelFailure>,
    ) -> Result<KeyComparison, KernelFailure> {
        let allocator = self.allocator;
        let result = keys.compare_collection_keys(
            left,
            right,
            rows,
            allocator,
            self.json
                .as_mut()
                .map(|json| json as &mut dyn JsonKeyStorage<_>),
            observe,
            &mut |a, b, work| crate::variant_value::relation::equal_in(a, b, allocator, work),
            &mut |value, work| {
                crate::variant_value::relation::hash_in(value, KEY_HASH, allocator, work)
            },
        );
        result.map_err(|error| {
            self.allocator
                .take_recorded_failure()
                .unwrap_or_else(|| failure(error))
        })
    }
    fn hash(
        &mut self,
        keys: &PreparedKeyOperations,
        values: &BoundKeyArray<'_>,
        row: usize,
        observe: &mut dyn FnMut(usize) -> Result<(), KernelFailure>,
    ) -> Result<u64, KernelFailure> {
        let allocator = self.allocator;
        keys.hash_collection_key(
            values,
            row,
            self.json
                .as_mut()
                .map(|json| json as &mut dyn JsonKeyStorage<_>),
            observe,
            &mut |value, work| {
                crate::variant_value::relation::hash_in(value, KEY_HASH, allocator, work)
            },
        )
        .map(|key| key.hash)
        .map_err(|error| {
            allocator
                .take_recorded_failure()
                .unwrap_or_else(|| failure(error))
        })
    }
}

impl<T: Element> ArrayView<'_, '_, T> {
    pub fn compare(
        &self,
        left: usize,
        right: usize,
        direction: ExtremaDirection,
    ) -> Result<Ordering, KernelFailure> {
        if left >= self.len() || right >= self.len() {
            return Err(invalid("order outside array"));
        }
        let work = self.value.work;
        let order = work
            .operations()?
            .order
            .as_ref()
            .ok_or_else(|| invalid("missing selected order"))?;
        let values = self.value.children[0].column.array.as_ref();
        order.compare(
            (values, self.range.start + left),
            (values, self.range.start + right),
            direction,
            &mut work.checkpoints.borrow_mut(),
        )
    }
}
impl<K: Element, V: Element> MapView<'_, '_, K, V> {
    pub fn project_in_input_order(&self) -> Result<bool, KernelFailure> {
        let operations = self.value.work.operations()?;
        if !operations.projection {
            return Err(invalid("undeclared projection"));
        }
        Ok(operations.project_in_input_order)
    }

    pub fn unordered_key(&self, index: usize) -> Result<bool, KernelFailure> {
        if !self.value.work.operations()?.projection || index >= self.len() {
            return Err(invalid("invalid projection key"));
        }
        let array = self.value.children[0].column.array;
        self.value.work.charge(1)?;
        let row = self.range.start + index;
        Ok(match array.data_type() {
            DataType::Float32 => super::input::carrier::<Float32Array>(array)?
                .value(row)
                .is_nan(),
            DataType::Float64 => super::input::carrier::<Float64Array>(array)?
                .value(row)
                .is_nan(),
            _ => false,
        })
    }
    pub fn compare_keys(&self, left: usize, right: usize) -> Result<Ordering, RowFailure> {
        let work = self.value.work;
        if !work.operations()?.projection || left >= self.len() || right >= self.len() {
            return Err(invalid("invalid projection comparison").into());
        }
        work.opaque(|| {
            crate::map_key_order::compare_keys_ordered(
                self.value.children[0].column.array,
                self.range.start + left,
                self.range.start + right,
            )
        })?
        .map_err(|error| match error {
            crate::map_key_order::MapProjectionFailure::UnsupportedKey(_) => work.diagnostic(
                crate::DataFailureReason::InvalidValue,
                format_args!("{error}"),
            ),
            other => RowFailure::data(other),
        })
    }
}
