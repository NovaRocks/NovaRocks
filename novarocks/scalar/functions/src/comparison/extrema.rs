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

use super::{ComparisonOperator, FlatLeaf, FlatOrderPolicy, cast, compare_flat, internal, invalid};
use crate::{
    KernelFailure, aggregate_scalar::ExtremaDirection, kernel_input::EvaluationCheckpoints,
};
use arrow_array::{
    Array, FixedSizeListArray, LargeBinaryArray, LargeListArray, ListArray, StructArray,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{CharacterKind, ValueKind, ValueLogicalType, ValueTypeRef};
use std::{cmp::Ordering, ops::Range};

/// Borrowed comparison over an exact selected value layout. Only the winning
/// row address is retained by the scalar caller.
#[derive(Debug, Clone)]
pub struct ExtremaOrder {
    nullable: bool,
    kind: Kind,
}

#[derive(Debug, Clone)]
enum Kind {
    Number,
    Flat(FlatLeaf),
    List(Box<ExtremaOrder>),
    Row(Box<[ExtremaOrder]>),
}

#[derive(Clone, Copy, PartialEq)]
enum Domain {
    Scalar,
    Orderable,
}

#[derive(PartialEq)]
enum Decision {
    Ordered(Ordering),
    Unknown,
    Unordered,
}

impl ExtremaOrder {
    pub fn supports_orderable<E>(
        source: &novarocks_scalar_types::FunctionValueType,
        mut observe: impl FnMut() -> Result<(), E>,
    ) -> Result<bool, E> {
        let ty = source.value_type();
        Ok(crate::position_order::is_orderable_type(ty, &mut observe)?
            && Self::supports_node(ty, source.data_type(), Domain::Orderable, &mut observe)?)
    }

    pub fn prepare_orderable<E>(
        source: &novarocks_scalar_types::FunctionValueType,
        mut observe: impl FnMut() -> Result<(), E>,
    ) -> Result<Option<Self>, E> {
        let ty = source.value_type();
        if !crate::position_order::is_orderable_type(ty, &mut observe)? {
            return Ok(None);
        }
        Self::prepare_node(ty, source.data_type(), Domain::Orderable, &mut observe)
    }

    /// A retained byte winner uses the original value declaration, even
    /// when its intermediate Arrow carrier differs from the input.
    pub(crate) fn compare_bytes(
        left: &[u8],
        right: &[u8],
        declaration: &novarocks_scalar_types::FunctionValueType,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Ordering, KernelFailure> {
        super::byte_order(
            left,
            right,
            super::char_declaration(declaration).is_some(),
            work,
        )
    }

    pub fn prepare<E>(
        declaration: &ValueTypeRef,
        carrier: &DataType,
        mut observe: impl FnMut() -> Result<(), E>,
    ) -> Result<Option<Self>, E> {
        Self::prepare_node(declaration, carrier, Domain::Scalar, &mut observe)
    }

    pub fn supports<E>(
        declaration: &ValueTypeRef,
        carrier: &DataType,
        mut observe: impl FnMut() -> Result<(), E>,
    ) -> Result<bool, E> {
        Self::supports_node(declaration, carrier, Domain::Scalar, &mut observe)
    }

    /// The single-argument window accepts the ordered ROW domain. Scalar
    /// extrema keep their existing subset of physical layouts and leaves.
    pub fn supports_row_window<E>(
        source: &novarocks_scalar_types::FunctionValueType,
        mut observe: impl FnMut() -> Result<(), E>,
    ) -> Result<bool, E> {
        Ok(matches!(source.value_type().kind(), ValueKind::Struct(_))
            && Self::supports_orderable(source, &mut observe)?)
    }

    pub fn prepare_row_window<E>(
        source: &novarocks_scalar_types::FunctionValueType,
        observe: impl FnMut() -> Result<(), E>,
    ) -> Result<Option<Self>, E> {
        if !matches!(source.value_type().kind(), ValueKind::Struct(_)) {
            return Ok(None);
        }
        Self::prepare_orderable(source, observe)
    }

    fn supports_node<E>(
        declaration: &ValueTypeRef,
        carrier: &DataType,
        domain: Domain,
        observe: &mut impl FnMut() -> Result<(), E>,
    ) -> Result<bool, E> {
        observe()?;
        match rule(declaration, carrier, domain) {
            Some(Rule::Flat(_) | Rule::Number) => Ok(true),
            Some(Rule::List(item, layout)) => Self::supports_node(item, layout, domain, observe),
            Some(Rule::Row(fields, layouts)) => {
                for (field, layout) in fields.iter().zip(layouts) {
                    if !Self::supports_node(
                        field.value_type(),
                        layout.data_type(),
                        domain,
                        observe,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn prepare_node<E>(
        declaration: &ValueTypeRef,
        carrier: &DataType,
        domain: Domain,
        observe: &mut impl FnMut() -> Result<(), E>,
    ) -> Result<Option<Self>, E> {
        observe()?;
        let kind = match rule(declaration, carrier, domain) {
            Some(Rule::Flat(leaf)) => Kind::Flat(leaf),
            Some(Rule::Number) => Kind::Number,
            Some(Rule::List(item, layout)) => {
                let Some(child) = Self::prepare_node(item, layout, domain, observe)? else {
                    return Ok(None);
                };
                Kind::List(Box::new(child))
            }
            Some(Rule::Row(fields, layouts)) => {
                let mut children = Vec::with_capacity(fields.len());
                for (field, layout) in fields.iter().zip(layouts) {
                    let Some(child) = Self::prepare_node(
                        field.value_type(),
                        layout.data_type(),
                        domain,
                        observe,
                    )?
                    else {
                        return Ok(None);
                    };
                    children.push(child);
                }
                Kind::Row(children.into_boxed_slice())
            }
            None => return Ok(None),
        };
        Ok(Some(Self {
            nullable: declaration.nullable(),
            kind,
        }))
    }

    pub fn compare(
        &self,
        left: (&dyn Array, usize),
        right: (&dyn Array, usize),
        direction: ExtremaDirection,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Ordering, KernelFailure> {
        match self.decide(left, right, FlatOrderPolicy::Extrema(direction), work)? {
            Decision::Ordered(order) => Ok(order),
            _ => Err(internal("extrema requires a total order")),
        }
    }

    pub(super) fn predicate(
        &self,
        left: (&dyn Array, usize),
        right: (&dyn Array, usize),
        operator: ComparisonOperator,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<bool>, KernelFailure> {
        Ok(
            match self.decide(left, right, FlatOrderPolicy::Operator(operator), work)? {
                Decision::Ordered(order) => Some(operator.apply(order)),
                Decision::Unknown => None,
                Decision::Unordered => Some(false),
            },
        )
    }

    // Only a known equal prefix permits examining the next member. A NaN
    // decides the predicate (even <=), whereas NULL propagates UNKNOWN.
    fn decide(
        &self,
        left: (&dyn Array, usize),
        right: (&dyn Array, usize),
        policy: FlatOrderPolicy,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Decision, KernelFailure> {
        work.step()?;
        let missing = |(value, row): (&dyn Array, usize)| {
            value.data_type() == &DataType::Null || value.is_null(row)
        };
        let (left_null, right_null) = (missing(left), missing(right));
        if left_null || right_null {
            if !self.nullable {
                return Err(invalid("comparison reached a NULL in a required value"));
            }
            return Ok(match policy {
                FlatOrderPolicy::Operator(_) => Decision::Unknown,
                FlatOrderPolicy::Extrema(direction) => {
                    Decision::Ordered(direction.compare_unordered(left_null, right_null))
                }
            });
        }
        match &self.kind {
            Kind::Number => {
                let left = number(left)?;
                let right = number(right)?;
                use novarocks_scalar_types::NumberClass::NaN;
                Ok(match (left.sql_compare(right), policy) {
                    (Some(order), _) => Decision::Ordered(order),
                    (None, FlatOrderPolicy::Operator(_)) => Decision::Unordered,
                    (None, FlatOrderPolicy::Extrema(direction)) => Decision::Ordered(
                        direction.compare_unordered(left.class() == NaN, right.class() == NaN),
                    ),
                })
            }
            Kind::Flat(leaf) => {
                if matches!(policy, FlatOrderPolicy::Operator(_)) {
                    macro_rules! partial {
                        ($array:ty) => {
                            return Ok(cast::<$array>(left.0)?
                                .value(left.1)
                                .partial_cmp(&cast::<$array>(right.0)?.value(right.1))
                                .map_or(Decision::Unordered, Decision::Ordered))
                        };
                    }
                    match leaf {
                        FlatLeaf::Float16 => partial!(arrow_array::Float16Array),
                        FlatLeaf::Float32 => partial!(arrow_array::Float32Array),
                        FlatLeaf::Float64 => partial!(arrow_array::Float64Array),
                        _ => {}
                    }
                }
                compare_flat(
                    *leaf,
                    left,
                    right,
                    (self.nullable, self.nullable),
                    policy,
                    work,
                )?
                .map(Decision::Ordered)
                .ok_or_else(|| invalid("comparison returned NULL for present values"))
            }
            Kind::List(item) => {
                let (lhs, l) = list_members(left)?;
                let (rhs, r) = list_members(right)?;
                let lengths = l.len().cmp(&r.len());
                for (left, right) in l.zip(r) {
                    let order = item.decide((lhs, left), (rhs, right), policy, work)?;
                    if order != Decision::Ordered(Ordering::Equal) {
                        return Ok(order);
                    }
                }
                Ok(Decision::Ordered(lengths))
            }
            Kind::Row(fields) => {
                let lhs = cast::<StructArray>(left.0)?;
                let rhs = cast::<StructArray>(right.0)?;
                for (index, field) in fields.iter().enumerate() {
                    let order = field.decide(
                        (lhs.column(index).as_ref(), left.1),
                        (rhs.column(index).as_ref(), right.1),
                        policy,
                        work,
                    )?;
                    if order != Decision::Ordered(Ordering::Equal) {
                        return Ok(order);
                    }
                }
                Ok(Decision::Ordered(Ordering::Equal))
            }
        }
    }
}

fn number(
    (array, row): (&dyn Array, usize),
) -> Result<novarocks_scalar_types::NumberRef<'_>, KernelFailure> {
    let values = cast::<LargeBinaryArray>(array)?;
    novarocks_scalar_types::NumberRef::decode(values.value(row))
        .map_err(|cause| internal(&cause.to_string()))
}

fn list_members(
    (array, row): (&dyn Array, usize),
) -> Result<(&dyn Array, Range<usize>), KernelFailure> {
    match array.data_type() {
        DataType::List(_) => {
            let array = cast::<ListArray>(array)?;
            let offsets = array.value_offsets();
            Ok((
                array.values().as_ref(),
                offsets[row] as usize..offsets[row + 1] as usize,
            ))
        }
        DataType::LargeList(_) => {
            let array = cast::<LargeListArray>(array)?;
            let offsets = array.value_offsets();
            Ok((
                array.values().as_ref(),
                offsets[row] as usize..offsets[row + 1] as usize,
            ))
        }
        DataType::FixedSizeList(_, width) => {
            let array = cast::<FixedSizeListArray>(array)?;
            let width =
                usize::try_from(*width).map_err(|_| invalid("negative fixed array width"))?;
            let start = row * width;
            Ok((array.values().as_ref(), start..start + width))
        }
        _ => Err(invalid("invalid extrema array carrier")),
    }
}

enum Rule<'a> {
    Number,
    Flat(FlatLeaf),
    List(&'a ValueTypeRef, &'a DataType),
    Row(
        &'a [novarocks_scalar_types::ValueField],
        &'a arrow_schema::Fields,
    ),
}

fn rule<'a>(
    declaration: &'a ValueTypeRef,
    carrier: &'a DataType,
    domain: Domain,
) -> Option<Rule<'a>> {
    Some(match (declaration.kind(), carrier) {
        (_, DataType::Timestamp(_, Some(zone)))
            if zone.parse::<arrow_array::timezone::Tz>().is_err() =>
        {
            return None;
        }
        (ValueKind::List(item), DataType::List(field)) => Rule::List(item, field.data_type()),
        (ValueKind::List(item), DataType::LargeList(field)) if domain == Domain::Orderable => {
            Rule::List(item, field.data_type())
        }
        (ValueKind::FixedSizeList { item, length }, DataType::FixedSizeList(field, width))
            if domain == Domain::Orderable && length == width =>
        {
            Rule::List(item, field.data_type())
        }
        (ValueKind::Nominal(ValueLogicalType::Number), DataType::LargeBinary)
            if domain == Domain::Orderable =>
        {
            Rule::Number
        }
        (ValueKind::Struct(fields), DataType::Struct(layout)) if fields.len() == layout.len() => {
            Rule::Row(fields, layout)
        }
        (ValueKind::Temporal(temporal), _) => Rule::Flat(FlatLeaf::Temporal(*temporal)),
        (ValueKind::BoundedCharacter(character), DataType::Utf8 | DataType::Utf8View)
            if character.kind() == CharacterKind::Char =>
        {
            Rule::Flat(if carrier == &DataType::Utf8View {
                FlatLeaf::CharView
            } else {
                FlatLeaf::Char
            })
        }
        (ValueKind::Nominal(ValueLogicalType::LargeInt), DataType::FixedSizeBinary(16)) => {
            Rule::Flat(FlatLeaf::LargeInt)
        }
        (
            ValueKind::Nominal(ValueLogicalType::Uuid | ValueLogicalType::IpAddress),
            DataType::FixedSizeBinary(16),
        ) => Rule::Flat(FlatLeaf::FixedSizeBinary),
        (
            ValueKind::Scalar(_)
            | ValueKind::String
            | ValueKind::BoundedCharacter(_)
            | ValueKind::Binary,
            _,
        ) => Rule::Flat(FlatLeaf::from_type(carrier)?),
        _ => return None,
    })
}
