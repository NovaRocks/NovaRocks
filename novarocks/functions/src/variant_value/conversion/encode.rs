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

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, FixedSizeBinaryArray, LargeBinaryArray, ListArray,
    MapArray, StructArray,
};
use novarocks_type_contract::{TemporalValue, ValueKind, ValueLogicalType, ValueTypeRef};
use novarocks_value_arrays::variant::{
    Primitive, ValueKind as VariantKind, VariantError, VariantRef, envelope_size,
};

use super::{bad_cast, duplicate_key};
use crate::{
    KernelFailure,
    builtin::{json_sql::read_scalar_value_type, json_sql_selected::RowFailure},
    json_value::{self, FixedText, JsonWork, Kind, Node, Number, Scalar, Scratch},
    kernel_control::internal,
};
use std::{cmp::Ordering, ops::Range};

#[derive(Clone, Copy)]
enum Input<'a> {
    Arrow(&'a dyn Array, &'a ValueTypeRef, usize),
    Json(Node<'a>),
    Variant(VariantRef<'a>),
}

enum Leaf<'a> {
    Primitive(Primitive<'a>),
    Text(FixedText<96>),
}

enum Layout<'a> {
    Leaf(Leaf<'a>),
    Collection {
        object: bool,
        members: Range<usize>,
        ids: usize,
        offsets: usize,
    },
}

struct Plan<'a> {
    input: Input<'a>,
    key: Option<&'a str>,
    field_id: u32,
    layout: Layout<'a>,
    size: usize,
    start: usize,
}

impl<'a> Plan<'a> {
    fn new(input: Input<'a>, key: Option<&'a str>) -> Self {
        Self {
            input,
            key,
            field_id: 0,
            layout: Layout::Leaf(Leaf::Primitive(Primitive::Null)),
            size: 0,
            start: 0,
        }
    }
}

/// Plan direct children first and retain their contiguous input slots. The
/// reverse pass then sizes parents from already measured children.
pub(crate) fn encode_sql_row<'a, W: JsonWork>(
    array: &'a dyn Array,
    ty: &'a ValueTypeRef,
    row: usize,
    work: &mut W,
) -> Result<Vec<u8>, RowFailure> {
    let mut nodes = Scratch::<Plan<'a>, W::Reservation>::new();
    let mut keys = Scratch::<usize, W::Reservation>::new();
    nodes.push(Plan::new(Input::Arrow(array, ty, row), None), work)?;
    for ordinal in 0.. {
        let Some(plan) = nodes.values.get(ordinal) else {
            break;
        };
        work.step()?;
        let input = plan.input;
        let first = nodes.values.len();
        let shape = expand(input, work, &mut |name, child, work| {
            let slot = nodes.values.len();
            nodes.push(Plan::new(child, name), work)?;
            if name.is_some() {
                keys.push(slot, work)?;
            }
            Ok(())
        })?;
        nodes.values[ordinal].layout = match shape {
            Shape::Leaf(leaf) => Layout::Leaf(leaf),
            Shape::Collection { object } => Layout::Collection {
                object,
                members: first..nodes.values.len(),
                ids: 0,
                offsets: 0,
            },
        };
    }

    sort_observed(&mut keys.values, |left, right| {
        compare_names(nodes.values[*left].key, nodes.values[*right].key, work)
    })?;
    let mut dictionary = Scratch::<&str, W::Reservation>::new();
    let mut dictionary_bytes = 0;
    for member in keys.values {
        let node = &mut nodes.values[member];
        let key = node.key.expect("keyed member");
        if compare_names(dictionary.values.last().copied(), Some(key), work)? != Ordering::Equal {
            dictionary_bytes = add(dictionary_bytes, key.len())?;
            dictionary.push(key, work)?;
        }
        node.field_id = u32::try_from(dictionary.values.len() - 1)
            .map_err(|_| extent(dictionary.values.len()))?;
    }

    for ordinal in (0..nodes.values.len()).rev() {
        work.step()?;
        let (before, from) = nodes.values.split_at_mut(ordinal + 1);
        let node = before.last_mut().expect("measured value");
        node.size = match &mut node.layout {
            Layout::Leaf(leaf) => leaf_size(leaf)?,
            Layout::Collection {
                object,
                members,
                ids,
                offsets,
            } => {
                let children = if members.start == members.end {
                    &mut from[..0]
                } else {
                    &mut from[members.start - ordinal - 1..members.end - ordinal - 1]
                };
                if *object {
                    sort_observed(children, |left, right| {
                        work.step()?;
                        Ok(left.field_id.cmp(&right.field_id))
                    })?;
                    for adjacent in children.windows(2) {
                        work.step()?;
                        if adjacent[0].field_id == adjacent[1].field_id {
                            return Err(duplicate_key());
                        }
                    }
                    *ids = width(children.last().map_or(0, |node| node.field_id as usize))?;
                }
                let mut payload = 0;
                for child in children {
                    work.step()?;
                    payload = add(payload, child.size)?;
                }
                *offsets = width(payload)?;
                add(
                    collection_header_len(members.len(), *ids, *offsets)?,
                    payload,
                )?
            }
        };
    }

    let dictionary_width = width(dictionary.values.len().max(dictionary_bytes))?;
    let metadata_len = add(
        add(
            1,
            multiply(add(dictionary.values.len(), 2)?, dictionary_width)?,
        )?,
        dictionary_bytes,
    )?;
    let size = envelope_size(metadata_len, nodes.values[0].size)?;
    work.reserve_output(size)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    while bytes.len() < size {
        work.step()?;
        bytes.resize(size.min(bytes.len().saturating_add(4096)), 0);
    }
    write_unsigned(&mut bytes[..4], size - 4);
    write_dictionary(
        &mut bytes[4..4 + metadata_len],
        &dictionary.values,
        dictionary_width,
        work,
    )?;
    nodes.values[0].start = 4 + metadata_len;
    for ordinal in 0..nodes.values.len() {
        let (before, from) = nodes.values.split_at_mut(ordinal + 1);
        let node = before.last().expect("planned node");
        work.step()?;
        let output = &mut bytes[node.start..node.start + node.size];
        match &node.layout {
            Layout::Leaf(leaf) => write_leaf(output, leaf, work)?,
            Layout::Collection {
                object,
                members,
                ids,
                offsets,
            } => {
                let children = if members.start == members.end {
                    &mut from[..0]
                } else {
                    &mut from[members.start - ordinal - 1..members.end - ordinal - 1]
                };
                write_collection(output, node.start, *object, children, *ids, *offsets, work)?;
            }
        }
    }
    Ok(bytes)
}

enum Shape<'a> {
    Leaf(Leaf<'a>),
    Collection { object: bool },
}
impl<'a> From<Primitive<'a>> for Shape<'a> {
    fn from(value: Primitive<'a>) -> Self {
        Self::Leaf(Leaf::Primitive(value))
    }
}

fn expand<'a, W: JsonWork>(
    input: Input<'a>,
    work: &mut W,
    push: &mut impl FnMut(Option<&'a str>, Input<'a>, &mut W) -> Result<(), RowFailure>,
) -> Result<Shape<'a>, RowFailure> {
    match input {
        Input::Arrow(array, ty, row) => {
            if array.is_null(row) {
                return Ok(Primitive::Null.into());
            }
            match ty.kind() {
                ValueKind::List(item) => {
                    let array = downcast::<ListArray>(array)?;
                    let offsets = array.value_offsets();
                    for index in offsets[row] as usize..offsets[row + 1] as usize {
                        work.step()?;
                        push(
                            None,
                            Input::Arrow(array.values().as_ref(), item, index),
                            work,
                        )?;
                    }
                    Ok(Shape::Collection { object: false })
                }
                ValueKind::Map { value, .. } => {
                    let array = downcast::<MapArray>(array)?;
                    let offsets = array.value_offsets();
                    for index in offsets[row] as usize..offsets[row + 1] as usize {
                        work.step()?;
                        let name = super::read_text(array.keys().as_ref(), index)?;
                        push(
                            Some(name),
                            Input::Arrow(array.values().as_ref(), value, index),
                            work,
                        )?;
                    }
                    Ok(Shape::Collection { object: true })
                }
                ValueKind::Struct(fields) => {
                    let array = downcast::<StructArray>(array)?;
                    for (index, field) in fields.iter().enumerate() {
                        work.step()?;
                        push(
                            Some(field.name()),
                            Input::Arrow(array.column(index).as_ref(), field.value_type(), row),
                            work,
                        )?;
                    }
                    Ok(Shape::Collection { object: true })
                }
                ValueKind::Nominal(ValueLogicalType::Json) => {
                    let raw = downcast::<LargeBinaryArray>(array)?.value(row);
                    expand(Input::Json(Node::from_root(raw)?), work, push)
                }
                ValueKind::Nominal(ValueLogicalType::Variant) => {
                    let raw = downcast::<LargeBinaryArray>(array)?.value(row);
                    expand(
                        Input::Variant(VariantRef::from_serialized(raw)?),
                        work,
                        push,
                    )
                }
                ValueKind::Nominal(ValueLogicalType::Uuid) => {
                    let bytes = downcast::<FixedSizeBinaryArray>(array)?
                        .value(row)
                        .try_into()
                        .map_err(|_| internal("Variant UUID source has the wrong width"))?;
                    Ok(Primitive::Uuid(bytes).into())
                }
                ValueKind::Binary => {
                    let bytes = if let Some(array) = array.as_any().downcast_ref::<BinaryArray>() {
                        array.value(row)
                    } else {
                        downcast::<BinaryViewArray>(array)?.value(row)
                    };
                    Ok(Primitive::Binary(bytes).into())
                }
                _ => {
                    let value = read_scalar_value_type(array, ty, row)?.ok_or_else(|| {
                        internal("non-null Variant source lost its selected value")
                    })?;
                    arrow_scalar(value)
                }
            }
        }
        Input::Json(node) => match node.kind_observed(|| work.step())? {
            Kind::Null => Ok(Primitive::Null.into()),
            Kind::Scalar(scalar) => json_scalar(node, scalar, work),
            Kind::Array(items) | Kind::Object(items) => {
                let mut consumed = 0;
                for index in 0..items.len() {
                    work.step()?;
                    let (key, value, end) = items
                        .raw_next(index, consumed)?
                        .ok_or(crate::json_value::JsonValueError::Extent)?;
                    let key = key
                        .map(|bytes| {
                            json_value::validate_utf8(bytes, &mut || work.step())?;
                            std::str::from_utf8(bytes).map_err(|_| {
                                crate::json_value::ObservedError::Value(
                                    crate::json_value::JsonValueError::Text,
                                )
                            })
                        })
                        .transpose()?;
                    push(key, Input::Json(value), work)?;
                    consumed = end;
                }
                items.raw_next(items.len(), consumed)?;
                Ok(Shape::Collection {
                    object: matches!(node.kind()?, Kind::Object(_)),
                })
            }
        },
        Input::Variant(root) => match root.value().kind() {
            VariantKind::Primitive(_) => super::primitive(root).map(Shape::from),
            VariantKind::Array(items) | VariantKind::Object(items) => {
                let object = matches!(root.value().kind(), VariantKind::Object(_));
                for index in 0..items.len() {
                    work.step()?;
                    let key = if object {
                        let bytes = root.dictionary().key_bytes(items.field_id(index)?)?;
                        observe_bytes(bytes.len(), work)?;
                        Some(std::str::from_utf8(bytes).map_err(VariantError::Utf8)?)
                    } else {
                        None
                    };
                    let child = items.child(index)?.expect("collection member");
                    let child = VariantRef::from_dictionary(root.dictionary(), child.bytes())?;
                    push(key, Input::Variant(child), work)?;
                }
                Ok(Shape::Collection { object })
            }
        },
    }
}

fn downcast<T: Array + 'static>(array: &dyn Array) -> Result<&T, KernelFailure> {
    array
        .as_any()
        .downcast_ref()
        .ok_or_else(|| internal("Variant CAST lost its frozen source carrier"))
}

fn arrow_scalar(value: Scalar<'_>) -> Result<Shape<'_>, RowFailure> {
    Ok(match value {
        Scalar::Boolean(value) => Primitive::Boolean(value),
        Scalar::String(value) => Primitive::String(value.as_bytes()),
        Scalar::TinyInt(value) => Primitive::Int8(value),
        Scalar::SmallInt(value) => Primitive::Int16(value),
        Scalar::Integer(value) => Primitive::Int32(value),
        Scalar::BigInt(value) => Primitive::Int64(value),
        Scalar::Real(value) => Primitive::Float(value),
        Scalar::Double(value) => Primitive::Double(value),
        Scalar::Decimal {
            precision,
            scale,
            coefficient,
        } => match precision {
            1..=9 => {
                Primitive::Decimal4(i32::try_from(coefficient).map_err(|_| bad_cast())?, scale)
            }
            10..=18 => {
                Primitive::Decimal8(i64::try_from(coefficient).map_err(|_| bad_cast())?, scale)
            }
            _ => Primitive::Decimal16(coefficient, scale),
        },
        Scalar::Date(value) => Primitive::Date(value),
        Scalar::Temporal { ty, value } => {
            const PICOS_PER_MICRO: i128 = 1_000_000;
            const PICOS_PER_NANO: i128 = 1_000;
            match value {
                TemporalValue::Time(picos) => Primitive::TimeMicros(
                    i64::try_from(i128::from(picos) / PICOS_PER_MICRO).map_err(|_| bad_cast())?,
                ),
                TemporalValue::Timestamp(instant)
                | TemporalValue::TimestampWithTimeZone { instant, .. } => {
                    let zoned = matches!(value, TemporalValue::TimestampWithTimeZone { .. });
                    let picos = instant.as_picos();
                    if ty.precision().digits() > 6 {
                        let raw = i64::try_from(picos / PICOS_PER_NANO).map_err(|_| bad_cast())?;
                        if zoned {
                            Primitive::TimestampUtcNanos(raw)
                        } else {
                            Primitive::TimestampLocalNanos(raw)
                        }
                    } else {
                        let raw = i64::try_from(picos / PICOS_PER_MICRO).map_err(|_| bad_cast())?;
                        if zoned {
                            Primitive::TimestampUtcMicros(raw)
                        } else {
                            Primitive::TimestampLocalMicros(raw)
                        }
                    }
                }
                _ => return Err(bad_cast()),
            }
        }
        Scalar::Number(_) => {
            return Err(
                internal("SQL Variant conversion received a foreign native Json scalar").into(),
            );
        }
    }
    .into())
}

fn json_scalar<'a, W: JsonWork>(
    node: Node<'a>,
    value: Scalar<'a>,
    work: &mut W,
) -> Result<Shape<'a>, RowFailure> {
    let integer = |number: i128| {
        if number.unsigned_abs() >= 10_u128.pow(38) {
            return Err(bad_cast());
        }
        Ok(if let Ok(number) = i32::try_from(number) {
            Primitive::Int32(number)
        } else if let Ok(number) = i64::try_from(number) {
            Primitive::Int64(number)
        } else {
            Primitive::Decimal16(number, 0)
        })
    };
    Ok(match value {
        Scalar::Boolean(value) => Primitive::Boolean(value).into(),
        Scalar::String(value) => Primitive::String(value.as_bytes()).into(),
        Scalar::TinyInt(value) => integer(i128::from(value))?.into(),
        Scalar::SmallInt(value) => integer(i128::from(value))?.into(),
        Scalar::Integer(value) => integer(i128::from(value))?.into(),
        Scalar::BigInt(value) => integer(i128::from(value))?.into(),
        Scalar::Decimal {
            coefficient,
            scale: 0,
            ..
        } => integer(coefficient)?.into(),
        Scalar::Number(Number::Finite { coefficient, scale }) if scale <= 0 => {
            let extension = if coefficient.last().is_some_and(|last| last & 128 != 0) {
                0xff
            } else {
                0
            };
            let mut bytes = [extension; 16];
            if coefficient.len() > bytes.len() {
                return Err(bad_cast());
            }
            bytes[..coefficient.len()].copy_from_slice(coefficient);
            let value = i128::from_le_bytes(bytes);
            let factor = 10_i128
                .checked_pow(scale.unsigned_abs())
                .ok_or_else(bad_cast)?;
            integer(value.checked_mul(factor).ok_or_else(bad_cast)?)?.into()
        }
        Scalar::Double(value) if value.is_finite() => Primitive::Double(value).into(),
        Scalar::Real(value) if value.is_finite() => {
            let mut text = FixedText::<96>::new();
            json_value::write_scalar_text(&mut text, Scalar::Real(value))
                .map_err(|_| internal("JSON REAL exceeds its numeric token extent"))?;
            let value = text.as_str().parse::<f64>().map_err(|_| bad_cast())?;
            Primitive::Double(value).into()
        }
        Scalar::Decimal { .. } | Scalar::Number(Number::Finite { .. }) => {
            let mut text = FixedText::<256>::new();
            let token = if let Some(token) = node.number_token()? {
                token
            } else {
                if let Scalar::Number(Number::Finite { coefficient, scale }) = value {
                    use std::fmt::Write;
                    let (digits, negative) = json_value::number_digits(coefficient, work)?;
                    write!(
                        &mut text,
                        "{}{}e{}",
                        if negative { "-" } else { "" },
                        digits.as_str(),
                        -scale
                    )
                    .map_err(|_| internal("JSON NUMBER exceeds its projected scalar extent"))?;
                } else {
                    json_value::write_scalar_text(&mut text, value).map_err(|_| {
                        internal("JSON DECIMAL exceeds its projected scalar extent")
                    })?;
                }
                text.as_str()
            };
            let double = token
                .parse::<f64>()
                .ok()
                .filter(|value| value.is_finite())
                .ok_or_else(bad_cast)?;
            Primitive::Double(double).into()
        }
        other => {
            let mut text = FixedText::<96>::new();
            json_value::write_scalar_text(&mut text, other)
                .map_err(|_| internal("JSON projected string exceeds its scalar extent"))?;
            Shape::Leaf(Leaf::Text(text))
        }
    })
}

fn observe_bytes(bytes: usize, work: &mut impl JsonWork) -> Result<(), KernelFailure> {
    for _ in 0..bytes.div_ceil(1024).max(1) {
        work.step()?;
    }
    Ok(())
}

fn compare_names(
    left: Option<&str>,
    right: Option<&str>,
    work: &mut impl JsonWork,
) -> Result<Ordering, RowFailure> {
    let (Some(left), Some(right)) = (left, right) else {
        return Ok(left.cmp(&right));
    };
    for (left, right) in left
        .as_bytes()
        .chunks(256)
        .zip(right.as_bytes().chunks(256))
    {
        work.step()?;
        let order = left.cmp(right);
        if order != Ordering::Equal {
            return Ok(order);
        }
    }
    Ok(left.len().cmp(&right.len()))
}

fn sort_observed<T>(
    items: &mut [T],
    mut compare: impl FnMut(&T, &T) -> Result<Ordering, RowFailure>,
) -> Result<(), RowFailure> {
    fn sift<T>(
        items: &mut [T],
        mut at: usize,
        end: usize,
        compare: &mut impl FnMut(&T, &T) -> Result<Ordering, RowFailure>,
    ) -> Result<(), RowFailure> {
        while at < end / 2 {
            let left = at * 2 + 1;
            let right = left + 1;
            let child = if right < end && compare(&items[left], &items[right])? == Ordering::Less {
                right
            } else {
                left
            };
            if compare(&items[at], &items[child])? != Ordering::Less {
                break;
            }
            items.swap(at, child);
            at = child;
        }
        Ok(())
    }
    for at in (0..items.len() / 2).rev() {
        sift(items, at, items.len(), &mut compare)?;
    }
    for end in (1..items.len()).rev() {
        items.swap(0, end);
        sift(items, 0, end, &mut compare)?;
    }
    Ok(())
}

fn extent(required: usize) -> RowFailure {
    VariantError::EnvelopeSize {
        required: required as u128,
    }
    .into()
}
fn add(left: usize, right: usize) -> Result<usize, RowFailure> {
    left.checked_add(right).ok_or_else(|| extent(usize::MAX))
}
fn multiply(left: usize, right: usize) -> Result<usize, RowFailure> {
    left.checked_mul(right).ok_or_else(|| extent(usize::MAX))
}
fn width(value: usize) -> Result<usize, RowFailure> {
    let value = u32::try_from(value).map_err(|_| extent(value))?;
    Ok(((u32::BITS - value.leading_zeros()) as usize)
        .div_ceil(8)
        .max(1))
}
fn count_width(count: usize) -> Result<usize, RowFailure> {
    if count < 256 {
        Ok(1)
    } else {
        width(count).map(|_| 4)
    }
}
fn collection_header_len(count: usize, ids: usize, offsets: usize) -> Result<usize, RowFailure> {
    add(
        add(1 + count_width(count)?, multiply(count, ids)?)?,
        multiply(add(count, 1)?, offsets)?,
    )
}

fn write_unsigned(out: &mut [u8], value: usize) {
    out.copy_from_slice(&(value as u32).to_le_bytes()[..out.len()]);
}

fn write_dictionary(
    out: &mut [u8],
    keys: &[&str],
    width: usize,
    work: &mut impl JsonWork,
) -> Result<(), RowFailure> {
    out[0] = 1 | 0x10 | ((width as u8 - 1) << 6);
    write_unsigned(&mut out[1..1 + width], keys.len());
    let (directory, payload) = out[1 + width..].split_at_mut((keys.len() + 1) * width);
    let mut offset = 0;
    for (index, key) in keys.iter().enumerate() {
        work.step()?;
        write_unsigned(&mut directory[index * width..(index + 1) * width], offset);
        copy(
            &mut payload[offset..offset + key.len()],
            key.as_bytes(),
            work,
        )?;
        offset += key.len();
    }
    write_unsigned(&mut directory[keys.len() * width..], offset);
    Ok(())
}

fn write_collection(
    out: &mut [u8],
    start: usize,
    object: bool,
    children: &mut [Plan<'_>],
    ids: usize,
    offsets: usize,
    work: &mut impl JsonWork,
) -> Result<(), RowFailure> {
    let count = children.len();
    let count_width = count_width(count)?;
    let mut flags = offsets as u8 - 1;
    if object {
        flags |= ((ids as u8) - 1) << 2;
    }
    if count_width == 4 {
        flags |= if object { 0x10 } else { 4 };
    }
    out[0] = (flags << 2) | if object { 2 } else { 3 };
    write_unsigned(&mut out[1..1 + count_width], count);
    let payload = collection_header_len(count, ids, offsets)?;
    let (id_dir, offset_dir) = out[1 + count_width..payload].split_at_mut(count * ids);
    let mut offset = 0;
    for (ordinal, child) in children.iter_mut().enumerate() {
        work.step()?;
        if object {
            write_unsigned(
                &mut id_dir[ordinal * ids..(ordinal + 1) * ids],
                child.field_id as usize,
            );
        }
        write_unsigned(
            &mut offset_dir[ordinal * offsets..(ordinal + 1) * offsets],
            offset,
        );
        child.start = start + payload + offset;
        offset += child.size;
    }
    write_unsigned(&mut offset_dir[count * offsets..], offset);
    Ok(())
}

fn leaf_kind<'a>(leaf: &'a Leaf<'a>) -> Primitive<'a> {
    match leaf {
        Leaf::Primitive(value) => *value,
        Leaf::Text(text) => Primitive::String(text.as_str().as_bytes()),
    }
}

fn leaf_size(leaf: &Leaf<'_>) -> Result<usize, RowFailure> {
    use Primitive::*;
    Ok(match leaf_kind(leaf) {
        Null | Boolean(_) => 1,
        Int8(_) => 2,
        Int16(_) => 3,
        Int32(_) | Float(_) | Date(_) => 5,
        Int64(_)
        | Double(_)
        | TimeMicros(_)
        | TimestampUtcMicros(_)
        | TimestampLocalMicros(_)
        | TimestampUtcNanos(_)
        | TimestampLocalNanos(_) => 9,
        Decimal4(_, _) => 6,
        Decimal8(_, _) => 10,
        Decimal16(_, _) => 18,
        Uuid(_) => 17,
        String(bytes) if bytes.len() < 64 => 1 + bytes.len(),
        Binary(bytes) | String(bytes) => add(5, bytes.len())?,
    })
}

fn write_leaf(out: &mut [u8], leaf: &Leaf<'_>, work: &mut impl JsonWork) -> Result<(), RowFailure> {
    use Primitive::*;
    macro_rules! fixed {
        ($tag:literal, $value:expr) => {{
            out[0] = $tag << 2;
            out[1..].copy_from_slice(&$value.to_le_bytes());
        }};
    }
    macro_rules! decimal {
        ($tag:literal, $coefficient:expr, $scale:expr) => {{
            out[0] = $tag << 2;
            out[1] = $scale;
            out[2..].copy_from_slice(&$coefficient.to_le_bytes());
        }};
    }
    let value = leaf_kind(leaf);
    match value {
        Null => out[0] = 0,
        Boolean(value) => out[0] = if value { 4 } else { 8 },
        Int8(value) => fixed!(3, value),
        Int16(value) => fixed!(4, value),
        Int32(value) => fixed!(5, value),
        Int64(value) => fixed!(6, value),
        Double(value) => fixed!(7, value),
        Decimal4(value, scale) => decimal!(8, value, scale),
        Decimal8(value, scale) => decimal!(9, value, scale),
        Decimal16(value, scale) => decimal!(10, value, scale),
        Date(value) => fixed!(11, value),
        TimestampUtcMicros(value) => fixed!(12, value),
        TimestampLocalMicros(value) => fixed!(13, value),
        Float(value) => fixed!(14, value),
        String(bytes) if bytes.len() < 64 => {
            out[0] = ((bytes.len() as u8) << 2) | 1;
            copy(&mut out[1..], bytes, work)?;
        }
        Binary(bytes) | String(bytes) => {
            out[0] = (if matches!(value, Binary(_)) { 15 } else { 16 }) << 2;
            write_unsigned(&mut out[1..5], bytes.len());
            copy(&mut out[5..], bytes, work)?;
        }
        TimeMicros(value) => fixed!(17, value),
        TimestampUtcNanos(value) => fixed!(18, value),
        TimestampLocalNanos(value) => fixed!(19, value),
        Uuid(value) => {
            out[0] = 20 << 2;
            out[1..].copy_from_slice(&value);
        }
    }
    Ok(())
}

fn copy(out: &mut [u8], input: &[u8], work: &mut impl JsonWork) -> Result<(), KernelFailure> {
    for (dest, source) in out.chunks_mut(1024).zip(input.chunks(1024)) {
        work.step()?;
        dest.copy_from_slice(source);
    }
    Ok(())
}
