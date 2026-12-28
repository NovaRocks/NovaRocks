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

//! The ordered view shares the reachable-value decoder with grouping.
//! Only the order key is normalized. Input payloads remain untouched.
use super::*;
use crate::ordered::Order;
use novarocks_scalar_types::{CharacterKind, ValueLogicalType};
use std::cmp::Ordering;

pub(crate) fn prepare<E>(
    declaration: &FunctionValueType,
    work: &mut Work<'_, E>,
) -> Result<PreparedKeyOperations, ValueFailure<E>> {
    if !novarocks_scalar_types::is_orderable_observed(declaration.value_type(), work)
        .map_err(ValueFailure::Caller)?
    {
        return Err(invalid(ValueViolation::Layout).into());
    }
    Ok(PreparedKeyOperations {
        declaration: declaration.clone(),
        relation: KeyRelation::Identical,
        has_json: false,
        variant_leaves: false,
    })
}

enum Body<'a> {
    Null,
    Fixed([u8; 32], usize),
    Number(novarocks_scalar_types::NumberRef<'a>),
    Bytes(&'a [u8], Bytes),
    Sequence(Sequence<'a>, bool),
}

#[derive(Clone, Copy)]
enum Bytes {
    Variable,
    Char,
    Fixed,
}

impl Body<'_> {
    fn fixed<const N: usize>(bytes: [u8; N]) -> Self {
        let mut data = [0; 32];
        data[..N].copy_from_slice(&bytes);
        Self::Fixed(data, N)
    }
}

fn read<'a, E>(
    pos: Position<'a>,
    first: bool,
    work: &mut Work<'_, E>,
) -> Result<Body<'a>, ValueFailure<E>> {
    macro_rules! float {
        ($x:expr, $uint:ty) => {{
            let value = $x;
            let sign = (1 as $uint) << (<$uint>::BITS - 1);
            let bits = if value.is_nan() {
                if first { 0 } else { <$uint>::MAX }
            } else if value == 0.0 {
                sign
            } else if value.is_sign_negative() {
                !value.to_bits()
            } else {
                value.to_bits() ^ sign
            };
            Body::fixed(bits.to_be_bytes())
        }};
    }
    Ok(match pos.read(work)? {
        Value::Null => Body::Null,
        Value::Float32(v) => float!(v, u32),
        Value::Float64(v) => float!(v, u64),
        Value::Number(n) => Body::Number(n),
        Value::Inline(mut bytes, len) => {
            match pos.ty.kind() {
                // Retained fixed bytes and temporal relation keys already use
                // big-endian order. Only LARGEINT has a signed leading bit.
                ValueKind::Nominal(ValueLogicalType::LargeInt) => bytes[0] ^= 0x80,
                ValueKind::Temporal(_)
                | ValueKind::Nominal(ValueLogicalType::Uuid | ValueLogicalType::IpAddress)
                | ValueKind::Scalar(DataType::Boolean | DataType::FixedSizeBinary(_)) => {}
                _ => {
                    bytes[..len].reverse();
                    bytes[0] ^= 0x80;
                }
            }
            Body::Fixed(bytes, len)
        }
        Value::Bytes(bytes) => match pos.ty.kind() {
            ValueKind::Nominal(ValueLogicalType::LargeInt) => {
                let mut data: [u8; 16] = bytes
                    .try_into()
                    .map_err(|_| invalid(ValueViolation::Carrier))?;
                data[0] ^= 0x80;
                Body::fixed(data)
            }
            ValueKind::BoundedCharacter(ty) if ty.kind() == CharacterKind::Char => {
                Body::Bytes(bytes, Bytes::Char)
            }
            ValueKind::Nominal(ValueLogicalType::Uuid | ValueLogicalType::IpAddress)
            | ValueKind::Scalar(DataType::FixedSizeBinary(16)) => {
                let data: [u8; 16] = bytes
                    .try_into()
                    .map_err(|_| invalid(ValueViolation::Carrier))?;
                Body::fixed(data)
            }
            ValueKind::Scalar(DataType::FixedSizeBinary(_)) => Body::Bytes(bytes, Bytes::Fixed),
            _ => Body::Bytes(bytes, Bytes::Variable),
        },
        Value::Sequence(seq) => Body::Sequence(seq, !matches!(pos.ty.kind(), ValueKind::Struct(_))),
        _ => return Err(invalid(ValueViolation::Layout).into()),
    })
}

// Design: ADR-0406 (docs/adr/ADR-0406-share-typed-ordering-and-preserve-window-frames.md)
pub(crate) fn compare<E>(
    (a, i): (&BoundKeyArray<'_>, usize),
    (b, j): (&BoundKeyArray<'_>, usize),
    order: Order,
    work: &mut Work<'_, E>,
) -> Result<Ordering, ValueFailure<E>> {
    if !std::ptr::eq(a.operations, b.operations) {
        a.operations.check_input(b, work)?;
    }
    compare_at(a.position(i)?, b.position(j)?, order, work)
}

/// Compare two retained positions of an admitted ordered declaration.
/// The state owner lends only the values reachable from each position.
pub fn compare_retained<E>(
    declaration: &ValueTypeRef,
    left: Option<&dyn RetainedKeyValue>,
    right: Option<&dyn RetainedKeyValue>,
    order: Order,
    work: &mut Work<'_, E>,
) -> Result<Ordering, ValueFailure<E>> {
    compare_at(
        Position::retained(declaration, left),
        Position::retained(declaration, right),
        order,
        work,
    )
}

fn compare_at<E>(
    a: Position<'_>,
    b: Position<'_>,
    order: Order,
    work: &mut Work<'_, E>,
) -> Result<Ordering, ValueFailure<E>> {
    let first = order.nulls_first;
    let cmp = match (read(a, first, work)?, read(b, first, work)?) {
        (Body::Null, Body::Null) => return Ok(Ordering::Equal),
        (Body::Null, _) => return Ok(null_tag(first).cmp(&0x80)),
        (_, Body::Null) => return Ok(0x80u8.cmp(&null_tag(first))),
        (Body::Number(a), Body::Number(b)) => a.compare(b),
        (Body::Fixed(a, n), Body::Fixed(b, m)) => a[..n].cmp(&b[..m]),
        (Body::Bytes(a, kind), Body::Bytes(b, _)) => compare_bytes(a, b, kind, work)?,
        (Body::Sequence(a, _), Body::Sequence(b, _)) => {
            let mut result = Ordering::Equal;
            for index in 0..a.len().min(b.len()) {
                result = compare_at(
                    a.at(index),
                    b.at(index),
                    Order {
                        descending: false,
                        nulls_first: first,
                    },
                    work,
                )?;
                if !result.is_eq() {
                    break;
                }
            }
            result.then_with(|| a.len().cmp(&b.len()))
        }
        _ => return Err(invalid(ValueViolation::Layout).into()),
    };
    Ok(if order.descending { cmp.reverse() } else { cmp })
}

fn compare_bytes<E>(
    a: &[u8],
    b: &[u8],
    kind: Bytes,
    work: &mut Work<'_, E>,
) -> Result<Ordering, ValueFailure<E>> {
    let len = a.len().min(b.len());
    for (x, y) in a[..len].chunks(BYTE_BLOCK).zip(b[..len].chunks(BYTE_BLOCK)) {
        work(x.len()).map_err(ValueFailure::Caller)?;
        let cmp = x.cmp(y);
        if !cmp.is_eq() {
            return Ok(cmp);
        }
    }
    if matches!(kind, Bytes::Char) && a.len() != b.len() {
        let (tail, reverse) = if a.len() > len {
            (&a[len..], false)
        } else {
            (&b[len..], true)
        };
        for block in tail.chunks(BYTE_BLOCK) {
            work(block.len()).map_err(ValueFailure::Caller)?;
            if let Some(v) = block.iter().find(|&&v| v != b' ') {
                let cmp = v.cmp(&b' ');
                return Ok(if reverse { cmp.reverse() } else { cmp });
            }
        }
        return Ok(Ordering::Equal);
    }
    Ok(a.len().cmp(&b.len()))
}

pub(crate) fn write<E>(
    values: &BoundKeyArray<'_>,
    row: usize,
    order: Order,
    work: &mut Work<'_, E>,
    out: &mut KeyWriter<'_, E>,
) -> Result<(), ValueFailure<E>> {
    let value = read(values.position(row)?, order.nulls_first, work)?;
    if matches!(value, Body::Null) {
        return out(&[null_tag(order.nulls_first)]);
    }
    out(&[0x80])?;
    let mut sink = Sink {
        out,
        descending: order.descending,
        first: order.nulls_first,
    };
    sink.body(value, work)
}

fn null_tag(first: bool) -> u8 {
    if first { 0 } else { 0xff }
}

struct Sink<'a, 'b, E> {
    out: &'a mut KeyWriter<'b, E>,
    descending: bool,
    first: bool,
}

impl<E> Sink<'_, '_, E> {
    // DESC complements the entire body once, including nested NULL tags.
    fn emit(&mut self, bytes: &[u8]) -> Result<(), ValueFailure<E>> {
        if !self.descending {
            return (self.out)(bytes);
        }
        let mut buffer = [0; 256];
        for block in bytes.chunks(buffer.len()) {
            for (dst, src) in buffer.iter_mut().zip(block) {
                *dst = !src;
            }
            (self.out)(&buffer[..block.len()])?;
        }
        Ok(())
    }

    fn body(&mut self, value: Body<'_>, work: &mut Work<'_, E>) -> Result<(), ValueFailure<E>> {
        match value {
            Body::Null => self.emit(&[null_tag(self.first)]),
            Body::Number(value) => self.emit(&value.order_bytes()),
            Body::Fixed(data, len) => self.emit(&data[..len]),
            Body::Sequence(seq, list) => {
                for i in 0..seq.len() {
                    if list {
                        self.emit(&[1])?;
                    }
                    let child = read(seq.at(i), self.first, work)?;
                    if !matches!(child, Body::Null) {
                        self.emit(&[0x80])?;
                    }
                    self.body(child, work)?;
                }
                if list {
                    self.emit(&[0])?;
                }
                Ok(())
            }
            Body::Bytes(bytes, kind) => self.bytes(bytes, kind, work),
        }
    }

    fn bytes(
        &mut self,
        bytes: &[u8],
        kind: Bytes,
        work: &mut Work<'_, E>,
    ) -> Result<(), ValueFailure<E>> {
        let escape = match kind {
            Bytes::Fixed => {
                for block in bytes.chunks(BYTE_BLOCK) {
                    work(block.len()).map_err(ValueFailure::Caller)?;
                    self.emit(block)?;
                }
                return Ok(());
            }
            Bytes::Variable => 0,
            Bytes::Char => b' ',
        };
        // A CHAR space run sorts before or after the virtual padding at
        // the end of a shorter value according to the first non-space byte.
        let mut spaces = 0;
        for block in bytes.chunks(BYTE_BLOCK) {
            work(block.len()).map_err(ValueFailure::Caller)?;
            let mut start = 0;
            for (i, &byte) in block.iter().enumerate() {
                if byte == escape {
                    if start < i {
                        self.emit(&block[start..i])?;
                    }
                    if escape == 0 {
                        self.emit(&[0, 0xff])?;
                    } else {
                        spaces += 1;
                    }
                    start = i + 1;
                } else if spaces > 0 {
                    let code = if byte < b' ' { 0 } else { 0xff };
                    while spaces > 0 {
                        let count = spaces.min(BYTE_BLOCK);
                        work(count).map_err(ValueFailure::Caller)?;
                        for _ in 0..count {
                            self.emit(&[b' ', code])?;
                        }
                        spaces -= count;
                    }
                }
            }
            if start < block.len() {
                self.emit(&block[start..])?;
            }
        }
        self.emit(if escape == 0 { &[0, 0] } else { &[b' ', 0x80] })
    }
}
