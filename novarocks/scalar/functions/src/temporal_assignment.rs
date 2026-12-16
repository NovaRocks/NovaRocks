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

//! Type matching for precision changes inside Iceberg values.
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{TemporalType, ValueKind, ValueTypeRef};
pub(crate) fn matches<E>(
    source: &novarocks_scalar_types::FunctionValueType,
    target: &novarocks_scalar_types::FunctionValueType,
    work: &mut impl FnMut() -> Result<(), E>,
) -> Result<bool, E> {
    if !matches!(
        source.value_type().kind(),
        ValueKind::Struct(_) | ValueKind::List(_) | ValueKind::Map { .. }
    ) {
        return Ok(false);
    }
    Ok(check_node(
        source.value_type(),
        source.data_type(),
        target.value_type(),
        target.data_type(),
        work,
    )? == Some(true))
}

fn check_node<E>(
    source: &ValueTypeRef,
    source_layout: &DataType,
    target: &ValueTypeRef,
    target_layout: &DataType,
    work: &mut impl FnMut() -> Result<(), E>,
) -> Result<Option<bool>, E> {
    work()?;
    if source.nullable() && !target.nullable() {
        return Ok(None);
    }
    let mut changes = false;
    let mut check = |source, source_layout, target, target_layout| {
        let result = check_node(source, source_layout, target, target_layout, work)?;
        changes |= result == Some(true);
        Ok(result.is_some())
    };
    match (source.kind(), source_layout, target.kind(), target_layout) {
        (ValueKind::Temporal(source), _, ValueKind::Temporal(target), _) => {
            let supported = matches!(
                (source, target),
                (TemporalType::Time(_), TemporalType::Time(_))
                    | (TemporalType::Timestamp(_), TemporalType::Timestamp(_))
                    | (
                        TemporalType::TimestampWithTimeZone(_),
                        TemporalType::TimestampWithTimeZone(_)
                    )
            );
            return Ok((source == target || supported).then_some(source != target));
        }
        (
            ValueKind::List(source),
            DataType::List(a),
            ValueKind::List(target),
            DataType::List(b),
        ) => {
            if !check(source, a.data_type(), target, b.data_type())? {
                return Ok(None);
            }
        }
        (
            ValueKind::Struct(source),
            DataType::Struct(a),
            ValueKind::Struct(target),
            DataType::Struct(b),
        ) if source.len() == target.len() && a.len() == b.len() => {
            for (((source, a), target), b) in source.iter().zip(a).zip(target).zip(b) {
                if source.name() != target.name()
                    || !check(
                        source.value_type(),
                        a.data_type(),
                        target.value_type(),
                        b.data_type(),
                    )?
                {
                    return Ok(None);
                }
            }
        }
        (
            ValueKind::Map { key: sk, value: sv },
            DataType::Map(a, a_sorted),
            ValueKind::Map { key: tk, value: tv },
            DataType::Map(b, b_sorted),
        ) if a_sorted == b_sorted => {
            let (Some(a), Some(b)) = (entries(a), entries(b)) else {
                return Ok(None);
            };
            if !check(sk, a[0].data_type(), tk, b[0].data_type())?
                || !check(sv, a[1].data_type(), tv, b[1].data_type())?
            {
                return Ok(None);
            }
        }
        _ if source.child_count() == 0
            && source.kind() == target.kind()
            && source_layout == target_layout => {}
        _ => return Ok(None),
    }
    Ok(Some(changes))
}

fn entries(field: &Field) -> Option<&[arrow_schema::FieldRef]> {
    match field.data_type() {
        DataType::Struct(fields) if fields.len() == 2 && !field.is_nullable() => Some(fields),
        _ => None,
    }
}
