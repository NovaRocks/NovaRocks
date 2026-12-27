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

//! Navigate borrowed, nominal F6 items. Only the selected scalar needs its
//! textual presentation; a selected container stays in the native format.
use super::*;
use json_value::{Input, Kind};

fn kind<'a>(node: Node<'a>, work: &mut impl JsonWork) -> Result<Kind<'a>, JsonError> {
    node.kind_observed(|| work.step()).map_err(|e| match e {
        ObservedError::Control(cause) => cause.into(),
        ObservedError::Value(cause) => cause.into(),
    })
}

pub(super) fn scalar(bytes: &[u8], work: &mut impl JsonWork) -> Read<bool> {
    Ok(Some(matches!(
        kind(Node::from_root(bytes)?, work)?,
        Kind::Null | Kind::Scalar(_)
    )))
}

pub(super) fn length(bytes: &[u8], work: &mut impl JsonWork) -> Read<i64> {
    Ok(match kind(Node::from_root(bytes)?, work)? {
        Kind::Array(items) => Some(items.len() as i64),
        _ => None,
    })
}

fn select<'a>(bytes: &'a [u8], path: Path<'_>, work: &mut impl JsonWork) -> Read<Node<'a>> {
    let mut node = Node::from_root(bytes)?;
    let mut steps = path.steps();
    while let Some(step) = steps.next_step(|| work.step())? {
        let child = match kind(node, work)? {
            Kind::Array(items) => {
                let Some(i) = step.index(|| work.step())? else {
                    return Ok(None);
                };
                items.get(i)?.map(|entry| entry.value)
            }
            Kind::Object(items) => {
                let mut child = None;
                for entry in items.entries() {
                    work.step()?;
                    let entry = entry?;
                    let key = entry.key.ok_or(JsonValueError::Scalar)?;
                    for _ in key.as_bytes().chunks(32) {
                        work.step()?;
                    }
                    if key.chars().eq(step.chars()) {
                        child = Some(entry.value);
                        break;
                    }
                }
                child
            }
            _ => None,
        };
        let Some(child) = child else { return Ok(None) };
        node = child;
    }
    Ok(Some(node))
}

pub(super) fn size(bytes: &[u8], path: Path<'_>, work: &mut impl JsonWork) -> Read<i64> {
    let Some(node) = select(bytes, path, work)? else {
        return Ok(None);
    };
    Ok(Some(match kind(node, work)? {
        Kind::Array(items) | Kind::Object(items) => items.len() as i64,
        _ => 0,
    }))
}

fn render(
    node: Node<'_>,
    row: &RowWork<'_>,
    work: &mut impl JsonWork,
) -> Result<String, JsonError> {
    let mut temporary = row.json()?;
    let encoded = json_value::encode(Input::Encoded(node), &mut temporary)?;
    json_value::format(&encoded, work)
}

pub(super) fn extract(
    bytes: &[u8],
    path: Path<'_>,
    row: &RowWork<'_>,
    work: &mut impl JsonWork,
) -> Read<String> {
    let Some(node) = select(bytes, path, work)? else {
        return Ok(None);
    };
    match kind(node, work)? {
        Kind::Scalar(Scalar::String(s)) => copy_text(s, work).map(Some),
        Kind::Scalar(_) => {
            let mut text = render(node, row, work)?;
            // Temporal and non-finite scalars are quoted by the JSON writer.
            if text.starts_with('"') {
                text.pop();
                text.remove(0);
            }
            Ok(Some(text))
        }
        _ => Ok(None),
    }
}

pub(super) fn extract_value(
    bytes: &[u8],
    path: Path<'_>,
    work: &mut impl JsonWork,
) -> Read<Vec<u8>> {
    let Some(node) = select(bytes, path, work)? else {
        return Ok(None);
    };
    json_value::encode_extracted(node, work).map(Some)
}

pub(super) fn get(bytes: &[u8], index: i64, work: &mut impl JsonWork) -> Read<Vec<u8>> {
    let Kind::Array(items) = kind(Node::from_root(bytes)?, work)? else {
        return Ok(None);
    };
    let offset = if index < 0 {
        items.len() as i64 + index
    } else {
        index
    };
    let Ok(i) = usize::try_from(offset) else {
        return Ok(None);
    };
    let Some(entry) = items.get(i)? else {
        return Ok(None);
    };
    if matches!(kind(entry.value, work)?, Kind::Null) {
        return Ok(None);
    }
    json_value::encode(Input::Encoded(entry.value), work).map(Some)
}

pub(super) fn contains(
    bytes: &[u8],
    needle: Needle<'_>,
    row: &RowWork<'_>,
    work: &mut impl JsonWork,
) -> Read<bool> {
    let Kind::Array(items) = kind(Node::from_root(bytes)?, work)? else {
        return Ok(None);
    };
    for item in items.entries() {
        let node = item?.value;
        let Kind::Scalar(value) = kind(node, work)? else {
            continue;
        };
        use Scalar::*;
        let hit = match (value, needle) {
            (Boolean(b), Needle::Bool(want)) => b == want,
            (String(text), Needle::Text(want)) => text == want,
            (Date(_) | Temporal { .. }, Needle::Text(want)) => {
                let mut tmp = row.json()?;
                let text = render(node, row, &mut tmp)?;
                text.strip_prefix('"').and_then(|s| s.strip_suffix('"')) == Some(want)
            }
            (TinyInt(i), Needle::Int(want)) => i64::from(i) == want,
            (SmallInt(i), Needle::Int(want)) => i64::from(i) == want,
            (Integer(i), Needle::Int(want)) => i64::from(i) == want,
            (BigInt(i), Needle::Int(want)) => i == want,
            (
                Decimal {
                    scale: 0,
                    coefficient,
                    ..
                },
                Needle::Int(want),
            ) => coefficient == i128::from(want),
            (Number(json_value::Number::Finite { scale, .. }), Needle::Int(_)) if scale <= 0 => {
                let mut tmp = row.json()?;
                needle.number(&render(node, row, &mut tmp)?, row)?
            }
            (Real(_) | Double(_) | Decimal { .. } | Number(_), Needle::Float(_)) => {
                let mut tmp = row.json()?;
                needle.number(&render(node, row, &mut tmp)?, row)?
            }
            _ => false,
        };
        if hit {
            return Ok(Some(true));
        }
    }
    Ok(Some(false))
}
