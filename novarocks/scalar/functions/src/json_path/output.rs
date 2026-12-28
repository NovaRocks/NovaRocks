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

use super::buffers::{BufferWork, PathBuffer, binary_encoding};
use super::{PathItem, PathRow};
use crate::KernelFailure;
use crate::json_sql::encode_binary;
use crate::json_value::{
    self, Input, JsonError, JsonWork, Kind, Scalar, Scratch,
    build::{Event, Scan, Source, encode_scan},
};
use crate::kernel_control::internal;
use novarocks_function_types::json_path::{JsonPathEncoding, JsonPathOutput, JsonPathWrapper};

#[derive(Debug)]
pub enum PathOutputError {
    Data(&'static str),
    Host(KernelFailure),
}

impl From<KernelFailure> for PathOutputError {
    fn from(error: KernelFailure) -> Self {
        Self::Host(error)
    }
}

impl From<JsonError> for PathOutputError {
    fn from(error: JsonError) -> Self {
        match error {
            JsonError::Depth => Self::Data("SQL/JSON result exceeds JSON container depth"),
            JsonError::Value(error) => Self::Host(KernelFailure::from_domain(error)),
            JsonError::Host(error) => Self::Host(error),
            JsonError::InvalidText(_) => {
                Self::Host(internal("SQL/JSON output attempted text parsing"))
            }
        }
    }
}

pub fn serialize_path_query<W: JsonWork, R>(
    result: &PathRow<'_, R>,
    wrapper: JsonPathWrapper,
    output: JsonPathOutput,
    work: &mut W,
) -> Result<PathBuffer<W::Reservation>, PathOutputError> {
    let items = result.items();
    let [single] = items else {
        return match wrapper {
            JsonPathWrapper::None => Err(PathOutputError::Data(
                "JSON_QUERY requires a singleton result",
            )),
            _ => encode_result(result, true, output, work),
        };
    };
    let wrap = match wrapper {
        JsonPathWrapper::None => false,
        JsonPathWrapper::Unconditional => true,
        JsonPathWrapper::Conditional => match single {
            PathItem::GeneratedObject(_) => false,
            PathItem::JsonValue(node) => !matches!(
                node.kind_observed(|| work.step()).map_err(observed)?,
                Kind::Array(_) | Kind::Object(_),
            ),
            _ => true,
        },
    };
    if !wrap
        && omits_quotes(output)
        && let Some(text) = string(*single, work)?
    {
        return encode_text(text, output, false, work).map_err(Into::into);
    }
    encode_result(result, wrap, output, work)
}

pub fn serialize_path_empty<W: JsonWork>(
    object: bool,
    output: JsonPathOutput,
    work: &mut W,
) -> Result<PathBuffer<W::Reservation>, PathOutputError> {
    let input = if object {
        Input::Object(&[])
    } else {
        Input::Array(&[])
    };
    let mut buffer = BufferWork::new(work);
    let bytes = json_value::encode(input, &mut buffer)?;
    let json_value_bytes = buffer.finish(bytes)?;
    render(json_value_bytes, output, work)
}

fn encode_result<W: JsonWork, R>(
    result: &PathRow<'_, R>,
    wrap: bool,
    output: JsonPathOutput,
    work: &mut W,
) -> Result<PathBuffer<W::Reservation>, PathOutputError> {
    let json_value_bytes = encode_items(result, result.items(), wrap, work)?;
    render(json_value_bytes, output, work)
}

fn encode_items<W: JsonWork, R>(
    row: &PathRow<'_, R>,
    items: &[PathItem<'_>],
    wrap: bool,
    work: &mut W,
) -> Result<PathBuffer<W::Reservation>, PathOutputError> {
    let mut buffer = BufferWork::new(work);
    let bytes = encode_scan(&mut buffer, |_| {
        Ok(PathScan {
            row,
            items,
            frames: Scratch::new(),
            wrap,
            started: false,
            next: 0,
            closed: false,
        })
    })?;
    buffer.finish(bytes).map_err(Into::into)
}

/// Encode each selected item as its own JSON value. A typed PASSING item
/// keeps its scalar type, so later paths over the item still observe it.
pub fn serialize_path_items<W: JsonWork, R>(
    result: &PathRow<'_, R>,
    work: &mut W,
) -> Result<PathItems<W::Reservation>, PathOutputError> {
    let mut values = Scratch::new();
    for item in result.items() {
        let value = encode_items(result, std::slice::from_ref(item), false, work)?;
        values.push(value, work)?;
    }
    Ok(PathItems { values })
}

/// One row's items with the reservations that cover their encodings.
pub struct PathItems<R> {
    values: Scratch<PathBuffer<R>, R>,
}

impl<R> PathItems<R> {
    pub fn empty() -> Self {
        Self {
            values: Scratch::new(),
        }
    }

    pub(super) fn values(&self) -> &[PathBuffer<R>] {
        &self.values
    }
}

fn render<W: JsonWork>(
    json_value_bytes: PathBuffer<W::Reservation>,
    output: JsonPathOutput,
    work: &mut W,
) -> Result<PathBuffer<W::Reservation>, PathOutputError> {
    if output == JsonPathOutput::JsonValue {
        return Ok(json_value_bytes);
    }
    if omits_quotes(output) {
        let node = json_value::Node::from_root(json_value_bytes.as_bytes())
            .map_err(KernelFailure::from_domain)?;
        if let Kind::Scalar(Scalar::String(text)) =
            node.kind_observed(|| work.step()).map_err(observed)?
        {
            return encode_text(text, output, false, work).map_err(Into::into);
        }
    }
    let mut buffer = BufferWork::new(work);
    let text = json_value::format(json_value_bytes.as_bytes(), &mut buffer)?;
    let text = buffer.finish_text(text)?;
    encode_text(&text.text, output, true, work).map_err(Into::into)
}

fn omits_quotes(output: JsonPathOutput) -> bool {
    matches!(
        output,
        JsonPathOutput::Text { omit_quotes: true }
            | JsonPathOutput::Binary {
                omit_quotes: true,
                ..
            }
    )
}

fn encode_text<W: JsonWork>(
    text: &str,
    output: JsonPathOutput,
    escape_supplementary: bool,
    work: &mut W,
) -> Result<PathBuffer<W::Reservation>, KernelFailure> {
    let encoding = match output {
        JsonPathOutput::Binary { encoding, .. } => encoding,
        _ => JsonPathEncoding::Utf8,
    };
    let mut buffer = BufferWork::new(work);
    if encoding != JsonPathEncoding::Utf8 {
        let bytes = encode_binary(text, binary_encoding(encoding), &mut buffer)?;
        return buffer.finish(bytes);
    }
    let size = if escape_supplementary {
        text.chars().try_fold(0usize, |size, ch| {
            buffer.step()?;
            size.checked_add(if ch.len_utf16() == 2 {
                12
            } else {
                ch.len_utf8()
            })
            .ok_or(KernelFailure::ResourceExhausted)
        })?
    } else {
        text.len()
    };
    buffer.reserve_output(size)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    if escape_supplementary {
        for ch in text.chars() {
            buffer.step()?;
            if ch.len_utf16() == 2 {
                let mut units = [0u16; 2];
                for &mut unit in ch.encode_utf16(&mut units) {
                    const HEX: &[u8; 16] = b"0123456789ABCDEF";
                    bytes.extend_from_slice(b"\\u");
                    for shift in [12, 8, 4, 0] {
                        bytes.push(HEX[usize::from((unit >> shift) & 15)]);
                    }
                }
            } else {
                let mut text = [0; 4];
                bytes.extend_from_slice(ch.encode_utf8(&mut text).as_bytes());
            }
        }
    } else {
        for chunk in text.as_bytes().chunks(128) {
            buffer.step()?;
            bytes.extend_from_slice(chunk);
        }
    }
    buffer.finish(bytes)
}

fn string<'a>(
    item: PathItem<'a>,
    work: &mut impl JsonWork,
) -> Result<Option<&'a str>, KernelFailure> {
    Ok(match item {
        PathItem::Scalar(Scalar::String(text)) => Some(text),
        PathItem::JsonValue(node) => match node.kind_observed(|| work.step()).map_err(observed)? {
            Kind::Scalar(Scalar::String(text)) => Some(text),
            _ => None,
        },
        _ => None,
    })
}

fn observed(error: json_value::ObservedError<KernelFailure>) -> KernelFailure {
    match error {
        json_value::ObservedError::Control(error) => error,
        json_value::ObservedError::Value(error) => KernelFailure::from_domain(error),
    }
}

enum RenderFrame<'a> {
    Item(&'a PathItem<'a>),
    Object { index: usize, slot: u8 },
}

struct PathScan<'a, R, W: JsonWork> {
    row: &'a PathRow<'a, R>,
    items: &'a [PathItem<'a>],
    frames: Scratch<RenderFrame<'a>, W::Reservation>,
    wrap: bool,
    started: bool,
    next: usize,
    closed: bool,
}

impl<'a, R, W: JsonWork> Scan<'a, W> for PathScan<'a, R, W> {
    fn advance(&mut self, work: &mut W) -> Result<Option<Event<'a>>, JsonError> {
        let frame = if let Some(frame) = self.frames.pop() {
            frame
        } else {
            if self.wrap && !self.started {
                self.started = true;
                return Ok(Some(Event::Start(false)));
            }
            if let Some(item) = self.items.get(self.next) {
                self.next += 1;
                RenderFrame::Item(item)
            } else if self.wrap && !self.closed {
                self.closed = true;
                return Ok(Some(Event::End));
            } else {
                return Ok(None);
            }
        };
        let event = match frame {
            RenderFrame::Item(item) => match item {
                PathItem::JsonValue(node) => Event::Item(Source::Encoded(*node)),
                PathItem::Scalar(scalar) => Event::Item(Source::Scalar(*scalar)),
                PathItem::Char { text, padding } => {
                    Event::Item(Source::PaddedString(text, *padding))
                }
                PathItem::Number(number) => {
                    Event::Item(Source::Scalar(Scalar::Number(number.as_number())))
                }
                PathItem::Null => Event::Item(Source::Null),
                PathItem::GeneratedObject(index) => {
                    self.frames.push(
                        RenderFrame::Object {
                            index: *index,
                            slot: 0,
                        },
                        work,
                    )?;
                    Event::Start(true)
                }
            },
            RenderFrame::Object { index, slot } => {
                let object = self.row.object(index)?;
                if slot < 6 {
                    self.frames.push(
                        RenderFrame::Object {
                            index,
                            slot: slot + 1,
                        },
                        work,
                    )?;
                }
                match slot {
                    0 => Event::Key(Source::Scalar(Scalar::String("name"))),
                    1 => Event::Item(Source::Scalar(Scalar::String(object.name))),
                    2 => Event::Key(Source::Scalar(Scalar::String("value"))),
                    3 => {
                        self.frames.push(RenderFrame::Item(&object.value), work)?;
                        return self.advance(work);
                    }
                    4 => Event::Key(Source::Scalar(Scalar::String("id"))),
                    5 => Event::Item(Source::Scalar(Scalar::Integer(object.id))),
                    _ => Event::End,
                }
            }
        };
        Ok(Some(event))
    }
}
