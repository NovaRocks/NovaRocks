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

use std::ops::Range;

use crate::KernelFailure;
use crate::json_value::{
    self, FixedText, JsonError, JsonValueError, JsonWork, Scalar, Scratch,
    build::{Event, Scan, Source, encode_scan},
};
use crate::variant_value::presentation::{self, JsonPrimitive};
use novarocks_value_arrays::variant::{
    Collection, Dictionary, Primitive, Value, ValueKind, VariantRef,
};

struct Frame<'a> {
    collection: Collection<'a>,
    object: bool,
    remaining: Range<usize>,
}

struct VariantScan<'a, R> {
    stack: Scratch<Frame<'a>, R>,
    dictionary: Dictionary<'a>,
    value: Option<Value<'a>>,
}

impl<'a, R, W: JsonWork<Reservation = R>> Scan<'a, W> for VariantScan<'a, R> {
    fn advance(&mut self, work: &mut W) -> Result<Option<Event<'a>>, JsonError> {
        work.step()?;
        if let Some(value) = self.value.take() {
            return Ok(Some(match value.kind() {
                ValueKind::Primitive(value) => Event::Item(scalar(value, work)?),
                ValueKind::Array(collection) | ValueKind::Object(collection) => {
                    let object = matches!(value.kind(), ValueKind::Object(_));
                    if self.stack.values.len() == json_value::MAX_DEPTH {
                        return Err(JsonError::Depth);
                    }
                    self.stack.push(
                        Frame {
                            collection,
                            object,
                            remaining: 0..collection.len(),
                        },
                        work,
                    )?;
                    Event::Start(object)
                }
            }));
        }
        let Some(frame) = self.stack.values.last_mut() else {
            return Ok(None);
        };
        let Some(index) = frame.remaining.next() else {
            self.stack.values.pop();
            return Ok(Some(Event::End));
        };
        let value = frame
            .collection
            .child(index)
            .map_err(format_failure)?
            .ok_or(JsonValueError::Extent)?;
        self.value = Some(value);
        if frame.object {
            let field = frame.collection.field_id(index).map_err(format_failure)?;
            let key = self.dictionary.key_bytes(field).map_err(format_failure)?;
            let key = utf8(key, work)?;
            return Ok(Some(Event::Key(Source::Scalar(Scalar::String(key)))));
        }
        self.advance(work)
    }
}

pub(crate) fn encode_variant(
    root: VariantRef<'_>,
    work: &mut impl JsonWork,
) -> Result<Vec<u8>, JsonError> {
    encode_scan(work, |_| {
        Ok(VariantScan {
            stack: Scratch::new(),
            dictionary: root.dictionary(),
            value: Some(root.value()),
        })
    })
}

fn utf8<'a>(bytes: &'a [u8], work: &mut impl JsonWork) -> Result<&'a str, JsonError> {
    json_value::validate_utf8(bytes, &mut || work.step()).map_err(|error| match error {
        json_value::ObservedError::Value(error) => JsonError::Value(error),
        json_value::ObservedError::Control(error) => JsonError::Host(error),
    })?;
    // SAFETY: complete UTF-8 validation of this immutable slice.
    Ok(unsafe { std::str::from_utf8_unchecked(bytes) })
}

fn scalar<'a>(value: Primitive<'a>, work: &mut impl JsonWork) -> Result<Source<'a>, JsonError> {
    match value {
        Primitive::Null => return Ok(Source::Null),
        Primitive::Boolean(value) => return Ok(Source::Scalar(Scalar::Boolean(value))),
        _ => {}
    }
    let mut text = FixedText::<96>::new();
    Ok(
        match presentation::write_json_primitive(&mut text, value)
            .map_err(|_| JsonValueError::Scalar)?
        {
            JsonPrimitive::String(bytes) => Source::Scalar(Scalar::String(utf8(bytes, work)?)),
            JsonPrimitive::Binary(bytes) => Source::Base64(bytes),
            JsonPrimitive::Token if text.as_str().starts_with('"') => {
                use std::fmt::Write;
                // The primitive presenter quotes only ASCII temporal, UUID and
                // non-finite floating point renderings here.
                let interior = &text.as_str()[1..text.as_str().len() - 1];
                let mut value = FixedText::new();
                value
                    .write_str(interior)
                    .map_err(|_| JsonValueError::Scalar)?;
                Source::InlineString(value)
            }
            JsonPrimitive::Token => Source::PresentedNumber(text),
        },
    )
}

fn format_failure(error: novarocks_value_arrays::variant::VariantError) -> JsonError {
    JsonError::Host(KernelFailure::from_domain(error))
}
