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

//! Read the declared fields of one JSON object and refuse everything else.

use novarocks_config_value::{DurationValue, parse_data_size, parse_duration};
use serde_json::error::Category;
use serde_json::{Map, Value};

use crate::ContentError;

/// Parse a complete JSON document. The library's text is not used, because it
/// is not part of its contract.
pub(crate) fn document(bytes: &[u8]) -> Result<Value, ContentError> {
    // UTF-16 and UTF-32 encodings of any JSON start contain a zero byte here.
    if std::str::from_utf8(bytes).is_err()
        || bytes.starts_with("\u{feff}".as_bytes())
        || bytes.iter().take(4).any(|byte| *byte == 0)
    {
        return Err(ContentError {
            path: None,
            line: None,
            column: None,
            reason: "The file must be UTF-8 without a byte order mark".to_owned(),
        });
    }
    serde_json::from_slice(bytes).map_err(|error| {
        let reason = match error.classify() {
            Category::Eof => "The JSON document is incomplete",
            _ if error.to_string().starts_with("recursion limit") => {
                "The JSON document is nested too deeply"
            }
            _ => "Invalid JSON syntax",
        };
        ContentError {
            path: None,
            line: Some(error.line()),
            column: Some(error.column()),
            reason: reason.to_owned(),
        }
    })
}

/// An explicit null has the same meaning as an omitted field.
pub(crate) struct Fields {
    path: String,
    values: Map<String, Value>,
}

impl Fields {
    pub fn new(value: Value, path: String) -> Result<Self, ContentError> {
        match value {
            Value::Object(values) => Ok(Self { path, values }),
            _ => Err(ContentError {
                path: (!path.is_empty()).then_some(path),
                line: None,
                column: None,
                reason: "Expected a JSON object".to_owned(),
            }),
        }
    }

    pub fn path(&self, field: &str) -> String {
        if self.path.is_empty() {
            field.to_owned()
        } else {
            format!("{}.{field}", self.path)
        }
    }

    pub fn error(&self, field: &str, reason: impl Into<String>) -> ContentError {
        ContentError::at(self.path(field), reason)
    }

    fn take(&mut self, field: &str) -> Option<Value> {
        self.values.remove(field).filter(|value| !value.is_null())
    }

    pub fn integer(&mut self, field: &str) -> Result<Option<i32>, ContentError> {
        self.take(field)
            .map(|value| {
                // The JSON library reads the integer -0 as a float.
                let zero = value.as_f64().filter(|value| *value == 0.0);
                value
                    .as_i64()
                    .or(zero.map(|_| 0))
                    .and_then(|value| i32::try_from(value).ok())
                    .ok_or_else(|| self.error(field, "Expected a 32-bit integer"))
            })
            .transpose()
    }

    pub fn boolean(&mut self, field: &str) -> Result<Option<bool>, ContentError> {
        self.take(field)
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| self.error(field, "Expected true or false"))
            })
            .transpose()
    }

    pub fn text(&mut self, field: &str) -> Result<Option<String>, ContentError> {
        self.take(field)
            .map(|value| match value {
                Value::String(text) => Ok(text),
                _ => Err(self.error(field, "Expected a string")),
            })
            .transpose()
    }

    pub fn required_text(&mut self, field: &str) -> Result<String, ContentError> {
        self.text(field)?
            .ok_or_else(|| self.error(field, "This field is required"))
    }

    pub fn duration(&mut self, field: &str) -> Result<Option<DurationValue>, ContentError> {
        self.text(field)?
            .map(|text| {
                parse_duration(&text)
                    .map_err(|_| self.error(field, "Expected a duration such as 30s or 1h"))
            })
            .transpose()
    }

    pub fn data_size(&mut self, field: &str) -> Result<Option<u64>, ContentError> {
        self.text(field)?
            .map(|text| {
                parse_data_size(&text)
                    .map_err(|_| self.error(field, "Expected a data size such as 10GB"))
            })
            .transpose()
    }

    /// A list without null elements. Each element comes with its path.
    pub fn list(&mut self, field: &str) -> Result<Option<Vec<(String, Value)>>, ContentError> {
        let Some(value) = self.take(field) else {
            return Ok(None);
        };
        let Value::Array(values) = value else {
            return Err(self.error(field, "Expected a list"));
        };
        let path = self.path(field);
        values
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                let path = format!("{path}[{index}]");
                if value.is_null() {
                    return Err(ContentError::at(path, "A list element cannot be null"));
                }
                Ok((path, value))
            })
            .collect::<Result<_, _>>()
            .map(Some)
    }

    pub fn objects(&mut self, field: &str) -> Result<Option<Vec<Fields>>, ContentError> {
        self.list(field)?
            .map(|values| {
                values
                    .into_iter()
                    .map(|(path, value)| Self::new(value, path))
                    .collect()
            })
            .transpose()
    }

    pub fn required_objects(&mut self, field: &str) -> Result<Vec<Fields>, ContentError> {
        self.objects(field)?
            .ok_or_else(|| self.error(field, "This list is required"))
    }

    pub fn object(&mut self, field: &str) -> Result<Option<Fields>, ContentError> {
        self.take(field)
            .map(|value| Self::new(value, self.path(field)))
            .transpose()
    }

    /// Call this after every declared field was taken.
    pub fn finish(&mut self) -> Result<(), ContentError> {
        match self.values.keys().next() {
            None => Ok(()),
            Some(field) => Err(self.error(field, "Unknown field")),
        }
    }
}
