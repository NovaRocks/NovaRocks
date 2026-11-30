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

use std::fmt;

use novarocks_config_value::{
    DurationValue, parse_boolean, parse_data_size, parse_duration, parse_enum, parse_list,
};
use novarocks_secret::SecretValue;

use super::declarations::ValueSyntax;
use super::report::{DiagnosticKind, RuntimeState, Source};

/// Owners explicitly request access to the prepared value. Reports can only
/// use its redacted projection.
pub enum OwnerValue {
    Text(String),
    Boolean(bool),
    Port(u16),
    List(Vec<String>),
    DataSize(u64),
    Duration(DurationValue),
}

pub struct PreparedProperty {
    pub source: Source,
    pub setting: Option<&'static str>,
    pub session_property: Option<&'static str>,
    sensitive: bool,
    value: OwnerValue,
    requested_resource_bytes: Option<u64>,
}

impl PreparedProperty {
    pub fn owner_value(&self) -> &OwnerValue {
        &self.value
    }

    pub fn is_sensitive(&self) -> bool {
        self.sensitive
    }

    pub(crate) fn new(
        source: Source,
        setting: Option<&'static str>,
        session_property: Option<&'static str>,
        sensitive: bool,
        value: OwnerValue,
    ) -> Self {
        Self {
            source,
            setting,
            session_property,
            sensitive,
            value,
            requested_resource_bytes: None,
        }
    }

    pub(super) fn resource(
        source: Source,
        sensitive: bool,
        actual: u64,
        requested: Option<u64>,
    ) -> Self {
        Self {
            requested_resource_bytes: requested,
            ..Self::new(source, None, None, sensitive, OwnerValue::DataSize(actual))
        }
    }

    pub(super) fn requested_resource_bytes(&self) -> Option<u64> {
        self.requested_resource_bytes
    }

    pub(crate) fn runtime(&self) -> RuntimeState {
        if self.sensitive {
            return RuntimeState::Redacted;
        }
        let value = match &self.value {
            OwnerValue::Text(value) => value.to_owned(),
            OwnerValue::Boolean(value) => value.to_string(),
            OwnerValue::Port(value) => value.to_string(),
            OwnerValue::List(value) => value.join(","),
            OwnerValue::DataSize(value) => format!("{value}B"),
            OwnerValue::Duration(value) => format!("{}{}", value.value(), value.unit()),
        };
        RuntimeState::Effective(value)
    }
}

impl fmt::Debug for PreparedProperty {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedProperty")
            .field("source", &self.source)
            .field("setting", &self.setting)
            .field("session_property", &self.session_property)
            .field("runtime", &self.runtime())
            .finish()
    }
}

/// Secret substitution remains opaque until the relevant field parser.
pub(crate) enum ResolvedText<'a> {
    Public(std::borrow::Cow<'a, str>),
    Sensitive(SecretValue),
}

impl<'a> ResolvedText<'a> {
    pub(crate) fn new(text: std::borrow::Cow<'a, str>, sensitive: bool) -> Self {
        if sensitive {
            Self::Sensitive(SecretValue::new(text.into_owned()))
        } else {
            Self::Public(text)
        }
    }

    pub(crate) fn for_owner(&self) -> &str {
        match self {
            Self::Public(text) => text,
            Self::Sensitive(text) => text.expose_secret(),
        }
    }

    pub(crate) fn is_sensitive(&self) -> bool {
        matches!(self, Self::Sensitive(_))
    }
}

impl ValueSyntax {
    pub(crate) fn parse(self, text: &str) -> Result<OwnerValue, DiagnosticKind> {
        let invalid = |_| DiagnosticKind::InvalidValue;
        match self {
            Self::Text => Ok(OwnerValue::Text(text.to_owned())),
            Self::NonEmptyText if !text.is_empty() => Ok(OwnerValue::Text(text.to_owned())),
            Self::NonEmptyText => Err(DiagnosticKind::InvalidValue),
            Self::Boolean => parse_boolean(text)
                .map(OwnerValue::Boolean)
                .map_err(invalid),
            Self::Port => {
                let port = text.parse::<u16>().ok().filter(|port| *port > 0);
                port.map(OwnerValue::Port)
                    .ok_or(DiagnosticKind::InvalidValue)
            }
            Self::Enum(values) => parse_enum(text, values)
                .map(|name| OwnerValue::Text(name.to_owned()))
                .map_err(invalid),
            Self::List => Ok(OwnerValue::List(
                parse_list(text).into_iter().map(str::to_owned).collect(),
            )),
            Self::DataSize => parse_data_size(text)
                .map(OwnerValue::DataSize)
                .map_err(|_| DiagnosticKind::InvalidValue),
            Self::Duration => parse_duration(text)
                .map(OwnerValue::Duration)
                .map_err(invalid),
        }
    }
}
