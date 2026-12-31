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

//! HTTP syntax is checked at submission; session semantics are checked at dispatch.
use axum::http::{HeaderMap, HeaderValue, StatusCode, header::InvalidHeaderValue};
use novarocks_connector_types::ExtraCredentials;
use novarocks_query::{
    query_control::{ClientQuerySubmission, ClientQueryText},
    session::StatementSelectionInputs,
    session_effects::{AuthorizationChange, PreparedStatementEffect, SessionEffects},
    session_value::{PreparedStatementSnapshot, SessionValue, StatementSessionError},
};
use novarocks_resource_group_types::{ClientTags, RequestEstimates};
use novarocks_result_types::{ClientPresentationFamily, TrinoJsonFacts};
use serde::Serialize;

mod resource_estimate;

/// Trino query.max-length, measured in Java UTF-16 code units.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueryTextLimit {
    units: u32,
    byte_limit: usize,
}
impl QueryTextLimit {
    pub const DEFAULT_UNITS: u32 = 1_000_000;
    pub const MAX_UNITS: u32 = 1_000_000_000;

    pub fn new(units: u32) -> Result<Self, &'static str> {
        if units > Self::MAX_UNITS {
            return Err(
                "Trino query maximum length must be between 0 and 1000000000 UTF-16 code units",
            );
        }
        let byte_limit = usize::try_from(units)
            .ok()
            .and_then(|units| units.checked_mul(3))
            .ok_or("Trino query maximum length byte bound overflows usize")?;
        Ok(Self { units, byte_limit })
    }
    pub fn units(self) -> u32 {
        self.units
    }
    pub fn byte_limit(self) -> usize {
        self.byte_limit
    }
}
impl Default for QueryTextLimit {
    fn default() -> Self {
        Self {
            units: Self::DEFAULT_UNITS,
            byte_limit: 3 * Self::DEFAULT_UNITS as usize,
        }
    }
}
impl Serialize for QueryTextLimit {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u32(self.units)
    }
}
impl<'de> serde::Deserialize<'de> for QueryTextLimit {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let units = <u32 as serde::Deserialize>::deserialize(deserializer)?;
        Self::new(units).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug)]
pub(crate) enum StatementBody {
    Complete(String),
    ByteLimitExceeded,
}

pub(crate) struct ParsedStatementRequest {
    pub(crate) access: novarocks_access_control::StatementAccess,
    extra_credentials: ExtraCredentials,
    sql: Option<ClientQueryText>,
    identity: std::sync::Arc<novarocks_query::identity::StatementIdentity>,
    catalog: Option<String>,
    schema: Option<String>,
    properties: Vec<(String, String)>,
    time_zone: Option<String>,
    facts: TrinoJsonFacts,
    session_authorization: bool,
    query_text_too_large: Option<String>,
    unsupported: Option<String>,
    observation: RequestObservation,
    authenticated_user: Option<std::sync::Arc<str>>,
    estimates: RequestEstimates,
    prepared: PreparedStatementSnapshot,
    client_address: Option<String>,
}

impl std::fmt::Debug for ParsedStatementRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The protocol's existing observation is the public subset of a submission.
        f.debug_struct("ParsedStatementRequest")
            .field("observation", &self.observation)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct RequestObservation {
    pub source: Option<String>,
    pub client_tags: ClientTags,
    pub client_info: Option<String>,
    pub trace_token: Option<String>,
    pub language: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RequestRejection {
    pub status: StatusCode,
    pub message: String,
}
impl RequestRejection {
    fn malformed(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }
}
impl std::fmt::Display for RequestRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for RequestRejection {}

#[derive(Clone, Debug)]
pub(crate) enum RequestSessionError {
    QueryTextTooLarge(String),
    Unsupported(String),
    Session(StatementSessionError),
}
impl std::fmt::Display for RequestSessionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::QueryTextTooLarge(message) => f.write_str(message),
            Self::Unsupported(message) => f.write_str(message),
            Self::Session(error) => std::fmt::Display::fmt(error, f),
        }
    }
}
impl std::error::Error for RequestSessionError {}

impl ParsedStatementRequest {
    #[cfg(test)]
    pub fn parse(
        headers: &HeaderMap,
        sql: String,
        admitted_user: &str,
    ) -> Result<Self, RequestRejection> {
        Self::parse_body(
            headers,
            StatementBody::Complete(sql),
            admitted_user,
            QueryTextLimit::default(),
        )
    }
    #[cfg(test)]
    pub(crate) fn parse_body(
        headers: &HeaderMap,
        body: StatementBody,
        admitted_user: &str,
        limit: QueryTextLimit,
    ) -> Result<Self, RequestRejection> {
        let identity = novarocks_query::identity::StatementIdentity::declared(admitted_user)
            .map_err(RequestRejection::malformed)?;
        Self::parse_with_identity(
            headers,
            body,
            None,
            identity,
            std::sync::Arc::new(novarocks_access_control_rules::DefaultSystemAccessControl),
            limit,
        )
    }

    pub(crate) fn parse_with_identity(
        headers: &HeaderMap,
        body: StatementBody,
        authenticated_user: Option<std::sync::Arc<str>>,
        identity: std::sync::Arc<novarocks_query::identity::StatementIdentity>,
        policy: std::sync::Arc<dyn novarocks_access_control::SystemAccessControl>,
        limit: QueryTextLimit,
    ) -> Result<Self, RequestRejection> {
        let (sql, query_text_too_large) = match body {
            StatementBody::Complete(sql) => {
                let units = sql.encode_utf16().count();
                let error = (units > limit.units() as usize).then(|| {
                    format!(
                        "Query text length ({units}) exceeds the maximum length ({})",
                        limit.units()
                    )
                });
                (error.is_none().then_some(sql), error)
            }
            // No complete text or character count exists after early body stop.
            // Keep an empty diagnostic view; typed refusal precedes Session creation.
            StatementBody::ByteLimitExceeded => (
                None,
                Some(format!(
                    "Query text exceeds the maximum length ({})",
                    limit.units()
                )),
            ),
        };
        if sql.as_ref().is_some_and(|text| text.trim().is_empty()) {
            return Err(RequestRejection::malformed("SQL statement is empty"));
        }
        let catalog = trim_empty(singleton(headers, "x-trino-catalog")?);
        let schema = trim_empty(singleton(headers, "x-trino-schema")?);
        if schema.is_some() && catalog.is_none() {
            return Err(RequestRejection::malformed(
                "Schema is set but catalog is not",
            ));
        }
        let mut properties: Vec<(String, String)> = Vec::new();
        // Trino parseProperty applies the last value for repeated names.
        // Decoding happens after comma and '=' framing, so encoded separators
        // remain part of the property value.
        for value in headers.get_all("x-trino-session") {
            let value = value
                .to_str()
                .map_err(|_| RequestRejection::malformed("Invalid X-Trino-Session header"))?;
            for assignment in value
                .split(',')
                .map(str::trim)
                .filter(|part| !part.is_empty())
            {
                let mut parts = assignment.split('=');
                let name = parts.next().unwrap_or_default().trim();
                let value = parts
                    .next()
                    .ok_or_else(|| RequestRejection::malformed("Invalid X-Trino-Session header"))?
                    .trim();
                if parts.next().is_some()
                    || name.is_empty()
                    || name.rsplit_once('.').is_some_and(|(catalog, property)| {
                        catalog.is_empty() || property.is_empty()
                    })
                {
                    return Err(RequestRejection::malformed(
                        "Invalid X-Trino-Session header",
                    ));
                }
                let value = decode_form_value(value).ok_or_else(|| {
                    RequestRejection::malformed("Invalid X-Trino-Session URL encoding")
                })?;
                if let Some((_, previous)) = properties.iter_mut().find(|(key, _)| key == name) {
                    *previous = value;
                } else {
                    properties.push((name.into(), value));
                }
            }
        }
        let capabilities = first(headers, "x-trino-client-capabilities")?.unwrap_or_default();
        let mut facts = TrinoJsonFacts::default();
        let mut session_authorization = false;
        for capability in capabilities
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
        {
            match capability {
                "PARAMETRIC_DATETIME" => facts.parametric_datetime = true,
                "PARAMETRIC_INTERVAL" => facts.parametric_interval = true,
                "VARIANT" => facts.variant = true,
                "VARIANT_BINARY" => facts.variant_binary = true,
                "NUMBER" => facts.number = true,
                "SESSION_AUTHORIZATION" => session_authorization = true,
                _ => {}
            }
        }
        let time_zone = singleton(headers, "x-trino-time-zone")?.map(str::to_owned);
        let transaction = trim_empty(singleton(headers, "x-trino-transaction-id")?);
        let mut unsupported = transaction
            .filter(|value| !value.eq_ignore_ascii_case("NONE"))
            .map(|_| "Multi-statement transactions are not supported".into());
        let original_roles = first(headers, "x-trino-original-roles")?.map(str::trim);
        if !matches!(original_roles, None | Some("" | "NONE")) && unsupported.is_none() {
            unsupported = Some("Only NONE is supported for X-Trino-Original-Roles".into());
        }
        let extra_credentials = parse_extra_credentials(headers, identity.secure)?;
        for name in ["x-trino-role", "x-trino-path"] {
            for value in headers.get_all(name) {
                let value = value
                    .to_str()
                    .map_err(|_| RequestRejection::malformed(format!("Invalid {name} header")))?;
                if !value.trim().is_empty() && unsupported.is_none() {
                    unsupported = Some(format!("Header {name} is not supported"));
                }
            }
        }
        let source = singleton(headers, "x-trino-source")?.map(str::to_owned);
        let client_tags = singleton(headers, "x-trino-client-tags")?
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|tag| !tag.is_empty())
            .map(str::to_owned)
            .collect();
        let estimates = resource_estimate::decode(headers)?;
        let client_info = singleton(headers, "x-trino-client-info")?.map(str::to_owned);
        let trace_token = trim_empty(singleton(headers, "x-trino-trace-token")?);
        let language = singleton(headers, "x-trino-language")?.map(str::to_owned);
        let prepared = crate::prepared::decode(headers)
            .map_err(|error| RequestRejection::malformed(error.to_string()))?;
        Ok(Self {
            prepared,
            extra_credentials,
            client_address: None,
            sql: sql.map(ClientQueryText::new),
            access: novarocks_access_control::StatementAccess {
                subject: identity.effective.clone(),
                policy,
            },
            identity,
            catalog,
            schema,
            properties,
            time_zone,
            facts,
            session_authorization,
            query_text_too_large,
            unsupported,
            authenticated_user,
            estimates,
            observation: RequestObservation {
                source,
                client_tags,
                client_info,
                trace_token,
                language,
            },
        })
    }
    pub fn sql(&self) -> &str {
        self.sql.as_ref().map_or("", ClientQueryText::as_str)
    }
    pub fn original_text(&self) -> Option<&ClientQueryText> {
        self.sql.as_ref()
    }
    pub fn into_original_text(self) -> Option<ClientQueryText> {
        self.sql
    }
    pub fn identity(&self) -> std::sync::Arc<novarocks_query::identity::StatementIdentity> {
        std::sync::Arc::clone(&self.identity)
    }
    pub(crate) fn with_client_address(mut self, address: Option<String>) -> Self {
        self.client_address = address;
        self
    }
    /// The public values this submission declared. No header that can carry a
    /// credential, group or role contributes to them.
    pub(crate) fn submission(&self) -> ClientQuerySubmission {
        ClientQuerySubmission {
            source: self.observation.source.as_deref().map(Into::into),
            client_tags: self.observation.client_tags.clone(),
            trace_token: self.observation.trace_token.clone(),
            catalog: self.catalog.clone(),
            schema: self.schema.clone(),
            properties: self.properties.iter().cloned().collect(),
            client_address: self.client_address.clone(),
        }
    }
    pub fn observation(&self) -> &RequestObservation {
        &self.observation
    }
    pub fn supports_session_authorization(&self) -> bool {
        self.session_authorization
    }
    /// Only the first claim transfers the original POST credentials to the statement.
    pub fn take_extra_credentials(&mut self) -> ExtraCredentials {
        std::mem::take(&mut self.extra_credentials)
    }
    /// Registration has already observed the original source and tags.
    pub fn take_selection_inputs(&mut self) -> StatementSelectionInputs {
        StatementSelectionInputs {
            authenticated_user: self.authenticated_user.take(),
            source: self.observation.source.take(),
            trace_token: self.observation.trace_token.take(),
            client_tags: std::mem::take(&mut self.observation.client_tags),
            estimates: self.estimates,
        }
    }
    #[cfg(test)]
    pub(crate) fn prepared_sql(&self, name: &str) -> Option<&std::sync::Arc<str>> {
        self.prepared.get(name).map(|definition| definition.sql())
    }
    /// Transfer the admitted POST snapshot on first GET. The request keeps
    /// only the original text and headers needed by the protocol driver.
    pub fn session_value(&mut self) -> Result<SessionValue, RequestSessionError> {
        if let Some(message) = &self.query_text_too_large {
            return Err(RequestSessionError::QueryTextTooLarge(message.clone()));
        }
        if let Some(message) = &self.unsupported {
            return Err(RequestSessionError::Unsupported(message.clone()));
        }
        SessionValue::try_new(
            self.catalog.as_deref(),
            self.schema.as_deref(),
            self.properties.clone(),
            self.time_zone.as_deref(),
            ClientPresentationFamily::TrinoJson(self.facts),
        )
        .map(|value| {
            value
                .with_language(self.observation.language.clone())
                .with_prepared_statements(std::mem::take(&mut self.prepared))
        })
        .map_err(RequestSessionError::Session)
    }
}

/// Trino 484 splits before decoding and applies the last value for each
/// literal key. The authentication layer already resolved the trusted origin.
pub(crate) fn parse_extra_credentials(
    headers: &HeaderMap,
    secure: bool,
) -> Result<ExtraCredentials, RequestRejection> {
    let invalid = || RequestRejection::malformed("Invalid X-Trino-Extra-Credential header");
    let mut fields = ExtraCredentials::default();
    for header in headers.get_all("x-trino-extra-credential") {
        let text = header.to_str().map_err(|_| invalid())?;
        for pair in text.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            if !secure {
                return Err(RequestRejection::malformed(
                    "X-Trino-Extra-Credential requires HTTPS",
                ));
            }
            let (key, raw) = pair.split_once('=').ok_or_else(invalid)?;
            let key = key.trim();
            if raw.contains('=') {
                return Err(invalid());
            }
            if key.starts_with("internal$") {
                return Err(RequestRejection::malformed(
                    "Reserved X-Trino-Extra-Credential name",
                ));
            }
            let bytes = decode_form_bytes(raw.trim()).ok_or_else(|| {
                RequestRejection::malformed("Invalid X-Trino-Extra-Credential URL encoding")
            })?;
            fields.insert(key.to_owned(), credential_text(bytes));
        }
    }
    Ok(fields)
}

fn credential_text(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes).unwrap_or_else(|error| {
        // Java URLDecoder replaces a UTF-8 encoded surrogate (including a
        // truncated pair of bytes) once. Rust replaces each byte separately.
        let mut bytes = error.as_bytes();
        let mut text = String::with_capacity(bytes.len());
        while let Some(index) = bytes
            .windows(2)
            .position(|pair| matches!(pair, [0xed, 0xa0..=0xbf]))
        {
            text.push_str(&String::from_utf8_lossy(&bytes[..index]));
            text.push(char::REPLACEMENT_CHARACTER);
            bytes = &bytes[index + 2..];
            if let [0x80..=0xbf, rest @ ..] = bytes {
                bytes = rest;
            }
        }
        text.push_str(&String::from_utf8_lossy(bytes));
        text
    })
}

fn first<'a>(
    headers: &'a HeaderMap,
    name: &'static str,
) -> Result<Option<&'a str>, RequestRejection> {
    headers
        .get(name)
        .map(HeaderValue::to_str)
        .transpose()
        .map_err(|_| RequestRejection::malformed(format!("Invalid {name} header")))
}

fn singleton<'a>(
    headers: &'a HeaderMap,
    name: &'static str,
) -> Result<Option<&'a str>, RequestRejection> {
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(RequestRejection::malformed(format!(
            "Multiple {name} headers"
        )));
    }
    value
        .to_str()
        .map(Some)
        .map_err(|_| RequestRejection::malformed(format!("Invalid {name} header")))
}
fn trim_empty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}
pub(crate) fn decode_form_value(value: &str) -> Option<String> {
    String::from_utf8(decode_form_bytes(value)?).ok()
}
fn decode_form_bytes(value: &str) -> Option<Vec<u8>> {
    fn hex(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => decoded.push(b' '),
            b'%' => {
                decoded.push(hex(*bytes.get(index + 1)?)? * 16 + hex(*bytes.get(index + 2)?)?);
                index += 2;
            }
            byte => decoded.push(byte),
        }
        index += 1;
    }
    Some(decoded)
}
pub(crate) fn valid_form_value(value: &str) -> bool {
    let mut bytes = value.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%'
            && !(bytes.next().is_some_and(|byte| byte.is_ascii_hexdigit())
                && bytes.next().is_some_and(|byte| byte.is_ascii_hexdigit()))
        {
            return false;
        }
    }
    true
}

fn encode_form_value(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'*' => {
                encoded.push(char::from(byte))
            }
            b' ' => encoded.push('+'),
            byte => {
                encoded.push('%');
                encoded.push(char::from(HEX[(byte >> 4) as usize]));
                encoded.push(char::from(HEX[(byte & 15) as usize]));
            }
        }
    }
    encoded
}

#[derive(Debug)]
pub(crate) enum SessionEffectHeaderError {
    InvalidHeader(InvalidHeaderValue),
    InvalidAuthorizationUser,
    Compression(&'static str),
}

impl From<InvalidHeaderValue> for SessionEffectHeaderError {
    fn from(error: InvalidHeaderValue) -> Self {
        Self::InvalidHeader(error)
    }
}

impl std::fmt::Display for SessionEffectHeaderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidHeader(error) => error.fmt(f),
            Self::InvalidAuthorizationUser => {
                f.write_str("Authorization user cannot round-trip through X-Trino-User")
            }
            Self::Compression(error) => f.write_str(error),
        }
    }
}

/// Only the successful statement's explicit effects create response headers.
pub(crate) fn session_effect_headers(
    effects: &SessionEffects,
) -> Result<HeaderMap, SessionEffectHeaderError> {
    let mut headers = HeaderMap::new();
    match effects.authorization_change() {
        Some(AuthorizationChange::Set(user)) => {
            let value = HeaderValue::from_str(user)?;
            // Identity headers are read as text and stripped of surrounding whitespace.
            if value.to_str().ok().map(str::trim) != Some(user.as_str()) || user.is_empty() {
                return Err(SessionEffectHeaderError::InvalidAuthorizationUser);
            }
            headers.insert("x-trino-set-authorization-user", value);
            headers.insert(
                "x-trino-set-original-roles",
                HeaderValue::from_static("NONE"),
            );
        }
        Some(AuthorizationChange::Reset) => {
            headers.insert(
                "x-trino-reset-authorization-user",
                HeaderValue::from_static("true"),
            );
        }
        None => {}
    }
    if let Some(names) = effects.catalog_schema() {
        if let Some(catalog) = &names.catalog {
            headers.insert("x-trino-set-catalog", HeaderValue::from_str(catalog)?);
        }
        headers.insert("x-trino-set-schema", HeaderValue::from_str(&names.schema)?);
    }
    for (name, value) in effects.set_properties() {
        headers.append(
            "x-trino-set-session",
            HeaderValue::from_str(&format!("{name}={}", encode_form_value(&value)))?,
        );
    }
    for name in effects.reset_properties() {
        headers.append("x-trino-clear-session", HeaderValue::from_str(&name)?);
    }
    for effect in effects.prepared_statements() {
        match effect {
            PreparedStatementEffect::Added { name, sql } => {
                let sql = crate::prepared::header_sql(sql)
                    .map_err(SessionEffectHeaderError::Compression)?;
                headers.append(
                    "x-trino-added-prepare",
                    HeaderValue::from_str(&format!(
                        "{}={}",
                        encode_form_value(name),
                        encode_form_value(&sql),
                    ))?,
                );
            }
            PreparedStatementEffect::Removed { name } => {
                headers.append(
                    "x-trino-deallocated-prepare",
                    HeaderValue::from_str(&encode_form_value(name))?,
                );
            }
        }
    }
    Ok(headers)
}

#[cfg(test)]
mod tests;
