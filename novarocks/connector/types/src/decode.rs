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

use crate::{ConnectorCodecContractError, ConnectorEncodedPayload};
use novarocks_scalar_types::CompileControlError;
use std::{error::Error, fmt, sync::Arc};

/// A private type path carries its envelope root in addition to its logical nodes.
pub const MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH: usize =
    novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH + 1;
pub const MAX_CONNECTOR_CODEC_FIELD_NAME_BYTES: usize = 256;
pub const MAX_CONNECTOR_CODEC_ERROR_DETAIL_BYTES: usize = 512;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorFieldPathSegment {
    Field(Arc<str>),
    Index(usize),
    MapKey(Arc<str>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorFieldPath(Arc<[ConnectorFieldPathSegment]>);

impl ConnectorFieldPath {
    pub fn root(name: impl AsRef<str>) -> Self {
        Self(Arc::from([ConnectorFieldPathSegment::Field(Arc::from(
            name.as_ref(),
        ))]))
    }

    pub fn field(&self, name: impl AsRef<str>) -> Self {
        self.push(ConnectorFieldPathSegment::Field(Arc::from(name.as_ref())))
    }

    pub fn index(&self, index: usize) -> Self {
        self.push(ConnectorFieldPathSegment::Index(index))
    }

    pub fn map_key(&self, key: impl AsRef<str>) -> Self {
        self.push(ConnectorFieldPathSegment::MapKey(Arc::from(key.as_ref())))
    }

    pub fn segments(&self) -> &[ConnectorFieldPathSegment] {
        &self.0
    }

    fn push(&self, segment: ConnectorFieldPathSegment) -> Self {
        let mut segments = self.0.to_vec();
        segments.push(segment);
        Self(Arc::from(segments))
    }

    fn is_bounded(&self) -> bool {
        self.0.len() <= MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH
            && self.0.iter().all(|segment| match segment {
                ConnectorFieldPathSegment::Field(value)
                | ConnectorFieldPathSegment::MapKey(value) => {
                    !value.is_empty() && value.len() <= MAX_CONNECTOR_CODEC_FIELD_NAME_BYTES
                }
                ConnectorFieldPathSegment::Index(_) => true,
            })
    }
}

impl fmt::Display for ConnectorFieldPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, segment) in self.0.iter().enumerate() {
            match (index, segment) {
                (0, ConnectorFieldPathSegment::Field(value)) => formatter.write_str(value)?,
                (_, ConnectorFieldPathSegment::Field(value)) => write!(formatter, ".{value}")?,
                (_, ConnectorFieldPathSegment::Index(value)) => write!(formatter, "[{value}]")?,
                (_, ConnectorFieldPathSegment::MapKey(value)) => write!(formatter, "[{value:?}]")?,
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorCodecErrorKind {
    MissingField,
    InvalidEnum,
    InvalidValue,
    DuplicateField,
    UnknownField,
    InconsistentFields,
    Unsupported,
    Capacity,
    VersionMismatch,
    CompileControl(CompileControlError),
    Domain(novarocks_failure_types::SharedFailureCause),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorCodecError {
    path: ConnectorFieldPath,
    kind: ConnectorCodecErrorKind,
    detail: Arc<str>,
    resource: Option<novarocks_failure_types::ResourceFacts>,
    contract: Option<ConnectorCodecContractError>,
}

impl ConnectorCodecError {
    pub fn new(
        path: ConnectorFieldPath,
        kind: ConnectorCodecErrorKind,
        detail: impl AsRef<str>,
    ) -> Self {
        let path = if path.is_bounded() {
            path
        } else {
            ConnectorFieldPath::root("connector_payload")
        };
        Self {
            path,
            kind,
            detail: Arc::from(bound_detail(detail.as_ref())),
            resource: None,
            contract: None,
        }
    }

    /// Add codec location while retaining the producer's exact failure facts.
    pub fn from_domain<E>(path: ConnectorFieldPath, cause: E) -> Self
    where
        E: Error + novarocks_failure_types::FailureProjection + Send + Sync + 'static,
    {
        let source = novarocks_failure_types::SharedFailureCause::new(cause);
        let detail = source.detail().to_owned();
        Self::new(path, ConnectorCodecErrorKind::Domain(source), detail)
    }

    pub const fn path(&self) -> &ConnectorFieldPath {
        &self.path
    }

    pub const fn kind(&self) -> &ConnectorCodecErrorKind {
        &self.kind
    }

    pub fn detail(&self) -> &str {
        &self.detail
    }

    /// Preserve the exact caller control failure across codec diagnostic paths.
    pub const fn compile_control_error(&self) -> Option<&CompileControlError> {
        match &self.kind {
            ConnectorCodecErrorKind::CompileControl(error) => Some(error),
            _ => None,
        }
    }

    /// Attach an enclosing field path without changing a typed failure cause.
    pub fn with_path(mut self, path: ConnectorFieldPath) -> Self {
        self.path = if path.is_bounded() {
            path
        } else {
            ConnectorFieldPath::root("connector_payload")
        };
        self
    }
}

impl fmt::Display for ConnectorCodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "connector codec error at {} ({:?}): {}",
            self.path, self.kind, self.detail
        )
    }
}

impl Error for ConnectorCodecError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match &self.kind {
            ConnectorCodecErrorKind::CompileControl(error) => Some(error),
            ConnectorCodecErrorKind::Domain(source) => Some(source),
            _ => self
                .contract
                .as_ref()
                .map(|error| error as &(dyn Error + 'static)),
        }
    }
}

impl novarocks_failure_types::FailureProjection for ConnectorCodecError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::*;
        if let Some(error) = self.compile_control_error() {
            return error.failure_fact();
        }
        if let Some(error) = self.contract.as_ref() {
            return error.failure_fact();
        }
        // Codec owns these format/support facts. Connector prose never selects
        // a class, quantity, stop intent, or retry permission.
        let (code, class) = match &self.kind {
            ConnectorCodecErrorKind::MissingField => (160, FailureClass::Invariant),
            ConnectorCodecErrorKind::InvalidEnum => (161, FailureClass::Invariant),
            ConnectorCodecErrorKind::InvalidValue => (162, FailureClass::Invariant),
            ConnectorCodecErrorKind::DuplicateField => (163, FailureClass::Invariant),
            ConnectorCodecErrorKind::UnknownField => (164, FailureClass::Invariant),
            ConnectorCodecErrorKind::InconsistentFields => (165, FailureClass::Invariant),
            ConnectorCodecErrorKind::Unsupported => (166, FailureClass::Unsupported),
            ConnectorCodecErrorKind::Capacity => (167, FailureClass::Resource),
            ConnectorCodecErrorKind::VersionMismatch => (168, FailureClass::Invariant),
            ConnectorCodecErrorKind::CompileControl(error) => return error.failure_fact(),
            ConnectorCodecErrorKind::Domain(source) => return source.failure_fact(),
        };
        let fact = FailureFact::new(
            class,
            FailureReason::new(domain::CONNECTOR, std::num::NonZeroU16::new(code).unwrap()),
        );
        self.resource
            .map_or(fact, |resource| fact.with_resource(resource))
    }
}

impl From<CompileControlError> for ConnectorCodecError {
    fn from(error: CompileControlError) -> Self {
        let detail = Arc::from(error.detail());
        Self {
            path: ConnectorFieldPath::root("connector_payload"),
            kind: ConnectorCodecErrorKind::CompileControl(error),
            detail,
            resource: None,
            contract: None,
        }
    }
}

impl From<ConnectorCodecContractError> for ConnectorCodecError {
    fn from(error: ConnectorCodecContractError) -> Self {
        let (path, kind) = match error {
            ConnectorCodecContractError::ConnectorMismatch => (
                ConnectorFieldPath::root("header").field("connector_name"),
                ConnectorCodecErrorKind::InconsistentFields,
            ),
            ConnectorCodecContractError::CatalogMismatch => (
                ConnectorFieldPath::root("header").field("catalog"),
                ConnectorCodecErrorKind::InconsistentFields,
            ),
            ConnectorCodecContractError::CategoryMismatch => (
                ConnectorFieldPath::root("header").field("category"),
                ConnectorCodecErrorKind::InconsistentFields,
            ),
        };
        let mut result = Self::new(path, kind, error.to_string());
        result.contract = Some(error);
        result
    }
}

fn bound_detail(detail: &str) -> String {
    let mut value = detail.to_owned();
    for marker in ["password=", "secret=", "token="] {
        let mut offset = 0;
        while let Some(relative) = value[offset..].find(marker) {
            let start = offset + relative + marker.len();
            let end = value[start..]
                .find(char::is_whitespace)
                .map_or(value.len(), |relative| start + relative);
            value.replace_range(start..end, "[REDACTED]");
            offset = start + "[REDACTED]".len();
        }
    }
    if value.len() > MAX_CONNECTOR_CODEC_ERROR_DETAIL_BYTES {
        let mut end = MAX_CONNECTOR_CODEC_ERROR_DETAIL_BYTES;
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        value.truncate(end);
    }
    value
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorDecodeLimits {
    pub max_raw_bytes: usize,
    pub max_retained_bytes: usize,
    pub max_scalar_bytes: usize,
    pub max_items: usize,
    pub max_depth: usize,
}

impl ConnectorDecodeLimits {
    pub fn try_new(
        max_raw_bytes: usize,
        max_retained_bytes: usize,
        max_scalar_bytes: usize,
        max_items: usize,
        max_depth: usize,
    ) -> Result<Self, ConnectorCodecError> {
        if max_raw_bytes == 0
            || max_retained_bytes == 0
            || max_scalar_bytes == 0
            || max_items == 0
            || max_depth == 0
            || max_depth > MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH
        {
            return Err(ConnectorCodecError::new(
                ConnectorFieldPath::root("decode_limits"),
                ConnectorCodecErrorKind::InvalidValue,
                "connector decode limits must be finite and non-zero",
            ));
        }
        Ok(Self {
            max_raw_bytes,
            max_retained_bytes,
            max_scalar_bytes,
            max_items,
            max_depth,
        })
    }
}

#[derive(Clone, Debug)]
pub struct ConnectorDecodeLedger {
    limits: ConnectorDecodeLimits,
    raw_bytes: usize,
    retained_bytes: usize,
    scalar_bytes: usize,
    items: usize,
    depth: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorDecodeCheckpoint {
    raw_bytes: usize,
    retained_bytes: usize,
    scalar_bytes: usize,
    items: usize,
    depth: usize,
}

#[derive(Debug)]
pub struct ConnectorDecodeDepthGuard<'a> {
    ledger: &'a mut ConnectorDecodeLedger,
}

impl ConnectorDecodeDepthGuard<'_> {
    pub fn ledger(&mut self) -> &mut ConnectorDecodeLedger {
        self.ledger
    }
}

impl Drop for ConnectorDecodeDepthGuard<'_> {
    fn drop(&mut self) {
        self.ledger.depth -= 1;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorReadSplitCategory {
    Data,
    TableChanges,
    ChangeWindow,
    SystemManifest,
    SystemRelation,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadSplitPayload {
    category: ConnectorReadSplitCategory,
    connector_payload: ConnectorEncodedPayload,
}

impl ConnectorReadSplitPayload {
    pub const fn new(
        category: ConnectorReadSplitCategory,
        connector_payload: ConnectorEncodedPayload,
    ) -> Self {
        Self {
            category,
            connector_payload,
        }
    }

    pub const fn category(&self) -> ConnectorReadSplitCategory {
        self.category
    }

    pub const fn connector_payload(&self) -> &ConnectorEncodedPayload {
        &self.connector_payload
    }
}

/// FE-facing connector codec facet. It produces only SPI payloads; generated
/// public DTOs remain the responsibility of the outer wire adapter.
impl ConnectorDecodeLedger {
    pub const fn new(limits: ConnectorDecodeLimits) -> Self {
        Self {
            limits,
            raw_bytes: 0,
            retained_bytes: 0,
            scalar_bytes: 0,
            items: 0,
            depth: 0,
        }
    }

    pub fn charge_raw(&mut self, bytes: usize) -> Result<(), ConnectorCodecError> {
        charge(
            &mut self.raw_bytes,
            bytes,
            self.limits.max_raw_bytes,
            "raw bytes",
            novarocks_failure_types::ResourceDimension::Bytes,
        )
    }

    pub fn charge_retained(&mut self, bytes: usize) -> Result<(), ConnectorCodecError> {
        charge(
            &mut self.retained_bytes,
            bytes,
            self.limits.max_retained_bytes,
            "retained bytes",
            novarocks_failure_types::ResourceDimension::Bytes,
        )
    }

    pub fn charge_items(&mut self, items: usize) -> Result<(), ConnectorCodecError> {
        charge(
            &mut self.items,
            items,
            self.limits.max_items,
            "items",
            novarocks_failure_types::ResourceDimension::Items,
        )
    }

    pub fn charge_scalar(&mut self, bytes: usize) -> Result<(), ConnectorCodecError> {
        charge(
            &mut self.scalar_bytes,
            bytes,
            self.limits.max_scalar_bytes,
            "scalar bytes",
            novarocks_failure_types::ResourceDimension::Bytes,
        )
    }

    pub fn check_depth(&self, depth: usize) -> Result<(), ConnectorCodecError> {
        if depth > self.limits.max_depth {
            let mut error = capacity(
                "nesting depth",
                novarocks_failure_types::ResourceDimension::Positions,
                depth,
                0,
                self.limits.max_depth,
            );
            // This API checks an absolute depth, not a charge against the
            // current ledger depth. Do not invent committed/growth values.
            if let Some(resource) = &mut error.resource {
                resource.committed = None;
                resource.required_growth = None;
            }
            return Err(error);
        }
        Ok(())
    }

    pub fn enter_depth(&mut self) -> Result<ConnectorDecodeDepthGuard<'_>, ConnectorCodecError> {
        self.check_depth(self.depth + 1)?;
        self.depth += 1;
        Ok(ConnectorDecodeDepthGuard { ledger: self })
    }

    pub const fn checkpoint(&self) -> ConnectorDecodeCheckpoint {
        ConnectorDecodeCheckpoint {
            raw_bytes: self.raw_bytes,
            retained_bytes: self.retained_bytes,
            scalar_bytes: self.scalar_bytes,
            items: self.items,
            depth: self.depth,
        }
    }

    pub fn rollback(&mut self, checkpoint: ConnectorDecodeCheckpoint) {
        self.raw_bytes = checkpoint.raw_bytes.min(self.raw_bytes);
        self.retained_bytes = checkpoint.retained_bytes.min(self.retained_bytes);
        self.scalar_bytes = checkpoint.scalar_bytes.min(self.scalar_bytes);
        self.items = checkpoint.items.min(self.items);
        self.depth = checkpoint.depth.min(self.depth);
    }

    pub const fn raw_bytes(&self) -> usize {
        self.raw_bytes
    }

    pub const fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    pub const fn items(&self) -> usize {
        self.items
    }

    pub const fn scalar_bytes(&self) -> usize {
        self.scalar_bytes
    }
}

fn charge(
    current: &mut usize,
    amount: usize,
    maximum: usize,
    subject: &'static str,
    dimension: novarocks_failure_types::ResourceDimension,
) -> Result<(), ConnectorCodecError> {
    let next = current
        .checked_add(amount)
        .ok_or_else(|| capacity(subject, dimension, amount, *current, maximum))?;
    if next > maximum {
        return Err(capacity(subject, dimension, amount, *current, maximum));
    }
    *current = next;
    Ok(())
}

fn capacity(
    subject: &'static str,
    dimension: novarocks_failure_types::ResourceDimension,
    requested: usize,
    committed: usize,
    limit: usize,
) -> ConnectorCodecError {
    use novarocks_failure_types::{ResourceFacts, ResourceScope};
    let mut error = ConnectorCodecError::new(
        ConnectorFieldPath::root("connector_payload"),
        ConnectorCodecErrorKind::Capacity,
        format!("connector {subject} exceed the decode budget"),
    );
    error.resource = Some(ResourceFacts {
        request_scope: Some(ResourceScope::Request),
        constraint_scope: Some(ResourceScope::Request),
        dimension,
        requested: u64::try_from(requested).ok(),
        required_growth: u64::try_from(requested).ok(),
        limit: u64::try_from(limit).ok(),
        live: None,
        committed: u64::try_from(committed).ok(),
    });
    error
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn codec_domain_keeps_exact_resource_fact_source_and_bounded_path_context() {
        use novarocks_failure_types::{FailureProjection, ResourceDimension, SharedFailureCause};
        let original = capacity("bytes", ResourceDimension::Bytes, 2, 7, 8);
        let fact = original.failure_fact();
        let codec = ConnectorCodecError::from_domain(
            ConnectorFieldPath::root("read_columns").index(17),
            original.clone(),
        );
        assert!(matches!(codec.kind(), ConnectorCodecErrorKind::Domain(_)));
        assert!(codec.compile_control_error().is_none());
        assert_eq!(codec.path().to_string(), "read_columns[17]");
        assert_eq!(codec.failure_fact(), fact);
        let resource = fact.resource().unwrap();
        assert_eq!(
            (
                resource.requested,
                resource.required_growth,
                resource.committed,
                resource.limit,
                resource.live
            ),
            (Some(2), Some(2), Some(7), Some(8), None)
        );
        let shared = codec
            .source()
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        assert_eq!(
            shared.downcast_ref::<ConnectorCodecError>(),
            Some(&original)
        );
        let moved = codec.clone().with_path(ConnectorFieldPath::root("outer"));
        assert_eq!(moved.failure_fact(), fact);
        assert_eq!(
            moved.source().unwrap().downcast_ref::<SharedFailureCause>(),
            Some(shared)
        );
        let unsupported = ConnectorCodecError::new(
            ConnectorFieldPath::root("capability"),
            ConnectorCodecErrorKind::Unsupported,
            "unavailable resource refused",
        );
        assert_eq!(
            unsupported.failure_fact().class(),
            novarocks_failure_types::FailureClass::Unsupported
        );
        assert_eq!(unsupported.failure_fact().reason().code(), 166);
    }

    #[test]
    fn compile_control_source_bridge_keeps_the_bounded_snapshot_and_last_real_cause_holder() {
        use novarocks_failure_types::{
            FailureClass, FailureFact, FailureProjection, FailureReason, SharedFailureCause, domain,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct Original {
            displays: Arc<AtomicUsize>,
            drops: Arc<AtomicUsize>,
        }
        impl fmt::Display for Original {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.displays.fetch_add(1, Ordering::SeqCst);
                f.write_str("connector token=original-value ")?;
                for _ in 0..1024 {
                    f.write_str("界")?;
                }
                Ok(())
            }
        }
        impl Error for Original {}
        impl FailureProjection for Original {
            fn failure_fact(&self) -> FailureFact {
                FailureFact::new(
                    FailureClass::Data,
                    FailureReason::new(domain::CONNECTOR, std::num::NonZeroU16::new(301).unwrap()),
                )
            }
        }
        impl Drop for Original {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        let displays = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let source = SharedFailureCause::new(Original {
            displays: displays.clone(),
            drops: drops.clone(),
        });
        let expected = source.detail().to_owned();
        let fact = source.failure_fact();
        let original = source.downcast_ref::<Original>().unwrap() as *const Original;
        let prefix = "connector token=original-value ";
        assert_eq!(
            expected.len(),
            prefix.len()
                + (novarocks_failure_types::DIAGNOSTIC_MAX_BYTES - prefix.len()) / "界".len()
                    * "界".len(),
        );
        let error = ConnectorCodecError::from(CompileControlError::Source(source.clone()));
        assert_eq!(error.detail(), expected);
        assert!(error.detail().starts_with(prefix));
        assert_eq!(error.failure_fact(), fact);
        assert_eq!(error.failure_fact().class(), FailureClass::Data);
        assert_eq!(displays.load(Ordering::SeqCst), 1);
        match error.compile_control_error().unwrap() {
            CompileControlError::Source(held) => {
                assert_eq!(held, &source);
                assert_eq!(
                    held.downcast_ref::<Original>().unwrap() as *const Original,
                    original
                );
            }
            _ => panic!("the original source must remain typed"),
        }
        let clone = error
            .clone()
            .with_path(ConnectorFieldPath::root("fragment"));
        assert!(Arc::ptr_eq(&error.detail, &clone.detail));
        let diagnostic = Arc::downgrade(&error.detail);
        drop(source);
        drop(error);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert_eq!(clone.detail(), expected);
        assert!(diagnostic.upgrade().is_some());
        drop(clone);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(diagnostic.upgrade().is_none());
        assert_eq!(displays.load(Ordering::SeqCst), 1);
    }
}
