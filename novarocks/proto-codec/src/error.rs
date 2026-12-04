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

use std::error::Error;
use std::fmt;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct FieldPath(Vec<FieldPathSegment>);

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum FieldPathSegment {
    Field(&'static str),
    Index(usize),
    MapKey(String),
}

impl FieldPath {
    pub fn root(name: &'static str) -> Self {
        Self(vec![FieldPathSegment::Field(name)])
    }

    pub fn field(&self, name: &'static str) -> Self {
        let mut path = self.clone();
        path.0.push(FieldPathSegment::Field(name));
        path
    }

    pub fn index(&self, index: usize) -> Self {
        let mut path = self.clone();
        path.0.push(FieldPathSegment::Index(index));
        path
    }

    pub fn map_key(&self, key: impl Into<String>) -> Self {
        let mut path = self.clone();
        path.0.push(FieldPathSegment::MapKey(key.into()));
        path
    }

    pub fn segments(&self) -> &[FieldPathSegment] {
        &self.0
    }

    pub fn append_segments(mut self, segments: impl IntoIterator<Item = FieldPathSegment>) -> Self {
        self.0.extend(segments);
        self
    }
}

impl fmt::Display for FieldPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, segment) in self.0.iter().enumerate() {
            match (index, segment) {
                (0, FieldPathSegment::Field(name)) => f.write_str(name)?,
                (_, FieldPathSegment::Field(name)) => write!(f, ".{name}")?,
                (_, FieldPathSegment::Index(value)) => write!(f, "[{value}]")?,
                (_, FieldPathSegment::MapKey(key)) => write!(f, "[{key:?}]")?,
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProtocolErrorKind {
    MissingField,
    InvalidEnum,
    InvalidValue,
    OutOfRange,
    DuplicateField,
    InconsistentFields,
    Unsupported,
    Conflict,
    Capacity,
    VersionMismatch,
    CompileControl(novarocks_type_contract::CompileControlError),
    Domain(novarocks_execution_contract::failure::SharedFailureCause),
}

impl fmt::Display for ProtocolErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingField => f.write_str("missing field"),
            Self::InvalidEnum => f.write_str("invalid enum"),
            Self::InvalidValue => f.write_str("invalid value"),
            Self::OutOfRange => f.write_str("out of range"),
            Self::DuplicateField => f.write_str("duplicate field"),
            Self::InconsistentFields => f.write_str("inconsistent fields"),
            Self::Unsupported => f.write_str("unsupported"),
            Self::Conflict => f.write_str("conflict"),
            Self::Capacity => f.write_str("capacity"),
            Self::VersionMismatch => f.write_str("version mismatch"),
            Self::CompileControl(error) => fmt::Display::fmt(error, f),
            Self::Domain(_) => f.write_str("domain failure"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProtocolError {
    path: FieldPath,
    kind: ProtocolErrorKind,
    detail: String,
}

impl ProtocolError {
    pub fn new(path: FieldPath, kind: ProtocolErrorKind, detail: impl Into<String>) -> Self {
        Self {
            path,
            kind,
            detail: detail.into(),
        }
    }

    /// Attach protocol context without reclassifying a domain-owned refusal.
    pub fn from_domain<E>(path: FieldPath, cause: E) -> Self
    where
        E: Error + novarocks_execution_contract::failure::FailureProjection + Send + Sync + 'static,
    {
        let source = novarocks_execution_contract::failure::SharedFailureCause::new(cause);
        let detail = source.detail().to_owned();
        Self::new(path, ProtocolErrorKind::Domain(source), detail)
    }

    pub fn path(&self) -> &FieldPath {
        &self.path
    }

    pub fn kind(&self) -> &ProtocolErrorKind {
        &self.kind
    }

    pub fn detail(&self) -> &str {
        &self.detail
    }
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "RPC protocol error at {} ({}): {}",
            self.path, self.kind, self.detail
        )
    }
}

impl Error for ProtocolError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match &self.kind {
            ProtocolErrorKind::CompileControl(error) => Some(error),
            ProtocolErrorKind::Domain(source) => Some(source),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_path_formats_fields_indexes_and_escaped_map_keys() {
        let path = FieldPath::root("plan_fragment")
            .field("root")
            .field("children")
            .index(2)
            .field("assignments")
            .map_key("scan\"owner");
        assert_eq!(
            path.to_string(),
            "plan_fragment.root.children[2].assignments[\"scan\\\"owner\"]"
        );
        assert_eq!(
            path.segments(),
            &[
                FieldPathSegment::Field("plan_fragment"),
                FieldPathSegment::Field("root"),
                FieldPathSegment::Field("children"),
                FieldPathSegment::Index(2),
                FieldPathSegment::Field("assignments"),
                FieldPathSegment::MapKey("scan\"owner".to_string()),
            ]
        );
        assert_eq!(
            FieldPath::root("root")
                .map_key("slash\\line\n\t\u{7}")
                .to_string(),
            "root[\"slash\\\\line\\n\\t\\u{7}\"]"
        );
    }

    #[test]
    fn protocol_errors_expose_typed_state_and_stable_display() {
        let path = FieldPath::root("plan_fragment").field("root");
        let error = ProtocolError::new(
            path.clone(),
            ProtocolErrorKind::MissingField,
            "root is required",
        );
        assert_eq!(error.path(), &path);
        assert_eq!(error.kind(), &ProtocolErrorKind::MissingField);
        assert_eq!(error.detail(), "root is required");
        assert_eq!(
            error.to_string(),
            "RPC protocol error at plan_fragment.root (missing field): root is required"
        );
    }

    #[test]
    fn nested_protocol_errors_preserve_each_typed_compile_control_cause() {
        use novarocks_type_contract::CompileControlError;

        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let error = ProtocolError::new(
                FieldPath::root("provider_payload")
                    .field("columns")
                    .index(17),
                ProtocolErrorKind::CompileControl(cause.clone()),
                "decoder stopped before publishing a column",
            );
            // Exercise the actual nested connector adapter, including the
            // existing reconstruction from kind, detail and path segments.
            let nested =
                crate::connector_read::nest(FieldPath::root("fragment").field("scan"), error);
            assert_eq!(nested.path().to_string(), "fragment.scan.columns[17]");
            assert_eq!(
                nested.kind(),
                &ProtocolErrorKind::CompileControl(cause.clone())
            );
            assert_eq!(
                nested.detail(),
                "decoder stopped before publishing a column"
            );
            assert_eq!(
                nested
                    .source()
                    .unwrap()
                    .downcast_ref::<CompileControlError>(),
                Some(&cause)
            );
            let cloned = nested.clone();
            assert_eq!(cloned, nested);
            assert_eq!(
                cloned
                    .source()
                    .unwrap()
                    .downcast_ref::<CompileControlError>(),
                Some(&cause)
            );
        }
    }

    #[test]
    fn protocol_diagnostics_cannot_infer_compile_control_during_nesting() {
        use novarocks_type_contract::CompileControlError;

        for diagnostic in [
            CompileControlError::Cancelled.to_string(),
            CompileControlError::DeadlineExceeded.to_string(),
            CompileControlError::ResourceExhausted.to_string(),
        ] {
            let error = ProtocolError::new(
                FieldPath::root("payload").field("header"),
                ProtocolErrorKind::Capacity,
                diagnostic.clone(),
            );
            let nested =
                crate::connector_read::nest(FieldPath::root("fragment").field("scan"), error);
            assert_eq!(nested.path().to_string(), "fragment.scan.header");
            assert_eq!(nested.kind(), &ProtocolErrorKind::Capacity);
            assert_eq!(nested.detail(), diagnostic);
            assert!(nested.source().is_none());
        }
    }
}

impl novarocks_execution_contract::failure::FailureProjection for ProtocolError {
    fn failure_fact(&self) -> novarocks_execution_contract::failure::FailureFact {
        use novarocks_execution_contract::failure::*;
        let (class, code) = match self.kind() {
            ProtocolErrorKind::CompileControl(cause) => return cause.failure_fact(),
            ProtocolErrorKind::Domain(source) => return source.failure_fact(),
            ProtocolErrorKind::MissingField => (FailureClass::Data, 1),
            ProtocolErrorKind::InvalidEnum => (FailureClass::Data, 2),
            ProtocolErrorKind::InvalidValue => (FailureClass::Data, 3),
            ProtocolErrorKind::OutOfRange => (FailureClass::Data, 4),
            ProtocolErrorKind::DuplicateField => (FailureClass::Data, 5),
            ProtocolErrorKind::InconsistentFields => (FailureClass::Data, 6),
            ProtocolErrorKind::Unsupported => (FailureClass::Data, 7),
            ProtocolErrorKind::Conflict => (FailureClass::Data, 8),
            ProtocolErrorKind::Capacity => (FailureClass::Resource, 9),
            ProtocolErrorKind::VersionMismatch => (FailureClass::Data, 10),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::PROTOCOL, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
#[cfg(test)]
mod failure_projection_tests {
    use super::*;
    use novarocks_execution_contract::failure::{FailureClass, FailureProjection};
    #[test]
    fn protocol_domain_preserves_the_original_fact_and_source_without_control_intent() {
        use novarocks_execution_contract::failure::SharedFailureCause;
        let original = novarocks_spi::connector::ConnectorError::new(
            novarocks_spi::connector::ConnectorErrorKind::CorruptData,
            "private source detail",
        );
        let fact = original.failure_fact();
        let error =
            ProtocolError::from_domain(FieldPath::root("provider_payload"), original.clone());
        assert_eq!(error.failure_fact(), fact);
        assert!(matches!(error.kind(), ProtocolErrorKind::Domain(_)));
        assert_eq!(error.kind().to_string(), "domain failure");
        let source = error
            .source()
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        assert_eq!(
            source.downcast_ref::<novarocks_spi::connector::ConnectorError>(),
            Some(&original)
        );
    }

    #[test]
    fn protocol_fact_preserves_control_and_ignores_misleading_detail() {
        let cause = novarocks_type_contract::CompileControlError::DeadlineExceeded;
        let error = ProtocolError::new(
            FieldPath::root("fixture"),
            ProtocolErrorKind::CompileControl(cause.clone()),
            "memory exhausted",
        );
        assert_eq!(error.failure_fact(), cause.failure_fact());
        let error = ProtocolError::new(
            FieldPath::root("fixture"),
            ProtocolErrorKind::InvalidValue,
            "ResourceExhausted",
        );
        assert_eq!(error.failure_fact().class(), FailureClass::Data);
        assert_eq!(error.failure_fact().reason().code(), 3);
    }
}
