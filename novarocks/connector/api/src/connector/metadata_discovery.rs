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

//! Column and view facts from one connector catalog metadata observation.

use std::alloc::Layout;
use std::sync::Arc;

use novarocks_connector_types::PureConnectorCompileError;
use novarocks_failure_types::{FailureFact, FailureProjection, SharedFailureCause};
use novarocks_scalar_types::owned_resources::layout::arc_layout;
use novarocks_scalar_types::{CompileControlError, FunctionValueType, ValueTypeStorageLifetime};

use super::{
    ConnectorError, ConnectorErrorKind, ConnectorTableIdentity,
    read_stack::ConnectorReadSchemaCreation,
};

/// What the caller needs from one authorized namespace listing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelationListing {
    Names,
    Columns,
    /// Distinguish native tables from foreign tables and views, without
    /// fetching columns. An untyped listing is only valid for a native catalog.
    NativeTables,
}

/// A name in a heterogeneous catalog. Only a readable table can carry an
/// observation for subsequent column discovery. View visibility does not
/// imply that the connector can read a view definition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ListedRelationKind {
    Table,
    ForeignTable,
    View,
    MaterializedView,
}

#[derive(Debug)]
pub struct ListedRelation {
    pub identity: ConnectorTableIdentity,
    pub kind: ListedRelationKind,
    pub columns: Option<super::ConnectorTablePreparation>,
    pub retention: ValueTypeStorageLifetime,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DiscoveryRelationKind {
    Table,
    View,
}

/// Column names, order and nullability are inherent in a column observation.
/// The projection selects returned attributes. A connector may validate
/// unrequested attributes to establish that the whole definition is usable.
#[derive(Clone, Copy, Debug, Default)]
pub struct DiscoveryColumnProjection {
    pub data_type: bool,
    pub comment: bool,
    pub default_expression: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DiscoveryProjection {
    /// None requests no columns. Some with every attribute off still requests
    /// the columns, including for a count with no projected values.
    pub columns: Option<DiscoveryColumnProjection>,
    pub view_definition: bool,
}

#[derive(Debug)]
pub struct DiscoveredColumn {
    /// Static connector annotation for information_schema.columns.extra_info.
    pub extra_info: Option<&'static str>,
    pub name: Arc<str>,
    pub data_type: Option<FunctionValueType>,
    pub nullable: bool,
    pub comment: Option<Arc<str>>,
    pub default_expression: Option<Arc<str>>,
}

#[derive(Debug)]
pub struct DiscoveredRelation {
    /// A verified table in the same schema supplying connector column grants.
    pub connector_column_source: Option<Arc<str>>,
    pub identity: ConnectorTableIdentity,
    pub kind: DiscoveryRelationKind,
    pub columns: Vec<DiscoveredColumn>,
    pub view_definition: Option<Arc<str>>,
    /// Opaque observed version, when provided by the original catalog.
    pub version: Option<Arc<str>>,
    /// Lifetime of this original materialization. Consumers borrow its
    /// columns and text through this owner until the consuming copy exits.
    pub retention: ValueTypeStorageLifetime,
}

/// The original statement window author supplies this allocation observer and
/// the corresponding storage lifetime for one discovery result.
pub trait DiscoveryAllocation: Send + Sync {
    fn request(&self, layout: Layout) -> Result<(), CompileControlError>;
    fn retention(self: Arc<Self>) -> ValueTypeStorageLifetime;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiscoveryTableColumnsStage {
    Load,
    Columns,
}

/// The connector could not load one base table or interpret its columns.
/// Only the operation that knows this provenance may report it. Absence,
/// credential delivery, caller control, allocation and internal failures
/// retain their ordinary error paths.
#[derive(Debug)]
pub struct DiscoveryTableColumnsUnavailable {
    stage: DiscoveryTableColumnsStage,
    original: ConnectorError,
}

impl DiscoveryTableColumnsUnavailable {
    pub fn report(stage: DiscoveryTableColumnsStage, original: ConnectorError) -> ConnectorError {
        ConnectorError::from_domain(original.kind(), Self { stage, original })
    }

    /// Only the direct domain cause authorizes skipping a table in a listing.
    pub fn stage(error: &ConnectorError) -> Option<DiscoveryTableColumnsStage> {
        Self::reported(error).map(|cause| cause.stage)
    }

    pub fn restore(error: ConnectorError) -> ConnectorError {
        match Self::reported(&error) {
            Some(cause) => cause.original.clone(),
            None => error,
        }
    }

    fn reported(error: &ConnectorError) -> Option<&Self> {
        std::error::Error::source(error)?
            .downcast_ref::<SharedFailureCause>()?
            .downcast_ref::<Self>()
    }
}

impl std::fmt::Display for DiscoveryTableColumnsUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self.stage {
            DiscoveryTableColumnsStage::Load => "Table metadata could not be loaded",
            DiscoveryTableColumnsStage::Columns => "Table columns could not be interpreted",
        })
    }
}

impl std::error::Error for DiscoveryTableColumnsUnavailable {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.original)
    }
}

impl FailureProjection for DiscoveryTableColumnsUnavailable {
    fn failure_fact(&self) -> FailureFact {
        self.original.failure_fact()
    }
}

/// The original catalog explicitly has no view domain. Other Unsupported
/// connector failures can indicate problems in an existing view.
#[derive(Debug)]
pub struct DiscoveryViewDomainUnavailable(pub &'static str);

impl DiscoveryViewDomainUnavailable {
    pub fn is_reported(error: &ConnectorError) -> bool {
        std::error::Error::source(error)
            .and_then(|source| source.downcast_ref::<SharedFailureCause>())
            .is_some_and(|source| source.downcast_ref::<Self>().is_some())
    }
}

impl std::fmt::Display for DiscoveryViewDomainUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{} is not supported by this catalog", self.0)
    }
}

impl std::error::Error for DiscoveryViewDomainUnavailable {}

impl FailureProjection for DiscoveryViewDomainUnavailable {
    fn failure_fact(&self) -> FailureFact {
        ConnectorErrorKind::Unsupported.failure_fact()
    }
}

impl DiscoveredColumn {
    pub fn copy_text(
        text: &str,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<Arc<str>, PureConnectorCompileError<ConnectorError>> {
        let layout = Layout::array::<u8>(text.len())
            .ok()
            .and_then(|layout| arc_layout(layout).ok())
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "connector discovery text exceeds representable storage",
                )
            })?;
        creation.request(layout)?;
        creation.work(text.len())?;
        Ok(text.into())
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use novarocks_connector_types::ConnectorTableFormatVersionUnsupported;

    use super::{
        ConnectorError, ConnectorErrorKind as Kind, DiscoveryTableColumnsStage as Stage,
        DiscoveryTableColumnsUnavailable as Unavailable, DiscoveryViewDomainUnavailable,
        FailureProjection, SharedFailureCause,
    };

    #[test]
    fn table_discovery_preserves_the_original_diagnostic_and_typed_cause() {
        let load = ConnectorError::from_domain(
            Kind::Unavailable,
            ConnectorTableFormatVersionUnsupported(12),
        );
        let limit = ConnectorError::new(Kind::ResourceExhausted, "declaration too large")
            .with_retryable_before_progress();
        for (stage, original) in [(Stage::Load, load), (Stage::Columns, limit)] {
            let original = original
                .with_public_failure_detail()
                .map_message(|message| format!("private context: {message}"))
                .with_cleanup_context("private cleanup");
            let reported = Unavailable::report(stage, original.clone());
            assert!(!reported.to_string().contains("private"));
            let cause = Unavailable::reported(&reported).unwrap();
            assert_eq!(cause.source().unwrap().to_string(), original.to_string());
            let contextual = reported.clone().map_message(|m| format!("listing: {m}"));
            assert_eq!(Unavailable::stage(&contextual), Some(stage));
            assert_eq!(contextual.kind(), original.kind());
            assert_eq!(contextual.failure_fact(), original.failure_fact());
            let restored = Unavailable::restore(contextual);
            assert_eq!(restored.kind(), original.kind());
            assert_eq!(restored.to_string(), original.to_string());
            assert_eq!(
                restored.public_failure_detail(),
                original.public_failure_detail()
            );
            assert_eq!(
                restored.retryable_before_progress(),
                original.retryable_before_progress()
            );
            if stage == Stage::Load {
                let source = restored
                    .source()
                    .unwrap()
                    .downcast_ref::<SharedFailureCause>()
                    .unwrap();
                assert_eq!(
                    source.downcast_ref::<ConnectorTableFormatVersionUnsupported>(),
                    Some(&ConnectorTableFormatVersionUnsupported(12))
                );
            }
        }
    }

    #[test]
    fn table_discovery_requires_the_direct_domain_cause() {
        let resource = ConnectorError::new(Kind::ResourceExhausted, "declaration too large");
        let nested = Unavailable::report(Stage::Columns, resource.clone());
        for error in [
            resource,
            ConnectorError::new(Kind::Unavailable, "Table metadata could not be loaded"),
            ConnectorError::observed_cancellation("cancelled"),
            ConnectorError::observed_deadline("expired"),
            ConnectorError::from_domain(Kind::Unsupported, DiscoveryViewDomainUnavailable("views")),
            ConnectorError::from_domain(Kind::Internal, nested),
        ] {
            assert_eq!(Unavailable::stage(&error), None);
            let restored = Unavailable::restore(error.clone());
            assert_eq!(restored.to_string(), error.to_string());
            assert_eq!(restored.failure_fact(), error.failure_fact());
        }
    }
}
