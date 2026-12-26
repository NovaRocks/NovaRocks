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

//! Current observations shared by statement and background capture sources.

use super::staged_create::{CaptureFailure, CurrentBindingMetadataCpu, CurrentMetadataCapture};
use async_trait::async_trait;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorTableObjectCaptureRequest,
    ConnectorTableResolution, MvStorageObservationPort,
};
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorReadSelector, ConnectorTableIdentity,
    ConnectorTableObjectSelector,
};
use novarocks_failure_types::SharedFailureCause;
use novarocks_mv::freshness::{MvSourceObservation, MvSourceState};
use novarocks_mv::persistence::codec::BindingOccurrence;
use novarocks_mv::persistence::exact_revision::persist_exact_connector_revision;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Stage remains typed so the scheduler preserves its original definition
/// classification without the query consumer inheriting scheduling legality.
#[derive(Debug)]
pub(crate) enum CurrentSourceObservationError {
    Connector(ConnectorError),
    Definition(ConnectorError),
}
impl CurrentSourceObservationError {
    pub(crate) fn into_connector(self) -> ConnectorError {
        match self {
            Self::Connector(error) | Self::Definition(error) => error,
        }
    }
}
impl From<ConnectorError> for CurrentSourceObservationError {
    fn from(error: ConnectorError) -> Self {
        Self::Connector(error)
    }
}

/// Implemented by the original statement source or the original background
/// source. It owns pin selection and capture custody, never a global lookup.
#[async_trait]
pub(crate) trait CurrentSourceCapture: Send + Sync {
    async fn observe(
        &self,
        table: ConnectorTableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<MvSourceState, CurrentSourceObservationError>;
}

/// Deduplicate only identical bound-source keys; every occurrence keeps a fact.
/// Replaced identities are Present and belong to the consumer's comparison.
pub(crate) async fn observe_current_sources(
    source: &dyn CurrentSourceCapture,
    occurrences: &[BindingOccurrence],
    context: &ConnectorRequestContext,
) -> Result<Vec<MvSourceObservation>, CurrentSourceObservationError> {
    let mut revisions: BTreeMap<(String, String, String, Vec<u8>), MvSourceState> = BTreeMap::new();
    let mut observations = Vec::with_capacity(occurrences.len());
    for occurrence in occurrences {
        let key = (
            occurrence.catalog_at_binding.clone(),
            occurrence.namespace_at_binding.clone(),
            occurrence.relation_at_binding.clone(),
            occurrence.object_id.as_bytes().to_vec(),
        );
        let state = if let Some(state) = revisions.get(&key) {
            state.clone()
        } else {
            let state = source
                .observe(
                    ConnectorTableIdentity {
                        catalog_name: CatalogName::parse(&occurrence.catalog_at_binding).map_err(
                            |error| CurrentSourceObservationError::Definition(error.into()),
                        )?,
                        namespace: occurrence.namespace_at_binding.clone().into(),
                        table: occurrence.relation_at_binding.clone().into(),
                    },
                    context,
                )
                .await?;
            revisions.insert(key, state.clone());
            state
        };
        observations.push(MvSourceObservation {
            relation_occurrence_id: occurrence.occurrence_id,
            state,
        });
    }
    Ok(observations)
}

fn capture_failure(
    failure: CaptureFailure,
) -> Result<MvSourceState, CurrentSourceObservationError> {
    match failure {
        CaptureFailure::Connector(error) if error.kind() == ConnectorErrorKind::NotFound => {
            Ok(MvSourceState::Missing {
                cause: std::error::Error::source(&error)
                    .and_then(|source| source.downcast_ref::<SharedFailureCause>())
                    .cloned()
                    .unwrap_or_else(|| SharedFailureCause::new(error)),
            })
        }
        CaptureFailure::Connector(error) => Err(error.into()),
        CaptureFailure::Admission(error) => {
            Err(ConnectorError::from_domain(ConnectorErrorKind::Internal, error).into())
        }
    }
}

/// Call only with the source's original selected pin and stable capture. Pin
/// selection failures are returned before this function and never mean Missing.
pub(crate) async fn observe_current_source_with_pin(
    pin: &ConnectorControlPlanningPin,
    observer: &dyn MvStorageObservationPort,
    factory: &CurrentBindingMetadataCpu,
    capture: &Arc<CurrentMetadataCapture>,
    table: ConnectorTableIdentity,
    context: &ConnectorRequestContext,
) -> Result<MvSourceState, CurrentSourceObservationError> {
    let binding = match capture
        .capture(
            pin,
            factory,
            ConnectorTableObjectCaptureRequest {
                table,
                resolution: ConnectorTableResolution::StrictBaseTable,
                selector: ConnectorTableObjectSelector::Current,
                context: context.clone(),
            },
        )
        .await
    {
        Ok(binding) => binding,
        Err(failure) => return capture_failure(failure),
    };
    let metadata = &binding.metadata;
    let observed =
        super::storage_observation::observe_refresh_base(observer, pin, metadata, context.clone())?;
    if observed.table() != &metadata.identity {
        return Err(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "MV scheduler source observation identity differs from its captured metadata",
        )
        .into());
    }
    let revision = pin
        .binding()
        .metadata()
        .exact_semantic_revision(&metadata.table, ConnectorReadSelector::Current)?;
    if let Some(snapshot) = observed.current_snapshot_id()
        && pin
            .binding()
            .metadata()
            .read_selector_from_exact_revision(&metadata.table, &revision)?
            != ConnectorReadSelector::SnapshotId(snapshot)
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "MV scheduler source observation and exact revision disagree",
        )
        .into());
    }
    let (object_id, native_data_version) = persist_exact_connector_revision(&revision)
        .map_err(CurrentSourceObservationError::Definition)?;
    Ok(MvSourceState::Present {
        object_id,
        native_data_version,
    })
}

/// A changed selector is a distinct input. If an old policy is no longer
/// selected we still have to observe its dependencies against the lake.
fn captured_policy_version(
    previous: &novarocks_connector_api::connector::ConnectorMvSourceState,
    observed: &[novarocks_connector_api::connector::ConnectorMvSourceState],
) -> Option<bool> {
    use novarocks_connector_api::connector::ConnectorMvSourceState::{Table, View};
    observed.iter().find_map(|endpoint| {
        let (old, new) = match (previous, endpoint) {
            (View { source: old, .. }, View { source: new, .. }) => (old, new),
            (
                Table {
                    source: old,
                    reference: a,
                    snapshot_id: sa,
                },
                Table {
                    source: new,
                    reference: b,
                    snapshot_id: sb,
                },
            ) if a == b && (a.is_some() || sa == sb) => (old, new),
            _ => return None,
        };
        (old.catalog == new.catalog && old.namespace == new.namespace && old.name == new.name)
            .then_some(previous == endpoint)
    })
}

/// Compare the private dependencies of the publication being consumed.
/// This only observes metadata and never grants a read of the old policy.
pub(crate) async fn policy_sources_current(
    publication: Option<&novarocks_mv::persistence::codec::keyed::KeyedPublicationDocument>,
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    context: &ConnectorRequestContext,
    io: Option<
        &crate::query_execution::mv_assembly::refresh_preparation::io_gate::MvRefreshPreparationIo,
    >,
) -> Result<bool, ConnectorError> {
    use novarocks_connector_api::connector::{ConnectorMvSourceState, ConnectorTableRequest};
    use novarocks_connector_types::{ConnectorCanonicalReadPoint, ConnectorViewIdentity};
    use novarocks_mv::persistence::codec::keyed::PolicyFreshness;
    let Some(publication) = publication else {
        return Ok(true);
    };
    if publication.policy_freshness != PolicyFreshness::Comparable {
        return Ok(false);
    }
    let captured = io.and_then(|io| io.captured_sources().policies());
    for endpoint in &publication.policy_sources {
        if let Some(current) = captured
            .as_ref()
            .and_then(|p| captured_policy_version(endpoint, &p.sources))
        {
            if current {
                continue;
            }
            return Ok(false);
        }
        let (source, table) = match endpoint {
            ConnectorMvSourceState::Table {
                source,
                snapshot_id,
                reference,
            } => (source, Some((*snapshot_id, reference))),
            ConnectorMvSourceState::View { source, .. } => (source, None),
            ConnectorMvSourceState::Unrecognized { .. } => return Ok(false),
        };
        let [namespace] = source.namespace.as_slice() else {
            return Ok(false);
        };
        let pin = crate::connector::metadata_binding_typed(controls, &source.catalog)?;
        let context = crate::connector::context_for_planning_pin_typed(&pin, context.clone())?;
        let catalog_name = pin.binding().descriptor().catalog_name.clone();
        let Some((snapshot, reference)) = table else {
            let view = crate::catalog_application::query_catalog::relation::observe_public_view(
                &pin,
                ConnectorViewIdentity {
                    catalog_name,
                    namespace: namespace.as_str().into(),
                    view: source.name.as_str().into(),
                },
                context,
                io,
            )
            .await?;
            let Some(view) = view else { return Ok(false) };
            if view.version.uuid != *source.uuid.as_bytes()
                || !matches!(endpoint, ConnectorMvSourceState::View {version_id,..} if *version_id == view.version.version_id)
            {
                return Ok(false);
            }
            continue;
        };
        let selector = match (reference.as_deref(), snapshot) {
            (Some("main"), _) => ConnectorReadSelector::Current,
            (None, Some(id)) => ConnectorReadSelector::SnapshotId(id),
            _ => return Ok(false),
        };
        let resolution = ConnectorTableResolution::StrictBaseTable;
        let metadata = match io {
            Some(io) => {
                io.metadata(&pin, context, namespace, &source.name, resolution)
                    .await
            }
            None => {
                crate::connector::schema_creation::load_coordinator_table_async(
                    pin.binding().metadata().as_ref(),
                    ConnectorTableRequest {
                        table: ConnectorTableIdentity {
                            catalog_name,
                            namespace: namespace.as_str().into(),
                            table: source.name.as_str().into(),
                        },
                        resolution,
                        context,
                    },
                )
                .await
            }
        };
        let metadata = match metadata {
            Ok(value) => value,
            Err(error) if error.kind() == ConnectorErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        let revision = match pin
            .binding()
            .metadata()
            .exact_semantic_revision(&metadata.table, selector)
        {
            Ok(value) => value,
            Err(error)
                if matches!(
                    error.kind(),
                    ConnectorErrorKind::NotFound | ConnectorErrorKind::Unsupported
                ) =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        if revision.canonical_read_point() != Some(ConnectorCanonicalReadPoint::Snapshot(snapshot))
            || novarocks_mv::persistence::publication_facts::iceberg_source_uuid(
                revision.object_identity().value(),
            )
            .ok()
                != Some(source.uuid)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    use novarocks_mv::persistence::identity::{NativeDataVersion, ObjectIdentity};
    use novarocks_resource_api::stop::StopSource;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[test]
    fn only_typed_table_capture_not_found_becomes_missing() {
        let original = ConnectorError::new(ConnectorErrorKind::NotFound, "original table missing");
        let MvSourceState::Missing { cause } =
            capture_failure(CaptureFailure::Connector(original.clone())).unwrap()
        else {
            panic!("missing");
        };
        assert_eq!(cause.downcast_ref::<ConnectorError>(), Some(&original));
        let shared = SharedFailureCause::new(original);
        let wrapped = ConnectorError::from_domain(ConnectorErrorKind::NotFound, shared.clone());
        let MvSourceState::Missing { cause } =
            capture_failure(CaptureFailure::Connector(wrapped)).unwrap()
        else {
            panic!("missing");
        };
        assert_eq!(cause, shared);

        for kind in [
            ConnectorErrorKind::Unavailable,
            ConnectorErrorKind::Cancelled,
            ConnectorErrorKind::CorruptData,
        ] {
            let original = ConnectorError::new(kind, "original connector failure");
            assert_eq!(
                capture_failure(CaptureFailure::Connector(original.clone()))
                    .unwrap_err()
                    .into_connector(),
                original
            );
        }
    }
    #[test]
    fn published_policy_inputs_reuse_only_the_same_selection() {
        use novarocks_connector_api::connector::{ConnectorMvSourceName, ConnectorMvSourceState};
        let table = |id, main: bool, uuid| ConnectorMvSourceState::Table {
            source: ConnectorMvSourceName {
                catalog: "ice".into(),
                namespace: vec!["security".into()],
                name: "regions".into(),
                uuid: uuid::Uuid::from_bytes([uuid; 16]),
            },
            snapshot_id: Some(id),
            reference: main.then(|| "main".into()),
        };
        let previous = table(9, true, 1);
        assert_eq!(
            captured_policy_version(&previous, &[table(9, true, 1)]),
            Some(true)
        );
        assert_eq!(
            captured_policy_version(&previous, &[table(10, true, 1)]),
            Some(false)
        );
        assert_eq!(
            captured_policy_version(&previous, &[table(9, true, 2)]),
            Some(false)
        );
        assert_eq!(
            captured_policy_version(&previous, &[table(9, false, 1)]),
            None
        );
        assert_eq!(
            captured_policy_version(&table(9, false, 1), &[table(10, false, 1)]),
            None
        );
        assert_eq!(captured_policy_version(&previous, &[]), None);
    }

    struct Source {
        calls: AtomicUsize,
        fail: bool,
    }
    #[async_trait]
    impl CurrentSourceCapture for Source {
        async fn observe(
            &self,
            _table: ConnectorTableIdentity,
            _context: &ConnectorRequestContext,
        ) -> Result<MvSourceState, CurrentSourceObservationError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unavailable,
                    "original I/O failure",
                )
                .into());
            }
            Ok(MvSourceState::Present {
                object_id: ObjectIdentity::try_new(vec![2]).unwrap(),
                native_data_version: NativeDataVersion::try_new(vec![3]).unwrap(),
            })
        }
    }
    #[tokio::test]
    async fn observations_deduplicate_sources_and_keep_replaced_objects_present() {
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let a = {
            let mut occurrence = novarocks_mv::persistence::test_support::relation(1, 1, "a");
            occurrence.namespace_at_binding = "db".into();
            occurrence.relation_at_binding = "t".into();
            occurrence.object_id = ObjectIdentity::try_new(vec![1]).unwrap();
            occurrence
        };
        let mut b = a.clone();
        b.occurrence_id = 2;
        let source = Source {
            calls: AtomicUsize::new(0),
            fail: false,
        };
        let observed = observe_current_sources(&source, &[a.clone(), b.clone()], &context)
            .await
            .unwrap();
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            observed
                .iter()
                .map(|item| item.relation_occurrence_id)
                .collect::<Vec<_>>(),
            [1, 2]
        );
        assert!(
            matches!(&observed[0].state,MvSourceState::Present{object_id,..} if object_id!=&a.object_id)
        );
        b.object_id = ObjectIdentity::try_new(vec![9]).unwrap();
        observe_current_sources(&source, &[a.clone(), b], &context)
            .await
            .unwrap();
        assert_eq!(source.calls.load(Ordering::SeqCst), 3);
        let failing = Source {
            calls: AtomicUsize::new(0),
            fail: true,
        };
        assert_eq!(
            observe_current_sources(&failing, &[a], &context)
                .await
                .unwrap_err()
                .into_connector()
                .kind(),
            ConnectorErrorKind::Unavailable
        );
    }
}
