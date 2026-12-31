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

//! Observe the policy dependencies of the exact publication being consumed.
use crate::persistence::codec::{ReadSelection, keyed::PolicySource};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorReadSelector, ConnectorTableIdentity,
};

/// A fixed snapshot in P is compared with today's main. A new fixed
/// selection never supplies evidence of the current main snapshot.
fn captured_policy_version(previous: &PolicySource, observed: &[PolicySource]) -> Option<bool> {
    use PolicySource::{Storage, Table, View};
    observed.iter().find_map(|endpoint| {
        let (old, new, same_version) = match (previous, endpoint) {
            (
                View {
                    source: old,
                    version_id: a,
                },
                View {
                    source: new,
                    version_id: b,
                },
            ) => (old, new, a == b),
            (
                Table {
                    source: old,
                    selection: previous,
                    snapshot_id: a,
                },
                Table {
                    source: new,
                    selection: observed,
                    snapshot_id: b,
                },
            ) if match previous {
                ReadSelection::Snapshot(_) => *observed == ReadSelection::Current,
                _ => previous == observed,
            } =>
            {
                (old, new, a == b)
            }
            (
                Storage {
                    source: old,
                    snapshot_id: a,
                },
                Storage {
                    source: new,
                    snapshot_id: b,
                },
            ) => (old, new, a == b),
            _ => return None,
        };
        (old.catalog == new.catalog && old.namespace == new.namespace && old.name == new.name)
            .then_some(old.uuid == new.uuid && same_version)
    })
}

/// Compare the private dependencies of the publication being consumed.
/// This only observes metadata and never grants a read of the old policy.
#[cfg(test)]
pub(crate) async fn policy_sources_current(
    publication: Option<&crate::persistence::codec::keyed::KeyedPublicationDocument>,
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    context: &ConnectorRequestContext,
    io: Option<&crate::execution::refresh_preparation::io_gate::MvRefreshPreparationIo>,
) -> Result<bool, ConnectorError> {
    let bindings = crate::bindings::QueryTableBindingStore::try_new().unwrap();
    Ok(
        compare_policy_sources(publication, controls, context, io, &bindings)
            .await?
            .exact(),
    )
}

pub(crate) async fn compare_policy_sources(
    publication: Option<&crate::persistence::codec::keyed::KeyedPublicationDocument>,
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    context: &ConnectorRequestContext,
    io: Option<&crate::execution::refresh_preparation::io_gate::MvRefreshPreparationIo>,
    bindings: &crate::bindings::QueryTableBindingStore,
) -> Result<crate::freshness::DependencyChanges, ConnectorError> {
    use crate::persistence::codec::keyed::PolicyFreshness;
    use novarocks_catalog::query_catalog::relation::{
        StatementCatalogIo, observe_dependency_table,
    };
    let catalog_io = match io {
        Some(io) => StatementCatalogIo::Governed(io),
        None => StatementCatalogIo::Async,
    };
    let cause = |error: novarocks_query::preparation::bindings::CatalogResolutionError| {
        error
            .original_connector()
            .map(|(error, _)| error.clone())
            .unwrap_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    error.message().to_owned(),
                )
            })
    };
    use novarocks_connector_types::{ConnectorCanonicalReadPoint, ConnectorViewIdentity};
    let mut result = crate::freshness::DependencyChanges::default();
    let Some(publication) = publication else {
        return Ok(result);
    };
    result.unknown = publication.policy_freshness != PolicyFreshness::COMPARABLE;
    let captured = io.and_then(|io| io.captured_sources().policies());
    for endpoint in &publication.policy_sources {
        if let Some(current) = captured
            .as_ref()
            .and_then(|p| captured_policy_version(endpoint, &p.sources))
        {
            if !current {
                result.record(None);
            }
            continue;
        }
        let (source, table) = match endpoint {
            PolicySource::Table {
                source,
                snapshot_id,
                selection,
            } => (source, Some((*snapshot_id, selection))),
            PolicySource::View { source, .. } => (source, None),
            PolicySource::Storage {
                source,
                snapshot_id,
            } => (source, Some((Some(*snapshot_id), &ReadSelection::Current))),
        };
        let [namespace] = source.namespace.as_slice() else {
            result.unknown = true;
            continue;
        };
        let pin = novarocks_catalog::connector::metadata_binding_typed(controls, &source.catalog)?;
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            &pin,
            context.clone(),
        )?;
        let catalog_name = pin.binding().descriptor().catalog_name.clone();
        let Some((snapshot, selection)) = table else {
            let view = novarocks_catalog::query_catalog::relation::observe_public_view(
                &pin,
                ConnectorViewIdentity {
                    catalog_name,
                    namespace: namespace.as_str().into(),
                    view: source.name.as_str().into(),
                },
                context,
                io.map(|gate| gate as &dyn novarocks_catalog::query_catalog::relation::RelationIo),
            )
            .await?;
            let Some(view) = view else {
                result.record(None);
                continue;
            };
            if view.version.uuid != *source.uuid.as_bytes()
                || !matches!(endpoint, PolicySource::View {version_id,..} if *version_id == view.version.version_id)
            {
                result.record(None);
                continue;
            }
            continue;
        };
        let Some(held) = observe_dependency_table(
            bindings,
            &pin,
            ConnectorTableIdentity {
                catalog_name,
                namespace: namespace.as_str().into(),
                table: source.name.as_str().into(),
            },
            context.clone(),
            catalog_io,
        )
        .await
        .map_err(cause)?
        else {
            result.record(None);
            continue;
        };
        let mut metadata = held.current();
        let connector = pin.binding().metadata();
        let selector = match selection {
            ReadSelection::Current | ReadSelection::Snapshot(_) => ConnectorReadSelector::Current,
            ReadSelection::Branch(name) | ReadSelection::Tag(name) => {
                use novarocks_connector_types::ConnectorReadReferenceKind;
                let (refs, _) = connector.observed_read_references(metadata, &context)?;
                let kind = if matches!(selection, ReadSelection::Tag(_)) {
                    ConnectorReadReferenceKind::Tag
                } else {
                    ConnectorReadReferenceKind::Branch
                };
                let Some(reference) = refs
                    .named_references()
                    .iter()
                    .find(|r| r.name.as_ref() == name && r.kind == kind)
                else {
                    result.record(None);
                    continue;
                };
                ConnectorReadSelector::SnapshotId(reference.snapshot_id)
            }
            ReadSelection::TimestampMillis(ms) => {
                let (mut refs, complete) =
                    connector.observed_read_references(metadata, &context)?;
                if !complete {
                    metadata = held.complete(bindings, catalog_io).await.map_err(cause)?;
                    refs = connector.observed_read_references(metadata, &context)?.0;
                }
                let Some(snapshot) = novarocks_connector_types::snapshot_at_time(
                    refs.snapshot_log()
                        .iter()
                        .map(|entry| (entry.timestamp_millis, entry.snapshot_id)),
                    *ms,
                ) else {
                    result.record(None);
                    continue;
                };
                ConnectorReadSelector::SnapshotId(snapshot)
            }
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
                result.record(None);
                continue;
            }
            Err(error) => return Err(error),
        };
        let uuid = crate::persistence::publication_facts::iceberg_source_uuid(
            revision.object_identity().value(),
        )
        .ok();
        if uuid != Some(source.uuid) {
            result.record(None);
        } else if revision.canonical_read_point()
            != Some(ConnectorCanonicalReadPoint::Snapshot(snapshot))
        {
            let main_clock = match selection {
                ReadSelection::Current
                | ReadSelection::Snapshot(_)
                | ReadSelection::TimestampMillis(_) => true,
                ReadSelection::Branch(name) => name == "main",
                ReadSelection::Tag(_) => false,
            };
            let time = if io.is_none() && main_clock {
                let object = novarocks_connector_types::ConnectorTableObjectId::try_new(
                    revision.object_identity().value().clone(),
                )?;
                let from = novarocks_connector_types::ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                    revision.object_identity().connector().clone(), &object, snapshot)?;
                use novarocks_connector_api::connector::ConnectorMvSourceChoice;
                let choice = match selection {
                    ReadSelection::TimestampMillis(ms) => {
                        ConnectorMvSourceChoice::TimestampMillis(*ms)
                    }
                    _ => ConnectorMvSourceChoice::Current,
                };
                connector
                    .mv_selected_source_window_evidence(
                        metadata, &from, &revision, choice, &context,
                    )?
                    .first_switch_ms
            } else {
                None
            };
            result.record(time);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
