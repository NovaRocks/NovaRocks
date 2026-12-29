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

//! CREATE-time source-field bindings for durable MV documents.
//!
//! SQL owns occurrence and field coordinates. The request-local catalog
//! binding owns the exact connector metadata that analysis admitted. This
//! module joins those two facts only after the connector projects opaque field
//! identities from that same metadata generation.

pub(crate) use super::source_proof::MvViewBindingTarget;
use super::source_proof::{ObservedFieldPaths, bind_field_uses};
use crate::bindings::QueryTableBindingStore;
use crate::domain::application::MvApplicationError;
use crate::domain::storage_observation as storage;
use crate::persistence::{
    aggregate_bindings::{MvCreateRelationObservation, MvCreateSourceFieldObservation},
    codec::{
        BindingDependency, BindingDocument, BindingOccurrence, BoundSourceNode, BoundSourcePath,
        QueryDialect, ReadSelection, SourceBindingFacts, SourceEndpointVisibility, SourceNodeKind,
        keyed::DataVersionFormat,
    },
    create_documents::build_binding_outputs,
    exact_revision::persist_exact_connector_revision,
    identity::FieldIdentity,
};
use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorMvSourceName, ConnectorRequestContext, MvSourceEndpointVisibility,
    MvSourceFieldCoordinate, MvSourceFieldKind, MvSourceFieldPath, MvSourceObjectKind,
    MvSourceSchemaObservation, MvStorageObservationPort,
};
use novarocks_connector_types::ConnectorIcebergViewVersion;
use novarocks_connector_types::{
    ConnectorCanonicalReadPoint, ConnectorExactSemanticRevision, ConnectorTableObjectId,
};
use novarocks_query::preparation::bindings::QueryTableBindingAdmission;
use novarocks_sql::planning::mv::{
    SqlMvCreatePersistenceFacts, SqlMvPersistenceRelationOccurrenceFacts,
};
use std::collections::BTreeMap;

pub(crate) type MvDirectOutputSources = BTreeMap<
    crate::persistence::identity::OutputIdentity,
    crate::persistence::codec::SourceFieldReference,
>;

pub(crate) struct MvObservedBinding {
    pub(crate) relations: Vec<MvCreateRelationObservation>,
    pub(crate) document: BindingDocument,
    pub(crate) revisions: BTreeMap<u32, ConnectorExactSemanticRevision>,
    pub(crate) direct_output_sources: MvDirectOutputSources,
    pub(crate) replacement_output_sources: Option<BTreeMap<u32, MvDirectOutputSources>>,
    pub(crate) schemas: BTreeMap<String, storage::MvSourceSchemaObservation>,
}

/// Resolve each occurrence through the original SQL binding ID. A repeated
/// object may share immutable metadata while preserving the address of each scan.
pub(crate) fn view_binding_dependency(
    view: &novarocks_sql::planning::catalog::SqlMvViewDependency,
) -> BindingDependency {
    BindingDependency {
        catalog: view.identity().catalog.clone(),
        namespace: vec![view.identity().namespace.clone()],
        name: view.identity().table.clone(),
        materialized: view.materialized,
        depth: view.depth(),
        exact_declaration: Bytes::copy_from_slice(view.version().as_bytes()),
        iceberg_version: view.iceberg_version(),
        dialect: QueryDialect::Trino,
        canonical: Bytes::copy_from_slice(view.canonical_bytes()),
    }
}

/// The public version selected for the exact storage binding in this statement.
#[derive(Clone)]
pub(crate) struct MvNestedViewObservation {
    pub(crate) public_identity: novarocks_catalog_types::naming::TableIdentity,
    pub(crate) version: ConnectorIcebergViewVersion,
    pub(crate) storage_object: ConnectorTableObjectId,
    pub(crate) snapshot: Option<i64>,
    pub(crate) publication_snapshot: Option<i64>,
    pub(crate) publication_version: Option<i32>,
    pub(crate) policy_applied: bool,
    /// None means this read selected a publication without checking its sources.
    pub(crate) sources_exact: Option<bool>,
    pub(crate) changes: Option<crate::freshness::DependencyChanges>,
    pub(crate) original_metadata: novarocks_connector_api::connector::ConnectorTableMetadata,
}

impl MvNestedViewObservation {
    pub(crate) fn matches(&self, other: &Self) -> bool {
        self.public_identity == other.public_identity
            && self.version == other.version
            && self.storage_object == other.storage_object
            && self.snapshot == other.snapshot
            && self.publication_snapshot == other.publication_snapshot
            && self.publication_version == other.publication_version
            && self.policy_applied == other.policy_applied
            && self
                .sources_exact
                .zip(other.sources_exact)
                .is_none_or(|(a, b)| a == b)
            && self.original_metadata.identity == other.original_metadata.identity
            && self.original_metadata.table == other.original_metadata.table
    }
}

pub(crate) struct MvViewBindingInput<'a> {
    pub(crate) catalog: &'a str,
    pub(crate) target: MvViewBindingTarget,
}

pub(crate) fn observe_mv_view_binding(
    observer: &dyn MvStorageObservationPort,
    sql_facts: &SqlMvCreatePersistenceFacts,
    bindings: &QueryTableBindingStore,
    context: ConnectorRequestContext,
    view_input: MvViewBindingInput<'_>,
) -> Result<MvObservedBinding, MvApplicationError> {
    let dependencies = sql_facts
        .view_dependencies()
        .iter()
        .map(view_binding_dependency)
        .collect::<Vec<_>>();
    if dependencies
        .iter()
        .any(|view| view.iceberg_version.is_none())
    {
        return Err(MvApplicationError::from_compile(
            novarocks_sql::compiler::SqlCompileError::Analyze(
                novarocks_sql::analyze_error::AnalyzeError::unsupported_query_shape(
                    "Materialized view dependencies require a persistent Iceberg view",
                    novarocks_sql_parser::Span::new(0, 0),
                ),
            ),
        ));
    }
    let mut relations = Vec::new();
    let mut occurrences = Vec::new();
    let mut revisions = BTreeMap::new();
    let mut schemas = BTreeMap::new();
    let mut observed_paths = ObservedFieldPaths::new();

    for relation in sql_facts.relation_occurrences() {
        let occurrence_id = relation.occurrence_id().get();
        let binding = bindings.binding(relation.binding()).map_err(invalid)?;
        let metadata = binding.source_metadata.as_ref().ok_or_else(|| {
            invalid(format!(
                "MV source occurrence {occurrence_id} has no original connector metadata"
            ))
        })?;
        let lease = binding.admission.exact_planning_pin().map_err(invalid)?;
        let mut requested_paths = relation.field_paths().iter().collect::<Vec<_>>();
        requested_paths.extend(relation.proof_paths());
        requested_paths.sort_unstable();
        requested_paths.dedup();
        let request = requested_paths
            .iter()
            .map(|path| MvSourceFieldPath {
                fields: path
                    .fields()
                    .iter()
                    .map(|field| MvSourceFieldCoordinate {
                        ordinal: field.ordinal(),
                        name: field.name().to_owned(),
                    })
                    .collect(),
                whole_subtree: path.whole_subtree(),
            })
            .collect::<Vec<_>>();
        let fact = observer
            .observe_source_binding(&lease, metadata, &request, context.clone())
            .map_err(|error| connector(error, "observe exact MV source binding"))?;
        let schema = observer
            .observe_source_schema(&lease, metadata, context.clone())
            .map_err(|error| connector(error, "observe exact MV source schema"))?;
        validate_same_generation(metadata, &schema).map_err(invalid)?;
        let revision = match &binding.admission {
            // A Current reference in the view definition can resolve to a
            // historical publication while proving a parent's saved inputs.
            QueryTableBindingAdmission::MvRewriteSnapshot(_, revision) => revision.clone(),
            _ => lease
                .binding()
                .metadata()
                .exact_semantic_revision(
                    &metadata.table,
                    binding
                        .scan_materialization
                        .as_ref()
                        .ok_or_else(|| invalid("MV source has no executable read selector"))?
                        .selector,
                )
                .map_err(|error| connector(error, "freeze MV source data version"))?,
        };
        if fact.catalog_instance != metadata.identity.catalog_name
            || fact.object_id != *schema.object_id()
            || revision.object_identity().value() != fact.object_id.as_bytes()
            || fact.paths.len() != request.len()
        {
            return Err(invalid(
                "MV source facts differ from the original query binding",
            ));
        }
        let observed_snapshot = match fact.endpoint_visibility {
            MvSourceEndpointVisibility::NoSnapshot => None,
            MvSourceEndpointVisibility::Unproven { snapshot_id } => Some(snapshot_id),
        };
        if revision.canonical_read_point()
            != Some(ConnectorCanonicalReadPoint::Snapshot(observed_snapshot))
        {
            return Err(invalid(
                "MV connector row visibility does not describe the original source snapshot",
            ));
        }
        let format =
            DataVersionFormat::from_issued_fact(revision.data_version()).map_err(codec_failure)?;
        let (object_id, _) = persist_exact_connector_revision(&revision)
            .map_err(|error| connector(error, "persist exact MV source revision"))?;
        relations.push(
            bind_relation_fields(
                relation,
                &schema,
                Bytes::copy_from_slice(object_id.as_bytes()),
            )
            .map_err(invalid)?,
        );
        if fact.object_kind == MvSourceObjectKind::MaterializedView {
            return Err(invalid(
                "MV definition requires the public view and its expanded definition",
            ));
        }
        let mut paths = fact
            .paths
            .into_iter()
            .zip(request)
            .zip(requested_paths)
            .map(|((path, sql_path), requested)| {
                if path.fields.len() != sql_path.fields.len() {
                    return Err(invalid(
                        "MV connector paths do not cover the analyzed field coordinates",
                    ));
                }
                let nodes = path
                    .fields
                    .into_iter()
                    .zip(sql_path.fields)
                    .map(|(node, sql_field)| {
                        Ok(BoundSourceNode {
                            field_id: FieldIdentity::try_new(node.connector_field_id.to_vec())
                                .map_err(|e| invalid(e.to_string()))?,
                            name_at_binding: sql_field.name,
                            required: node.required,
                            kind: match node.kind {
                                MvSourceFieldKind::Scalar => SourceNodeKind::Scalar,
                                MvSourceFieldKind::Struct => SourceNodeKind::Struct,
                                MvSourceFieldKind::List => SourceNodeKind::List,
                                MvSourceFieldKind::Map => SourceNodeKind::Map,
                            },
                        })
                    })
                    .collect::<Result<Vec<_>, MvApplicationError>>()?;
                let ids = nodes.iter().map(|node| node.field_id.clone()).collect();
                observed_paths.insert((occurrence_id, requested.clone()), ids);
                Ok(BoundSourcePath {
                    nodes,
                    leaf_type: path.leaf_type,
                    whole_subtree: path.whole_subtree,
                    read_declaration: Some(path.read_declaration.canonical_bytes().clone()),
                })
            })
            .collect::<Result<Vec<_>, MvApplicationError>>()?;
        paths.sort_by(|left, right| {
            left.nodes
                .iter()
                .map(|node| &node.field_id)
                .cmp(right.nodes.iter().map(|node| &node.field_id))
        });
        occurrences.push(BindingOccurrence {
            occurrence_id,
            catalog_at_binding: metadata.identity.catalog_name.as_str().to_owned(),
            namespace_at_binding: metadata.identity.namespace.to_string(),
            source_namespace: vec![metadata.identity.namespace.to_string()],
            relation_at_binding: metadata.identity.table.to_string(),
            qualifier_at_binding: relation.qualifier().to_owned(),
            selection: relation.choice().into(),
            view_path: relation
                .view_path()
                .iter()
                .map(|&index| {
                    u32::try_from(index).map_err(|_| invalid("MV dependency index exceeds u32"))
                })
                .collect::<Result<_, _>>()?,
            object_id,
            data_version: format,
            facts: SourceBindingFacts {
                occurrence: relation.canonical_bytes().into(),
                object: fact.object_fact.canonical_bytes().clone(),
                field_paths: fact.path_fact.canonical_bytes().clone(),
                field_types: fact.type_fact.canonical_bytes().clone(),
                read_declarations: fact.read_declarations_fact.canonical_bytes().clone(),
            },
            paths,
            complete_name_mapping: fact
                .complete_name_mapping
                .as_ref()
                .map(|mapping| mapping.canonical_bytes().clone()),
            endpoint_visibility: Some(SourceEndpointVisibility::Unproven),
        });
        let identity = format!(
            "{}.{}.{}",
            metadata.identity.catalog_name.as_str(),
            metadata.identity.namespace,
            metadata.identity.table
        );
        if let std::collections::btree_map::Entry::Vacant(entry) = schemas.entry(identity) {
            let observation = storage::source_schema_from_spi(schema, &context)
                .map_err(|error| connector(error, "project MV base schema"))?;
            // Every definition, including a full-only rebind, crosses this
            // boundary. Policy-only dependencies use ordinary SQL revisions.
            crate::domain::refresh::target_apply::ensure_base_source_contract(
                &observation,
                entry.key(),
            )
            .map_err(MvApplicationError::from_compile)?;
            entry.insert(observation);
        }
        if revisions.insert(occurrence_id, revision).is_some() {
            return Err(invalid("MV analysis repeats a source occurrence identity"));
        }
    }
    let outputs = build_binding_outputs(sql_facts, &relations).map_err(invalid)?;
    let mut direct_output_sources = BTreeMap::new();
    for (sql, output) in sql_facts.outputs().iter().zip(&outputs) {
        if let (Some(direct), [connector]) = (sql.direct_source(), output.source_fields.as_slice())
        {
            if direct.occurrence_id().get() != connector.occurrence_id {
                return Err(invalid(
                    "MV direct field belongs to another source occurrence",
                ));
            }
            direct_output_sources.insert(output.identity(), connector.clone());
        }
    }
    let replacement_output_sources = sql_facts
        .partition_replacement_sources()
        .map(|branches| {
            branches
                .iter()
                .map(|(occurrence, direct)| {
                    let occurrence = occurrence.get();
                    let fields = direct
                        .iter()
                        .zip(&outputs)
                        .filter(|(is_direct, _)| **is_direct)
                        .map(|(_, output)| {
                            let mut connectors = output
                                .source_fields
                                .iter()
                                .filter(|field| field.occurrence_id == occurrence);
                            match (connectors.next(), connectors.next()) {
                                (Some(field), None) => Ok((output.identity(), field.clone())),
                                _ => Err(invalid(
                                    "MV replacement output lacks one exact source field",
                                )),
                            }
                        })
                        .collect::<Result<_, _>>()?;
                    Ok((occurrence, fields))
                })
                .collect::<Result<_, _>>()
        })
        .transpose()?;
    let mut view = bind_field_uses(
        view_input.target,
        sql_facts.field_uses(),
        &observed_paths,
        &context,
    )?;
    use crate::persistence::codec::{UnknownSource, UnknownSourceKind};
    use novarocks_sql::planning::mv::SqlMvUnknownSourceKind as SqlKind;
    view.unknown_sources.extend(
        occurrences
            .iter()
            .filter(|source| source.catalog_at_binding != view_input.catalog)
            .map(|source| UnknownSource {
                occurrence_id: source.occurrence_id,
                kind: UnknownSourceKind::CrossCatalog,
            }),
    );
    view.unknown_sources.extend(
        sql_facts
            .unknown_sources()
            .iter()
            .map(|source| UnknownSource {
                occurrence_id: source.occurrence_id,
                kind: match source.kind {
                    SqlKind::System => UnknownSourceKind::System,
                    SqlKind::IcebergMetadata => UnknownSourceKind::IcebergMetadata,
                    SqlKind::TableChanges => UnknownSourceKind::TableChanges,
                },
            }),
    );
    view.unknown_sources
        .sort_unstable_by_key(|source| source.occurrence_id);
    view.policy_applied = false;
    Ok(MvObservedBinding {
        relations,
        document: BindingDocument {
            occurrences,
            outputs,
            dependencies,
            aggregate_state: None,
            view: Some(view),
        },
        revisions,
        direct_output_sources,
        replacement_output_sources,
        schemas,
    })
}

/// Only the policy expression's reads go into the private publication. The
/// protected row itself is already represented by its definition occurrence.
pub(crate) fn policy_sources(
    catalog: &str,
    policy: &novarocks_sql::compiler::SqlMvPolicyAnalysis,
    policy_storage: &[novarocks_sql::binding::SqlTableBindingId],
    bindings: &QueryTableBindingStore,
) -> Result<
    (
        Vec<crate::persistence::codec::keyed::PolicySource>,
        crate::persistence::codec::keyed::PolicyFreshness,
    ),
    MvApplicationError,
> {
    use crate::persistence::codec::keyed::PolicyFreshness;
    use crate::persistence::codec::keyed::PolicySource;
    let mut sources = std::collections::BTreeSet::new();
    use novarocks_sql::planning::mv::SqlMvUnknownSourceKind as SqlKind;
    let mut freshness = PolicyFreshness::COMPARABLE;
    if policy.unversioned {
        freshness |= PolicyFreshness::UNVERSIONED;
    }
    if policy.non_deterministic {
        freshness |= PolicyFreshness::NON_DETERMINISTIC;
    }
    for kind in &policy.unknown_sources {
        freshness |= match kind {
            SqlKind::System => PolicyFreshness::SYSTEM,
            SqlKind::IcebergMetadata => PolicyFreshness::ICEBERG_METADATA,
            SqlKind::TableChanges => PolicyFreshness::TABLE_CHANGES,
        };
    }
    for view in &policy.views {
        if view.identity().catalog != catalog {
            freshness |= PolicyFreshness::CROSS_CATALOG;
            continue;
        }
        if let Some((uuid, version_id)) = view.iceberg_version() {
            sources.insert(PolicySource::View {
                source: view_source_name(view.identity(), uuid),
                version_id,
            });
        } else {
            freshness |= PolicyFreshness::UNVERSIONED;
        }
    }
    let nested = bindings.mv.mv_nested_view_reads();
    // The logical report keeps leaves even when a policy subquery
    // consumes storage. Only actually selected policy views add that read.
    for id in policy_storage {
        let read = nested
            .get(id)
            .ok_or_else(|| invalid("Missing selected policy storage"))?;
        let table = &read.original_metadata.identity;
        if table.catalog_name.as_str() != catalog {
            freshness |= PolicyFreshness::CROSS_CATALOG;
            continue;
        }
        sources.insert(PolicySource::Storage {
            source: ConnectorMvSourceName {
                catalog: table.catalog_name.as_str().to_owned(),
                namespace: vec![table.namespace.to_string()],
                name: table.table.to_string(),
                uuid: crate::persistence::publication_facts::iceberg_source_uuid(
                    read.storage_object.as_bytes(),
                )
                .map_err(|e| invalid(e.to_string()))?,
            },
            snapshot_id: read
                .snapshot
                .ok_or_else(|| invalid("Policy storage has no snapshot"))?,
        });
    }
    for occurrence in &policy.occurrences {
        if matches!(
            occurrence.purpose,
            novarocks_sql::compiler::SqlMvReadPurpose::Definition
        ) {
            continue;
        }
        let Some(scan_use) = &occurrence.source else {
            continue;
        };
        let id = &scan_use.binding;
        let binding = bindings.binding(*id).map_err(invalid)?;
        let (Some(metadata), Some(scan)) =
            (&binding.source_metadata, &binding.scan_materialization)
        else {
            freshness |= PolicyFreshness::UNVERSIONED;
            continue;
        };
        if metadata.identity.catalog_name.as_str() != catalog {
            freshness |= PolicyFreshness::CROSS_CATALOG;
            continue;
        }
        let revision = match scan
            .planning_pin
            .binding()
            .metadata()
            .exact_semantic_revision(&metadata.table, scan.selector)
        {
            Ok(revision) => revision,
            Err(error)
                if error.kind() == novarocks_connector_types::ConnectorErrorKind::Unsupported =>
            {
                freshness |= PolicyFreshness::UNVERSIONED;
                continue;
            }
            Err(error) => return Err(connector(error, "observe policy input revision")),
        };
        let Some(ConnectorCanonicalReadPoint::Snapshot(snapshot_id)) =
            revision.canonical_read_point()
        else {
            freshness |= PolicyFreshness::UNVERSIONED;
            continue;
        };
        let Ok(uuid) = crate::persistence::publication_facts::iceberg_source_uuid(
            revision.object_identity().value(),
        ) else {
            freshness |= PolicyFreshness::UNVERSIONED;
            continue;
        };
        let source = ConnectorMvSourceName {
            catalog: metadata.identity.catalog_name.as_str().to_owned(),
            namespace: vec![metadata.identity.namespace.to_string()],
            name: metadata.identity.table.to_string(),
            uuid,
        };
        sources.insert(PolicySource::Table {
            source,
            snapshot_id,
            selection: ReadSelection::from(&scan_use.choice),
        });
    }
    Ok((sources.into_iter().collect(), freshness))
}

fn view_source_name(
    identity: &novarocks_catalog_types::naming::TableIdentity,
    uuid: [u8; 16],
) -> ConnectorMvSourceName {
    ConnectorMvSourceName {
        catalog: identity.catalog.clone(),
        namespace: vec![identity.namespace.clone()],
        name: identity.table.clone(),
        uuid: uuid::Uuid::from_bytes(uuid),
    }
}

fn invalid(message: impl Into<String>) -> crate::domain::application::MvApplicationError {
    crate::domain::application::MvApplicationError::new(
        crate::domain::application::MvApplicationErrorKind::InvalidRequest,
        message,
    )
}
fn connector(
    error: novarocks_connector_types::ConnectorError,
    context: impl std::fmt::Display,
) -> crate::domain::application::MvApplicationError {
    use crate::domain::application::{MvApplicationError, MvApplicationErrorKind};
    let message = format!("{context}: {error}");
    let kind = if error.kind() == novarocks_connector_types::ConnectorErrorKind::Unavailable {
        MvApplicationErrorKind::Unavailable
    } else {
        MvApplicationErrorKind::Engine
    };
    let original = MvApplicationError::from_connector(kind, error);
    MvApplicationError::new(kind, message)
        .with_original_failure(original.original_failure().unwrap().clone())
}
fn codec_failure(
    error: crate::persistence::codec::PersistenceCodecError,
) -> crate::domain::application::MvApplicationError {
    let message = error.to_string();
    invalid(message).with_original_failure(novarocks_failure_types::SharedFailureCause::new(error))
}

fn bind_relation_fields(
    relation: &SqlMvPersistenceRelationOccurrenceFacts,
    observed: &MvSourceSchemaObservation,
    connector_object_id: bytes::Bytes,
) -> Result<MvCreateRelationObservation, String> {
    let mut source_ordinals = std::collections::BTreeSet::new();
    let fields = relation
        .referenced_fields()
        .iter()
        .map(|reference| {
            if !source_ordinals.insert(reference.field_ordinal()) {
                return Err(
                    "CREATE source observation has a duplicate SQL field coordinate".to_string(),
                );
            }
            let ordinal = usize::try_from(reference.field_ordinal()).map_err(|_| {
                "CREATE source field ordinal exceeds platform address space".to_string()
            })?;
            let field = observed.fields().get(ordinal).ok_or_else(|| {
                format!(
                    "CREATE source observation is missing SQL field ordinal {}",
                    reference.field_ordinal()
                )
            })?;
            if !field.name().eq_ignore_ascii_case(reference.name()) {
                return Err(format!(
                    "CREATE source field ordinal {} resolves to a different field name",
                    reference.field_ordinal()
                ));
            }
            Ok(MvCreateSourceFieldObservation {
                field_ordinal: reference.field_ordinal(),
                field_name: field.name().to_string(),
                connector_field_id: field.connector_field_id().clone(),
                source_type: field.source_type().clone(),
                nullable: field.nullable(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(MvCreateRelationObservation {
        occurrence_id: relation.occurrence_id().get(),
        connector_object_id,
        fields,
    })
}

fn validate_same_generation(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    observed: &MvSourceSchemaObservation,
) -> Result<(), String> {
    if observed.table() != &metadata.identity {
        return Err("CREATE source observation table does not match admitted metadata".to_string());
    }
    if metadata.version.as_ref() != Some(observed.schema_version()) {
        return Err(
            "CREATE source observation schema version does not match admitted metadata".to_string(),
        );
    }
    // Connector metadata freezes the read schema, which on a row-lineage table
    // appends synthetic columns such as `_file`, `_pos` and `_row_id`. Those
    // are query inputs, not declared fields, and the connector's source
    // observation reports only the declared ones.
    let declared = declared_metadata_fields(metadata)?;
    if declared.len() != observed.fields().len() {
        return Err(format!(
            "CREATE source observation reports {} fields but admitted metadata declares {}",
            observed.fields().len(),
            declared.len()
        ));
    }
    for (metadata_field, observed_field) in declared.iter().zip(observed.fields()) {
        if !metadata_field
            .name()
            .eq_ignore_ascii_case(observed_field.name())
            || metadata_field.is_nullable() != observed_field.nullable()
        {
            return Err(
                "CREATE source observation schema facts do not match admitted metadata".to_string(),
            );
        }
    }
    Ok(())
}

/// The declared columns of an admitted source, in schema order.
fn declared_metadata_fields(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
) -> Result<Vec<arrow::datatypes::FieldRef>, String> {
    let column_facts = metadata.planning_facts.column_facts();
    if !column_facts.is_empty() && column_facts.len() != metadata.schema().fields().len() {
        return Err(format!(
            "CREATE source planning facts cover {} columns but its read schema has {}",
            column_facts.len(),
            metadata.schema().fields().len()
        ));
    }
    Ok(metadata
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(ordinal, _)| {
            !column_facts.get(*ordinal).is_some_and(|fact| {
                fact.role() == novarocks_connector_types::ConnectorTableColumnRole::RowLineageSystem
            })
        })
        .map(|(_, field)| field.clone())
        .collect())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::validate_same_generation;
    use bytes::Bytes;
    use novarocks_connector_api::connector::{
        ConnectorRequestContext, MvObservedSourceField, MvSourceSchemaObservation,
    };
    use novarocks_connector_types::{CatalogName, ConnectorTableIdentity, ConnectorTableObjectId};

    fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(30),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("context")
    }

    #[test]
    fn generation_validation_rejects_misaligned_source_schema() {
        let identity = ConnectorTableIdentity {
            catalog_name: CatalogName::parse("ice").expect("instance"),
            namespace: Arc::from("db"),
            table: Arc::from("source"),
        };
        let metadata = novarocks_catalog::test_support::schema::declared_test_metadata(
            novarocks_connector_api::connector::ConnectorTableMetadataHeader {
                identity: identity.clone(),
                planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
                definition_facts: novarocks_connector_types::ConnectorTableDefinitionFacts::empty(),
                version: Some(Bytes::from_static(b"schema-1")),
                statistics_data_version: None,
                table: novarocks_connector_types::ConnectorTableHandle::try_new(
                    identity.catalog_name.clone(),
                    Bytes::from_static(b"provider-table"),
                )
                .expect("table handle"),
            },
            Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
            ])),
            vec![novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            )],
        );
        let observed = MvSourceSchemaObservation::try_new(
            identity,
            ConnectorTableObjectId::try_new(Bytes::from_static(b"object-1")).expect("object"),
            Bytes::from_static(b"schema-2"),
            novarocks_connector_api::connector::MvSourceFormatVersion::V3,
            Some(1),
            true,
            vec![
                MvObservedSourceField::try_new(
                    Bytes::from_static(b"field-1"),
                    "id".to_string(),
                    crate::persistence::test_support::fixture_type("long"),
                    false,
                )
                .expect("field"),
            ],
            &context(),
        )
        .expect("observation");
        assert!(
            validate_same_generation(&metadata, &observed)
                .expect_err("schema version mismatch")
                .contains("schema version")
        );
    }
}

#[cfg(test)]
mod original_codec_failure_tests {
    use super::*;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    #[test]
    fn actual_binding_document_decode_failure_keeps_its_codec_source_through_create() {
        let error = crate::persistence::codec::keyed::decode_binding(&[0xff]).unwrap_err();
        assert!(matches!(
            &error,
            crate::persistence::codec::PersistenceCodecError::ProtobufDecode(_)
                | crate::persistence::codec::PersistenceCodecError::MalformedWire(_)
        ));
        let expected = error.failure_fact();
        let application = codec_failure(error);
        let cause = application.original_failure().unwrap().clone();
        assert!(matches!(
            cause.downcast_ref::<crate::persistence::codec::PersistenceCodecError>(),
            Some(
                crate::persistence::codec::PersistenceCodecError::ProtobufDecode(_)
                    | crate::persistence::codec::PersistenceCodecError::MalformedWire(_)
            )
        ));
        let selected = crate::command::project_product_failure_for_test(application);
        assert_eq!(selected.failure_cause(), Some(&cause));
        assert_eq!(cause.failure_fact(), expected);
        assert_eq!(expected.class(), FailureClass::Data);
        assert!(selected.compile_control_error().is_none());
    }
}
