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

use novarocks_spi::connector::{
    ConnectorInstanceId, ConnectorTableIdentity, ConnectorTableObjectId,
};
use std::sync::Arc;
/// Mutable keyed projection inputs for application tests; every build decodes an actual keyed Current view.
pub struct KeyedProjectionFixture {
    pub target: crate::product::MvTarget,
    pub object_id: ConnectorTableObjectId,
    pub definition: crate::persistence::codec::DefinitionDocument,
    pub binding: crate::persistence::codec::BindingDocument,
    pub mapping: crate::persistence::codec::StorageMappingDocument,
    pub interpretation: crate::persistence::codec::InterpretationDocument,
    pub configuration: crate::persistence::codec::ConfigurationDocument,
    pub publication: Option<crate::persistence::codec::keyed::KeyedPublicationDocument>,
    pub metadata_version: novarocks_spi::connector::ConnectorCommittedVersion,
    pub file_totals: novarocks_spi::connector::SnapshotFileTotals,
}
impl KeyedProjectionFixture {
    pub fn new(target: crate::product::MvTarget, snapshot: Option<i64>) -> Self {
        let f = crate::persistence::test_support::MvDocumentFixture::new();
        let (catalog, view) =
            crate::persistence::keyed_documents::keyed_view_fixture(snapshot, snapshot.is_some());
        let observed =
            crate::persistence::keyed_documents::decode_current_keyed_documents(view, catalog)
                .expect("keyed fixture");
        Self {
            target,
            object_id: f.object_id,
            definition: f.definition,
            binding: f.binding,
            mapping: f.mapping,
            interpretation: f.interpretation,
            configuration: f.configuration,
            file_totals: observed.view.current_snapshot_file_totals,
            publication: observed.publication,
            metadata_version: novarocks_spi::connector::ConnectorCommittedVersion::try_new(
                bytes::Bytes::from_static(b"fixture-metadata"),
                snapshot,
            )
            .expect("fixture metadata"),
        }
    }
    pub fn with_retraction_count(mut self) -> Self {
        self.interpretation = crate::persistence::test_support::MvDocumentFixture::new()
            .with_retraction_count()
            .interpretation;
        self
    }
    pub fn build(
        self,
    ) -> Result<crate::persistence::keyed_documents::MvKeyedDocumentProjection, String> {
        self.build_current(false)
    }

    pub fn build_view_backed(
        self,
    ) -> Result<crate::persistence::keyed_documents::MvKeyedDocumentProjection, String> {
        self.build_current(true)
    }

    fn build_current(
        mut self,
        view_backed: bool,
    ) -> Result<crate::persistence::keyed_documents::MvKeyedDocumentProjection, String> {
        use crate::persistence::{identity::ObjectIdentity, keyed_documents::*};
        self.definition = crate::persistence::codec::build_definition(
            self.definition.created_at_ms,
            self.definition.query.clone(),
        )
        .map_err(|e| e.to_string())?;
        self.interpretation.target.object_id =
            ObjectIdentity::try_new(self.object_id.as_bytes().to_vec())
                .map_err(|e| e.to_string())?;
        let snapshot = self.metadata_version.snapshot_id();
        let (_, mut view) = keyed_view_fixture(snapshot, false);
        view.table = ConnectorTableIdentity {
            instance_id: ConnectorInstanceId::parse(
                self.target
                    .catalog()
                    .ok_or("fixture target catalog missing")?,
            )
            .map_err(|e| e.to_string())?,
            namespace: Arc::from(self.target.namespace()),
            table: Arc::from(self.target.name()),
        };
        let public = if view_backed {
            let public = fixture_public_view(&view.table, &self.definition);
            prepare_fixture_view_binding(&mut self.binding, self.publication.as_ref(), &public)?;
            Some(public)
        } else {
            None
        };
        let versions = if view_backed {
            build_view_keyed_versions(&self.interpretation, self.binding, self.mapping, None)
        } else {
            build_keyed_versions(
                &self.definition,
                &self.interpretation,
                self.binding,
                self.mapping,
            )
        }
        .map_err(|error| error.to_string())?;
        let catalog = novarocks_spi::connector::CatalogHandle::new(
            view.table.instance_id.clone(),
            novarocks_spi::connector::CatalogVersion::from_bytes([1; 32]),
        );
        view.owner.instance_id = view.table.instance_id.clone();
        view.object_id = self.object_id;
        view.metadata_version = self.metadata_version;
        view.current_snapshot_file_totals = self.file_totals;
        view.versions = versions
            .versions()
            .into_iter()
            .map(|v| (v.identity(), v))
            .collect();
        view.roots.get_mut("novarocks.mv").unwrap().identity = versions.binding.identity();
        view.slots
            .get_mut(&configuration_slot_name().map_err(|e| e.to_string())?)
            .unwrap()
            .value = keyed_configuration_slot_change(&self.configuration)
            .map_err(|e| e.to_string())?
            .slots
            .into_values()
            .next()
            .unwrap();
        if let Some(p) = self.publication.as_mut() {
            p.definition_revision = versions.definition_revision();
            p.interpretation_revision = versions.interpretation_revision();
            view.current_records = keyed_publication_document_set(&versions, p)
                .map_err(|e| e.to_string())?
                .records;
        }
        let observed = match public {
            Some(public) => resolve_current_view_documents(view, catalog, &public),
            None => decode_current_keyed_documents(view, catalog),
        }
        .map_err(|error| error.to_string())?;
        MvKeyedDocumentProjection::try_from_current(observed)
    }
}

pub(crate) fn fixture_public_view(
    storage: &ConnectorTableIdentity,
    definition: &crate::persistence::codec::DefinitionDocument,
) -> novarocks_spi::connector::ConnectorCurrentView {
    use novarocks_spi::connector::{ConnectorIcebergViewVersion, ConnectorViewIdentity};
    use sha2::{Digest, Sha256};

    let identity = ConnectorViewIdentity {
        instance_id: storage.instance_id.clone(),
        namespace: storage.namespace.clone(),
        view: format!("v_{}", storage.table).into(),
    };
    let locator = format!(
        "{}.{}.{}",
        identity.instance_id.as_str(),
        identity.namespace,
        identity.view
    );
    let version = ConnectorIcebergViewVersion {
        uuid: Sha256::digest(locator.as_bytes())[..16].try_into().unwrap(),
        version_id: 1,
    };
    let digest = Sha256::digest(
        crate::persistence::codec::encode_definition(definition)
            .expect("fixture definition")
            .as_bytes(),
    )
    .into();
    fixture_view_with_observation(storage, definition, identity, version, digest)
}

fn fixture_view_with_observation(
    storage: &ConnectorTableIdentity,
    definition: &crate::persistence::codec::DefinitionDocument,
    identity: novarocks_spi::connector::ConnectorViewIdentity,
    version: novarocks_spi::connector::ConnectorIcebergViewVersion,
    definition_digest: [u8; 32],
) -> novarocks_spi::connector::ConnectorCurrentView {
    use novarocks_spi::connector::{
        ConnectorCurrentView, ConnectorObjectKind, ConnectorStorageTableIdentifier,
        ConnectorViewDefinition, ConnectorViewDialect, ConnectorViewMetadataValue,
    };

    ConnectorCurrentView {
        identity: identity.clone(),
        version,
        version_timestamp_ms: Some(i64::try_from(definition.created_at_ms).unwrap()),
        kind: ConnectorObjectKind::MaterializedView {
            storage_table: ConnectorStorageTableIdentifier {
                namespace: vec![storage.namespace.clone()].into(),
                name: storage.table.clone(),
                catalog: None,
            },
        },
        storage_catalog_present: false,
        definition_digest: Ok(definition_digest),
        metadata: Ok(ConnectorViewMetadataValue {
            identity,
            definition: ConnectorViewDefinition {
                dialect: ConnectorViewDialect::Trino,
                raw_sql: definition.query.effective_sql.clone().into(),
                default_catalog: Some(definition.query.resolution.default_catalog.clone().into()),
                default_namespace: definition.query.resolution.default_namespace.clone().into(),
                columns: Vec::new().into(),
            },
            version: "current view fixture".into(),
            iceberg_version: Some(version),
            comment: None,
            properties: Vec::new(),
        }),
    }
}

pub(crate) fn prepare_fixture_view_binding(
    binding: &mut crate::persistence::codec::BindingDocument,
    publication: Option<&crate::persistence::codec::keyed::KeyedPublicationDocument>,
    public: &novarocks_spi::connector::ConnectorCurrentView,
) -> Result<(), String> {
    use crate::persistence::codec::{
        BoundFieldUse, BoundSourceTreeNode, BoundUseLocation, SourceEndpointVisibility,
        ViewBindingFacts,
    };
    use crate::persistence::exact_revision::restore_exact_query_revision;
    use novarocks_spi::connector::ConnectorCanonicalReadPoint;

    let mut source_nodes = Vec::new();
    for occurrence in &mut binding.occurrences {
        let input = publication.and_then(|publication| {
            publication
                .inputs
                .iter()
                .find(|input| input.relation_occurrence_id == occurrence.occurrence_id)
        });
        occurrence.endpoint_visibility = Some(match input {
            Some(input) => {
                let exact =
                    restore_exact_query_revision(&input.object_id, &input.native_data_version)
                        .map_err(|error| error.to_string())?;
                match exact.canonical_read_point() {
                    Some(ConnectorCanonicalReadPoint::Snapshot(Some(snapshot_id))) => {
                        SourceEndpointVisibility::Unproven { snapshot_id }
                    }
                    Some(ConnectorCanonicalReadPoint::Snapshot(None)) => {
                        SourceEndpointVisibility::NoSnapshot
                    }
                    None => return Err("fixture lacks a canonical source snapshot".into()),
                }
            }
            None => SourceEndpointVisibility::NoSnapshot,
        });
        for path in &mut occurrence.paths {
            path.read_declaration
                .get_or_insert_with(|| bytes::Bytes::from_static(b"fixture field reading"));
            source_nodes.push(BoundSourceTreeNode::Field {
                occurrence_id: occurrence.occurrence_id,
                field_id_path: path
                    .nodes
                    .iter()
                    .map(|node| node.field_id.clone())
                    .collect(),
            });
        }
    }
    let root = u32::try_from(source_nodes.len()).map_err(|error| error.to_string())?;
    let source_node = match root {
        0 => {
            source_nodes.push(BoundSourceTreeNode::Empty);
            0
        }
        1 => 0,
        _ => {
            source_nodes.push(BoundSourceTreeNode::Arguments((0..root).collect()));
            root
        }
    };
    binding.view = Some(ViewBindingFacts {
        definition_digest: *public.definition_digest.as_ref().expect("fixture digest"),
        view_uuid: Some(public.version.uuid),
        reset_operation_id: None,
        uses: vec![BoundFieldUse {
            query_path: Vec::new(),
            location: BoundUseLocation::Output(0),
            source_node,
        }],
        source_nodes,
    });
    Ok(())
}
pub fn sample_keyed_projection(
    target: crate::product::MvTarget,
    snapshot: Option<i64>,
) -> crate::persistence::keyed_documents::MvKeyedDocumentProjection {
    KeyedProjectionFixture::new(target, snapshot)
        .build_view_backed()
        .expect("keyed projection")
}

/// Reconstruct the typed current facts for unit-only readiness sources. This
/// creates no management admission; those tests use their explicit test-only
/// admission helper separately.
pub fn observed_current_keyed(
    facts: &crate::persistence::keyed_documents::MvKeyedDocumentProjection,
    catalog: novarocks_spi::connector::CatalogHandle,
) -> crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments {
    use crate::persistence::keyed_documents::*;
    let source = facts.source_revision();
    let (_, mut view) = keyed_view_fixture(facts.metadata_version().snapshot_id(), false);
    view.owner.instance_id = source.target.instance_id.clone();
    view.table = source.target.clone();
    view.object_id = source.target_object_id.clone();
    view.metadata_version = facts.metadata_version().clone();
    view.current_snapshot_file_totals = facts.file_totals;
    view.before_first_data_publication = facts.never_published();
    view.versions = facts
        .versions()
        .versions()
        .into_iter()
        .map(|v| (v.identity(), v))
        .collect();
    view.roots.get_mut(MV_DOCUMENT_OWNER).unwrap().identity = facts
        .public_view()
        .map_or(facts.versions().binding.identity(), |public| {
            public.root_binding
        });
    view.slots
        .get_mut(&configuration_slot_name().unwrap())
        .unwrap()
        .value = keyed_configuration_slot_change(facts.configuration())
        .unwrap()
        .slots
        .into_values()
        .next()
        .unwrap();
    view.current_records = facts
        .publication()
        .map(|p| {
            keyed_publication_document_set(facts.versions(), p)
                .unwrap()
                .records
        })
        .unwrap_or_default();
    let observed = match facts.public_view() {
        Some(public) => {
            let current = fixture_view_with_observation(
                &view.table,
                facts.definition(),
                public.identity.clone(),
                public.version,
                public.definition_digest,
            );
            resolve_current_view_documents(view, catalog, &current)
        }
        None => resolve_current_keyed_documents(view, catalog),
    };
    observed.expect("typed keyed Current fixture")
}
