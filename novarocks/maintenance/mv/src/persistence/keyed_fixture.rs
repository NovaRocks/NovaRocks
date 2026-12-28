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

use novarocks_connector_types::{CatalogName, ConnectorTableIdentity, ConnectorTableObjectId};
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
    pub metadata_version: novarocks_connector_types::ConnectorCommittedVersion,
    pub file_totals: novarocks_connector_api::connector::SnapshotFileTotals,
}
impl KeyedProjectionFixture {
    pub fn new(target: crate::product::MvTarget, snapshot: Option<i64>) -> Self {
        let f = crate::persistence::test_support::MvDocumentFixture::new();
        let (catalog, view, public) =
            crate::persistence::keyed_documents::keyed_view_fixture(snapshot, snapshot.is_some());
        let observed = crate::persistence::keyed_documents::resolve_current_view_documents(
            view, catalog, &public,
        )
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
            metadata_version: novarocks_connector_types::ConnectorCommittedVersion::try_new(
                bytes::Bytes::from_static(b"fixture-metadata"),
                snapshot,
            )
            .expect("fixture metadata"),
        }
    }
    /// Two occurrences of one physical source for pin, dependency and paging tests.
    pub fn repeated(target: crate::product::MvTarget, snapshot: Option<i64>) -> Self {
        use crate::persistence::codec::SourceFieldReference;
        let mut fixture = Self::new(target, snapshot);
        fixture.definition.query.effective_sql =
            "SELECT o.amount FROM ice.sales.orders o UNION ALL SELECT o2.amount FROM ice.sales.orders o2".into();
        fixture.binding.occurrences =
            vec![super::relation(7, 11, "o"), super::relation(8, 11, "o2")];
        fixture.binding.outputs[0]
            .source_fields
            .push(SourceFieldReference {
                occurrence_id: 8,
                field_id: super::field_id(2),
            });
        if let Some(publication) = &mut fixture.publication {
            let mut second = publication.inputs[0].clone();
            second.relation_occurrence_id = 8;
            publication.inputs.push(second);
        }
        fixture
    }
    pub fn build(
        mut self,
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
        let (_, mut view, _) = keyed_view_fixture(snapshot, false);
        view.table = ConnectorTableIdentity {
            catalog_name: CatalogName::parse(
                self.target
                    .catalog()
                    .ok_or("fixture target catalog missing")?,
            )
            .map_err(|e| e.to_string())?,
            namespace: Arc::from(self.target.namespace()),
            table: Arc::from(self.target.name()),
        };
        let public = fixture_public_view(
            &view.table,
            &self.definition,
            &self.binding,
            &self.interpretation,
        );
        if self.binding.view.is_none() {
            prepare_fixture_view_binding(&mut self.binding, &public)?;
            self.binding.view.as_mut().unwrap().view_uuid = None;
        }
        let mut versions =
            build_view_keyed_versions(&self.interpretation, self.binding, self.mapping, None)
                .map_err(|error| error.to_string())?;
        if let Some(p) = &self.publication {
            versions = published_versions(&public, &self.interpretation, versions, &p.inputs)?;
        }
        let catalog = novarocks_connector_types::CatalogHandle::new(
            view.table.catalog_name.clone(),
            novarocks_connector_types::CatalogVersion::from_bytes([1; 32]),
        );
        view.owner.catalog_name = view.table.catalog_name.clone();
        view.object_id = self.object_id;
        view.metadata_version = self.metadata_version;
        view.current_snapshot_file_totals = self.file_totals;
        view.before_first_data_publication = self.publication.is_none();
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
            {
                p.refresh_state = Some(super::fixture_refresh_state(
                    &versions.binding_document,
                    &p.inputs,
                    public.version.version_id,
                    p.publication_prepared_at_ms,
                ));
                view.current_refresh_state = Ok(p.refresh_state.clone());
            }
            view.current_records = keyed_publication_document_set(&versions, p)
                .map_err(|e| e.to_string())?
                .records;
        }
        let observed = resolve_current_view_documents(view, catalog, &public)
            .map_err(|error| error.to_string())?;
        MvKeyedDocumentProjection::try_from_current(observed)
    }
}

pub(crate) fn published_versions(
    public: &novarocks_connector_types::ConnectorCurrentView,
    interpretation: &crate::persistence::codec::InterpretationDocument,
    versions: crate::persistence::keyed_documents::MvKeyedVersions,
    inputs: &[crate::persistence::codec::PublicationInput],
) -> Result<crate::persistence::keyed_documents::MvKeyedVersions, String> {
    let observation = crate::persistence::keyed_documents::MvPublicViewObservation {
        identity: public.identity.clone(),
        version: public.version,
        root_binding: versions.binding.identity(),
    };
    let inputs = super::fixture_inputs(&versions.binding_document, inputs);
    versions
        .for_view_publication(interpretation, &observation, &inputs)
        .map_err(|error| error.to_string())
}

pub fn fixture_public_view(
    storage: &ConnectorTableIdentity,
    definition: &crate::persistence::codec::DefinitionDocument,
    binding: &crate::persistence::codec::BindingDocument,
    interpretation: &crate::persistence::codec::InterpretationDocument,
) -> novarocks_connector_types::ConnectorCurrentView {
    use novarocks_connector_types::{ConnectorIcebergViewVersion, ConnectorViewIdentity};
    use sha2::{Digest, Sha256};

    let identity = ConnectorViewIdentity {
        catalog_name: storage.catalog_name.clone(),
        namespace: storage.namespace.clone(),
        view: format!("v_{}", storage.table).into(),
    };
    let locator = format!(
        "{}.{}.{}",
        identity.catalog_name.as_str(),
        identity.namespace,
        identity.view
    );
    let version = ConnectorIcebergViewVersion {
        uuid: Sha256::digest(locator.as_bytes())[..16].try_into().unwrap(),
        version_id: 1,
    };
    fixture_view_with_observation(
        storage,
        definition,
        binding,
        interpretation,
        identity,
        version,
    )
}

fn fixture_view_with_observation(
    storage: &ConnectorTableIdentity,
    definition: &crate::persistence::codec::DefinitionDocument,
    binding: &crate::persistence::codec::BindingDocument,
    interpretation: &crate::persistence::codec::InterpretationDocument,
    identity: novarocks_connector_types::ConnectorViewIdentity,
    version: novarocks_connector_types::ConnectorIcebergViewVersion,
) -> novarocks_connector_types::ConnectorCurrentView {
    use novarocks_connector_types::{
        ConnectorCurrentView, ConnectorObjectKind, ConnectorStorageTableIdentifier,
        ConnectorViewDefinition, ConnectorViewDialect, ConnectorViewMetadataValue,
    };

    // L is canonicalized by output identity. V preserves the original SQL order.
    let outputs = interpretation
        .outputs
        .iter()
        .map(|field| (field.output_id.clone(), field))
        .collect::<std::collections::HashMap<_, _>>();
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
        creation_operation: None,
        metadata_location: None,
        storage_catalog_present: false,
        metadata: Ok(ConnectorViewMetadataValue {
            execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
            identity,
            definition: ConnectorViewDefinition {
                dialect: ConnectorViewDialect::Trino,
                raw_sql: definition.query.effective_sql.clone().into(),
                default_catalog: Some(definition.query.resolution.default_catalog.clone().into()),
                default_namespace: definition.query.resolution.default_namespace.clone().into(),
                columns: binding
                    .outputs
                    .iter()
                    .map(|output| {
                        use novarocks_connector_types::{
                            ConnectorSourceType, IcebergSourcePrimitive as Primitive,
                            IcebergSourceTypeNode,
                        };
                        let field = outputs[&output.identity()];
                        let ConnectorSourceType::Iceberg(ty) = &field.source_type;
                        let ty = match ty.nodes() {
                            [IcebergSourceTypeNode::Primitive(Primitive::Long)] => "Int64",
                            [IcebergSourceTypeNode::Primitive(Primitive::Int)] => "Int32",
                            [IcebergSourceTypeNode::Primitive(Primitive::Double)] => "Float64",
                            [
                                IcebergSourceTypeNode::Primitive(Primitive::Decimal {
                                    precision: 18,
                                    scale: 2,
                                }),
                            ] => "Decimal128(18, 2)",
                            [IcebergSourceTypeNode::Primitive(Primitive::String)] => "Utf8",
                            other => panic!("unsupported fixture output {other:?}"),
                        };
                        let nullable = field.nullable;
                        novarocks_connector_types::ConnectorViewColumn {
                            name: output.name.clone().into(),
                            value_type: novarocks_scalar_types::FunctionValueType::new(
                                ty.parse().expect("fixture Arrow type"),
                                nullable,
                            ),
                        }
                    })
                    .collect::<Vec<_>>()
                    .into(),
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
    public: &novarocks_connector_types::ConnectorCurrentView,
) -> Result<(), String> {
    use crate::persistence::codec::{
        BoundFieldUse, BoundSourceTreeNode, BoundUseLocation, SourceEndpointVisibility,
        ViewBindingFacts,
    };
    let mut source_nodes = Vec::new();
    for occurrence in &mut binding.occurrences {
        occurrence.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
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
        unknown_sources: Vec::new(),
        policy_applied: false,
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
        .build()
        .expect("keyed projection")
}

/// Reconstruct the typed current facts for test sources. This
/// creates no management admission; those tests use their explicit test-only
/// admission helper separately.
pub fn observed_current_keyed(
    facts: &crate::persistence::keyed_documents::MvKeyedDocumentProjection,
    catalog: novarocks_connector_types::CatalogHandle,
) -> crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments {
    use crate::persistence::keyed_documents::*;
    let source = facts.source_revision();
    let (_, mut view, _) = keyed_view_fixture(facts.metadata_version().snapshot_id(), false);
    view.owner.catalog_name = source.target.catalog_name.clone();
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
    let public = facts.public_view();
    view.roots.get_mut(MV_DOCUMENT_OWNER).unwrap().identity = public.root_binding;
    view.slots
        .get_mut(&configuration_slot_name().unwrap())
        .unwrap()
        .value = keyed_configuration_slot_change(facts.configuration())
        .unwrap()
        .slots
        .into_values()
        .next()
        .unwrap();
    view.current_refresh_state = Ok(facts.publication().and_then(|p| p.refresh_state.clone()));
    view.current_records = facts
        .publication()
        .map(|p| {
            keyed_publication_document_set(facts.versions(), p)
                .unwrap()
                .records
        })
        .unwrap_or_default();
    let current = fixture_view_with_observation(
        &view.table,
        facts.definition(),
        &facts.versions().binding_document,
        facts.interpretation(),
        public.identity.clone(),
        public.version,
    );
    let observed = resolve_current_view_documents(view, catalog, &current);
    observed.expect("typed keyed Current fixture")
}
