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

//! Canonical D/L schema validation against one exact provider observation.
//!
//! Opaque provider identities are compared byte-for-byte by their domain
//! types. This module never decodes them into connector-specific numeric IDs
//! and never reconstructs the retired `MvSchemaContract`.

use crate::mv::domain::refresh::schema_contract::{
    MvOccurrenceFieldRebind, validate_projection_target, validate_relation_occurrence_schema,
};
use crate::mv::domain::storage_observation::{
    MvSchemaValidationObservation, MvSourceSchemaObservation,
};
use novarocks_mv::persistence::codec::BindingOccurrence;
use novarocks_mv::persistence::keyed_documents::StoredKeyedMvProjection;
use novarocks_sql::compiler::SqlCompileError;

/// Validate one D source occurrence and the exact target generation.
pub(crate) fn validate_schema_contract(
    projection: &StoredKeyedMvProjection,
    occurrence: &BindingOccurrence,
    current_base: &MvSourceSchemaObservation,
    current_target: &MvSchemaValidationObservation,
) -> Result<Vec<MvOccurrenceFieldRebind>, SqlCompileError> {
    require_projection_occurrence(projection, occurrence)?;
    require_source_contract(projection, current_base)?;
    require_target_v3(current_target)?;
    validate_projection_target(projection, current_target)?;
    validate_relation_occurrence_schema(occurrence, current_base).map_err(Into::into)
}

/// Validate every ordered D occurrence used by a join or UNION definition.
/// Repeated physical objects remain separate occurrences.
pub(crate) fn validate_join_schema_contract(
    projection: &StoredKeyedMvProjection,
    bases: &[(&BindingOccurrence, &MvSourceSchemaObservation)],
    current_target: &MvSchemaValidationObservation,
) -> Result<Vec<MvOccurrenceFieldRebind>, SqlCompileError> {
    let occurrences = &projection.facts.binding().occurrences;
    if occurrences.len() != bases.len() {
        return Err(format!(
            "MV source observation count {} does not match D occurrence count {}",
            bases.len(),
            occurrences.len()
        )
        .into());
    }
    require_target_v3(current_target)?;
    validate_projection_target(projection, current_target)?;

    let mut renames = Vec::new();
    for (expected, (occurrence, observation)) in occurrences.iter().zip(bases) {
        if expected != *occurrence {
            return Err(format!(
                "MV source observations are not in D occurrence order at occurrence {}",
                expected.occurrence_id
            )
            .into());
        }
        require_source_contract(projection, observation)?;
        renames.extend(validate_relation_occurrence_schema(
            occurrence,
            observation,
        )?);
    }
    Ok(renames)
}

/// Validate that all branch bindings are materializable from the exact target
/// schema. `reconstruct_keyed_runtime_bindings`, reached through
/// `validate_projection_target`, checks the opaque field identity, type and
/// nullability of each branch field.
pub(crate) fn validate_branch_id_field(
    projection: &StoredKeyedMvProjection,
    current_target: &MvSchemaValidationObservation,
) -> Result<(), String> {
    if projection.facts.interpretation().branches.is_empty() {
        return Err("MV definition has no branch interpretation".to_string());
    }
    require_target_v3(current_target)?;
    let bindings = validate_projection_target(projection, current_target)?;
    if bindings.branches.len() != projection.facts.interpretation().branches.len() {
        return Err("MV target schema does not retain every branch binding".to_string());
    }
    Ok(())
}

fn require_projection_occurrence(
    projection: &StoredKeyedMvProjection,
    occurrence: &BindingOccurrence,
) -> Result<(), String> {
    if projection
        .facts
        .binding()
        .occurrences
        .iter()
        .any(|stored| stored == occurrence)
    {
        Ok(())
    } else {
        Err(format!(
            "source occurrence {} is not part of the canonical MV definition",
            occurrence.occurrence_id
        ))
    }
}

fn require_source_contract(
    projection: &StoredKeyedMvProjection,
    observation: &MvSourceSchemaObservation,
) -> Result<(), SqlCompileError> {
    let table = observation.table();
    crate::mv::domain::refresh::target_apply::ensure_base_source_contract(
        observation,
        &format!("{}.{}", table.namespace, table.table),
        projection.facts.interpretation().is_aggregate(),
    )
}

fn require_target_v3(observation: &MvSchemaValidationObservation) -> Result<(), String> {
    if !observation.is_format_v3() {
        return Err("MV target table is not Iceberg format v3".to_owned());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mv::domain::test_admission::KeyedProjectionFixture as ProjectionFixture;
    use bytes::Bytes;
    use novarocks_connector_api::connector::{
        ConnectorRequestContext, MvObservedSourceField,
        MvSchemaValidationObservation as SpiObservation, MvSourceFormatVersion,
    };
    use novarocks_connector_types::ConnectorCommittedVersion;
    use novarocks_connector_types::{ConnectorInstanceId, ConnectorTableIdentity};
    use novarocks_mv::persistence::codec::PhysicalFieldLogicalIdentity;
    use novarocks_mv::product::MvTarget;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            4096,
            64 * 1024,
        )
        .unwrap()
    }

    fn projection() -> StoredKeyedMvProjection {
        StoredKeyedMvProjection {
            mv_id: 1,
            facts: ProjectionFixture::new(
                MvTarget::from_parts(Some("ice"), "sales", "mv"),
                Some(11),
            )
            .build()
            .unwrap(),
        }
    }

    fn convert(observation: SpiObservation) -> MvSchemaValidationObservation {
        let context = context();
        crate::mv::domain::storage_observation::schema_validation_from_spi(observation, &context)
            .unwrap()
    }

    fn source_observation(
        occurrence: &BindingOccurrence,
        rename_amount: bool,
    ) -> MvSourceSchemaObservation {
        source_observation_with_lineage(occurrence, rename_amount, MvSourceFormatVersion::V3, true)
    }
    fn source_observation_with_lineage(
        occurrence: &BindingOccurrence,
        rename_amount: bool,
        format_version: MvSourceFormatVersion,
        selected_snapshot_has_row_range: bool,
    ) -> MvSourceSchemaObservation {
        let context = context();
        let fields = occurrence
            .paths
            .iter()
            .map(|path| {
                let [field] = path.nodes.as_slice() else {
                    panic!("fixture has a nested field");
                };
                MvObservedSourceField::try_new(
                    Bytes::copy_from_slice(field.field_id.as_bytes()),
                    if rename_amount && field.name_at_binding == "amount" {
                        "amount_now".to_string()
                    } else {
                        field.name_at_binding.clone()
                    },
                    path.leaf_type.clone(),
                    !field.required,
                )
                .unwrap()
            })
            .collect();
        crate::mv::domain::storage_observation::source_schema_from_spi(
            novarocks_connector_api::connector::MvSourceSchemaObservation::try_new(
                ConnectorTableIdentity {
                    instance_id: ConnectorInstanceId::parse(&occurrence.catalog_at_binding)
                        .unwrap(),
                    namespace: Arc::from(occurrence.namespace_at_binding.as_str()),
                    table: Arc::from(occurrence.relation_at_binding.as_str()),
                },
                novarocks_mv::persistence::exact_revision::restore_persisted_object(
                    &occurrence.object_id,
                )
                .unwrap(),
                Bytes::from_static(b"fixture-schema"),
                format_version,
                Some(1),
                selected_snapshot_has_row_range,
                fields,
                &context,
            )
            .unwrap(),
            &context,
        )
        .unwrap()
    }

    fn target_observation_with_metadata(
        projection: &StoredKeyedMvProjection,
        metadata_version: ConnectorCommittedVersion,
    ) -> MvSchemaValidationObservation {
        let context = context();
        let facts = &projection.facts;
        let mut seen = BTreeSet::new();
        let fields = facts
            .interpretation()
            .target
            .fields
            .iter()
            .filter(|field| seen.insert(field.target_field_id.clone()))
            .enumerate()
            .map(|(ordinal, field)| {
                let prefix = match &field.logical_identity {
                    PhysicalFieldLogicalIdentity::Output(_) => "output",
                    PhysicalFieldLogicalIdentity::State(_) => "state",
                    PhysicalFieldLogicalIdentity::ApplyKey(_) => "apply",
                    PhysicalFieldLogicalIdentity::Branch(_) => "branch",
                };
                (
                    ordinal as u32,
                    MvObservedSourceField::try_new(
                        Bytes::copy_from_slice(field.target_field_id.as_bytes()),
                        format!("{prefix}_{ordinal}"),
                        field.source_type.clone(),
                        field.nullable,
                    )
                    .unwrap(),
                )
            })
            .collect();
        convert(
            SpiObservation::try_new(
                facts.source_revision().target.clone(),
                facts.source_revision().target_object_id.clone(),
                metadata_version,
                Bytes::copy_from_slice(facts.interpretation().target.schema_version.as_bytes()),
                Bytes::copy_from_slice(
                    facts
                        .interpretation()
                        .target
                        .partition_spec_version
                        .as_bytes(),
                ),
                Bytes::copy_from_slice(facts.interpretation().target.sort_order_version.as_bytes()),
                true,
                fields,
                vec![],
                &context,
            )
            .unwrap(),
        )
    }

    fn target_observation(projection: &StoredKeyedMvProjection) -> MvSchemaValidationObservation {
        target_observation_with_metadata(projection, projection.facts.metadata_version().clone())
    }

    #[test]
    fn occurrence_validation_preserves_opaque_identity_and_reports_rename() {
        let projection = projection();
        let occurrence = &projection.facts.binding().occurrences[0];
        let renames = validate_schema_contract(
            &projection,
            occurrence,
            &source_observation(occurrence, true),
            &target_observation(&projection),
        )
        .unwrap();
        assert_eq!(renames.len(), 1);
        assert_eq!(renames[0].field_id.as_bytes(), &[2]);
        assert_eq!(renames[0].current_name, "amount_now");
    }

    #[test]
    fn exact_target_generation_drift_is_rejected() {
        let projection = projection();
        let occurrence = &projection.facts.binding().occurrences[0];
        let target = target_observation_with_metadata(
            &projection,
            ConnectorCommittedVersion::try_new(Bytes::from_static(b"other-generation"), Some(12))
                .unwrap(),
        );
        let error = validate_schema_contract(
            &projection,
            occurrence,
            &source_observation(occurrence, false),
            &target,
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("exact document generation"),
            "{error}"
        );
    }
    #[test]
    fn non_aggregate_sources_require_v2_or_v3_without_row_lineage() {
        let mut fixture =
            ProjectionFixture::new(MvTarget::from_parts(Some("ice"), "sales", "mv"), Some(11));
        fixture.interpretation.aggregates.clear();
        fixture.interpretation.state_slots.clear();
        fixture.interpretation.branches.clear();
        fixture.interpretation.apply_key = None;
        fixture.interpretation.target.fields.retain(|field| {
            matches!(
                field.logical_identity,
                PhysicalFieldLogicalIdentity::Output(_)
            )
        });
        fixture.mapping = novarocks_mv::persistence::test_support::fixture_mapping(
            &fixture.binding,
            &fixture.interpretation,
        );
        let projection = StoredKeyedMvProjection {
            mv_id: 1,
            facts: fixture.build().unwrap(),
        };
        assert!(!projection.facts.interpretation().is_aggregate());
        let occurrence = &projection.facts.binding().occurrences[0];
        let target = target_observation(&projection);
        for version in [MvSourceFormatVersion::V2, MvSourceFormatVersion::V3] {
            let source = source_observation_with_lineage(occurrence, false, version, false);
            validate_schema_contract(&projection, occurrence, &source, &target).unwrap();
        }
        let source =
            source_observation_with_lineage(occurrence, false, MvSourceFormatVersion::V1, false);
        let error =
            validate_schema_contract(&projection, occurrence, &source, &target).unwrap_err();
        assert!(
            error.to_string().contains("Iceberg format-version=2 or 3"),
            "{error}"
        );
    }

    #[test]
    fn aggregate_source_requires_v3_and_selected_snapshot_row_range() {
        let projection = projection();
        let occurrence = &projection.facts.binding().occurrences[0];
        for (format, lineage, expected) in [
            (MvSourceFormatVersion::V2, false, "Iceberg format-version=3"),
            (
                MvSourceFormatVersion::V3,
                false,
                "selected snapshot 1 has no row lineage",
            ),
        ] {
            let source = source_observation_with_lineage(occurrence, false, format, lineage);
            let error = crate::mv::domain::refresh::target_apply::ensure_base_source_contract(
                &source,
                "sales.orders",
                true,
            )
            .unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            let SqlCompileError::CompilationSource(source) = &error else {
                panic!("lineage admission must preserve its typed MV refusal");
            };
            use novarocks_failure_types::FailureProjection;
            assert_eq!(
                source.failure_fact().class(),
                novarocks_failure_types::FailureClass::Data
            );
            assert_eq!(
                source.failure_fact().reason().domain(),
                novarocks_failure_types::domain::METADATA.get()
            );
            assert_eq!(source.failure_fact().reason().code(), 920);
            let retained =
                crate::mv::domain::application::MvApplicationError::from_compile(error.clone());
            assert_eq!(
                retained.original_failure().unwrap().failure_fact(),
                source.failure_fact()
            );

            if format == MvSourceFormatVersion::V3 {
                assert!(error.to_string().contains("perform a v3 commit"), "{error}");
                assert!(error.to_string().contains("OPTIMIZE"), "{error}");
            }
        }
    }
}
