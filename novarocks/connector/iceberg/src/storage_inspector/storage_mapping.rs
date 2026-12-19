// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! MV storage evidence comes from the ordinary Iceberg field authors.

use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorPreparedCreateDocumentTarget, ConnectorRequestContext,
    ConnectorTableMetadata,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorSourceType, LocalConnectorBindingKey,
};
use novarocks_connector_types::{
    MvCurrentStorageMapping, MvObservedStorageMapping, MvStorageColumnDeclaration,
    MvStorageColumnRequest, MvStoragePushdownClass,
};
use novarocks_scalar_types::{CanonicalFactWriter, CharacterKind, ValueKind, ValueTypeRef};

use crate::iceberg::spec::{FormatVersion, NestedField, TableMetadata};
use crate::schema_mapping::{nominal_declaration::TableNominalDocument, typed_value};
use crate::typed_read::runtime::IcebergReadProjection;

use crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::frozen_snapshot_schema;
use crate::metadata::TableMetadataProjection;

use super::{
    IcebergStorageInspector, corrupt, decoded_table_generation, exact_schema_version,
    iceberg_object_id_from_uuid, invalid, project_source_type, reserve_bytes,
    retained_source_projection,
};

impl IcebergStorageInspector {
    pub fn map_prepared_storage(
        &self,
        target: &ConnectorPreparedCreateDocumentTarget,
        columns: &[MvStorageColumnRequest],
        context: ConnectorRequestContext,
    ) -> Result<Vec<MvObservedStorageMapping>, ConnectorError> {
        self.map_prepared_storage_fields(target.fields(), columns, &context)
    }

    pub fn map_reset_storage(
        &self,
        target: &novarocks_connector_api::connector::ConnectorPreparedMvStorageReset,
        columns: &[MvStorageColumnRequest],
        context: ConnectorRequestContext,
    ) -> Result<Vec<MvObservedStorageMapping>, ConnectorError> {
        self.map_prepared_storage_fields(target.fields(), columns, &context)
    }

    fn map_prepared_storage_fields(
        &self,
        fields: &[novarocks_connector_api::connector::ConnectorPreparedCreateFieldBinding],
        columns: &[MvStorageColumnRequest],
        context: &ConnectorRequestContext,
    ) -> Result<Vec<MvObservedStorageMapping>, ConnectorError> {
        columns
            .iter()
            .map(|column| {
                super::validate_context(context)?;
                let field = fields
                    .iter()
                    .find(|field| field.connector_field_id() == &column.field_id)
                    .ok_or_else(|| invalid("MV output has no exact prepared Iceberg field"))?;
                let storage = field.source_type();
                let declaration = field
                    .storage_declaration()
                    .ok_or_else(|| corrupt("prepared Iceberg field has no mapping declaration"))?;
                map_column(column, storage, field.nullable(), declaration)
            })
            .collect()
    }

    pub fn observe_current_storage_mapping(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        columns: &[MvStorageColumnRequest],
        context: ConnectorRequestContext,
    ) -> Result<MvCurrentStorageMapping, ConnectorError> {
        self.observe_storage_mapping(exact_lease, metadata, None, columns, context)
    }

    pub fn observe_snapshot_storage_mapping(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        snapshot: i64,
        columns: &[MvStorageColumnRequest],
        context: ConnectorRequestContext,
    ) -> Result<MvCurrentStorageMapping, ConnectorError> {
        self.observe_storage_mapping(exact_lease, metadata, Some(snapshot), columns, context)
    }

    fn observe_storage_mapping(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        snapshot: Option<i64>,
        columns: &[MvStorageColumnRequest],
        context: ConnectorRequestContext,
    ) -> Result<MvCurrentStorageMapping, ConnectorError> {
        let (table, location) = decoded_table_generation(exact_lease, metadata, &context)?;
        let location = location
            .as_deref()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                corrupt("current MV storage mapping requires committed Iceberg metadata")
            })?;
        let schema = if let Some(snapshot) = snapshot {
            let owner = LocalConnectorBindingKey {
                catalog_name: exact_lease.binding().descriptor().catalog_name.clone(),
                incarnation: exact_lease.binding().incarnation(),
            };
            if !matches!(
                retained_source_projection(&table, metadata, &owner)?,
                TableMetadataProjection::SnapshotTo(selected) if selected == snapshot
            ) {
                return Err(invalid(
                    "MV storage mapping requires its original historical schema projection",
                ));
            }
            frozen_snapshot_schema(&table, snapshot, table.current_schema_id())?
        } else {
            table.current_schema().clone()
        };
        if metadata.version.as_ref() != Some(&exact_schema_version(schema.schema_id())) {
            return Err(corrupt(
                "MV mapping differs from the originally observed Iceberg schema",
            ));
        }
        crate::commit::validation::deny_unwritable_data_files(
            &schema,
            &format!(
                "{}.{}.{}",
                metadata.identity.catalog_name.as_str(),
                metadata.identity.namespace,
                metadata.identity.table
            ),
        )?;
        let declarations = TableNominalDocument::from_metadata_checked(&table, &|_| {
            super::validate_context(&context)
        })?;
        let mut bytes = 0;
        let columns = columns
            .iter()
            .map(|column| {
                super::validate_context(&context)?;
                let id = i32::from_be_bytes(
                    column
                        .field_id
                        .as_ref()
                        .try_into()
                        .map_err(|_| invalid("invalid Iceberg storage field identity"))?,
                );
                let field = schema
                    .as_struct()
                    .fields()
                    .iter()
                    .find(|field| field.id == id)
                    .ok_or_else(|| invalid("MV output has no current Iceberg storage field"))?;
                let storage = project_source_type(&field.field_type, &context, |n| {
                    reserve_bytes(&context, &mut bytes, n)
                })?;
                let declaration = declare_column(&table, field, &storage, &declarations, &context)?;
                map_column(column, &storage, !field.required, &declaration)
            })
            .collect::<Result<_, _>>()?;
        Ok(MvCurrentStorageMapping {
            target_object: iceberg_object_id_from_uuid(table.uuid().to_string())?,
            target_version: crate::document_storage::observation::committed_version_from_metadata(
                &table,
                Some(location),
            )?,
            columns,
        })
    }
}

pub(crate) fn declare_column(
    table: &TableMetadata,
    field: &NestedField,
    storage: &ConnectorSourceType,
    declarations: &TableNominalDocument,
    context: &ConnectorRequestContext,
) -> Result<MvStorageColumnDeclaration, ConnectorError> {
    let read_projection = IcebergReadProjection::for_state_owner(
        crate::document_storage::keyed::aggregate_state::read_storage_owner(table)?,
    );
    let (read_type, write_type) =
        crate::metadata::with_pure_schema_creation(context, |creation| {
            let integer = declarations.integers.get(&field.id).copied();
            let read = typed_value::from_field(
                field,
                !field.required,
                &declarations.nominals,
                integer,
                read_projection,
                creation,
            )
            .map_err(crate::metadata::metadata_creation_error)?;
            let write = typed_value::from_write_field(
                field,
                !field.required,
                &declarations.nominals,
                integer,
                creation,
            )
            .map_err(crate::metadata::metadata_creation_error)?;
            Ok((
                read.binding.value_type().clone(),
                write.binding.value_type().clone(),
            ))
        })?;
    Ok(storage_column_declaration(
        table, field, storage, read_type, write_type,
    ))
}

fn storage_column_declaration(
    table: &TableMetadata,
    field: &NestedField,
    storage: &ConnectorSourceType,
    read_type: ValueTypeRef,
    write_type: ValueTypeRef,
) -> MvStorageColumnDeclaration {
    let storage_format_version = match table.format_version() {
        FormatVersion::V1 => 1,
        FormatVersion::V2 => 2,
        FormatVersion::V3 => 3,
    };
    let mut connector_declaration =
        CanonicalFactWriter::new("novarocks.iceberg.mv.storage-column", 1);
    connector_declaration.bytes(&storage.canonical_bytes());
    connector_declaration.boolean(field.required);
    connector_declaration.value_type(&read_type);
    connector_declaration.value_type(&write_type);
    let connector_declaration = Bytes::from(connector_declaration.finish());
    MvStorageColumnDeclaration {
        read_type,
        write_type,
        connector_declaration,
        storage_format_version,
        encode_identity: Bytes::from_static(b"novarocks.iceberg.ordinary-value-write/v1"),
        decode_identity: Bytes::from_static(b"novarocks.iceberg.ordinary-value-read/v1"),
        content_contract: Bytes::from_static(b"novarocks.iceberg.mv.observable-value-content/v1"),
    }
}

fn map_column(
    column: &MvStorageColumnRequest,
    storage: &ConnectorSourceType,
    storage_nullable: bool,
    declaration: &MvStorageColumnDeclaration,
) -> Result<MvObservedStorageMapping, ConnectorError> {
    let logical = &column.logical_type;
    let read = &declaration.read_type;
    let write = &declaration.write_type;
    if !supports_values(logical, read) || !supports_values(logical, write) {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            format!(
                "Iceberg field cannot preserve the exact logical content of MV output {}",
                column.output_ordinal
            ),
        ));
    }
    let pushdown = match logical.kind() {
        ValueKind::List(_)
        | ValueKind::Struct(_)
        | ValueKind::Map { .. }
        | ValueKind::Nominal(_) => MvStoragePushdownClass::Opaque,
        ValueKind::BoundedCharacter(declaration)
            if declaration.kind() == CharacterKind::Varchar =>
        {
            MvStoragePushdownClass::OrderPreservingInjective
        }
        _ if logical.kind() == read.kind() && logical.kind() == write.kind() => {
            MvStoragePushdownClass::Identity
        }
        _ => MvStoragePushdownClass::Opaque,
    };
    Ok(MvObservedStorageMapping {
        output_ordinal: column.output_ordinal,
        field_id: column.field_id.clone(),
        logical_type: logical.clone(),
        storage_type: storage.clone(),
        storage_nullable,
        declaration: declaration.clone(),
        pushdown,
    })
}

fn supports_values(logical: &ValueTypeRef, physical: &ValueTypeRef) -> bool {
    if logical.nullable() && !physical.nullable() {
        return false;
    }
    match (logical.kind(), physical.kind()) {
        (ValueKind::List(logical), ValueKind::List(storage)) => supports_values(logical, storage),
        (ValueKind::Struct(logical), ValueKind::Struct(storage)) => {
            logical.len() == storage.len()
                && logical.iter().zip(storage).all(|(logical, storage)| {
                    logical.name() == storage.name()
                        && supports_values(logical.value_type(), storage.value_type())
                })
        }
        (
            ValueKind::Map { key, value },
            ValueKind::Map {
                key: storage_key,
                value: storage_value,
            },
        ) => supports_values(key, storage_key) && supports_values(value, storage_value),
        (ValueKind::BoundedCharacter(_), ValueKind::String) => true,
        (logical, storage) => logical == storage,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::spec::{PartitionSpec, Schema, SortOrder, TableMetadataBuilder};
    use arrow::datatypes::DataType;
    use novarocks_connector_types::{
        ConnectorColumnDefinition, ConnectorDataType, ConnectorStructField,
    };
    use novarocks_scalar_types::{
        CharacterType, FunctionValueType, ValueLogicalType, ValueTypeStorageLifetime,
    };
    use std::sync::Arc;

    fn table(version: FormatVersion) -> TableMetadata {
        use ConnectorDataType as Type;
        let columns: Vec<_> = [
            ("amount", Type::BigInt),
            ("text_value", Type::String),
            (
                "payload",
                Type::Map(
                    Box::new(Type::BigInt),
                    Box::new(Type::Struct(vec![ConnectorStructField {
                        name: "bits".into(),
                        data_type: Type::Bitmap,
                        nullable: true,
                    }])),
                ),
            ),
            ("text_list", Type::Array(Box::new(Type::String))),
        ]
        .into_iter()
        .map(|(name, data_type)| ConnectorColumnDefinition {
            name: name.into(),
            data_type,
            nullable: false,
            default: None,
        })
        .collect();
        let schema = Schema::builder()
            .with_fields(
                crate::catalog_control::type_mapping::schema_fields(&columns, version).unwrap(),
            )
            .build()
            .unwrap();
        let nominal = TableNominalDocument::from_columns(&schema, &columns).unwrap();
        let meta = crate::schema_mapping::nominal_declaration::PROPERTY;
        TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec().into_unbound(),
            SortOrder::unsorted_order(),
            "file:///mv-storage".into(),
            version,
            [(meta.to_string(), nominal.encode().unwrap())].into(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    fn mappings(
        table: &TableMetadata,
    ) -> Vec<(
        Arc<NestedField>,
        ConnectorSourceType,
        MvStorageColumnDeclaration,
    )> {
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(10),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            4096,
            65_536,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let nominal = TableNominalDocument::from_metadata(table).unwrap();
        table
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .map(|field| {
                let storage = project_source_type(&field.field_type, &context, |_| Ok(())).unwrap();
                let declaration =
                    declare_column(table, field, &storage, &nominal, &context).unwrap();
                (Arc::clone(field), storage, declaration)
            })
            .collect()
    }

    #[test]
    fn ordinary_iceberg_declarations_distinguish_opaque_shape_and_order_preserving_text() {
        let table = table(FormatVersion::V3);
        let fields = mappings(&table);
        let types = [
            fields[0].2.read_type.clone(),
            ValueTypeRef::try_new(
                ValueKind::BoundedCharacter(
                    CharacterType::new(CharacterKind::Varchar, 12).unwrap(),
                ),
                false,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
            fields[2].2.read_type.clone(),
            fields[3].2.read_type.clone(),
        ];
        assert!(matches!(
            types[2].kind(),
            ValueKind::Map { value, .. } if matches!(
                value.kind(), ValueKind::Struct(fields) if matches!(
                    fields[0].value_type().kind(), ValueKind::Nominal(ValueLogicalType::Bitmap)
                )
            )
        ));
        for (i, ((field, storage, declaration), logical_type)) in
            fields.iter().zip(types).enumerate()
        {
            let request = MvStorageColumnRequest {
                output_ordinal: i as u32,
                field_id: Bytes::copy_from_slice(&field.id.to_be_bytes()),
                logical_type,
            };
            let mapped = map_column(&request, storage, !field.required, declaration).unwrap();
            assert_eq!(
                mapped.pushdown,
                [
                    MvStoragePushdownClass::Identity,
                    MvStoragePushdownClass::OrderPreservingInjective,
                    MvStoragePushdownClass::Opaque,
                    MvStoragePushdownClass::Opaque,
                ][i]
            );
            assert_eq!(mapped.declaration.storage_format_version, 3);
        }
        let (field, storage, declaration) = &fields[0];
        let request = MvStorageColumnRequest {
            output_ordinal: 0,
            field_id: Bytes::copy_from_slice(&field.id.to_be_bytes()),
            logical_type: FunctionValueType::new(DataType::Int64, true)
                .value_type()
                .clone(),
        };
        assert_eq!(
            map_column(&request, storage, false, declaration)
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::Unsupported
        );
    }

    #[test]
    fn ordinary_byte_views_leave_connector_mapping_bytes_stable() {
        let table = table(FormatVersion::V3);
        let fields = mappings(&table);
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(10),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            4096,
            65_536,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let nominal = TableNominalDocument::from_metadata(&table).unwrap();
        let (field, source, actual) = &fields[1];
        let (offset, view) = crate::metadata::with_pure_schema_creation(&context, |creation| {
            let bind = |projection, creation: &mut _| {
                typed_value::from_field(
                    field,
                    !field.required,
                    &nominal.nominals,
                    None,
                    projection,
                    creation,
                )
                .map(|declared| declared.binding)
                .map_err(crate::metadata::metadata_creation_error)
            };
            Ok((
                bind(IcebergReadProjection::Storage, creation)?,
                bind(IcebergReadProjection::Sql, creation)?,
            ))
        })
        .unwrap();
        assert_eq!(offset.data_type(), &DataType::Utf8);
        assert_eq!(view.data_type(), &DataType::Utf8View);
        let old = storage_column_declaration(
            &table,
            field,
            source,
            offset.value_type().clone(),
            actual.write_type.clone(),
        );
        assert_eq!(&old, actual);
        let request = MvStorageColumnRequest {
            logical_type: view.value_type().clone(),
            output_ordinal: 1,
            field_id: Bytes::copy_from_slice(&field.id.to_be_bytes()),
        };
        let old_mapping = map_column(&request, source, !field.required, &old).unwrap();
        let view_mapping = map_column(&request, source, !field.required, actual).unwrap();
        assert_eq!(
            old_mapping.declaration.connector_declaration,
            view_mapping.declaration.connector_declaration
        );
        assert_eq!(old_mapping.pushdown, view_mapping.pushdown);
    }

    #[test]
    fn actual_string_storage_refuses_json_outputs_at_the_root_and_inside_an_array() {
        let fields = mappings(&table(FormatVersion::V3));
        let json = |nullable| {
            ValueTypeRef::try_new(
                ValueKind::Nominal(ValueLogicalType::Json),
                nullable,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap()
        };
        let nested = ValueTypeRef::try_new(
            ValueKind::List(json(true)),
            false,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        for (ordinal, logical_type) in [(1, json(false)), (3, nested)] {
            let (field, storage, declaration) = &fields[ordinal];
            let request = MvStorageColumnRequest {
                output_ordinal: ordinal as u32,
                field_id: Bytes::copy_from_slice(&field.id.to_be_bytes()),
                logical_type,
            };
            let error = map_column(&request, storage, !field.required, declaration).unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            assert_eq!(
                error.message(),
                format!(
                    "Iceberg field cannot preserve the exact logical content of MV output {ordinal}"
                )
            );
        }
        let (field, storage, declaration) = &fields[1];
        let request = MvStorageColumnRequest {
            output_ordinal: 1,
            field_id: Bytes::copy_from_slice(&field.id.to_be_bytes()),
            logical_type: declaration.read_type.clone(),
        };
        assert_eq!(
            map_column(&request, storage, !field.required, declaration)
                .unwrap()
                .pushdown,
            MvStoragePushdownClass::Identity
        );
    }

    #[test]
    fn storage_format_is_part_of_the_observed_mapping() {
        let earlier = mappings(&table(FormatVersion::V2));
        let later = mappings(&table(FormatVersion::V3));
        assert_eq!(earlier[0].1, later[0].1);
        assert_eq!(earlier[0].2.read_type, later[0].2.read_type);
        assert_ne!(earlier[0].2, later[0].2);
    }
}
