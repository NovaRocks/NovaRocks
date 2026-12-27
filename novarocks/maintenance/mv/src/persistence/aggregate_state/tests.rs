// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use arrow_schema::{DataType, Field};
use novarocks_connector_api::connector::{
    FullKeyedDocumentView, FullObservationToken, KeyedDocumentRoot, KeyedSnapshotObservation,
    SnapshotFileTotals, aggregate_state_table_name,
};
use novarocks_connector_types::ConnectorCommittedVersion;
use novarocks_connector_types::{
    ConnectorExactSemanticRevision, ConnectorName, IcebergSourcePrimitive, IcebergSourceType,
    IcebergSourceTypeNode,
};
use std::sync::Arc;

use super::*;
use crate::persistence::{
    codec::{
        PersistenceCodecError,
        keyed::{
            KeyedPublicationDocument, decode_binding, decode_publication_payload_with_state,
            encode_binding, encode_publication_payload,
        },
    },
    exact_revision::{
        persist_exact_connector_revision, restore_exact_query_revision, restore_persisted_object,
    },
    identity::{ObjectIdentity, PublicationIdentity},
    keyed_documents::{
        MV_DOCUMENT_OWNER, build_view_keyed_versions, keyed_publication_document_set,
        keyed_view_fixture, resolve_current_view_documents, resolve_historical_keyed_publication,
    },
    test_support::{
        MvDocumentFixture, aggregate_contract, fixture_public_view, fixture_refresh_state,
        fixture_type, prepare_fixture_view_binding,
    },
};

fn layout(row_count_field: i32) -> AggregateStateLayout {
    AggregateStateLayout {
        hash: AggregateStateHash::ExchangeV1,
        relation_id_field: 1,
        group_hash_field: 2,
        relations: vec![AggregateStateRelation {
            relation_id: 1,
            group_keys: Vec::new(),
            calls: Vec::new(),
            row_count_field,
        }],
    }
}

fn endpoints(binding: &BindingDocument, snapshot: Option<i64>) -> Vec<PublicationInput> {
    binding
        .occurrences
        .iter()
        .map(|occurrence| {
            let object = restore_persisted_object(&occurrence.object_id).unwrap();
            let revision = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                ConnectorName::parse("iceberg").unwrap(),
                &object,
                snapshot,
            )
            .unwrap();
            let (object_id, native_data_version) =
                persist_exact_connector_revision(&revision).unwrap();
            PublicationInput {
                relation_occurrence_id: occurrence.occurrence_id,
                object_id,
                native_data_version,
            }
        })
        .collect()
}

fn state_binding(
    revision: &ConnectorDocumentVersion,
    state: u8,
    owner: Uuid,
) -> AggregateStateBinding {
    AggregateStateBinding {
        table_name: aggregate_state_table_name(ConnectorMutationOperationId::from_bytes([1; 16])),
        table_uuid: Uuid::from_bytes([state; 16]),
        storage_uuid: owner,
        layout: Some(AggregateStateLayoutReference::from_version(revision).unwrap()),
    }
}

fn object(uuid: Uuid) -> ConnectorTableObjectId {
    ConnectorTableObjectId::try_new(Bytes::from(uuid.to_string())).unwrap()
}

#[test]
fn private_layout_freezes_its_wire_bytes_and_hash_representation() {
    let layout = layout(3);
    let encoded = encode_aggregate_state_layout(&layout).unwrap();
    assert_eq!(
        hex::encode(encoded.as_bytes()),
        "0801120e08011208cbf29ce4842223251801180220042a0408012006"
    );
    assert_eq!(
        decode_aggregate_state_layout(encoded.as_bytes()).unwrap(),
        layout
    );
    assert_eq!(
        layout.hash.empty_tuple().to_be_bytes(),
        0xcbf2_9ce4_8422_2325_u64.to_be_bytes()
    );
    assert_eq!(
        layout.hash.as_bigint(0xbae5_6b09_101e_acff).to_be_bytes(),
        [0xba, 0xe5, 0x6b, 0x09, 0x10, 0x1e, 0xac, 0xff]
    );

    let mut unknown = encoded.into_bytes();
    unknown[1] = 2;
    assert!(matches!(
        decode_aggregate_state_layout(&unknown),
        Err(PersistenceCodecError::UnknownFormatVersion { version: 2, .. })
    ));
    unknown[1] = 1;
    unknown[5] = 3;
    assert!(decode_aggregate_state_layout(&unknown).is_err());
}

#[test]
fn selected_type_and_component_order_contribute_to_layout_identity() {
    let map = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Int32, false),
                    Field::new("value", DataType::Float64, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    );
    assert_eq!(
        AggregateStateHash::for_grouping_keys(&[]).unwrap(),
        AggregateStateHash::ExchangeV1
    );
    assert_eq!(
        AggregateStateHash::for_grouping_keys(&[FunctionValueType::new(map, false)]).unwrap(),
        AggregateStateHash::ExchangeV2
    );
    let mut layout = layout(3);
    let component = |field_id| AggregateStateComponent {
        field: AggregateStateField {
            field_id,
            logical_type_identity: Bytes::from_static(b"bigint"),
            storage_type: fixture_type("bigint"),
            nullable: false,
        },
        encoding: AggregateStateEncoding::IcebergValueV1,
    };
    layout.relations[0].calls.push(AggregateStateCall {
        binding_signature: Bytes::from_static(b"bool-or-overload"),
        contract: aggregate_contract("bool_or"),
        maintenance_format: AggregateStateFormatIdentity::try_new("bool-counts-v1").unwrap(),
        components: vec![component(4), component(5)],
    });
    let version = build_aggregate_state_layout_version(&layout).unwrap();
    assert_eq!(
        AggregateStateLayoutReference::from_version(&version)
            .unwrap()
            .decode(&version)
            .unwrap(),
        layout
    );
    layout.relations[0].calls[0].components.swap(0, 1);
    assert_ne!(
        build_aggregate_state_layout_version(&layout)
            .unwrap()
            .identity(),
        version.identity()
    );
    layout.relations[0].calls[0].components[0].field.field_id = 2;
    assert!(build_aggregate_state_layout_version(&layout).is_err());
}

fn bound_sketch(arguments: &str, overload: &str, precision: u8) -> AggregateStateCall {
    use novarocks_aggregate_functions::AggregateFunctions;
    use novarocks_catalog_types::schema::{ColumnDef, SqlType};
    use novarocks_functions::{AggregateMaintenanceRole, testkit};
    use novarocks_scalar_types::DecimalOverflowPolicy;
    use novarocks_sql::{
        compiler::{
            CheckSubject, SqlCompileControl, SqlMvRefreshAnalysisContext, SqlPlannerTableSnapshot,
            analyze_mv_refresh_input,
        },
        planning::catalog::{PlannerMemoryCatalog, register_test_connector_read_table},
    };
    let mut tables = PlannerMemoryCatalog::default();
    tables.create_database("sales").unwrap();
    let columns = ["id", "amount"].map(|name| ColumnDef {
        name: name.into(),
        data_type: DataType::Int64,
        nullable: name == "amount",
        write_default: None,
        logical_type: None,
    });
    register_test_connector_read_table(&mut tables, "sales", "t", columns.into()).unwrap();
    let functions = testkit::installed_bundles(&[&AggregateFunctions]);
    let input = analyze_mv_refresh_input(SqlMvRefreshAnalysisContext {
        query: novarocks_sql_testkit::parse_query(&format!(
            "SELECT id, approx_distinct({arguments}) AS n FROM t GROUP BY id"
        )),
        current_database: "sales".into(),
        catalog: &SqlPlannerTableSnapshot::new(&tables),
        functions: functions.metadata(),
        sealed_functions: functions.clone(),
        constant_policy: novarocks_sql_testkit::sql_fixture_constant_policy(),
        control: SqlCompileControl::unbounded(),
        subject: CheckSubject::Statement,
    })
    .unwrap()
    .refresh_input;
    let sql = input.create_persistence_facts().unwrap();
    let [fact] = sql.aggregates() else {
        panic!("one selected aggregate")
    };
    let plan = input
        .aggregate_state_table_layout(DecimalOverflowPolicy::ReportError)
        .unwrap()
        .unwrap();
    let [call] = plan.relations[0].calls.as_slice() else {
        panic!("one maintenance call")
    };
    assert_eq!(fact.function_identity(), "approx_distinct");
    assert_eq!(
        fact.overload_id().as_str(),
        format!("builtin.aggregate/approx_distinct/{overload}")
    );
    assert_eq!(fact.result_type().data_type(), &DataType::Int64);
    assert!(!fact.canonical_bytes().is_empty());
    assert_eq!(call.binding_signature, fact.canonical_bytes());
    assert_eq!(&call.ordinary, fact.semantic_contract());
    assert_eq!(call.contract.ordinary(), &call.ordinary);
    assert_eq!(
        call.ordinary.state_format.as_str(),
        "novarocks/approx_distinct/hll-xxhash64-parameterized-v2"
    );
    assert_eq!(
        call.contract.format().as_str(),
        "novarocks/mv/approx-distinct-sketch-v1"
    );
    let [component] = call.contract.components() else {
        panic!("one sketch component")
    };
    assert_eq!(component.role, AggregateMaintenanceRole::Sketch);
    assert_eq!(
        component.encoding,
        AggregateStateEncoding::Sketch {
            precision,
            hash_identity: "trino-xxhash64-type-recipe-v2"
        }
    );
    let [ordinal] = call.columns.as_slice() else {
        panic!("one state column")
    };
    let column = &plan.state_columns[*ordinal];
    assert_eq!(
        component.value_type,
        FunctionValueType::new(DataType::BinaryView, false)
    );
    assert_eq!(column.value_type, component.value_type);
    assert_eq!(column.ddl.data_type, SqlType::Binary);
    assert!(!column.ddl.nullable);
    let mut identity = Vec::new();
    novarocks_scalar_types::write_value_type_identity_observed(
        column.value_type.value_type(),
        |chunk| {
            identity.extend_from_slice(chunk);
            Ok::<(), std::convert::Infallible>(())
        },
    )
    .unwrap();
    AggregateStateCall {
        binding_signature: Bytes::copy_from_slice(fact.canonical_bytes()),
        contract: call.ordinary.clone(),
        maintenance_format: call.contract.format().clone(),
        components: vec![AggregateStateComponent {
            field: AggregateStateField {
                field_id: 5,
                logical_type_identity: identity.into(),
                storage_type: fixture_type("binary"),
                nullable: column.ddl.nullable,
            },
            encoding: component.encoding,
        }],
    }
}

#[test]
fn wide_sum_and_sketch_bind_their_durable_storage_and_format_parameters() {
    let wide_type = ConnectorSourceType::Iceberg(
        IcebergSourceType::try_new(vec![IcebergSourceTypeNode::Primitive(
            IcebergSourcePrimitive::Fixed(32),
        )])
        .unwrap(),
    );
    let mut layout = layout(3);
    layout.relations[0].calls.extend([
        AggregateStateCall {
            binding_signature: Bytes::from_static(b"bound-decimal-sum"),
            contract: aggregate_contract("sum"),
            maintenance_format: AggregateStateFormatIdentity::try_new("decimal-sum-v1").unwrap(),
            components: vec![AggregateStateComponent {
                field: AggregateStateField {
                    field_id: 4,
                    logical_type_identity: Bytes::from_static(b"decimal(76,2)"),
                    storage_type: wide_type,
                    nullable: false,
                },
                encoding: AggregateStateEncoding::WideSumI256V1 { scale: 2 },
            }],
        },
        bound_sketch("amount, DOUBLE '0.01'", "(any,f64)->i64", 14),
    ]);
    let encoded = encode_aggregate_state_layout(&layout).unwrap();
    assert_eq!(
        decode_aggregate_state_layout(encoded.as_bytes()).unwrap(),
        layout
    );
    let default = bound_sketch("amount", "(any)->i64", 11);
    let sketch = &layout.relations[0].calls[1];
    assert_ne!(default.binding_signature, sketch.binding_signature);
    assert_eq!(default.contract.state_format, sketch.contract.state_format);
    assert_eq!(default.maintenance_format, sketch.maintenance_format);
    let mut mismatch = layout.clone();
    mismatch.relations[0].calls[1].components[0].field.nullable = true;
    assert!(encode_aggregate_state_layout(&mismatch).is_err());
    for (precision, hash_identity) in [(14, "unrecognized"), (3, "trino-xxhash64-type-recipe-v2")] {
        let mut mismatch = layout.clone();
        mismatch.relations[0].calls[1].components[0].encoding = AggregateStateEncoding::Sketch {
            precision,
            hash_identity,
        };
        assert!(encode_aggregate_state_layout(&mismatch).is_err());
    }
    layout.relations[0].calls[1] = default;
    let default_encoded = encode_aggregate_state_layout(&layout).unwrap();
    assert_ne!(default_encoded.revision(), encoded.revision());
    assert_eq!(
        decode_aggregate_state_layout(default_encoded.as_bytes()).unwrap(),
        layout
    );
    let changed = &mut layout.relations[0].calls[0].components[0];
    changed.encoding = AggregateStateEncoding::WideSumI256V1 { scale: 3 };
    assert_ne!(
        encode_aggregate_state_layout(&layout).unwrap().revision(),
        default_encoded.revision()
    );
    layout.relations[0].calls[0].components[0]
        .field
        .storage_type = fixture_type("binary");
    assert!(encode_aggregate_state_layout(&layout).is_err());
}

#[test]
fn latest_and_history_keep_their_exact_layouts_and_endpoint_vectors() {
    let old_layout = build_aggregate_state_layout_version(&layout(3)).unwrap();
    let latest_layout = build_aggregate_state_layout_version(&layout(4)).unwrap();
    let old = AggregateStateLayoutReference::from_version(&old_layout).unwrap();
    let latest = AggregateStateLayoutReference::from_version(&latest_layout).unwrap();
    let f = MvDocumentFixture::aggregate();
    let (_, storage, _) = keyed_view_fixture(None, false);
    let public = fixture_public_view(&storage.table, &f.definition, &f.binding, &f.interpretation);
    let mut binding = f.binding;
    binding
        .occurrences
        .push(crate::persistence::test_support::relation(8, 11, "o2"));
    prepare_fixture_view_binding(&mut binding, &public).unwrap();
    binding.aggregate_state = Some(state_binding(&latest_layout, 2, Uuid::from_bytes([3; 16])));
    let record = AggregateStateRecord {
        generation: AggregateStateGeneration {
            reset_operation_id: None,
        },
        view_version_id: 4,
        operation: ConnectorMutationOperationId::from_bytes([5; 16]),
        update: AggregateStateUpdate::Complete,
        binding: DocumentIdentity::from_bytes([6; 32]),
        layout: old,
        from: None,
        to: endpoints(&binding, None),
    };
    let old_publication = build_aggregate_state_publication(&record, &old_layout).unwrap();
    let old_record = &old_publication.records[0];
    let decoded = decode_aggregate_state_record(old_record).unwrap();
    assert_eq!(decoded, record);
    assert_eq!(
        restore_exact_query_revision(&decoded.to[0].object_id, &decoded.to[0].native_data_version)
            .unwrap()
            .data_version()
            .value()
            .as_ref(),
        &[0]
    );
    binding.view.as_mut().unwrap().reset_operation_id = Some([12; 16]);
    let latest_record = AggregateStateRecord {
        generation: AggregateStateGeneration::from_binding(&binding).unwrap(),
        view_version_id: 5,
        layout: latest,
        from: Some(decoded.to),
        to: endpoints(&binding, Some(5)),
        update: AggregateStateUpdate::Complete,
        ..record
    };
    latest_record
        .validate_against_binding(latest_record.binding, &binding)
        .unwrap();
    assert!(
        latest_record
            .validate_against_binding(DocumentIdentity::from_bytes([7; 32]), &binding)
            .is_err()
    );
    let publication = build_aggregate_state_publication(&latest_record, &latest_layout).unwrap();
    let (_catalog, mut view, _) = keyed_view_fixture(Some(17), true);
    view.versions
        .extend([old_layout, latest_layout].map(|version| (version.identity(), version)));
    view.roots
        .extend(publication.roots.iter().map(|(name, identity)| {
            (
                name.clone(),
                KeyedDocumentRoot {
                    identity: *identity,
                    dangling: false,
                },
            )
        }));
    assert_eq!(
        decode_latest_aggregate_state(&view, &publication.records[0]).unwrap(),
        (latest_record.clone(), layout(4))
    );
    assert_eq!(
        resolve_aggregate_state_layout(&view, old).unwrap(),
        layout(3)
    );
    assert!(decode_latest_aggregate_state(&view, old_record).is_err());
    assert!(
        resolve_aggregate_state_layout(
            &view,
            AggregateStateLayoutReference {
                digest: old.digest,
                ..latest
            }
        )
        .is_err()
    );

    let original = &publication.records[0].payload;
    for end in 0..original.len() {
        assert!(decode_aggregate_state_payload(&original[..end]).is_err());
    }
    let mut unknown = original.to_vec();
    unknown[1] = 4;
    assert!(matches!(
        decode_aggregate_state_payload(&unknown),
        Err(PersistenceCodecError::UnknownFormatVersion { version: 4, .. })
    ));
    for reset_operation_id in [None, Some([12; 16])] {
        let view_record = AggregateStateRecord {
            generation: AggregateStateGeneration { reset_operation_id },
            view_version_id: 5,
            ..latest_record.clone()
        };
        let encoded = encode_aggregate_state_payload(&view_record).unwrap();
        assert_eq!(&encoded.as_bytes()[..2], &[0x08, 3]);
        assert_eq!(
            decode_aggregate_state_payload(encoded.as_bytes()).unwrap(),
            view_record
        );
        assert_eq!(
            view_record
                .validate_against_binding(view_record.binding, &binding)
                .is_ok(),
            reset_operation_id.is_some()
        );
    }
    let mut retired = original.to_vec();
    retired[1] = 1;
    assert!(matches!(
        decode_aggregate_state_payload(&retired),
        Err(PersistenceCodecError::UnknownFormatVersion { version: 1, .. })
    ));
    // Field 10 is the last field, with signed value 5 encoded as 10.
    let missing = original.strip_suffix(&[0x50, 10]).unwrap();
    assert!(matches!(
        decode_aggregate_state_payload(missing),
        Err(PersistenceCodecError::MissingField(
            "aggregate_state.view_version_id"
        ))
    ));
    let mut absent = latest_record.clone();
    absent.view_version_id = 0;
    assert!(encode_aggregate_state_payload(&absent).is_err());
    let mut incremental_record = AggregateStateRecord {
        update: AggregateStateUpdate::Incremental,
        ..latest_record
    };
    encode_aggregate_state_payload(&incremental_record).unwrap();
    incremental_record.from.as_mut().unwrap().swap(0, 1);
    assert!(encode_aggregate_state_payload(&incremental_record).is_err());
}

fn assert_current_keeps_layout(
    observed: crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
) {
    let binding = observed.versions.binding_document.clone();
    let projection =
        crate::persistence::keyed_documents::MvKeyedDocumentProjection::try_from_current(observed)
            .unwrap();
    assert_eq!(projection.binding(), &binding);
}

#[test]
fn cold_result_reads_root_history_and_current_with_own_state_identity_and_layout() {
    let (catalog, mut view, _) = keyed_view_fixture(None, false);
    let storage_uuid = Uuid::from_bytes([3; 16]);
    view.object_id = object(storage_uuid);
    let mut fixture = MvDocumentFixture::aggregate();
    fixture.interpretation.target.object_id =
        ObjectIdentity::try_new(view.object_id.as_bytes().to_vec()).unwrap();
    let public = fixture_public_view(
        &view.table,
        &fixture.definition,
        &fixture.binding,
        &fixture.interpretation,
    );
    let make = |layout, state| {
        let version = build_aggregate_state_layout_version(&layout).unwrap();
        let mut binding = fixture.binding.clone();
        binding.aggregate_state = Some(state_binding(&version, state, storage_uuid));
        prepare_fixture_view_binding(&mut binding, &public).unwrap();
        build_view_keyed_versions(
            &fixture.interpretation,
            binding,
            fixture.mapping.clone(),
            Some(version),
        )
        .unwrap()
    };
    let old_versions = make(layout(3), 1);
    let new_versions = make(layout(4), 2);
    let old_binding = old_versions
        .binding_document
        .aggregate_state
        .as_ref()
        .unwrap();
    let new_binding = new_versions
        .binding_document
        .aggregate_state
        .as_ref()
        .unwrap();
    let table = old_binding.state_table(&view.table);
    assert_eq!(table, new_binding.state_table(&view.table));
    assert!(old_binding.matches_state_table(
        &view.table,
        &table,
        &object(old_binding.table_uuid),
        &view.object_id
    ));
    assert!(!old_binding.matches_state_table(
        &view.table,
        &table,
        &object(new_binding.table_uuid),
        &view.object_id
    ));

    let mv_root = |identity| {
        BTreeMap::from([(
            MV_DOCUMENT_OWNER.into(),
            KeyedDocumentRoot {
                identity,
                dangling: false,
            },
        )])
    };
    view.roots = mv_root(old_versions.binding.identity());
    view.versions = old_versions
        .versions()
        .into_iter()
        .map(|v| (v.identity(), v))
        .collect();
    let cold = resolve_current_view_documents(view.clone(), catalog.clone(), &public).unwrap();
    assert!(cold.is_never_published());
    assert_eq!(
        cold.root_aggregate_state_binding().unwrap(),
        Some(old_binding.clone())
    );
    assert_eq!(
        cold.versions.decode_aggregate_layout().unwrap(),
        Some(layout(3))
    );
    assert_current_keeps_layout(cold);

    let make_publication = |versions: &crate::persistence::keyed_documents::MvKeyedVersions,
                            state_snapshot| {
        let inputs = endpoints(&versions.binding_document, None);
        let state = fixture_refresh_state(
            &versions.binding_document,
            &inputs,
            public.version.version_id,
            42,
        );
        let publication = KeyedPublicationDocument {
            policy_sources: Vec::new(),
            policy_freshness: crate::persistence::codec::keyed::PolicyFreshness::COMPARABLE,
            refresh_state: Some(state.clone()),
            publication_prepared_at_ms: 42,
            publication_id: PublicationIdentity::try_new(vec![0x11; 16]).unwrap(),
            definition_revision: versions.definition_revision(),
            interpretation_revision: versions.interpretation_revision(),
            inputs,
            logical_result_rows: Some(0),
            state_snapshot,
        };
        (
            keyed_publication_document_set(versions, &publication)
                .unwrap()
                .records,
            state,
        )
    };
    let (old_records, old_refresh_state) = make_publication(&old_versions, Some(25));
    let mut repartitioned = fixture.interpretation.clone();
    repartitioned.target.partition_spec_version =
        crate::persistence::identity::PartitionSpecVersion::try_new(vec![99]).unwrap();
    let repartitioned_versions = old_versions.with_interpretation(&repartitioned).unwrap();
    assert_ne!(
        repartitioned_versions.interpretation_revision(),
        old_versions.interpretation_revision()
    );
    assert_ne!(
        repartitioned_versions.binding.identity(),
        old_versions.binding.identity()
    );
    assert_eq!(
        repartitioned_versions.binding_document,
        old_versions.binding_document
    );
    assert_eq!(
        repartitioned_versions.aggregate_layout,
        old_versions.aggregate_layout
    );
    let state_snapshot = 26;
    let (repartitioned_records, repartitioned_refresh_state) =
        make_publication(&repartitioned_versions, Some(state_snapshot));
    let repartitioned_publication = decode_publication_payload_with_state(
        &repartitioned_records[0].payload,
        repartitioned_versions.definition_revision(),
        repartitioned_versions.interpretation_revision(),
        &repartitioned_versions.binding_document,
        &repartitioned_refresh_state,
    )
    .unwrap();
    assert_eq!(
        repartitioned_publication.state_snapshot,
        Some(state_snapshot)
    );

    assert_eq!(
        hex::encode(&old_records[0].payload),
        "0811111111111111111111111111111111000000000000001900000000000000001800"
    );
    let binding_bytes = encode_binding(&old_versions.binding_document)
        .unwrap()
        .into_bytes();
    assert_eq!(&binding_bytes[..2], &[8, 7]);
    assert_eq!(
        decode_binding(&binding_bytes).unwrap(),
        old_versions.binding_document
    );
    let mut unknown = binding_bytes;
    unknown[1] = 8;
    assert!(matches!(
        decode_binding(&unknown),
        Err(PersistenceCodecError::UnknownFormatVersion { version: 8, .. })
    ));

    view.roots = mv_root(new_versions.binding.identity());
    view.versions.extend(
        new_versions
            .versions()
            .into_iter()
            .map(|v| (v.identity(), v)),
    );
    view.current_snapshot = Some(18);
    let (new_records, new_refresh_state) = make_publication(&new_versions, Some(26));
    view.current_records = new_records;
    view.current_refresh_state = Ok(Some(new_refresh_state));
    view.before_first_data_publication = false;
    view.current_snapshot_file_totals = SnapshotFileTotals {
        data_files: Some(0),
        delete_files: Some(0),
    };
    view.metadata_version =
        ConnectorCommittedVersion::try_new(Bytes::from_static(b"metadata-18"), Some(18)).unwrap();
    let cold = resolve_current_view_documents(view.clone(), catalog.clone(), &public).unwrap();
    assert_eq!(
        cold.servable_publication().unwrap().state_snapshot,
        Some(26)
    );
    assert_eq!(
        cold.root_aggregate_state_binding().unwrap(),
        Some(new_binding.clone())
    );
    assert_current_keeps_layout(cold);

    let mut dangling = view.clone();
    let root = dangling.roots.get_mut(MV_DOCUMENT_OWNER).unwrap();
    root.identity = DocumentIdentity::from_bytes([42; 32]);
    root.dangling = true;
    let observed = resolve_current_view_documents(dangling, catalog.clone(), &public).unwrap();
    assert_eq!(
        observed.servable_publication().unwrap().state_snapshot,
        Some(26)
    );
    assert!(matches!(
        observed.root_aggregate_state_binding(),
        Err(MvDocumentError::Contract(_))
    ));

    // Suspend maintenance with a new B. S still owns the same T, but the
    // current publication has no T snapshot. The old B below remains readable.
    let mut paused = new_versions.binding_document.clone();
    paused.aggregate_state.as_mut().unwrap().layout = None;
    assert!(
        build_view_keyed_versions(
            &fixture.interpretation,
            paused.clone(),
            fixture.mapping.clone(),
            new_versions.aggregate_layout.clone(),
        )
        .is_err()
    );
    let paused = build_view_keyed_versions(
        &fixture.interpretation,
        paused,
        fixture.mapping.clone(),
        None,
    )
    .unwrap();
    let (records, state) = make_publication(&paused, None);
    assert_eq!(records[0].payload.len(), 27);
    assert_eq!(records[0].payload[0], 7);
    assert!(
        decode_publication_payload_with_state(
            &records[0].payload,
            new_versions.definition_revision(),
            new_versions.interpretation_revision(),
            &new_versions.binding_document,
            &state,
        )
        .is_err()
    );
    assert!(
        decode_publication_payload_with_state(
            &view.current_records[0].payload,
            paused.definition_revision(),
            paused.interpretation_revision(),
            &paused.binding_document,
            &state,
        )
        .is_err()
    );
    view.roots = mv_root(paused.binding.identity());
    view.versions
        .extend(paused.versions().into_iter().map(|v| (v.identity(), v)));
    view.current_records = records;
    view.current_refresh_state = Ok(Some(state));
    let cold = resolve_current_view_documents(view.clone(), catalog.clone(), &public).unwrap();
    let mut expected = new_binding.clone();
    expected.layout = None;
    assert_eq!(cold.root_aggregate_state_binding().unwrap(), Some(expected));
    assert_eq!(cold.versions.decode_aggregate_layout().unwrap(), None);
    assert_eq!(cold.servable_publication().unwrap().state_snapshot, None);

    let token = FullObservationToken::try_new(
        view.owner.clone(),
        view.table.clone(),
        view.object_id.clone(),
        view.metadata_version.clone(),
        Bytes::from_static(b"fixture"),
    )
    .unwrap();
    let historic = resolve_historical_keyed_publication(
        &FullKeyedDocumentView {
            current: view,
            snapshots: vec![KeyedSnapshotObservation {
                snapshot_id: 17,
                parent: None,
                operation: novarocks_connector_api::connector::ConnectorSnapshotOperation::Append,
                refresh_state: Ok(Some(old_refresh_state)),
                refresh_state_digest: None,
                records: old_records,
                slot_storage_effect_digest: None,
                full_refresh_stage_witness: None,
                managed_repartition_effect: None,
            }],
            refs: BTreeMap::new(),
            diagnostics: Vec::new(),
            token,
        },
        17,
    )
    .unwrap();
    assert_eq!(historic.publication.state_snapshot, Some(25));
    assert_eq!(
        historic.versions.binding_document.aggregate_state.as_ref(),
        Some(old_binding)
    );
    assert_eq!(
        historic.versions.decode_aggregate_layout().unwrap(),
        Some(layout(3))
    );
    let bytes =
        encode_publication_payload(&historic.publication, &historic.versions.binding_document)
            .unwrap();
    assert_eq!(bytes.len(), 35);
    for end in 0..bytes.len() {
        assert!(
            decode_publication_payload_with_state(
                &bytes[..end],
                historic.publication.definition_revision,
                historic.publication.interpretation_revision,
                &historic.versions.binding_document,
                historic.publication.refresh_state.as_ref().unwrap(),
            )
            .is_err()
        );
    }
}

#[test]
fn endpoint_vectors_have_no_legacy_publication_count() {
    let version = build_aggregate_state_layout_version(&layout(3)).unwrap();
    let source = endpoints(&MvDocumentFixture::aggregate().binding, Some(17)).remove(0);
    let mut record = AggregateStateRecord {
        generation: AggregateStateGeneration {
            reset_operation_id: None,
        },
        view_version_id: 1,
        operation: ConnectorMutationOperationId::from_bytes([5; 16]),
        update: AggregateStateUpdate::Incremental,
        binding: DocumentIdentity::from_bytes([6; 32]),
        layout: AggregateStateLayoutReference::from_version(&version).unwrap(),
        from: Some(vec![]),
        to: vec![],
    };
    assert!(encode_aggregate_state_payload(&record).is_err());
    for size in [65_535, 65_536] {
        record.to = (1..=size)
            .map(|id| PublicationInput {
                relation_occurrence_id: id,
                ..source.clone()
            })
            .collect();
        record.from = Some(record.to.clone());
        let bytes = encode_aggregate_state_payload(&record).unwrap();
        assert_eq!(
            decode_aggregate_state_payload(bytes.as_bytes()).unwrap(),
            record
        );
    }
    record.to[0].relation_occurrence_id = 0;
    assert!(encode_aggregate_state_payload(&record).is_err());
    record.to[0].relation_occurrence_id = 2;
    record.from = Some(record.to.clone());
    assert!(encode_aggregate_state_payload(&record).is_err());
}
