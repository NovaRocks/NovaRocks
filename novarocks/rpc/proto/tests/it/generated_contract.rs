use prost::Message;
use prost_reflect::DescriptorPool;

use novarocks_proto::{
    FILE_DESCRIPTOR_SET, SCHEMA_LEDGER_VERSION, catalog, common, connector_common, novarocks, plan,
};

#[test]
fn generated_dtos_and_descriptor_match_the_schema_contract() {
    assert_eq!(SCHEMA_LEDGER_VERSION, 1);

    let _ = common::UniqueId::default();
    let _ = catalog::CatalogSet::default();
    let _ = connector_common::ConnectorEncodedPayload::default();
    let _ = plan::ExecutionTypeTable::default();
    let _ = novarocks::CreateTaskRequest::default();

    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    assert!(
        pool.get_message_by_name("novarocks.plan.PlanFragment")
            .is_none()
    );
    let service = pool
        .get_service_by_name("novarocks.WorkerService")
        .expect("worker RPC service");
    for (name, request, reply, server_stream) in [
        (
            "DeliverExchangeUnit",
            "novarocks.DeliverExchangeUnitRequest",
            "novarocks.DeliverExchangeUnitResponse",
            false,
        ),
        (
            "RegisterExchangeDemand",
            "novarocks.RegisterExchangeDemandRequest",
            "novarocks.RegisterExchangeDemandResponse",
            false,
        ),
        (
            "SubscribeExchangeGrants",
            "novarocks.SubscribeExchangeGrantsRequest",
            "novarocks.ExchangeGrantBatch",
            true,
        ),
        (
            "TransmitRuntimeFilterEnvelope",
            "novarocks.filter.RuntimeFilterEnvelope",
            "novarocks.filter.RuntimeFilterEnvelopeResponse",
            false,
        ),
        (
            "PruneCatalogs",
            "novarocks.catalog.PruneCatalogsRequest",
            "novarocks.catalog.PruneCatalogsResponse",
            false,
        ),
        (
            "Heartbeat",
            "novarocks.HeartbeatRequest",
            "novarocks.HeartbeatResponse",
            false,
        ),
        (
            "FetchCatalogManifestPage",
            "novarocks.FetchCatalogManifestPageRequest",
            "novarocks.FetchCatalogManifestPageResponse",
            false,
        ),
        (
            "GetMemoryInfo",
            "novarocks.GetMemoryInfoRequest",
            "novarocks.GetMemoryInfoResponse",
            false,
        ),
        (
            "ApplyTaskOperations",
            "novarocks.ApplyTaskOperationsRequest",
            "novarocks.ApplyTaskOperationsResponse",
            false,
        ),
        (
            "ApplyTaskControlOperations",
            "novarocks.ApplyTaskControlOperationsRequest",
            "novarocks.ApplyTaskOperationsResponse",
            false,
        ),
        (
            "SubscribeTaskStatus",
            "novarocks.SubscribeTaskStatusRequest",
            "novarocks.TaskStatusStreamEvent",
            true,
        ),
        (
            "FetchTaskDynamicFilters",
            "novarocks.FetchTaskDynamicFiltersRequest",
            "novarocks.FetchTaskDynamicFiltersResponse",
            false,
        ),
        (
            "GetFinalTaskInfo",
            "novarocks.GetFinalTaskInfoRequest",
            "novarocks.GetFinalTaskInfoResponse",
            false,
        ),
        (
            "GetFinalNodeExecutionInfo",
            "novarocks.GetFinalNodeExecutionInfoRequest",
            "novarocks.GetFinalNodeExecutionInfoResponse",
            false,
        ),
        (
            "FetchRootResult",
            "novarocks.FetchRootResultRequest",
            "novarocks.FetchRootResultResponse",
            false,
        ),
    ] {
        let method = service.methods().find(|m| m.name() == name).expect(name);
        assert_eq!(method.input().full_name(), request, "{name}");
        assert_eq!(method.output().full_name(), reply, "{name}");
        assert!(!method.is_client_streaming(), "{name}");
        assert_eq!(method.is_server_streaming(), server_stream, "{name}");
    }
}

#[test]
fn connector_common_envelope_has_an_exact_purpose_and_catalog_generation() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let header = pool
        .get_message_by_name("novarocks.connector_common.ConnectorEnvelopeHeader")
        .expect("connector envelope header descriptor");
    assert_eq!(header.fields().count(), 3);
    for (name, number) in [("connector_name", 1), ("catalog", 2), ("category", 3)] {
        assert_eq!(header.get_field_by_name(name).expect(name).number(), number);
    }
    assert!(header.reserved_ranges().any(|range| range.contains(&4)));
    assert!(header.reserved_names().any(|name| name == "codec_revision"));
    let payload = pool
        .get_message_by_name("novarocks.connector_common.ConnectorEncodedPayload")
        .expect("connector encoded payload descriptor");
    assert_eq!(payload.get_field_by_name("header").unwrap().number(), 1);
    assert_eq!(payload.get_field_by_name("payload").unwrap().number(), 2);
}

#[test]
fn connector_binding_uses_the_versioned_catalog_as_its_only_catalog_identity() {
    let pool = DescriptorPool::decode(FILE_DESCRIPTOR_SET).unwrap();
    let binding = pool
        .get_message_by_name("novarocks.physical_package_v2.ConnectorBindingDefinition")
        .unwrap();
    assert_eq!(binding.fields().count(), 3);
    for (name, number) in [("id", 1), ("connector_name", 2), ("catalog", 4)] {
        assert_eq!(binding.get_field_by_name(name).unwrap().number(), number);
    }
    assert!(binding.reserved_ranges().any(|range| range.contains(&3)));
    assert!(binding.reserved_names().any(|name| name == "instance_id"));
}

#[test]
fn fragment_package_keeps_its_plan_identity_and_reserves_the_retired_contract() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let fragment = pool
        .get_message_by_name("novarocks.physical_package_v2.FragmentPackage")
        .expect("fragment package descriptor");
    assert_eq!(
        fragment.get_field_by_name("plan_version").unwrap().number(),
        1
    );
    assert!(fragment.reserved_ranges().any(|range| range.contains(&2)));
    assert!(fragment.reserved_names().any(|name| name == "required"));
}

#[test]
fn write_relation_contracts_are_versioned_append_only_fields() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let column = pool
        .get_message_by_name("novarocks.arrow_type.ArrowPhysicalColumn")
        .expect("ArrowPhysicalColumn descriptor");
    assert_eq!(
        column
            .get_field_by_name("slot_id")
            .expect("slot_id")
            .number(),
        1
    );
    assert_eq!(
        column.get_field_by_name("field").expect("field").number(),
        2
    );
    assert_eq!(
        column
            .get_field_by_name("is_internal")
            .expect("is_internal")
            .number(),
        3
    );

    let field = pool
        .get_message_by_name("novarocks.arrow_type.ArrowPhysicalField")
        .expect("ArrowPhysicalField descriptor");
    for (name, number) in [
        ("name", 1),
        ("nullable", 2),
        ("type", 3),
        ("logical_type_id", 7),
    ] {
        assert_eq!(field.get_field_by_name(name).expect(name).number(), number);
    }

    assert!(
        field
            .get_field_by_name("logical_type_id")
            .unwrap()
            .supports_presence()
    );
    for (number, name) in [
        (4, "metadata"),
        (5, "dictionary_id"),
        (6, "dictionary_is_ordered"),
    ] {
        assert!(field.get_field_by_name(name).is_none());
        assert!(field.reserved_ranges().any(|range| range.contains(&number)));
        assert!(field.reserved_names().any(|reserved| reserved == name));
    }
    {
        let (message, number, name) = (
            "novarocks.arrow_type.ArrowPhysicalSchema",
            2,
            "schema_metadata",
        );
        let descriptor = pool.get_message_by_name(message).unwrap();
        assert!(descriptor.get_field_by_name(name).is_none());
        assert!(
            descriptor
                .reserved_ranges()
                .any(|range| range.contains(&number))
        );
        assert!(descriptor.reserved_names().any(|reserved| reserved == name));
    }
    let schema = pool
        .get_message_by_name("novarocks.arrow_type.ArrowPhysicalSchema")
        .unwrap();
    assert_eq!(
        schema.get_field_by_name("logical_types").unwrap().number(),
        3
    );

    let physical_type = pool
        .get_message_by_name("novarocks.arrow_type.ArrowPhysicalType")
        .expect("ArrowPhysicalType descriptor");
    let expected = [
        ("primitive", 1),
        ("timestamp", 2),
        ("time32", 3),
        ("time64", 4),
        ("duration", 5),
        ("interval", 6),
        ("fixed_size_binary", 7),
        ("decimal32", 8),
        ("decimal64", 9),
        ("decimal128", 10),
        ("decimal256", 11),
        ("list", 12),
        ("list_view", 13),
        ("fixed_size_list", 14),
        ("large_list", 15),
        ("large_list_view", 16),
        ("struct_type", 17),
        ("union_type", 18),
        ("dictionary", 19),
        ("map", 20),
        ("run_end_encoded", 21),
    ];
    for (name, number) in expected {
        assert_eq!(
            physical_type.get_field_by_name(name).expect(name).number(),
            number
        );
    }
}

/// The catalog contribution travels with a query context, and only there.
///
/// It used to be a `ParticipantManifest` field plus an asynchronous load state
/// reported on the control stream's first frame. Both went with the retired
/// fragment query lifecycle, so the load-state family is asserted absent
/// rather than left declared with no carrier: a `Loading` state nothing can
/// send is a second, unreachable catalog authority.
#[test]
fn the_catalog_contribution_is_carried_only_by_a_node_execution() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");

    for (message_name, field_number) in [
        ("novarocks.NodeExecutionCreationHeader", 9u32),
        ("novarocks.NodeExecutionCatalogDomain", 3),
    ] {
        let message = pool
            .get_message_by_name(message_name)
            .unwrap_or_else(|| panic!("{message_name} descriptor"));
        let assignment = message
            .get_field(field_number)
            .unwrap_or_else(|| panic!("{message_name} catalog contribution field"));
        assert_eq!(assignment.name(), "catalog_assignment");
        assert_eq!(
            assignment
                .kind()
                .as_message()
                .expect("NodeExecutionCatalogAssignment message")
                .full_name(),
            "novarocks.catalog.NodeExecutionCatalogAssignment"
        );
        assert!(message.reserved_ranges().any(|range| range.contains(&2)));
        assert!(message.reserved_names().any(|name| name == "catalog_set"));
    }

    let service = pool
        .get_service_by_name("novarocks.WorkerService")
        .expect("service descriptor");
    assert!(
        service
            .methods()
            .any(|method| method.name() == "PruneCatalogs"),
        "catalog pruning has one explicit best-effort control-plane RPC"
    );

    for retired in [
        "novarocks.catalog.CatalogLoadState",
        "novarocks.catalog.CatalogLoading",
        "novarocks.catalog.CatalogReady",
        "novarocks.catalog.CatalogLoadFailed",
    ] {
        assert!(
            pool.get_message_by_name(retired).is_none(),
            "retired asynchronous catalog load carrier {retired} must not return to the contract"
        );
    }
    assert!(
        pool.get_enum_by_name("novarocks.catalog.CatalogLoadFailureReason")
            .is_none(),
        "retired catalog load failure vocabulary must not return to the contract"
    );
}

#[test]
fn node_version_is_optional_on_the_wire_and_retired_identity_tags_are_reserved() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    for (message_name, retired_tag) in [
        ("novarocks.WorkerProcessDescriptor", 5),
        ("novarocks.NodeExecutionCreationHeader", 7),
    ] {
        let message = pool.get_message_by_name(message_name).unwrap();
        assert!(
            message
                .reserved_ranges()
                .any(|range| range.contains(&retired_tag))
        );
        assert!(
            message
                .reserved_names()
                .any(|name| name == "native_compatibility_id")
        );
    }
    let descriptor = pool
        .get_message_by_name("novarocks.WorkerProcessDescriptor")
        .unwrap();
    let version = descriptor.get_field_by_name("node_version").unwrap();
    assert_eq!(version.number(), 10);
    assert!(matches!(version.kind(), prost_reflect::Kind::String));
    assert!(version.supports_presence());

    // The retired fragment lifecycle answered a mismatch with its own
    // `QUERY_INIT_REJECTED_COMPATIBILITY_MISMATCH`. That vocabulary went with
    // the Init RPC.
    assert!(
        pool.get_enum_by_name("novarocks.QueryInitOutcome")
            .is_none(),
        "the retired Init outcome vocabulary must not return to the contract"
    );
}

#[test]
fn retired_query_option_fields_remain_reserved() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let query_options = pool
        .get_message_by_name("novarocks.QueryOptions")
        .expect("QueryOptions descriptor");
    for (field_number, field_name) in [
        (1, "batch_size"),
        (6, "connector_io_tasks_per_scan_operator"),
        (9, "allow_throw_exception"),
        (11, "enable_spill"),
        (12, "spill_options"),
    ] {
        assert!(
            query_options
                .reserved_ranges()
                .any(|range| range.contains(&field_number)),
            "QueryOptions field {field_number} must remain reserved"
        );
        assert!(
            query_options
                .reserved_names()
                .any(|name| name == field_name),
            "QueryOptions {field_name} name must remain reserved"
        );
    }
}

#[test]
fn runtime_filter_membership_contract_is_closed_and_legacy_fields_stay_reserved() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let membership = pool
        .get_message_by_name("novarocks.plan.RuntimeFilterMembershipContract")
        .expect("RuntimeFilterMembershipContract descriptor");

    for (field_number, field_name) in [(1, "canonical_schema"), (2, "schema_digest")] {
        assert!(
            membership
                .reserved_ranges()
                .any(|range| range.contains(&field_number)),
            "RuntimeFilterMembershipContract field {field_number} must remain reserved"
        );
        assert!(
            membership.reserved_names().any(|name| name == field_name),
            "RuntimeFilterMembershipContract {field_name} must remain reserved"
        );
        assert!(
            membership
                .fields()
                .all(|field| field.number() != field_number),
            "RuntimeFilterMembershipContract must not reuse tag {field_number}"
        );
        assert!(
            membership.fields().all(|field| field.name() != field_name),
            "RuntimeFilterMembershipContract must not reuse name {field_name}"
        );
    }

    let null_semantics = membership
        .get_field_by_name("null_semantics")
        .expect("RuntimeFilterMembershipContract.null_semantics descriptor");
    assert_eq!(null_semantics.number(), 3);
    assert_eq!(
        null_semantics.kind().as_enum().unwrap().full_name(),
        "novarocks.plan.RuntimeFilterMembershipNullSemantics"
    );

    let semantics = pool
        .get_enum_by_name("novarocks.plan.RuntimeFilterMembershipNullSemantics")
        .expect("RuntimeFilterMembershipNullSemantics descriptor");
    let values = semantics
        .values()
        .map(|value| (value.name().to_owned(), value.number()))
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            (
                "RUNTIME_FILTER_MEMBERSHIP_NULL_SEMANTICS_UNSPECIFIED".to_owned(),
                0,
            ),
            (
                "RUNTIME_FILTER_MEMBERSHIP_NULL_SEMANTICS_NEVER_MATCHES".to_owned(),
                1,
            ),
            (
                "RUNTIME_FILTER_MEMBERSHIP_NULL_SEMANTICS_NULL_SAFE_EQUAL".to_owned(),
                2,
            ),
        ]
    );

    for encoded in [&[0x0a, 0x00][..], &[0x12, 0x00][..]] {
        let membership = plan::RuntimeFilterMembershipContract::decode(encoded)
            .expect("retired membership field remains decodable as an unknown field");
        assert_eq!(membership.null_semantics, 0);
    }
}

#[test]
#[allow(
    clippy::single_element_loop,
    reason = "the table keeps the retired self-attestation field ledger appendable"
)]
fn retired_request_self_attestation_fields_remain_reserved() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");

    // Each entry named a digest whose derivation inputs were entirely present in
    // the same message. The receiver derives the identity instead; other
    // messages keep carrying it as a cross-message reference.
    // The `InitQueryRequest` and `StageFragmentsRequest` entries went with the
    // retired fragment query lifecycle: a deleted message reserves nothing,
    // because no carrier can reuse a tag it no longer declares.
    for (message_name, field_number, field_name) in [(
        "novarocks.RuntimeFilterContribution",
        4,
        "contribution_digest",
    )] {
        let message = pool
            .get_message_by_name(message_name)
            .unwrap_or_else(|| panic!("{message_name} descriptor"));
        assert!(
            message
                .reserved_ranges()
                .any(|range| range.contains(&field_number)),
            "{message_name} field {field_number} must remain reserved"
        );
        assert!(
            message.reserved_names().any(|name| name == field_name),
            "{message_name} {field_name} name must remain reserved"
        );
        assert!(
            message.fields().all(|field| field.number() != field_number),
            "{message_name} must not reuse retired tag {field_number}"
        );
        assert!(
            message.fields().all(|field| field.name() != field_name),
            "{message_name} must not reuse retired name {field_name}"
        );
    }
}

#[test]
fn connector_read_handles_use_connector_owned_payloads() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");

    for message_name in [
        "novarocks.connector_read.ColumnHandle",
        "novarocks.connector_read.ConnectorTransactionHandle",
        "novarocks.connector_read.ConnectorTableHandle",
        "novarocks.connector_read.ConnectorTableFunctionHandle",
        "novarocks.connector_read.ConnectorChangeWindowHandle",
        "novarocks.connector_read.ConnectorSystemTableReference",
        "novarocks.connector_read.ConnectorMergeTableHandle",
        "novarocks.connector_read.DataSplit",
        "novarocks.connector_read.TableChangesSplitCategory",
        "novarocks.connector_read.ChangeWindowSplitCategory",
        "novarocks.connector_read.SystemManifestSplitCategory",
        "novarocks.connector_read.SystemRelationSplitCategory",
    ] {
        let message = pool
            .get_message_by_name(message_name)
            .unwrap_or_else(|| panic!("{message_name} descriptor"));
        assert!(
            message.oneofs().next().is_none(),
            "{message_name} must not select a connector in public IDL"
        );
        let payload = message
            .get_field_by_name("connector_payload")
            .unwrap_or_else(|| panic!("{message_name}.connector_payload descriptor"));
        assert_eq!(payload.number(), 1);
        assert_eq!(
            payload.kind().as_message().unwrap().full_name(),
            "novarocks.connector_common.ConnectorEncodedPayload"
        );
    }

    for (message_name, oneof_name, expected_variants) in [
        (
            "novarocks.connector_read.ConnectorSplit",
            "category",
            &[
                "data",
                "table_changes",
                "change_window",
                "system_manifest",
                "system_relation",
            ][..],
        ),
        (
            "novarocks.connector_read.CatalogTableHandle",
            "relation",
            &[
                "table",
                "table_function",
                "change_window",
                "system_table",
                "merge_table",
            ][..],
        ),
    ] {
        let message = pool
            .get_message_by_name(message_name)
            .unwrap_or_else(|| panic!("{message_name} descriptor"));
        let oneof = message
            .oneofs()
            .find(|oneof| oneof.name() == oneof_name)
            .unwrap_or_else(|| panic!("{message_name} must declare the {oneof_name} oneof"));
        let variants = oneof
            .fields()
            .map(|field| field.name().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(
            variants, expected_variants,
            "{message_name}.{oneof_name} variant set changed"
        );
    }

    for (message, retired_name) in [
        (
            "novarocks.connector_read.ConnectorSplit",
            "rewrite_position_delete_files",
        ),
        (
            "novarocks.connector_read.CatalogTableHandle",
            "table_execute",
        ),
    ] {
        let descriptor = pool.get_message_by_name(message).unwrap();
        assert!(
            descriptor
                .reserved_ranges()
                .any(|range| range.contains(&14))
        );
        assert!(descriptor.reserved_names().any(|name| name == retired_name));
    }
    let relation = pool
        .get_enum_by_name("novarocks.physical_package_v2.ConnectorRelationKind")
        .unwrap();
    assert!(relation.reserved_ranges().any(|range| range.contains(&5)));
    assert!(
        relation
            .reserved_names()
            .any(|name| name == "CONNECTOR_RELATION_KIND_TABLE_EXECUTE")
    );
    assert_eq!(
        relation
            .values()
            .map(|value| value.number())
            .collect::<Vec<_>>(),
        [0, 1, 2, 3, 4, 6]
    );

    for private_message in [
        "SchemaTableName",
        "ColumnIdentity",
        "IcebergColumnHandle",
        "HiveTransactionHandle",
        "IcebergPinnedDataFileSet",
        "IcebergTableHandle",
        "TableChangesFunctionHandle",
        "IcebergChangeWindowHandle",
        "IcebergSystemTableReference",
        "IcebergOptimizeHandle",
        "IcebergRewriteArtifactContentId",
        "IcebergRewritePositionDeleteFilesHandle",
        "IcebergTableExecuteHandle",
        "IcebergInsertTableHandle",
        "IcebergMergeTableHandle",
        "ParquetFileDecryptionData",
        "IcebergDeleteFile",
        "IcebergSplit",
        "TableChangesSplit",
        "IcebergAddedRows",
        "IcebergPositionDeletedRows",
        "IcebergEqualityDeletedRows",
        "IcebergDeletedDataFileRows",
        "IcebergChangeSplit",
        "TrinoManifestFile",
        "SystemManifestSplit",
        "SystemRelationSplit",
        "IcebergRewritePositionDeleteFilesSplit",
    ] {
        let full_name = format!("novarocks.connector_read.{private_message}");
        assert!(
            pool.get_message_by_name(&full_name).is_none(),
            "connector-private read message {full_name} must not return to public IDL"
        );
    }
    for private_enum in [
        "ColumnIdentityCategory",
        "IcebergSystemTableType",
        "IcebergProcedureId",
        "IcebergFileFormat",
        "IcebergDeleteFileContent",
        "TableChangesChangeType",
    ] {
        let full_name = format!("novarocks.connector_read.{private_enum}");
        assert!(
            pool.get_enum_by_name(&full_name).is_none(),
            "connector-private read enum {full_name} must not return to public IDL"
        );
    }
}

#[test]
fn the_connector_scan_source_carries_no_split_list_or_private_payload() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");

    let scan_source = pool
        .get_message_by_name("novarocks.connector_read.ConnectorTableScanSource")
        .expect("ConnectorTableScanSource descriptor");
    let fields = scan_source
        .fields()
        .map(|field| (field.number(), field.name().to_owned()))
        .collect::<Vec<_>>();
    assert_eq!(
        fields,
        vec![
            (1, "table".to_owned()),
            (2, "assignments".to_owned()),
            (3, "enforced_predicate".to_owned()),
            (4, "unenforced_predicate".to_owned()),
            (5, "remaining_expression".to_owned()),
            (6, "dynamic_filters".to_owned()),
        ]
    );

    for (message, tag, retired_name) in [
        (
            "novarocks.connector_read.ConnectorTableScanSource",
            7,
            "max_batch_rows",
        ),
        (
            "novarocks.connector_read.ConnectorTableScanSource",
            8,
            "max_batch_bytes",
        ),
        (
            "novarocks.connector_read.ConnectorTableScanSource",
            9,
            "work_source",
        ),
        (
            "novarocks.physical_package_v2.DataRelation",
            2,
            "work_source",
        ),
        (
            "novarocks.physical_package_v2.MetadataRelation",
            3,
            "work_source",
        ),
        (
            "novarocks.physical_package_v2.ConnectorScanFacts",
            6,
            "max_batch_rows",
        ),
        (
            "novarocks.physical_package_v2.ConnectorScanFacts",
            7,
            "max_batch_bytes",
        ),
        (
            "novarocks.physical_package_v2.ConnectorScanFacts",
            8,
            "work_source",
        ),
        ("novarocks.physical_package_v2.ScanNode", 3, "read_budget"),
    ] {
        let descriptor = pool
            .get_message_by_name(message)
            .expect("scan contract descriptor");
        assert!(
            descriptor
                .reserved_ranges()
                .any(|range| range.contains(&tag))
        );
        assert!(descriptor.reserved_names().any(|name| name == retired_name));
    }

    // The whole point of the typed source: no eager split list, no connector
    // payload, or Arrow IPC schema crossing the boundary. All reads use runtime splits.
    for forbidden in [
        "splits",
        "scan_payload",
        "split_payload",
        "expected_schema_ipc",
    ] {
        assert!(
            scan_source.fields().all(|field| field.name() != forbidden),
            "ConnectorTableScanSource must not carry {forbidden}"
        );
    }
}

#[test]
fn the_split_envelope_exposes_only_neutral_scheduling_facts() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");

    let split = pool
        .get_message_by_name("novarocks.connector_read.ConnectorSplit")
        .expect("ConnectorSplit descriptor");
    let neutral = split
        .fields()
        .filter(|field| field.containing_oneof().is_none())
        .map(|field| (field.number(), field.name().to_owned()))
        .collect::<Vec<_>>();
    assert_eq!(
        neutral,
        vec![
            (1, "split_weight_raw".to_owned()),
            (2, "remotely_accessible".to_owned()),
            (3, "addresses".to_owned()),
            (5, "retained_size_in_bytes".to_owned()),
        ]
    );
    // `affinity_key` is optional, so proto3 places it in a synthetic oneof; it
    // is still part of the neutral envelope.
    assert!(
        split
            .fields()
            .any(|field| field.number() == 4 && field.name() == "affinity_key")
    );

    // A split never carries a digest or a self-attested identity: scheduling
    // identity is the task-attempt-scoped sequence alone.
    for forbidden in ["digest", "content_id", "membership_digest", "split_id"] {
        assert!(
            split.fields().all(|field| field.name() != forbidden),
            "ConnectorSplit must not carry {forbidden}"
        );
    }
}

#[test]
fn runtime_split_assignment_messages_carry_sequence_and_terminal_facts() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");

    let scheduled = pool
        .get_message_by_name("novarocks.connector_read.ScheduledSplit")
        .expect("ScheduledSplit descriptor");
    assert_eq!(
        scheduled
            .fields()
            .map(|field| (field.number(), field.name().to_owned()))
            .collect::<Vec<_>>(),
        vec![
            (1, "sequence_id".to_owned()),
            (2, "plan_node_id".to_owned()),
            (3, "split".to_owned()),
        ]
    );

    let assignment = pool
        .get_message_by_name("novarocks.connector_read.SplitAssignment")
        .expect("SplitAssignment descriptor");
    assert_eq!(
        assignment
            .fields()
            .map(|field| (field.number(), field.name().to_owned()))
            .collect::<Vec<_>>(),
        vec![
            (1, "plan_node_id".to_owned()),
            (2, "splits".to_owned()),
            (3, "no_more_splits".to_owned()),
        ]
    );

    // Split assignments reach an admitted task as a task domain, applied
    // through `ApplyTaskOperations`. The retired `TaskUpdate` RPC and its
    // request message carried the same `SplitAssignment` list addressed by
    // execution id and fragment instance instead.
    let domain = pool
        .get_message_by_name("novarocks.TaskSplitAssignmentDomain")
        .expect("TaskSplitAssignmentDomain descriptor");
    assert_eq!(
        domain
            .fields()
            .map(|field| (field.number(), field.name().to_owned()))
            .collect::<Vec<_>>(),
        vec![(1, "assignment".to_owned())]
    );

    let service = pool
        .get_service_by_name("novarocks.WorkerService")
        .expect("service descriptor");
    assert!(
        service
            .methods()
            .any(|method| method.name() == "ApplyTaskOperations"),
        "the runtime split-assignment entry point must exist"
    );
    assert!(
        service
            .methods()
            .all(|method| method.name() != "TaskUpdate"),
        "the retired runtime split-assignment RPC must not return"
    );
}

/// `participant_roles` was a projection its sender mechanically derived from
/// two other fields of the same message, so the payload became the sole
/// participant role authority (ADR-0114). The message that carried it has since
/// been deleted with the fragment query lifecycle; what still has to hold is
/// that its role vocabulary stays off the wire rather than lingering as a
/// second, drift-prone authority.
#[test]
fn the_retired_participant_role_vocabulary_stays_off_the_wire() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");

    assert!(
        pool.get_message_by_name("novarocks.ParticipantManifest")
            .is_none(),
        "the retired participant manifest must not return to the wire contract"
    );
    assert!(
        pool.get_enum_by_name("novarocks.QueryParticipantRole")
            .is_none(),
        "retired QueryParticipantRole enum must not return to the wire contract"
    );
}

#[test]
fn the_connector_write_carriers_use_connector_owned_payloads() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    for message_name in [
        "novarocks.connector_write.ConnectorWriterHandle",
        "novarocks.connector_write.ConnectorCommitFragment",
    ] {
        let message = pool
            .get_message_by_name(message_name)
            .unwrap_or_else(|| panic!("{message_name} descriptor"));
        assert!(message.oneofs().next().is_none());
        let payload = message.get_field_by_name("connector_payload").unwrap();
        assert_eq!(payload.number(), 1);
        assert_eq!(
            payload.kind().as_message().unwrap().full_name(),
            "novarocks.connector_common.ConnectorEncodedPayload"
        );
    }

    for private_message in [
        "IcebergPartitionValueDescriptor",
        "IcebergPartitionDescriptor",
        "IcebergArtifactPartition",
        "IcebergColumnStats",
        "IcebergArtifactMetrics",
        "IcebergContentRange",
        "IcebergWriteTableFacts",
        "IcebergWriterOutput",
        "IcebergDataBranchRecipe",
        "IcebergStorageRoute",
        "IcebergOldDeleteArtifactRef",
        "IcebergEqualityDeleteColumn",
        "IcebergEqualityDeleteRecipe",
        "IcebergOldDeleteMergeTarget",
        "IcebergWriterHandle",
        "IcebergDataFileArtifact",
        "IcebergPositionDeleteFileArtifact",
        "IcebergDeletionVectorArtifact",
        "IcebergEqualityDeleteFileArtifact",
        "IcebergCommitFragment",
    ] {
        let full_name = format!("novarocks.connector_write.{private_message}");
        assert!(
            pool.get_message_by_name(&full_name).is_none(),
            "connector-private write message {full_name} must not return to public IDL"
        );
    }
    for private_enum in [
        "IcebergFileFormat",
        "IcebergFileContent",
        "IcebergWriteBranch",
        "IcebergCompression",
    ] {
        let full_name = format!("novarocks.connector_write.{private_enum}");
        assert!(
            pool.get_enum_by_name(&full_name).is_none(),
            "connector-private write enum {full_name} must not return to public IDL"
        );
    }
}

/// A create carries exactly two independently retained protobuf byte sections.
/// Neither the old typed outer fields nor their wire tags may return: a second
/// query context or descriptor there would be another creation authority.
#[test]
fn task_creation_has_two_bytes_sections_and_reserves_the_old_outer_fields() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let create = pool
        .get_message_by_name("novarocks.CreateTaskRequest")
        .expect("CreateTaskRequest descriptor");

    let fields = create
        .fields()
        .map(|field| (field.number(), field.name().to_owned()))
        .collect::<Vec<_>>();
    assert_eq!(
        fields,
        [
            (4, "frozen_fragment".to_owned()),
            (5, "creation_metadata".to_owned())
        ]
    );
    for name in ["frozen_fragment", "creation_metadata"] {
        let field = create.get_field_by_name(name).expect(name);
        assert!(matches!(field.kind(), prost_reflect::Kind::Bytes));
        assert!(!field.is_list() && !field.is_map());
    }
    // The generated Rust fields must retain shared byte backing, not Vec<u8>.
    let generated_create = novarocks::CreateTaskRequest::default();
    let _: bytes::Bytes = generated_create.frozen_fragment;
    let _: bytes::Bytes = generated_create.creation_metadata;

    for (tag, name) in [
        (1, "query_context"),
        (2, "descriptor"),
        (3, "initial_domains"),
    ] {
        assert!(create.reserved_ranges().any(|range| range.contains(&tag)));
        assert!(create.reserved_names().any(|reserved| reserved == name));
    }
}

#[test]
fn frozen_fragment_and_creation_metadata_keep_their_exact_fact_owners() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let frozen = pool
        .get_message_by_name("novarocks.FrozenFragment")
        .expect("FrozenFragment descriptor");
    for (name, tag) in [
        ("plan_version", 1),
        ("plan_contract_revision", 2),
        ("fragment_contract_version", 3),
        ("pipeline_dop_domain", 4),
        ("plan", 5),
    ] {
        assert!(frozen.get_field_by_name(name).is_none());
        assert!(frozen.reserved_ranges().any(|range| range.contains(&tag)));
        assert!(frozen.reserved_names().any(|reserved| reserved == name));
    }
    assert_eq!(frozen.fields().count(), 1);
    // The compiled-package carrier is opaque bytes, never a nested message:
    // decoding it must wait for the receiver's generated resource preflight.
    let package = frozen.get_field_by_name("package").expect("package");
    assert_eq!(package.number(), 7);
    assert!(matches!(package.kind(), prost_reflect::Kind::Bytes));
    assert!(frozen.get_field_by_name("instance_params").is_none());
    // The empty connector requirement placeholder is retired with its number
    // and name. A later requirement carrier must use a new field.
    assert!(frozen.get_field_by_name("required_providers").is_none());
    assert!(frozen.reserved_ranges().any(|range| range.contains(&6)));
    assert!(
        frozen
            .reserved_names()
            .any(|name| name == "required_providers")
    );
    assert!(
        pool.get_message_by_name("novarocks.ProviderComponentRequirement")
            .is_none()
    );

    assert!(
        pool.get_message_by_name("novarocks.PipelineDopDomain")
            .is_none()
    );
    let metadata = pool
        .get_message_by_name("novarocks.CreationMetadata")
        .expect("CreationMetadata descriptor");
    for (name, tag, type_name) in [
        ("node_execution", 1, "novarocks.NodeExecutionRef"),
        ("descriptor", 2, "novarocks.TaskDescriptor"),
        ("initial_domains", 4, "novarocks.TaskDomainUpdate"),
        ("assignment", 5, "novarocks.TaskAssignment"),
    ] {
        let field = metadata.get_field_by_name(name).expect(name);
        assert_eq!(field.number(), tag);
        assert_eq!(
            field
                .kind()
                .as_message()
                .expect("typed metadata field")
                .full_name(),
            type_name
        );
        assert_eq!(field.is_list(), name == "initial_domains");
    }
    // A complete per-instance parameter copy no longer travels: identity,
    // parallelism and topology have one owner in the descriptor, and query-wide
    // options one owner in the headered context.
    assert!(metadata.get_field_by_name("instance_params").is_none());
    assert!(metadata.reserved_ranges().any(|range| range.contains(&3)));
    assert!(
        metadata
            .reserved_names()
            .any(|name| name == "instance_params")
    );

    let assignment = pool
        .get_message_by_name("novarocks.TaskAssignment")
        .expect("TaskAssignment descriptor");
    for (name, tag) in [
        ("instance_ordinal", 1),
        ("initial_scan_ranges", 2),
        ("sink_edge_ids", 3),
    ] {
        assert_eq!(
            assignment.get_field_by_name(name).expect(name).number(),
            tag
        );
    }
    assert_eq!(
        assignment.fields().count(),
        3,
        "the assignment owns only these facts"
    );
    for absent in [
        "query_id",
        "task_key",
        "query_options",
        "per_exch_num_senders",
    ] {
        assert!(
            assignment.get_field_by_name(absent).is_none(),
            "{absent} has another owner and must not be repeated"
        );
    }
    let scan = pool
        .get_message_by_name("novarocks.TaskScanRanges")
        .expect("TaskScanRanges descriptor");
    assert_eq!(
        scan.get_field_by_name("plan_node_id")
            .expect("node")
            .number(),
        1
    );
    let ranges = scan.get_field_by_name("ranges").expect("ranges");
    assert_eq!(ranges.number(), 2);
    assert!(ranges.is_list());
    assert_eq!(
        ranges
            .kind()
            .as_message()
            .expect("range message")
            .full_name(),
        "novarocks.ScanRangeParams"
    );
    assert!(metadata.get_field_by_name("plan").is_none());

    let descriptor = pool
        .get_message_by_name("novarocks.TaskDescriptor")
        .expect("TaskDescriptor descriptor");
    assert!(descriptor.get_field_by_name("fragment").is_none());
    assert!(descriptor.reserved_ranges().any(|range| range.contains(&6)));
    assert!(descriptor.reserved_names().any(|name| name == "fragment"));
    let catalogs = descriptor.get_field_by_name("catalog_handles").unwrap();
    assert_eq!(catalogs.number(), 7);
    assert!(catalogs.supports_presence());
    let handles = catalogs
        .kind()
        .as_message()
        .unwrap()
        .get_field_by_name("handles")
        .unwrap();
    assert_eq!(handles.number(), 1);
    assert!(handles.is_list());
    assert_eq!(
        handles.kind().as_message().unwrap().full_name(),
        "novarocks.catalog.CatalogHandle"
    );
}

#[test]
fn dynamic_sink_destinations_cannot_return_to_the_static_plan() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    // Destinations stay out of the static plan because the task assignment
    // binds each static sink position to a topology edge instead.
    let assignment = pool
        .get_message_by_name("novarocks.TaskAssignment")
        .expect("TaskAssignment descriptor");
    assert!(assignment.get_field_by_name("destinations").is_none());
    let sink_edges = assignment
        .get_field_by_name("sink_edge_ids")
        .expect("task-local sink edge mapping");
    assert_eq!(sink_edges.number(), 3);
    assert!(sink_edges.is_list());
    assert!(matches!(sink_edges.kind(), prost_reflect::Kind::Uint32));
    assert!(
        pool.get_message_by_name("novarocks.InstanceParams")
            .is_none(),
        "no carrier states a copied per-instance parameter set"
    );

    let descriptor = pool
        .get_message_by_name("novarocks.TaskDescriptor")
        .expect("TaskDescriptor descriptor");
    let topology = descriptor
        .get_field_by_name("topology")
        .expect("task topology");
    assert_eq!(topology.number(), 5);
    assert_eq!(
        topology.kind().as_message().unwrap().full_name(),
        "novarocks.TaskExchangeTopology"
    );
}

#[test]
fn small_control_method_has_a_closed_input_schema() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let service = pool
        .get_service_by_name("novarocks.WorkerService")
        .expect("RPC service descriptor");
    let method = service
        .methods()
        .find(|method| method.name() == "ApplyTaskControlOperations")
        .expect("small control method");
    assert_eq!(
        method.input().full_name(),
        "novarocks.ApplyTaskControlOperationsRequest"
    );
    assert_eq!(
        method.output().full_name(),
        "novarocks.ApplyTaskOperationsResponse"
    );

    let fields = method
        .input()
        .fields()
        .map(|field| (field.number(), field.name().to_owned()))
        .collect::<Vec<_>>();
    assert_eq!(
        fields,
        [
            (1, "operations".to_owned()),
            (2, "response_max_bytes".to_owned())
        ]
    );
    assert_eq!(
        method.input().get_field(2).unwrap().kind(),
        prost_reflect::Kind::Uint64
    );

    let control = pool
        .get_message_by_name("novarocks.TaskControlOperation")
        .expect("closed control item");
    for (name, tag) in [
        ("cancel_task", 3),
        ("abort_node_execution", 4),
        ("release_node_execution", 5),
    ] {
        assert_eq!(control.get_field_by_name(name).expect(name).number(), tag);
    }
    assert!(control.get_field_by_name("create_task").is_none());
    assert!(control.get_field_by_name("establish").is_none());
    assert!(control.get_field_by_name("advance_domain").is_none());
}

/// The inner sections keep static plan facts and task-local facts separate.
/// A descriptor has exactly one home in CreationMetadata, so update requests
/// cannot smuggle one in under another field name.
#[test]
fn the_task_protocol_separates_create_from_update_on_the_descriptor() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");

    let metadata = pool
        .get_message_by_name("novarocks.CreationMetadata")
        .expect("CreationMetadata descriptor");
    let descriptor = metadata
        .get_field_by_name("descriptor")
        .expect("creation metadata carries a descriptor");
    assert_eq!(
        descriptor
            .kind()
            .as_message()
            .expect("TaskDescriptor message")
            .full_name(),
        "novarocks.TaskDescriptor"
    );
    assert!(
        !descriptor.is_list() && !descriptor.is_map(),
        "a task is created from exactly one descriptor"
    );
    assert!(
        metadata.get_field_by_name("node_execution").is_some(),
        "creation metadata must address the query context of its own backend"
    );

    // Nothing that updates may carry a descriptor, under that name or any
    // other. Checking the field type as well as the name is what makes this a
    // contract rather than a naming convention.
    for message_name in [
        "novarocks.UpdateTaskRequest",
        "novarocks.AdvanceNodeExecutionDomainRequest",
        "novarocks.NodeExecutionCreationHeader",
        "novarocks.CancelTaskRequest",
        "novarocks.AbortNodeExecutionRequest",
        "novarocks.ReleaseNodeExecutionRequest",
    ] {
        let message = pool
            .get_message_by_name(message_name)
            .unwrap_or_else(|| panic!("{message_name} descriptor"));
        assert!(
            message.get_field_by_name("descriptor").is_none(),
            "{message_name} must not carry a descriptor field"
        );
        for field in message.fields() {
            let names_a_descriptor = field
                .kind()
                .as_message()
                .is_some_and(|message| message.full_name() == "novarocks.TaskDescriptor");
            assert!(
                !names_a_descriptor,
                "{message_name}.{} must not name a TaskDescriptor",
                field.name()
            );
        }
    }
}

/// Only a creation header may create a query context, and the command set that can
/// reach a context is closed.
#[test]
fn the_task_operation_and_node_execution_command_sets_are_closed() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");

    for (message_name, oneof_name, expected_variants) in [
        (
            "novarocks.TaskOperation",
            "operation",
            &[
                "create_task",
                "update_task",
                "update_node_execution",
                "cancel_task",
                "abort_node_execution",
                "release_node_execution",
            ][..],
        ),
        (
            "novarocks.TaskControlOperation",
            "control",
            &[
                "cancel_task",
                "abort_node_execution",
                "release_node_execution",
                "close_exchange_destinations",
            ][..],
        ),
        (
            "novarocks.TaskOperationReceipt",
            "result",
            &["verdict", "domain_failure"][..],
        ),
        (
            "novarocks.TaskOperationVerdict",
            "ack",
            &[
                "create_task",
                "update_task",
                "node_execution",
                "release_node_execution",
                "cancel_task",
            ][..],
        ),
        (
            "novarocks.TaskDomainUpdate",
            "domain",
            &[
                "split_assignment",
                "dynamic_filter",
                "open_exchange_edges",
                "close_exchange_destination",
            ][..],
        ),
        (
            "novarocks.NodeExecutionDomainUpdate",
            "domain",
            &["catalog_binding", "shared_dynamic_filter", "credential"][..],
        ),
        (
            "novarocks.TaskTermination",
            "cause",
            &["canceled", "aborted", "failed"][..],
        ),
        (
            "novarocks.TaskStatusStreamEvent",
            "event",
            &[
                "task_status",
                "final_counters",
                "catch_up_complete",
                "bookmark",
            ][..],
        ),
        (
            "novarocks.TaskDomainReceipt",
            "receipt",
            &[
                "split_assignment",
                "dynamic_filter",
                "open_exchange_edges",
                "close_exchange_destination",
            ][..],
        ),
        (
            "novarocks.NodeExecutionDomainReceipt",
            "receipt",
            &["catalog_binding", "shared_dynamic_filter", "credential"][..],
        ),
    ] {
        let message = pool
            .get_message_by_name(message_name)
            .unwrap_or_else(|| panic!("{message_name} descriptor"));
        let oneof = message
            .oneofs()
            .find(|oneof| oneof.name() == oneof_name)
            .unwrap_or_else(|| panic!("{message_name} must declare the {oneof_name} oneof"));
        let variants = oneof
            .fields()
            .map(|field| field.name().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(
            variants, expected_variants,
            "{message_name}.{oneof_name} variant set changed"
        );
    }

    let edge_receipt = pool
        .get_message_by_name("novarocks.OpenExchangeEdgesReceipt")
        .expect("OpenExchangeEdgesReceipt descriptor");
    let edge_receipt_fields = edge_receipt
        .fields()
        .map(|field| (field.number(), field.name().to_owned()))
        .collect::<Vec<_>>();
    assert_eq!(
        edge_receipt_fields,
        vec![
            (1, "opened_edge_ids".to_owned()),
            (2, "accepted_version".to_owned()),
        ],
        "an edge-open receipt must identify both retained edges and their exact version"
    );

    let subscription = pool
        .get_message_by_name("novarocks.SubscribeTaskStatusRequest")
        .expect("SubscribeTaskStatusRequest descriptor");
    let resume = subscription.get_field_by_name("resume_revision").unwrap();
    assert_eq!(resume.number(), 8);
    assert_eq!(resume.kind(), prost_reflect::Kind::Uint64);
    assert_eq!(
        subscription
            .fields()
            .map(|field| field.number())
            .collect::<Vec<_>>(),
        [1, 4, 8],
    );
    for (tag, name) in [
        (2, "cursors"),
        (3, "participation_convergence_cursor"),
        (5, "task_convergence_cursors"),
        (6, "required_identities"),
        (7, "quiesce_cursor"),
    ] {
        assert!(
            subscription
                .reserved_ranges()
                .any(|range| range.contains(&tag))
        );
        assert!(
            subscription
                .reserved_names()
                .any(|reserved| reserved == name)
        );
    }
    let event = pool
        .get_message_by_name("novarocks.TaskStatusStreamEvent")
        .unwrap();
    for (tag, name) in [
        (2, "task_gone"),
        (6, "task_status_unchanged"),
        (7, "task_convergence_unchanged"),
        (8, "task_unknown"),
    ] {
        assert!(event.reserved_ranges().any(|range| range.contains(&tag)));
        assert!(event.reserved_names().any(|reserved| reserved == name));
    }
    for (tag, name) in [
        (3, "participation_convergence"),
        (4, "task_convergence"),
        (5, "quiesce"),
    ] {
        assert!(event.reserved_ranges().any(|range| range.contains(&tag)));
        assert!(event.reserved_names().any(|reserved| reserved == name));
    }
    assert_eq!(
        event.get_field_by_name("final_counters").unwrap().number(),
        12
    );
}

/// All exchange frames and topology members name the original Tasks.
#[test]
fn exchange_streams_and_topology_share_exact_task_identities() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");

    for message_name in [
        "novarocks.TaskExchangeDestination",
        "novarocks.TaskExchangeSource",
    ] {
        let message = pool
            .get_message_by_name(message_name)
            .unwrap_or_else(|| panic!("{message_name} descriptor"));
        assert_eq!(
            message
                .get_field_by_name("task")
                .expect("the protocol fence")
                .kind()
                .as_message()
                .expect("TaskIdentity message")
                .full_name(),
            "novarocks.TaskIdentity",
            "{message_name} must be fenced by an exact task identity"
        );
        assert!(message.reserved_ranges().any(|r| r.contains(&2)));
    }
    let stream = pool
        .get_message_by_name("novarocks.ExchangeStreamIdentity")
        .unwrap();
    let fields = stream
        .fields()
        .map(|f| (f.number(), f.name().to_owned()))
        .collect::<Vec<_>>();
    assert_eq!(
        fields,
        [
            (1, "source_task".into()),
            (4, "sender_ordinal".into()),
            (5, "destination_task".into()),
            (8, "destination_node_id".into())
        ]
    );
    for tag in [2, 3, 6, 7] {
        assert!(stream.reserved_ranges().any(|r| r.contains(&tag)));
    }

    let source = pool
        .get_message_by_name("novarocks.TaskExchangeSource")
        .expect("TaskExchangeSource descriptor");
    assert_eq!(
        source
            .get_field_by_name("sender_ordinal")
            .expect("the frozen sender ordinal")
            .number(),
        3,
        "TaskExchangeSource.sender_ordinal must retain field number 3"
    );

    // A producer's sender position is one fact of its edge: every destination
    // counts the producer at the same place in the target node's producer
    // union, so a destination carries neither the ordinal nor the count.
    let destination = pool
        .get_message_by_name("novarocks.TaskExchangeDestination")
        .expect("TaskExchangeDestination descriptor");
    for (name, tag) in [("sender_ordinal", 5), ("sender_count", 6)] {
        assert!(destination.get_field_by_name(name).is_none());
        assert!(
            destination
                .reserved_ranges()
                .any(|range| range.contains(&tag))
        );
        assert!(
            destination
                .reserved_names()
                .any(|reserved| reserved == name)
        );
    }
    let edge = pool
        .get_message_by_name("novarocks.TaskExchangeEdge")
        .expect("TaskExchangeEdge descriptor");
    for (name, tag) in [("sender_ordinal", 5), ("sender_count", 6)] {
        let field = edge.get_field_by_name(name).expect(name);
        assert_eq!(field.number(), tag);
        assert!(!field.is_list());
    }

    // The sender count of an inbound node is its frozen source set, so there
    // is deliberately no separate count field that could disagree with it.
    let inbound = pool
        .get_message_by_name("novarocks.TaskExchangeInbound")
        .expect("TaskExchangeInbound descriptor");
    assert!(
        inbound.get_field_by_name("expected_sender_count").is_none(),
        "the source set is the sender count; a second field could disagree"
    );
    assert!(
        inbound
            .get_field_by_name("sources")
            .expect("frozen source set")
            .is_list()
    );
}

/// A status snapshot advertises a dynamic filter version and never carries its
/// payload, so a large filter cannot inflate the lifecycle channel.
#[test]
fn a_task_status_advertises_a_filter_version_but_never_a_payload() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let status = pool
        .get_message_by_name("novarocks.TaskStatus")
        .expect("TaskStatus descriptor");
    assert!(status.get_field_by_name("dynamic_filter_version").is_some());
    assert!(
        status
            .get_field_by_name("dynamic_filter_domain_count")
            .is_some()
    );
    for field in status.fields() {
        if let Some(message) = field.kind().as_message() {
            assert_ne!(
                message.full_name(),
                "novarocks.filter.RuntimeFilterEnvelope",
                "TaskStatus.{} must not carry a filter payload",
                field.name()
            );
        }
        assert!(
            !matches!(field.kind(), prost_reflect::Kind::Bytes),
            "TaskStatus.{} must not carry an opaque payload",
            field.name()
        );
    }
}

/// Final task info is observation only: bounded, redacted, and free of every
/// payload that has its own owner and data plane.
#[test]
fn final_task_info_carries_no_result_credential_or_commit_payload() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let info = pool
        .get_message_by_name("novarocks.FinalTaskInfo")
        .expect("FinalTaskInfo descriptor");
    assert!(info.get_field_by_name("final_status").is_none());
    assert!(info.reserved_ranges().any(|range| range.contains(&1)));
    assert!(info.reserved_names().any(|name| name == "final_status"));
    let request = pool
        .get_message_by_name("novarocks.GetFinalTaskInfoRequest")
        .expect("GetFinalTaskInfoRequest descriptor");
    for (message, identity_tag, version_tag) in [(&info, 4, 5), (&request, 1, 2)] {
        let identity = message.get_field_by_name("identity").unwrap();
        assert_eq!(identity.number(), identity_tag);
        assert_eq!(
            identity.kind().as_message().unwrap().full_name(),
            "novarocks.TaskIdentity"
        );
        let version = message.get_field_by_name("actual_stop_version").unwrap();
        assert_eq!(version.number(), version_tag);
        assert!(matches!(version.kind(), prost_reflect::Kind::Uint64));
    }
    assert!(
        info.get_field_by_name("operator_stats_truncated").is_some(),
        "truncation is reported explicitly, never silently"
    );
    for field in info.fields() {
        assert!(
            !matches!(field.kind(), prost_reflect::Kind::Bytes),
            "FinalTaskInfo.{} must not carry an opaque payload",
            field.name()
        );
        if let Some(message) = field.kind().as_message() {
            for forbidden in [
                "novarocks.CredentialLeaseDescriptor",
                "novarocks.FetchRootResultResponse",
            ] {
                assert_ne!(
                    message.full_name(),
                    forbidden,
                    "FinalTaskInfo.{} must not carry {forbidden}",
                    field.name()
                );
            }
        }
    }
}

/// The active root read binds exact task identity, purpose and independent cursors.
#[test]
fn the_root_result_poll_is_addressed_by_task_identity() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let request = pool
        .get_message_by_name("novarocks.FetchRootResultRequest")
        .expect("FetchRootResultRequest descriptor");
    assert_eq!(
        request
            .get_field_by_name("root_task")
            .unwrap()
            .kind()
            .as_message()
            .unwrap()
            .full_name(),
        "novarocks.TaskIdentity"
    );
    assert!(request.get_field_by_name("task_key").is_none());
    for (name, number) in [
        ("profile_id", 2),
        ("output_kind", 3),
        ("wanted_sequence", 4),
        ("consumed_sequence", 5),
        ("max_wait_millis", 6),
    ] {
        assert_eq!(
            request
                .get_field_by_name(name)
                .expect("active Root read field")
                .number(),
            number
        );
    }
}

/// A credential rotation announces scopes and carries no material at all.
///
/// The envelope field is reserved rather than merely absent: material used to
/// travel here, and a field number silently reused would let a future producer
/// put it back where consumers no longer expect it (CAD-1 D1).
#[test]
fn a_credential_domain_announces_scopes_and_carries_no_material() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let domain = pool
        .get_message_by_name("novarocks.NodeExecutionCredentialDomain")
        .expect("NodeExecutionCredentialDomain descriptor");
    assert!(
        domain
            .get_field_by_name("descriptors")
            .expect("descriptors")
            .is_list()
    );
    assert!(
        domain.get_field_by_name("envelopes").is_none(),
        "material must not travel with a credential announcement"
    );
    assert!(
        domain.reserved_names().any(|name| name == "envelopes"),
        "the retired envelope field name must stay reserved"
    );
    assert!(
        domain.reserved_ranges().any(|range| range.contains(&4)),
        "the retired envelope field number must stay reserved"
    );
    assert!(
        pool.get_message_by_name("novarocks.CredentialLeaseSecretEnvelope")
            .is_none()
            && pool
                .get_message_by_name("novarocks.CredentialLeaseS3SecretMaterial")
                .is_none(),
        "no message on this transport may carry credential material"
    );
    assert!(domain.get_field_by_name("epoch").is_some());

    let receipt = pool
        .get_message_by_name("novarocks.NodeExecutionCredentialReceipt")
        .expect("NodeExecutionCredentialReceipt descriptor");
    let reported = receipt
        .fields()
        .map(|field| field.name().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(
        reported,
        vec![
            "credential_domain_id".to_owned(),
            "accepted_epoch".to_owned()
        ],
        "a credential receipt reports only an epoch, never material or a digest of it"
    );
}

/// The unknown-transport outcome has no server-reported value on purpose: it is
/// what a client concludes when no receipt arrives at all. Reserving the name
/// keeps it from being reintroduced as something a backend can claim.
#[test]
fn the_operation_outcome_enum_reserves_the_client_only_category() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let outcome = pool
        .get_enum_by_name("novarocks.TaskOperationOutcome")
        .expect("TaskOperationOutcome descriptor");
    assert!(
        outcome
            .reserved_names()
            .any(|name| name == "TASK_OPERATION_OUTCOME_RETRYABLE_TRANSPORT_UNKNOWN"),
        "the unknown-transport name must stay reserved"
    );
    assert!(
        outcome.reserved_ranges().any(|range| range.contains(&16)),
        "the unknown-transport value must stay reserved"
    );
    assert!(outcome.reserved_ranges().any(|range| range.contains(&17)));
    assert!(
        outcome
            .reserved_names()
            .any(|name| name == "TASK_OPERATION_OUTCOME_COMPATIBILITY_MISMATCH")
    );
    for (tag, name) in [
        (9, "TASK_OPERATION_OUTCOME_LEASE_EXPIRED"),
        (10, "TASK_OPERATION_OUTCOME_RELEASE_NOT_READY"),
        (18, "TASK_OPERATION_OUTCOME_ADMISSION_TICKET_STILL_ACTIVE"),
    ] {
        assert!(outcome.reserved_ranges().any(|range| range.contains(&tag)));
        assert!(outcome.reserved_names().any(|value| value == name));
    }
    // Every remaining value is a real category a backend can report.
    for expected in [
        "TASK_OPERATION_OUTCOME_ACCEPTED",
        "TASK_OPERATION_OUTCOME_IDEMPOTENT",
        "TASK_OPERATION_OUTCOME_OPERATION_TIMED_OUT",
        "TASK_OPERATION_OUTCOME_IDENTITY_MISMATCH",
        "TASK_OPERATION_OUTCOME_DOMAIN_CONFLICT",
        "TASK_OPERATION_OUTCOME_GONE",
        "TASK_OPERATION_OUTCOME_NOT_READY",
        "TASK_OPERATION_OUTCOME_RESOURCE_EXHAUSTED",
    ] {
        assert!(
            outcome.values().any(|value| value.name() == expected),
            "{expected} must exist"
        );
    }
    assert_eq!(
        outcome
            .get_value_by_name("TASK_OPERATION_OUTCOME_REPLY_CAPACITY_EXCEEDED")
            .unwrap()
            .number(),
        22,
    );
    // A create replay is decided by identity and lifecycle, so a differing
    // body is not a category a backend can report. The retired value and name
    // stay reserved so neither can come back with another meaning.
    assert!(
        outcome
            .get_value_by_name("TASK_OPERATION_OUTCOME_CREATE_CONFLICT")
            .is_none()
    );
    assert!(outcome.reserved_ranges().any(|range| range.contains(&5)));
    assert!(
        outcome
            .reserved_names()
            .any(|name| name == "TASK_OPERATION_OUTCOME_CREATE_CONFLICT")
    );
}

/// A batch is a transport convenience. Its response carries one receipt per
/// item and no batch-global verdict that could collapse them.
#[test]
fn an_operation_batch_has_no_batch_global_outcome() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let request = pool
        .get_message_by_name("novarocks.ApplyTaskOperationsRequest")
        .expect("ApplyTaskOperationsRequest descriptor");
    let request_fields = request
        .fields()
        .map(|field| field.name().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(
        request_fields,
        ["operations", "response_max_bytes", "creation_header"]
    );
    let limit = request.get_field_by_name("response_max_bytes").unwrap();
    assert_eq!(limit.number(), 2);
    assert_eq!(limit.kind(), prost_reflect::Kind::Uint64);

    let response = pool
        .get_message_by_name("novarocks.ApplyTaskOperationsResponse")
        .expect("ApplyTaskOperationsResponse descriptor");
    let response_fields = response
        .fields()
        .map(|field| field.name().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(
        response_fields,
        vec!["receipts".to_owned(), "header_receipt".to_owned()],
        "a batch response has no shared outcome, revision, or digest"
    );

    // Every item carries its own envelope, so a batch cannot impose one
    // deadline or one identity on all of them.
    let operation = pool
        .get_message_by_name("novarocks.TaskOperation")
        .expect("TaskOperation descriptor");
    assert_eq!(
        operation
            .get_field_by_name("envelope")
            .expect("per-item envelope")
            .kind()
            .as_message()
            .expect("TaskOperationEnvelope message")
            .full_name(),
        "novarocks.TaskOperationEnvelope"
    );
}

/// The creation header installs the shared facts together, and it
/// deliberately does not carry an expected task manifest or a task set digest.
#[test]
fn creation_header_installs_shared_facts_without_a_task_manifest_or_digest() {
    let pool =
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("protocol descriptor set must decode");
    let establish = pool
        .get_message_by_name("novarocks.NodeExecutionCreationHeader")
        .expect("NodeExecutionCreationHeader descriptor");
    for required in [
        "node_execution",
        "statement",
        "background",
        "catalog_assignment",
        "initial_runtime_filter",
        "initial_credential",
        "envelope",
        "query_options",
    ] {
        assert!(
            establish.get_field_by_name(required).is_some(),
            "header must install {required} atomically"
        );
    }
    for forbidden in [
        "catalog_set",
        "expected_task_keys",
        "expected_task_identities",
        "task_set_digest",
        "init_digest",
        "pre_start_timeout_ms",
        "report_endpoint",
        "query_deadline_unix_ms",
    ] {
        assert!(
            establish.get_field_by_name(forbidden).is_none(),
            "establish must not carry {forbidden}"
        );
    }

    let release = pool
        .get_message_by_name("novarocks.ReleaseNodeExecutionRequest")
        .expect("ReleaseNodeExecutionRequest descriptor");
    let release_fields = release
        .fields()
        .map(|field| field.name().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(
        release_fields,
        vec!["node_execution".to_owned()],
        "release is the coordinator's closure statement, not a manifest"
    );
}

#[test]
fn retired_operation_fields_stay_reserved_and_receipts_remain_correlated() {
    let pool = DescriptorPool::decode(FILE_DESCRIPTOR_SET).unwrap();
    for (message, tag, name) in [
        ("NodeExecutionCreationHeader", 5, "initial_lease"),
        ("NodeExecutionCreationHeader", 8, "admission_ticket_id"),
        ("UpdateNodeExecutionRequest", 1, "establish"),
        ("UpdateNodeExecutionRequest", 3, "renew_lease"),
        ("TaskOperation", 8, "acquire_participation_admission_ticket"),
        ("TaskOperation", 9, "quiesce_participation"),
        ("TaskControlOperation", 2, "renew_lease"),
        ("TaskControlOperation", 6, "quiesce_participation"),
        ("ReleaseNodeExecutionAck", 5, "runtime_filter"),
        ("TaskOperationVerdict", 10, "participation_admission_ticket"),
        ("TaskOperationVerdict", 11, "quiesce_participation"),
    ] {
        let message = pool
            .get_message_by_name(&format!("novarocks.{message}"))
            .unwrap();
        assert!(message.reserved_ranges().any(|range| range.contains(&tag)));
        assert!(message.reserved_names().any(|reserved| reserved == name));
    }
    let advance = pool
        .get_message_by_name("novarocks.UpdateNodeExecutionRequest")
        .unwrap();
    assert_eq!(advance.fields().count(), 1);
    assert_eq!(
        advance
            .get_field_by_name("advance_domain")
            .unwrap()
            .number(),
        2
    );
    let receipt = pool
        .get_message_by_name("novarocks.TaskOperationReceipt")
        .expect("task operation receipt descriptor");
    assert_eq!(receipt.fields().count(), 3);
    let operation_id = receipt
        .get_field_by_name("operation_id")
        .expect("exact request identity");
    assert_eq!(operation_id.number(), 1);
    assert!(operation_id.containing_oneof().is_none());
    for (name, number) in [("verdict", 2), ("domain_failure", 3)] {
        let field = receipt
            .get_field_by_name(name)
            .expect("explicit receipt branch");
        assert_eq!(field.number(), number);
        assert_eq!(
            field
                .containing_oneof()
                .expect("mandatory result sum")
                .name(),
            "result"
        );
    }
}

#[test]
fn type_desc_is_only_an_explicit_complete_binding_reference() {
    let pool = DescriptorPool::decode(FILE_DESCRIPTOR_SET).unwrap();
    let desc = pool
        .get_message_by_name("novarocks.common.TypeDesc")
        .unwrap();
    assert_eq!(desc.fields().count(), 1);
    let binding = desc.get_field_by_name("value_binding_id").unwrap();
    assert_eq!(binding.number(), 5);
    assert!(binding.supports_presence());
    let definition = desc.descriptor_proto();
    assert_eq!(definition.oneof_decl.len(), 1);
    assert_eq!(
        definition.oneof_decl[0].name.as_deref(),
        Some("_value_binding_id")
    );
    for name in ["scalar", "list", "map", "strct"] {
        assert!(desc.get_field_by_name(name).is_none());
        assert!(
            definition
                .reserved_name
                .iter()
                .any(|reserved| reserved == name)
        );
    }
    for number in 1..=4 {
        assert!(
            definition
                .reserved_range
                .iter()
                .any(|range| range.start.is_some_and(|start| start <= number)
                    && range.end.is_some_and(|end| number < end))
        );
    }
}

#[test]
fn membership_and_create_outcomes_reserve_retired_names_and_numbers() {
    let pool = DescriptorPool::decode(FILE_DESCRIPTOR_SET).unwrap();
    for message in [
        "novarocks.ResultSupportGeometry",
        "novarocks.BoundedRootSupport",
    ] {
        assert!(pool.get_message_by_name(message).is_none());
    }
    let member = pool
        .get_message_by_name("novarocks.WorkerProcessDescriptor")
        .unwrap();
    for (number, name) in [(6, "preparing_positions"), (7, "bounded_root_support")] {
        assert!(
            member
                .reserved_ranges()
                .any(|range| range.contains(&number))
        );
        assert!(member.reserved_names().any(|reserved| reserved == name));
    }
    for (number, name) in [
        (8, "control_endpoint"),
        (9, "catalog_manifest"),
        (10, "node_version"),
    ] {
        assert_eq!(member.get_field_by_name(name).unwrap().number(), number);
    }
    let outcome = pool
        .get_enum_by_name("novarocks.TaskOperationOutcome")
        .unwrap();
    assert!(outcome.reserved_ranges().any(|range| range.contains(&20)));
    assert!(
        outcome
            .reserved_names()
            .any(|name| name == "TASK_OPERATION_OUTCOME_PREPARATION_BUSY")
    );
}

#[test]
fn split_progress_is_per_node_and_independent_of_the_delivery_receipt() {
    let pool = DescriptorPool::decode(FILE_DESCRIPTOR_SET).unwrap();
    let status = pool.get_message_by_name("novarocks.TaskStatus").unwrap();
    let progress = status.get_field_by_name("split_progress").unwrap();
    assert!(progress.is_list());
    let node = pool.get_message_by_name("novarocks.SplitProgress").unwrap();
    for name in ["received_through", "dequeued_through"] {
        assert!(node.get_field_by_name(name).unwrap().supports_presence());
    }
    let resources = pool
        .get_message_by_name("novarocks.TaskResourceFacts")
        .unwrap();
    assert!(resources.reserved_ranges().any(|range| range.contains(&1)));
    assert!(
        resources
            .reserved_names()
            .any(|name| name == "queued_splits")
    );
    assert!(
        pool.get_message_by_name("novarocks.TaskSplitPlanNodeReceipt")
            .unwrap()
            .get_field_by_name("queued_splits")
            .is_some()
    );
}

#[test]
fn shared_runtime_filter_diagnostics_do_not_travel_on_release_or_subscription() {
    let pool = DescriptorPool::decode(FILE_DESCRIPTOR_SET).unwrap();
    let service = pool.get_service_by_name("novarocks.WorkerService").unwrap();
    let read = service
        .methods()
        .find(|method| method.name() == "GetFinalNodeExecutionInfo")
        .unwrap();
    assert!(!read.is_client_streaming());
    assert!(!read.is_server_streaming());
    assert_eq!(
        read.input().full_name(),
        "novarocks.GetFinalNodeExecutionInfoRequest"
    );
    assert_eq!(
        read.output().full_name(),
        "novarocks.GetFinalNodeExecutionInfoResponse"
    );
    for name in ["ReleaseNodeExecutionAck", "TaskStatusStreamEvent"] {
        let message = pool
            .get_message_by_name(&format!("novarocks.{name}"))
            .unwrap();
        assert!(
            message.fields().all(|field| field
                .kind()
                .as_message()
                .is_none_or(|value| value.full_name()
                    != "novarocks.QueryTerminalProfileContributionTelemetry"))
        );
    }
}
