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

use super::*;
use crate::persistence::test_support::{
    MvDocumentFixture, aggregate_contract, fixture_type, physical, sample_definition,
};
use crate::persistence::validation::runtime::RuntimeInterpretationFacts;
use novarocks_query::persisted_query_definition::{
    PersistedQueryDefinition, PersistedQueryDialect,
};

fn field_id(value: u8) -> FieldIdentity {
    FieldIdentity::try_new(vec![value]).unwrap()
}

fn branch_id(value: u8) -> BranchIdentity {
    BranchIdentity::try_new(vec![value]).unwrap()
}

fn state_slot_id(value: u8) -> StateSlotIdentity {
    StateSlotIdentity::try_new(vec![value]).unwrap()
}

fn aggregate_id(value: u8) -> AggregateIdentity {
    AggregateIdentity::try_new(vec![value]).unwrap()
}

fn apply_key_id(value: u8) -> ApplyKeyIdentity {
    ApplyKeyIdentity::try_new(vec![value]).unwrap()
}

fn sample_interpretation(definition: &EncodedDocument) -> InterpretationDocument {
    let mut interpretation = MvDocumentFixture::branch_layout().interpretation;
    interpretation.definition_revision = definition.revision();
    interpretation
}

fn retraction_count_interpretation(definition: &EncodedDocument) -> InterpretationDocument {
    let mut interpretation = MvDocumentFixture::branch_layout()
        .with_retraction_count()
        .interpretation;
    interpretation.definition_revision = definition.revision();
    interpretation
}

fn sample_configuration() -> ConfigurationDocument {
    MvDocumentFixture::branch_layout().configuration
}

#[test]
fn current_query_runtime_maps_purely_without_reprinting_sql() {
    let runtime = PersistedQueryDefinition::new(
        "/* keep */ SELECT  amount FROM orders -- keep\n",
        PersistedQueryDialect::Trino,
        "ice",
        "sales",
    )
    .expect("runtime query");
    let source = QuerySource::try_from(runtime.clone()).expect("document source");
    assert_eq!(source.effective_sql, runtime.raw_query_source);
    assert_eq!(
        PersistedQueryDefinition::try_from(source).expect("runtime projection"),
        runtime
    );
}

#[test]
fn neutral_runtime_facts_exhaustively_rebuild_interpretation() {
    let interpretation = MvDocumentFixture::branch_layout().interpretation;
    let runtime_interpretation = RuntimeInterpretationFacts::from(&interpretation);
    let rebuilt_interpretation =
        InterpretationDocument::try_from(runtime_interpretation).expect("rebuilt interpretation");
    assert_eq!(rebuilt_interpretation, interpretation);
    encode_interpretation(&rebuilt_interpretation).expect("validated rebuilt interpretation");
}

#[test]
fn target_partition_fields_roundtrip_in_connector_order_and_validate_arguments() {
    let definition = encode_definition(&sample_definition()).unwrap();
    let mut interpretation = sample_interpretation(&definition);
    interpretation.target.partition_fields = vec![
        TargetPartitionFieldBinding {
            partition_field_id: field_id(90),
            source_target_field_id: field_id(31),
            transform: TargetPartitionTransform::Bucket { num_buckets: 8 },
        },
        TargetPartitionFieldBinding {
            partition_field_id: field_id(91),
            source_target_field_id: field_id(34),
            transform: TargetPartitionTransform::Void,
        },
    ];
    let encoded = encode_interpretation(&interpretation).unwrap();
    assert_eq!(
        decode_interpretation(encoded.as_bytes()).unwrap(),
        interpretation
    );
    interpretation.target.partition_fields.reverse();
    let reordered = encode_interpretation(&interpretation).unwrap();
    assert_ne!(encoded.as_bytes(), reordered.as_bytes());
    interpretation.target.partition_fields[0].transform =
        TargetPartitionTransform::Truncate { width: 0 };
    assert!(encode_interpretation(&interpretation).is_err());
}

#[test]
fn definition_interpretation_configuration_round_trip_with_exact_references() {
    let definition = sample_definition();
    let encoded_definition = encode_definition(&definition).expect("encode definition");
    assert_eq!(
        decode_definition(encoded_definition.as_bytes()).expect("decode definition"),
        definition
    );

    let interpretation = sample_interpretation(&encoded_definition);
    let encoded_interpretation =
        encode_interpretation(&interpretation).expect("encode interpretation");
    assert_eq!(
        decode_interpretation(encoded_interpretation.as_bytes()).expect("decode interpretation"),
        interpretation
    );

    let configuration = sample_configuration();
    let encoded_configuration = encode_configuration(&configuration).expect("encode configuration");
    assert_eq!(
        decode_configuration(encoded_configuration.as_bytes()).expect("decode configuration"),
        configuration
    );

    let fixture = MvDocumentFixture::branch_layout();
    crate::persistence::validation::validate_binding_interpretation(
        &fixture.binding,
        encoded_definition.revision(),
        &interpretation,
        &fixture.mapping,
    )
    .expect("interpretation references the exact definition");
}

#[test]
fn wire_preflight_rejects_tag_order_nonminimal_varints_and_illegal_bool() {
    // The definition's created_at_ms field appears before its lower-numbered
    // format-version field, so both tags are known but out of order.
    let noncanonical_tags = [0x30, 0x01, 0x08, 0x01];
    let error = decode_definition(&noncanonical_tags)
        .expect_err("descending field tags must fail before prost decode");
    assert!(error.to_string().contains("canonical tag order"));

    // Field-one tag 8 is encoded with an unnecessary continuation byte.
    let nonminimal_tag = [0x88, 0x00, 0x03];
    let error = decode_configuration(&nonminimal_tag)
        .expect_err("nonminimal field tag must fail before prost decode");
    assert!(error.to_string().contains("non-minimal varint"));

    // Version 3 is encoded as 0x83 0x00 instead of its one-byte form.
    let nonminimal_value = [0x08, 0x83, 0x00];
    let error = decode_configuration(&nonminimal_value)
        .expect_err("nonminimal scalar must fail before prost decode");
    assert!(error.to_string().contains("non-minimal varint"));

    let illegal_bool = [0x20, 0x02];
    let error = wire::preflight(&illegal_bool, wire::Schema::OutputBinding)
        .expect_err("boolean values outside zero and one must fail before prost decode");
    assert!(error.to_string().contains("illegal value 2"));
}

#[test]
fn a_branch_aggregate_names_the_branch_it_computed() {
    let definition = encode_definition(&sample_definition()).expect("definition");
    let interpretation = sample_interpretation(&definition);
    let encoded = encode_interpretation(&interpretation).expect("interpretation");
    let restored = decode_interpretation(encoded.as_bytes()).expect("restored");

    assert_eq!(
        restored.aggregates[0].branch_id, interpretation.aggregates[0].branch_id,
        "the branch survives the round trip; it is the only thing that tells two branches' \
         stored states apart once they share a column"
    );
    assert!(restored.aggregates[0].branch_id.is_some());
}

#[test]
fn an_aggregate_on_a_union_view_must_name_its_branch() {
    let definition = encode_definition(&sample_definition()).expect("definition");
    let mut interpretation = sample_interpretation(&definition);
    interpretation.aggregates[0].branch_id = None;

    let error = encode_interpretation(&interpretation)
        .expect_err("an unattributed state on a UNION view is not encodable");

    assert!(error.to_string().contains("names no branch"), "{error}");
}

#[test]
fn an_aggregate_may_not_name_a_branch_the_view_does_not_declare() {
    let definition = encode_definition(&sample_definition()).expect("definition");
    let mut interpretation = sample_interpretation(&definition);
    interpretation.aggregates[0].branch_id = Some(branch_id(99));

    let error = encode_interpretation(&interpretation)
        .expect_err("a branch nothing declares cannot own a state");

    assert!(
        error.to_string().contains("unknown UNION branch"),
        "{error}"
    );
}

#[test]
fn avg_state_slots_and_union_branch_identity_survive_round_trip() {
    let definition = encode_definition(&sample_definition()).expect("definition");
    let interpretation = sample_interpretation(&definition);
    let encoded = encode_interpretation(&interpretation).expect("interpretation");
    let restored = decode_interpretation(encoded.as_bytes()).expect("restored");
    assert_eq!(restored.state_slots.len(), 2);
    assert!(
        restored
            .state_slots
            .iter()
            .any(|slot| slot.role == StateRole::AvgSum)
    );
    assert!(
        restored
            .state_slots
            .iter()
            .any(|slot| slot.role == StateRole::AvgCount)
    );
    assert_eq!(
        restored
            .branches
            .iter()
            .map(|branch| branch.branch_id.clone())
            .collect::<Vec<_>>(),
        vec![branch_id(61), branch_id(62)]
    );
}

#[test]
fn aggregate_state_roles_are_exhaustive_for_avg_and_forbidden_elsewhere() {
    let definition = encode_definition(&sample_definition()).expect("definition");

    let mut reversed_avg = sample_interpretation(&definition);
    reversed_avg.aggregates[0].state_slot_ids.reverse();
    let error =
        encode_interpretation(&reversed_avg).expect_err("AVG state must be sum followed by count");
    assert!(error.to_string().contains("exactly one sum slot"));

    let mut non_avg = sample_interpretation(&definition);
    non_avg.aggregates[0].function_identity = "sum".to_string();
    non_avg.aggregates[0].semantic_contract = Some(aggregate_contract("sum"));
    let error =
        encode_interpretation(&non_avg).expect_err("non-AVG aggregate cannot consume AVG roles");
    assert!(error.to_string().contains("non-AVG"));

    let mut aliased_avg = sample_interpretation(&definition);
    aliased_avg.state_slots[0].target_field_id = field_id(32);
    let error = encode_interpretation(&aliased_avg)
        .expect_err("AVG sum and count state require independent target fields");
    assert!(
        error
            .to_string()
            .contains("distinct physical target fields")
    );
}

#[test]
fn canonical_internal_count_owns_the_automatic_retraction_count_state() {
    let definition = encode_definition(&sample_definition()).expect("definition");
    let interpretation = retraction_count_interpretation(&definition);

    assert_eq!(
        internal_retraction_count_aggregate_identity().as_bytes(),
        b"novarocks.mv.internal.aggregate.retraction-count.v1"
    );

    let encoded = encode_interpretation(&interpretation).expect("canonical internal owner");
    let restored =
        decode_interpretation(encoded.as_bytes()).expect("canonical internal owner round trip");
    let internal = restored
        .aggregates
        .iter()
        .find(|aggregate| aggregate.aggregate_id == internal_retraction_count_aggregate_identity())
        .expect("canonical internal aggregate");
    assert_eq!(
        internal.function_identity,
        INTERNAL_RETRACTION_COUNT_FUNCTION_IDENTITY
    );
    assert!(internal.source_fields.is_empty());
    assert_eq!(internal.state_slot_ids, vec![state_slot_id(42)]);
}

#[test]
fn automatic_retraction_count_state_requires_its_canonical_internal_owner() {
    let definition = encode_definition(&sample_definition()).expect("definition");

    let mut missing_owner = retraction_count_interpretation(&definition);
    missing_owner.aggregates.pop();
    let error = encode_interpretation(&missing_owner)
        .expect_err("automatic retraction state requires its canonical owner");
    assert!(
        error
            .to_string()
            .contains("requires the canonical internal count aggregate owner")
    );

    let mut shared_by_user = retraction_count_interpretation(&definition);
    shared_by_user.aggregates[0]
        .state_slot_ids
        .push(state_slot_id(42));
    let error = encode_interpretation(&shared_by_user)
        .expect_err("a user aggregate cannot share the internal state");
    assert!(
        error
            .to_string()
            .contains("only the canonical internal retraction-count aggregate")
    );

    let mut internal_owns_normal_state = retraction_count_interpretation(&definition);
    internal_owns_normal_state.aggregates[1]
        .state_slot_ids
        .push(state_slot_id(41));
    let error = encode_interpretation(&internal_owns_normal_state)
        .expect_err("the internal owner cannot own a normal state");
    assert!(
        error
            .to_string()
            .contains("must be COUNT(*) and own exactly its automatic retraction-count state slot")
    );

    let mut multiple_automatic_states = retraction_count_interpretation(&definition);
    multiple_automatic_states.state_slots.push(StateSlot {
        slot_id: state_slot_id(43),
        target_field_id: field_id(36),
        source_type: fixture_type("bigint"),
        nullable: false,
        role: StateRole::RetractionCount,
        encoding: StateEncoding::NativeColumnV1,
    });
    multiple_automatic_states.target.fields.push(physical(
        PhysicalFieldLogicalIdentity::State(state_slot_id(43)),
        36,
        "bigint",
        false,
    ));
    let error = encode_interpretation(&multiple_automatic_states)
        .expect_err("only one automatic retraction state is permitted");
    assert!(
        error
            .to_string()
            .contains("contains more than one automatic retraction-count state slot")
    );
}

#[test]
fn canonical_internal_owner_is_forbidden_without_an_automatic_state() {
    let definition = encode_definition(&sample_definition()).expect("definition");
    let mut interpretation = retraction_count_interpretation(&definition);
    interpretation
        .state_slots
        .retain(|slot| slot.slot_id != state_slot_id(42));
    interpretation.target.fields.retain(|field| {
        !matches!(
            field.logical_identity,
            PhysicalFieldLogicalIdentity::State(ref slot_id) if slot_id == &state_slot_id(42)
        )
    });
    interpretation.aggregates[1].state_slot_ids = vec![state_slot_id(41)];
    let error = encode_interpretation(&interpretation)
        .expect_err("internal aggregate without automatic state must fail");
    assert!(
        error
            .to_string()
            .contains("requires an automatic retraction-count state slot")
    );
}

#[test]
fn user_count_without_automatic_retraction_state_remains_normal() {
    let definition = encode_definition(&sample_definition()).expect("definition");
    let mut interpretation = sample_interpretation(&definition);
    interpretation.state_slots = vec![StateSlot {
        slot_id: state_slot_id(41),
        target_field_id: field_id(32),
        source_type: fixture_type("binary"),
        nullable: false,
        role: StateRole::Single,
        encoding: StateEncoding::NativeColumnV1,
    }];
    interpretation.aggregates = vec![AggregateInterpretation {
        aggregate_id: aggregate_id(51),
        function_identity: "count".to_string(),
        semantic_contract: Some(aggregate_contract("count")),
        binding_signature: Some(Bytes::from_static(b"fixture-count")),
        source_fields: Vec::new(),
        state_slot_ids: vec![state_slot_id(41)],
        branch_id: Some(branch_id(61)),
    }];
    interpretation.target.fields.retain(|field| {
        !matches!(
            field.logical_identity,
            PhysicalFieldLogicalIdentity::State(ref slot_id) if slot_id == &state_slot_id(42)
        )
    });
    let state = interpretation
        .target
        .fields
        .iter_mut()
        .find(|field| {
            matches!(
                field.logical_identity,
                PhysicalFieldLogicalIdentity::State(ref slot_id) if slot_id == &state_slot_id(41)
            )
        })
        .expect("normal count state binding");
    state.target_field_id = field_id(32);
    state.source_type = fixture_type("binary");
    state.nullable = false;

    encode_interpretation(&interpretation)
        .expect("a user COUNT(*) remains a normal aggregate without the internal owner");
}

#[test]
fn physical_logical_identity_kind_and_apply_key_must_match_exactly() {
    let definition = encode_definition(&sample_definition()).expect("definition");
    let mut interpretation = sample_interpretation(&definition);
    let apply_key = interpretation
        .target
        .fields
        .iter_mut()
        .find(|field| {
            matches!(
                field.logical_identity,
                PhysicalFieldLogicalIdentity::ApplyKey(_)
            )
        })
        .expect("apply-key binding");
    apply_key.logical_identity = PhysicalFieldLogicalIdentity::ApplyKey(apply_key_id(99));
    let error = encode_interpretation(&interpretation)
        .expect_err("apply-key bytes from another logical identity must not be interchangeable");
    assert!(error.to_string().contains("exactly match"));

    let mut interpretation = sample_interpretation(&definition);
    interpretation.target.fields[0].logical_identity =
        PhysicalFieldLogicalIdentity::State(state_slot_id(21));
    let error = encode_interpretation(&interpretation)
        .expect_err("same bytes under a different logical kind must not bind an output");
    assert!(error.to_string().contains("unknown state slot"));
}

#[test]
fn strict_wire_rejects_unknown_duplicate_missing_and_unknown_enum() {
    let encoded = encode_configuration(&sample_configuration()).expect("configuration");

    let mut unknown_field = encoded.as_bytes().to_vec();
    unknown_field.extend_from_slice(&[0x98, 0x06, 0x01]); // field 99, varint 1
    assert!(matches!(
        decode_configuration(&unknown_field),
        Err(PersistenceCodecError::MalformedWire(_))
    ));

    let mut duplicate_format = vec![0x08, 0x01];
    duplicate_format.extend_from_slice(encoded.as_bytes());
    assert!(matches!(
        decode_configuration(&duplicate_format),
        Err(PersistenceCodecError::MalformedWire(_))
    ));

    let legacy_schedule_fields = [0x08, 0x01, 0x10, 0x01, 0x18, 0x00];
    assert!(matches!(
        decode_configuration(&legacy_schedule_fields),
        Err(PersistenceCodecError::MalformedWire(_))
    ));

    let unknown_version = super::proto::ConfigurationDocument {
        format_version: Some(99),
    }
    .encode_to_vec();
    assert!(matches!(
        decode_configuration(&unknown_version),
        Err(PersistenceCodecError::UnknownFormatVersion { .. })
    ));

    let definition = encode_definition(&sample_definition()).expect("definition");
    let mut interpretation_dto = interpretation_to_proto(&sample_interpretation(&definition));
    interpretation_dto.state_slots[0].encoding = Some(99);
    assert!(matches!(
        decode_interpretation(&interpretation_dto.encode_to_vec()),
        Err(PersistenceCodecError::UnknownEnum {
            field: "interpretation.state_slot.encoding",
            ..
        })
    ));
}

#[test]
fn stale_definition_revision_is_rejected_by_the_interpretation_graph() {
    let fixture = MvDocumentFixture::branch_layout();
    let interpretation = fixture.interpretation;
    assert!(
        crate::persistence::validation::validate_binding_interpretation(
            &fixture.binding,
            DocumentRevision::from_canonical_bytes(b"stale"),
            &interpretation,
            &fixture.mapping,
        )
        .is_err()
    );
}

#[test]
fn created_time_changes_document_revision_and_preserves_query() {
    let original = sample_definition();
    let mut later = original.clone();
    later.created_at_ms += 1;
    let first = encode_definition(&original).unwrap();
    let second = encode_definition(&later).unwrap();
    assert_ne!(first.revision(), second.revision());
    let decoded = decode_definition(second.as_bytes()).unwrap();
    assert_eq!(decoded.query, original.query);
    assert_eq!(decoded.created_at_ms, later.created_at_ms);
}

#[test]
fn definition_time_is_a_required_wire_fact() {
    let encoded = encode_definition(&sample_definition()).unwrap();
    let mut dto = super::proto::DefinitionDocument::decode(encoded.as_bytes()).unwrap();
    dto.created_at_ms = None;
    assert!(matches!(
        decode_definition(&dto.encode_to_vec()),
        Err(PersistenceCodecError::MissingField(_))
    ));
}

#[test]
fn definition_encodes_trino_and_rejects_the_legacy_dialect_discriminant() {
    let definition = sample_definition();
    let encoded = encode_definition(&definition).unwrap();
    let mut dto = super::proto::DefinitionDocument::decode(encoded.as_bytes()).unwrap();
    assert_eq!(dto.query.as_ref().unwrap().dialect, Some(2));
    assert_eq!(decode_definition(encoded.as_bytes()).unwrap(), definition);
    dto.query.as_mut().unwrap().dialect = Some(1);
    assert!(matches!(
        decode_definition(&dto.encode_to_vec()),
        Err(PersistenceCodecError::UnknownEnum {
            field: "definition.query.dialect",
            value: 1
        })
    ));
}

#[test]
fn large_definition_roundtrips_exact_utf8_sql_without_a_byte_quota() {
    let mut fixture = crate::persistence::test_support::union_all_keyed_projection_fixture(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "large_utf8"),
        Some(17),
        2,
        2,
        1,
    );
    fixture
        .definition
        .query
        .effective_sql
        .push_str(&format!(" /*{}*/", "容量".repeat(12_000)));
    let expected_source = fixture.definition.query.effective_sql.clone();
    assert!(expected_source.len() > 65_536);
    let definition =
        build_definition(fixture.definition.created_at_ms, fixture.definition.query).unwrap();
    let bytes = encode_definition(&definition).unwrap();
    assert!(bytes.as_bytes().len() > 65_536);
    let decoded = decode_definition(bytes.as_bytes()).unwrap();
    assert_eq!(
        decoded.query.effective_sql.as_bytes(),
        expected_source.as_bytes()
    );
    assert_eq!(decoded, definition);
    assert_eq!(
        encode_definition(&decoded).unwrap().as_bytes(),
        bytes.as_bytes()
    );
}

#[test]
fn valid_binding_with_many_outputs_and_source_fields_roundtrips() {
    let fixture = crate::persistence::test_support::union_all_keyed_projection_fixture(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "wide_definition"),
        Some(17),
        2,
        4_100,
        1,
    );
    let fixture = fixture.build().unwrap();
    assert!(fixture.binding().outputs.len() > 4_096);
    let bytes = keyed::encode_binding(fixture.binding()).unwrap();
    let decoded = keyed::decode_binding(bytes.as_bytes()).unwrap();
    assert_eq!(&decoded, fixture.binding());
    assert_eq!(
        keyed::encode_binding(&decoded).unwrap().as_bytes(),
        bytes.as_bytes()
    );
}

#[test]
fn keyed_aggregate_publication_checks_state_format() {
    use crate::persistence::aggregate_bindings::validate_published_aggregate_contracts;
    use arrow_schema::DataType;
    use novarocks_aggregate_functions::AggregateFunctions;
    use novarocks_functions::FunctionArgument;
    use novarocks_functions::FunctionBindingRequest;
    use novarocks_functions::FunctionKind;
    use novarocks_functions::FunctionValueType;
    use novarocks_functions::PersistentAggregateContract;
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }

    let definition = encode_definition(&sample_definition()).unwrap();
    let mut legacy = retraction_count_interpretation(&definition);
    legacy.aggregates[0].function_identity = "max".to_owned();
    let mut missing_signature = legacy.clone();
    missing_signature.aggregates[0].binding_signature = None;
    assert!(keyed::encode_view_interpretation(&missing_signature).is_err());

    let args = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Float64, true),
        constant: None,
    }];
    let catalogue = &novarocks_functions::testkit::bundle_metadata(&[&AggregateFunctions]);
    let bound = catalogue
        .resolve_bound_user(
            "max",
            FunctionKind::Aggregate,
            FunctionBindingRequest {
                arguments: &args,
                logical_argument_count: 1,
                expected_result_type: None,
            },
            &Control,
        )
        .unwrap();
    let selected = PersistentAggregateContract::from_binding(&bound).unwrap();
    let mut previous = selected.clone();
    previous.state_format =
        novarocks_functions::AggregateStateFormatIdentity::try_new("legacy-state-v1").unwrap();
    legacy.aggregates[0].semantic_contract = Some(previous);
    let bytes = keyed::encode_view_interpretation(&legacy).unwrap();
    let decoded = keyed::decode_view_interpretation(bytes.as_bytes()).unwrap();
    assert_eq!(decoded.state_slots, legacy.state_slots);
    let refusal = validate_published_aggregate_contracts(&decoded, catalogue).unwrap_err();
    assert!(refusal.contains("legacy-state-v1"));

    let mut previous_overload = selected.clone();
    previous_overload.overload =
        novarocks_functions::FunctionOverloadId::try_new("builtin.aggregate/max/unsupported")
            .unwrap();
    legacy.aggregates[0].semantic_contract = Some(previous_overload);
    let bytes = keyed::encode_view_interpretation(&legacy).unwrap();
    let decoded = keyed::decode_view_interpretation(bytes.as_bytes()).unwrap();
    let refusal = validate_published_aggregate_contracts(&decoded, catalogue).unwrap_err();
    assert!(refusal.contains("no longer admitted"));

    legacy.aggregates[0].semantic_contract = Some(selected);
    let bytes = keyed::encode_view_interpretation(&legacy).unwrap();
    let decoded = keyed::decode_view_interpretation(bytes.as_bytes()).unwrap();
    assert_eq!(decoded, legacy);
    validate_published_aggregate_contracts(&decoded, catalogue).unwrap();

    let mut builder = novarocks_functions::EngineFunctionCatalogBuilder::new();
    builder
        .register(
            catalogue
                .definition("count", FunctionKind::Aggregate)
                .unwrap()
                .clone(),
        )
        .unwrap();
    let count_only = builder.seal().unwrap();
    let refusal = validate_published_aggregate_contracts(&decoded, &count_only).unwrap_err();
    assert!(refusal.contains("MV aggregate max requires a full rebuild"));
    let mut internal_only = decoded;
    let public = internal_only.aggregates.remove(0);
    assert_eq!(internal_only.aggregates.len(), 1);
    validate_published_aggregate_contracts(&internal_only, &count_only).unwrap();
    internal_only.aggregates[0].aggregate_id = public.aggregate_id;
    let refusal = validate_published_aggregate_contracts(&internal_only, catalogue).unwrap_err();
    assert!(refusal.contains("has no selected state binding"));
}

#[test]
fn legacy_non_aggregate_interpretation_decodes_and_differs_from_new_content_layout() {
    use crate::persistence::keyed_documents::build_view_keyed_versions;
    use crate::persistence::rebuild_classification::{
        CurrentBinding, RebuildEvidence, ReplacementEvidence, classify_current_binding,
    };
    use crate::persistence::test_support::union_all_keyed_projection_fixture;
    use crate::product::MvTarget;

    let fixture = union_all_keyed_projection_fixture(
        MvTarget::from_parts(Some("ice"), "sales", "mv"),
        None,
        2,
        2,
        5,
    )
    .build()
    .unwrap();
    let current = fixture.versions();
    let mut old = fixture.interpretation().clone();
    let synthetic = MvDocumentFixture::branch_layout().interpretation;
    old.apply_key = synthetic.apply_key;
    old.apply_key.as_mut().unwrap().kind = ApplyKeyKind::BaseRowId;
    old.branches = synthetic.branches;
    for (branch, id) in old.branches.iter_mut().zip([1, 2]) {
        branch.relation_occurrence_ids = vec![id];
        branch.output_ids = old.outputs.iter().map(|o| o.output_id.clone()).collect();
    }
    old.target
        .fields
        .extend(synthetic.target.fields.into_iter().filter(|field| {
            matches!(
                field.logical_identity,
                PhysicalFieldLogicalIdentity::ApplyKey(_) | PhysicalFieldLogicalIdentity::Branch(_)
            )
        }));
    let legacy = build_view_keyed_versions(
        &old,
        fixture.binding().clone(),
        current.mapping_document.clone(),
        None,
    )
    .unwrap();
    let bytes = legacy.interpretation.content();
    let mut content = keyed::decode_view_interpretation(bytes).unwrap();
    assert_eq!(content.apply_key_kind(), Some(ApplyKeyKind::BaseRowId));
    assert!(!content.is_aggregate());
    assert!(crate::persistence::validation::validate_new_interpretation(&content).is_err());

    content.apply_key = None;
    assert!(keyed::encode_view_interpretation(&content).is_err());
    content.branches.clear();
    content.target.fields.retain(|field| {
        !matches!(
            field.logical_identity,
            PhysicalFieldLogicalIdentity::ApplyKey(_) | PhysicalFieldLogicalIdentity::Branch(_)
        )
    });
    assert_eq!(&content, fixture.interpretation());
    let current_l = keyed::decode_view_interpretation(current.interpretation.content()).unwrap();
    assert!(current_l.apply_key.is_none());
    assert!(current_l.branches.is_empty());
    assert!(crate::persistence::validation::validate_new_interpretation(&current_l).is_ok());
    assert_eq!(
        classify_current_binding::<String>(
            RebuildEvidence::from(&legacy),
            Ok(ReplacementEvidence::Complete(RebuildEvidence::from(
                current
            ))),
        )
        .unwrap(),
        CurrentBinding::FullRefresh
    );
}

#[test]
fn view_binding_has_no_legacy_publication_count() {
    let facts = crate::persistence::test_support::sample_keyed_projection(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(17),
    );
    let mut b = facts.binding().clone();
    let source = b.occurrences.first().unwrap().clone();
    for size in [65_535, 65_536] {
        b.occurrences = (1..=size)
            .map(|id: u32| {
                let mut occurrence = source.clone();
                occurrence.occurrence_id = id;
                occurrence.facts.occurrence = bytes::Bytes::copy_from_slice(&id.to_be_bytes());
                occurrence
            })
            .collect();
        let encoded = keyed::encode_binding(&b).unwrap();
        assert_eq!(
            keyed::decode_binding(encoded.as_bytes())
                .unwrap()
                .occurrences
                .len(),
            size as usize
        );
    }
    b.occurrences[0].occurrence_id = 2;
    assert!(keyed::encode_binding(&b).is_err());
    b.occurrences.clear();
    assert!(keyed::encode_binding(&b).is_err());
}
