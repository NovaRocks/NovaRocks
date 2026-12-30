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

use novarocks_proto::result as wire;
use novarocks_result_types::{
    ClientPresentationFamily, ClientRenderSchema, RenderColumn, RenderField, RenderPresentation,
    RenderType, TrinoJsonFacts,
};
use novarocks_rpc_codec::resource_preflight::check_client_render_schema;
use novarocks_rpc_codec::{FieldPath, root_result};
use prost::Message;

fn scalar_and_list(render_type: RenderType) -> ClientRenderSchema {
    let scalar = RenderField {
        render_type,
        presentation: RenderPresentation::TrinoValue,
        nullable: true,
    };
    ClientRenderSchema::try_new(
        ClientPresentationFamily::TrinoJson(TrinoJsonFacts::default()),
        vec![
            RenderColumn {
                source_ordinal: 0,
                source_slot: Some(10),
                name: "scalar".into(),
                field: scalar.clone(),
            },
            RenderColumn {
                source_ordinal: 1,
                source_slot: Some(11),
                name: "list".into(),
                field: RenderField {
                    render_type: RenderType::List(Box::new(scalar)),
                    presentation: RenderPresentation::TrinoValue,
                    nullable: false,
                },
            },
        ],
        2,
    )
    .unwrap()
}

#[test]
fn root_result_uuid_is_a_parameterless_leaf_through_preflight_and_prost() {
    let schema = scalar_and_list(RenderType::Uuid);
    let encoded = root_result::encode_client_schema(&schema).encode_to_vec();
    check_client_render_schema(&encoded).unwrap();
    let mut decoded = wire::ClientRenderSchema::decode(encoded.as_slice()).unwrap();
    assert_eq!(
        root_result::decode_client_schema(&decoded, 2, FieldPath::root("schema")).unwrap(),
        schema,
    );

    let leaf = decoded
        .field_nodes
        .iter_mut()
        .filter_map(|node| node.render_type.as_mut())
        .find(|ty| ty.kind == wire::RenderTypeKind::Uuid as i32)
        .unwrap();
    leaf.bits = 128;
    assert!(root_result::decode_client_schema(&decoded, 2, FieldPath::root("schema")).is_err());
}

#[test]
fn hyperloglog_round_trips_without_opaque_metadata() {
    let schema = scalar_and_list(RenderType::HyperLogLog);
    let encoded = root_result::encode_client_schema(&schema).encode_to_vec();
    check_client_render_schema(&encoded).unwrap();
    let mut decoded = wire::ClientRenderSchema::decode(encoded.as_slice()).unwrap();
    let path = || FieldPath::root("schema");
    assert_eq!(
        root_result::decode_client_schema(&decoded, 2, path()).unwrap(),
        schema
    );
    let leaf = decoded
        .field_nodes
        .iter_mut()
        .filter_map(|node| node.render_type.as_mut())
        .find(|ty| ty.kind == wire::RenderTypeKind::HyperLogLog as i32)
        .unwrap();
    leaf.opaque_kind = wire::OpaqueKind::Object as i32;
    assert!(root_result::decode_client_schema(&decoded, 2, path()).is_err());
}

#[test]
fn nominal_types_round_trip_distinct_render_domains() {
    use wire::RenderTypeKind as K;
    for (render, kind) in [
        (RenderType::Color, K::Color),
        (RenderType::IpAddress, K::IpAddress),
        (RenderType::QDigestBigint, K::QDigestBigint),
        (RenderType::QDigestReal, K::QDigestReal),
        (RenderType::QDigestDouble, K::QDigestDouble),
        (RenderType::TDigest, K::TDigest),
        (RenderType::SetDigest, K::SetDigest),
    ] {
        let schema = scalar_and_list(render);
        let encoded = root_result::encode_client_schema(&schema).encode_to_vec();
        check_client_render_schema(&encoded).unwrap();
        let decoded = wire::ClientRenderSchema::decode(encoded.as_slice()).unwrap();
        assert!(
            decoded
                .field_nodes
                .iter()
                .filter_map(|node| node.render_type.as_ref())
                .any(|ty| ty.kind == kind as i32)
        );
        assert_eq!(
            root_result::decode_client_schema(&decoded, 2, FieldPath::root("schema")).unwrap(),
            schema
        );
    }
}

#[test]
fn purposes_are_closed_and_profiles_explicit() {
    use novarocks_result_types::{
        FrozenRootOutput, InternalResultDomain, RootOutputContract, RootProfileId,
    };
    use novarocks_rpc_codec::ProtocolErrorKind;
    use wire::root_output_kind::Kind;
    for output in [
        FrozenRootOutput::ClientRows(scalar_and_list(RenderType::Uuid)),
        FrozenRootOutput::CountOnly,
        FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1),
        FrozenRootOutput::InternalFacts(InternalResultDomain::PreparedWriteCommitV1),
        FrozenRootOutput::InternalFacts(InternalResultDomain::DeleteVerificationV1),
    ] {
        let expected = RootOutputContract::new(RootProfileId::V1, output);
        let encoded = root_result::encode_root_contract(&expected);
        assert_eq!(
            root_result::decode_root_contract(&encoded, 2, FieldPath::root("root")).unwrap(),
            expected
        );
    }
    let path = FieldPath::root("kind");
    for kind in [None, Some(Kind::ClientRows(false))] {
        assert!(root_result::decode_kind(&wire::RootOutputKind { kind }, path.clone()).is_err());
    }
    for domain in [1, 2, 100] {
        let value = wire::RootOutputKind {
            kind: Some(Kind::InternalFacts(domain)),
        };
        let error = root_result::decode_kind(&value, path.clone()).unwrap_err();
        assert!(matches!(error.kind(), ProtocolErrorKind::InvalidValue));
        assert_eq!(error.path(), &path.clone().field("internal_facts"));
        assert_eq!(error.detail(), "unknown internal root-result domain");
    }
    for profile in [0, 2] {
        assert!(root_result::decode_profile(profile, FieldPath::root("profile")).is_err());
    }
}

#[test]
fn semantic_root_checks_client_source_width_profile_and_purpose() {
    use novarocks_result_types::{
        FrozenRootOutput, RootOutputContract, RootOutputKind, RootProfileId,
    };
    let valid = root_result::encode_root_contract(&RootOutputContract::new(
        RootProfileId::V1,
        FrozenRootOutput::ClientRows(scalar_and_list(RenderType::Uuid)),
    ));
    assert!(root_result::decode_root_contract(&valid, 1, FieldPath::root("root")).is_err());
    let mut invalid_profile = valid.clone();
    invalid_profile.profile_id = 0;
    let mut wrong_purpose = valid.clone();
    wrong_purpose.output_kind = Some(root_result::encode_kind(RootOutputKind::CountOnly));
    let mut missing = valid;
    missing.client_schema = None;
    for invalid in [invalid_profile, wrong_purpose, missing] {
        assert!(root_result::decode_root_contract(&invalid, 2, FieldPath::root("root")).is_err());
    }
}

use novarocks_rpc_codec::root_write_commit_codec::{
    WriteCommitCodecError, WriteCommitRecordHeader,
};

#[test]
fn root_records_preserve_signed_target_ordinals() {
    for target in [0, 4096, i32::MAX] {
        let header = WriteCommitRecordHeader::fragment(target, 1).unwrap();
        assert_eq!(
            WriteCommitRecordHeader::parse(&header.bytes())
                .unwrap()
                .target(),
            target
        );
    }
    assert_eq!(
        WriteCommitRecordHeader::fragment(-1, 1),
        Err(WriteCommitCodecError::Target)
    );
}
