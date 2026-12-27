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

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorReadArtifactCoverage, ConnectorReadDistribution,
    ConnectorReadInputVersion, ConnectorReadMetadataKind, ConnectorReadNullOrdering,
    ConnectorReadOrderingKey, ConnectorReadProperties, ConnectorReadPublicFacts,
    ConnectorReadSortDirection, ConnectorReadStaticFacts, ScanColumnId, testkit,
};
use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};

mod borrowed;

fn physical_schema(schema: Schema) -> Result<ConnectorReadPublicFacts, ConnectorError> {
    let logical_types = vec![ValueLogicalType::Physical; schema.fields().len()];
    ConnectorReadPublicFacts::try_new(testkit::source(), None, schema, logical_types)
}

#[test]
fn wide_source_schema_retains_every_field_and_still_refuses_invalid_shape() {
    let fields = (0..4097)
        .map(|index| Field::new(format!("v{index}"), DataType::Int64, false))
        .collect::<Vec<_>>();
    let public = physical_schema(Schema::new(fields)).unwrap();
    assert_eq!(public.schema().fields().len(), 4097);
    assert_eq!(public.schema().field(4096).name(), "v4096");
    assert_eq!(
        physical_schema(Schema::empty()).unwrap_err().kind(),
        ConnectorErrorKind::InvalidRequest
    );
    assert_eq!(
        ConnectorReadPublicFacts::try_new(
            testkit::source(),
            None,
            Schema::new(vec![Field::new("v", DataType::Int64, false)]),
            vec![],
        )
        .unwrap_err()
        .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

#[test]
fn read_schema_admits_full_logical_depth_and_wide_fields() {
    use novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH;
    let mut nested = DataType::Int64;
    for _ in 1..MAX_VALUE_TYPE_DEPTH {
        nested = DataType::List(Arc::new(Field::new("item", nested, true)));
    }
    assert!(physical_schema(Schema::new(vec![Field::new("v", nested.clone(), false)])).is_ok());
    let over = DataType::List(Arc::new(Field::new("item", nested, true)));
    assert_eq!(
        physical_schema(Schema::new(vec![Field::new("v", over, false)]))
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
    for children in [4096, 4097] {
        let fields = (0..children)
            .map(|index| Field::new(format!("v{index}"), DataType::Int64, true))
            .collect::<Vec<_>>();
        let schema = Schema::new(vec![Field::new(
            "v",
            DataType::Struct(fields.into()),
            false,
        )]);
        assert!(physical_schema(schema).is_ok());
    }
}

#[test]
fn invalid_logical_identity_remains_an_invalid_request() {
    assert_eq!(
        ConnectorReadPublicFacts::try_new(
            testkit::source(),
            None,
            Schema::new(vec![Field::new("v", DataType::Int64, false)]),
            vec![ValueLogicalType::Json],
        )
        .unwrap_err()
        .kind(),
        ConnectorErrorKind::InvalidRequest
    );
    let child =
        Field::new("item", DataType::Utf8, true).with_metadata(std::collections::HashMap::<
            String,
            String,
        >::from([(
            novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.into(),
            "unknown".into(),
        )]));
    assert_eq!(
        physical_schema(Schema::new(vec![Field::new(
            "v",
            DataType::List(Arc::new(child)),
            false,
        )]))
        .unwrap_err()
        .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

#[test]
fn aggregate_schema_retention_counts_large_metadata() {
    let fields = (0..1025)
        .map(|index| {
            Field::new(format!("v{index}"), DataType::Int64, false).with_metadata(
                std::collections::HashMap::<String, String>::from([(
                    "k".into(),
                    "x".repeat(16 * 1024),
                )]),
            )
        })
        .collect::<Vec<_>>();
    let large = physical_schema(Schema::new(fields)).unwrap();
    assert!(large.charged_bytes() > 1025 * 16 * 1024);
    assert_eq!(
        large.schema().fields()[1024].metadata()["k"].len(),
        16 * 1024
    );
}

#[test]
fn public_schema_preserves_full_physical_and_explicit_logical_identity() {
    let mut metadata = std::collections::HashMap::with_capacity(10_000);
    let mut value = String::with_capacity(10_000);
    value.push_str("value");
    metadata.insert("provider".into(), value);
    let field = Field::new("json", DataType::LargeBinary, true).with_metadata(metadata.clone());
    let schema = Schema::new_with_metadata(vec![field], metadata);
    let facts = ConnectorReadPublicFacts::try_new(
        testkit::source(),
        None,
        schema,
        vec![ValueLogicalType::Json],
    )
    .unwrap();
    assert_eq!(facts.schema().metadata().len(), 1);
    assert_eq!(
        facts.schema().metadata()["provider"].capacity(),
        "value".len()
    );
    assert_eq!(facts.schema().fields()[0].metadata().len(), 1);
    assert_eq!(
        facts.schema().fields()[0].metadata()["provider"].capacity(),
        "value".len()
    );
    assert!(
        facts.matches_value_type(
            0,
            &FunctionValueType::try_with_logical_type(
                DataType::LargeBinary,
                true,
                ValueLogicalType::Json
            )
            .unwrap()
        )
    );
    assert!(!facts.matches_value_type(0, &FunctionValueType::new(DataType::LargeBinary, true)));
    let field =
        Field::new("v", DataType::LargeBinary, true).with_metadata(std::collections::HashMap::<
            String,
            String,
        >::from([(
            novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.into(),
            "json".into(),
        )]));
    assert!(
        ConnectorReadPublicFacts::try_new(
            testkit::source(),
            None,
            Schema::new(vec![field]),
            vec![ValueLogicalType::Physical]
        )
        .is_err()
    );
}

#[test]
fn public_fields_charge_large_names_and_attributes() {
    for name_len in [1024, 1025] {
        let schema = Schema::new(vec![Field::new(
            "v".repeat(name_len),
            DataType::Int64,
            false,
        )]);
        assert!(
            ConnectorReadPublicFacts::try_new(
                testkit::source(),
                None,
                schema,
                vec![ValueLogicalType::Physical]
            )
            .is_ok()
        );
    }
    for value_len in [16 * 1024, 16 * 1024 + 1] {
        let field =
            Field::new("v", DataType::Int64, false).with_metadata(std::collections::HashMap::<
                String,
                String,
            >::from([(
                "key".into(),
                "x".repeat(value_len),
            )]));
        assert!(
            ConnectorReadPublicFacts::try_new(
                testkit::source(),
                None,
                Schema::new(vec![field]),
                vec![ValueLogicalType::Physical]
            )
            .is_ok()
        );
    }
    for count in [256, 257] {
        let metadata: std::collections::HashMap<String, String> =
            (0..count).map(|i| (format!("k{i}"), "v".into())).collect();
        let field = Field::new("v", DataType::Int64, false).with_metadata(metadata);
        assert!(
            ConnectorReadPublicFacts::try_new(
                testkit::source(),
                None,
                Schema::new(vec![field]),
                vec![ValueLogicalType::Physical]
            )
            .is_ok()
        );
    }
}

#[test]
fn source_properties_and_metadata_need_exact_schema_coverage() {
    let props = ConnectorReadProperties::try_new(
        ConnectorReadDistribution::Unconstrained,
        vec![ConnectorReadOrderingKey::new(
            ScanColumnId::new(1),
            ConnectorReadSortDirection::Ascending,
            ConnectorReadNullOrdering::First,
        )],
    )
    .unwrap();
    let source = ConnectorReadStaticFacts::try_new(
        ConnectorReadInputVersion::try_new([9]).unwrap(),
        [7; 32],
        props,
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        vec![],
    )
    .unwrap();
    assert!(
        ConnectorReadPublicFacts::try_new(
            source,
            None,
            Schema::new(vec![Field::new("v", DataType::Int64, false)]),
            vec![ValueLogicalType::Physical]
        )
        .is_err()
    );
    assert!(
        ConnectorReadPublicFacts::try_new(
            testkit::source(),
            Some(ConnectorReadMetadataKind::try_new("$files").unwrap()),
            Schema::new(vec![Field::new("v", DataType::Int64, false)]),
            vec![ValueLogicalType::Physical]
        )
        .is_err()
    );
}
