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

//! Inspect both the internal canonical writer input and the independent physical storage declaration.

use super::super::{canonical_data_write_fields, exact_requested_write_fields};
use super::{context, metadata};
use arrow::datatypes::{DataType, Field};
use novarocks_connector_types::{ConnectorErrorKind, ConnectorWriteFieldRequest};
use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
use std::collections::HashMap;

#[test]
fn frozen_write_fields_keep_connector_uuid_variant_and_declared_integer_domains() {
    let metadata = metadata(HashMap::from([(
        crate::schema_mapping::nominal_declaration::PROPERTY.into(),
        r#"{"version":1,"fields":[{"id":3,"domain":"tinyint"},{"id":4,"domain":"smallint"}]}"#
            .into(),
    )]));
    let expected = [
        (
            "uuid",
            DataType::FixedSizeBinary(16),
            ValueLogicalType::Uuid,
        ),
        ("variant", DataType::LargeBinary, ValueLogicalType::Variant),
        ("tiny", DataType::Int8, ValueLogicalType::Physical),
        ("small", DataType::Int16, ValueLogicalType::Physical),
        (
            "plain_fixed",
            DataType::FixedSizeBinary(16),
            ValueLogicalType::Physical,
        ),
        (
            "plain_binary",
            DataType::BinaryView,
            ValueLogicalType::Physical,
        ),
    ];
    // Names select the frozen connector fields. A caller's placeholder
    // carrier cannot author their target type or logical domain.
    let requests = expected
        .iter()
        .map(|(name, _, _)| {
            ConnectorWriteFieldRequest::new(Field::new(name.to_uppercase(), DataType::Null, true))
        })
        .collect::<Vec<_>>();
    let fields = crate::metadata::with_pure_schema_creation(&context(), |creation| {
        exact_requested_write_fields(&metadata, &requests, creation)
    })
    .expect("exact write fields");
    let authored =
        crate::scalar_integer_domain::metadata_sql_schema(&metadata, metadata.current_schema())
            .expect("connector schema");
    for (ordinal, (request, (name, carrier, domain))) in fields.iter().zip(expected).enumerate() {
        assert_eq!(
            request.field(),
            &authored
                .field(ordinal)
                .clone()
                .with_data_type(carrier.clone())
        );
        assert_eq!(request.field().name(), name);
        assert!(request.storage_type().is_none());
        assert_eq!(
            request
                .execution_type()
                .expect("connector complete declaration")
                .clone(),
            FunctionValueType::try_with_logical_type(carrier, true, domain)
                .expect("expected connector type")
        );
    }
}

#[test]
fn canonical_data_fields_separate_raw_fixed_storage_without_reinterpreting_nominal_domains() {
    let metadata = metadata(HashMap::from([(
        crate::schema_mapping::nominal_declaration::PROPERTY.into(),
        r#"{"version":1,"fields":[{"id":3,"domain":"tinyint"},{"id":4,"domain":"smallint"}]}"#
            .into(),
    )]));
    let original =
        crate::scalar_integer_domain::metadata_sql_schema(&metadata, metadata.current_schema())
            .unwrap();
    let fields = crate::metadata::with_pure_schema_creation(&context(), |creation| {
        canonical_data_write_fields(&metadata, creation)
    })
    .unwrap();
    assert_eq!(fields.len(), 6);
    for (ordinal, request) in fields.iter().enumerate() {
        assert_eq!(request.field().name(), original.field(ordinal).name());
        assert_eq!(
            request.field().is_nullable(),
            original.field(ordinal).is_nullable()
        );
        assert_eq!(
            request.field().metadata(),
            original.field(ordinal).metadata()
        );
        let input = request.execution_type().unwrap();
        if ordinal == 4 {
            assert_eq!(input.data_type(), &DataType::Binary);
            assert_eq!(input.logical_type(), ValueLogicalType::Physical);
            assert_eq!(request.field().data_type(), &DataType::Binary);
            assert_eq!(
                request.storage_type(),
                Some(&FunctionValueType::new(DataType::FixedSizeBinary(16), true))
            );
        } else if ordinal == 5 {
            assert_eq!(input.data_type(), &DataType::BinaryView);
            assert_eq!(request.field().data_type(), &DataType::BinaryView);
            assert_eq!(
                request.storage_type(),
                Some(&FunctionValueType::new(DataType::Binary, true))
            );
        } else {
            assert_eq!(request.field(), original.field(ordinal));
            assert!(request.storage_type().is_none());
        }
    }
    for (ordinal, domain) in [
        (0, ValueLogicalType::Uuid),
        (1, ValueLogicalType::Variant),
        (2, ValueLogicalType::Physical),
        (3, ValueLogicalType::Physical),
    ] {
        assert_eq!(
            fields[ordinal].execution_type().unwrap().logical_type(),
            domain
        );
    }
}

#[test]
fn frozen_write_fields_reject_conflicting_connector_domain_declarations() {
    for (name, id) in [("plain_fixed", 5), ("uuid", 1)] {
        let metadata = metadata(HashMap::from([(
            crate::schema_mapping::nominal_declaration::PROPERTY.into(),
            format!(r#"{{"version":1,"fields":[{{"id":{id},"domain":"tinyint"}}]}}"#),
        )]));
        let request = ConnectorWriteFieldRequest::new(Field::new(name, DataType::Null, true));
        let error = crate::metadata::with_pure_schema_creation(&context(), |creation| {
            exact_requested_write_fields(&metadata, &[request], creation)
        })
        .expect_err("a conflicting connector declaration cannot be silently erased");
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
        assert!(error.message().contains(&format!(
            "field ID {id} conflicts with retained storage type"
        )));
    }
}
