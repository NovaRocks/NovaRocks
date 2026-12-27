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

//! Observe private input and target bindings while constructing write contracts.

use std::num::{NonZeroU32, NonZeroU64};

use arrow::datatypes::DataType;

use super::*;
use crate::binding::SqlTableBindingScopeId;

fn write_handle(byte: u8) -> std::sync::Arc<ConnectorEncodedPayload> {
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory,
        ConnectorEnvelopeHeader, ConnectorName,
    };

    let selected_catalog_name = CatalogName::parse("warehouse").unwrap();
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            ConnectorName::parse("iceberg").unwrap(),
            CatalogHandle::new(
                selected_catalog_name,
                CatalogVersion::from_bytes([byte; 32]),
            ),
            ConnectorCodecCategory::WriteHandle,
        ),
        vec![byte].into(),
    )
    .into()
}

fn binding() -> SqlTableBindingId {
    SqlTableBindingId::new(
        SqlTableBindingScopeId::new(NonZeroU64::new(91).expect("non-zero scope")),
        NonZeroU32::new(1).expect("non-zero ordinal"),
    )
}

fn column(name: &str, data_type: DataType) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        data_type,
        nullable: false,
        write_default: None,
        logical_type: None,
    }
}

fn target() -> SqlWriteSinkTargetContract {
    SqlWriteSinkTargetContract::try_new(
        binding(),
        SqlTableIdentity {
            catalog: "iceberg".to_string(),
            namespace: "analytics".to_string(),
            table: "orders".to_string(),
        },
        vec![SqlWriteTargetField {
            storage_type: None,
            token: ConnectorWriteFieldToken::from_bytes([1; 32]),
            column: column("order_id", DataType::Int64),
            is_hidden: false,
        }],
    )
    .expect("valid SQL target")
}

#[test]
fn sqlx2_write_sink_contract_keeps_only_binding_and_sql_facts() {
    let target = target();
    let contract = SqlWriteSinkContract::try_new(
        SqlWriteSinkMode::Data,
        target.clone(),
        vec![column("order_id", DataType::Int64)],
    )
    .expect("valid write contract");

    assert_eq!(contract.target.binding, binding());
    assert_eq!(contract.target.table.table, "orders");
    assert_eq!(
        contract.target.fields[0].token,
        ConnectorWriteFieldToken::from_bytes([1; 32])
    );
}

#[test]
fn sqlx2_write_sink_contract_rejects_duplicate_connector_token() {
    let error = SqlWriteSinkTargetContract::try_new(
        binding(),
        SqlTableIdentity {
            catalog: "iceberg".to_string(),
            namespace: "analytics".to_string(),
            table: "orders".to_string(),
        },
        vec![
            SqlWriteTargetField {
                storage_type: None,
                token: ConnectorWriteFieldToken::from_bytes([9; 32]),
                column: column("order_id", DataType::Int64),
                is_hidden: false,
            },
            SqlWriteTargetField {
                storage_type: None,
                token: ConnectorWriteFieldToken::from_bytes([9; 32]),
                column: column("customer_id", DataType::Int64),
                is_hidden: false,
            },
        ],
    )
    .expect_err("duplicate connector token must fail");

    assert!(error.contains("duplicate connector field token"));
}

#[test]
fn finalized_write_targets_require_exact_once_ordinal_consumption() {
    let zero = WriteTargetOrdinal::try_new(0).unwrap();
    let one = WriteTargetOrdinal::try_new(1).unwrap();
    assert!(FinalizedWriteTargetSet::try_new(Vec::new()).is_err());
    assert!(
        FinalizedWriteTargetSet::try_new([(zero, write_handle(1)), (zero, write_handle(2))])
            .is_err()
    );

    let mut targets =
        FinalizedWriteTargetSet::try_new([(zero, write_handle(1)), (one, write_handle(2))])
            .unwrap();
    assert!(targets.take(zero).is_ok());
    assert!(targets.take(zero).is_err());
    assert!(targets.ensure_consumed().is_err());
}
