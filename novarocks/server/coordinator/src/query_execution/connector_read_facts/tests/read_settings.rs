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
use crate::query::session_property_computation::capture_catalog_read_settings;
use novarocks_connector_api::connector::ConnectorControlResolver;
use novarocks_connector_api::connector::read_stack::adapter::{
    ReadRuntimeAdapter, TypedConnectorReadRuntime,
};
use novarocks_connector_api::connector::read_stack::{
    ColumnHandle, ConnectorSplit, SessionPropertyValue,
};
use novarocks_connector_types::ConnectorReadRelationKind;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogVersion,
};
use novarocks_iceberg::catalog_config::{
    PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY as ROWS,
    PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY as SIZE,
};
use novarocks_query::sql::session::registry::CatalogPropertyIdentity;
use std::time::SystemTime;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct ReadSettingColumn(u32);

impl ColumnHandle for ReadSettingColumn {}

#[derive(Debug)]
struct ReadSettingSplit;

impl ConnectorSplit for ReadSettingSplit {
    fn retained_size_in_bytes(&self) -> u64 {
        0
    }
}

struct ReadSettingRuntime {
    descriptor: CatalogConnectorBinding,
    catalog: CatalogHandle,
}

impl TypedConnectorReadRuntime for ReadSettingRuntime {
    type Table = ();
    type Execution = ConnectorSession;
    type Column = ReadSettingColumn;
    type Transaction = ();
    type Split = ReadSettingSplit;

    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog
    }

    fn transaction(&self) {}

    fn freeze_read_execution(
        &self,
        session: &ConnectorSession,
        _: &(),
    ) -> Result<Option<Self::Execution>, ConnectorError> {
        Ok(Some(session.clone()))
    }
}

pub(super) fn negotiation_handles() -> (ConnectorReadTableHandle, [ConnectorReadColumnHandle; 2]) {
    let selected_catalog_name = CatalogName::parse("fixture").unwrap();
    let adapter = ReadRuntimeAdapter::new(Arc::new(ReadSettingRuntime {
        descriptor: CatalogConnectorBinding {
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
            catalog_name: selected_catalog_name.clone(),
        },
        catalog: CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([3; 32])),
    }));
    (
        adapter.wrap_table(()),
        [
            adapter.wrap_column(ReadSettingColumn(0)),
            adapter.wrap_column(ReadSettingColumn(1)),
        ],
    )
}

#[test]
fn bound_catalog_read_settings_reach_relation() {
    let host = ConnectorControlHost::new();
    let pin = |host: &ConnectorControlHost, name, incarnation| {
        let selected_catalog_name = CatalogName::parse(name).unwrap();
        host.register(novarocks_catalog::test_support::test_control_binding_for(
            selected_catalog_name.clone(),
            incarnation,
        ))
        .unwrap();
        host.acquire_current(&selected_catalog_name).unwrap()
    };
    let pins = BTreeMap::from([
        ("ice_default", pin(&host, "ice_default", 1)),
        (
            "ice_rest_parquet_output",
            pin(&host, "ice_rest_parquet_output", 2),
        ),
        (
            "ice_rest_parquet_session",
            pin(&host, "ice_rest_parquet_session", 3),
        ),
    ]);
    let observations = capture_catalog_read_settings(|name| {
        let pin = &pins[name];
        let binding = pin.binding();
        let declaration = binding.descriptor();
        CatalogPropertyIdentity {
            source_entry_id: uuid::Uuid::from_u128(1),
            control_runtime_id: pin.control_runtime_id(),
            catalog_name: declaration.catalog_name.clone(),
            connector_name: declaration.connector_name.clone(),
            generation: 1,
            binding_key: LocalConnectorBindingKey {
                catalog_name: declaration.catalog_name.clone(),
                incarnation: binding.incarnation(),
            },
        }
    });
    let base = ConnectorSession::try_new(
        "q-read-settings",
        "test",
        "UTC",
        "en_US",
        SystemTime::UNIX_EPOCH,
    )
    .unwrap();
    for item in observations {
        let observed = &pins[item.catalog];
        let descriptor = observed.binding().descriptor().clone();
        let adapter = ReadRuntimeAdapter::new(Arc::new(ReadSettingRuntime {
            catalog: CatalogHandle::new(
                descriptor.catalog_name.clone(),
                CatalogVersion::from_bytes([1; 32]),
            ),
            descriptor,
        }));
        let session = bound_read_session(&base, item.state.property_inputs(), observed).unwrap();
        let relation = adapter
            .relation(
                &session,
                ConnectorReadRelationKind::Table,
                adapter.wrap_table(()),
            )
            .unwrap();
        let received = adapter.read_execution(&relation).unwrap().unwrap();
        assert_eq!(received.query_id(), base.query_id());
        assert_eq!(
            received.property(ROWS),
            item.rows.map(SessionPropertyValue::Integer).as_ref(),
            "step {}: session bound at the connector relation",
            item.step,
        );
        assert_eq!(
            received.property(SIZE),
            item.size
                .map(|size| SessionPropertyValue::Varchar(Arc::from(size)))
                .as_ref(),
            "step {}: session bound at the connector relation",
            item.step,
        );
        assert_eq!(
            received.properties().len(),
            usize::from(item.rows.is_some()) + usize::from(item.size.is_some())
        );

        // A replacement control runtime with the same catalog and connector
        // incarnation must not inherit this statement's original overrides.
        if item.step == 12 {
            let replacement = pin(&ConnectorControlHost::new(), item.catalog, 2);
            assert_ne!(
                replacement.control_runtime_id(),
                observed.control_runtime_id()
            );
            assert_eq!(
                replacement.binding().incarnation(),
                observed.binding().incarnation()
            );
            let replaced =
                bound_read_session(&base, item.state.property_inputs(), &replacement).unwrap();
            assert!(replaced.properties().is_empty());
            let recreated = pin(&ConnectorControlHost::new(), item.catalog, 42);
            assert_ne!(
                recreated.binding().incarnation(),
                observed.binding().incarnation()
            );
            let new_session =
                bound_read_session(&base, item.state.property_inputs(), &recreated).unwrap();
            assert!(new_session.properties().is_empty());
        }
    }
}
