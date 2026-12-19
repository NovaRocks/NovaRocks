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

//! Exercise private cursor state across independent connector responses.
use super::*;

#[test]
fn complete_inventory_rejects_a_continuation_before_exposing_any_name() {
    let mut all = Inventory::new(ConnectorListingMode::Complete);
    assert_eq!(
        all.accept_page(Some("more".into()), 1).unwrap_err().kind(),
        ConnectorErrorKind::CorruptData
    );
    assert!(all.request.is_none());
    Inventory::new(ConnectorListingMode::Complete)
        .accept_page(None, 257)
        .unwrap();
}

#[test]
fn paged_inventory_allows_empty_progress_but_rejects_cycles_and_duplicate_names() {
    let mut pages = Inventory::new(ConnectorListingMode::Page(None));
    pages.accept_page(Some("a".into()), 0).unwrap();
    pages.accept_page(Some("b".into()), 1).unwrap();
    assert!(pages.accept_page(Some("a".into()), 0).is_err());
    let mut pages = Inventory::new(ConnectorListingMode::Page(None));
    let scope = ConnectorNamespaceIdentity {
        catalog_name: novarocks_connector_types::CatalogName::parse("lake").unwrap(),
        namespace: "sales".into(),
    };
    let name = "view".into();
    pages
        .accept_name(&scope, &scope.catalog_name, "sales", &name)
        .unwrap();
    assert!(
        pages
            .accept_name(&scope, &scope.catalog_name, "sales", &name)
            .is_err()
    );
    assert!(
        pages
            .accept_name(&scope, &scope.catalog_name, "other", &"not_here".into())
            .is_err()
    );
}

use super::super::context_tests::{guard_documents_lease, observed_guard_fixture};
use novarocks_connector_api::connector::{
    ConnectorViewMetadata, ConnectorViewRequest, read_stack::ConnectorReadSchemaCreation,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, ConnectorMvInventoryTablePage, ConnectorObjectKind,
    ConnectorViewMetadataValue, LocalConnectorBindingEpoch, PureConnectorCompileError,
};
use novarocks_resource_api::stop::StopSource;
use std::sync::atomic::{AtomicBool, Ordering};

struct StateOwnerInventory {
    descriptor: CatalogConnectorBinding,
    epoch: LocalConnectorBindingEpoch,
    owner: ConnectorTableIdentity,
    owner_id: ConnectorTableObjectId,
    removed_first: AtomicBool,
}

impl ConnectorViewMetadata for StateOwnerInventory {
    fn list_mv_inventory_table_page(
        &self,
        request: ConnectorMvInventoryTablePageRequest,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorMvInventoryTablePage, ConnectorError>> {
        Box::pin(async move {
            let mut tables = (0..256)
                .map(|n| ConnectorTableIdentity {
                    table: format!("other_{n}").into(),
                    ..self.owner.clone()
                })
                .collect::<Vec<_>>();
            tables.push(self.owner.clone());
            if self.removed_first.load(Ordering::SeqCst) {
                tables.remove(0);
            }
            let mut next_page_token = None;
            if let ConnectorListingMode::Page(token) = request.mode {
                let start = token.map_or(0, |s| s.parse::<usize>().unwrap());
                tables.drain(..start);
                if tables.len() > 256 {
                    next_page_token = Some("256".into());
                    tables.truncate(256);
                }
            }
            Ok(ConnectorMvInventoryTablePage {
                tables,
                next_page_token,
            })
        })
    }

    fn observe_mv_inventory_table_id(
        &self,
        request: ConnectorTableRequest,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorTableObjectId, ConnectorError>> {
        Box::pin(async move {
            if request.table.table.as_ref() == "other_0" {
                self.removed_first.store(true, Ordering::SeqCst);
            }
            if request.table == self.owner {
                Ok(self.owner_id.clone())
            } else {
                Ok(
                    ConnectorTableObjectId::try_new(bytes::Bytes::copy_from_slice(
                        request.table.table.as_bytes(),
                    ))
                    .unwrap(),
                )
            }
        })
    }
    fn classify_view(
        &self,
        _: ConnectorViewRequest,
    ) -> Result<Option<ConnectorObjectKind>, ConnectorError> {
        panic!("no view classification")
    }

    fn list_classified_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<(ConnectorViewIdentity, ConnectorObjectKind)>, ConnectorError> {
        panic!("no classified view listing")
    }

    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.epoch
    }
    fn view_exists(&self, _: ConnectorViewRequest) -> Result<bool, ConnectorError> {
        panic!("no view existence probe")
    }
    fn list_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<ConnectorViewIdentity>, ConnectorError> {
        panic!("no view listing")
    }
    fn load_view(
        &self,
        _: ConnectorViewRequest,
        _: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorViewMetadataValue, PureConnectorCompileError<ConnectorError>> {
        panic!("no view load")
    }
}

#[tokio::test]
async fn deleting_an_earlier_table_cannot_hide_the_only_owner_of_private_state() {
    let (binding, view) = observed_guard_fixture();
    let inventory = Arc::new(StateOwnerInventory {
        descriptor: binding.descriptor().clone(),
        epoch: binding.incarnation(),
        owner: view.table.clone(),
        owner_id: view.object_id.clone(),
        removed_first: AtomicBool::new(false),
    });
    let binding = binding
        .try_with_view_metadata(Some(inventory.clone()))
        .unwrap();
    let (pin, _) = guard_documents_lease(binding, Ok(view.clone()));
    let lease = pin.derive_document_storage_lease().unwrap();
    let stop = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(30),
        stop.view(),
        64,
        64,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let target = ConnectorTableIdentity {
        table: "private_state".into(),
        ..view.table.clone()
    };
    for deleted in [false, true] {
        inventory.removed_first.store(false, Ordering::SeqCst);
        let mut cursor =
            RawMvTableCursor::new(&pin, &target.namespace, ConnectorListingMode::Page(None));
        let mut seen = false;
        while let Some(table) = cursor.next(&pin, &context).await.unwrap() {
            inventory.removed_first.store(deleted, Ordering::SeqCst);
            seen |= table == view.table;
        }
        assert_eq!(seen, !deleted);
    }
    inventory.removed_first.store(false, Ordering::SeqCst);
    let found = find_same_namespace_owner(&pin, &lease, &target, &view.object_id, &context)
        .await
        .unwrap()
        .unwrap();
    assert!(inventory.removed_first.load(Ordering::SeqCst));
    assert_eq!(found.table, view.table);
    stop.request_stop();
    let refusal = find_same_namespace_owner(&pin, &lease, &target, &view.object_id, &context)
        .await
        .unwrap_err();
    assert_eq!(refusal.kind(), ConnectorErrorKind::Cancelled);
}
