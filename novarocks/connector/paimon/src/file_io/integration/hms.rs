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
use crate::{catalog::Catalog, hms::tests::Service};
use novarocks_connector_api::connector::{read_stack::ConnectorReadSchemaCreation, *};
use novarocks_connector_types::{
    ConnectorErrorKind as Kind, ConnectorIdentity, ConnectorNamespaceIdentity,
    ConnectorTableIdentity, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn registered_root_is_frozen_and_reauthorized_before_loading_storage() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", socket.local_addr().unwrap());
    let service = Arc::new(Service::new());
    let installed = installation_with_catalog(&endpoint, false, Some(service.clone()));
    let name = CatalogName::parse("lake").unwrap();
    let catalog = Catalog {
        key: LocalConnectorBindingKey {
            catalog_name: name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([2; 16]),
        },
        installation: Some(installed.clone()),
    };
    let count = AtomicUsize::new(0);
    let stage = AtomicUsize::new(1);
    let server = async {
        loop {
            let (mut stream, _) = socket.accept().await.unwrap();
            let mut raw = Vec::new();
            while !raw.ends_with(b"\r\n\r\n") {
                raw.push(stream.read_u8().await.unwrap());
            }
            let raw = String::from_utf8(raw)
                .unwrap()
                .to_ascii_lowercase()
                .replace("%2f", "/");
            let first = "fixture.db/append_rename";
            let next = "imports/12/another_table";
            assert_eq!(first.len(), next.len());
            assert!(raw.contains(first) || raw.contains(next));
            let mut reply =
                super::catalog::response(&raw.replace(next, first), stage.load(Ordering::SeqCst));
            if raw.contains(next) {
                reply = reply.replace(first, next)
            }
            count.fetch_add(1, Ordering::SeqCst);
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
    };
    let client = async {
        let ctx = request(&ConnectorIoBytes::default());
        let other = ctx
            .clone()
            .with_definer(ConnectorIdentity::new("definer", vec![]).unwrap());
        let mut allocate = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = ConnectorReadSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut allocate,
            &mut work,
        );
        let id = ConnectorTableIdentity {
            catalog_name: name.clone(),
            namespace: "sales".into(),
            table: "orders".into(),
        };
        let req = |context| ConnectorTableRequest {
            table: id.clone(),
            resolution: ConnectorTableResolution::StrictBaseTable,
            context,
        };
        let list = || {
            catalog.list_tables_async(ConnectorListTablesRequest {
                namespace: ConnectorNamespaceIdentity {
                    catalog_name: name.clone(),
                    namespace: "sales".into(),
                },
                context: ctx.clone(),
                page_size: ConnectorListingPageSize::DEFAULT,
            })
        };
        assert_eq!(list().await.unwrap().as_slice(), std::slice::from_ref(&id));
        service.mode.store(4, Ordering::SeqCst);
        assert!(list().await.is_err());
        service.mode.store(0, Ordering::SeqCst);
        assert_eq!(count.load(Ordering::SeqCst), 0);
        let load = |context| catalog.prepare_table(req(context));
        let first = catalog
            .create_prepared_table(load(ctx.clone()).await.unwrap(), &mut creation)
            .unwrap();
        let before = count.load(Ordering::SeqCst);
        for mode in [1, 2] {
            service.mode.store(mode, Ordering::SeqCst);
            let Err(e) = load(other.clone()).await else {
                panic!("unexpected acceptance")
            };
            assert_eq!(e.kind(), Kind::PermissionDenied);
            assert_eq!(count.load(Ordering::SeqCst), before);
        }
        service.mode.store(0, Ordering::SeqCst);
        stage.store(3, Ordering::SeqCst);
        let advanced = catalog
            .create_prepared_table(load(other.clone()).await.unwrap(), &mut creation)
            .unwrap();
        let held = catalog
            .bind_observed_input(&first, &advanced, None, &other, &mut creation)
            .unwrap();
        assert_eq!(held.version, first.version);
        service.mode.store(3, Ordering::SeqCst);
        stage.store(1, Ordering::SeqCst);
        let moved = catalog
            .create_prepared_table(load(other.clone()).await.unwrap(), &mut creation)
            .unwrap();
        assert!(
            catalog
                .bind_observed_input(&first, &moved, None, &other, &mut creation)
                .is_err()
        );
        let calls = service.calls.load(Ordering::SeqCst);
        let binding = held
            .source_read_facts()
            .unwrap()
            .value::<crate::catalog::view::Binding>(name.as_str())
            .unwrap();
        let view =
            crate::domain::PaimonReadView::freeze(&binding.view, installed.handle(), vec![1])
                .unwrap();
        let io = installed.open(other, None).unwrap();
        assert_eq!(view.snapshot_id(), Some(1));
        assert!(view.table(&installed, &io).is_ok());
        assert!(view.table(&installation(&endpoint, false), &io).is_err());
        assert_eq!(service.calls.load(Ordering::SeqCst), calls);
    };
    tokio::select! {_=client=>{},_=server=>unreachable!()}
}
