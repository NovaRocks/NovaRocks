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

//! Run the real SDK, role storage and host metadata SPI against a small S3
//! responder. No external store, credentials, Java process or writer required.
use super::*;
use crate::catalog::Catalog;
use novarocks_connector_api::connector::{read_stack::ConnectorReadSchemaCreation, *};
use novarocks_connector_types::{
    ConnectorIdentity, ConnectorTableIdentity, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::sync::atomic::{AtomicUsize, Ordering};

fn schema(id: i64, name: &str, created: i64) -> String {
    serde_json::json!({
        "version":3,"id":id,"fields":[{"id":0,"name":"id","type":"INT"},
            {"id":1,"name":name,"type":"STRING"}],
        "highestFieldId":1,"partitionKeys":[],"primaryKeys":[],
        "options":{"file.format":"parquet"},"comment":null,"timeMillis":created
    })
    .to_string()
}

fn snapshot(id: i64) -> String {
    serde_json::json!({
        "version":3,"id":id,"schemaId":0,"baseManifestList":"base","deltaManifestList":"delta",
        "commitUser":"fixture","commitIdentifier":id,"commitKind":"APPEND","timeMillis":100
    })
    .to_string()
}

const TABLE: &str = "prod/fixture.db/append_rename/";

fn list(path: &str, stage: usize) -> String {
    let (prefix, folders, files) = if path.contains("prefix=prod/fixture.db/append_rename/schema/")
    {
        (
            format!("{TABLE}schema/"),
            vec![],
            if stage >= 2 {
                vec!["schema-0", "schema-1"]
            } else {
                vec!["schema-0"]
            },
        )
    } else if path.contains("prefix=prod/fixture.db/append_rename/snapshot/") {
        (
            format!("{TABLE}snapshot/"),
            vec![],
            match stage {
                0 => vec![],
                1 | 2 => vec!["snapshot-1"],
                _ => vec!["snapshot-1", "snapshot-2"],
            },
        )
    } else if path.contains("prefix=prod/fixture.db/append_rename/branch/") {
        (format!("{TABLE}branch/"), vec!["branch-dev/"], vec![])
    } else if path.contains("prefix=prod/fixture.db/") {
        (
            "prod/fixture.db/".to_owned(),
            vec!["append_rename/"],
            vec![],
        )
    } else {
        assert!(
            path.contains("prefix=prod/"),
            "unexpected list outside the root"
        );
        (
            "prod/".to_owned(),
            vec!["fixture.db/", "unrelated/"],
            vec![],
        )
    };
    let mut xml = format!(
        "<ListBucketResult><Name>lake</Name><Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>"
    );
    for dir in folders {
        xml.push_str(&format!(
            "<CommonPrefixes><Prefix>{prefix}{dir}</Prefix></CommonPrefixes>"
        ));
    }
    for name in files {
        xml.push_str(&format!("<Contents><Key>{prefix}{name}</Key><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>&quot;version&quot;</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>"));
    }
    xml.push_str("</ListBucketResult>");
    xml
}

pub(super) fn response(raw: &str, stage: usize) -> String {
    let head = raw.starts_with("head ");
    assert!(head || raw.starts_with("get "));
    let path = raw
        .split_ascii_whitespace()
        .nth(1)
        .unwrap()
        .replace("%2f", "/");
    let (status, body) = if path.contains("list-type=2") {
        ("200 OK", list(&path, stage))
    } else {
        let key = path
            .strip_prefix("/lake/prod/fixture.db/append_rename/")
            .expect("outside fixture");
        let body = match key.split('?').next().unwrap() {
            "schema/schema-0" => schema(0, "old_name", if stage == 4 { 999 } else { 100 }),
            "schema/schema-1" if stage >= 2 => schema(1, "name", 200),
            "snapshot/snapshot-1" if stage >= 1 => snapshot(1),
            "tag/tag-17" | "tag/tag-dev" if stage >= 1 => snapshot(1),
            "snapshot/snapshot-2" if stage >= 3 => snapshot(2),
            _ => {
                return "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string();
            }
        };
        ("206 Partial Content", body)
    };
    let len = body.len();
    let status = if head { "200 OK" } else { status };
    let range = if status.starts_with("206") {
        format!("Content-Range: bytes 0-{}/{len}\r\n", len - 1)
    } else {
        String::new()
    };
    let content = if head { "" } else { &body };
    format!(
        "HTTP/1.1 {status}\r\nContent-Length: {len}\r\n{range}ETag: \"version\"\r\nConnection: close\r\n\r\n{content}"
    )
}

#[tokio::test]
async fn managed_catalog_rebinds_an_empty_or_renamed_statement_input_without_io() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", socket.local_addr().unwrap());
    let name = CatalogName::parse("lake").unwrap();
    let catalog = Catalog {
        key: LocalConnectorBindingKey {
            catalog_name: name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([2; 16]),
        },
        installation: Some(installation(&endpoint, false)),
    };
    let stage = AtomicUsize::new(0);
    let count = AtomicUsize::new(0);
    let server = async {
        loop {
            let (mut stream, _) = socket.accept().await.unwrap();
            let mut raw = Vec::new();
            while !raw.ends_with(b"\r\n\r\n") {
                raw.push(stream.read_u8().await.unwrap());
            }
            let request = String::from_utf8(raw).unwrap().to_ascii_lowercase();
            assert!(request.contains("credential=test_key/"));
            let reply = response(&request, stage.load(Ordering::SeqCst));
            count.fetch_add(1, Ordering::SeqCst);
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
    };
    let client = async {
        let ctx = request(&ConnectorIoBytes::default());
        let other = ctx
            .clone()
            .with_definer(ConnectorIdentity::new("another", vec![]).unwrap());
        let page_size = ConnectorListingPageSize::DEFAULT;
        let namespaces = catalog
            .list_namespaces_async(ConnectorListNamespacesRequest {
                catalog_name: name.clone(),
                page_size,
                context: ctx.clone(),
            })
            .await
            .unwrap();
        assert_eq!(namespaces.len(), 1);
        let tables = catalog
            .list_tables_async(ConnectorListTablesRequest {
                namespace: namespaces[0].clone(),
                page_size,
                context: ctx.clone(),
            })
            .await
            .unwrap();
        let identity = ConnectorTableIdentity {
            catalog_name: name.clone(),
            namespace: "fixture".into(),
            table: "append_rename".into(),
        };
        assert_eq!(tables.as_slice(), std::slice::from_ref(&identity));
        let load = |context: ConnectorRequestContext| {
            catalog.prepare_table(ConnectorTableRequest {
                table: identity.clone(),
                resolution: ConnectorTableResolution::StrictBaseTable,
                context,
            })
        };
        let mut allocate = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = ConnectorReadSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut allocate,
            &mut work,
        );
        let empty = catalog
            .create_prepared_table(load(ctx.clone()).await.unwrap(), &mut creation)
            .unwrap();
        let install = catalog.installation.clone().unwrap();
        let pinned = crate::domain::PaimonReadView::current(
            install.clone(),
            ConnectorTableRequest {
                table: identity.clone(),
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: ctx.clone(),
            },
        )
        .await
        .unwrap();
        assert_eq!(pinned.snapshot_id(), None);
        let mut source = crate::split_source::Source::open(install, pinned, ctx.clone()).unwrap();
        stage.store(1, Ordering::SeqCst);
        let batch = source.batch(1).await.unwrap();
        assert!(batch.is_empty() && batch.no_more_splits());
        assert_eq!(source.held_split_bytes(), 0);
        let old = catalog
            .create_prepared_table(load(ctx.clone()).await.unwrap(), &mut creation)
            .unwrap();
        assert_ne!(empty.version, old.version);
        stage.store(2, Ordering::SeqCst);
        let prepared = load(other.clone()).await.unwrap();
        let before = count.load(Ordering::SeqCst);
        let renamed = catalog
            .create_prepared_table(prepared, &mut creation)
            .unwrap();
        assert_eq!(renamed.schema().field(1).name(), "name");
        let rebound = catalog
            .bind_observed_input(&old, &renamed, None, &other, &mut creation)
            .unwrap();
        assert_eq!(rebound.schema().field(1).name(), "old_name");
        assert_eq!(rebound.version, old.version);
        assert_ne!(rebound.version, renamed.version);
        let still_empty = catalog
            .bind_observed_input(&empty, &renamed, None, &other, &mut creation)
            .unwrap();
        assert_eq!(still_empty.version, empty.version);
        assert!(
            catalog
                .bind_observed_input(&old, &renamed, None, &ctx, &mut creation)
                .is_err()
        );
        assert_eq!(count.load(Ordering::SeqCst), before);
        let selector = ConnectorHistorySelector::SnapshotId(1);
        assert!(
            catalog
                .prepare_observed_history(&renamed, selector.clone(), ctx.clone())
                .await
                .is_err()
        );
        let (selected, preparation) = catalog
            .prepare_observed_history(&renamed, selector, other.clone())
            .await
            .unwrap();
        assert_eq!(selected, 1);
        let prior = catalog
            .create_prepared_table(preparation, &mut creation)
            .unwrap();
        assert_eq!(prior.schema().field(1).name(), "old_name");
        assert_ne!(prior.version, renamed.version);
        let captured = prior
            .source_read_facts()
            .unwrap()
            .value::<crate::catalog::view::Binding>(name.as_str())
            .unwrap();
        let installed = catalog.installation.as_ref().unwrap();
        let view =
            crate::domain::PaimonReadView::freeze(&captured.view, installed.handle(), vec![1])
                .unwrap();
        assert_eq!(view.keys().unwrap()[0].name(), "old_name");
        assert_eq!(view.snapshot_id(), Some(1));
        let io = installed.open(other.clone(), None).unwrap();
        let history = view.table(installed, &io).unwrap();
        for (kind, field) in [
            ("snapshots", "snapshot_id"),
            ("schemas", "schema_id"),
            ("partitions", "file_count"),
            ("files", "bucket"),
        ] {
            let shape = crate::system_read::probe(&history, kind, &[field], kind == "snapshots")
                .await
                .unwrap();
            assert_eq!(shape.field(0).name(), field);
        }
        assert!(
            crate::system_read::probe(&history, "schemas", &["options"], false)
                .await
                .is_err()
        );
        assert!(
            crate::system_read::probe(&history, "files", &["file_path"], false)
                .await
                .is_err()
        );
        assert!(
            crate::system_read::probe(&history, "files", &[], false)
                .await
                .unwrap()
                .fields()
                .is_empty()
        );
        assert!(
            catalog
                .prepare_observed_history(
                    &renamed,
                    ConnectorHistorySelector::SnapshotId(999),
                    other.clone()
                )
                .await
                .is_err()
        );
        for selector in [
            ConnectorHistorySelector::NamedReference("17".into()),
            ConnectorHistorySelector::TimestampMillis(100),
        ] {
            let (id, prepared) = catalog
                .prepare_observed_history(&renamed, selector, other.clone())
                .await
                .unwrap();
            assert_eq!(id, 1);
            let resolved = catalog
                .create_prepared_table(prepared, &mut creation)
                .unwrap();
            assert_eq!(resolved.version, prior.version);
        }
        assert!(
            catalog
                .prepare_observed_history(
                    &renamed,
                    ConnectorHistorySelector::NamedReference("dev".into()),
                    other.clone()
                )
                .await
                .is_err()
        );
        stage.store(3, Ordering::SeqCst);
        let advanced = catalog
            .create_prepared_table(load(other.clone()).await.unwrap(), &mut creation)
            .unwrap();
        assert_ne!(advanced.version, renamed.version);
        let held = catalog
            .bind_observed_input(&old, &advanced, None, &other, &mut creation)
            .unwrap();
        assert_eq!(held.version, old.version);
        stage.store(4, Ordering::SeqCst);
        let replaced = catalog
            .create_prepared_table(load(other.clone()).await.unwrap(), &mut creation)
            .unwrap();
        assert!(
            catalog
                .bind_observed_input(&old, &replaced, None, &other, &mut creation)
                .is_err()
        );
    };
    tokio::select! { _=client => {}, _=server=>unreachable!() }
}
