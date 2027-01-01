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

use super::discovery::{Directory, category, location};
use crate::file_io::Warehouse;
use async_trait::async_trait;
use novarocks_connector_api::connector::ConnectorRequestContext as Request;
use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind as Kind};
use novarocks_hive_metastore::{ErrorKind as K, Storage, Table};
use novarocks_resource_api::ThriftServiceOrigin;
use std::sync::atomic::{AtomicUsize, Ordering};

fn table(path: &str) -> Table {
    Table {
        catalog: Some("eu".into()),
        database: "sales".into(),
        name: "orders".into(),
        owner: None,
        owner_type: None,
        table_type: Some("EXTERNAL_TABLE".into()),
        partition_keys: None,
        original_view: None,
        expanded_view: None,
        temporary: None,
        write_id: None,
        access_type: None,
        required_read_capabilities: None,
        parameters: Some([("table_type".into(), "PAIMON".into())].into()),
        storage: Some(Storage {
            columns: None,
            location: Some(path.into()),
            compressed: None,
            serde: None,
            bucket_count: None,
            bucket_columns: None,
            sort_columns: None,
            parameters: None,
            skew: None,
            stored_as_subdirectories: None,
            input_format: Some("org.apache.paimon.hive.mapred.PaimonInputFormat".into()),
            output_format: Some("org.apache.paimon.hive.mapred.PaimonOutputFormat".into()),
        }),
    }
}
#[test]
fn both_class_names_and_concrete_authorized_roots_are_required() {
    let root = Warehouse::parse("s3://lake/prod").unwrap();
    let path = "s3://lake/prod/imports/december/orders";
    let t = table(path);
    assert_eq!(location(&t, &root).unwrap(), path);
    for bad in [
        "",
        "s3://lake/prod",
        "s3://lake/prod-2/o",
        "s3://lake/prod/../a",
        "s3://lake/prod/a%2fb",
        "s3://other/prod/t",
    ] {
        assert!(location(&table(bad), &root).is_err());
    }
    let mut bad = t.clone();
    bad.required_read_capabilities = Some(vec!["extra".into()]);
    assert_eq!(
        location(&bad, &root).unwrap_err().kind(),
        Kind::PermissionDenied
    );
    let mut bad = t.clone();
    bad.table_type = Some("VIRTUAL_VIEW".into());
    assert!(location(&bad, &root).is_err());
    let mut bad = t.clone();
    bad.storage.as_mut().unwrap().input_format = Some("PaimonInputFormat".into());
    assert!(location(&bad, &root).is_err());
    let mut bad = t.clone();
    bad.storage.as_mut().unwrap().output_format = None;
    assert!(location(&bad, &root).is_err());
    for key in ["table_type", "paimon.location", "path", "storage_handler"] {
        let mut bad = t.clone();
        bad.parameters
            .as_mut()
            .unwrap()
            .insert(key.into(), "another".into());
        assert!(location(&bad, &root).is_err());
    }
    for (a, b) in [
        (K::Cancelled, Kind::Cancelled),
        (K::Deadline, Kind::DeadlineExceeded),
        (K::PermissionDenied, Kind::PermissionDenied),
        (K::Connect, Kind::Unavailable),
        (K::Missing, Kind::NotFound),
    ] {
        assert_eq!(category(a), b);
    }
}

pub(crate) struct Service {
    endpoint: ThriftServiceOrigin,
    pub(crate) mode: AtomicUsize,
    pub(crate) calls: AtomicUsize,
}
impl Service {
    pub(crate) fn new() -> Self {
        Self {
            endpoint: ThriftServiceOrigin::from_selected_address("localhost:9083").unwrap(),
            mode: AtomicUsize::new(0),
            calls: AtomicUsize::new(0),
        }
    }
}
#[async_trait]
impl Directory for Service {
    fn endpoint(&self) -> &ThriftServiceOrigin {
        &self.endpoint
    }
    async fn databases(&self, _: &Request) -> Result<Vec<String>, Error> {
        Ok(vec!["sales".into()])
    }
    async fn names(&self, _: &Request, db: &str) -> Result<Vec<String>, Error> {
        assert_eq!(db, "sales");
        Ok(vec!["orders".into(), "unrelated".into(), "vanished".into()])
    }
    async fn lookup(&self, ctx: &Request, db: &str, name: &str) -> Result<Option<Table>, Error> {
        assert_eq!(db, "sales");
        assert!(ctx.access_identity().is_some());
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mode = self.mode.load(Ordering::SeqCst);
        if name == "vanished" {
            if mode == 4 {
                return Err(Error::new(Kind::Unavailable, "test service unavailable"));
            }
            return Ok(None);
        }
        if name == "unrelated" {
            let mut t = table("s3://lake/prod/other");
            t.name = name.into();
            t.storage = None;
            return Ok(Some(t));
        }
        assert_eq!(name, "orders");
        Ok(Some(table(match mode {
            1 => return Err(Error::new(Kind::PermissionDenied, "test access denied")),
            2 => "s3://lake/other/blocked",
            3 => "s3://lake/prod/imports/12/another_table",
            _ => "s3://lake/prod/fixture.db/append_rename",
        })))
    }
}
