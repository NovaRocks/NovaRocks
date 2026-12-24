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

use bytes::Bytes;
use novarocks_connector_types::{
    CatalogName, ConnectorErrorKind, ConnectorScanHandle, ConnectorSplit, ConnectorTableHandle,
};

#[test]
fn connector_handles_preserve_their_typed_owner() {
    let owner = CatalogName::parse("lake.catalog").expect("catalog name");
    let table = ConnectorTableHandle::try_new(owner.clone(), Bytes::from_static(b"table-v1"))
        .expect("table handle");
    let scan = ConnectorScanHandle::try_new(owner.clone(), Bytes::from_static(b"scan-v1"))
        .expect("scan handle");
    let split = ConnectorSplit::try_new(
        owner.clone(),
        "split-0001",
        Bytes::from_static(b"split-v1"),
        Some(128),
    )
    .expect("split");

    assert_eq!(table.owner(), &owner);
    assert_eq!(scan.owner(), &owner);
    assert_eq!(split.owner(), &owner);
    assert_eq!(split.split_id(), "split-0001");
    assert_eq!(split.estimated_bytes(), Some(128));
}

#[test]
fn large_handles_preserve_bytes_and_require_a_split_id() {
    let owner = CatalogName::parse("file").unwrap();
    let payload = Bytes::from(vec![0xa5; 20 << 20]);
    let table = ConnectorTableHandle::try_new(owner.clone(), payload.clone()).unwrap();
    let scan = ConnectorScanHandle::try_new(owner.clone(), payload.clone()).unwrap();
    let split = ConnectorSplit::try_new(owner.clone(), "s", payload.clone(), None).unwrap();
    assert_eq!(table.payload(), &payload);
    assert_eq!(scan.payload(), &payload);
    assert_eq!(split.payload(), &payload);
    assert_eq!(
        ConnectorSplit::try_new(owner, "", payload, None)
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}
