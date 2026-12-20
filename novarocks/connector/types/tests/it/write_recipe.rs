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

use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorWriteBinding,
};

mod borrowed;
mod owned;

fn envelope() -> (ConnectorWriteBinding, ConnectorEncodedPayload) {
    let selected_catalog_name = CatalogName::try_from_canonical("lake").unwrap();
    let catalog = CatalogHandle::new(
        selected_catalog_name.clone(),
        CatalogVersion::from_bytes([7; 32]),
    );
    let connector = ConnectorName::parse("iceberg").unwrap();
    let binding = ConnectorWriteBinding::new(catalog.clone(), connector.clone());
    let payload = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(connector, catalog, ConnectorCodecCategory::WriteHandle),
        bytes::Bytes::from(vec![42; 777]),
    );
    (binding, payload)
}
