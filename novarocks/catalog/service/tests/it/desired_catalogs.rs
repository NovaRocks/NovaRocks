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

//! Discovery reads desired identities before any runtime is installed.
use novarocks_catalog::{
    CatalogApplicationError, CatalogApplicationService, CatalogDesiredStateEntry,
    CatalogDesiredStateSnapshot, CatalogDesiredStateSource, CatalogDesiredStateSourceMode,
    CatalogRuntimeObservation, CatalogRuntimePublisherSink, ConnectorControlHost,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogVersion, ConnectorInstanceId, ConnectorProviderId,
};
use std::collections::BTreeMap;
use std::sync::Arc;

struct NoPublication;

impl CatalogRuntimePublisherSink for NoPublication {
    fn publish_catalog_runtime(
        &self,
        _: CatalogRuntimeObservation,
    ) -> Result<(), CatalogApplicationError> {
        panic!("discovery must not publish a runtime")
    }

    fn unpublish_catalog_runtime(
        &self,
        _: &ConnectorInstanceId,
        _: u64,
    ) -> Result<(), CatalogApplicationError> {
        panic!("discovery must not retire a runtime")
    }
}

#[tokio::test]
async fn static_snapshot_is_complete_before_admission_and_unavailability_is_not_empty() {
    let handle = CatalogHandle::new(
        ConnectorInstanceId::parse("lake").unwrap(),
        CatalogVersion::from_bytes([5; 32]),
    );
    let provider = ConnectorProviderId::parse("iceberg").unwrap();
    let entry =
        CatalogDesiredStateEntry::from_static_deployment(handle.clone(), provider.clone()).unwrap();
    let control = Arc::new(ConnectorControlHost::new());
    let runtime = tokio::runtime::Handle::current();
    for entries in [vec![], vec![entry]] {
        let expected = if entries.is_empty() {
            BTreeMap::new()
        } else {
            BTreeMap::from([(handle.clone(), provider.clone())])
        };
        let snapshot = CatalogDesiredStateSnapshot::try_new(
            CatalogDesiredStateSourceMode::StaticFile,
            entries,
        )
        .unwrap();
        let service = CatalogApplicationService::new(
            CatalogDesiredStateSource::static_file(snapshot).unwrap(),
            control.clone(),
            Arc::new(NoPublication),
            runtime.clone(),
        );
        assert_eq!(service.desired_catalogs().unwrap(), expected);
        assert_eq!(service.projection_count(), 0);
    }
    assert!(
        CatalogApplicationService::unavailable(control, Arc::new(NoPublication), runtime)
            .desired_catalogs()
            .is_err()
    );
}
