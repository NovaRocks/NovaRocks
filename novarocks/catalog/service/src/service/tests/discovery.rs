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

//! Change the private memory authority independently of runtime installation.
use super::*;

#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn desired_handles_follow_removal_and_same_name_recreation() {
    let service = CatalogApplicationService::new(
        CatalogDesiredStateSource::from_input(
            crate::CatalogDesiredStateSourceInput::DevMemory,
            novarocks_cluster_types::testkit::coordinator_process_id(),
        )
        .unwrap(),
        Arc::new(ConnectorControlHost::new()),
        Arc::new(TestRuntimePublisher),
        tokio::runtime::Handle::current(),
    );
    let source = service
        .source()
        .unwrap()
        .require_development_authority()
        .unwrap();
    let config = CatalogLogicalConfig::try_new(
        ConnectorInstanceId::parse("lake").unwrap(),
        ConnectorProviderId::parse("iceberg").unwrap(),
        "lake",
        vec![
            ("iceberg.catalog.type".into(), "rest".into()),
            ("uri".into(), "https://catalog.example".into()),
        ],
        Vec::new(),
        1,
    )
    .unwrap();
    let mut previous = None;
    for _ in 0..2 {
        let entry = source
            .publish(source.prepare_create(config.clone()).unwrap())
            .unwrap();
        let handle = entry.properties().handle();
        assert_ne!(previous.as_ref(), Some(handle));
        assert_eq!(
            service.desired_catalogs().unwrap(),
            BTreeMap::from([(handle.clone(), config.provider_id().clone())])
        );
        source.remove_exact(handle).unwrap();
        assert!(service.desired_catalogs().unwrap().is_empty());
        previous = Some(handle.clone());
    }
}
