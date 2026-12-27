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

//! Resolve a policy from the actual role generation, including after a replacement.
#![cfg(novarocks_dev_controls)]
use novarocks_access_control::*;
use novarocks_access_control_rules::DefaultSystemAccessControl;
use novarocks_access_control_testkit::{Call, TestPolicy};
use novarocks_catalog::{ConnectorControlHost, test_support::test_control_binding_for};
use novarocks_connector_api::connector::{
    ConnectorControlRoleBinding, NormalizedCatalogProperties,
};
use novarocks_connector_types::{CatalogName, CatalogProperties, CatalogVersion, ConnectorName};
use std::sync::Arc;

fn install(host: &ConnectorControlHost, name: &CatalogName, id: u8, policy: Arc<TestPolicy>) {
    let properties = CatalogProperties::new(
        CatalogHandle::new(name.clone(), CatalogVersion::from_bytes([id; 32])),
        ConnectorName::parse("iceberg").unwrap(),
        1,
        vec![],
        vec![],
    )
    .unwrap();
    let binding = test_control_binding_for(name.clone(), id)
        .with_catalog_properties(properties.clone())
        .unwrap();
    novarocks_catalog::test_support::register_role_binding(
        host,
        ConnectorControlRoleBinding::try_new(
            policy,
            NormalizedCatalogProperties::try_new(properties).unwrap(),
            Arc::new(binding),
            None,
            None,
        )
        .unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn catalog_policy_follows_the_published_instance() {
    let host = ConnectorControlHost::new()
        .with_system_policies(vec![Arc::new(DefaultSystemAccessControl)])
        .unwrap();
    let name = CatalogName::parse("lake").unwrap();
    let first = Arc::new(TestPolicy::default());
    let second = Arc::new(TestPolicy::default());
    second.decide(|_, _| Err(AccessError::Denied("catalog closed".into())));
    let subject = AccessSubject::new("reader", vec!["accounting".into()]).unwrap();
    let policy = host.access_control();
    let check = || policy.check_catalog(&subject, "lake", &CatalogAction::ShowSchemas);
    install(&host, &name, 1, first.clone());
    let (entered, release) =
        first.suspend(Call::Catalog("lake".into(), CatalogAction::ShowSchemas));
    // An in-flight check keeps its policy. The host is free to replace the
    // generation, and a subsequent check must resolve the new binding.
    let (result, ()) = tokio::join!(check(), async {
        entered.await.unwrap();
        novarocks_catalog::test_support::retire_current(&host, &name).unwrap();
        assert!(matches!(
            check().await,
            Err(AccessError::SourceUnavailable(_))
        ));
        install(&host, &name, 2, second.clone());
        release.send(Ok(())).unwrap();
    });
    result.unwrap();
    assert!(matches!(check().await, Err(AccessError::Denied(_))));
    for instance in [first, second] {
        assert_eq!(
            instance.calls(),
            vec![(
                subject.clone(),
                Call::Catalog("lake".into(), CatalogAction::ShowSchemas)
            )]
        );
    }
}

#[tokio::test]
async fn owner_group_source_is_shared_with_the_configured_host() {
    use novarocks_access_control_testkit::TestUserGroups;
    let source = Arc::new(TestUserGroups::default());
    let host = ConnectorControlHost::new()
        .with_user_groups(source.clone())
        .with_system_policies(vec![Arc::new(DefaultSystemAccessControl)])
        .unwrap();
    let groups = host.user_groups();
    for group in ["loaders", "sales"] {
        source
            .groups
            .lock()
            .unwrap()
            .insert("Owner".into(), Ok(vec![group.into()]));
        let owner = groups.subject("Owner").await.unwrap();
        assert_eq!(owner.user().as_ref(), "Owner");
        assert_eq!(owner.groups(), [group]);
    }
    assert_eq!(*source.calls.lock().unwrap(), ["Owner", "Owner"]);
}
