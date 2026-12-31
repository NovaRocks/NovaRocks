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

//! Observe the private groups before operator resolution and compare their
//! original URIs with the paths bound by the request. No object I/O is needed.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use novarocks_cluster_types::ClusterRole;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_fs::AliyunEcsStorageScope;
use novarocks_resource_api::stop::StopSource;

use super::super::deployment_tests::{definition, input, template};
use super::super::node_local_tests;
use super::super::tests::{
    MULTI_VENDED_LOCATIONS, SelectionDifference, TwoLocationVendedResolver, vending_binding,
};
use crate::catalog::object_deletion::{DELETE_BATCH_SIZE, delete_batch_size};
use crate::catalog_config::{IcebergEcsStorageScopes, prepare_s3_deployment};
use crate::fs_io::resolve_request_access_for_locations;

fn request() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(60),
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}

#[test]
fn separates_filesystems_buckets_and_namenodes_and_keeps_original_order() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut settings = input(ClusterRole::Coordinator, "http://127.0.0.1:9");
    settings.access_key = Some("test");
    settings.secret_key = Some("secret");
    let prepared = prepare_s3_deployment(settings).unwrap().unwrap();
    let request = request();
    let binding = template(&runtime)
        .bind_role_deployment(&definition(1), Some(&prepared))
        .unwrap()
        .for_request(request.clone());
    let groups = binding.group_by_access(vec![
        "s3://bucket/z".into(),
        "hdfs://user@first/path".into(),
        "s3://other/k".into(),
        "s3:///missing-bucket".into(),
        "file:///warehouse/z".into(),
        "hdfs://user@second/path".into(),
        "s3a://bucket/a".into(),
        "file:///data/a".into(),
    ]);
    assert_eq!(
        groups.groups,
        vec![
            vec!["s3://bucket/z", "s3a://bucket/a"],
            vec!["hdfs://user@first/path"],
            vec!["s3://other/k"],
            vec!["file:///warehouse/z", "file:///data/a"],
            vec!["hdfs://user@second/path"],
        ]
    );
    assert_eq!(groups.unresolved.len(), 1);
    assert_eq!(groups.unresolved[0].0, "s3:///missing-bucket");
    let access = runtime
        .block_on(resolve_request_access_for_locations(
            &groups.groups[0],
            &binding,
            &request,
        ))
        .unwrap();
    assert_eq!(access.handle().operator_relative_paths(), ["z", "a"]);
    assert_eq!(
        access.handle().paths()[1].location().original(),
        "s3a://bucket/a"
    );
    assert_eq!(delete_batch_size(&access), DELETE_BATCH_SIZE);
}

#[test]
fn same_bucket_vended_selections_must_agree_on_the_complete_group() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let [a, b] = MULTI_VENDED_LOCATIONS;
    for difference in [
        Some(SelectionDifference::Lease),
        Some(SelectionDifference::Epoch),
        Some(SelectionDifference::Domain),
        Some(SelectionDifference::Prefix),
        Some(SelectionDifference::RenewalPath),
        Some(SelectionDifference::MissingRenewalPath),
        Some(SelectionDifference::PrivateGrant),
        None,
    ] {
        let resolver = Arc::new(TwoLocationVendedResolver {
            difference,
            calls: AtomicUsize::new(0),
        });
        let request = request()
            .with_credential_set_id(novarocks_connector_types::CredentialSetId::from_bytes(
                [6; 16],
            ))
            .with_storage_resolver(resolver.clone());
        let binding = vending_binding(&runtime, None, false).for_request(request.clone());
        let groups = binding.group_by_access(vec![b.into(), a.into()]);
        assert!(groups.unresolved.is_empty());
        if difference.is_some() {
            assert_eq!(groups.groups, vec![vec![b], vec![a]], "{difference:?}");
            assert!(
                runtime
                    .block_on(resolve_request_access_for_locations(
                        &[b.into(), a.into()],
                        &binding,
                        &request,
                    ))
                    .is_err()
            );
        } else {
            assert_eq!(groups.groups, vec![vec![b, a]]);
            let access = runtime
                .block_on(resolve_request_access_for_locations(
                    &groups.groups[0],
                    &binding,
                    &request,
                ))
                .unwrap();
            assert_eq!(
                access.handle().operator_relative_paths(),
                ["table/b/data.parquet", "table/a/data.parquet"]
            );
        }
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 4);
    }
}

#[test]
fn ecs_sibling_scopes_resolve_independently_and_uncovered_paths_fail_alone() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let scopes = IcebergEcsStorageScopes {
        metadata: AliyunEcsStorageScope::try_new(&[
            "s3://bucket/a/".into(),
            "s3://bucket/b/".into(),
        ])
        .unwrap(),
        data: AliyunEcsStorageScope::try_new(&["s3://bucket/data/".into()]).unwrap(),
    };
    let mut settings = input(ClusterRole::Coordinator, "http://127.0.0.1:9");
    settings.credential_source = Some("aliyun-ecs-ram-role");
    settings.role_name = Some("catalog-role");
    settings.ecs_scopes = Some(&scopes);
    let prepared = prepare_s3_deployment(settings).unwrap().unwrap();
    let request = request();
    let binding = template(&runtime)
        .bind_role_deployment(&definition(1), Some(&prepared))
        .unwrap()
        .for_request(request.clone());
    let groups = binding.group_by_access(vec![
        "s3://bucket/b/2".into(),
        "s3://bucket/data/f".into(),
        "s3://bucket/a/3".into(),
        "s3://bucket/b/1".into(),
    ]);
    assert_eq!(
        groups.groups,
        vec![
            vec!["s3://bucket/b/2", "s3://bucket/b/1"],
            vec!["s3://bucket/a/3"],
        ]
    );
    assert_eq!(groups.unresolved.len(), 1);
    assert_eq!(groups.unresolved[0].0, "s3://bucket/data/f");
    for group in &groups.groups {
        let access = runtime
            .block_on(resolve_request_access_for_locations(
                group, &binding, &request,
            ))
            .unwrap();
        let resolved: Vec<_> = access
            .handle()
            .paths()
            .iter()
            .map(|path| path.location().original())
            .collect();
        assert_eq!(&resolved, group);
    }

    let node_local = node_local_tests::binding(&runtime);
    let groups = node_local.group_by_access(vec![
        "s3://bucket/allowed/x".into(),
        "s3://bucket/allowed-sibling/y".into(),
    ]);
    assert_eq!(groups.groups, vec![vec!["s3://bucket/allowed/x"]]);
    assert_eq!(groups.unresolved.len(), 1);
    assert_eq!(groups.unresolved[0].0, "s3://bucket/allowed-sibling/y");
}
