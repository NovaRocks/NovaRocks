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

//! Shared local OSS HTTP fixture for Hadoop publication and ADD FILES tests.

use super::*;
use crate::access_binding::IcebergReadBinding;
use crate::catalog_config::{IcebergS3DeploymentInput, prepare_s3_deployment};
use crate::rest_protocol::test_server::{RecordedRequest, Reply};
use novarocks_fs::{
    FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner, TokioRefreshExecutor,
};
use novarocks_spi::connector::{
    CatalogHandle, CatalogProperties, CatalogVersion, ConnectorInstanceId, ConnectorProviderId,
    ConnectorRequestContext, ConnectorStopOwner,
};
use novarocks_types::ClusterRole;
use std::sync::OnceLock;
use std::time::Instant;

const WAREHOUSE: &str = "oss://bucket/warehouse";
pub(crate) const LIST_PATH: &str = "/bucket";
pub(crate) const FIRST_SLOT: &str = "/bucket/warehouse/db/t/metadata/v1.metadata.json";
pub(crate) const NEXT_SLOT: &str = "/bucket/warehouse/db/t/metadata/v2.metadata.json";
pub(crate) const METADATA_DIR: &str = "/bucket/warehouse/db/t/metadata/";
pub(crate) const HINT: &str = "/bucket/warehouse/db/t/metadata/version-hint.text";

pub(crate) fn catalog(
    endpoint: &str,
    declared: Option<bool>,
) -> (Arc<HadoopFileSystemCatalog>, IcebergReadBinding) {
    let runtime = tokio::runtime::Handle::current();
    let binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.clone())),
        TokioRefreshExecutor::shared(runtime.clone()),
        Arc::new(TokioFileIoSpawner::new(runtime.clone())),
    );
    let storage = prepare_s3_deployment(IcebergS3DeploymentInput {
        role: ClusterRole::Fe,
        enabled: true,
        vended: false,
        endpoint: Some(endpoint),
        region: Some("cn-beijing"),
        protocol: Some("oss"),
        oss_conditional_create: declared,
        path_style_access: Some(true),
        access_key: Some("fixture-oss-access"),
        secret_key: Some("fixture-oss-secret"),
        session_token: Some("fixture-oss-token"),
        credential_source: None,
        role_name: None,
        ecs_scopes: None,
    })
    .unwrap()
    .unwrap();
    let properties = CatalogProperties::new(
        CatalogHandle::new(
            ConnectorInstanceId::parse("oss-hadoop-fence").unwrap(),
            CatalogVersion::from_bytes([5; 32]),
        ),
        ConnectorProviderId::parse("iceberg").unwrap(),
        1,
        vec![],
        vec![],
    )
    .unwrap();
    let binding = binding
        .bind_role_deployment(&properties, Some(&storage))
        .unwrap();
    let file_io = crate::fs_io::build_file_io_for_location(WAREHOUSE, binding.clone());
    let catalog = HadoopFileSystemCatalog::new_with_binding(
        file_io,
        WAREHOUSE.into(),
        binding.clone(),
        crate::resources::IcebergCatalogRuntime::new(runtime)
            .iceberg_runtime()
            .clone(),
    );
    (Arc::new(catalog), binding)
}

pub(crate) fn create_request(
    catalog: &HadoopFileSystemCatalog,
    table: &str,
) -> HadoopCreateAttempt {
    use crate::iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema, Type};

    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::optional(
            1,
            "value",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .unwrap();
    let creation = TableCreation::builder()
        .name(table.into())
        .schema(schema)
        .format_version(FormatVersion::V2)
        .build();
    catalog
        .prepare_create_attempt(
            &NamespaceIdent::new("db".into()),
            creation,
            format!("oss-hadoop-{table}"),
        )
        .unwrap()
}

pub(crate) fn with_v1(
    script: crate::rest_protocol::test_server::Script,
) -> (
    crate::rest_protocol::test_server::Script,
    Arc<OnceLock<Vec<u8>>>,
) {
    let original: Arc<OnceLock<Vec<u8>>> = Arc::default();
    let seed = Arc::clone(&original);
    let script = script
        .on("GET", HINT, Reply::bytes(200, b"1\n".to_vec()))
        .on("HEAD", FIRST_SLOT, Reply::status(200))
        .on_fn("GET", FIRST_SLOT, move |_, _| {
            Reply::bytes(200, seed.get().expect("v1 seeded before prepare").clone())
        });
    (script, original)
}

pub(crate) fn context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        ConnectorStopOwner::new().view(),
        64 * 1024,
        256 * 1024,
    )
    .unwrap()
}

pub(crate) fn empty_listing() -> Reply {
    Reply::bytes(
        200,
        b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>".to_vec(),
    )
}

pub(crate) fn error_reply(status: u16, code: &str) -> Reply {
    Reply::bytes(status, format!("<Error><Code>{code}</Code><Message>OSS test response</Message><RequestId>fixture-request</RequestId></Error>").into_bytes())
}

pub(crate) fn assert_object_reads(requests: &[RecordedRequest]) {
    assert!(
        !requests.is_empty(),
        "preparation must observe the actual table scope"
    );
    for request in requests {
        assert!(
            matches!(request.method.as_str(), "GET" | "HEAD"),
            "prepare dispatched {request:?}"
        );
        assert!(
            request
                .header("authorization")
                .unwrap()
                .starts_with("OSS4-HMAC-SHA256 ")
        );
        if request.path().trim_end_matches('/') == "/bucket" {
            let query = request.query().unwrap();
            let parameters: std::collections::BTreeMap<_, _> =
                url::form_urlencoded::parse(query.as_bytes()).collect();
            assert_eq!(
                parameters.get("list-type").map(|value| value.as_ref()),
                Some("2")
            );
            assert!(
                parameters
                    .get("prefix")
                    .is_some_and(|prefix| prefix.starts_with("warehouse/"))
            );
        } else {
            assert!(
                request.path().starts_with("/bucket/warehouse/"),
                "unexpected preparation target {request:?}"
            );
        }
    }
}

pub(crate) fn assert_put_targets(requests: &[RecordedRequest], paths: &[&str]) {
    for request in requests {
        if matches!(request.method.as_str(), "GET" | "HEAD") {
            continue;
        }
        assert!(
            request.method == "PUT" && request.query().is_none() && paths.contains(&request.path()),
            "unexpected OSS request {} {}",
            request.method,
            request.target,
        );
    }
}
