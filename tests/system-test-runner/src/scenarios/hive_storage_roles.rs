// SPDX-License-Identifier: Apache-2.0

//! Exercise the ordinary file API before a Hive scan is available. The
//! companion AWS storage scenario drives role installation through Iceberg SQL.

use super::connector::{ACCEPTANCE_WORKERS, require_three_backends};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioHeavyReason,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    aws_protocol::{AwsProtocol, Identity, RoleSessions},
    loopback_s3::{LoopbackS3Config, LoopbackS3Fixture, LoopbackS3Object},
};
use novarocks_cluster_types::ClusterRole;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{CatalogHandle, CatalogName, CatalogVersion, OperationIdentity};
use novarocks_fs::{
    FileCancellation, FileErrorKind, FileIdentity, FileReadRange, FsAccessResolver,
    FsAccessResources, ObjectStoreProviderPool, ObjectStoreProviderPoolOptions, TokioFileIoRuntime,
    TokioFileIoSpawner, TokioRefreshExecutor,
};
use novarocks_resource_api::stop::StopSource;
use novarocks_storage_deployment::{RoleStorage, S3DeploymentInput, prepare_s3_deployment};
use std::{future::poll_fn, sync::Arc};

const ROLE: &str = "arn:aws:iam::111122223333:role/orders";
const CALLERS: [&str; 4] = ["coordinator", "worker-a", "worker-b", "worker-c"];

pub(super) struct HiveStorageRoles;

impl Scenario for HiveStorageRoles {
    fn name(&self) -> &'static str {
        "connector/hive-storage-roles"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("object-storage")
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!()).with_workers(ACCEPTANCE_WORKERS)
        .with_heavy(ScenarioHeavyReason{
          reason:"fixture",
          detail:"Requires a private STS service and two object buckets with independent role sessions and a controlled worker denial.",
        })
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let stop = StopSource::new();
        let request = ConnectorRequestContext::try_new(
            context.deadline(),
            stop.view(),
            OperationIdentity::Background,
        )?;
        let storage = LoopbackS3Fixture::start(LoopbackS3Config::for_access_key(CALLERS[0]))?;
        for (bucket, key, value) in [
            ("primary", "orders//new/f", "200"),
            ("primary", "orders/new/f", "100"),
            ("partition", "orders//new/f", "300"),
        ] {
            storage.replace_object_for_test(LoopbackS3Object {
                bucket: bucket.into(),
                key: key.into(),
                bytes: value.as_bytes().to_vec(),
            })?;
        }
        let sessions = CALLERS
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let alias = i as u32 + 1;
                RoleSessions {
                    caller: Identity::new(alias, &format!("base-{name}"), "base-secret", None),
                    initial: Identity::new(alias, name, "temporary", Some("initial")),
                    renewed: Identity::new(alias, name, "temporary", Some("renewed")),
                }
            })
            .collect();
        let sts = AwsProtocol::assume_role(ROLE, "trino-filesystem", "tenant", sessions)?;
        context.action(
            "list as the coordinator and bind the returned locations independently on workers",
        );
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(check(&storage, &sts, &request))?;
        let events = sts.events();
        ensure!(
            events.len() >= CALLERS.len()
                && events.iter().all(|e| e.matched
                    && e.status == Some(200)
                    && e.service.as_deref() == Some("sts")
                    && e.region.as_deref() == Some("eu-central-1")),
            "unexpected STS selection"
        );
        // A response can reach the reader before the service finishes
        // recording its delivery. Order observations by request arrival.
        let mut log = storage.request_log();
        while log.len() < storage.request_count() as usize {
            ensure!(
                std::time::Instant::now() < context.deadline(),
                "storage log did not settle"
            );
            std::thread::yield_now();
            log = storage.request_log();
        }
        log.sort_by_key(|request| request.ordinal);
        let mut evidence = Vec::new();
        for record in &log {
            let index = CALLERS
                .iter()
                .position(|name| Some(*name) == record.credential_key_id.as_deref())
                .context("unknown storage caller")?;
            evidence.push(serde_json::json!({"role_index":index,"path":record.path,"method":record.method,"status":record.status,"bytes":record.bytes_written}));
        }
        std::fs::write(
            context.scenario_root().join("storage-requests.json"),
            serde_json::to_vec_pretty(&evidence)?,
        )?;
        let observed = log
            .iter()
            .map(|event| {
                (
                    event.credential_key_id.as_deref(),
                    event.path.as_str(),
                    event.status,
                )
            })
            .collect::<Vec<_>>();
        ensure!(
            observed
                == [
                    (Some(CALLERS[0]), "/primary", 200),
                    (Some(CALLERS[0]), "/partition", 200),
                    (Some(CALLERS[1]), "/primary/orders//new/f", 206),
                    (Some(CALLERS[2]), "/primary/orders/new/f", 206),
                    (Some(CALLERS[3]), "/partition/orders//new/f", 403),
                    (Some(CALLERS[1]), "/partition/orders//new/f", 206),
                ],
            "unexpected object request sequence"
        );
        Ok(())
    }
}

async fn bind(
    storage: &LoopbackS3Fixture,
    sts: &AwsProtocol,
    index: usize,
    resources: &FsAccessResources,
) -> Result<RoleStorage> {
    let mut deployment = prepare_s3_deployment(S3DeploymentInput {
        role: if index == 0 {
            ClusterRole::Coordinator
        } else {
            ClusterRole::Worker
        },
        enabled: true,
        vended: false,
        rest_signing: false,
        endpoint: Some(storage.endpoint()),
        region: Some("eu-west-1"),
        protocol: None,
        path_style_access: Some(true),
        cross_region_access: None,
        auth_type: Some("IAM_ROLE"),
        iam_role: Some(ROLE),
        role_session_name: None,
        external_id: Some("tenant"),
        sts_endpoint: Some(sts.endpoint()),
        sts_region: Some("eu-central-1"),
        access_key: Some(&format!("base-{}", CALLERS[index])),
        secret_key: Some("base-secret"),
        session_token: None,
        credential_source: None,
        role_name: None,
        ecs_scopes: None,
    })?
    .context("storage disabled")?;
    deployment.install_storage().await?;
    Ok(deployment.bind_reads(
        CatalogHandle::new(
            CatalogName::parse("lake")?,
            CatalogVersion::from_bytes([1; 32]),
        ),
        resources.clone(),
    )?)
}

async fn check(
    storage: &LoopbackS3Fixture,
    sts: &AwsProtocol,
    req: &ConnectorRequestContext,
) -> Result<()> {
    let handle = tokio::runtime::Handle::current();
    let resources = FsAccessResources::new(
        Arc::new(ObjectStoreProviderPool::new(
            ObjectStoreProviderPoolOptions::default(),
        )?),
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(handle.clone())),
        TokioRefreshExecutor::shared(handle.clone()),
        Arc::new(TokioFileIoSpawner::new(handle)),
    );
    let mut roles = Vec::new();
    for i in 0..CALLERS.len() {
        roles.push(bind(storage, sts, i, &resources).await?);
    }
    let cancel = FileCancellation::from_connector_request(req);
    let mut locations = Vec::new();
    for bucket in ["primary", "partition"] {
        let mut entries = roles[0]
            .list(req, &format!("s3://{bucket}/orders//"), true, &cancel)
            .await?;
        while let Some(entry) = poll_fn(|cx| entries.as_mut().poll_next(cx)).await {
            locations.push(entry?.location().to_owned());
        }
    }
    ensure!(
        locations == ["s3://primary/orders//new/f", "s3://partition/orders//new/f"],
        "wrong object prefix or bucket"
    );
    storage.allow_test_principals(&CALLERS[..3]);
    for (index, location, value) in [
        (1, locations[0].as_str(), Some("200")),
        (2, "s3://primary/orders/new/f", Some("100")),
        (3, locations[1].as_str(), None),
        (1, locations[1].as_str(), Some("300")),
    ] {
        let file = roles[index]
            .open(req, FileIdentity::new(location, 3, None), &cancel)
            .await?;
        let bytes = file.read(FileReadRange::bounded(0, 3)?, &cancel).await;
        match value {
            Some(expected) => ensure!(
                bytes?.as_ref() == expected.as_bytes(),
                "wrong object contents"
            ),
            None => ensure!(
                matches!(bytes,Err(error) if error.kind()==FileErrorKind::Permission),
                "worker denial not preserved"
            ),
        }
    }
    Ok(())
}
