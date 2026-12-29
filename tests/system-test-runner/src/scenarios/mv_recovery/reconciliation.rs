// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this
// file to you under the Apache License, Version 2.0 (the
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

//! Observe real index publications at the reader and independent requests at each lake.

use super::*;
use crate::scenario::{ScenarioHeavyReason, definition_input};
use crate::scenarios::mv_uea7::{install_scoped_catalogs, oss_catalog, role_local_rest_catalog};
use novarocks_cluster_harness::CrossProcessCluster;
use novarocks_cluster_harness::publication_catalog::{
    CatalogRequestEvent, CatalogRequestObservation,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

mod checks;
mod external;
mod identity;
mod partial;
mod restart;
use checks::*;

const A: &str = "lake_a";
const B: &str = "lake_b";
const INTERVAL: &str = "novarocks.runtime.mv-rewrite-index-reconciliation-interval-ms";
const FAST: &str = "1000";
const SLOW: &str = "600000";

#[derive(Clone, Copy)]
enum Case {
    Restart,
    External,
    Partial,
}

struct Reconciliation {
    case: Case,
    lakes: Mutex<Vec<Lake>>,
}

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    [Case::Restart, Case::External, Case::Partial]
        .into_iter()
        .map(|case| {
            Box::new(Reconciliation {
                case,
                lakes: Mutex::default(),
            }) as Box<dyn Scenario>
        })
        .collect()
}

struct Lake {
    catalog: &'static str,
    rest: ManagedMvRestFixture,
    reader: PublicationCatalogFixture,
    writer: PublicationCatalogFixture,
}

impl Lake {
    fn start(root: &Path, catalog: &'static str, deadline: Instant) -> Result<Self> {
        let root = root.join(catalog);
        fs::create_dir(&root)?;
        let rest = ManagedMvRestFixture::start_with_selected_storage(&root, deadline)?;
        let proxy = |side: &str| -> Result<PublicationCatalogFixture> {
            let proxy = PublicationCatalogFixture::start(rest.rest_uri().to_owned())?;
            proxy
                .control()?
                .begin_request_recording(&root.join(format!("{side}.jsonl")))?;
            Ok(proxy)
        };
        let reader = proxy("reader")?;
        let writer = proxy("peer")?;
        Ok(Self {
            catalog,
            rest,
            reader,
            writer,
        })
    }

    fn shutdown(&mut self) -> Result<()> {
        let proxies = control_plan::with_cleanup(self.reader.shutdown(), self.writer.shutdown());
        control_plan::with_cleanup(proxies, self.rest.shutdown())
    }
}

fn launch(root: &Path, lakes: &[Lake], peer: bool, interval: &str) -> Result<ScenarioLaunchConfig> {
    let mut launch = ScenarioLaunchConfig::default();
    let mut definitions = Vec::new();
    let mut scopes = BTreeMap::new();
    for lake in lakes {
        let proxy = if peer { &lake.writer } else { &lake.reader };
        let name = lake.catalog;
        let properties = BTreeMap::from([(
            "iceberg.rest-catalog.view-endpoints-enabled".into(),
            "true".into(),
        )]);
        if let Some(storage) = lake.rest.oss_warehouse() {
            definitions.push(oss_catalog(
                storage,
                name,
                proxy.uri(),
                None,
                properties,
                true,
                &mut scopes,
            ));
            continue;
        }
        let prefix = format!("NOVAROCKS_{}_S3", name.to_ascii_uppercase());
        let access = format!("{prefix}_ACCESS_KEY_ID");
        let secret = format!("{prefix}_SECRET_ACCESS_KEY");
        let rest = lake.rest.rest_fixture()?;
        let identity = rest.static_s3_identity();
        for env in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            env.insert(access.clone(), identity.access_key_id.clone());
            env.insert(secret.clone(), identity.secret_access_key.clone());
        }
        let mut definition = role_local_rest_catalog(
            name,
            proxy.uri(),
            &rest.endpoints().rest_mv_warehouse,
            lake.rest.object_store_endpoint()?,
            (&access, &secret),
            properties,
        );
        definition.extension = Some(BTreeMap::from([(
            "iceberg.rest.view-storage-table.enabled".into(),
            "true".into(),
        )]));
        definitions.push(definition);
    }
    let path = root.join(if peer {
        "peer-catalogs"
    } else {
        "reader-catalogs"
    });
    fs::create_dir(&path)?;
    install_scoped_catalogs(&path, &mut launch, &definitions, &scopes)?;
    launch
        .config_overlay
        .set(RoleTarget::Fe, RoleFile::Sidecar, INTERVAL, interval);
    disable_observation_caches(&mut launch);
    if peer {
        launch.rpc_trust_fixture = launch
            .rpc_trust_fixture
            .with_deployment_id("mv_reconciliation_peer")?;
    }
    Ok(launch)
}

// The staged sidecar belongs to this scenario. Change only the FE setting
// read by its successor, preserving all live worker processes and catalogs.
fn restart_with_interval(context: &mut ScenarioContext, old: &str, new: &str) -> Result<()> {
    let path = context
        .handle()
        .runtime_dir()
        .join("roles/fe/novarocks.properties");
    let settings = fs::read_to_string(&path)?;
    let from = format!("{INTERVAL}={old}");
    ensure!(
        settings.lines().filter(|line| *line == from).count() == 1,
        "unexpected reconciliation interval in {}",
        path.display()
    );
    fs::write(&path, settings.replace(&from, &format!("{INTERVAL}={new}")))?;
    restart_coordinator(
        context,
        "restart the reader with the next reconciliation interval",
    )
}

fn intent(
    root: &Path,
    token: &str,
    catalogs: &[&str],
    merges: &[u64],
    install: bool,
) -> Result<FeLaunchIntent> {
    let directory = root.join("barriers");
    let mut actions = vec![
        control_plan::action(
            token,
            json!({"action":"index-observe","token":token,"catalogs":catalogs}),
        ),
        control_plan::index_first(&directory, &format!("{token}-first"))?,
    ];
    for round in merges {
        let id = format!("{token}-merge-{round}");
        actions.push(control_plan::action(
            &id,
            json!({"action":"index-merge","round":round,"token":id,"directory":directory}),
        ));
    }
    if install {
        let id = format!("{token}-install");
        actions.push(control_plan::action(
            &id,
            json!({"action":"index-install","catalog":A,"token":id,"directory":directory}),
        ));
    }
    Ok(FeLaunchIntent::MvActions(actions))
}

impl Scenario for Reconciliation {
    fn name(&self) -> &'static str {
        match self.case {
            Case::Restart => "mv/rewrite-index-restart-and-shutdown",
            Case::External => "mv/rewrite-index-external-changes",
            Case::Partial => "mv/rewrite-index-partial-discovery",
        }
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "mv.rewrite",
            secondary: if matches!(self.case, Case::External) {
                &["iceberg.rest"]
            } else {
                &[]
            },
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let (member, detail) = match self.case {
            Case::Restart => (
                restart::FILE,
                "Two 1FE+3BE deployments with independent readers of private REST and object storage",
            ),
            Case::External => (
                external::FILE,
                "Two 1FE+3BE deployments sharing Java REST and object storage through separate proxies",
            ),
            Case::Partial => (
                partial::FILE,
                "Two 1FE+3BE deployments and two isolated REST and object storage fixtures with four proxies",
            ),
        };
        let mut declaration=ScenarioDeclaration::member(member)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_fixture(ScenarioFixture::PrivateMvRest)
            .with_heavy(ScenarioHeavyReason{reason:"fixture",detail})
            .with_observation(ScenarioObservation::Prelaunch("Record both REST listeners and authorize per-launch index observations before FE startup"));
        for path in [file!(), checks::FILE] {
            declaration
                .owned_inputs
                .push(definition_input(path, InputKind::Container));
        }
        if matches!(self.case, Case::External) {
            for path in [
                "identity.rs",
                "identity/rest.rs",
                "identity/owner.rs",
                "identity/evidence.rs",
            ] {
                declaration.owned_inputs.push(OwnedInput {
                    path: format!(
                        "tests/system-test-runner/src/scenarios/mv_recovery/reconciliation/{path}"
                    ),
                    kind: InputKind::Member,
                });
            }
        }
        declaration
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut lakes = self
            .lakes
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
        ensure!(lakes.is_empty(), "duplicate reconciliation launch");
        lakes.push(Lake::start(root, A, deadline)?);
        if matches!(self.case, Case::Partial) {
            lakes.push(Lake::start(root, B, deadline)?);
        }
        launch(
            root,
            &lakes,
            false,
            if matches!(self.case, Case::External) {
                FAST
            } else {
                SLOW
            },
        )
    }
    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let launches = match self.case {
            Case::Restart => vec![
                FeLaunchIntent::Ordinary,
                intent(root, "cold", &[A], &[], false)?,
            ],
            Case::External => vec![
                intent(root, "external", &[A], &[2, 4, 6, 8], false)?,
                intent(root, "reverse", &[A], &[], false)?,
                intent(root, "java", &[A], &[], false)?,
            ],
            Case::Partial => vec![
                intent(root, "dual", &[A, B], &[], false)?,
                intent(root, "late", &[A, B], &[], true)?,
                intent(root, "denied", &[A, B], &[2, 4, 6], false)?,
            ],
        };
        control_plan::plan(cluster_size, original_deadline, launches).map(Some)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let root = context.scenario_root().to_owned();
        let deadline = context.deadline();
        let lakes = self
            .lakes
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
        let config = launch(&root, &lakes, true, SLOW)?;
        let mut peer = match self.case {
            Case::Restart => context.launch_peer_cluster_with_test_session(
                "stream",
                config,
                control_plan::plan(
                    WORKERS,
                    deadline,
                    vec![intent(&root, "stream", &[A], &[], false)?],
                )?,
            )?,
            _ => context.launch_peer_cluster("writer", config)?,
        };
        let result = (|| {
            if matches!(self.case, Case::Restart) {
                return restart::run(context, &lakes[0], &mut peer);
            }
            let mut writer =
                SqlSession::new(peer.sql_user(), peer.runtime().fe_trino_port, deadline)?;
            match self.case {
                Case::External => external::run(context, &lakes[0], &mut writer),
                Case::Partial => partial::run(context, &lakes[0], &lakes[1], &mut writer),
                Case::Restart => unreachable!(),
            }
        })();
        if result.is_err() {
            peer.retain_runtime_artifacts();
        }
        let result = control_plan::with_cleanup(result, release_waiters(&root));
        control_plan::with_cleanup(result, peer.shutdown())?;
        if matches!(self.case, Case::External) {
            let lake = &lakes[0];
            let result = identity::run(context, &lake.rest, &lake.reader.control()?, lake.catalog);
            control_plan::with_cleanup(result, release_waiters(&root))?;
        }
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let mut lakes = self
            .lakes
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
        // Always close both catalogs even when the first shutdown fails.
        let mut result = Ok(());
        for mut lake in lakes.drain(..) {
            result = control_plan::with_cleanup(result, lake.shutdown());
        }
        result
    }
}

fn identity_scan(context: &mut ScenarioContext) -> Result<Vec<Value>> {
    restart_coordinator(
        context,
        "restart reader before independent Java identity scan",
    )?;
    let scan = Scan::new(context, "java");
    scan.ready(context.handle(), &[A])?;
    scan.release("first")?;
    let events = scan.published(context.handle(), 1)?;
    ensure!(
        detail(&events, 1, "published")?["outcome"] == "complete",
        "incomplete Java identity scan"
    );
    Ok(events)
}
