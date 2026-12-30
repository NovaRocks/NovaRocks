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

//! Independent static reads and statement-bound dynamic SQL on one private cluster.
mod dynamic;
mod evidence;
mod static_read;

use super::connector::connector_control_plan::{GRPC, READER};
use super::connector::{await_resource_convergence, require_three_backends, resource_baseline};
use super::iceberg_delete_applicability::{
    GeneratedDeleteReceipt, delete_launch_config, delete_producer_inputs,
    immutable_input_artifacts, produce_delete_receipt, table_name, with_cleanup,
};
use super::sql_execution_controls::{SqlIntentOwner, StatementSpec};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, ensure};
pub(super) use evidence::verify_dop;
use novarocks_cluster_harness::{
    LaunchProfile, RoleFile, RoleTarget,
    delayed_s3::{DelayedS3Config, DelayedS3Proxy},
    isolated_iceberg_rest::IsolatedIcebergRestFixture,
    test_sessions::ClusterTestSessionPlan,
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};

const REQUEST_LIMIT: &str =
    "novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes";
const MIB: u64 = 1 << 20;
const TARGET: usize = 0;
const WORKERS: usize = 3;
/// Keeps the replay read running. Without unread input elsewhere, the query can
/// complete before the target needs its lost reply again.
const KEEPER: usize = 1;
const HOLD: &str = novarocks_dev_controls::QueryLifecycleFaultKind::SplitConsumptionHold.as_str();
const DROP_ACK: &str =
    novarocks_dev_controls::QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop.as_str();

#[derive(Clone, Copy, PartialEq, Eq)]
enum Group {
    Default,
    Expanded,
    Replay,
    Affinity,
}
impl Group {
    fn steps(self) -> &'static [&'static str] {
        match self {
            Self::Default => &["static", "single", "pressure"],
            Self::Expanded => &["static"],
            Self::Affinity => &["affinity"],
            Self::Replay => &["replay"],
        }
    }
    fn producer(self) -> &'static str {
        match self {
            Self::Default | Self::Affinity => "large-default",
            Self::Expanded => "large-expanded",
            Self::Replay => "large-replay",
        }
    }
}

struct Input {
    receipt: GeneratedDeleteReceipt,
    proxy: DelayedS3Proxy,
}
impl Input {
    fn case(&self, name: &str) -> Result<&Value> {
        let name = if name == "affinity" { "pressure" } else { name };
        let case = &self.receipt.value["large_reads"][name];
        ensure!(
            case["case"] == name && case["java_row_read"]["status"] == "success",
            "missing independent {name} read"
        );
        Ok(case)
    }
    fn statement(&self, name: &str, faults: Vec<(usize, &'static str)>) -> Result<StatementSpec> {
        let case = self.case(name)?;
        let table = table_name(case["table"].as_str().context("missing table")?)?;
        let snapshot = case["snapshot_id"].as_i64().context("missing snapshot")?;
        Ok(StatementSpec {
            sql: format!("SELECT id,k,v FROM {table} FOR VERSION AS OF {snapshot}"),
            observations: (0..3)
                .flat_map(|index| [(index, READER, None), (index, GRPC, None)])
                .collect(),
            faults,
        })
    }
}
struct Fixture {
    rest: IsolatedIcebergRestFixture,
    input: Option<Input>,
}
struct LargeRead {
    group: Group,
    fixture: Mutex<Option<Fixture>>,
    controls: SqlIntentOwner,
}

pub(super) fn affinity() -> Box<dyn Scenario> {
    Box::new(LargeRead {
        group: Group::Affinity,
        fixture: Mutex::new(None),
        controls: SqlIntentOwner::for_large_reads(),
    })
}

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    [Group::Default, Group::Expanded, Group::Replay]
        .into_iter()
        .map(|group| {
            Box::new(LargeRead {
                group,
                fixture: Mutex::new(None),
                controls: SqlIntentOwner::for_large_reads(),
            }) as Box<dyn Scenario>
        })
        .collect()
}

fn write(path: impl AsRef<Path>, value: Value) -> Result<()> {
    fs::write(path, serde_json::to_vec_pretty(&value)?)?;
    Ok(())
}
impl Scenario for LargeRead {
    fn name(&self) -> &'static str {
        match self.group {
            Group::Default => "connector/iceberg-large-read-default",
            Group::Expanded => "connector/iceberg-static-read-expanded",
            Group::Replay => "connector/iceberg-split-replay",
            Group::Affinity => "scan/iceberg-cache-affinity",
        }
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary(if self.group == Group::Affinity {
            "scan.parallelism"
        } else {
            "iceberg.delete-read"
        })
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        (self.group != Group::Expanded).then_some(LaunchProfile::FaultScenario)
    }
    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        ensure!(
            self.group == Group::Expanded || profile == LaunchProfile::FaultScenario,
            "selected split actions require the managed fault scenario profile"
        );
        Ok(())
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration=ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRestWithSpark)
            .with_programs(&["python3"])
            .with_environment(super::declarations::DOCKER_ENVIRONMENT)
            .with_workers(3)
            .with_heavy(super::declarations::PRIVATE_REST_SPARK)
            .with_observation(if self.group==Group::Expanded {
                ScenarioObservation::DuringExecution("Observe original static Task admission and readback")
            } else {
                ScenarioObservation::Prelaunch("Freeze exact SQL observations and the split consumption holds and one terminal replay action")
            });
        if self.group == Group::Affinity {
            for path in [
                "src/scenarios/iceberg_cache_affinity.rs",
                "src/scenarios/connector/cache_affinity.rs",
                "src/scenarios/connector.rs",
                "src/scenarios/sql_execution_controls.rs",
            ] {
                declaration
                    .owned_inputs
                    .push(crate::scenario::definition_input(
                        path,
                        InputKind::Container,
                    ));
            }
        }
        declaration.owned_inputs.extend(delete_producer_inputs());
        for path in [
            "tests/sql/fixtures/iceberg-delete-applicability/large-read.scala",
            "tests/system-test-runner/src/scenarios/iceberg_delete_applicability.rs",
            "tests/system-test-runner/src/scenarios/iceberg_delete_oracle.rs",
            "tests/system-test-runner/src/scenarios/iceberg_large_read/dynamic.rs",
            "tests/system-test-runner/src/scenarios/iceberg_large_read/evidence.rs",
            "tests/system-test-runner/src/scenarios/iceberg_large_read/static_read.rs",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: path.into(),
                kind: InputKind::Container,
            });
        }
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("large read fixture lock poisoned"))?;
        ensure!(slot.is_none(), "large read fixture already launched");
        let fixture = slot.insert(Fixture {
            rest: IsolatedIcebergRestFixture::start_with_spark_until(root, deadline)?,
            input: None,
        });
        let rest = &fixture.rest;
        write(
            root.join("large-read-runtime.json"),
            serde_json::to_value(rest.runtime_identity()?)?,
        )?;
        let receipt = produce_delete_receipt(rest, root, deadline, self.group.producer())?;
        let proxy = DelayedS3Proxy::start(DelayedS3Config {
            downstream: rest.endpoints().minio_endpoint.clone(),
            delay: Duration::ZERO,
        })?;
        for (index, artifact) in receipt.value["artifacts"]
            .as_array()
            .context("missing input inventory")?
            .iter()
            .enumerate()
        {
            let key = artifact["path"]
                .as_str()
                .and_then(|path| path.strip_prefix("s3://"))
                .context("expected S3 object")?;
            proxy.label_object(&format!("/{key}"), &format!("large_{index}"))?;
        }
        let input = fixture.input.insert(Input { receipt, proxy });
        let mut launch = delete_launch_config(
            root,
            rest,
            self.group == Group::Affinity,
            input.proxy.endpoint(),
        )?;
        if self.group == Group::Affinity {
            let choices = super::iceberg_cache_affinity::expected(input.case("pressure")?)?;
            write(root.join("preferred-ranges.json"), json!(choices))?;
            launch.config_overlay.set(
                RoleTarget::Fe,
                RoleFile::Config,
                "node-scheduler.cache-preferred-hosts-count",
                "1",
            );
        } else if self.group == Group::Replay {
            for role in [RoleTarget::Fe, RoleTarget::AllBe] {
                launch.config_overlay.set(
                    role,
                    RoleFile::Sidecar,
                    REQUEST_LIMIT,
                    (40 * MIB).to_string(),
                );
            }
        } else {
            static_read::configure(&mut launch, self.group == Group::Expanded)?;
        }
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("large read fixture lock poisoned"))?;
        let input = slot
            .as_ref()
            .and_then(|f| f.input.as_ref())
            .context("missing large read input")?;
        Ok(match self.group {
            Group::Expanded => None,
            Group::Affinity => {
                let (i, _) = super::iceberg_cache_affinity::expected(input.case("pressure")?)?;
                Some(self.controls.freeze(
                    vec![input.statement("pressure", vec![(i, HOLD)])?],
                    &[],
                    size,
                    deadline,
                )?)
            }
            Group::Default => Some(self.controls.freeze(
                vec![
                    input.statement("single", vec![])?,
                    input.statement(
                        "pressure",
                        (0..WORKERS).map(|index| (index, HOLD)).collect(),
                    )?,
                ],
                &[],
                size,
                deadline,
            )?),
            Group::Replay => Some(self.controls.freeze_terminal_split_replay(
                vec![input.statement("replay", vec![(TARGET, DROP_ACK), (KEEPER, HOLD)])?],
                0,
                size,
                deadline,
            )?),
        })
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("large read fixture lock poisoned"))?;
        let fixture = slot.as_ref().context("missing large read fixture")?;
        let input = fixture.input.as_ref().context("missing large read input")?;
        let root = context.scenario_root().to_path_buf();
        let mut progress =
            json!({"receipt":input.receipt.path,"sha256":input.receipt.sha256,"steps":{}});
        for &name in self.group.steps() {
            progress["steps"][name] = json!("not run");
        }
        let report = root.join("large-read-steps.json");
        write(&report, progress.clone())?;
        if self.group != Group::Expanded {
            let effective: Value = serde_json::from_slice(
                context.effective_launch_config_evidence().artifact_bytes(),
            )?;
            let roles = effective["semantics"]["roles"]
                .as_array()
                .context("missing role configurations")?;
            ensure!(roles.len() == 4, "expected 1FE+3BE configuration");
            let expected = if self.group == Group::Replay {
                40 * MIB
            } else {
                64 * MIB
            };
            let mut checked = vec![];
            for role in roles {
                let bytes = crate::scenario::effective_unsigned(role, REQUEST_LIMIT)?;
                ensure!(
                    bytes == expected,
                    "unexpected effective role request limit {bytes}"
                );
                checked.push(json!({"role":role["role"],"request_bytes":bytes}));
            }
            write(root.join("split-config.json"), json!(checked))?;
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let closures = runtime.block_on(async {
            let io = immutable_input_artifacts(&fixture.rest, &[&input.receipt]).await?;
            super::iceberg_delete_oracle::large_read_closures(
                &input.receipt.value["large_reads"],
                io,
            )
            .await
        })?;
        write(root.join("large-read-closures.json"), closures)?;
        for &name in self.group.steps() {
            let baseline = resource_baseline(context)?;
            let case = input.case(name)?;
            context.action(format!("verify private Iceberg {name} read"));
            let primary = if name == "static" {
                static_read::run(context, &fixture.rest, case, self.group == Group::Expanded)
            } else {
                let index = usize::from(name == "pressure");
                dynamic::run(
                    context,
                    self.controls.take(index)?,
                    name,
                    case,
                    &input.proxy,
                )
            };
            let cleanup = await_resource_convergence(context, &baseline, name);
            progress["steps"][name] =
                json!({"passed":primary.is_ok(),"resource_converged":cleanup.is_ok()});
            let result = with_cleanup(primary, cleanup);
            with_cleanup(result, write(&report, progress.clone()))?;
        }
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("large read fixture lock poisoned"))?
            .take();
        if let Some(Fixture { mut rest, input }) = fixture {
            drop(input);
            rest.shutdown()?;
        }
        Ok(())
    }
}
