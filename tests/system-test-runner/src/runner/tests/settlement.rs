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

//! Early returns preserve the cleanup evidence published by the actual owners.

use super::super::*;
use crate::scenario::ScenarioLaunchConfig;
use novarocks_cluster_harness::resource_registration::{self, Registration};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

struct Resource {
    registration: Registration,
    fail_cleanup: bool,
}
impl Drop for Resource {
    fn drop(&mut self) {
        self.registration
            .settle(&if self.fail_cleanup {
                Err(anyhow::anyhow!("owner Drop cleanup failed"))
            } else {
                Ok(())
            })
            .unwrap();
    }
}
struct Fixture {
    mode: &'static str,
    teardown_fails: bool,
    teardowns: AtomicUsize,
}
impl Scenario for Fixture {
    fn features(&self) -> crate::scenario::ScenarioFeatures {
        crate::scenario::ScenarioFeatures::primary("task.lifecycle")
    }

    fn name(&self) -> &'static str {
        "component/settlement-integration"
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let resource = Resource {
            registration: resource_registration::register(
                root,
                "fake",
                "new-resource",
                "fake-project",
            )?,
            fail_cleanup: self.mode == "drop-fails",
        };
        if self.mode == "forgotten" {
            std::mem::forget(resource);
        } else {
            drop(resource);
        }
        if matches!(
            self.mode,
            "drop-fails" | "forgotten" | "launch-config-fails"
        ) {
            bail!("launch preparation failed after resource creation");
        }
        Ok(ScenarioLaunchConfig::default())
    }
    fn root_observation_deadline(&self) -> Result<Option<Instant>> {
        anyhow::ensure!(
            self.mode != "clock-fails",
            "original deadline capture failed"
        );
        Ok(None)
    }
    fn run(&self, _: &mut ScenarioContext) -> Result<()> {
        panic!("test never starts a working cluster")
    }
    fn teardown(&self) -> Result<()> {
        self.teardowns.fetch_add(1, Ordering::SeqCst);
        anyhow::ensure!(!self.teardown_fails, "fixture teardown failed");
        Ok(())
    }
}
fn config(root: &Path) -> RunnerConfig {
    RunnerConfig {
        peer: None,
        memory_warm: false,
        reference: Default::default(),
        build: crate::build_information::BuildInformation::fixture(),
        binary: root.join("deliberately-missing-binary"),
        role_template_dir: root.join("deliberately-missing-config"),
        role_template_sha256: String::new(),
        artifact_root: root.to_owned(),
        cluster_size: 3,
        timeout: Duration::from_millis(100),
        launch_profile: novarocks_cluster_harness::LaunchProfile::FaultScenario,
    }
}
#[test]
fn actual_early_returns_report_owner_cleanup_without_inferring_from_empty_slots() {
    for mode in [
        "drop-fails",
        "forgotten",
        "launch-config-fails",
        "clock-fails",
        "cluster-fails",
    ] {
        for teardown_fails in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let scenario_root = root.path().join("component-settlement-integration");
            let _old = resource_registration::register(
                &scenario_root,
                "fake",
                "old-resource",
                "old-project",
            )
            .unwrap();
            let fixture = Fixture {
                mode,
                teardown_fails,
                teardowns: AtomicUsize::new(0),
            };
            assert!(run_one(&fixture, &config(root.path()), None).is_err());
            assert_eq!(fixture.teardowns.load(Ordering::SeqCst), 1);
            let record: serde_json::Value = serde_json::from_slice(
                &fs::read(scenario_root.join("scenario-teardown.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(
                record["fixture"]["teardown"]["status"],
                if teardown_fails { "failed" } else { "ok" }
            );
            let resources = record["fixture"]["resources"].as_array().unwrap();
            assert_eq!(resources.len(), 1, "old registration excluded");
            assert_eq!(resources[0]["id"], "new-resource");
            assert_eq!(
                resources[0]["state"],
                match mode {
                    "drop-fails" => "cleanup_failed",
                    "forgotten" => "unsettled",
                    _ => "released",
                }
            );
            assert_eq!(
                record["fixture"]["launch_config"],
                if matches!(mode, "drop-fails" | "forgotten" | "launch-config-fails") {
                    "failed"
                } else {
                    "ok"
                }
            );
            assert_eq!(
                record["cluster"]["launch"],
                if mode == "cluster-fails" {
                    "failed"
                } else {
                    "not_attempted"
                }
            );
            assert_eq!(
                record["cluster"]["partial_cleanup"],
                if mode == "cluster-fails" {
                    serde_json::json!("monitor")
                } else {
                    serde_json::Value::Null
                }
            );
        }
    }
}

#[test]
fn retain_mismatch_and_independent_cleanup_sources() {
    use crate::failures::{Source, causes, combine};
    let mismatch = Source::Assertion.at("rows");
    let primary = Err::<(), _>(mismatch.clone().attach(anyhow::anyhow!("mismatch")));
    let result = combine(
        primary,
        Err(anyhow::anyhow!("shutdown failed")),
        Source::Cleanup.at("peer"),
    );
    let result = combine(
        result,
        Err(anyhow::anyhow!("audit failed")),
        Source::Observation.at("audit"),
    );
    let error = result.unwrap_err();
    assert_eq!(
        causes(&error),
        vec![
            mismatch,
            Source::Cleanup.at("peer"),
            Source::Observation.at("audit")
        ]
    );
    assert_eq!(
        causes(&anyhow::anyhow!("mismatch"))[0].source,
        Source::Unknown
    );
}
