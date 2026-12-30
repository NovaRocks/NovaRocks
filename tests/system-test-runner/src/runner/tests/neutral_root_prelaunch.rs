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

//! Prelaunch failures retain their original sources and tear down each neutral root once.

use super::super::*;
use crate::scenario::ScenarioLaunchConfig;
use novarocks_cluster_harness::LaunchProfile;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
enum Mode {
    LaunchFailure,
    MissingProgram,
    ClockFailure,
    Neutral,
}
#[derive(Debug)]
struct OriginalSource(Arc<u8>);
impl std::fmt::Display for OriginalSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("original prelaunch component source")
    }
}
impl std::error::Error for OriginalSource {}
struct Fixture {
    mode: Mode,
    clock: Mutex<Option<Instant>>,
    primary: Arc<u8>,
    secondary: Arc<u8>,
    teardowns: AtomicUsize,
}
impl Fixture {
    fn new(mode: Mode) -> Self {
        Self {
            mode,
            clock: Mutex::new(None),
            primary: Arc::new(7),
            secondary: Arc::new(9),
            teardowns: AtomicUsize::new(0),
        }
    }
    fn error(source: &Arc<u8>) -> anyhow::Error {
        std::io::Error::other(OriginalSource(source.clone())).into()
    }
}
impl Scenario for Fixture {
    fn features(&self) -> crate::scenario::ScenarioFeatures {
        crate::scenario::ScenarioFeatures::primary("task.lifecycle")
    }

    fn name(&self) -> &'static str {
        "component/neutral-prelaunch-refusal"
    }
    fn private_installation(&self) -> bool {
        matches!(self.mode, Mode::MissingProgram)
    }
    fn launch_config(&self, _: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        if matches!(self.mode, Mode::LaunchFailure) {
            return Err(Self::error(&self.primary).context("prepare original fixture"));
        }
        let mut clock = self.clock.lock().unwrap();
        assert!(clock.is_none());
        *clock = Some(Instant::now() + Duration::from_secs(20));
        Ok(ScenarioLaunchConfig::default())
    }
    fn root_observation_deadline(&self) -> Result<Option<Instant>> {
        if matches!(self.mode, Mode::ClockFailure) {
            return Err(Self::error(&self.primary));
        }
        Ok(*self.clock.lock().unwrap())
    }
    fn run(&self, _: &mut ScenarioContext) -> Result<()> {
        panic!("prelaunch refusal must never enter a role-backed scenario");
    }
    fn teardown(&self) -> Result<()> {
        self.teardowns.fetch_add(1, Ordering::SeqCst);
        if matches!(self.mode, Mode::LaunchFailure | Mode::ClockFailure) {
            Err(Self::error(&self.secondary).context("release original fixture"))
        } else {
            Ok(())
        }
    }
}
fn configuration(root: &std::path::Path) -> RunnerConfig {
    RunnerConfig {
        peer: None,
        memory_warm: false,
        reference: Default::default(),
        build: crate::build_information::BuildInformation::fixture(),
        binary: root.join("no-binary"),
        role_template_dir: root.join("no-config"),
        role_template_sha256: String::new(),
        artifact_root: root.into(),
        cluster_size: 3,
        timeout: Duration::from_secs(20),
        launch_profile: LaunchProfile::FaultScenario,
    }
}
fn assert_source(error: &anyhow::Error, expected: &Arc<u8>) {
    let io = error.downcast_ref::<std::io::Error>().unwrap();
    let source = io
        .get_ref()
        .unwrap()
        .downcast_ref::<OriginalSource>()
        .unwrap();
    assert!(Arc::ptr_eq(&source.0, expected));
}
#[test]
fn zero_scenario_timeout_refuses_before_launch_config_side_effect() {
    let root = tempfile::tempdir().unwrap();
    let fixture = Fixture::new(Mode::Neutral);
    let mut config = configuration(root.path());
    config.timeout = Duration::ZERO;
    let error = run_one(&fixture, &config, None).unwrap_err();
    assert!(format!("{error:#}").contains("system scenario deadline expired"));
    assert!(fixture.clock.lock().unwrap().is_none());
    assert_eq!(fixture.teardowns.load(Ordering::SeqCst), 1);
}

#[test]
fn a_failed_private_installation_stops_before_launch_config() {
    let root = tempfile::tempdir().unwrap();
    let fixture = Fixture::new(Mode::MissingProgram);
    let error = run_one(&fixture, &configuration(root.path()), None).unwrap_err();
    assert!(format!("{error:#}").contains("copy the server program"));
    assert!(fixture.clock.lock().unwrap().is_none());
    assert_eq!(fixture.teardowns.load(Ordering::SeqCst), 1);
}

#[test]
fn actual_launch_and_clock_errors_retain_both_original_sources_and_teardown_once() {
    let root =
        std::env::temp_dir().join(format!("novarocks-neutral-source-{}", std::process::id()));
    for mode in [Mode::LaunchFailure, Mode::ClockFailure] {
        let fixture = Fixture::new(mode);
        let outcome = run_one(&fixture, &configuration(&root), None);
        let cleanup = std::fs::remove_dir_all(&root);
        assert!(cleanup.is_ok());
        let error = outcome.unwrap_err();
        let failure = error.downcast_ref::<PrelaunchScenarioFailure>().unwrap();
        assert_source(failure.primary.as_ref().unwrap(), &fixture.primary);
        assert_source(failure.fixture.as_ref().unwrap(), &fixture.secondary);
        assert!(failure.settlement.is_none());
        assert!(observed_failure_presentation(&error).is_none());
        let shown = format!("{error:#}");
        assert!(shown.contains("original prelaunch component source"));
        if matches!(mode, Mode::LaunchFailure) {
            assert!(shown.contains(
                "primary: prepare original fixture: original prelaunch component source"
            ));
        }
        assert!(shown.contains(
            "fixture teardown failed: release original fixture: original prelaunch component source"
        ));
        assert_eq!(fixture.teardowns.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn neutral_topology_refusals_keep_one_original_teardown() {
    let root =
        std::env::temp_dir().join(format!("novarocks-neutral-topology-{}", std::process::id()));
    for (profile, count) in [
        (LaunchProfile::FaultScenario, 2),
        (LaunchProfile::Performance, 3),
    ] {
        let fixture = Fixture::new(Mode::Neutral);
        let mut config = configuration(&root);
        config.launch_profile = profile;
        config.cluster_size = count;
        let outcome = run_one(&fixture, &config, None);
        let cleanup = std::fs::remove_dir_all(&root);
        assert!(cleanup.is_ok());
        let error = outcome.unwrap_err();
        let failure = error.downcast_ref::<ObservedScenarioFailure>().unwrap();
        assert!(
            failure.primary.is_some() && failure.cluster.is_none() && failure.fixture.is_none()
        );
        assert_eq!(fixture.teardowns.load(Ordering::SeqCst), 1);
    }
}
