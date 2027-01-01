// SPDX-License-Identifier: Apache-2.0

//! Offline binding shared by direct HMS interoperability scenarios.

use super::{connector::ACCEPTANCE_WORKERS, declarations::PREPARED_DATASET};
use crate::scenario::{ScenarioDeclaration, ScenarioEnv, ScenarioFixture};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::hive_input::HiveInput;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, fs};

const INPUT: ScenarioEnv = ScenarioEnv::required_file(
    "NOVA_HIVE_PREPARED_INPUT",
    "Isolated HMS interoperability matrix from protocol.py",
);
pub(super) const REMOVED: &str = "2026-01-02";

#[derive(Deserialize)]
struct Matrix {
    version: u32,
    services: Vec<Service>,
}

#[derive(Deserialize)]
pub(super) struct Service {
    pub(super) version: String,
    pub(super) image_id: String,
    pub(super) container: String,
    removed: String,
    pub(super) prepared: HiveInput,
}

pub(super) fn declaration(file: &str) -> ScenarioDeclaration {
    let mut declaration = ScenarioDeclaration::member(file)
        .with_workers(ACCEPTANCE_WORKERS)
        .with_fixture(ScenarioFixture::Docker)
        .with_heavy(PREPARED_DATASET)
        .with_environment(&[INPUT])
        .with_programs(&["docker"]);
    for path in [
        "tests/system-test-runner/src/scenarios/hive_hms.rs",
        "docker/iceberg-hive/protocol.py",
        "tests/sql/fixtures/hive/Catalogs.java",
        "tests/sql/fixtures/hive/v3/Statistics.java",
        "tests/sql/fixtures/hive/v4/Statistics.java",
        "tests/sql/fixtures/hive/fixture.py",
        "tests/sql/fixtures/hive/files.py",
    ] {
        declaration.owned_inputs.push(OwnedInput {
            path: path.into(),
            kind: InputKind::Container,
        });
    }
    declaration
}

pub(super) fn bind_matrix(
    inspect: &mut dyn FnMut(&str) -> Result<(String, String)>,
) -> Result<(Vec<Service>, Value)> {
    let mut matrix: Matrix = serde_json::from_slice(&fs::read(INPUT.read()?)?)?;
    ensure!(
        matrix.version == 1 && matrix.services.len() == 3,
        "expected the complete HMS matrix"
    );
    let mut entries = Vec::new();
    let (mut ports, mut runs, mut containers) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for (service, version) in matrix.services.iter_mut().zip(["3.1.3", "4.0.0", "4.0.1"]) {
        ensure!(
            service.version == version && service.removed == REMOVED,
            "expected HMS {version} with a deleted partition"
        );
        let (image, platform) = inspect(&format!("novarocks/fixture-hive-metastore:{version}"))?;
        ensure!(
            platform == "linux/amd64" && image == service.image_id,
            "HMS {version} image mismatch"
        );
        service.prepared.validate()?;
        let input = &service.prepared;
        let port: u16 = input
            .endpoints
            .hms_host
            .strip_prefix("thrift://127.0.0.1:")
            .context("expected loopback HMS")?
            .parse()?;
        ensure!(
            port != 0
                && ports.insert(port)
                && runs.insert(input.run_id.clone())
                && service.container.len() == 64
                && service.container.bytes().all(|b| b.is_ascii_hexdigit())
                && containers.insert(service.container.clone()),
            "HMS {version} is not isolated"
        );
        entries.push(
            json!({"version": version, "image": image, "container": service.container,
                "port": port, "run_id": input.run_id}),
        );
    }
    Ok((matrix.services, json!({"hms":entries})))
}
