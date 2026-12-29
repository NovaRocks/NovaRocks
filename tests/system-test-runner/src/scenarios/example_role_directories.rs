// SPDX-License-Identifier: Apache-2.0

use crate::actors::sql::{SqlSession, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig,
};
use anyhow::{Result, ensure};
use novarocks_cluster_harness::{TestClusterOwner, role_template_digest};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use std::collections::BTreeMap;
use std::{fs, path::Path};

const WORKERS: usize = 3;
const ROLE_EXAMPLES: [(&str, &str); 2] = [
    ("fe", "novarocks-coordinator.example"),
    ("be", "novarocks-worker.example"),
];
const CATALOG_ENVIRONMENT: &[ScenarioEnv] = &[
    ScenarioEnv::required_value(
        "NOVAROCKS_ICEBERG_REST_URI",
        "published Iceberg REST endpoint",
    ),
    ScenarioEnv::required_value(
        "NOVAROCKS_ICEBERG_REST_WAREHOUSE",
        "published Iceberg warehouse",
    ),
    ScenarioEnv::required_value("AWS_S3_ENDPOINT", "published object store endpoint"),
    ScenarioEnv::required_value(
        "AWS_S3_ACCESS_KEY_ID",
        "access key for the published Iceberg warehouse",
    ),
    ScenarioEnv::required_value(
        "AWS_S3_SECRET_ACCESS_KEY",
        "secret key for the published Iceberg warehouse",
    ),
];

pub(super) struct ExampleRoleDirectories;

impl Scenario for ExampleRoleDirectories {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("role.configuration")
    }

    fn name(&self) -> &'static str {
        "deployment/example-role-directories"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_fixture(ScenarioFixture::PublishedRest)
            .with_environment(CATALOG_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_heavy(super::declarations::EXPLICIT_DISTRIBUTED);
        for (_, directory) in ROLE_EXAMPLES {
            for file in [
                "catalog/lake.properties",
                "config.properties",
                "log.properties",
                "node.properties",
                "secrets.toml",
            ] {
                declaration.owned_inputs.push(OwnedInput {
                    path: format!("{directory}/{file}"),
                    kind: InputKind::Container,
                });
            }
        }
        declaration.owned_inputs.push(OwnedInput {
            path: format!("{}/novarocks.properties", ROLE_EXAMPLES[0].1),
            kind: InputKind::Container,
        });
        declaration
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let catalog_environment: BTreeMap<String, String> = CATALOG_ENVIRONMENT
            .iter()
            .map(|input| {
                let name = input.input.name;
                let value = input
                    .read()?
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("{name} must be valid UTF-8"))?;
                Ok((name.into(), value))
            })
            .collect::<Result<_>>()?;
        let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let template = root.join("role-template");
        fs::create_dir(&template)?;
        for (role, example) in ROLE_EXAMPLES {
            let source = repository.join(example);
            let copy = template.join(role);
            copy_role_template(&source, &copy)?;
            ensure!(
                role_template_digest(&source)? == role_template_digest(&copy)?,
                "copied {role} example differs from its checked-in directory"
            );
        }
        let digest = role_template_digest(&template)?;
        fs::write(
            root.join("example-role-template.sha256"),
            format!("{digest}\n"),
        )?;

        let mut launch = ScenarioLaunchConfig {
            role_template_dir: Some(template),
            ..Default::default()
        };
        launch.child_environment.fe = catalog_environment.clone();
        launch.child_environment.be = catalog_environment;
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == WORKERS,
            "example role directories require 1FE+3BE"
        );
        let mut sql =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        for (statement, value) in [
            ("SET SESSION task_concurrency = 4", "4"),
            ("RESET SESSION task_concurrency", ""),
        ] {
            sql.execute(statement)?;
            let shown = sql.execute("SHOW SESSION LIKE 'task!_concurrency' ESCAPE '!'")?;
            ensure!(
                matches!(shown.rows.as_slice(), [row]
                    if matches!(row.as_slice(), [TrinoValue::Text(name), TrinoValue::Text(current), TrinoValue::Text(default), ..]
                        if name == "task_concurrency" && current == value && default.is_empty())),
                "unexpected example task width after {statement}"
            );
        }
        let result = sql.execute("SHOW CATALOGS LIKE 'lake'")?;
        ensure!(
            result.rows == [vec![TrinoValue::Text("lake".into())]],
            "local SQL did not return the static lake catalog"
        );
        context
            .action("local Trino SQL returned the static lake catalog from the checked-in example");
        Ok(())
    }
}

fn copy_role_template(source: &Path, destination: &Path) -> Result<()> {
    fs::create_dir(destination)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let target = destination.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_dir() {
            copy_role_template(&entry.path(), &target)?;
        } else {
            ensure!(
                kind.is_file(),
                "example role template entry must be a file or directory: {}",
                entry.path().display()
            );
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}
