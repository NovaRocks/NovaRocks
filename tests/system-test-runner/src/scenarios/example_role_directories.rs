// SPDX-License-Identifier: Apache-2.0

use crate::actors::sql::{SqlSession, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnvironmentInput, ScenarioFeatures,
    ScenarioLaunchConfig,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{TestClusterOwner, role_template_digest};
use std::collections::BTreeMap;
use std::{fs, path::Path};

const CATALOG_ENVIRONMENT: [&str; 5] = [
    "NOVAROCKS_ICEBERG_REST_URI",
    "NOVAROCKS_ICEBERG_REST_WAREHOUSE",
    "AWS_S3_ENDPOINT",
    "AWS_S3_ACCESS_KEY_ID",
    "AWS_S3_SECRET_ACCESS_KEY",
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
        let mut declaration =
            super::declarations::for_member("example_role_directories", self.name(), true);
        declaration.env_inputs = CATALOG_ENVIRONMENT
            .iter()
            .map(|name| ScenarioEnvironmentInput {
                name,
                kind: "value",
            })
            .collect();
        declaration
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let catalog_environment: BTreeMap<String, String> = CATALOG_ENVIRONMENT
            .into_iter()
            .map(|name| {
                let value = std::env::var(name)
                    .with_context(|| format!("missing published REST fixture variable {name}"))?;
                ensure!(
                    !value.is_empty(),
                    "empty published REST fixture variable {name}"
                );
                Ok((name.into(), value))
            })
            .collect::<Result<_>>()?;
        let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let template = root.join("role-template");
        fs::create_dir(&template)?;
        for (role, example) in [
            ("fe", "novarocks-coordinator.example"),
            ("be", "novarocks-worker.example"),
        ] {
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
            context.handle().be_count() == 3,
            "example role directories require 1FE+3BE"
        );
        let mut sql =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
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
