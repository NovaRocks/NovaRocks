// SPDX-License-Identifier: Apache-2.0

//! Read-only checks and per-member startup identities. The manual dispatcher
//! passes the selected member's object back unchanged. Direct runs bind here too.
use super::{LaunchBatch, Scenario, scenario_id};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    isolated_iceberg_rest::{
        ImageIssue, PrivateRestInputs, inspect_local_image, oss::OssConfig,
        shared_minio::SharedMinio,
    },
    reference_inputs::{self, ReferenceInput, ResolvedReference},
    role_template_digest,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    process::Command,
};

pub(super) const BINDINGS: &str = "NOVA_SYSTEM_INPUT_BINDINGS";

#[derive(Default)]
pub(super) struct Checks {
    pub unit: String,
    pub input: String,
    images: BTreeMap<String, (String, String)>,
    private: BTreeMap<PrivateRestInputs, Value>,
    programs: BTreeMap<&'static str, PathBuf>,
    compose: bool,
    files: BTreeSet<String>,
}

impl Checks {
    pub fn select(&mut self, scenario: &dyn Scenario, input: &str) {
        self.unit = scenario_id(scenario.name());
        self.input = input.into();
    }

    pub fn issue(&self, error: &anyhow::Error) -> Value {
        let mut issue = json!({"unit":self.unit, "input":self.input});
        if let Some(reason) = error.downcast_ref::<ImageIssue>() {
            issue["reason"] = json!(reason.to_string());
        }
        issue
    }

    fn inspect(&mut self, reference: &str) -> Result<(String, String)> {
        if let Some(identity) = self.images.get(reference) {
            return Ok(identity.clone());
        }
        let identity = inspect_local_image(reference)?;
        self.images.insert(reference.to_owned(), identity.clone());
        Ok(identity)
    }

    // Preserve the owner of a missing receipt. Each effective reference is
    // resolved once even when members in different batches share it.
    pub fn preflight(&mut self, repository: &Path, batches: &[LaunchBatch<'_>]) -> Result<Value> {
        let mut reference = ResolvedReference::default();
        let mut checked = BTreeSet::new();
        for scenario in members(batches) {
            for input in scenario.declaration().reference_inputs {
                if checked.insert(input) {
                    self.select(scenario, &format!("{input:?}"));
                    let resolved = reference_inputs::resolve(repository, &BTreeSet::from([input]))?;
                    match input {
                        ReferenceInput::GatewayImages => {
                            reference.gateway_images = resolved.gateway_images
                        }
                        ReferenceInput::TrinoImage => reference.trino_image = resolved.trino_image,
                        ReferenceInput::TrinoJdbcDriver => {
                            reference.trino_jdbc_driver = resolved.trino_jdbc_driver
                        }
                        ReferenceInput::TrinoHelmDirectories => {
                            reference.trino_helm_directories = resolved.trino_helm_directories
                        }
                        ReferenceInput::TrinoPythonClient => {
                            reference.trino_python_client = resolved.trino_python_client
                        }
                    }
                }
            }
        }
        self.bind(repository, batches, &mut reference)
    }

    pub fn bind(
        &mut self,
        repository: &Path,
        batches: &[LaunchBatch<'_>],
        reference: &mut ResolvedReference,
    ) -> Result<Value> {
        let mut bindings = json!({});
        let mut trino_platform = None;
        let mut helm = None;
        let mut python = None;
        for scenario in members(batches) {
            let declaration = scenario.declaration();
            self.select(scenario, "scenario inputs");
            // Only check external assets here. The MV Scala bodies and
            // native JSON templates are compiled into the runner.
            for file in &declaration.owned_inputs {
                let external = match Path::new(&file.path)
                    .extension()
                    .and_then(|ext| ext.to_str())
                {
                    Some("scala") => {
                        file.path.starts_with("tests/sql/fixtures/")
                            || file.path.contains("/trino_interop/")
                    }
                    Some("json") => {
                        file.path
                            .starts_with("docs/guides/zh/user-guide/security/security-example/")
                            || file.path.ends_with("/inputs/cl-listing-freeze-v3.json")
                    }
                    Some("py" | "sh" | "java" | "xml" | "properties" | "toml") => true,
                    _ => false,
                };
                if external && self.files.insert(file.path.clone()) {
                    self.input.clone_from(&file.path);
                    let path = repository.join(&file.path);
                    ensure!(path.is_file(), "missing System input {}", file.path);
                    fs::File::open(path)
                        .with_context(|| format!("read System input {}", file.path))?;
                }
            }
            self.input = declaration
                .env_inputs
                .iter()
                .find(|input| input.kind == "file-content")
                .map_or("scenario receipt", |input| input.name)
                .into();
            let mut facts = scenario.bind_run_inputs(&mut |name| self.inspect(name))?;
            self.programs(&declaration, &mut facts)?;
            let fixture = declaration.fixture;
            let oss = fixture.uses_selected_object_store() && OssConfig::selected()?;
            if oss {
                self.input = "private OSS catalog".into();
                OssConfig::check_inputs()?;
                facts["storage"] = json!("aliyun-oss");
            } else if matches!(
                fixture,
                ScenarioFixture::PrivateMvRest
                    | ScenarioFixture::PrivateAggregateRest
                    | ScenarioFixture::PrivateStockRest
            ) {
                self.input = "shared MinIO warehouse".into();
                SharedMinio::load()?;
                facts["storage"] = json!("minio");
            }
            if let Some(profile) = private_profile(fixture, oss) {
                if matches!(
                    profile,
                    PrivateRestInputs::Compose
                        | PrivateRestInputs::ComposeWithSpark
                        | PrivateRestInputs::Publication
                ) && !self.compose
                {
                    self.input = "docker compose".into();
                    ensure!(
                        Command::new("docker")
                            .args(["compose", "version"])
                            .output()?
                            .status
                            .success(),
                        "Docker Compose is unavailable"
                    );
                    self.compose = true;
                }
                self.input = format!("private REST {profile:?}");
                if !self.private.contains_key(&profile) {
                    let images = profile
                        .resolve_with(|name| self.inspect(name))
                        .inspect_err(|error| {
                            // The harness wraps a typed inspection failure with
                            // the fixture key. Other errors can contain paths.
                            if error.downcast_ref::<ImageIssue>().is_some() {
                                self.input = error.to_string();
                            }
                        })?;
                    self.private.insert(profile, images);
                }
                facts["private_images"] = self.private[&profile].clone();
            }
            let needed = declaration
                .reference_inputs
                .into_iter()
                .collect::<BTreeSet<_>>();
            if needed.contains(&ReferenceInput::GatewayImages) {
                for image in &mut reference.gateway_images {
                    self.input.clone_from(&image.alias);
                    let (id, platform) = self.inspect(&image.alias)?;
                    ensure!(
                        platform == reference_inputs::host_platform()?,
                        "unexpected Gateway service platform {platform}"
                    );
                    image.image_id = Some(id);
                }
            }
            if needed.contains(&ReferenceInput::TrinoImage) {
                self.input = "TrinoImage".into();
                if trino_platform.is_none() {
                    let trino = reference
                        .trino_image
                        .as_mut()
                        .context("missing Trino image")?;
                    let (id, platform) = self.inspect(&trino.alias)?;
                    ensure!(
                        platform == reference_inputs::host_platform()?,
                        "unexpected Trino image platform {platform}"
                    );
                    trino.image_id = Some(id);
                    trino_platform = Some(platform);
                }
                facts["trino_platform"] = json!(trino_platform);
            }
            if needed.contains(&ReferenceInput::TrinoPythonClient) {
                self.input = "TrinoPythonClient".into();
                if python.is_none() {
                    let client = reference
                        .trino_python_client
                        .as_ref()
                        .context("missing Python client")?;
                    reference_inputs::check_python_client(repository, client)?;
                    python = Some(reference_inputs::python_client_version(repository)?);
                }
                facts["cpython"] = json!(python);
            }
            if needed.contains(&ReferenceInput::TrinoHelmDirectories) {
                self.input = "TrinoHelmDirectories".into();
                if helm.is_none() {
                    let roles = reference
                        .trino_helm_directories
                        .as_ref()
                        .context("missing Helm roles")?;
                    helm = Some(json!({
                        "coordinator": helm_role_digest(&roles.coordinator)?,
                        "worker": helm_role_digest(&roles.worker)?,
                    }));
                }
                facts["helm_sha256"] = json!(helm);
            }
            if !needed.is_empty() {
                facts["reference"] = serde_json::to_value(reference.subset(&needed))?;
            }
            bindings[&self.unit] = facts;
        }
        Ok(bindings)
    }

    fn programs(&mut self, declaration: &ScenarioDeclaration, facts: &mut Value) -> Result<()> {
        for &program in &declaration.programs {
            self.input = program.into();
            if !self.programs.contains_key(program) {
                let path = std::env::var_os("PATH").context("missing PATH")?;
                let file = std::env::split_paths(&path)
                    .map(|base| base.join(program))
                    .find(|path| executable(path))
                    .with_context(|| format!("missing {program} on PATH"))?;
                self.programs.insert(program, file.canonicalize()?);
            }
            facts["programs"][program] = json!(self.programs[program]);
        }
        Ok(())
    }
}

fn members<'a>(batches: &'a [LaunchBatch<'a>]) -> impl Iterator<Item = &'a dyn Scenario> {
    batches
        .iter()
        .flat_map(|batch| batch.scenarios.iter().copied())
}

fn helm_role_digest(path: &Path) -> Result<String> {
    // write_trino_helm_directories publishes the chart's four role files
    // and at least one catalog in each derived directory.
    for name in [
        "config.properties",
        "node.properties",
        "jvm.config",
        "log.properties",
    ] {
        ensure!(
            path.join(name).is_file(),
            "missing Trino Helm role file {name}"
        );
    }
    let mut catalogs = fs::read_dir(path.join("catalog")).context("read Trino Helm catalogs")?;
    ensure!(
        catalogs.any(|entry| entry.is_ok_and(|entry| {
            let file = entry.path();
            file.is_file() && file.extension().is_some_and(|ext| ext == "properties")
        })),
        "missing Trino Helm catalog"
    );
    role_template_digest(path)
}

fn executable(path: &Path) -> bool {
    let Ok(metadata) = path.metadata() else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    metadata.is_file()
}

// Distinct native launch paths may have the same public fixture label.
fn private_profile(fixture: ScenarioFixture, oss: bool) -> Option<PrivateRestInputs> {
    use ScenarioFixture::*;
    match fixture {
        PrivateStockRest => Some(PrivateRestInputs::Local),
        PrivateMvRest | PrivateAggregateRest => Some(PrivateRestInputs::LocalMv),
        PrivateWarehouseRest if oss => Some(PrivateRestInputs::LocalMv),
        PrivateRest => Some(PrivateRestInputs::Compose),
        PrivateRestWithSpark => Some(PrivateRestInputs::ComposeWithSpark),
        PrivateWarehouseRest
        | PrivateLocalWarehouseRest
        | PublishedDatasetWithPrivateLocalWarehouseRest => Some(PrivateRestInputs::Local),
        PrivateLocalMvRest => Some(PrivateRestInputs::LocalMv),
        PublicationRest => Some(PrivateRestInputs::Publication),
        _ => Option::None,
    }
}

pub(super) fn verify_handoff(path: &Path, actual: &Value) -> Result<()> {
    let selected: Value =
        serde_json::from_slice(&fs::read(path).context("read System input bindings")?)
            .context("decode System input bindings")?;
    ensure!(
        actual.as_object().is_some_and(|map| map.len() == 1) && selected == *actual,
        "selected System inputs changed or belong to another member"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_scenarios_do_not_require_private_object_store_images() {
        let registry = crate::scenarios::all();
        for scenario in super::super::list_scenarios(&registry, true) {
            let fixture = scenario.declaration().fixture;
            for oss in [false, true] {
                let profile = private_profile(fixture, oss);
                assert!(
                    matches!(
                        profile,
                        None | Some(PrivateRestInputs::Local | PrivateRestInputs::LocalMv)
                    ),
                    "{} requires {profile:?} with oss={oss}",
                    scenario.name()
                );
            }
        }
    }

    #[test]
    fn web_ui_scenarios_install_privately_and_declare_package_consumers() {
        let registry = crate::scenarios::all();
        let named = |wanted: &dyn Fn(&dyn crate::scenario::Scenario) -> bool| {
            let mut names: Vec<_> = registry
                .iter()
                .filter(|scenario| wanted(scenario.as_ref()))
                .map(|scenario| scenario.name())
                .collect();
            names.sort_unstable();
            names
        };
        assert_eq!(
            named(&|scenario| scenario.private_installation()),
            [
                "oauth/migration-edge-ui",
                "oauth/web-ui-jwt",
                "oauth/web-ui-oauth2",
                "scan/build-before-probe",
                "web-ui/authentication",
                "web-ui/execution-diagnostics",
                "web-ui/installation",
                "web-ui/query-management",
            ]
        );
        let package = named(&|scenario| {
            let declared = scenario.declaration().env_inputs;
            declared.iter().any(|input| input.name == "NOVA_WEB_UI_JAR")
        });
        assert_eq!(
            package,
            [
                "oauth/migration-edge-ui",
                "oauth/web-ui-jwt",
                "oauth/web-ui-oauth2",
                "web-ui/installation"
            ]
        );
        // The default regression runs without the official package.
        for name in package {
            let scenario = registry.iter().find(|scenario| scenario.name() == name);
            assert!(scenario.unwrap().is_explicit_stage(), "{name}");
        }
    }

    #[test]
    fn only_selected_consumers_require_external_inputs() {
        let registry = crate::scenarios::all();
        let scenario = |name: &str| registry.iter().find(|s| s.name() == name).unwrap();
        let keys = scenario("auth-2/jwt-keys");
        assert_eq!(
            keys.bind_run_inputs(&mut |_| panic!("keys do not use LDAP"))
                .unwrap(),
            json!({})
        );
        for name in ["auth-g5/gateway", "auth-8/gateway-startup"] {
            let gateway = scenario(name);
            assert!(gateway.is_explicit_stage());
            assert_eq!(
                gateway.declaration().reference_inputs,
                [ReferenceInput::GatewayImages]
            );
        }
        let cutover = scenario("oauth/gateway-cutover");
        assert!(cutover.is_explicit_stage());
        assert_eq!(
            cutover.declaration().reference_inputs,
            [
                ReferenceInput::GatewayImages,
                ReferenceInput::TrinoImage,
                ReferenceInput::TrinoJdbcDriver
            ]
        );
        let edge = scenario("oauth/migration-edge-ui");
        assert!(edge.is_explicit_stage());
        assert_eq!(
            edge.declaration().reference_inputs,
            cutover.declaration().reference_inputs
        );
        let catalog = scenario("oauth/migration-sql-catalog");
        assert!(catalog.is_explicit_stage());
        assert_eq!(
            catalog.declaration().reference_inputs,
            [ReferenceInput::TrinoImage, ReferenceInput::TrinoJdbcDriver]
        );
        let nodes = scenario("auth-g5/nodes").declaration();
        assert!(nodes.reference_inputs.is_empty());
        assert!(
            nodes
                .owned_inputs
                .iter()
                .any(|input| input.path.ends_with("/security-example/fe/lake.json"))
        );
        let transition = scenario("auth-g2/mv-transition").declaration();
        assert!(transition.reference_inputs.is_empty());
        assert!(!transition.programs.contains(&"java"));
        let visibility = scenario("auth-g2/query-visibility").declaration();
        assert_eq!(
            visibility.reference_inputs,
            [ReferenceInput::TrinoImage, ReferenceInput::TrinoJdbcDriver]
        );
        assert!(visibility.programs.contains(&"java"));
        let jdbc = scenario("trino-interop/jdbc-probe").declaration();
        assert!(!jdbc.programs.contains(&"java"));
        let manifest = scenario("connector/iceberg-manifest-pruning").declaration();
        assert!(manifest.programs.contains(&"java") && manifest.programs.contains(&"mvn"));
        assert_eq!(
            private_profile(
                scenario("catalog/real-rest-listing").declaration().fixture,
                false
            ),
            Some(PrivateRestInputs::Compose)
        );
        assert_eq!(
            private_profile(
                scenario("limit/distributed-stages").declaration().fixture,
                false
            ),
            Some(PrivateRestInputs::Local)
        );
    }

    #[test]
    fn helm_role_requires_published_files_and_binds_their_contents() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        fs::create_dir(path.join("catalog")).unwrap();
        for name in [
            "config.properties",
            "node.properties",
            "jvm.config",
            "log.properties",
            "catalog/lake.properties",
        ] {
            fs::write(path.join(name), "initial").unwrap();
        }
        let original = helm_role_digest(path).unwrap();
        fs::write(path.join("node.properties"), "changed").unwrap();
        assert_ne!(helm_role_digest(path).unwrap(), original);
        fs::remove_file(path.join("catalog/lake.properties")).unwrap();
        assert!(helm_role_digest(path).is_err());
    }

    #[test]
    fn handoff_rejects_alias_retargeting_and_other_members() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("inputs.json");
        let mut actual = json!({"system-scenario:fixture/a":{"reference":{"trino_image":{"alias":"stock","image_id":"first"}}}});
        fs::write(&file, serde_json::to_vec(&actual).unwrap()).unwrap();
        verify_handoff(&file, &actual).unwrap();
        actual["system-scenario:fixture/a"]["reference"]["trino_image"]["image_id"] =
            json!("second");
        assert!(verify_handoff(&file, &actual).is_err());
        assert!(verify_handoff(&file, &json!({"system-scenario:fixture/b": {}})).is_err());
        actual["system-scenario:fixture/b"] = json!({});
        fs::write(&file, serde_json::to_vec(&actual).unwrap()).unwrap();
        assert!(verify_handoff(&file, &actual).is_err());
    }

    #[test]
    fn image_issue_identifies_member_without_diagnostic_payload() {
        let checks = Checks {
            unit: "system-scenario:fixture/test".into(),
            input: "TrinoImage".into(),
            ..Checks::default()
        };
        for reason in [ImageIssue::Missing, ImageIssue::Unavailable] {
            let error = anyhow::anyhow!("private diagnostic").context(reason);
            assert_eq!(
                checks.issue(&error),
                json!({"unit":"system-scenario:fixture/test","input":"TrinoImage","reason":reason.to_string()})
            );
        }
    }
}
