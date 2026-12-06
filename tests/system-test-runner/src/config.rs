use crate::cli::Cli;
use anyhow::{Context, Result, bail};
use novarocks_cluster_harness::LaunchProfile;
use std::path::PathBuf;

const DEFAULT_ROLE_TEMPLATE_DIR: &str = "tools/ci/fixtures/system-scenarios-base";
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct RunnerConfig {
    pub reference: novarocks_cluster_harness::reference_inputs::ResolvedReference,
    pub build: crate::build_information::BuildInformation,
    pub binary: PathBuf,
    pub role_template_dir: PathBuf,
    pub role_template_sha256: String,
    pub artifact_root: PathBuf,
    pub cluster_size: usize,
    pub timeout: Duration,
    pub fixture_budget: novarocks_cluster_harness::fixture_run::RunBudget,
    pub launch_profile: LaunchProfile,
}

impl RunnerConfig {
    pub fn from_cli(cli: &Cli, build: crate::build_information::BuildInformation) -> Result<Self> {
        let binary = cli
            .binary
            .clone()
            .context("--binary is required when running scenarios")?;
        if !binary.is_file() {
            bail!("--binary path does not name a file: {}", binary.display());
        }
        let role_template_dir = cli
            .role_template_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from(DEFAULT_ROLE_TEMPLATE_DIR));
        if !role_template_dir.join("fe").is_dir() || !role_template_dir.join("be").is_dir() {
            bail!(
                "--role-template-dir must contain fe and be role directories: {}",
                role_template_dir.display()
            );
        }
        let role_template_sha256 =
            novarocks_cluster_harness::role_template_digest(&role_template_dir)
                .with_context(|| format!("digest role template {}", role_template_dir.display()))?;
        let role_template_dir = role_template_dir.canonicalize()?;
        let artifact_root = match &cli.artifact_root {
            Some(path) => path.clone(),
            None if cli.check_run_inputs => PathBuf::new(),
            None => bail!("--artifact-root is required when running scenarios"),
        };
        Ok(Self {
            reference: Default::default(),
            build,
            binary,
            role_template_dir,
            role_template_sha256,
            artifact_root,
            cluster_size: cli.cluster_size,
            timeout: Duration::from_secs(cli.timeout_secs),
            fixture_budget: novarocks_cluster_harness::fixture_run::RunBudget::from_environment(
                cli.fixture_budget_secs,
            )?,
            launch_profile: cli.launch_profile,
        })
    }
}
