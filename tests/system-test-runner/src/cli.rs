use anyhow::{Result, bail};
use novarocks_cluster_harness::LaunchProfile;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Measurement {
    PoolReclaim,
    ProcessRise,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Trial {
    Warm,
    Pair,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MemoryOptions {
    pub measurement: Option<Measurement>,
    pub trial: Option<Trial>,
    pub reverse: bool,
}

impl MemoryOptions {
    fn validate(self, cli: &Cli) -> Result<()> {
        if self == Self::default() {
            return Ok(());
        }
        let [name] = cli.only.as_slice() else {
            bail!("memory options require exactly one --only member")
        };
        if cli.list
            || cli.list_default
            || cli.list_declarations
            || cli.has_functional_selectors()
            || cli.launch_profile != LaunchProfile::FaultScenario
            || cli.cluster_size != 3
        {
            bail!("memory options require a direct 1FE+3BE fault scenario");
        }
        const PAIR: &str = "execution-failure/pool-arbitration";
        const PROCESS: &str = "execution-failure/process-memory";
        if !matches!(
            name.as_str(),
            PAIR | PROCESS
                | "execution-failure/pool-drain"
                | "execution-failure/cluster-memory-pressure"
                | "execution-failure/cluster-memory-limits"
                | "task-execution/cte-retained-query-limit"
                | "execution-failure/resource-recovery-policy"
                | "execution-failure/heterogeneous-query-memory-limits-per-node"
                | "memory-attribution/observation-families"
        ) {
            bail!("not a memory trial member: {name}");
        }
        if self.reverse && (self.trial.is_some() || name != PAIR) {
            bail!("--memory-high second requires standalone pool arbitration");
        }
        match self.measurement {
            Some(Measurement::PoolReclaim) if name != PAIR => {
                bail!("pool reclamation requires {PAIR}")
            }
            Some(Measurement::ProcessRise) if name != PROCESS => {
                bail!("process rise requires {PROCESS}")
            }
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cli {
    pub(crate) memory: MemoryOptions,
    pub list: bool,
    pub list_default: bool,
    pub list_declarations: bool,
    pub check_run_inputs: bool,
    pub only: Vec<String>,
    pub features: Vec<String>,
    pub members: Vec<String>,
    pub binary: Option<PathBuf>,
    pub role_template_dir: Option<PathBuf>,
    pub artifact_root: Option<PathBuf>,
    pub cluster_size: usize,
    pub timeout_secs: u64,
    pub launch_profile: LaunchProfile,
}
impl Cli {
    pub fn parse_env() -> Result<Self> {
        Self::parse(std::env::args().skip(1))
    }

    pub fn parse(arguments: impl IntoIterator<Item = String>) -> Result<Self> {
        let mut cli = Self {
            memory: Default::default(),
            list: false,
            list_default: false,
            list_declarations: false,
            check_run_inputs: false,
            only: Vec::new(),
            features: Vec::new(),
            members: Vec::new(),
            binary: None,
            role_template_dir: None,
            artifact_root: None,
            cluster_size: 3,
            timeout_secs: 300,
            launch_profile: LaunchProfile::FaultScenario,
        };
        let mut arguments = arguments.into_iter();
        while let Some(argument) = arguments.next() {
            let mut value = |flag: &str| {
                arguments
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("{flag} requires a value"))
            };
            match argument.as_str() {
                "--measure-pool-reclaim" | "--measure-process-rise" => {
                    if cli.memory.measurement.is_some() {
                        bail!("select a single memory measurement");
                    }
                    cli.memory.measurement = Some(if argument == "--measure-pool-reclaim" {
                        Measurement::PoolReclaim
                    } else {
                        Measurement::ProcessRise
                    });
                }
                "--memory-trial" => {
                    if cli.memory.trial.is_some() {
                        bail!("duplicate --memory-trial");
                    }
                    cli.memory.trial = Some(match value("--memory-trial")?.as_str() {
                        "warm" => Trial::Warm,
                        "pair" => Trial::Pair,
                        _ => bail!("--memory-trial requires warm or pair"),
                    });
                }
                "--memory-high" => {
                    if cli.memory.reverse || value("--memory-high")? != "second" {
                        bail!("only --memory-high second is supported once");
                    }
                    cli.memory.reverse = true;
                }
                "--list" => cli.list = true,
                "--list-declarations" => cli.list_declarations = true,
                "--list-default" => cli.list_default = true,
                "--check-run-inputs" => cli.check_run_inputs = true,
                "--only" => cli.only.push(value("--only")?),
                "--feature" => cli.features.push(value("--feature")?),
                "--member" => cli.members.push(value("--member")?),
                "--binary" => cli.binary = Some(PathBuf::from(value("--binary")?)),
                "--role-template-dir" => {
                    cli.role_template_dir = Some(PathBuf::from(value("--role-template-dir")?))
                }
                "--artifact-root" => {
                    cli.artifact_root = Some(PathBuf::from(value("--artifact-root")?));
                }
                "--cluster-size" => {
                    cli.cluster_size = value("--cluster-size")?.parse().map_err(|_| {
                        anyhow::anyhow!("--cluster-size must be a positive integer")
                    })?;
                }
                "--timeout-secs" => {
                    cli.timeout_secs = value("--timeout-secs")?.parse().map_err(|_| {
                        anyhow::anyhow!("--timeout-secs must be a positive integer")
                    })?;
                }
                "--launch-profile" => {
                    cli.launch_profile = value("--launch-profile")?
                        .parse()
                        .map_err(anyhow::Error::msg)?;
                }
                "--help" | "-h" => bail!(Self::usage()),
                _ => bail!("unknown option {argument}\n{}", Self::usage()),
            }
        }
        if [
            cli.list,
            cli.list_default,
            cli.list_declarations,
            cli.check_run_inputs,
        ]
        .into_iter()
        .filter(|value| *value)
        .count()
            > 1
        {
            bail!("list and input check modes are mutually exclusive");
        }
        if cli.has_functional_selectors() && (!cli.only.is_empty() || cli.list || cli.list_default)
        {
            bail!("--feature and --member cannot be used with --only, --list, or --list-default");
        }
        if cli.cluster_size == 0 {
            bail!("--cluster-size must be >= 1");
        }
        if cli.timeout_secs == 0 {
            bail!("--timeout-secs must be >= 1");
        }
        cli.memory.validate(&cli)?;
        Ok(cli)
    }

    pub(crate) fn has_functional_selectors(&self) -> bool {
        !self.features.is_empty() || !self.members.is_empty()
    }

    pub const fn usage() -> &'static str {
        concat!(
            "usage: novarocks-system-tests [--list | --list-default | --list-declarations | --check-run-inputs] ",
            "[[--only <exact-name>]... | [--feature <id>]... [--member <exact-id>]...] ",
            "[--binary <path> [--role-template-dir <path>] ",
            "--artifact-root <path>] [--cluster-size <N>] [--timeout-secs <N>] ",
            "[--measure-pool-reclaim | --measure-process-rise] [--memory-trial warm|pair | --memory-high second] ",
            "[--launch-profile <fault-scenario|performance>]"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_three_backends() {
        let cli = Cli::parse(Vec::new()).expect("parse defaults");
        assert_eq!(cli.cluster_size, 3);
        assert_eq!(cli.timeout_secs, 300);
        assert_eq!(cli.launch_profile, LaunchProfile::FaultScenario);
    }

    #[test]
    fn parses_distinct_registry_list_modes() {
        let all = Cli::parse(vec!["--list".to_string()]).expect("list all");
        assert!(all.list && !all.list_default);
        let defaults = Cli::parse(vec!["--list-default".to_string()]).expect("list defaults");
        assert!(!defaults.list && defaults.list_default);
        assert!(Cli::parse(vec!["--list".to_string(), "--list-default".to_string()]).is_err());
    }

    #[test]
    fn role_template_directory_is_an_explicit_launch_input() {
        let cli = Cli::parse(["--role-template-dir", "local-template"].map(str::to_owned)).unwrap();
        assert_eq!(cli.role_template_dir, Some(PathBuf::from("local-template")));
        assert!(Cli::parse(["--role-template-dir".into()]).is_err());
        assert!(Cli::parse(["--config".into(), "old.toml".into()]).is_err());
    }

    #[test]
    fn only_is_repeatable() {
        let cli = Cli::parse(vec![
            "--only".to_string(),
            "query-cancel/client-abandonment".to_string(),
            "--only".to_string(),
            "connector/catalog-version-drain".to_string(),
        ])
        .expect("parse repeated selectors");
        assert_eq!(cli.only.len(), 2);
    }

    #[test]
    fn functional_selectors_are_repeatable_and_compose_with_declarations_and_preflight() {
        let cli = Cli::parse(
            [
                "--list-declarations",
                "--feature",
                "limit",
                "--feature",
                "exchange.gather",
                "--member",
                "system-scenario:limit/distributed-stages",
                "--member",
                "system-scenario:limit/zero-before-sender-create",
            ]
            .map(str::to_owned),
        )
        .unwrap();
        assert!(cli.list_declarations);
        assert_eq!(cli.features, ["limit", "exchange.gather"]);
        assert_eq!(
            cli.members,
            [
                "system-scenario:limit/distributed-stages",
                "system-scenario:limit/zero-before-sender-create",
            ]
        );
        for flag in ["--list", "--list-default", "--only"] {
            let mut args = vec!["--feature", "limit", flag];
            if flag == "--only" {
                args.push("limit/distributed-stages");
            }
            let error = Cli::parse(args.into_iter().map(str::to_owned)).unwrap_err();
            assert!(
                error
                    .to_string()
                    .starts_with("--feature and --member cannot be used")
            );
        }
        assert!(Cli::parse(["--feature".to_owned()]).is_err());
        assert!(Cli::parse(["--member".to_owned()]).is_err());
        assert!(
            Cli::parse(["--check-run-inputs", "--member", &cli.members[0]].map(str::to_owned))
                .unwrap()
                .check_run_inputs
        );
    }

    #[test]
    fn parses_clean_launch_profile() {
        let cli = Cli::parse(vec![
            "--launch-profile".to_string(),
            "performance".to_string(),
        ])
        .expect("parse clean launch profile");
        assert_eq!(cli.launch_profile, LaunchProfile::Performance);
    }
}

#[cfg(test)]
mod declaration_tests {
    use super::*;
    #[test]
    fn declarations_need_no_runtime_inputs_and_are_exclusive_with_existing_list_modes() {
        let cli = Cli::parse([
            "--list-declarations".into(),
            "--only".into(),
            "paused/scenario".into(),
        ])
        .unwrap();
        assert!(cli.list_declarations);
        assert_eq!(cli.only, ["paused/scenario"]);
        for flag in ["--list", "--list-default"] {
            assert!(Cli::parse([flag.into(), "--list-declarations".into()]).is_err());
            assert!(!Cli::parse([flag.into()]).unwrap().list_declarations);
        }
    }
}

#[cfg(test)]
mod memory_options {
    use super::*;
    #[test]
    fn memory_trials_require_one_matching_original_member() {
        let parse = |s: &str| Cli::parse(s.split_whitespace().map(str::to_string));
        let pair = "--only execution-failure/pool-arbitration";
        let rise = "--only execution-failure/process-memory --measure-process-rise";
        assert_eq!(parse("").unwrap().memory, MemoryOptions::default());
        assert!(
            parse(&format!(
                "{pair} --measure-pool-reclaim --memory-high second"
            ))
            .unwrap()
            .memory
            .reverse
        );
        for trial in ["warm", "pair"] {
            assert!(parse(&format!("--check-run-inputs {rise} --memory-trial {trial}")).is_ok());
        }
        for invalid in [
            "--measure-process-rise",
            "--memory-trial bad",
            "--memory-trial warm --memory-trial pair",
            "--measure-pool-reclaim --measure-pool-reclaim",
            "--memory-high first",
            "--memory-trial warm --memory-high second",
            "--only execution-failure/pool-arbitration --memory-trial pair",
            "--list-declarations --measure-pool-reclaim",
            "--measure-pool-reclaim --measure-process-rise",
        ] {
            assert!(parse(&format!("{pair} {invalid}")).is_err(), "{invalid}");
        }
        assert!(parse("--feature query.memory --memory-trial pair").is_err());
        assert!(parse(&format!("{rise} --memory-high second")).is_err());
    }
}
