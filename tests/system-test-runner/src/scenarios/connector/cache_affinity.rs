// SPDX-License-Identifier: Apache-2.0

//! Reconstruct the split choice from the committed Parquet inventory and each
//! authorized pre-placement window. No scheduler code is used by the oracle.
use super::*;
use parquet::file::reader::{FileReader, SerializedFileReader};
use sha2::{Digest, Sha256};
use xxhash_rust::xxh3::xxh3_64;

const COUNT: &str = "node-scheduler.cache-preferred-hosts-count";
const LOCAL: &str = "node-scheduler.optimized-local-scheduling";

pub(super) fn prefer_one(overlay: &mut CrossProcessConfigOverlay) {
    overlay.set(RoleTarget::Fe, RoleFile::Config, COUNT, "1");
}

pub(super) fn disable_preference(overlay: &mut CrossProcessConfigOverlay) {
    overlay.set(RoleTarget::Fe, RoleFile::Config, LOCAL, "false");
}

pub(in crate::scenarios) fn range_key(uri: &str, start: u64, length: u64) -> String {
    let mut input = (uri.len() as u64).to_be_bytes().to_vec();
    input.extend_from_slice(uri.as_bytes());
    input.extend_from_slice(&start.to_be_bytes());
    input.extend_from_slice(&length.to_be_bytes());
    format!("{:x}", Sha256::digest(input))
}

pub(super) fn inventory(
    store: &LoopbackS3Fixture,
    paths: &BTreeMap<String, usize>,
) -> Result<BTreeSet<String>> {
    let mut keys = BTreeSet::new();
    for object in store.object_snapshot_for_test() {
        let path = format!("/{}/{}", object.bucket, object.key);
        let Some(&size) = paths.get(&path) else {
            continue;
        };
        ensure!(size == object.bytes.len(), "collision input length changed");
        let reader = SerializedFileReader::new(bytes::Bytes::from(object.bytes))?;
        let groups = reader.metadata().row_groups();
        ensure!(groups.len() == 1, "expected a single row group");
        let c = groups[0].column(0);
        let offset = u64::try_from(c.dictionary_page_offset().unwrap_or(c.data_page_offset()))?;
        keys.insert(range_key(
            &format!("s3:/{path}"),
            offset,
            (size as u64).checked_sub(offset).context("invalid start")?,
        ));
    }
    ensure!(
        !keys.is_empty() && keys.len() == paths.len(),
        "missing canonical Parquet input"
    );
    Ok(keys)
}

pub(in crate::scenarios) fn score(key: &str, node: &str) -> u64 {
    let mut bytes = Vec::new();
    for item in [key, node] {
        bytes.extend_from_slice(&(item.len() as u64).to_be_bytes());
        bytes.extend_from_slice(item.as_bytes());
    }
    xxh3_64(&bytes)
}

fn field<'a>(line: &'a str, name: &str) -> Result<&'a str> {
    line.split_ascii_whitespace()
        .filter_map(|f| f.split_once('='))
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v)
        .with_context(|| format!("missing placement field {name}"))
}

struct Target<'a> {
    node: &'a str,
    process: &'a str,
    task: &'a str,
    preferred: bool,
    ready: bool,
    weight: u64,
}
fn parse_targets(line: &str) -> Result<Vec<Target<'_>>> {
    let bytes = field(line, "window_bytes")?.parse::<u64>()?;
    field(line, "targets")?
        .split(',')
        .map(|s| {
            let parts: Vec<_> = s.split(':').collect();
            ensure!(parts.len() == 9, "invalid target record");
            let ready = parts[4].parse::<bool>()?;
            ensure!(
                ready
                    == (parts[5].parse::<bool>()?
                        && parts[7].parse::<u64>()? < 256 * 100
                        && parts[8].parse::<u64>()? < bytes),
                "target window disagrees with placement"
            );
            Ok(Target {
                node: parts[0],
                process: parts[1],
                task: parts[2],
                preferred: parts[3].parse()?,
                ready,
                weight: parts[6].parse()?,
            })
        })
        .collect()
}

fn start(line: &str, count: usize) -> Result<usize> {
    let mut seed = 0u64;
    for part in field(line, "execution_id")?
        .split(':')
        .take(2)
        .chain([field(line, "fragment")?, field(line, "plan_node")?])
    {
        seed ^= part.parse::<i64>()? as u64;
        seed = seed.wrapping_add(0x9e3779b97f4a7c15);
        seed = (seed ^ (seed >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        seed = (seed ^ (seed >> 27)).wrapping_mul(0x94d049bb133111eb);
        seed ^= seed >> 31;
    }
    Ok((seed % count as u64) as usize)
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    token: &str,
    catalog: &str,
    inventory: &BTreeSet<String>,
    eligible: &[usize],
    count: Option<usize>,
) -> Result<BTreeSet<String>> {
    let expected = eligible
        .iter()
        .map(|&i| {
            Ok((
                format!("be-{i}"),
                context.handle().worker_process_id(i)?.to_string(),
            ))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let mut remaining = inventory.clone();
    let mut workers = BTreeSet::new();
    let mut next = None;
    let log = context.handle().fe_log_contents()?;
    for line in log.lines().filter(|l| {
        l.contains(novarocks_observation_markers::TASK_SPLIT_PLACEMENT)
            && field(l, "token").ok() == Some(token)
            && field(l, "catalog").ok() == Some(catalog)
    }) {
        let key = field(line, "range_key")?;
        ensure!(
            remaining.remove(key),
            "unexpected or duplicate range {key} in {catalog}, remaining {remaining:?}"
        );
        let targets = parse_targets(line)?;
        let actual = targets
            .iter()
            .map(|t| (t.node.to_string(), t.process.to_string()))
            .collect::<BTreeMap<_, _>>();
        ensure!(
            actual == expected && !targets.is_empty(),
            "wrong frozen workers {actual:?} vs {expected:?}"
        );
        let mut ranked = expected.keys().collect::<Vec<_>>();
        ranked.sort_by_key(|node| (std::cmp::Reverse(score(key, node)), *node));
        ranked.truncate(count.unwrap_or(ranked.len()));
        for t in &targets {
            ensure!(
                t.preferred == ranked.iter().any(|n| n.as_str() == t.node),
                "incorrect preferred worker set for {key}"
            );
        }
        let origin = next.unwrap_or(start(line, targets.len())?);
        ensure!(
            field(line, "next")?.parse::<usize>()? == origin
                && field(line, "ordinal")?.parse::<usize>()? == inventory.len() - remaining.len(),
            "rotation or split order changed"
        );
        let (idx, winner) = targets
            .iter()
            .enumerate()
            .filter(|(_, t)| t.ready)
            .min_by_key(|(i, t)| (!t.preferred, t.weight, *i < origin, *i))
            .context("no open target")?;
        ensure!(
            idx == field(line, "chosen")?.parse::<usize>()?
                && winner.process == field(line, "backend")?
                && winner.task == field(line, "task")?,
            "split did not go to the eligible lightest Task"
        );
        workers.insert(winner.process.to_string());
        next = Some((idx + 1) % targets.len());
    }
    ensure!(
        remaining.is_empty(),
        "missing authorized placements for {catalog}: {remaining:?}"
    );
    Ok(workers)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Case {
    One,
    Default,
    Off,
    Eligibility,
    ZeroOn,
    ZeroOff,
}
const CASES: [Case; 6] = [
    Case::One,
    Case::Default,
    Case::Off,
    Case::Eligibility,
    Case::ZeroOn,
    Case::ZeroOff,
];
const PIN: &str = "affinity_single";
const MISSING: &str = "affinity_missing";
const TOTAL: u64 = 45_000_150_000;

impl Case {
    pub(super) fn zero_ttl(self) -> bool {
        matches!(self, Self::ZeroOn | Self::ZeroOff)
    }
    fn count(self) -> Option<usize> {
        match self {
            Self::Off | Self::ZeroOff => None,
            Self::Default => Some(2),
            _ => Some(1),
        }
    }
    fn recipe(self) -> Recipe {
        let query = |catalog| sum_sql(catalog, COLLISION_DATABASE, COLLISION_TABLE);
        let mut sql = vec![query(COLLISION_BLUE_CATALOG)];
        if self == Self::Eligibility {
            sql.extend([query(PIN), query(MISSING)]);
        } else {
            sql.push(query(COLLISION_BLUE_CATALOG));
            if self == Self::Off {
                sql.extend([query(PIN), query(PIN)]);
            }
            if matches!(self, Self::One | Self::Off) {
                sql.push(format!("SELECT sum(v) FROM (SELECT v FROM {COLLISION_BLUE_CATALOG}.{COLLISION_DATABASE}.{COLLISION_TABLE} UNION ALL SELECT v FROM {STATIC_BLUE_CATALOG}.{COLLISION_DATABASE}.{COLLISION_TABLE}) u"));
            }
        }
        Recipe::statements(
            sql.into_iter()
                .map(|sql| Spec::observed(sql, &[READER, GRPC]).with_split_windows())
                .collect(),
        )
    }
}

#[cfg(test)]
pub(super) fn recipes() -> impl Iterator<Item = Recipe> {
    CASES.into_iter().map(Case::recipe)
}

pub(super) fn configure(case: Option<Case>, overlay: &mut CrossProcessConfigOverlay) {
    if case != Some(Case::Default) {
        prefer_one(overlay);
        let enabled = case.is_none_or(|case| case.count().is_some());
        if !enabled {
            disable_preference(overlay);
        }
        overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            LOCAL,
            (!enabled).to_string(),
        );
    }
}

pub(super) fn install(
    case: Case,
    root: &Path,
    launch: &mut ScenarioLaunchConfig,
    cached: &RoleCatalogFixture,
    staging: &RoleCatalogFixture,
) -> Result<()> {
    let mut pinned = cached.clone();
    pinned.name = PIN.into();
    let mut missing = cached.clone();
    missing.name = MISSING.into();
    let wrong = |catalog: &RoleCatalogFixture| {
        let mut other = catalog.clone();
        other.properties.insert(
            "iceberg.rest-catalog.warehouse".into(),
            "s3://unmatched/warehouse".into(),
        );
        other
    };
    for (i, role) in [
        RoleTarget::Be(0),
        RoleTarget::Be(1),
        RoleTarget::Be(2),
        RoleTarget::Fe,
    ]
    .into_iter()
    .enumerate()
    {
        let mut definitions = vec![staging.clone()];
        definitions.push(if case == Case::Eligibility && i == 2 {
            wrong(cached)
        } else {
            cached.clone()
        });
        if matches!(case, Case::Eligibility | Case::Off) {
            match i {
                0 | 3 => definitions.push(pinned.clone()),
                1 => definitions.push(wrong(&pinned)),
                _ => {}
            }
        }
        if case == Case::Eligibility && i == 3 {
            definitions.push(missing.clone());
        }
        PreparedRoleCatalogDirectory::prepare(
            &root.join(format!("catalog-role-{i}")),
            &definitions,
        )?
        .apply_to_overlay(&mut launch.config_overlay, role);
    }
    Ok(())
}

struct Affinity {
    case: Case,
    fixtures: Mutex<Option<StaticCredentialFixtures>>,
    controls: connector_control_plan::Owner,
}

pub(super) fn scenarios() -> impl Iterator<Item = Box<dyn Scenario>> {
    CASES.into_iter().map(|case| {
        Box::new(Affinity {
            case,
            fixtures: Mutex::new(None),
            controls: Default::default(),
        }) as Box<dyn Scenario>
    })
}

impl Scenario for Affinity {
    fn name(&self) -> &'static str {
        match self.case {
            Case::One => "scan/iceberg-cache-preferred-one",
            Case::Default => "scan/iceberg-cache-preferred-default",
            Case::Off => "scan/iceberg-cache-preference-off",
            Case::Eligibility => "scan/iceberg-cache-catalog-eligibility",
            Case::ZeroOn => "scan/iceberg-cache-zero-ttl-on",
            Case::ZeroOff => "scan/iceberg-cache-zero-ttl-off",
        }
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "scan.parallelism",
            secondary: if self.case == Case::Eligibility {
                &["catalog.placement"]
            } else {
                &[]
            },
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        AccessDomainCacheIsolation::default()
            .declaration()
            .with_heavy(PRIVATE_REST)
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        static_credential_launch_config(&self.fixtures, root, deadline, true, Some(self.case))
    }
    fn teardown(&self) -> Result<()> {
        shutdown_static_credentials(&self.fixtures)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        self.case
            .recipe()
            .freeze(&self.controls, size, deadline)
            .map(Some)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        check_managers(context, self.case.zero_ttl())?;
        let config: serde_json::Value =
            serde_json::from_slice(context.effective_launch_config_evidence().artifact_bytes())?;
        let fe = config["semantics"]["roles"]
            .as_array()
            .context("roles")?
            .iter()
            .find(|r| r["role"] == "coordinator")
            .context("missing FE")?;
        ensure!(
            crate::scenario::effective_unsigned(fe, COUNT)?
                == self.case.count().unwrap_or(1) as u64
                && crate::scenario::effective_property(fe, LOCAL)?["value"]["text"]
                    == if self.case.count().is_some() {
                        "true"
                    } else {
                        "false"
                    },
            "wrong split affinity settings"
        );
        let (user, port) = sql_endpoint(context);
        let mut session = SqlSession::new(&user, port, context.deadline())?;
        create_static_catalog_table_and_data(
            &mut session,
            STATIC_BLUE_CATALOG,
            COLLISION_DATABASE,
            COLLISION_TABLE,
            ["1, 100000", "100001, 200000", "200001, 300000"],
        )?;
        let slot = self
            .fixtures
            .lock()
            .map_err(|_| anyhow::anyhow!("fixture lock poisoned"))?;
        let store = &slot.as_ref().context("missing S3 fixture")?.blue;
        let paths = fixed_paths(store)?;
        let keys = inventory(store, &paths)?;
        let mut index = 0;
        let mut read = |context: &mut ScenarioContext,
                        catalog: &str,
                        eligible: &[usize],
                        warm: bool|
         -> Result<()> {
            let selected = self.controls.take(index)?;
            index += 1;
            let token = selected.statement.token.clone();
            let offset = store.request_count();
            let reads = scan_metrics::aggregate(context, selected, TOTAL)?;
            ensure!(
                reads.workers
                    == verify(context, &token, catalog, &keys, eligible, self.case.count())?,
                "actual and scheduled workers differ"
            );
            let source = store
                .request_log()
                .into_iter()
                .filter(|r| r.ordinal > offset && r.method == "GET" && paths.contains_key(&r.path))
                .map(|r| {
                    r.delivered()
                        .map(|r| r.len() as u64)
                        .context("incomplete GET")
                })
                .sum::<Result<u64>>()?;
            ensure!(
                source == reads.external,
                "source range and scan bytes disagree"
            );
            if self.case.zero_ttl() {
                ensure!(source > 0 && reads.cached == 0, "zero TTL reused data");
                for i in 0..ACCEPTANCE_WORKERS {
                    let metrics = context.handle().worker_metrics_text(i)?;
                    ensure!(
                        disk_stat(&metrics, "entries")? == 0
                            && disk_stat(&metrics, "expanding")? == 0,
                        "zero TTL populated worker {i}"
                    );
                }
            } else if warm {
                ensure!(source == 0 && reads.cached > 0, "expected a warm read");
            } else if index == 1 || catalog == PIN {
                // The first footer can populate a page that later column reads
                // use in this very query. Prove the cold fill at the endpoint.
                let delivered =
                    observe_collision(context, store, offset, STATIC_BLUE_KEY_ID, &paths, true)?;
                ensure!(source > 0 && delivered == source, "expected a cold fill");
            }
            Ok(())
        };
        if self.case == Case::Eligibility {
            ensure!(
                keys.iter()
                    .any(|k| score(k, "be-2") > score(k, "be-0").max(score(k, "be-1"))),
                "input lacks an excluded first choice"
            );
            read(context, COLLISION_BLUE_CATALOG, &[0, 1], false)?;
            read(context, PIN, &[0], false)?;
            let selected = self.controls.take(2)?;
            let Err(StatementFailure::Trino(error)) = connector_control_plan::outcome(
                context,
                &selected,
                &mut session,
                &selected.statement.sql,
            )?
            else {
                bail!("missing catalog did not fail placement");
            };
            ensure!(
                error.error_name == "NO_NODES_AVAILABLE"
                    && error.error_code == 65541
                    && error.message.contains(MISSING),
                "wrong catalog failure"
            );
            for i in 0..3 {
                ensure!(
                    error
                        .message
                        .contains(&context.handle().worker_process_id(i)?.to_string()),
                    "missing excluded worker"
                );
            }
            return Ok(());
        }
        read(context, COLLISION_BLUE_CATALOG, &[0, 1, 2], false)?;
        read(
            context,
            COLLISION_BLUE_CATALOG,
            &[0, 1, 2],
            self.case == Case::One,
        )?;
        if self.case == Case::Off {
            read(context, PIN, &[0], false)?;
            read(context, PIN, &[0], true)?;
        }
        if matches!(self.case, Case::One | Case::Off) {
            let selected = self.controls.take(index)?;
            let token = selected.statement.token.clone();
            scan_metrics::aggregate(context, selected, 2 * TOTAL)?;
            verify(
                context,
                &token,
                COLLISION_BLUE_CATALOG,
                &keys,
                &[0, 1, 2],
                self.case.count(),
            )?;
            let log = context.handle().fe_log_contents()?;
            let direct = log
                .lines()
                .filter(|l| {
                    l.contains(novarocks_observation_markers::TASK_SPLIT_PLACEMENT)
                        && field(l, "token").ok() == Some(&token)
                        && field(l, "catalog").ok() == Some(STATIC_BLUE_CATALOG)
                })
                .collect::<Vec<_>>();
            ensure!(
                direct.len() == keys.len()
                    && direct
                        .iter()
                        .all(|l| field(l, "range_key").ok() == Some("none")),
                "mixed scan inherited another catalog's key"
            );
        }
        Ok(())
    }
}

/// Replace only staging data paths, preserving manifest widths. All six
/// fixtures use the same names for the same payloads regardless of write IDs.
fn fixed_paths(store: &LoopbackS3Fixture) -> Result<BTreeMap<String, usize>> {
    let objects = store.object_snapshot_for_test();
    let mut files = objects
        .iter()
        .filter(|o| o.key.ends_with(".parquet"))
        .collect::<Vec<_>>();
    files.sort_by_key(|o| Sha256::digest(&o.bytes));
    ensure!(files.len() == 3, "expected three committed data files");
    let mut paths = BTreeMap::new();
    let mut names = BTreeMap::new();
    for (i, file) in files.into_iter().enumerate() {
        let size = file.bytes.len();
        let reader = SerializedFileReader::new(bytes::Bytes::copy_from_slice(&file.bytes))?;
        let column = reader.metadata().row_group(0).column(0);
        let start = u64::try_from(
            column
                .dictionary_page_offset()
                .unwrap_or(column.data_page_offset()),
        )?;
        let width = file
            .key
            .len()
            .checked_sub("fixed/0-.parquet".len())
            .context("short fixture path")?;
        let key = (0..=u32::MAX)
            .map(|j| format!("fixed/{i}-{j:0width$}.parquet"))
            .find(|name| {
                let range = range_key(
                    &format!("s3://{}/{name}", file.bucket),
                    start,
                    size as u64 - start,
                );
                let target = if i == 0 { 2 } else { i - 1 };
                (0..3).max_by_key(|node| score(&range, &format!("be-{node}"))) == Some(target)
            })
            .context("could not construct fixed split corpus")?;
        store.replace_object_for_test(LoopbackS3Object {
            bucket: file.bucket.clone(),
            key: key.clone(),
            bytes: file.bytes.clone(),
        })?;
        paths.insert(format!("/{}/{key}", file.bucket), size);
        names.insert(file.key.clone(), key);
    }
    for object in objects.into_iter().filter(|o| o.key.ends_with(".avro")) {
        store.replace_object_for_test(LoopbackS3Object {
            bytes: rewrite_fixed_width_paths(&object.bytes, &names)?,
            ..object
        })?;
    }
    Ok(paths)
}
