// SPDX-License-Identifier: Apache-2.0

//! Hold actual HMS and S3 replies. Ordering is witnessed by reads, terminal
//! pages and cancellation, independent of how long the first batch takes.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{Fixture, Reply, declaration, details, names, part, table},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::{RawResponse, TrinoClient},
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{fs, path::Path, sync::Mutex};

#[derive(Default)]
pub(super) struct HiveIncrementalSplits(Mutex<Option<Fixture>>);

const AMOUNT: &[(&str, &str)] = &[("amount", "bigint")];

fn partitions(count: usize, drop_last: bool) -> Vec<Reply> {
    let keys = (1..=count).map(|i| format!("p={i}")).collect::<Vec<_>>();
    let keys = keys.iter().map(String::as_str).collect::<Vec<_>>();
    let mut replies = vec![table(AMOUNT, &[("p", "int")], false), names(&keys)];
    // The 21-name case has two expected HMS requests, of 10 and 11 names.
    for (start, end) in [(0, count.min(10)), (10, count)] {
        if start >= end {
            continue;
        }
        let returned = (start + 1..=end)
            .rev()
            .filter(|i| !drop_last || *i != count)
            .map(|i| part(&i.to_string(), &format!("s3://current/part-{i}"), true))
            .collect::<Vec<_>>();
        replies.push(details(&keys[start..end], &returned));
    }
    replies
}

fn until(
    actor: &TrinoClient,
    mut page: RawResponse,
    mut ready: impl FnMut() -> bool,
) -> Result<RawResponse> {
    while !ready() {
        page.assert_success()?;
        let next = page
            .next_uri()?
            .context("query finished before the paused operation")?;
        page = actor.get(&next)?;
    }
    Ok(page)
}

fn history(f: &Fixture, start: usize) -> Value {
    let log = f.storage.request_log();
    json!({"hms":f.observed(),"objects":log[start..].iter().map(|r|json!({
        "path":r.path,"status":r.status,"bytes":r.bytes_written,"role":r.credential_key_id
    })).collect::<Vec<_>>()})
}

impl Scenario for HiveIncrementalSplits {
    fn name(&self) -> &'static str {
        "connector/hive-incremental-splits"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "scan.parallelism",
            secondary: &["query.cancel", "task.lifecycle", "trino.protocol"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start_with(root, |base| {
            [("paired", "2"), ("shared", "1")]
                .into_iter()
                .map(|(name, slots)| {
                    let mut catalog = base.clone();
                    catalog.name = name.into();
                    catalog.properties.extend([
                        ("hive.split-loader-concurrency".into(), "2".into()),
                        ("hive.max-split-iterator-threads".into(), slots.into()),
                    ]);
                    catalog
                })
                .collect()
        })?;
        *self.0.lock().unwrap() = Some(fixture);
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let guard = self.0.lock().unwrap();
        let f = guard.as_ref().context("missing incremental scan fixture")?;
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let mut checks = Vec::new();
        let result = (|| -> Result<()> {
            for i in 1..=21 {
                f.put_amounts(&format!("part-{i}/rows"), &[i])?;
            }
            cx.action("deliver files from the first ten partitions before the last eleven return");
            let replies = partitions(21, true);
            let tail = replies.last().unwrap().tag.clone();
            f.install(replies);
            let release = f.pause_reply(&tail);
            let page = actor.submit("SELECT p, amount FROM shop.sales.items")?;
            let mut page = until(&actor, page, || {
                f.observed().contains(&tail)
                    && f.storage
                        .request_log()
                        .iter()
                        .any(|r| r.path.ends_with("/rows") && r.bytes_written > 0 && r.complete)
            })?;
            checks.push(json!({"while_details_paused":history(f,0)}));
            release
                .send(())
                .map_err(|_| anyhow::anyhow!("HMS tail was abandoned before delivery"))?;
            while let Some(next) = page.next_uri()? {
                page = actor.get(&next)?;
            }
            let err = page.json()?["error"].clone();
            ensure!(
                err["errorName"] == "HIVE_PARTITION_DROPPED_DURING_QUERY"
                    && err["errorCode"] == 0x0100_001f
                    && err["errorType"] == "EXTERNAL",
                "{err}"
            );
            checks.push(json!({"late_error":err}));
            cx.action("recover all identities from reverse-ordered metadata replies");
            f.install(partitions(21, false));
            let sql = "SELECT sum(p*amount), count(*) FROM paired.sales.items";
            let rows = query(&actor, sql)?.1;
            ensure!(rows == [json!([3311, 21])], "{rows:?}");
            checks.push(json!({"complete":rows,"hms":f.observed()}));

            cx.action("return a LIMIT from the second directory while the first LIST is paused");
            f.install(partitions(2, false));
            let start = f.storage.request_log().len();
            let (entered, resume) = f.storage.pause_list_for_test("current", "part-1/");
            let rows = query(&actor, "SELECT amount FROM paired.sales.items LIMIT 1")?.1;
            ensure!(
                entered.try_recv().is_ok() && rows == [json!([2])],
                "expected the ready directory, got {rows:?}"
            );
            checks.push(json!({"limit":rows,"before_list_release":history(f,start)}));
            resume.send(())?;

            cx.action("cancel the holder of a shared catalog slot while a second scan is waiting");
            f.install(partitions(1, false));
            let start = f.storage.request_log().len();
            let (entered, resume) = f.storage.pause_list_for_test("current", "part-1/");
            let sql = "SELECT sum(amount) FROM shared.sales.items";
            let first = until(&actor, actor.submit(sql)?, || entered.try_recv().is_ok())?;
            let mut second = until(&actor, actor.submit(sql)?, || {
                f.observed()
                    .iter()
                    .filter(|s| s.as_str() == "names")
                    .count()
                    >= 2
            })?;
            ensure!(
                f.observed()
                    .iter()
                    .filter(|s| s.starts_with("details "))
                    .count()
                    == 1,
                "{:?}",
                f.observed()
            );
            checks.push(json!({"both_open":history(f,start)}));
            let cancel = actor.delete(&first.next_uri()?.context("no cancellation URI")?)?;
            ensure!(cancel.status == 204, "cancel HTTP {}", cancel.status);
            let mut rows = vec![];
            loop {
                let page = second.assert_success()?;
                if let Some(values) = page["data"].as_array() {
                    rows.extend_from_slice(values);
                }
                let Some(next) = second.next_uri()? else {
                    break;
                };
                second = actor.get(&next)?;
            }
            ensure!(rows == [json!([1])], "{rows:?}");
            checks.push(json!({"cancel":cancel.status,"second":rows,"before_list_release":history(f,start)}));
            resume.send(())?;
            Ok(())
        })();
        fs::write(
            cx.scenario_root().join("incremental.json"),
            serde_json::to_vec_pretty(&json!({
                "checks":checks,"last":history(f,0)
            }))?,
        )?;
        result
    }
}
