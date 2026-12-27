// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this
// file to you under the Apache License, Version 2.0 (the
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

//! Compare reader statements with the exact publication produced by a separate deployment.

use super::*;
use crate::actors::sql::integer_column;
use crate::scenarios::mv_uea7_documents::wire::Graph;
use novarocks_cluster_harness::mv_snapshot_oracle::RefreshState;
use novarocks_cluster_harness::s3_write_fault::S3Operation;
use serde_json::{Value, json};
use std::collections::BTreeSet;

const KEYS: &str = "SELECT k1 FROM orders WHERE k1 > 1 ORDER BY k1";

pub(super) struct Projection<'a> {
    pub rest: &'a str,
    pub catalog: &'a str,
    pub target: &'a str,
    pub storage: &'a CapturedStorage,
    pub source: &'a Value,
    pub objects: &'a S3WriteFault,
    pub read: &'a str,
}

struct Publication {
    view: Value,
    storage: Value,
    files: BTreeSet<String>,
}

impl Projection<'_> {
    pub(super) fn verify(
        &self,
        context: &mut ScenarioContext,
        reader: &mut SqlSession,
        writer: &mut SqlSession,
        proxy: &FixtureControl,
        expected: &[(i32, i64)],
    ) -> Result<Value> {
        let original = self.publish(context, reader, "original", &["k1", "v2"], None)?;
        reader.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
        let keys = integer_column(&reader.execute(KEYS)?)?;
        let pairs = mv_rows(&reader.execute(self.read)?)?;
        ensure!(pairs == expected && !keys.is_empty() && keys.len() == pairs.len());
        reader.execute("SET SESSION novarocks_enable_materialized_view_rewrite = true")?;

        let check_pair = |reader: &mut SqlSession,
                          publication: &Publication,
                          label: &str,
                          rewrite: bool|
         -> Result<()> {
            let result = self.scan(
                context,
                reader,
                publication,
                label,
                self.read,
                Some(rewrite),
            )?;
            ensure!(
                mv_rows(&result)? == pairs,
                "{label} changed the two-column bag"
            );
            Ok(())
        };
        check_pair(reader, &original, "original", true)?;
        let denied = proxy.arm_next_for_table(
            PublicationAction::TableLoad.as_str(),
            PublicationFault::BeforeDispatchForbidden.as_str(),
            "ns",
            &self.storage.name,
        )?;
        // The one-shot fault belongs to the actual SELECT. Do not let an EXPLAIN consume it.
        let fallback = self.scan(context, reader, &original, "denied", self.read, None)?;
        let denied = denied.finish()?;
        ensure!(
            mv_rows(&fallback)? == pairs,
            "denied S changed the base bag"
        );
        check_pair(reader, &original, "recovered", true)?;
        self.unchanged(context, &original)?;

        let narrowed = self.publish(context, writer, "narrowed", &["k1"], Some(&original))?;
        let result = self.scan(
            context,
            reader,
            &narrowed,
            "narrowed-keys",
            KEYS,
            Some(true),
        )?;
        ensure!(
            integer_column(&result)? == keys,
            "narrowed S changed the key bag"
        );
        check_pair(reader, &narrowed, "narrowed-pairs", false)?;
        self.unchanged(context, &narrowed)?;

        let restored = self.publish(context, writer, "restored", &["k1", "v2"], Some(&narrowed))?;
        check_pair(reader, &restored, "restored", true)?;
        self.unchanged(context, &restored)?;
        Ok(denied.trace().clone())
    }

    fn view(&self, context: &ScenarioContext) -> Result<Value> {
        let response: Value = Client::builder()
            .no_proxy()
            .timeout(context.remaining("inspect the projection view version")?)
            .build()?
            .get(format!(
                "{}/v1/namespaces/ns/views/{}",
                self.rest.trim_end_matches('/'),
                self.target
            ))
            .send()?
            .error_for_status()?
            .json()?;
        response
            .get("metadata")
            .cloned()
            .context("missing projection V metadata")
    }

    fn unchanged(&self, context: &ScenarioContext, publication: &Publication) -> Result<()> {
        ensure!(
            self.view(context)? == publication.view
                && self.storage.load(context, self.rest)? == publication.storage
                && load_metadata(context, self.rest, "ns", "orders")? == *self.source,
            "reader statements changed V, S or the fixed source"
        );
        Ok(())
    }

    fn publish(
        &self,
        context: &ScenarioContext,
        session: &mut SqlSession,
        label: &str,
        columns: &[&str],
        previous: Option<&Publication>,
    ) -> Result<Publication> {
        if previous.is_some() {
            session.execute(format!(
                "CREATE OR REPLACE MATERIALIZED VIEW {} AS SELECT {} FROM orders WHERE k1 > 1",
                self.target,
                columns.join(", "),
            ))?;
        }
        let offset = self.objects.events().len();
        session.execute(format!("REFRESH MATERIALIZED VIEW {}", self.target))?;
        let view = self.view(context)?;
        let version_id = view["current-version-id"]
            .as_i64()
            .context("missing V version")?;
        let version = view["versions"]
            .as_array()
            .context("missing V history")?
            .iter()
            .find(|v| v["version-id"] == version_id)
            .context("missing current V")?;
        let schema = view["schemas"]
            .as_array()
            .context("missing V schemas")?
            .iter()
            .find(|s| s["schema-id"] == version["schema-id"])
            .context("missing V schema")?;
        ensure!(
            view["view-uuid"].is_string()
                && schema["fields"]
                    .as_array()
                    .context("missing V fields")?
                    .iter()
                    .map(|field| field["name"].as_str())
                    .eq(columns.iter().copied().map(Some)),
            "{label} returned another V schema: {schema}"
        );
        ensure!(
            current_mv_storage_name(context, self.rest, "ns", self.target)? == self.storage.name,
            "{label} changed S"
        );
        let storage = self.storage.load(context, self.rest)?;
        let snapshot = window_snapshot(&storage)?;
        let graph = Graph::from_metadata(&storage)?;
        let record = window_record(&storage)?;
        let summary = private_aggregate::summary(&storage, snapshot)?;
        let state = RefreshState::from_summary(summary)?.context("S lacks refresh-state")?;
        let source_uuid = self.source["table-uuid"]
            .as_str()
            .context("missing orders UUID")?;
        let endpoint = window_snapshot(self.source)?;
        ensure!(
            storage["refs"]["main"]["snapshot-id"] == snapshot
                && record.binding.as_deref() == Some(graph.binding.as_str())
                && graph.record_iceberg_source_uuids(&record)? == [source_uuid]
                && graph.record_snapshot_watermarks(&record)? == [Some(endpoint)]
                && i64::from(state.view_version_id) == version_id
                && state.table_snapshot(self.catalog, source_uuid, Some("main"))? == Some(endpoint)
                && load_metadata(context, self.rest, "ns", "orders")? == *self.source,
            "{label} did not publish the current definition and fixed source on the same S snapshot"
        );
        if let Some(before) = previous {
            ensure!(
                view["view-uuid"] == before.view["view-uuid"]
                    && version_id
                        > before.view["current-version-id"]
                            .as_i64()
                            .context("missing prior V version")?
                    && snapshot != window_snapshot(&before.storage)?
                    && window_record(&before.storage)?.binding != record.binding,
                "{label} did not replace the definition and publish on the original V and S"
            );
        }
        let files = private_aggregate::written_files(&self.objects.events()[offset..], &storage)?;
        ensure!(!files.is_empty(), "{label} refresh wrote no S data");
        fs::write(
            context
                .scenario_root()
                .join(format!("rewrite-{label}-publication.json")),
            serde_json::to_vec_pretty(&json!({
                "view_uuid":view["view-uuid"], "version":version, "schema":schema,
                "storage_uuid":storage["table-uuid"], "snapshot":snapshot, "binding":graph.binding,
                "publication":record.frame, "refresh_state":summary["refresh-state"],
                "source_uuid":source_uuid, "source_snapshot":endpoint, "written_files":files,
            }))?,
        )?;
        Ok(Publication {
            view,
            storage,
            files,
        })
    }

    fn scan(
        &self,
        context: &ScenarioContext,
        reader: &mut SqlSession,
        publication: &Publication,
        label: &str,
        sql: &str,
        explain_rewrite: Option<bool>,
    ) -> Result<StatementResult> {
        let plan = if let Some(rewrite) = explain_rewrite {
            let lines = mv_text_lines(&reader.execute(format!("EXPLAIN {sql}"))?)?;
            let marker = format!("rewritten with mv: {}", self.target);
            ensure!(
                if rewrite {
                    lines.iter().any(|(line,)| line.contains(&marker))
                } else {
                    lines
                        .iter()
                        .all(|(line,)| !line.contains("rewritten with mv:"))
                },
                "unexpected {label} rewrite: {lines:?}"
            );
            lines
        } else {
            Vec::new()
        };
        let offset = self.objects.events().len();
        let result = reader.execute(sql)?;
        let events = self.objects.events();
        let reads = &events[offset..];
        let base = private_aggregate::data_requests(reads, self.source, S3Operation::Get)?;
        let storage =
            private_aggregate::data_requests(reads, &publication.storage, S3Operation::Get)?;
        let rewritten = explain_rewrite == Some(true);
        ensure!(
            if rewritten {
                base.is_empty()
                    && !storage.is_empty()
                    && storage.iter().all(|file| publication.files.contains(*file))
            } else {
                !base.is_empty() && storage.is_empty()
            },
            "{label} scanned unexpected files: base={base:?}, S={storage:?}"
        );
        let scanned = if rewritten {
            &publication.storage
        } else {
            self.source
        };
        fs::write(
            context
                .scenario_root()
                .join(format!("rewrite-{label}-scan.json")),
            serde_json::to_vec_pretty(&json!({
                "sql":sql, "plan":plan, "matched_rows":result.rows.len(),
                "scanned_uuid":scanned["table-uuid"], "snapshot":window_snapshot(scanned)?,
                "base_gets":base, "storage_gets":storage, "requests":reads,
            }))?,
        )?;
        Ok(result)
    }
}
