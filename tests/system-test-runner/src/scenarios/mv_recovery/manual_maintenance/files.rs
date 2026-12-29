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

use super::*;
use novarocks_cluster_harness::mv_snapshot_oracle::REFRESH_STATE;
use novarocks_iceberg::iceberg::spec::ManifestContentType;
use physical_table::compact_table_at;

pub(super) fn run(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
    tables: &Tables,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let view = view_metadata(context, rest, RESULT)?;
    let seeded = tables.load(context, rest)?;
    let b1 = wire::Graph::from_metadata(&seeded[0])?;
    let b2 = install_management_binding(context, rest, &tables.result, &seeded[0], &b1)?;
    let s0 = window_snapshot(&seeded[0])?;
    let original = summary(&seeded[0], s0)?;
    let mut counts = [0i64; 4];
    let report = conn.execute(MANIFESTS)?;
    let merged = tables.load(context, rest)?;
    let reader = TableReader::new(fixture);
    for (index, name) in tables.names().into_iter().enumerate() {
        let table = reader.open(context, "ns", name)?;
        let parent = window_snapshot(&seeded[index])?;
        let head = window_snapshot(&merged[index])?;
        table.require_window(head, parent)?;
        ensure!(summary(&merged[index], head)?["operation"] == "replace");
        let manifests = table.manifests(parent)?;
        let data = manifests
            .iter()
            .filter(|entry| entry.content == ManifestContentType::Data)
            .count();
        let kept = manifests.len() - data;
        let output = table
            .manifests(head)?
            .len()
            .checked_sub(kept)
            .context("lost a retained manifest")?;
        let input = table.files(parent)?;
        ensure!(
            output > 0 && output < data && input.keys().eq(table.files(head)?.keys()),
            "manifest compaction lost files or did no work for {name}"
        );
        for (count, value) in counts.iter_mut().zip([data, output, kept, input.len()]) {
            *count += i64::try_from(value)?;
        }
    }
    require_metrics(
        &report,
        &[
            ("rewritten_manifests_count", counts[0]),
            ("added_manifests_count", counts[1]),
            ("kept_manifests_count", counts[2]),
            ("processed_manifest_entries_count", counts[3]),
        ],
    )?;
    let s17 = window_snapshot(&merged[0])?;
    let rewritten = summary(&merged[0], s17)?;
    // Manifest maintenance copied only the private document. Neither that
    // copy nor the new management root changes the original publication.
    ensure!(
        rewritten[wire::RECORD] == original[wire::RECORD]
            && rewritten.get(REFRESH_STATE).is_none()
            && wire::Graph::from_metadata(&merged[0])?.publication == Some(s0)
            && summary(&merged[0], s0)? == original,
        "manifest rewrite changed the applicable publication"
    );
    require_bindings(&merged[0], &b1.binding, &b2)?;
    let baseline = tables.counts(proxy);
    require_metrics(&conn.execute(MANIFESTS)?, &[])?;
    ensure!(
        baseline == tables.counts(proxy) && tables.load(context, rest)? == merged,
        "no-work manifest procedure changed storage"
    );

    let optimized = publication::optimize(context, conn, fixture, proxy, tables)?;
    let s18 = window_snapshot(&optimized[0])?;
    let second = compact_table_at(context, fixture, "ns", &tables.result, s18, "region", None)?;
    let s19 = second.after;
    let old = reader.open(context, "ns", &tables.result)?.files(s17)?;
    ensure!(!old.is_empty());
    let current = load_metadata(context, rest, "ns", &tables.result)?;
    let guarded = commit_updates(
        context,
        rest,
        "ns",
        &tables.result,
        &current,
        vec![json!({"action":"set-properties","updates":{"gc.enabled":"false"}})],
        "disable-expiry",
    )?;
    ensure!(guarded["properties"]["gc.enabled"] == "false");
    let counts = tables.counts(proxy);
    let blocked = conn
        .execute(EXPIRE)
        .expect_err("gc.enabled=false must prevent expiration on S");
    let rejection = mv_public_error(&blocked)?;
    ensure!(
        rejection.error_name == "NOT_SUPPORTED"
            && rejection
                .message
                .contains("external effect disposition=KnownUncommitted"),
        "unexpected expiry rejection: {rejection:?}"
    );
    ensure!(
        tables.counts(proxy) == counts
            && load_metadata(context, rest, "ns", &tables.result)? == guarded,
        "disabled expiry changed storage or sent a commit"
    );
    check_orphans(context, conn, fixture, tables)?;
    commit_updates(
        context,
        rest,
        "ns",
        &tables.result,
        &guarded,
        vec![json!({"action":"remove-properties","removals":["gc.enabled"]})],
        "enable-expiry",
    )?;
    require_metrics(&conn.execute(EXPIRE)?, &[])?;
    let retained = tables.load(context, rest)?;
    let result = reader.open(context, "ns", &tables.result)?;
    result.require_window(s19, s18)?;
    result.require_parent(s18, s17)?;
    result.require_parent(s17, s0)?;
    let graph = wire::Graph::from_metadata(&retained[0])?;
    ensure!(
        graph.publication == Some(s0)
            && graph.snapshots.len() == 4
            && summary(&retained[0], s0)? == original
            && summary(&retained[0], s17)? == rewritten,
        "expiry lost the active publication or kept older unprotected history"
    );
    for id in [s19, s18] {
        let snapshot = summary(&retained[0], id)?;
        ensure!(
            snapshot["operation"] == "replace"
                && snapshot[wire::RECORD].is_null()
                && snapshot[REFRESH_STATE].is_null(),
            "the additional history fixture must use unrecorded replacement snapshots"
        );
    }
    require_bindings(&retained[0], &b1.binding, &b2)?;
    ensure!(view_metadata(context, rest, RESULT)? == view);
    for path in old.keys() {
        ensure!(
            fixture.mv_object_store().exists(path)?,
            "expiry deleted a retained data file {path}"
        );
    }
    let (_, endpoint) = publication_points(original)?;
    save(
        context,
        "publication-path",
        &json!({"seed":seeded,"merged":merged,"S17":s17,"S18":s18,"S19":s19,"B1":b1.binding,"B2":b2,"retained":retained,"old_files":old.keys().collect::<Vec<_>>()}),
    )?;
    *conn = reopen(
        context,
        CATALOG,
        "cold-read an older publication through two replacements",
    )?;
    conn.execute(format!(
        "SET SESSION {CATALOG}.remove_orphan_files_min_retention = '0s'"
    ))?;
    publication::assert_visible(context, conn, fixture, objects, tables, endpoint, 30)?;
    let before = tables.counts(proxy);
    require_no_change_refresh(context, conn, REFRESH)?;
    ensure!(tables.counts(proxy) == before);
    check_conflicts(context, conn, fixture, objects, tables)?;
    projection_view_overlap(context, conn, fixture, objects)
}

/// A different complete name mapping changes the management root. The D/L/M
/// digests, source fields used by the query, storage UUIDs and P stay intact.
fn install_management_binding(
    context: &ScenarioContext,
    rest: &str,
    table: &str,
    initial: &Value,
    graph: &wire::Graph,
) -> Result<String> {
    use prost::encoding::encode_varint;
    let version = &graph.versions[&graph.binding];
    let bytes = version.bytes()?;
    let occurrence = protobuf_bytes_field(&bytes, 3)?;
    let source = &bytes[occurrence.clone()];
    ensure!(optional_protobuf_bytes_field(source, 15)?.is_none());
    let visibility = protobuf_bytes_field(source, 16)?;
    let prefix_bytes = source[..visibility.start]
        .strip_suffix(&[0x82, 1, 2])
        .context("missing source visibility field")?;
    ensure!(
        source[visibility] == [24, 1],
        "unexpected source endpoint visibility"
    );
    ensure!(
        source[protobuf_bytes_field(source, 17)?] == [8, 1],
        "expected implicit current"
    );
    let domain = b"novarocks.iceberg.mv-source-complete-name-mapping";
    let mapping = br#"[{"field-id":1,"names":["region"]},{"field-id":2,"names":["amount"]}]"#;
    let mut fact = Vec::new();
    fact.extend_from_slice(&(domain.len() as u64).to_be_bytes());
    fact.extend_from_slice(domain);
    fact.extend_from_slice(&1u32.to_be_bytes());
    fact.extend_from_slice(&(mapping.len() as u64).to_be_bytes());
    fact.extend_from_slice(mapping);
    let mut replacement = prefix_bytes.to_vec();
    replacement.push(15 << 3 | 2);
    encode_varint(fact.len() as u64, &mut replacement);
    replacement.extend(fact);
    replacement.extend_from_slice(&source[prefix_bytes.len()..]);
    let prefix = [8, 8, 3 << 3 | 2];
    ensure!(
        bytes.starts_with(&prefix),
        "expected B8 and one source occurrence"
    );
    let mut next = prefix.to_vec();
    encode_varint(replacement.len() as u64, &mut next);
    next.extend(replacement);
    next.extend_from_slice(&bytes[occurrence.end..]);
    let root = wire::Version::new(
        &version.owner,
        &version.name,
        version.format.clone(),
        version.refs.clone(),
        &next,
    )?;
    ensure!(root.id != version.id);
    let current = commit_updates(
        context,
        rest,
        "ns",
        table,
        initial,
        vec![
            json!({"action":"set-properties","updates":{(wire::ROOT):root.id,(root.key()):root.encoded()?}}),
        ],
        "manual-switch-root",
    )?;
    require_bindings(&current, &graph.binding, &root.id)?;
    Ok(root.id)
}

fn require_bindings(metadata: &Value, published: &str, current: &str) -> Result<()> {
    ensure!(
        metadata["properties"][wire::ROOT] == current,
        "maintenance replaced the management root"
    );
    for id in [published, current] {
        let version: wire::Version = serde_json::from_str(
            metadata["properties"][format!("novarocks.doc.v2.rev.{id}")]
                .as_str()
                .context("required B is missing")?,
        )?;
        ensure!(version.identity()? == id);
        for reference in version.refs {
            let target: wire::Version = serde_json::from_str(
                metadata["properties"][format!("novarocks.doc.v2.rev.{}", reference.id)]
                    .as_str()
                    .context("required closure is missing")?,
            )?;
            ensure!(target.identity()? == reference.id);
        }
    }
    Ok(())
}

fn location(metadata: &Value) -> Result<&str> {
    metadata["location"]
        .as_str()
        .context("table root is missing")
}

fn check_orphans(
    context: &ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    tables: &Tables,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let store = fixture.mv_object_store();
    let reader = TableReader::new(fixture);
    let before = tables.load(context, rest)?;
    let mut baits = Vec::new();
    let mut old = BTreeSet::new();
    let mut processed = 0;
    let mut bytes = 0;
    for (name, metadata) in tables.names().into_iter().zip(&before) {
        let table = reader.open(context, "ns", name)?;
        let current = table.files(window_snapshot(metadata)?)?;
        let mut manifests = BTreeSet::new();
        let mut history = BTreeSet::new();
        for snapshot in metadata["snapshots"]
            .as_array()
            .context("missing history")?
        {
            let id = snapshot["snapshot-id"]
                .as_i64()
                .context("missing snapshot ID")?;
            manifests.extend(
                table
                    .manifests(id)?
                    .into_iter()
                    .map(|file| file.manifest_path),
            );
            history.extend(
                table
                    .files(id)?
                    .into_keys()
                    .filter(|path| !current.contains_key(path)),
            );
        }
        ensure!(!history.is_empty(), "no retained-only files on {name}");
        old.extend(history);
        processed += i64::try_from(manifests.len())?;
        let path = format!("{}/data/bait-{name}", location(metadata)?);
        store.write(&path, name.as_bytes().to_vec())?;
        ensure!(store.read(&path)?.as_deref() == Some(name.as_bytes()));
        bytes += i64::try_from(name.len())?;
        baits.push(path);
    }
    let young = conn.execute(
        "ALTER MATERIALIZED VIEW aggregate_orders_mv EXECUTE remove_orphan_files(retention_threshold => '7d')",
    )?;
    for path in old.iter().chain(&baits) {
        ensure!(store.exists(path)?);
    }
    ensure!(
        metric(&young, "deleted_files_count")? == 0
            && metric(&young, "processed_manifests_count")? == processed
    );
    let result = conn.execute(CLEAN)?;
    for path in &baits {
        ensure!(!store.exists(path)?, "eligible orphan survived {path}");
    }
    for path in &old {
        ensure!(store.exists(path)?, "deleted a retained-only file {path}");
    }
    require_metrics(
        &result,
        &[
            ("processed_manifests_count", processed),
            ("active_files_count", metric(&young, "active_files_count")?),
            (
                "scanned_files_count",
                metric(&young, "scanned_files_count")?,
            ),
            ("deleted_files_count", 2),
            ("deleted_bytes", bytes),
        ],
    )?;
    ensure!(tables.load(context, rest)? == before);
    save(
        context,
        "orphans",
        &json!({"old":old,"baits":baits,"bytes":bytes,"processed":processed,"young":format!("{:?}",young.rows),"removed":format!("{:?}",result.rows)}),
    )
}

fn metric(result: &StatementResult, key: &str) -> Result<i64> {
    result
        .rows
        .iter()
        .find_map(|row| match row.as_slice() {
            [TrinoValue::Text(name), TrinoValue::Integer(n)] if name == key => Some(*n),
            _ => None,
        })
        .with_context(|| format!("missing metric {key}"))
}

fn check_conflicts(
    context: &ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    objects: &S3WriteFault,
    tables: &Tables,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let store = fixture.mv_object_store();
    let original = tables.load(context, rest)?;
    let roots = [location(&original[0])?, location(&original[1])?];
    let baits = roots.map(|root| format!("{root}/data/protected-bait"));
    for path in &baits {
        store.write(path, b"must survive".to_vec())?;
    }
    let failure = conn
        .execute(format!(
            "ALTER MATERIALIZED VIEW aggregate_orders_mv SET PROPERTIES data_location = '{}/cross'",
            roots[1]
        ))
        .expect_err("SET must reject a write path inside T");
    ensure!(
        mv_public_error(&failure)?.message.contains("overlap")
            && tables.load(context, rest)? == original
    );
    let view = view_metadata(context, rest, RESULT)?;
    let refuse = |conn: &mut SqlSession, label: &str| -> Result<()> {
        let before = objects.events().len();
        let failure = conn
            .execute(CLEAN)
            .expect_err("cleanup must reject a cross-root reference");
        let error = mv_public_error(&failure)?;
        let events = objects.events();
        let trace = &events[before..];
        save(
            context,
            label,
            &json!({"cause":error.message,"trace":trace,"tables":tables.load(context,rest)?}),
        )?;
        ensure!(
            error.message.contains("overlap"),
            "unexpected cleanup failure {error:?}"
        );
        ensure!(
            trace.iter().all(|event| !enumeration_or_delete(event)),
            "listed a bucket or deleted a file before detecting overlap"
        );
        for path in &baits {
            ensure!(store.exists(path)?);
        }
        ensure!(view_metadata(context, rest, RESULT)? == view);
        Ok(())
    };
    // A missing peer manifest is distinct from a known path conflict. Restore
    // its exact bytes even when the SQL statement fails unexpectedly.
    let state = TableReader::new(fixture).open(context, "ns", &tables.state)?;
    let path = state
        .manifests(window_snapshot(&original[1])?)?
        .into_iter()
        .next()
        .context("missing T manifest")?
        .manifest_path;
    let bytes = store
        .read(&path)?
        .context("T manifest is absent before injection")?;
    store.delete(&path)?;
    let start = objects.events().len();
    let attempt = conn.execute(CLEAN);
    store.write(&path, bytes)?;
    let failure = attempt.expect_err("the S scan requires a complete T preflight");
    mv_public_error(&failure)?;
    let events = objects.events();
    let observed = &events[start..];
    ensure!(
        observed.iter().all(|event| !enumeration_or_delete(event))
            && observed.iter().any(|event| event.status == Some(404)
                && (event.requested_get_for(&path)
                    || (event.operation == S3Operation::Head
                        && path.strip_prefix("s3://") == event.object_path.strip_prefix('/')))),
        "missing T was not observed before both candidate lists: {observed:?}"
    );
    for path in &baits {
        ensure!(store.exists(path)?);
    }
    for (i, name) in tables.names().into_iter().enumerate() {
        let key = if i == 0 { "region" } else { "_mv_key_0" };
        let other = roots[1 - i];
        let base = load_metadata(context, rest, "ns", name)?;
        let configured = commit_updates(
            context,
            rest,
            "ns",
            name,
            &base,
            vec![
                json!({"action":"set-properties","updates":{"write.data.path":format!("{other}/data")}}),
            ],
            "configure-historical-cross-write",
        )?;
        refuse(conn, &format!("configured-cross-{i}"))?;
        let id = compact_table_at(
            context,
            fixture,
            "ns",
            name,
            window_snapshot(&configured)?,
            key,
            Some(other),
        )?
        .after;
        let crossed = load_metadata(context, rest, "ns", name)?;
        if i == 0 {
            conn.execute("ALTER MATERIALIZED VIEW aggregate_orders_mv SET PROPERTIES data_location = DEFAULT")?;
        } else {
            commit_updates(
                context,
                rest,
                "ns",
                name,
                &crossed,
                vec![json!({"action":"remove-properties","removals":["write.data.path"]})],
                "restore-state-data-path",
            )?;
        }
        let table = TableReader::new(fixture).open(context, "ns", name)?;
        let foreign = table.files(id)?;
        ensure!(
            !foreign.is_empty()
                && foreign
                    .keys()
                    .all(|path| path.starts_with(&format!("{other}/data/")))
        );
        refuse(conn, &format!("current-cross-{i}"))?;
        let next = compact_table_at(context, fixture, "ns", name, id, key, None)?.after;
        refuse(conn, &format!("history-cross-{i}"))?;
        let table = TableReader::new(fixture).open(context, "ns", name)?;
        ensure!(
            table
                .files(next)?
                .keys()
                .all(|path| !foreign.contains_key(path))
        );
        ensure!(table.bag(id, &[key])? == table.bag(next, &[key])?);
        let current = load_metadata(context, rest, "ns", name)?;
        commit_updates(
            context,
            rest,
            "ns",
            name,
            &current,
            vec![json!({"action":"remove-snapshots","snapshot-ids":[id]})],
            "remove-crossed-reference",
        )?;
    }
    conn.execute(CLEAN)?;
    for path in &baits {
        ensure!(
            !store.exists(path)?,
            "cleanup remained blocked after both conflicts cleared"
        );
    }
    Ok(())
}

// A projection has no state table to cause the rejection. Move only the
// externally managed root, leaving the original view and its physical files.
fn projection_view_overlap(
    context: &ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    objects: &S3WriteFault,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let name = "projection_overlap_mv";
    conn.execute("CREATE MATERIALIZED VIEW projection_overlap_mv AS SELECT region,amount FROM aggregate_orders")?;
    conn.execute("REFRESH MATERIALIZED VIEW projection_overlap_mv")?;
    let s = current_mv_storage_name(context, rest, "ns", name)?;
    let original = load_metadata(context, rest, "ns", &s)?;
    let view = view_metadata(context, rest, name)?;
    let root = location(&view)?;
    let store = fixture.mv_object_store();
    let bait = format!("{root}/data/view-bait");
    store.write(&bait, b"view".to_vec())?;
    let changed = commit_updates(
        context,
        rest,
        "ns",
        &s,
        &original,
        vec![json!({"action":"set-location","location":root})],
        "move-s-over-view",
    )?;
    let start = objects.events().len();
    let failed=conn.execute("ALTER MATERIALIZED VIEW projection_overlap_mv EXECUTE remove_orphan_files(retention_threshold => '0s')").expect_err("S may not clean V's metadata directory");
    let observed = objects.events();
    let trace = &observed[start..];
    ensure!(
        mv_public_error(&failed)?.message.contains("overlap")
            && trace.iter().all(|event| !enumeration_or_delete(event))
    );
    ensure!(store.exists(&bait)? && view_metadata(context, rest, name)? == view);
    commit_updates(
        context,
        rest,
        "ns",
        &s,
        &changed,
        vec![json!({"action":"set-location","location":location(&original)?})],
        "restore-s-root",
    )?;
    save(
        context,
        "projection-overlap",
        &json!({"view":view,"original":original,"changed":changed,"trace":trace}),
    )
}
