// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
#[cfg(test)]
use novarocks_cluster_harness::mv_snapshot_oracle::REFRESH_STATE;
use novarocks_cluster_harness::mv_snapshot_oracle::{
    RefreshState, Selection, publication_carrier, verify_binding,
};
use serde_json::Value;

use crate::config::FixtureStorageKind;
use crate::fixture_object_store::verify_empty_staging;
mod view;
mod wire;

#[cfg(test)]
mod tests;

pub(crate) struct GraphExpectation<'a> {
    pub(crate) namespace: &'a str,
    pub(crate) table: &'a str,
    pub(crate) view: bool,
    pub(crate) publications: usize,
    pub(crate) table_commits: Option<usize>,
    pub(crate) failed_table_commits: usize,
    pub(crate) slot_changes: usize,
    pub(crate) storage_resets: usize,
    full_refreshes: usize,
    external_replaces: usize,
    logical_rows: Option<u64>,
    total_records: Option<u64>,
    delete_files_min: Option<u64>,
    metadata_only_last: bool,
    full_refresh_last: bool,
    append_last: bool,
    interpretation_changes: bool,
    binding_changes: Option<usize>,
    source: Option<&'a str>,
    decimal_mapping: Option<&'a str>,
}

pub(crate) struct GraphReport {
    pub(crate) summary: String,
    pub(crate) storage_namespace: String,
    pub(crate) storage_table: String,
}

/// Read the product's own REST metadata while the runner-owned isolated
/// catalog and the cluster are still alive. SQL result rows alone cannot
/// prove the retained P -> B document graph or the current V -> S pointer or the absence of document files.
pub(crate) fn assert_graph(
    rest: &str,
    directive: &str,
    storage: FixtureStorageKind,
    environment: &std::collections::HashMap<String, String>,
    deadline: Instant,
) -> Result<GraphReport> {
    let expectation = parse_expectation(directive)?;
    let (namespace, table) = (expectation.namespace, expectation.table);
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let view_response = expectation
        .view
        .then(|| read_relation(&client, rest, &[namespace], "views", table))
        .transpose()?;
    let view = view_response.as_ref().map(view::read).transpose()?;
    let (storage_namespace, storage_table) = match &view {
        Some(view) => (view.storage_namespace.as_slice(), view.storage_table),
        None => (std::slice::from_ref(&namespace), table),
    };
    let value = read_relation(&client, rest, storage_namespace, "tables", storage_table)?;
    let summary = if let Some(view) = view.as_ref() {
        let graph = verify_graph_bound_to_view(&value, &expectation, Some(view))?;
        format!(
            "{graph}; V={}@{} S={}.{}",
            wire::hex(&view.uuid),
            view.version,
            view.storage_namespace.join("."),
            view.storage_table
        )
    } else {
        verify_graph(&value, &expectation)?
    };
    if let Some(source) = expectation.source {
        let source_url = format!(
            "{}/v1/namespaces/{namespace}/tables/{source}",
            rest.trim_end_matches('/')
        );
        let source_metadata: Value = client.get(source_url).send()?.error_for_status()?.json()?;
        verify_exact_source(
            &value["metadata"],
            namespace,
            source,
            &source_metadata["metadata"],
        )?;
    }
    verify_no_staging_files(
        &value["metadata"],
        expectation.publications == 0 && expectation.slot_changes == 0,
        storage,
        environment,
        deadline,
    )?;
    Ok(GraphReport {
        summary,
        storage_namespace: storage_namespace.join("\u{1f}"),
        storage_table: storage_table.to_owned(),
    })
}

fn read_relation(
    client: &reqwest::blocking::Client,
    rest: &str,
    namespace: &[&str],
    collection: &str,
    name: &str,
) -> Result<Value> {
    let mut url = reqwest::Url::parse(rest).context("invalid fixture REST base URI")?;
    url.path_segments_mut()
        .map_err(|()| anyhow::anyhow!("fixture REST base URI has no path segments"))?
        .pop_if_empty()
        .extend([
            "v1",
            "namespaces",
            &namespace.join("\u{1f}"),
            collection,
            name,
        ]);
    Ok(client
        .get(url.clone())
        .send()
        .with_context(|| format!("read exact MV REST metadata at {url}"))?
        .error_for_status()
        .with_context(|| format!("REST did not return MV metadata at {url}"))?
        .json()?)
}

/// Resolve the exact S of the fixture's public V before arming the transport
/// or JDBC publication hold.
pub(crate) fn publication_storage_target(
    rest_uri: &str,
    namespace: &str,
    view_name: &str,
    deadline: Instant,
) -> Result<String> {
    let namespace = rest_identifier(namespace)?;
    let view_name = rest_identifier(view_name)?;
    let remaining = deadline.saturating_duration_since(Instant::now());
    ensure!(!remaining.is_zero(), "MV publication hold deadline expired");
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(remaining.min(Duration::from_secs(10)))
        .build()?;
    let response = read_relation(&client, rest_uri, &[namespace], "views", view_name)?;
    Ok(materialized_view_storage_table(&response, namespace, view_name)?.to_owned())
}

pub(crate) fn materialized_view_storage_table<'a>(
    response: &'a Value,
    namespace: &str,
    view_name: &str,
) -> Result<&'a str> {
    let current = view::read(response)
        .with_context(|| format!("resolve the publication storage for {namespace}.{view_name}"))?;
    let storage = rest_identifier(current.storage_table)?;
    ensure!(
        current.storage_namespace == [namespace] && storage.starts_with("__novarocks_mv_storage_"),
        "{namespace}.{view_name} does not name its fixture's private result table"
    );
    Ok(storage)
}

pub(crate) fn parse_expectation(directive: &str) -> Result<GraphExpectation<'_>> {
    let (target, parameters) = directive
        .split_once(",publications=")
        .context("@mv_rest_document_graph requires <namespace>.<table>,publications=<count>")?;
    let mut parameters = parameters.split(',');
    let count = parameters.next().context("missing publication count")?;
    let mut view = false;
    let mut metadata_only_last = false;
    let mut full_refresh_last = false;
    let mut append_last = false;
    let mut interpretation_changes = false;
    let mut binding_changes = None;
    let mut source = None;
    let mut decimal_mapping = None;
    let mut table_commits = None;
    let mut failed_table_commits = None;
    let mut slot_changes = None;
    let mut storage_resets = None;
    let mut full_refreshes = None;
    let mut external_replaces = None;
    let mut logical_rows = None;
    let mut total_records = None;
    let mut delete_files_min = None;
    for parameter in parameters {
        match parameter {
            "view=true" if !view => view = true,
            "metadata-only-last=true" if !metadata_only_last => metadata_only_last = true,
            "full-refresh-last=true" if !full_refresh_last => full_refresh_last = true,
            "append-last=true" if !append_last => append_last = true,
            "interpretation-changes=true" if !interpretation_changes => {
                interpretation_changes = true
            }
            value if value.starts_with("source=") && source.is_none() => {
                source = Some(rest_identifier(&value["source=".len()..])?);
            }
            value if value.starts_with("decimal-mapping=") && decimal_mapping.is_none() => {
                decimal_mapping = Some(rest_identifier(&value["decimal-mapping=".len()..])?);
            }
            value if value.starts_with("binding-changes=") && binding_changes.is_none() => {
                binding_changes = Some(
                    value["binding-changes=".len()..]
                        .parse::<usize>()
                        .context("invalid binding-changes count")?,
                );
            }
            value if value.starts_with("table-commits=") && table_commits.is_none() => {
                table_commits = Some(
                    value["table-commits=".len()..]
                        .parse::<usize>()
                        .context("invalid table-commits count")?,
                );
            }
            value
                if value.starts_with("failed-table-commits=") && failed_table_commits.is_none() =>
            {
                failed_table_commits = Some(
                    value["failed-table-commits=".len()..]
                        .parse::<usize>()
                        .context("invalid failed-table-commits count")?,
                );
            }
            value if value.starts_with("slot-changes=") && slot_changes.is_none() => {
                slot_changes = Some(
                    value["slot-changes=".len()..]
                        .parse::<usize>()
                        .context("invalid slot-changes count")?,
                );
            }
            value if value.starts_with("storage-resets=") && storage_resets.is_none() => {
                storage_resets = Some(
                    value["storage-resets=".len()..]
                        .parse::<usize>()
                        .context("invalid storage-resets count")?,
                );
            }
            value if value.starts_with("full-refreshes=") && full_refreshes.is_none() => {
                full_refreshes = Some(
                    value["full-refreshes=".len()..]
                        .parse::<usize>()
                        .context("invalid full-refreshes count")?,
                );
            }
            value if value.starts_with("external-replaces=") && external_replaces.is_none() => {
                external_replaces = Some(
                    value["external-replaces=".len()..]
                        .parse::<usize>()
                        .context("invalid external-replaces count")?,
                );
            }
            value if value.starts_with("logical-rows=") && logical_rows.is_none() => {
                logical_rows = Some(
                    value["logical-rows=".len()..]
                        .parse::<u64>()
                        .context("invalid logical-rows count")?,
                );
            }
            value if value.starts_with("total-records=") && total_records.is_none() => {
                total_records = Some(
                    value["total-records=".len()..]
                        .parse::<u64>()
                        .context("invalid total-records count")?,
                );
            }
            value if value.starts_with("delete-files-min=") && delete_files_min.is_none() => {
                delete_files_min = Some(
                    value["delete-files-min=".len()..]
                        .parse::<u64>()
                        .context("invalid delete-files-min count")?,
                );
            }
            _ => anyhow::bail!("unknown or repeated MV document graph parameter {parameter}"),
        }
    }
    let slot_changes = slot_changes.unwrap_or_default();
    let storage_resets = storage_resets.unwrap_or_default();
    ensure!(
        storage_resets == 0 || view,
        "storage-resets requires view=true"
    );
    let full_refreshes = full_refreshes.unwrap_or_default();
    let publications = count
        .parse::<usize>()
        .context("invalid publication count")?;
    ensure!(
        !metadata_only_last || publications >= 2,
        "metadata-only-last requires at least two publications"
    );
    ensure!(
        full_refreshes <= publications && (!full_refresh_last || full_refreshes > 0),
        "full refresh count and last-publication shape must agree with the publication count"
    );
    ensure!(
        !append_last || publications >= 2,
        "append-last requires at least two publications"
    );
    ensure!(
        binding_changes.is_none_or(|changes| changes > 0 && changes < publications),
        "binding changes must be supported by consecutive retained publications"
    );
    ensure!(
        !interpretation_changes || publications == 2,
        "interpretation-changes currently requires exactly two publications"
    );
    ensure!(
        usize::from(metadata_only_last) + usize::from(full_refresh_last) + usize::from(append_last)
            <= 1,
        "last publication can have only one expected physical write shape"
    );
    ensure!(
        table_commits
            .is_none_or(|commits| commits
                > publications + slot_changes + storage_resets + usize::from(view)),
        "table-commits cannot be less than CREATE plus publication and slot commits"
    );
    let (namespace, table) = target
        .split_once('.')
        .context("document graph target requires <namespace>.<table>")?;
    ensure!(
        [namespace, table]
            .iter()
            .all(|part| !part.is_empty()
                && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')),
        "document graph target has an invalid REST identifier"
    );
    Ok(GraphExpectation {
        namespace,
        table,
        view,
        publications,
        table_commits,
        failed_table_commits: failed_table_commits.unwrap_or_default(),
        slot_changes,
        storage_resets,
        full_refreshes,
        external_replaces: external_replaces.unwrap_or_default(),
        logical_rows,
        total_records,
        delete_files_min,
        metadata_only_last,
        full_refresh_last,
        append_last,
        interpretation_changes,
        binding_changes,
        source,
        decimal_mapping,
    })
}

fn rest_identifier(input: &str) -> Result<&str> {
    ensure!(
        !input.is_empty()
            && input
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_'),
        "invalid REST identifier {input}"
    );
    Ok(input)
}

fn verify_exact_source(
    metadata: &Value,
    namespace: &str,
    name: &str,
    source: &Value,
) -> Result<()> {
    let current = metadata["current-snapshot-id"]
        .as_i64()
        .context("MV has no Current P")?;
    let snapshots = metadata["snapshots"]
        .as_array()
        .context("MV lacks snapshot list")?
        .iter()
        .map(|snapshot| {
            let id = snapshot["snapshot-id"]
                .as_i64()
                .context("snapshot lacks ID")?;
            Ok((id, snapshot))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let snapshot = publication_carrier(&snapshots, Some(current))?
        .context("Current snapshot has no applicable publication carrier")?;
    let frame = snapshot["summary"][wire::PUBLICATION_KEY]
        .as_str()
        .context("Current lacks P")?;
    let record = wire::record(frame)?;
    let binding_id = record.binding.context("P lacks B")?;
    let properties = wire::properties(&metadata["properties"])?;
    let captured =
        binding_facts(&properties, &binding_id, metadata["table-uuid"].as_str())?.decoded;
    let [occurrence] = captured.occurrences.as_slice() else {
        anyhow::bail!("source assertion requires one actual B occurrence");
    };
    let [format] = captured.formats.as_slice() else {
        anyhow::bail!("source assertion requires one declared watermark");
    };
    ensure!(
        occurrence.selection == Selection::Current
            && occurrence.namespace == [namespace]
            && occurrence.table == name
            && format.provider == "iceberg"
            && format.name == "connector-snapshot-id"
            && format.version == 1
            && format.maximum == 9,
        "P/B points at a different source locator or format"
    );
    let uuid = source["table-uuid"]
        .as_str()
        .context("source REST table has no UUID")?;
    ensure!(
        wire::iceberg_object_identity(occurrence.object)? == uuid.as_bytes(),
        "P/B points at another Iceberg source object"
    );
    let source_snapshot = source["current-snapshot-id"]
        .as_i64()
        .filter(|id| *id != -1);
    let refresh = RefreshState::from_summary(&snapshot["summary"])?
        .context("Current lacks standard refresh-state")?;
    let publication = verify_binding(
        &properties.versions[&binding_id].content,
        &record.payload,
        &refresh,
    )?;
    ensure!(
        publication.inputs == [source_snapshot],
        "P does not hold the actual Current source snapshot"
    );
    Ok(())
}

fn mv_document<'a>(
    properties: &'a wire::Properties,
    id: &str,
    name: &str,
    version: u32,
) -> Result<&'a wire::Document> {
    let document = properties
        .versions
        .get(id)
        .with_context(|| format!("missing {name} version {id}"))?;
    ensure!(
        document.owner == "novarocks.mv"
            && document.name == name
            && document.format
                == wire::Format {
                    owner: "novarocks.mv".into(),
                    name: name.into(),
                    version
                },
        "{id} has wrong MV document/format identity"
    );
    Ok(document)
}
struct BindingFacts<'a> {
    definition: String,
    interpretation: String,
    decoded: wire::Binding<'a>,
    mapping: &'a wire::Document,
}
fn binding_facts<'a>(
    properties: &'a wire::Properties,
    id: &str,
    storage_uuid: Option<&str>,
) -> Result<BindingFacts<'a>> {
    wire::closure(properties, id)?;
    let candidate = properties
        .versions
        .get(id)
        .context("missing binding version")?;
    let decoded = wire::binding(&candidate.content)?;
    let binding = mv_document(properties, id, "binding", decoded.format_version())?;
    let active = decoded
        .aggregate_state
        .as_ref()
        .and_then(|state| state.layout.as_ref());
    ensure!(
        binding.refs.len() == 2 + usize::from(active.is_some()),
        "B does not have exactly the relationships required by its format"
    );
    if let Some(state) = &decoded.aggregate_state {
        ensure!(
            storage_uuid == Some(state.storage_uuid.as_str()),
            "B8 names a different REST storage object"
        );
    }
    if let Some(state) = active {
        let revision = binding
            .refs
            .get("aggregate-layout")
            .context("B8 lacks its aggregate-layout relationship")?;
        ensure!(
            revision == &state.layout_revision,
            "B8 names different layout revisions in body and relationships"
        );
        let layout = properties
            .versions
            .get(revision)
            .context("B8 aggregate layout version is missing")?;
        wire::aggregate_layout(layout, state)?;
    }
    let interpretation = binding
        .refs
        .get("interpretation")
        .context("B lacks interpretation relationship")?;
    let l = mv_document(properties, interpretation, "interpretation", 5)?;
    ensure!(l.refs.is_empty(), "L5 has unexpected relationships");
    let definition = wire::hex(&decoded.definition_revision);
    ensure!(
        wire::interpretation_definition(&l.content, decoded.aggregate_state.as_ref())?
            == definition,
        "L embeds another definition identity"
    );
    let mapping = binding
        .refs
        .get("mapping")
        .context("B lacks mapping relationship")?;
    let m = mv_document(properties, mapping, "mapping", 1)?;
    ensure!(m.refs.is_empty(), "M has unexpected relationships");
    wire::mapping(&m.content, &decoded.outputs)?;
    Ok(BindingFacts {
        definition,
        interpretation: interpretation.clone(),
        decoded,
        mapping: m,
    })
}
fn verify_decimal_mapping(metadata: &Value, binding: &BindingFacts<'_>, name: &str) -> Result<()> {
    let columns = wire::mapping(&binding.mapping.content, &binding.decoded.outputs)?;
    let (output, column) = binding
        .decoded
        .outputs
        .iter()
        .zip(&columns)
        .find(|(output, _)| output.name == name)
        .context("B/M has no requested decimal output")?;
    let schema = metadata["schemas"]
        .as_array()
        .context("REST metadata has no schemas")?
        .iter()
        .find(|schema| schema["schema-id"] == metadata["current-schema-id"])
        .context("REST metadata has no current schema")?;
    let field = schema["fields"]
        .as_array()
        .context("REST schema has no fields")?
        .iter()
        .find(|field| field["name"].as_str() == Some(name))
        .context("REST schema has no requested decimal field")?;
    wire::assert_decimal_mapping(
        column,
        output,
        field,
        metadata["format-version"]
            .as_u64()
            .context("REST metadata lacks storage format version")?,
    )
}

fn summary_number(summary: &Value, key: &str) -> Result<u64> {
    summary[key]
        .as_str()
        .with_context(|| format!("summary lacks {key}"))?
        .parse()
        .with_context(|| format!("invalid summary {key}"))
}
fn verify_graph(response: &Value, expectation: &GraphExpectation<'_>) -> Result<String> {
    verify_graph_bound_to_view(response, expectation, None)
}

fn verify_graph_bound_to_view(
    response: &Value,
    expectation: &GraphExpectation<'_>,
    view: Option<&view::View<'_>>,
) -> Result<String> {
    let metadata = response
        .get("metadata")
        .context("REST response lacks metadata")?;
    let properties = wire::properties(&metadata["properties"])?;
    let root = properties
        .roots
        .get("novarocks.mv")
        .context("MV has no binding root")?;
    let storage_uuid = metadata["table-uuid"].as_str();
    let current_binding = binding_facts(&properties, root, storage_uuid)?;
    if let Some(view) = view {
        let facts = &current_binding.decoded.view;
        ensure!(
            facts.view_uuid == Some(view.uuid),
            "S's current B8 disagrees with the public V UUID"
        );
        eprintln!("{}", current_binding.decoded.view_sources());
    }
    if let Some(name) = expectation.decimal_mapping {
        verify_decimal_mapping(metadata, &current_binding, name)?;
    }
    for id in properties.roots.values() {
        wire::closure(&properties, id)?;
    }
    let configuration = properties
        .slots
        .get("novarocks.mv~configuration")
        .context("MV lacks configuration slot")?;
    ensure!(
        configuration.format
            == wire::Format {
                owner: "novarocks.mv".into(),
                name: "configuration".into(),
                version: 3
            },
        "wrong C format"
    );
    ensure!(
        !configuration.content.is_empty(),
        "empty configuration payload"
    );
    ensure!(
        !properties
            .slots
            .contains_key("novarocks.storage~management"),
        "new MV unexpectedly has a retired management slot"
    );
    let snapshots = metadata["snapshots"]
        .as_array()
        .context("REST metadata lacks snapshots")?;
    let mut by_id = BTreeMap::new();
    let mut by_sequence = BTreeMap::new();
    for snapshot in snapshots {
        let id = snapshot["snapshot-id"]
            .as_i64()
            .context("snapshot lacks ID")?;
        let sequence = snapshot["sequence-number"]
            .as_u64()
            .context("snapshot lacks sequence number")?;
        ensure!(
            by_id.insert(id, snapshot).is_none()
                && by_sequence.insert(sequence, snapshot).is_none(),
            "duplicate snapshot ID/sequence"
        );
    }
    let current = metadata["current-snapshot-id"]
        .as_i64()
        .filter(|v| *v != -1);
    ensure!(
        current.is_some() == !snapshots.is_empty(),
        "current snapshot presence differs from retained fixture snapshots"
    );
    if let Some(id) = current {
        ensure!(by_id.contains_key(&id), "current snapshot is not retained");
        ensure!(
            metadata["refs"]["main"]["snapshot-id"].as_i64() == Some(id),
            "current and main ref differ"
        );
    }
    let active_carrier =
        publication_carrier(&by_id, current)?.and_then(|carrier| carrier["snapshot-id"].as_i64());
    let mut full = BTreeSet::new();
    let mut carries = 0;
    let mut previous_id: Option<i64> = None;
    let mut publications = BTreeMap::<[u8; 16], String>::new();
    let mut slots = 0;
    let mut external_replaces = 0;
    let mut slot_ids = BTreeSet::new();
    let mut reset_ids = BTreeSet::new();
    let mut reset_operations = BTreeSet::new();
    let mut generation = None;
    let mut interpretations = BTreeSet::new();
    let mut active_state_snapshot = None;
    let mut ordered_bindings = Vec::new();
    let mut last_publication = None;
    for snapshot in by_sequence.values() {
        let id = snapshot["snapshot-id"]
            .as_i64()
            .context("snapshot lacks ID")?;
        ensure!(
            previous_id.is_none() || snapshot["parent-snapshot-id"].as_i64() == previous_id,
            "snapshot does not extend the prior retained head"
        );
        previous_id = Some(id);
        let records = wire::records(&snapshot["summary"])?;
        for frame in records.values() {
            if let Some(root) = wire::record(frame)?.binding {
                wire::closure(&properties, &root)?;
            }
        }
        let parent = snapshot["parent-snapshot-id"]
            .as_i64()
            .and_then(|id| by_id.get(&id).copied());
        let operation = snapshot["summary"]["operation"]
            .as_str()
            .context("snapshot lacks operation")?;
        ensure!(
            matches!(operation, "append" | "overwrite" | "delete" | "replace"),
            "unknown Iceberg operation"
        );
        let mut files_changed = false;
        // Iceberg omits zero delta counters. A present malformed counter is
        // never treated as zero or an unknown successful observation.
        for key in [
            "added-data-files",
            "deleted-data-files",
            "added-delete-files",
            "removed-delete-files",
        ] {
            if !snapshot["summary"][key].is_null() {
                files_changed |= summary_number(&snapshot["summary"], key)? > 0;
            }
        }
        let frame = records.get(wire::PUBLICATION_KEY);
        let standard = RefreshState::from_summary(&snapshot["summary"])?;
        ensure!(
            frame.is_some() == standard.is_some(),
            "native snapshot has only one of its publication records"
        );
        if let Some(reset) = records.get(wire::STORAGE_RESET_KEY) {
            let view = view.context("storage reset has no independently observed V")?;
            ensure!(
                operation == "delete" && !files_changed && records.len() == 1,
                "storage reset is not an exact zero-file delete without P"
            );
            for key in ["total-records", "total-data-files", "total-delete-files"] {
                ensure!(
                    summary_number(&snapshot["summary"], key)? == 0,
                    "storage reset has nonzero {key}"
                );
            }
            let reset = wire::record(reset)?;
            ensure!(reset.payload.is_empty(), "storage reset body is not empty");
            let binding = reset
                .binding
                .context("storage reset has no exact replacement B")?;
            let facts = binding_facts(&properties, &binding, storage_uuid)?;
            let reset = facts.decoded.view;
            ensure!(
                reset.view_uuid == Some(view.uuid),
                "storage reset names another V UUID"
            );
            let operation = reset
                .reset_operation_id
                .context("storage reset B has no operation ID")?;
            ensure!(
                reset_operations.insert(operation),
                "storage reset operation repeated"
            );
            reset_ids.insert(id);
            generation = Some(operation);
            if Some(id) == current {
                ensure!(binding == *root, "current reset and S root differ");
            }
            continue;
        }
        let mut is_publication = false;
        if let Some(frame) = frame {
            let record = wire::record(frame)?;
            let binding = record.binding.context("MV P is unbound")?;
            let facts = binding_facts(&properties, &binding, storage_uuid)?;
            let standard = standard
                .as_ref()
                .context("P lacks its standard refresh-state")?;
            let p = verify_binding(
                &properties.versions[&binding].content,
                &record.payload,
                standard,
            )?;
            if let Some(view) = view {
                let historical = &facts.decoded.view;
                view.verify_publication(standard)?;
                ensure!(
                    historical.view_uuid == Some(view.uuid),
                    "publication does not name its actual V UUID"
                );
                if let Some(generation) = generation {
                    ensure!(
                        historical.reset_operation_id == Some(generation),
                        "P references a different S reset generation"
                    );
                }
            } else if !expectation.interpretation_changes && expectation.binding_changes.is_none() {
                ensure!(
                    facts.definition == current_binding.definition,
                    "historical P changed D unexpectedly"
                );
            }
            interpretations.insert(facts.interpretation);
            if !expectation.interpretation_changes
                && expectation.binding_changes.is_none()
                && expectation.storage_resets == 0
            {
                ensure!(
                    binding == *root,
                    "ordinary publications do not share one B/D/L/M"
                );
            }
            if let Some(previous) = publications.get(&p.id) {
                ensure!(
                    previous == frame,
                    "publication ID reused with different bytes"
                );
            } else {
                publications.insert(p.id, frame.clone());
                ordered_bindings.push(binding.clone());
                is_publication = true;
            }
            if is_publication
                && expectation.full_refreshes > 0
                && complete_replacement(snapshot, parent, p.rows)?
            {
                full.insert(id);
            }
            if !is_publication {
                let previous =
                    publication_carrier(&by_id, snapshot["parent-snapshot-id"].as_i64())?
                        .context("carry has no publication parent")?;
                let mut original = RefreshState::from_summary(&previous["summary"])?
                    .context("carry has no original state")?;
                ensure!(
                    operation == "append"
                        && !files_changed
                        && previous["summary"][wire::PUBLICATION_KEY].as_str()
                            == Some(frame.as_str())
                        && original.view_version_id != standard.view_version_id,
                    "duplicate P is not a zero-file version carry"
                );
                original.view_version_id = standard.view_version_id;
                ensure!(&original == standard, "version carry changed refresh facts");
                carries += 1;
            }
            if Some(id) == active_carrier {
                active_state_snapshot = p.state_snapshot;
                if let Some(minimum) = expectation.delete_files_min {
                    ensure!(
                        summary_number(&snapshot["summary"], "total-delete-files")? >= minimum,
                        "target did not retain the required DV/delete files"
                    );
                }
                ensure!(binding == *root, "current P and root differ");
                if let Some(rows) = expectation.logical_rows {
                    ensure!(
                        p.rows == rows,
                        "logical P result rows {:?}, expected {rows}",
                        p.rows
                    );
                }
                if let Some(total) = expectation.total_records {
                    ensure!(
                        summary_number(&snapshot["summary"], "total-records")? == total,
                        "physical total-records differs"
                    );
                }
            }
        }
        if is_publication {
            ensure!(
                operation != "replace",
                "new MV publication is mislabeled replace"
            );
            ensure!(
                files_changed || operation == "append",
                "zero-file publication is not append"
            );
            last_publication = Some(*snapshot);
        } else if frame.is_some() {
            continue;
        } else if expectation.external_replaces > 0
            && operation == "replace"
            && files_changed
            && records.is_empty()
        {
            let parent = parent.context("external replace lacks its retained parent")?;
            ensure!(
                publication_carrier(&by_id, parent["snapshot-id"].as_i64())?.is_some()
                    && parent["manifest-list"] != snapshot["manifest-list"]
                    && summary_number(&parent["summary"], "total-records")?
                        == summary_number(&snapshot["summary"], "total-records")?
                    && [configuration].iter().all(|slot| slot.writer != Some(id)),
                "external replace must rewrite a published parent without changing records or slots"
            );
            external_replaces += 1;
        } else {
            // These isolated fixtures contain only publications and explicit
            // slot changes. Maintenance carries are tested by their own owner.
            slots += 1;
            slot_ids.insert(id);
            if Some(id) == current {
                ensure!(
                    [configuration].iter().any(|slot| slot.writer == Some(id)),
                    "current slot snapshot has no exact slot writer"
                );
            }
            if let Some(parent) = parent {
                ensure!(operation == "replace", "slot with parent is not replace");
                let mut other = wire::records(&parent["summary"])?;
                other.remove(wire::PUBLICATION_KEY);
                other.remove(wire::STORAGE_RESET_KEY);
                ensure!(records == other, "slot changed another owner's records");
                for key in ["total-data-files", "total-delete-files", "total-records"] {
                    ensure!(
                        snapshot["summary"][key] == parent["summary"][key],
                        "slot changed parent {key}"
                    );
                }
            } else {
                ensure!(
                    snapshot["parent-snapshot-id"].is_null(),
                    "slot parent is not retained"
                );
                ensure!(
                    operation == "append" && records.is_empty(),
                    "first slot must be empty append"
                );
                for key in ["total-data-files", "total-records"] {
                    ensure!(
                        summary_number(&snapshot["summary"], key)? == 0,
                        "first slot has nonzero {key}"
                    );
                }
            }
        }
    }
    ensure!(
        full.len() == expectation.full_refreshes,
        "complete replacements {}, expected {}",
        full.len(),
        expectation.full_refreshes
    );
    ensure!(
        publications.len() == expectation.publications,
        "unique publications {}, expected {}",
        publications.len(),
        expectation.publications
    );
    ensure!(
        external_replaces == expectation.external_replaces,
        "external REPLACE snapshots {external_replaces}, expected {}",
        expectation.external_replaces
    );
    ensure!(
        reset_ids.len() == expectation.storage_resets,
        "storage resets {}, expected {}",
        reset_ids.len(),
        expectation.storage_resets
    );
    ensure!(
        snapshots.len()
            == expectation.publications
                + expectation.slot_changes
                + carries
                + expectation.external_replaces
                + expectation.storage_resets,
        "retained snapshots differ from publications, slot changes, carries, external REPLACE and storage resets"
    );
    if let Some(changes) = expectation.binding_changes {
        let actual = ordered_bindings
            .windows(2)
            .filter(|pair| pair[0] != pair[1])
            .count();
        ensure!(
            actual == changes,
            "binding changed {actual} times, expected {changes}"
        );
    }
    if expectation.slot_changes > 0 {
        ensure!(
            [configuration].iter().any(|slot| slot.writer.is_some()),
            "slot snapshots exist but configuration has initial writer"
        );
    }
    ensure!(
        slots == expectation.slot_changes,
        "slot snapshots {slots}, expected {}",
        expectation.slot_changes
    );
    ensure!(
        !expectation.interpretation_changes || interpretations.len() == 2,
        "repartition did not retain two resolvable L versions"
    );
    if let Some(writer) = configuration.writer
        && !reset_ids.contains(&writer)
        && by_id.contains_key(&writer)
    {
        ensure!(
            slot_ids.contains(&writer),
            "slot writer identifies a publication rather than slot snapshot"
        );
    }
    if let Some(last) = last_publication {
        let summary = &last["summary"];
        if expectation.metadata_only_last {
            for key in ["added-delete-files", "removed-delete-files"] {
                ensure!(
                    summary[key].is_null() || summary_number(summary, key)? == 0,
                    "metadata-only publication changed delete files"
                );
            }
            ensure!(
                summary_number(summary, "added-data-files")? == 0
                    && summary_number(summary, "added-records")? == 0
                    && (summary["deleted-data-files"].is_null()
                        || summary_number(summary, "deleted-data-files")? == 0),
                "metadata-only publication changed files/records"
            );
        }
        if expectation.full_refresh_last {
            ensure!(
                last["snapshot-id"]
                    .as_i64()
                    .is_some_and(|id| full.contains(&id)),
                "last publication is not a complete single-snapshot replacement"
            );
        }
        if expectation.append_last {
            ensure!(
                summary["operation"] == "append"
                    && last["snapshot-id"]
                        .as_i64()
                        .is_some_and(|id| !full.contains(&id))
                    && summary_number(summary, "added-data-files")? > 0,
                "incremental publication did not append data files"
            );
        }
    }
    let private_state = active_state_snapshot
        .map_or_else(String::new, |id| format!("; current private state={id}"));
    Ok(format!(
        "{} publications, {slots} slot snapshots and {} resets; private-bytes={}; current={current:?}{private_state}; no document files",
        publications.len(),
        reset_ids.len(),
        properties.private_bytes
    ))
}
/// A full replacement removes every old file and introduces every result
/// row in this same snapshot. Empty first results are empty appends.
fn complete_replacement(snapshot: &Value, parent: Option<&Value>, rows: u64) -> Result<bool> {
    let summary = &snapshot["summary"];
    let count = |key: &str| {
        if summary.get(key).is_none() {
            Ok(0)
        } else {
            summary_number(summary, key)
        }
    };
    let old = |key: &str| parent.map_or(Ok(0), |p| summary_number(&p["summary"], key));
    let added = count("added-data-files")?;
    let removed = count("deleted-data-files")?;
    let deletes = count("removed-delete-files")?;
    if removed != old("total-data-files")?
        || deletes != old("total-delete-files")?
        || count("deleted-records")? != old("total-records")?
        || count("added-delete-files")? != 0
        || added != summary_number(summary, "total-data-files")?
        || summary_number(summary, "total-delete-files")? != 0
        || rows != summary_number(summary, "total-records")?
        || rows != count("added-records")?
    {
        return Ok(false);
    }
    let operation = match (removed > 0 || deletes > 0, added > 0) {
        (true, true) => "overwrite",
        (true, false) => "delete",
        (false, _) => "append",
    };
    ensure!(
        summary["operation"] == operation,
        "replacement operation does not match actual file changes"
    );
    if rows > 0 {
        ensure!(
            snapshot["first-row-id"].as_u64().is_some()
                && snapshot["added-rows"].as_u64() == Some(rows),
            "FULL must introduce lineage for every rebuilt row"
        );
    }
    Ok(true)
}

fn s3_bucket_and_key(location: &str) -> Result<(&str, &str)> {
    let path = location
        .strip_prefix("s3://")
        .with_context(|| format!("oracle location is not S3: {location}"))?;
    let (bucket, key) = path
        .split_once('/')
        .context("S3 oracle location lacks key")?;
    ensure!(
        !bucket.is_empty() && !key.is_empty(),
        "invalid oracle S3 location"
    );
    Ok((bucket, key))
}
fn document_prefixes<'a>(
    metadata: &'a Value,
    warehouse: &'a str,
) -> Result<[(&'a str, String); 2]> {
    let location = metadata["location"]
        .as_str()
        .context("REST metadata lacks table location")?;
    let (bucket, key) = s3_bucket_and_key(location)?;
    let (warehouse_bucket, warehouse_key) = s3_bucket_and_key(warehouse)?;
    ensure!(
        bucket == warehouse_bucket
            && key.starts_with(&format!("{}/", warehouse_key.trim_end_matches('/'))),
        "table is outside isolated warehouse"
    );
    Ok([
        (
            bucket,
            format!(
                "{}/metadata/novarocks-documents/",
                key.trim_end_matches('/')
            ),
        ),
        (
            warehouse_bucket,
            format!(
                "{}/_novarocks/document-staging/",
                warehouse_key.trim_end_matches('/')
            ),
        ),
    ])
}
fn verify_no_staging_files(
    metadata: &Value,
    verify_managed_create: bool,
    storage: FixtureStorageKind,
    environment: &std::collections::HashMap<String, String>,
    deadline: Instant,
) -> Result<()> {
    let warehouse = environment
        .get("NOVAROCKS_ICEBERG_REST_WAREHOUSE")
        .context("isolated warehouse URI unavailable")?;
    let mut prefixes = document_prefixes(metadata, warehouse)?.to_vec();
    if verify_managed_create {
        let location = metadata["location"]
            .as_str()
            .context("REST metadata lacks table location")?;
        let (bucket, key) = s3_bucket_and_key(location)?;
        let (warehouse_bucket, warehouse_key) = s3_bucket_and_key(warehouse)?;
        prefixes.extend([
            (
                bucket,
                format!("{}/data/_staging/", key.trim_end_matches('/')),
            ),
            (
                warehouse_bucket,
                format!(
                    "{}/_novarocks/ctas-staging/v1/",
                    warehouse_key.trim_end_matches('/')
                ),
            ),
        ]);
    }
    let locations = prefixes
        .into_iter()
        .map(|(bucket, prefix)| format!("s3://{bucket}/{prefix}"));
    verify_empty_staging(storage, environment, locations, deadline)
}
