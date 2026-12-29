// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Decode exact public Iceberg V versions and their current storage pointer.

use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::collections::BTreeSet;

pub(super) struct View<'a> {
    pub uuid: [u8; 16],
    pub version: i64,
    pub versions: BTreeSet<i64>,
    pub storage_namespace: Vec<&'a str>,
    pub storage_table: &'a str,
}

impl View<'_> {
    pub(super) fn verify_publication(&self, state: &super::RefreshState) -> Result<()> {
        ensure!(
            self.uuid == uuid(&state.view_uuid)?,
            "refresh-state targets another V"
        );
        ensure!(
            self.versions.contains(&i64::from(state.view_version_id)),
            "P refresh-state names an unobserved V version"
        );
        Ok(())
    }
}

pub(super) fn read(response: &Value) -> Result<View<'_>> {
    let metadata = &response["metadata"];
    let version = metadata["current-version-id"]
        .as_i64()
        .context("V has no current version ID")?;
    let active = unique_member(&metadata["versions"], "version-id", version)?;
    let schema_id = active["schema-id"]
        .as_i64()
        .context("V version has no schema ID")?;
    let schema = unique_member(&metadata["schemas"], "schema-id", schema_id)?;
    let representations = active["representations"]
        .as_array()
        .context("V has no representations")?;
    let mut trino = representations
        .iter()
        .filter(|entry| entry["type"] == "sql" && entry["dialect"] == "trino");
    text(&trino.next().context("V has no Trino SQL")?["sql"])?;
    ensure!(
        trino.next().is_none(),
        "V has multiple Trino SQL representations"
    );
    ensure!(
        schema["fields"].is_array(),
        "V schema fields are not an array"
    );
    let versions = metadata["versions"]
        .as_array()
        .context("V has no version list")?
        .iter()
        .map(|version| {
            version["version-id"]
                .as_i64()
                .context("invalid V version ID")
        })
        .collect::<Result<BTreeSet<_>>>()?;
    let storage = active["storage-table"]
        .as_object()
        .context("V has no storage-table pointer")?;
    let namespace = components(
        storage
            .get("namespace")
            .context("V pointer has no namespace")?,
    )?;
    ensure!(!namespace.is_empty(), "V storage namespace is empty");
    let table = text(storage.get("name").context("V pointer has no table name")?)?;
    ensure!(
        storage.get("catalog").is_none_or(Value::is_null),
        "V storage points at another catalog"
    );
    Ok(View {
        uuid: uuid(text(&metadata["view-uuid"])?)?,
        version,
        versions,
        storage_namespace: namespace,
        storage_table: table,
    })
}

fn unique_member<'a>(array: &'a Value, key: &str, id: i64) -> Result<&'a Value> {
    let mut matches = array
        .as_array()
        .with_context(|| format!("V has no array for {key}"))?
        .iter()
        .filter(|entry| entry[key].as_i64() == Some(id));
    let entry = matches
        .next()
        .with_context(|| format!("V has no {key}={id}"))?;
    ensure!(matches.next().is_none(), "V repeats {key}={id}");
    Ok(entry)
}

fn text(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|s| !s.is_empty())
        .context("missing or empty V text fact")
}

fn components(value: &Value) -> Result<Vec<&str>> {
    value
        .as_array()
        .context("V namespace is not an array")?
        .iter()
        .map(text)
        .collect()
}

fn uuid(raw: &str) -> Result<[u8; 16]> {
    let parts = raw.split('-').collect::<Vec<_>>();
    ensure!(
        parts.iter().map(|part| part.len()).eq([8, 4, 4, 4, 12])
            && parts
                .iter()
                .all(|p| p.bytes().all(|b| b.is_ascii_hexdigit())),
        "invalid V UUID"
    );
    let hex = parts.concat();
    let mut decoded = [0; 16];
    for (index, byte) in decoded.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * index..2 * index + 2], 16)?;
    }
    Ok(decoded)
}
