// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Decode the public Iceberg V and compute its definition from raw REST JSON.

use anyhow::{Context, Result, ensure};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub(super) struct View<'a> {
    pub uuid: [u8; 16],
    pub version: i64,
    pub digest: [u8; 32],
    pub storage_namespace: Vec<&'a str>,
    pub storage_table: &'a str,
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
    let sql = text(&trino.next().context("V has no Trino SQL")?["sql"])?;
    ensure!(
        trino.next().is_none(),
        "V has multiple Trino SQL representations"
    );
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
    let mut digest = Definition(Sha256::new());
    digest.text("novarocks.mv.view-definition/v1");
    digest.0.update(1u32.to_be_bytes());
    digest.text(sql);
    digest.fields(&schema["fields"])?;
    digest.optional_text(active.get("default-catalog"))?;
    digest.ident(&components(&active["default-namespace"])?)?;
    digest.0.update([1]); // This read admitted a present storage-table.
    digest.ident(&namespace)?;
    digest.text(table);
    digest.0.update([u8::from(storage.contains_key("catalog"))]);
    if let Some(catalog) = storage.get("catalog") {
        digest.optional_text(Some(catalog))?;
        ensure!(catalog.is_null(), "V storage points at another catalog");
    }
    Ok(View {
        uuid: uuid(text(&metadata["view-uuid"])?)?,
        version,
        digest: digest.0.finalize().into(),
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

struct Definition(Sha256);

impl Definition {
    fn text(&mut self, text: &str) {
        self.count(text.len());
        self.0.update(text.as_bytes());
    }

    fn optional_text(&mut self, value: Option<&Value>) -> Result<()> {
        let value = value.filter(|value| !value.is_null());
        self.0.update([u8::from(value.is_some())]);
        if let Some(value) = value {
            self.text(text(value)?);
        }
        Ok(())
    }

    fn count(&mut self, len: usize) {
        self.0.update((len as u64).to_be_bytes());
    }

    fn ident(&mut self, components: &[&str]) -> Result<()> {
        self.count(components.len());
        for value in components {
            ensure!(
                !value.contains('\u{1f}'),
                "V identifier contains a namespace separator"
            );
            self.text(value);
        }
        Ok(())
    }

    fn fields(&mut self, fields: &Value) -> Result<()> {
        let fields = fields
            .as_array()
            .context("V schema fields are not an array")?;
        self.count(fields.len());
        for field in fields {
            self.field(
                text(&field["name"])?,
                required(&field["required"])?,
                &field["type"],
            )?;
        }
        Ok(())
    }

    fn field(&mut self, name: &str, required: bool, kind: &Value) -> Result<()> {
        self.text(name);
        self.0.update([u8::from(required)]);
        if let Some(primitive) = kind.as_str() {
            if primitive == "variant" {
                self.text("variant");
            } else {
                self.text("primitive");
                if let Some(decimal) = primitive
                    .strip_prefix("decimal(")
                    .and_then(|value| value.strip_suffix(')'))
                {
                    let (precision, scale) =
                        decimal.split_once(',').context("invalid V decimal type")?;
                    let precision: u32 = precision.trim().parse()?;
                    let scale: u32 = scale.trim().parse()?;
                    self.text(&format!("decimal({precision}, {scale})"));
                } else {
                    self.text(primitive);
                }
            }
            return Ok(());
        }
        let label = text(&kind["type"])?;
        self.text(label);
        match label {
            "struct" => self.fields(&kind["fields"]),
            "list" => self.field(
                "element",
                self::required(&kind["element-required"])?,
                &kind["element"],
            ),
            "map" => {
                self.field("key", true, &kind["key"])?;
                self.field(
                    "value",
                    self::required(&kind["value-required"])?,
                    &kind["value"],
                )
            }
            "variant" => Ok(()),
            _ => anyhow::bail!("unknown V structural schema kind {label}"),
        }
    }
}

fn required(value: &Value) -> Result<bool> {
    value.as_bool().context("V field has no required flag")
}
