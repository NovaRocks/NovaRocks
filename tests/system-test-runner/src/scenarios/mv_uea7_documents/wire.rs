// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Independent system-test oracle for the frozen keyed wire contract.
//! This module imports no SPI or product document codec.

use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

use novarocks_cluster_harness::mv_snapshot_oracle::{
    RefreshState, Selection, definition_revision, publication_carrier, verify_binding,
};

#[cfg(test)]
use novarocks_cluster_harness::mv_snapshot_oracle::{REFRESH_STATE, compact_publication};

pub(in crate::scenarios) const ROOT: &str = "novarocks.doc.v2.root.novarocks.mv";
pub(in crate::scenarios) const CONFIG: &str = "novarocks.doc.v2.slot.novarocks.mv~configuration";
pub(in crate::scenarios) const MANAGEMENT: &str =
    "novarocks.doc.v2.slot.novarocks.storage~management";
pub(in crate::scenarios) const RECORD: &str = "novarocks.doc.v2.record.novarocks.mv~publication";
const PREFIX: &str = "novarocks.doc.v2.";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::scenarios) struct Format {
    pub owner: String,
    pub name: String,
    pub version: u32,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::scenarios) struct Reference {
    pub rel: String,
    pub id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::scenarios) struct Version {
    pub v: u8,
    pub owner: String,
    pub name: String,
    pub format: Format,
    pub refs: Vec<Reference>,
    pub content: String,
    pub id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::scenarios) struct Slot {
    pub v: u8,
    pub owner: String,
    pub name: String,
    pub format: Format,
    pub writer: Option<i64>,
    pub content: String,
    pub digest: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::scenarios) struct Marker {
    pub v: u8,
    pub owner: String,
    pub name: String,
    pub binding: String,
    pub format: Format,
    pub content: String,
    pub digest: String,
}
fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}
pub(in crate::scenarios) fn unhex(value: &str) -> Result<Vec<u8>> {
    ensure!(
        value.len() == 64
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "invalid 32-byte lowercase identity"
    );
    (0..32)
        .map(|i| u8::from_str_radix(&value[i * 2..i * 2 + 2], 16).map_err(Into::into))
        .collect()
}
fn legacy_key(key: &str) -> bool {
    key.starts_with("novarocks.managed.")
        || matches!(
            key,
            "novarocks.documents.v1"
                | "novarocks.internal.pending-documents.v1"
                | "novarocks.documents.preparation-digest.v1"
                | "novarocks.documents.update.operation-id.v1"
        )
}
fn token(s: &str) -> Result<()> {
    ensure!(
        !s.is_empty()
            && s.len() <= 64
            && (s.as_bytes()[0].is_ascii_lowercase() || s.as_bytes()[0].is_ascii_digit()),
        "invalid document token {s:?}"
    );
    ensure!(
        s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b)),
        "invalid document token {s:?}"
    );
    Ok(())
}
fn lp(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}
fn header(domain: &[u8], owner: &str, name: &str, f: &Format) -> Result<Vec<u8>> {
    for value in [owner, name, &f.owner, &f.name] {
        token(value)?;
    }
    ensure!(f.version > 0, "zero format version");
    let mut out = domain.to_vec();
    for value in [owner, name, &f.owner, &f.name] {
        lp(&mut out, value.as_bytes());
    }
    out.extend_from_slice(&f.version.to_be_bytes());
    Ok(out)
}
fn content(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    out.extend_from_slice(bytes);
}
pub(in crate::scenarios) fn decode64(value: &str) -> Result<Vec<u8>> {
    let bytes = URL_SAFE_NO_PAD.decode(value)?;
    ensure!(
        URL_SAFE_NO_PAD.encode(&bytes) == value,
        "noncanonical base64url"
    );
    Ok(bytes)
}
fn canonical<T: Serialize + for<'de> Deserialize<'de>>(text: &str) -> Result<T> {
    let value = serde_json::from_str::<T>(text)?;
    ensure!(
        serde_json::to_string(&value)? == text,
        "noncanonical envelope"
    );
    Ok(value)
}
impl Version {
    pub fn new(
        owner: &str,
        name: &str,
        format: Format,
        mut refs: Vec<Reference>,
        bytes: &[u8],
    ) -> Result<Self> {
        refs.sort_by(|a, b| a.rel.cmp(&b.rel));
        let mut v = Self {
            v: 2,
            owner: owner.into(),
            name: name.into(),
            format,
            refs,
            content: URL_SAFE_NO_PAD.encode(bytes),
            id: String::new(),
        };
        v.id = v.identity()?;
        Ok(v)
    }
    pub fn key(&self) -> String {
        format!("{PREFIX}rev.{}", self.id)
    }
    pub fn bytes(&self) -> Result<Vec<u8>> {
        decode64(&self.content)
    }
    pub fn identity(&self) -> Result<String> {
        let mut out = header(
            b"novarocks-document-identity/v2\0",
            &self.owner,
            &self.name,
            &self.format,
        )?;
        out.extend_from_slice(&(self.refs.len() as u32).to_be_bytes());
        let mut previous = None;
        for r in &self.refs {
            token(&r.rel)?;
            ensure!(
                previous.is_none_or(|p: &str| p < r.rel.as_str()),
                "duplicate or unsorted reference"
            );
            previous = Some(&r.rel);
            lp(&mut out, r.rel.as_bytes());
            out.extend_from_slice(&unhex(&r.id)?);
        }
        content(&mut out, &self.bytes()?);
        Ok(hex(Sha256::digest(out)))
    }
    pub fn encoded(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
}
impl Slot {
    fn digest(&self) -> Result<String> {
        let mut out = header(
            b"novarocks-document-slot/v2\0",
            &self.owner,
            &self.name,
            &self.format,
        )?;
        out.push(u8::from(self.writer.is_some()));
        if let Some(w) = self.writer {
            out.extend_from_slice(&w.to_be_bytes());
        }
        content(&mut out, &decode64(&self.content)?);
        Ok(hex(Sha256::digest(out)))
    }
    #[cfg(test)]
    pub fn encoded(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
    #[cfg(test)]
    pub fn replace_content(&mut self, bytes: &[u8]) -> Result<()> {
        self.content = URL_SAFE_NO_PAD.encode(bytes);
        self.digest = self.digest()?;
        Ok(())
    }
    pub fn content_revision(&self) -> Result<Vec<u8>> {
        Ok(Sha256::digest(decode64(&self.content)?).to_vec())
    }
}
impl Marker {
    pub fn late() -> Result<Self> {
        let mut v = Self {
            v: 2,
            owner: "novarocks.test".into(),
            name: "late".into(),
            binding: "third-party".into(),
            format: Format {
                owner: "novarocks.test".into(),
                name: "late".into(),
                version: 1,
            },
            content: URL_SAFE_NO_PAD.encode(b"late marker"),
            digest: String::new(),
        };
        v.digest = v.checksum()?;
        Ok(v)
    }
    pub fn key(&self) -> String {
        format!("{PREFIX}mark.{}~{}~{}", self.owner, self.name, self.binding)
    }
    fn checksum(&self) -> Result<String> {
        token(&self.binding)?;
        let mut out = header(
            b"novarocks-document-marker/v2\0",
            &self.owner,
            &self.name,
            &self.format,
        )?;
        lp(&mut out, self.binding.as_bytes());
        content(&mut out, &decode64(&self.content)?);
        Ok(hex(Sha256::digest(out)))
    }
    pub fn encoded(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::scenarios) struct Record {
    pub binding: Option<String>,
    pub payload: Vec<u8>,
    pub frame: String,
}
pub(in crate::scenarios) fn record(frame: &str) -> Result<Record> {
    let parts: Vec<_> = frame.split('.').collect();
    let ["2", binding, payload] = parts.as_slice() else {
        bail!("invalid record frame")
    };
    let binding = if *binding == "-" {
        None
    } else {
        unhex(binding)?;
        Some((*binding).into())
    };
    Ok(Record {
        binding,
        payload: decode64(payload)?,
        frame: frame.into(),
    })
}

pub(in crate::scenarios) const AGGREGATE_STATE_RECORD: &str =
    "novarocks.doc.v2.record.novarocks.mv.aggregate-state~aggregate-state";

pub(in crate::scenarios) struct AggregateStateEvidence {
    pub format: u8,
    pub view_version_id: i32,
    pub reset_operation_id: Option<[u8; 16]>,
    pub update: u8,
    pub from: Option<Vec<i64>>,
    pub to: Vec<i64>,
}

pub(in crate::scenarios) fn aggregate_state_evidence(
    frame: &str,
    occurrences: &[(u32, &[u8])],
) -> Result<AggregateStateEvidence> {
    let fields = aggregate_state_fields(frame)?;
    let update = document_field(&fields, 4)?[0];
    let from = fields
        .iter()
        .find(|(tag, _)| *tag == 7)
        .map(|(_, vector)| aggregate_endpoints(vector, occurrences))
        .transpose()?;
    ensure!(
        update != 1 || from.is_some(),
        "incremental T record has no original From vector"
    );
    let to = aggregate_endpoints(document_field(&fields, 8)?, occurrences)?;
    let format = document_field(&fields, 1)?[0];
    let reset_operation_id = fields
        .iter()
        .find(|(tag, _)| *tag == 9)
        .map(|(_, value)| value.as_slice().try_into())
        .transpose()?;
    let encoded_version = u32::try_from(scalar(document_field(&fields, 10)?))?;
    let view_version_id = ((encoded_version >> 1) as i32) ^ -((encoded_version & 1) as i32);
    ensure!(
        view_version_id > 0,
        "T record has an invalid V computation version"
    );
    Ok(AggregateStateEvidence {
        format,
        view_version_id,
        reset_operation_id,
        update,
        from,
        to,
    })
}

pub(in crate::scenarios) fn aggregate_state_update(frame: &str) -> Result<Vec<u8>> {
    Ok(document_field(&aggregate_state_fields(frame)?, 4)?.to_vec())
}

fn aggregate_state_fields(frame: &str) -> Result<Vec<(u64, Vec<u8>)>> {
    let record = record(frame)?;
    idl_shape(
        &record.payload,
        &[
            (1, 0, false),
            (2, 2, false),
            (4, 0, false),
            (5, 2, false),
            (6, 2, false),
            (7, 2, false),
            (8, 2, false),
            (9, 2, false),
            (10, 0, false),
        ],
        &[1, 2, 4, 5, 6, 8, 10],
    )?;
    let fields = proto_fields(&record.payload)?;
    ensure!(
        document_field(&fields, 1)? == [3],
        "unknown T record format"
    );
    if let Some((_, generation)) = fields.iter().find(|(tag, _)| *tag == 9) {
        ensure!(
            exact_record_identity(generation, 16),
            "invalid T reset generation"
        );
    }
    ensure!(
        matches!(document_field(&fields, 4)?, [1] | [2]),
        "invalid T update"
    );
    ensure!(
        exact_record_identity(document_field(&fields, 2)?, 16)
            && exact_record_identity(document_field(&fields, 5)?, 32),
        "T record lacks its original operation or interpretation binding"
    );
    let layout = document_field(&fields, 6)?;
    idl_shape(layout, &[(1, 2, false), (2, 2, false)], &[1, 2])?;
    let layout = proto_fields(layout)?;
    let revision = document_field(&layout, 1)?;
    let envelope = record
        .binding
        .as_deref()
        .context("T record lacks its layout reference")?;
    ensure!(
        exact_record_identity(revision, 32)
            && exact_record_identity(document_field(&layout, 2)?, 32)
            && unhex(envelope)? == revision,
        "T layout identity differs between record envelope and payload"
    );
    Ok(fields)
}

fn exact_record_identity(bytes: &[u8], width: usize) -> bool {
    bytes.len() == width && bytes.iter().any(|byte| *byte != 0)
}

fn document_field(fields: &[(u64, Vec<u8>)], tag: u64) -> Result<&[u8]> {
    fields
        .iter()
        .find_map(|(found, value)| (*found == tag).then_some(value.as_slice()))
        .with_context(|| format!("missing aggregate state record field {tag}"))
}

fn aggregate_endpoints(vector: &[u8], occurrences: &[(u32, &[u8])]) -> Result<Vec<i64>> {
    idl_shape(vector, &[(1, 2, true)], &[1])?;
    let vector = proto_fields(vector)?;
    ensure!(
        vector.len() == occurrences.len(),
        "T state record has a different occurrence count"
    );
    let mut seen = std::collections::BTreeSet::new();
    vector
        .iter()
        .zip(occurrences)
        .map(|((_, endpoint), (ordinal, object))| {
            idl_shape(
                endpoint,
                &[(1, 0, false), (2, 2, false), (3, 2, false)],
                &[1, 2, 3],
            )?;
            let endpoint = proto_fields(endpoint)?;
            ensure!(
                canonical_occurrence_id(document_field(&endpoint, 1)?)? == *ordinal
                    && seen.insert(*ordinal)
                    && iceberg_object_fact_value(document_field(&endpoint, 2)?)? == *object,
                "T state record changed an ordered original source occurrence"
            );
            let value = iceberg_fact_value(document_field(&endpoint, 3)?, "connector-snapshot-id")?;
            let [1, snapshot @ ..] = value else {
                bail!("T source does not have a present Iceberg snapshot");
            };
            let snapshot = i64::from_be_bytes(
                snapshot
                    .try_into()
                    .context("T snapshot has the wrong width")?,
            );
            ensure!(snapshot >= 0, "negative T source snapshot");
            Ok(snapshot)
        })
        .collect()
}

pub(in crate::scenarios) fn canonical_occurrence_id(bytes: &[u8]) -> Result<u32> {
    ensure!(
        (1..=5).contains(&bytes.len()),
        "invalid original occurrence ID width"
    );
    let value = u32::try_from(scalar(bytes)).context("out-of-range original occurrence ID")?;
    let mut canonical = Vec::new();
    encode_varint(u64::from(value), &mut canonical);
    ensure!(canonical == bytes, "noncanonical original occurrence ID");
    Ok(value)
}

pub(in crate::scenarios) fn iceberg_object_fact_value(bytes: &[u8]) -> Result<&[u8]> {
    let value = iceberg_fact_value(bytes, "connector-table-object-id")?;
    ensure!(
        value.len() == 36
            && value.iter().enumerate().all(|(i, byte)| {
                if matches!(i, 8 | 13 | 18 | 23) {
                    *byte == b'-'
                } else {
                    byte.is_ascii_digit() || (b'a'..=b'f').contains(byte)
                }
            }),
        "invalid canonical Iceberg object UUID"
    );
    Ok(value)
}

fn iceberg_fact_value<'a>(bytes: &'a [u8], format: &str) -> Result<&'a [u8]> {
    let format_length = u16::try_from(format.len())?.to_be_bytes();
    let payload = bytes
        .strip_prefix(b"NRMVFCT1\x00\x07iceberg".as_slice())
        .and_then(|bytes| bytes.strip_prefix(format_length.as_slice()))
        .and_then(|bytes| bytes.strip_prefix(format.as_bytes()))
        .and_then(|bytes| bytes.strip_prefix(b"\x00\x01".as_slice()))
        .context("T source has a different connector fact format or version")?;
    let (length, value) = payload
        .split_at_checked(2)
        .context("truncated T connector fact")?;
    ensure!(
        usize::from(u16::from_be_bytes(length.try_into()?)) == value.len(),
        "T source connector fact length differs from its payload"
    );
    Ok(value)
}
pub(in crate::scenarios) fn record_frame(binding: &str, payload: &[u8]) -> String {
    format!("2.{binding}.{}", URL_SAFE_NO_PAD.encode(payload))
}
#[derive(Clone, Debug)]
pub(in crate::scenarios) struct Graph {
    pub properties: BTreeMap<String, String>,
    pub versions: BTreeMap<String, Version>,
    pub slots: BTreeMap<String, Slot>,
    pub roots: BTreeMap<String, String>,
    pub snapshots: Vec<(i64, Option<Record>)>,
    refresh_states: BTreeMap<i64, RefreshState>,
    /// Scan snapshot, possibly a maintenance rewrite.
    pub current: Option<i64>,
    /// First non-replace snapshot if it has the applicable pair.
    pub publication: Option<i64>,
    pub diagnostics: Vec<String>,
    pub private_bytes: usize,
    pub record_bytes: Vec<usize>,
    pub definition: String,
    pub interpretation: String,
    pub mapping: String,
    pub binding: String,
}
impl Graph {
    pub fn from_metadata(metadata: &Value) -> Result<Self> {
        let mut graph = Self {
            properties: BTreeMap::new(),
            versions: BTreeMap::new(),
            slots: BTreeMap::new(),
            roots: BTreeMap::new(),
            snapshots: Vec::new(),
            refresh_states: BTreeMap::new(),
            publication: None,
            current: metadata["current-snapshot-id"]
                .as_i64()
                .filter(|i| *i != -1),
            diagnostics: Vec::new(),
            private_bytes: 0,
            record_bytes: Vec::new(),
            definition: String::new(),
            interpretation: String::new(),
            mapping: String::new(),
            binding: String::new(),
        };
        for (key, value) in metadata["properties"]
            .as_object()
            .context("metadata lacks properties")?
        {
            ensure!(!legacy_key(key), "{key}: unexpected LegacyFormat property");
            if !key.starts_with("novarocks.doc.") {
                continue;
            }
            let value = value
                .as_str()
                .with_context(|| format!("{key}: property is not text"))?;
            graph.private_bytes += key.len() + value.len();
            graph.properties.insert(key.clone(), value.into());
            if let Some(id) = key.strip_prefix(&format!("{PREFIX}rev.")) {
                let version: Version = canonical(value).with_context(|| key.clone())?;
                ensure!(
                    version.v == 2 && version.id == id && version.identity()? == id,
                    "{key}: invalid document identity/envelope"
                );
                graph.versions.insert(id.into(), version);
            } else if let Some(name) = key.strip_prefix(&format!("{PREFIX}slot.")) {
                let slot: Slot = canonical(value).with_context(|| key.clone())?;
                ensure!(
                    slot.v == 2
                        && name == format!("{}~{}", slot.owner, slot.name)
                        && slot.digest == slot.digest()?,
                    "{key}: invalid slot envelope/digest"
                );
                graph.slots.insert(key.clone(), slot);
            } else if let Some(owner) = key.strip_prefix(&format!("{PREFIX}root.")) {
                token(owner)?;
                unhex(value)?;
                graph.roots.insert(key.clone(), value.into());
            } else if let Some(name) = key.strip_prefix(&format!("{PREFIX}mark.")) {
                let marker: Marker = canonical(value).with_context(|| key.clone())?;
                ensure!(
                    marker.v == 2
                        && name == format!("{}~{}~{}", marker.owner, marker.name, marker.binding)
                        && marker.checksum()? == marker.digest,
                    "{key}: invalid marker"
                );
            } else {
                bail!("{key}: unrecognized private property key")
            }
        }
        let mut snapshots = BTreeMap::new();
        for snapshot in metadata["snapshots"]
            .as_array()
            .context("metadata lacks snapshots")?
        {
            let id = snapshot["snapshot-id"]
                .as_i64()
                .context("snapshot lacks ID")?;
            ensure!(
                snapshots.insert(id, snapshot).is_none(),
                "duplicate S snapshot ID"
            );
            let mut publication = None;
            for (key, value) in snapshot["summary"]
                .as_object()
                .context("snapshot lacks summary")?
            {
                if Some(id) == graph.current {
                    ensure!(!legacy_key(key), "{key}: unexpected Current LegacyFormat");
                }
                if snapshot["summary"]["operation"] == "replace" && key == RECORD {
                    continue;
                }
                if !key.starts_with("novarocks.doc.") {
                    continue;
                }
                let name = key
                    .strip_prefix(&format!("{PREFIX}record."))
                    .with_context(|| format!("{key}: wrong snapshot key category"))?;
                let parts: Vec<_> = name.split('~').collect();
                ensure!(parts.len() == 2, "{key}: malformed record key");
                for p in parts {
                    token(p)?;
                }
                let frame = value
                    .as_str()
                    .with_context(|| format!("{key}: record is not text"))?;
                let parsed = record(frame).with_context(|| format!("{key}: snapshot {id}"))?;
                graph.record_bytes.push(frame.len());
                if key == RECORD {
                    publication = Some(parsed);
                }
            }
            let refresh_state = RefreshState::from_summary(&snapshot["summary"])?;
            ensure!(
                refresh_state.is_some() == publication.is_some(),
                "snapshot {id} has an incomplete standard/private publication pair"
            );
            if let Some(refresh_state) = refresh_state {
                graph.refresh_states.insert(id, refresh_state);
            }
            graph.snapshots.push((id, publication));
        }
        graph.publication = publication_carrier(&snapshots, graph.current)?
            .and_then(|snapshot| snapshot["snapshot-id"].as_i64());
        let active = graph
            .publication
            .and_then(|id| graph.snapshots.iter().find(|(i, _)| *i == id))
            .and_then(|(_, r)| r.as_ref());
        if let Some(current) = graph.current {
            ensure!(
                snapshots.contains_key(&current),
                "current snapshot is absent"
            );
        }
        let binding = active
            .and_then(|r| r.binding.clone())
            .or_else(|| graph.roots.get(ROOT).cloned())
            .context("missing MV root/binding")?;
        let (d, l, m) = graph.closure(&binding)?;
        graph.binding = binding;
        graph.definition = d;
        graph.interpretation = l;
        graph.mapping = m;
        for (id, p) in &graph.snapshots {
            if let Some(p) = p
                && let Err(e) = graph.verify_publication(*id, p)
            {
                if Some(*id) == graph.publication {
                    return Err(e);
                }
                graph.diagnostics.push(format!(
                    "history cannot be interpreted: snapshot {id}: {e:#}"
                ));
            }
        }
        let configuration = graph
            .slots
            .get(CONFIG)
            .context("missing configuration slot")?;
        ensure!(
            configuration.format.version == 3,
            "invalid configuration version"
        );
        ensure!(
            !graph.slots.contains_key(MANAGEMENT),
            "new MV has a retired management slot"
        );
        Ok(graph)
    }
    pub fn closure(&self, b: &str) -> Result<(String, String, String)> {
        let b = self
            .versions
            .get(b)
            .with_context(|| format!("novarocks.doc.v2.rev.{b}: missing binding"))?;
        ensure!(
            b.owner == "novarocks.mv"
                && b.name == "binding"
                && b.format.owner == "novarocks.mv"
                && b.format.name == "binding"
                && b.format.version == 8,
            "invalid B format"
        );
        let bytes = b.bytes()?;
        let anchor = binding_view_anchor(&bytes)?;
        let b_fields = proto_fields(&bytes)?;
        let digests = proto_fields(required_proto(&b_fields, 6)?)?;
        let d = definition_revision(
            [
                required_proto(&digests, 1)?,
                required_proto(&digests, 2)?,
                required_proto(&digests, 3)?,
            ],
            anchor.reset_operation_id,
        )?;
        ensure!(
            b.refs.len() == 2 + usize::from(anchor.active_layout),
            "B8 has an invalid relationship set"
        );
        let find = |name: &str| -> Result<String> {
            Ok(b.refs
                .iter()
                .find(|r| r.rel == name)
                .with_context(|| format!("B missing {name}"))?
                .id
                .clone())
        };
        if anchor.active_layout {
            let state = required_proto(&b_fields, 7)?;
            let layout = find("aggregate-layout")?;
            let exact = self
                .versions
                .get(&layout)
                .context("B names a missing aggregate layout")?;
            let state = proto_fields(state)?;
            let frame = proto_fields(required_proto(&state, 4)?)?;
            ensure!(
                exact.owner == "novarocks.mv.aggregate-state"
                    && exact.name == "layout"
                    && exact.refs.is_empty()
                    && required_proto(&frame, 1)? == unhex(&layout)?
                    && required_proto(&frame, 2)? == Sha256::digest(exact.bytes()?).as_slice(),
                "B names a different aggregate layout than its document relationship"
            );
        }
        let l = find("interpretation")?;
        let m = find("mapping")?;
        let lv = self
            .versions
            .get(&l)
            .with_context(|| format!("novarocks.doc.v2.rev.{l}: missing L"))?;
        ensure!(
            lv.owner == "novarocks.mv"
                && lv.name == "interpretation"
                && lv.format
                    == Format {
                        owner: "novarocks.mv".into(),
                        name: "interpretation".into(),
                        version: 5,
                    }
                && lv.refs.is_empty(),
            "invalid L"
        );
        let lbytes = lv.bytes()?;
        idl_shape(
            &lbytes,
            &[
                (1, 0, false),
                (2, 2, false),
                (4, 2, true),
                (5, 2, true),
                (6, 2, false),
                (7, 2, true),
                (8, 2, true),
                (9, 2, false),
            ],
            &[1, 2, 4, 9],
        )?;
        let fields = proto_fields(&lbytes)?;
        ensure!(
            required_proto(&fields, 1)? == [5],
            "L content version differs from its envelope"
        );
        ensure!(
            required_proto(&fields, 2)? == d,
            "L embeds a different definition identity than B"
        );
        let mv = self
            .versions
            .get(&m)
            .with_context(|| format!("novarocks.doc.v2.rev.{m}: missing M"))?;
        ensure!(
            mv.owner == "novarocks.mv"
                && mv.name == "mapping"
                && mv.refs.is_empty()
                && mv.format
                    == Format {
                        owner: "novarocks.mv".into(),
                        name: "mapping".into(),
                        version: 1,
                    },
            "invalid M"
        );
        binding_bounds(&bytes)?;
        validate_mapping(&mv.bytes()?, &bytes)?;
        Ok((hex(d), l, m))
    }
    /// Independent decoding of the original publication inputs for publication
    /// window tests; this never imports the product document/revision codec.
    pub fn record_snapshot_watermarks(&self, p: &Record) -> Result<Vec<Option<i64>>> {
        Ok(self.verify_publication(self.carrier_for(p)?, p)?.inputs)
    }

    fn carrier_for(&self, p: &Record) -> Result<i64> {
        // A carry repeats the exact P. Its positions and row count cannot
        // change, but each paired public state was checked at its own ID.
        self.snapshots
            .iter()
            .rev()
            .find_map(|(id, record)| {
                record
                    .as_ref()
                    .filter(|record| record.frame == p.frame)
                    .map(|_| *id)
            })
            .context("publication has no retained standard refresh-state")
    }

    fn verify_publication(
        &self,
        id: i64,
        p: &Record,
    ) -> Result<novarocks_cluster_harness::mv_snapshot_oracle::CompactPublication> {
        let binding = p.binding.as_ref().context("MV publication missing B")?;
        self.closure(binding)?;
        let state = self
            .refresh_states
            .get(&id)
            .context("missing publication state")?;
        verify_binding(&self.versions[binding].bytes()?, &p.payload, state)
    }

    pub fn record_iceberg_source_uuids(&self, p: &Record) -> Result<Vec<String>> {
        let binding = p.binding.as_ref().context("MV publication missing B")?;
        self.closure(binding)?;
        let mut prefix = b"NRMVFCT1".to_vec();
        for part in ["iceberg", "connector-table-object-id"] {
            prefix.extend_from_slice(&u16::try_from(part.len())?.to_be_bytes());
            prefix.extend_from_slice(part.as_bytes());
        }
        prefix.extend_from_slice(&1u16.to_be_bytes());
        prefix.extend_from_slice(&36u16.to_be_bytes());
        proto_fields(&self.versions[binding].bytes()?)?
            .into_iter()
            .filter(|(tag, _)| *tag == 3)
            .map(|(_, occurrence)| {
                let (_, object) = proto_fields(&occurrence)?
                    .into_iter()
                    .find(|(tag, _)| *tag == 6)
                    .context("B occurrence is missing its exact object fact")?;
                let uuid = object
                    .strip_prefix(prefix.as_slice())
                    .context("not an exact Iceberg table UUID fact")?;
                ensure!(uuid.len() == 36, "invalid Iceberg table UUID length");
                Ok(std::str::from_utf8(uuid)?.to_owned())
            })
            .collect()
    }

    pub fn record_logical_rows(&self, p: &Record) -> Result<Option<u64>> {
        Ok(Some(self.verify_publication(self.carrier_for(p)?, p)?.rows))
    }
}
/// Parse just protobuf wire fields, retaining scalar's canonical varint bytes.
/// Full product semantics are deliberately not imported into this oracle.
pub(in crate::scenarios) fn proto_fields(bytes: &[u8]) -> Result<Vec<(u64, Vec<u8>)>> {
    fn varint(bytes: &[u8], p: &mut usize) -> Result<(u64, Vec<u8>)> {
        let start = *p;
        let mut n = 0u64;
        for shift in (0..70).step_by(7) {
            let b = *bytes.get(*p).context("truncated protobuf varint")?;
            *p += 1;
            ensure!(shift < 63 || b < 2, "protobuf varint overflow");
            n |= u64::from(b & 127) << shift;
            if b < 128 {
                ensure!(*p - start == 1 || b > 0, "noncanonical protobuf varint");
                return Ok((n, bytes[start..*p].to_vec()));
            }
        }
        bail!("protobuf varint overflow")
    }
    let mut p = 0;
    let mut out = Vec::new();
    while p < bytes.len() {
        let (key, _) = varint(bytes, &mut p)?;
        ensure!(key >> 3 > 0, "zero protobuf field");
        let value = match key & 7 {
            0 => varint(bytes, &mut p)?.1,
            2 => {
                let (len, _) = varint(bytes, &mut p)?;
                let end = p
                    .checked_add(usize::try_from(len)?)
                    .context("protobuf size overflow")?;
                let value = bytes
                    .get(p..end)
                    .context("truncated protobuf bytes")?
                    .to_vec();
                p = end;
                value
            }
            _ => bail!("unexpected protobuf wire kind"),
        };
        out.push((key >> 3, value));
    }
    Ok(out)
}
fn encode_varint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 128 {
        out.push((value as u8 & 127) | 128);
        value >>= 7;
    }
    out.push(value as u8);
}
fn idl_shape(bytes: &[u8], schema: &[(u64, u8, bool)], required: &[u64]) -> Result<()> {
    let fields = proto_fields(bytes)?;
    let mut encoded = Vec::new();
    let mut previous = 0;
    for (number, value) in &fields {
        let (_, kind, repeated) = schema
            .iter()
            .find(|(n, _, _)| n == number)
            .context("unknown IDL field")?;
        ensure!(
            *number > previous || *number == previous && *repeated,
            "duplicate or unsorted IDL field"
        );
        previous = *number;
        encode_varint((number << 3) | u64::from(*kind), &mut encoded);
        if *kind == 2 {
            encode_varint(value.len() as u64, &mut encoded);
        }
        encoded.extend_from_slice(value);
    }
    ensure!(encoded == bytes, "IDL field has the wrong wire kind");
    ensure!(
        required
            .iter()
            .all(|n| fields.iter().any(|(actual, _)| n == actual)),
        "missing required IDL field"
    );
    Ok(())
}
fn scalar(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .enumerate()
        .fold(0, |n, (i, b)| n | (u64::from(b & 127) << (i * 7)))
}
fn required_proto(fields: &[(u64, Vec<u8>)], tag: u64) -> Result<&[u8]> {
    fields
        .iter()
        .find_map(|(number, value)| (*number == tag).then_some(value.as_slice()))
        .with_context(|| format!("missing protobuf tag {tag}"))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::scenarios) struct ViewBindingAnchor {
    pub active_layout: bool,
    pub policy_applied: bool,
    pub view_uuid: Option<[u8; 16]>,
    pub reset_operation_id: Option<[u8; 16]>,
}

pub(in crate::scenarios) fn binding_view_anchor(bytes: &[u8]) -> Result<ViewBindingAnchor> {
    let fields = proto_fields(bytes)?;
    ensure!(
        required_proto(&fields, 1)? == [8],
        "B has an incompatible format"
    );
    let view = required_proto(&fields, 8)?;
    idl_shape(
        view,
        &[
            (2, 2, false),
            (3, 2, false),
            (4, 2, true),
            (5, 2, true),
            (6, 0, false),
            (7, 2, true),
        ],
        &[6],
    )?;
    let facts = proto_fields(view)?;
    let mut previous = None;
    for (_, source) in facts.iter().filter(|(tag, _)| *tag == 7) {
        idl_shape(source, &[(1, 0, false), (2, 0, false)], &[1, 2])?;
        let source = proto_fields(source)?;
        let id = u32::try_from(scalar(required_proto(&source, 1)?))?;
        ensure!(
            previous.is_none_or(|prior| prior < id)
                && (1..=5).contains(&scalar(required_proto(&source, 2)?)),
            "invalid B8 unknown source"
        );
        previous = Some(id);
    }
    let active_layout = if let Some((_, state)) = fields.iter().find(|(tag, _)| *tag == 7) {
        idl_shape(
            state,
            &[(1, 2, false), (2, 2, false), (3, 2, false), (4, 2, false)],
            &[1, 2, 3],
        )?;
        let state = proto_fields(state)?;
        let active = state.iter().any(|(tag, _)| *tag == 4);
        ensure!(
            !active || (previous.is_none() && fields.iter().any(|(tag, _)| *tag == 3)),
            "active B8 requires comparable inputs"
        );
        active
    } else {
        false
    };
    let fixed = |tag| -> Result<Option<[u8; 16]>> {
        facts
            .iter()
            .find(|(number, _)| *number == tag)
            .map(|(_, bytes)| Ok(bytes.as_slice().try_into()?))
            .transpose()
    };
    let anchor = ViewBindingAnchor {
        active_layout,
        policy_applied: match required_proto(&facts, 6)? {
            [0] => false,
            [1] => true,
            _ => bail!("invalid B8 policy marker"),
        },
        view_uuid: fixed(2)?,
        reset_operation_id: fixed(3)?,
    };
    ensure!(
        anchor.reset_operation_id.is_none() || anchor.view_uuid.is_some(),
        "B8 reset record lacks V identity"
    );
    Ok(anchor)
}

fn binding_descriptors(bytes: &[u8]) -> Result<Vec<Vec<u8>>> {
    idl_shape(
        bytes,
        &[
            (1, 0, false),
            (3, 2, true),
            (4, 2, true),
            (5, 2, true),
            (6, 2, false),
            (7, 2, false),
            (8, 2, false),
        ],
        &[1, 4, 6],
    )?;
    let fields = proto_fields(bytes)?;
    binding_view_anchor(bytes)?;
    fields
        .into_iter()
        .filter(|(n, _)| *n == 3)
        .map(|(_, occurrence)| {
            idl_shape(
                &occurrence,
                &[
                    (1, 0, false),
                    (2, 2, false),
                    (3, 2, true),
                    (4, 2, false),
                    (5, 2, false),
                    (6, 2, false),
                    (8, 2, false),
                    (9, 2, false),
                    (10, 2, false),
                    (11, 2, false),
                    (12, 2, false),
                    (13, 2, true),
                    (14, 2, false),
                    (15, 2, false),
                    (16, 2, false),
                    (17, 2, false),
                    (18, 2, false),
                    (19, 2, false),
                ],
                &[1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 14, 16, 17],
            )?;
            let occurrence_fields = proto_fields(&occurrence)?;
            for (tag, field) in &occurrence_fields {
                ensure!(
                    *tag < 15 || !field.is_empty(),
                    "B has empty endpoint evidence"
                );
            }
            let visibility = required_proto(&occurrence_fields, 16)?;
            idl_shape(visibility, &[(3, 0, false)], &[3])?;
            let visible = proto_fields(visibility)?;
            ensure!(
                matches!(visible.as_slice(), [(3, present)] if present == &[1]),
                "B8 visibility is missing its static publication-endpoint marker"
            );
            Selection::decode(required_proto(&occurrence_fields, 17)?)?;
            Ok(required_proto(&occurrence_fields, 8)?.to_vec())
        })
        .collect()
}

fn validate_mapping(bytes: &[u8], binding: &[u8]) -> Result<()> {
    idl_shape(bytes, &[(1, 0, false), (2, 2, true)], &[1, 2])?;
    let columns = proto_fields(bytes)?;
    ensure!(columns.first() == Some(&(1, vec![1])), "M is not format1");
    let outputs = proto_fields(binding)?
        .into_iter()
        .filter_map(|(n, bytes)| (n == 4).then_some(bytes))
        .collect::<Vec<_>>();
    ensure!(
        columns.len() == outputs.len() + 1,
        "M/B output count differs"
    );
    let mut storage_ids = BTreeSet::new();
    for (ordinal, ((_, column), output)) in columns[1..].iter().zip(outputs).enumerate() {
        idl_shape(
            column,
            &[
                (1, 0, false),
                (2, 2, false),
                (3, 2, false),
                (4, 2, false),
                (5, 2, false),
                (6, 2, false),
                (7, 2, false),
                (8, 0, false),
                (9, 0, false),
                (10, 2, false),
                (11, 0, false),
            ],
            &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11],
        )?;
        idl_shape(
            &output,
            &[(1, 0, false), (2, 2, false), (3, 2, false), (4, 2, true)],
            &[1, 2, 3],
        )?;
        let fields = proto_fields(column)?;
        let bound = proto_fields(&output)?;
        ensure!(
            scalar(&fields[0].1) == ordinal as u64
                && fields[0].1 == bound[0].1
                && !fields[2].1.is_empty()
                && fields[2].1 == bound[2].1,
            "M column disagrees with the B output"
        );
        ensure!(
            [1, 3, 4, 5, 6, 9]
                .into_iter()
                .all(|i| !fields[i].1.is_empty())
                && storage_ids.insert(fields[1].1.clone())
                && (1..=3).contains(&scalar(&fields[7].1))
                && scalar(&fields[8].1) <= 1
                && scalar(&fields[10].1) > 0,
            "M column has incomplete or invalid storage facts"
        );
    }
    Ok(())
}

pub(in crate::scenarios) fn binding_bounds(bytes: &[u8]) -> Result<Vec<usize>> {
    let descriptors = binding_descriptors(bytes)?;
    let mut out = Vec::new();
    for descriptor in &descriptors {
        idl_shape(
            descriptor,
            &[(1, 2, false), (2, 2, false), (3, 0, false), (4, 0, false)],
            &[1, 2, 3, 4],
        )?;
        let fields = proto_fields(descriptor)?;
        ensure!(
            fields.len() == 4 && fields.iter().map(|(n, _)| *n).eq(1..=4),
            "B descriptor fields are not exact"
        );
        let connector = std::str::from_utf8(&fields[0].1)?;
        let name = std::str::from_utf8(&fields[1].1)?;
        ensure!(
            !connector.is_empty() && !name.is_empty() && !fields[2].1.is_empty(),
            "invalid B format descriptor"
        );
        ensure!(
            connector.is_ascii()
                && name.is_ascii()
                && name.len() <= 128
                && (1..=u64::from(u16::MAX)).contains(&scalar(&fields[2].1)),
            "invalid B connector/format/version"
        );
        let n = usize::try_from(scalar(&fields[3].1))?;
        ensure!((1..=256).contains(&n), "invalid B maximum");
        out.push(n);
    }
    Ok(out)
}
#[cfg(test)]
mod tests;
