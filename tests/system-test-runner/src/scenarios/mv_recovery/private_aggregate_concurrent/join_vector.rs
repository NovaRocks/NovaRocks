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

const LEFT: &str = "aggregate_race_join_l";
const RIGHT: &str = "aggregate_race_join_r";
const RESULT: &str = "aggregate_race_join_mv";

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub(in crate::scenarios::mv_recovery) struct SourcePair {
    pub(in crate::scenarios::mv_recovery) left: i64,
    pub(in crate::scenarios::mv_recovery) right: i64,
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    primary: &mut SqlSession,
    peer: &mut SqlSession,
    rest: &str,
    b: &Actor<'_>,
    a: &Actor<'_>,
) -> Result<()> {
    // The unchanged disjoint keys make both source windows small without
    // contributing any matches to the independently fixed 1/2/3 result.
    let left = qualified(LEFT);
    let right = qualified(RIGHT);
    let result = qualified(RESULT);
    let refresh = format!("REFRESH MATERIALIZED VIEW {result}");
    for sql in [
        "SET SESSION enable_materialized_view_rewrite = false".to_owned(),
        format!(
            "CREATE TABLE {left} (k BIGINT, region VARCHAR, amount BIGINT) WITH (format_version=3)"
        ),
        format!("CREATE TABLE {right} (k BIGINT) WITH (format_version=3)"),
        format!(
            "INSERT INTO {left} SELECT -id, 'disjoint-left', mod(id, 8191) FROM TABLE(sequence(1, {COLD_ROWS})) AS cold(id)"
        ),
        format!(
            "INSERT INTO {right} SELECT 2000000 + id FROM TABLE(sequence(1, {COLD_ROWS})) AS cold(id)"
        ),
        format!("INSERT INTO {left} VALUES (1, 'east', 10)"),
        format!("INSERT INTO {right} VALUES (1), (3)"),
        format!(
            "CREATE MATERIALIZED VIEW {result} AS SELECT l.region, COUNT(*) AS n, SUM(l.amount) AS total FROM {left} l JOIN {right} r ON l.k = r.k GROUP BY l.region"
        ),
        refresh.clone(),
    ] {
        execute(
            context,
            primary,
            "prepare the two-source aggregate race",
            &sql,
        )?;
    }
    let s8 = load_metadata(context, rest, "ns", RESULT)?;
    let original_s = window_snapshot(&s8)?;
    let (state, state_uuid) = state_binding(&s8)?;
    let old_t = load_metadata(context, rest, "ns", &state)?;
    let t5 = window_snapshot(&old_t)?;
    let left0 = load_metadata(context, rest, "ns", LEFT)?;
    let right0 = load_metadata(context, rest, "ns", RIGHT)?;
    let s0 = SourcePair {
        left: window_snapshot(&left0)?,
        right: window_snapshot(&right0)?,
    };
    let (original_t, original_inputs, bound) = publication_inputs(&s8, original_s)?;
    ensure!(original_t == t5 && original_inputs == s0);
    let left_uuid = left0["table-uuid"]
        .as_str()
        .context("L has no table UUID")?;
    let right_uuid = right0["table-uuid"]
        .as_str()
        .context("R has no table UUID")?;
    require_source_ids(&bound, [LEFT, RIGHT], [left_uuid, right_uuid])?;
    verify_bag(context, primary, s0, (1, 10))?;

    let c_offset = b.offset()?;
    let c;
    let mut hold_right = b.proxy.arm_next_for_table(
        PublicationAction::TableLoad.as_str(),
        PublicationFault::BeforeRequirementCheckHoldForConcurrentShell.as_str(),
        "ns",
        RIGHT,
    )?;
    c = b.start(RESULT, context);
    wait_for_right_load(context, &c, &hold_right)?;
    let c_before_right = b.trace(c_offset)?;
    let left_load = exact_load(&c_before_right, LEFT)?;
    let right_load = exact_load(&c_before_right, RIGHT)?;
    ensure!(
        left_load < right_load
            && response(&c_before_right, left_load)? == 200
            && !c_before_right
                .catalog
                .iter()
                .any(|event| event.request_id == right_load
                    && matches!(event.event, CatalogRequestEvent::Forwarded)),
        "C did not complete the independent L observation before stopping the original R load"
    );
    ensure!(window_snapshot(&load_metadata(context, rest, "ns", &state)?)? == t5);

    peer.execute(format!(
        "INSERT INTO {left} VALUES (2, 'east', 20), (3, 'east', 30)"
    ))?;
    let l1 = window_snapshot(&load_metadata(context, rest, "ns", LEFT)?)?;
    ensure!(l1 != s0.left);
    let a_offset = a.offset()?;
    let a_refresh;
    let old_publication = a
        .proxy
        .retain_mv_commit("ns", RESULT, RetainedMvCommit::Publication)?;
    a_refresh = a.start(RESULT, context);
    wait_for_retained_mv_commit(
        context,
        &a_refresh,
        &old_publication,
        "let A freeze L1/R0 and advance T while C's R request waits",
    )?;
    let leading = load_metadata(context, rest, "ns", &state)?;
    let t6 = window_snapshot(&leading)?;
    let a_to = SourcePair {
        left: l1,
        right: s0.right,
    };
    ensure!(snapshot_parent(&leading, t6)? == t5 && leading["table-uuid"] == old_t["table-uuid"]);
    let a_update = state_inputs(&leading, t6, &bound)?;
    ensure!(a_update == (s0, a_to));
    let a_held = a.trace(a_offset)?;
    let (_, a_commit) = one_commit(&a_held, RESULT, RetainedMvCommit::Publication)?;
    let a_p = a_commit
        .aggregate_publication
        .as_ref()
        .context("A has no original private publication")?;
    ensure!(a_p.state_snapshot == t6 && a_p.ordered_inputs_sha256 == endpoint_digest(a_to));

    peer.execute(format!("INSERT INTO {right} VALUES (2)"))?;
    let r1 = window_snapshot(&load_metadata(context, rest, "ns", RIGHT)?)?;
    ensure!(r1 != s0.right);
    ensure!(hold_right.release()?);
    c.recv_timeout(context.remaining("join C before B reuses its local MV execution authority")?)??;
    let c_trace = b.trace(c_offset)?;
    let c_result = load_metadata(context, rest, "ns", RESULT)?;
    let c_s = window_snapshot(&c_result)?;
    let c_to = SourcePair {
        left: s0.left,
        right: r1,
    };
    let (c_t, c_inputs, c_bound) = publication_inputs(&c_result, c_s)?;
    require_source_ids(&c_bound, [LEFT, RIGHT], [left_uuid, right_uuid])?;
    ensure!(c_inputs == c_to && c_t == t5 && snapshot_parent(&c_result, c_s)? == original_s);
    ensure!(count_commits(&c_trace, &state, RetainedMvCommit::AggregateState) == 0);
    ensure!(load_metadata(context, rest, "ns", &state)? == leading);
    let (c_req_id, c_commit) = one_commit(&c_trace, RESULT, RetainedMvCommit::Publication)?;
    ensure!(
        response(&c_trace, c_req_id)? == 200
            && c_commit.aggregate_publication.as_ref().is_some_and(
                |p| p.state_snapshot == t5 && p.ordered_inputs_sha256 == endpoint_digest(c_to)
            )
    );
    verify_bag(context, primary, c_to, (1, 10))?;

    let actual_late_a = old_publication.finish()?;
    ensure!(actual_late_a.summary().contains("downstream-conflict"));
    let a_terminal = terminal_failure(context, &a_refresh, "join A's rejected S request")?;
    let a_trace = a.trace(a_offset)?;
    let b_offset = b.offset()?;
    let terminal = primary.execute(&refresh)?;
    let b_trace = b.trace(b_offset)?;
    let latest = load_metadata(context, rest, "ns", &state)?;
    let t7 = window_snapshot(&latest)?;
    let final_result = load_metadata(context, rest, "ns", RESULT)?;
    let final_s = window_snapshot(&final_result)?;
    let expected = SourcePair {
        left: l1,
        right: r1,
    };
    let (p_t, p_inputs, final_bound) = publication_inputs(&final_result, final_s)?;
    require_source_ids(&final_bound, [LEFT, RIGHT], [left_uuid, right_uuid])?;
    ensure!(
        snapshot_parent(&final_result, final_s)? == c_s
            && snapshot_parent(&latest, t7)? == t6
            && p_t == t7
            && p_inputs == expected
            && state_inputs(&latest, t7, &final_bound)? == (a_to, expected),
        "B did not use the entire T6 vector as From"
    );
    let (_, b_t) = one_commit(&b_trace, &state, RetainedMvCommit::AggregateState)?;
    ensure!(
        b_t.aggregate_state_update == Some(AggregateStateUpdate::Incremental)
            && b_t.expected_table_uuid.as_deref() == Some(state_uuid.as_str())
            && b_t.expected_main_snapshot == Some(t6)
            && b_t.new_main_snapshot == Some(t7)
    );
    let (_, b_s) = one_commit(&b_trace, RESULT, RetainedMvCommit::Publication)?;
    ensure!(
        b_s.expected_main_snapshot == Some(c_s)
            && b_s.new_main_snapshot == Some(final_s)
            && b_s.snapshot_record_sha256.get(RECORD)
                == Some(&hex_digest(
                    summary(&final_result, final_s)?[RECORD]
                        .as_str()
                        .context("B's actual S lacks P")?
                ))
    );
    verify_bag(context, primary, expected, (3, 60))?;
    write_json(
        context,
        "aggregate-join-vector",
        &json!({
            "state_uuid": state_uuid, "t5": t5, "t6": t6, "t7": t7,
            "s8": original_s, "c_s": c_s, "b_s": final_s,
            "initial_inputs": s0, "a_to": a_to, "c_to": c_to,
            "b_from": a_to, "b_to": expected, "b_bag": [["east", "3", "60"]],
            "c_before_right": c_before_right, "a": a_trace, "c": c_trace, "b": b_trace,
            "late_a": actual_late_a.trace(), "a_terminal": a_terminal,
            "b_terminal": {"query_id": terminal.query_id, "pages": terminal.pages, "update_count": terminal.update_count},
        }),
    )?;
    execute(
        context,
        primary,
        "remove the JOIN aggregate and its owned T",
        &format!("DROP MATERIALIZED VIEW {result}"),
    )?;
    ensure!(load_metadata(context, rest, "ns", &state).is_err());
    for source in [left, right] {
        execute(
            context,
            primary,
            "remove an independent JOIN fixture source",
            &format!("DROP TABLE {source}"),
        )?;
    }
    Ok(())
}

fn exact_load(trace: &Trace, table: &str) -> Result<u64> {
    let suffix = format!("/tables/{table}");
    trace
        .catalog
        .iter()
        .find_map(|event| match &event.event {
            CatalogRequestEvent::Received {
                method,
                path,
                action: Some(PublicationAction::TableLoad),
                ..
            } if method == "GET" && path.ends_with(&suffix) => Some(event.request_id),
            _ => None,
        })
        .with_context(|| format!("C never requested exact source {table}"))
}

fn wait_for_right_load(
    context: &mut ScenarioContext,
    c: &JoinedSqlResult,
    hold: &FixtureFaultGuard,
) -> Result<()> {
    context.action("stop C at its original right source lookup");
    loop {
        if c.observe_required_marker(|| {
            Ok(hold.trace().as_array().is_some_and(|events| {
                events
                    .iter()
                    .any(|event| event["event"] == "before-requirement-check-hold")
            }))
        })? {
            return Ok(());
        }
        context.remaining("wait for C's exact right scan binding")?;
        thread::sleep(POLL_INTERVAL);
    }
}

fn verify_bag(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    source: SourcePair,
    expected: (i64, i64),
) -> Result<()> {
    let actual = query(
        context,
        session,
        &format!(
            "SELECT region, n, total FROM {} ORDER BY region",
            qualified(RESULT)
        ),
        "capture the complete visible JOIN aggregate bag",
    )?;
    let oracle = query(
        context,
        session,
        &format!(
            "SELECT l.region, COUNT(*) AS n, SUM(l.amount) AS total FROM {} FOR VERSION AS OF {} l JOIN {} FOR VERSION AS OF {} r ON l.k = r.k GROUP BY l.region ORDER BY l.region",
            qualified(LEFT),
            source.left,
            qualified(RIGHT),
            source.right
        ),
        "read the independent definition at both recorded source endpoints",
    )?;
    ensure!(
        actual.rows == oracle.rows
            && actual.rows
                == [vec![
                    TrinoValue::Text("east".into()),
                    TrinoValue::Integer(expected.0),
                    TrinoValue::Integer(expected.1)
                ]],
        "the complete bag disagrees with the exact JOIN oracle: {:?}",
        actual.rows
    );
    Ok(())
}

#[derive(Debug, Eq, PartialEq)]
pub(in crate::scenarios::mv_recovery) struct BoundOccurrence {
    ordinal: Vec<u8>,
    name: String,
    object: Vec<u8>,
}

pub(in crate::scenarios::mv_recovery) fn publication_inputs(
    metadata: &Value,
    id: i64,
) -> Result<(i64, SourcePair, [BoundOccurrence; 2])> {
    use crate::scenarios::mv_uea7_documents::wire::Version;
    let p = record(
        summary(metadata, id)?[RECORD]
            .as_str()
            .context("missing P")?,
    )?;
    let binding = p.binding.context("aggregate publication lacks a binding")?;
    let version: Version = serde_json::from_str(
        metadata["properties"][format!("novarocks.doc.v2.rev.{binding}")]
            .as_str()
            .context("missing durable B")?,
    )?;
    ensure!(version.id == binding && version.identity()? == binding && version.format.version == 3);
    let bound = proto_fields(&version.bytes()?)?
        .into_iter()
        .filter(|(tag, _)| *tag == 3)
        .map(|(_, occurrence)| {
            let fields = proto_fields(&occurrence)?;
            Ok(BoundOccurrence {
                ordinal: field(&fields, 1)?.to_vec(),
                name: String::from_utf8(field(&fields, 4)?.to_vec())?,
                object: field(&fields, 6)?.to_vec(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let [l, r] = bound.try_into().map_err(|_: Vec<BoundOccurrence>| {
        anyhow::anyhow!("B does not have exactly two source occurrences")
    })?;
    let bytes = p.payload.as_slice();
    ensure!(
        bytes.len() >= 36 && bytes[0] == 2 && bytes[33] <= 1,
        "invalid private publication header"
    );
    let at = if bytes[33] == 1 { 42 } else { 34 };
    let vector = bytes.get(at..).context("truncated private publication")?;
    ensure!(
        vector.len() == 24 && vector[..5] == [0, 2, 0, 9, 1] && vector[13..16] == [0, 9, 1],
        "P did not retain two complete Iceberg endpoints"
    );
    Ok((
        i64::from_be_bytes(bytes[1..9].try_into()?),
        SourcePair {
            left: i64::from_be_bytes(vector[5..13].try_into()?),
            right: i64::from_be_bytes(vector[16..24].try_into()?),
        },
        [l, r],
    ))
}

pub(in crate::scenarios::mv_recovery) fn require_source_ids(
    bound: &[BoundOccurrence; 2],
    names: [&str; 2],
    uuids: [&str; 2],
) -> Result<()> {
    let mut canonical = b"NRMVFCT1".to_vec();
    for part in ["iceberg", "connector-table-object-id"] {
        canonical.extend_from_slice(&u16::try_from(part.len())?.to_be_bytes());
        canonical.extend_from_slice(part.as_bytes());
    }
    canonical.extend_from_slice(&1u16.to_be_bytes());
    canonical.extend_from_slice(&36u16.to_be_bytes());
    for ((occurrence, name), uuid) in bound.iter().zip(names).zip(uuids) {
        ensure!(
            occurrence.name == name
                && occurrence.object.strip_prefix(canonical.as_slice()) == Some(uuid.as_bytes()),
            "the published vector does not preserve the exact ordered L and R objects"
        );
    }
    Ok(())
}

pub(in crate::scenarios::mv_recovery) fn state_inputs(
    metadata: &Value,
    id: i64,
    bound: &[BoundOccurrence; 2],
) -> Result<(SourcePair, SourcePair)> {
    let state = record(
        summary(metadata, id)?[STATE_RECORD]
            .as_str()
            .context("missing T state record")?,
    )?;
    let fields = proto_fields(&state.payload)?;
    ensure!(
        field(&fields, 4)? == [1],
        "native JOIN race did not select signed incremental T"
    );
    Ok((
        endpoint_vector(field(&fields, 7)?, bound)?,
        endpoint_vector(field(&fields, 8)?, bound)?,
    ))
}

pub(in crate::scenarios::mv_recovery) fn initial_state_inputs(
    metadata: &Value,
    id: i64,
    bound: &[BoundOccurrence; 2],
) -> Result<SourcePair> {
    let state = record(
        summary(metadata, id)?[STATE_RECORD]
            .as_str()
            .context("missing initial T state record")?,
    )?;
    let fields = proto_fields(&state.payload)?;
    ensure!(
        fields.iter().all(|(tag, _)| *tag != 7),
        "initial T must not claim a prior source vector"
    );
    endpoint_vector(field(&fields, 8)?, bound)
}

fn endpoint_vector(value: &[u8], bound: &[BoundOccurrence; 2]) -> Result<SourcePair> {
    let occurrences = proto_fields(value)?;
    let [(1, l), (1, r)] = occurrences.as_slice() else {
        bail!("T source vector is missing a bound occurrence")
    };
    let endpoint = |raw: &[u8], binding: &BoundOccurrence| {
        let fields = proto_fields(raw)?;
        ensure!(
            field(&fields, 1)? == binding.ordinal.as_slice()
                && field(&fields, 2)? == binding.object.as_slice(),
            "T source coordinate changed the bound occurrence"
        );
        let native = field(&fields, 3)?;
        ensure!(
            native.len() == 9 && native[0] == 1,
            "T did not carry the exact Iceberg snapshot codec"
        );
        Ok::<_, anyhow::Error>(i64::from_be_bytes(native[1..].try_into()?))
    };
    Ok(SourcePair {
        left: endpoint(l, &bound[0])?,
        right: endpoint(r, &bound[1])?,
    })
}

fn field(fields: &[(u64, Vec<u8>)], tag: u64) -> Result<&[u8]> {
    fields
        .iter()
        .find_map(|(actual, value)| (*actual == tag).then_some(value.as_slice()))
        .with_context(|| format!("missing required aggregate document field {tag}"))
}

fn endpoint_digest(pair: SourcePair) -> String {
    let mut bytes = vec![0, 2];
    for id in [pair.left, pair.right] {
        bytes.extend_from_slice(&[0, 9, 1]);
        bytes.extend_from_slice(&id.to_be_bytes());
    }
    format!("{:x}", Sha256::digest(bytes))
}
