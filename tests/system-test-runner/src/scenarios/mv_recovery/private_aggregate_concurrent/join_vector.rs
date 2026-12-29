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
    fixture: &ManagedMvRestFixture,
    (b, b_forwarding): (&Actor<'_>, &FixtureControl),
    (a, a_forwarding): (&Actor<'_>, &FixtureControl),
) -> Result<()> {
    let rest = fixture.rest_uri();
    // The unchanged disjoint keys make both source windows small without
    // contributing any matches to the independently fixed 1/2/3 result.
    let left = qualified(LEFT);
    let right = qualified(RIGHT);
    let result = qualified(RESULT);
    let refresh = format!("REFRESH MATERIALIZED VIEW {result}");
    for sql in [
        "SET SESSION novarocks_enable_materialized_view_rewrite = false".to_owned(),
        format!(
            "CREATE TABLE {left} (k BIGINT, region VARCHAR, amount DECIMAL(20,0)) WITH (format_version=3)"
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
        // Compare C's pinned storage with a point read expanded at the current pair.
        format!(
            "CREATE MATERIALIZED VIEW {result} GRACE PERIOD INTERVAL '0' SECOND AS SELECT l.region, COUNT(*) AS n, SUM(l.amount) AS total FROM {left} l JOIN {right} r ON l.k = r.k GROUP BY l.region"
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
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
    let s8 = load_metadata(context, rest, "ns", &storage)?;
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
        PublicationFault::BeforeDispatchHoldForConcurrentShell.as_str(),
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
    // Both statements observe sources before inspecting T. Hold A's
    // state and C's result independently so each observes the original T5.
    let state_hold =
        a_forwarding.retain_mv_commit("ns", &state, RetainedMvCommit::AggregateState)?;
    let c_hold = b_forwarding.retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
    let old_publication =
        a.proxy
            .retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
    let a_refresh = a.start(RESULT, context);
    wait_for_retained_mv_commit(
        context,
        &a_refresh,
        &state_hold,
        "hold A's L1/R0 update before T5 changes",
    )?;
    peer.execute(format!("INSERT INTO {right} VALUES (2)"))?;
    let r1 = window_snapshot(&load_metadata(context, rest, "ns", RIGHT)?)?;
    ensure!(r1 != s0.right);
    ensure!(hold_right.release()?);
    wait_for_retained_mv_commit(context, &c, &c_hold, "hold C's L0/R1 result based on T5")?;
    ensure!(load_metadata(context, rest, "ns", &state)? == old_t);
    let a_state = state_hold.finish()?;
    wait_for_retained_mv_commit(
        context,
        &a_refresh,
        &old_publication,
        "advance T to T6 while C's T5 publication waits",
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
    let (_, a_commit) = one_commit(&a_held, &storage, RetainedMvCommit::Publication)?;
    let a_p = a_commit
        .aggregate_publication
        .as_ref()
        .context("A has no original private publication")?;
    let computation = state_evidence(&leading, t6, &bound)?;
    ensure!(
        a_p.state_snapshot == t6
            && a_p.view_version_id == computation.view_version_id
            && a_p.ordered_inputs_sha256 == endpoint_digest(a_to, [left_uuid, right_uuid])?
    );

    let c_receipt = c_hold.finish()?;
    c.recv_timeout(context.remaining("join C before B reuses its local MV execution authority")?)??;
    let c_trace = b.trace(c_offset)?;
    let c_result = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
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
    let (c_req_id, c_commit) = one_commit(&c_trace, &storage, RetainedMvCommit::Publication)?;
    let c_p = c_commit
        .aggregate_publication
        .as_ref()
        .context("C has no original private publication")?;
    let c_summary = summary(&c_result, c_s)?;
    let c_frame = c_summary[RECORD].as_str().context("C's S has no P")?;
    let c_published = record(c_frame)?;
    let c_refresh = RefreshState::from_summary(c_summary)?.context("C's S has no refresh-state")?;
    let c_expected = endpoint_digest(c_to, [left_uuid, right_uuid])?;
    ensure!(
        response(&c_trace, c_req_id)? == 200
            && c_p.state_snapshot == t5
            && c_p.view_version_id == c_refresh.view_version_id
            && c_p.refresh_start_timestamp_ms == c_refresh.refresh_start_timestamp_ms
            && c_p.publication_id == compact_publication(&c_published.payload, true)?.id
            && c_commit.snapshot_record_sha256.get(RECORD) == Some(&hex_digest(c_frame))
            && c_p.ordered_inputs_sha256 == c_expected
            && ordered_source_states_sha256(&c_refresh.source_states)? == c_expected
    );
    let current = SourcePair {
        left: l1,
        right: r1,
    };
    let storage_reader = StorageRowOracle::new(fixture);
    let exact_storage = CapturedStorage::capture(context, rest, RESULT)?;
    ensure!(exact_storage.name == storage, "the JOIN view changed its S");
    exact_storage.assert_aggregate_rows(
        context,
        &storage_reader,
        &c_result,
        "n",
        &[("east", 1, 10)],
        "join-mixed-publication",
    )?;
    let read_offset = b.proxy.request_observations()?.len();
    let frozen = source_bag(context, primary, c_to)?;
    ensure!(
        frozen.rows == expected_bag((1, 10)),
        "C's frozen JOIN source vector did not produce its stored bag"
    );
    verify_bag(context, primary, current, (3, 60))?;
    require_read_only_catalog_requests(b.proxy, read_offset)?;

    let actual_late_a = old_publication.finish()?;
    ensure!(actual_late_a.summary().contains("downstream-conflict"));
    let a_terminal = terminal_failure(context, &a_refresh, "join A's rejected S request")?;
    let a_trace = a.trace(a_offset)?;
    let b_offset = b.offset()?;
    let terminal = primary.execute(&refresh)?;
    let b_trace = b.trace(b_offset)?;
    let latest = load_metadata(context, rest, "ns", &state)?;
    let t7 = window_snapshot(&latest)?;
    let final_result = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let final_s = window_snapshot(&final_result)?;
    let expected = current;
    let (p_t, p_inputs, final_bound) = publication_inputs(&final_result, final_s)?;
    require_source_ids(&final_bound, [LEFT, RIGHT], [left_uuid, right_uuid])?;
    ensure!(
        verify_result_topology(&final_result, c_s, final_s, ResultPublicationShape::Full)?
            .is_some()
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
    let (_, b_s) = one_commit(&b_trace, &storage, RetainedMvCommit::Publication)?;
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
            "c_exact_storage_bag": [["east", "1", "10"]], "public_while_c_is_current": [["east", "3", "60"]],
            "b_from": a_to, "b_to": expected, "b_bag": [["east", "3", "60"]],
            "c_before_right": c_before_right, "a": a_trace, "c": c_trace, "b": b_trace,
            "a_state": a_state.trace(), "c_publication": c_receipt.trace(),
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
    let oracle = source_bag(context, session, source)?;
    ensure!(
        actual.rows == oracle.rows && actual.rows == expected_bag(expected),
        "the complete bag disagrees with the exact JOIN oracle: {:?}",
        actual.rows
    );
    Ok(())
}

fn source_bag(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    source: SourcePair,
) -> Result<StatementResult> {
    query(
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
    )
}

fn expected_bag((count, total): (i64, i64)) -> [Vec<TrinoValue>; 1] {
    [vec![
        TrinoValue::Text("east".into()),
        TrinoValue::Integer(count),
        TrinoValue::Text(total.to_string()),
    ]]
}

#[derive(Debug, Eq, PartialEq)]
pub(in crate::scenarios::mv_recovery) struct BoundOccurrence {
    ordinal: Vec<u8>,
    name: String,
    catalog: String,
    object: Vec<u8>,
}

pub(in crate::scenarios::mv_recovery) fn publication_inputs(
    metadata: &Value,
    id: i64,
) -> Result<(i64, SourcePair, [BoundOccurrence; 2])> {
    use crate::scenarios::mv_uea7_documents::wire::{Version, iceberg_object_fact_value};

    let summary = summary(metadata, id)?;
    let p = record(summary[RECORD].as_str().context("missing P")?)?;
    let binding = p.binding.context("aggregate publication lacks a binding")?;
    let version: Version = serde_json::from_str(
        metadata["properties"][format!("novarocks.doc.v2.rev.{binding}")]
            .as_str()
            .context("missing durable B")?,
    )?;
    ensure!(version.id == binding && version.identity()? == binding && version.format.version == 7);
    let body = version.bytes()?;
    let anchor = crate::scenarios::mv_uea7_documents::wire::binding_view_anchor(&body)?;
    ensure!(anchor.active_layout, "join B has no active T layout");
    let bound = proto_fields(&body)?
        .into_iter()
        .filter(|(tag, _)| *tag == 3)
        .map(|(_, occurrence)| {
            let fields = proto_fields(&occurrence)?;
            Ok(BoundOccurrence {
                ordinal: field(&fields, 1)?.to_vec(),
                name: String::from_utf8(field(&fields, 4)?.to_vec())?,
                catalog: String::from_utf8(field(&fields, 2)?.to_vec())?,
                object: field(&fields, 6)?.to_vec(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let [l, r] = bound.try_into().map_err(|_: Vec<BoundOccurrence>| {
        anyhow::anyhow!("B does not have exactly two source occurrences")
    })?;
    let compact = compact_publication(&p.payload, anchor.active_layout)?;
    let standard =
        RefreshState::from_summary(summary)?.context("S has no standard refresh-state")?;
    let endpoint = |source: &BoundOccurrence| -> Result<i64> {
        let uuid = std::str::from_utf8(iceberg_object_fact_value(&source.object)?)?;
        standard
            .table_snapshot(&source.catalog, uuid, Some("main"))?
            .context("refresh-state has no source snapshot for B occurrence")
    };
    Ok((
        compact.state_snapshot.context("aggregate P lacks T")?,
        SourcePair {
            left: endpoint(&l)?,
            right: endpoint(&r)?,
        },
        [l, r],
    ))
}

pub(in crate::scenarios::mv_recovery) fn require_source_ids(
    bound: &[BoundOccurrence; 2],
    names: [&str; 2],
    uuids: [&str; 2],
) -> Result<()> {
    use crate::scenarios::mv_uea7_documents::wire::{
        canonical_occurrence_id, iceberg_object_fact_value,
    };
    for (ordinal, ((occurrence, name), uuid)) in bound.iter().zip(names).zip(uuids).enumerate() {
        ensure!(
            occurrence.name == name
                && canonical_occurrence_id(&occurrence.ordinal)? == u32::try_from(ordinal)?
                && iceberg_object_fact_value(&occurrence.object)? == uuid.as_bytes(),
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
    let window = state_evidence(metadata, id, bound)?;
    ensure!(
        window.update == 1,
        "JOIN race did not select signed incremental T"
    );
    Ok((
        source_endpoints(
            window
                .from
                .as_deref()
                .context("missing exact T From vector")?,
        )?,
        source_endpoints(&window.to)?,
    ))
}

pub(in crate::scenarios::mv_recovery) fn initial_state_inputs(
    metadata: &Value,
    id: i64,
    bound: &[BoundOccurrence; 2],
) -> Result<SourcePair> {
    let window = state_evidence(metadata, id, bound)?;
    ensure!(
        window.update == 2 && window.from.is_none(),
        "initial T must prove Complete and have no prior source vector"
    );
    source_endpoints(&window.to)
}

fn state_evidence(
    metadata: &Value,
    id: i64,
    bound: &[BoundOccurrence; 2],
) -> Result<crate::scenarios::mv_uea7_documents::wire::AggregateStateEvidence> {
    use crate::scenarios::mv_uea7_documents::wire::{
        AGGREGATE_STATE_RECORD, aggregate_state_evidence, canonical_occurrence_id,
        iceberg_object_fact_value,
    };
    fn coordinate(occurrence: &BoundOccurrence) -> Result<(u32, &[u8])> {
        Ok((
            canonical_occurrence_id(&occurrence.ordinal)?,
            iceberg_object_fact_value(&occurrence.object)?,
        ))
    }
    aggregate_state_evidence(
        summary(metadata, id)?[AGGREGATE_STATE_RECORD]
            .as_str()
            .context("missing T state record")?,
        &[coordinate(&bound[0])?, coordinate(&bound[1])?],
    )
}

fn source_endpoints(snapshots: &[i64]) -> Result<SourcePair> {
    let [left, right] = snapshots else {
        bail!("T does not preserve both original source snapshots");
    };
    Ok(SourcePair {
        left: *left,
        right: *right,
    })
}

fn field(fields: &[(u64, Vec<u8>)], tag: u64) -> Result<&[u8]> {
    fields
        .iter()
        .find_map(|(actual, value)| (*actual == tag).then_some(value.as_slice()))
        .with_context(|| format!("missing required aggregate document field {tag}"))
}

fn endpoint_digest(pair: SourcePair, [left_uuid, right_uuid]: [&str; 2]) -> Result<String> {
    let sources = [
        (LEFT, left_uuid, pair.left),
        (RIGHT, right_uuid, pair.right),
    ]
    .map(|(name, uuid, snapshot)| SourceState::Table {
        catalog: CATALOG.into(),
        namespace: vec!["ns".into()],
        name: name.into(),
        uuid: uuid.into(),
        snapshot_id: Some(snapshot),
        reference: Some("main".into()),
    });
    ordered_source_states_sha256(&sources)
}
