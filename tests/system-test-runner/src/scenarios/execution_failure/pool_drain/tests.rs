// SPDX-License-Identifier: Apache-2.0
use super::*;

fn example() -> History {
    let stream = json!({"receiver_open":{"sender_count":2,"window_bytes":budget::WINDOW,
        "granted_before":0,"queued_before":0},"token":"abc","execution_id":"1:2:1","source":"c","destination":"a",
        "source_task_key":"src","destination_task_key":"dst","sender_ordinal":"0",
        "destination_stage":"1","destination_task":"1","node_id":"0","head_sequence":"1","head_offset":"0","head_bytes":"12"});
    let park = json!({"event":"growth_park","process":"a","query_high":"1","query_low":"4",
        "attempt":"1","stage":"3","task":"3","operator":"2","growth_id":"7","at_ns":"10",
        "parks":"1","step_growth":"8","task_restricted":"true","registration_q":"101","registration_e":"100","remaining_bytes":"8"});
    let mut grant = stream.clone();
    grant["event"] = json!(EXCHANGE_CREDIT_ADVANCED);
    grant["previous_credit_end_offset"] = json!("0");
    grant["credit_end_offset"] = json!("12");
    grant["at_ns"] = json!("12");
    grant["granted_before"] = json!(3);
    grant["queued_before"] = json!(4);
    grant["selected_occupancy"] = json!(7);
    grant["window_bytes"] = json!(budget::WINDOW);
    let mut applied = stream.clone();
    applied["event"] = json!(EXCHANGE_UNIT_APPLIED);
    applied["wire_bytes"] = json!("12");
    applied["sequence"] = json!(1);
    applied["start_offset"] = json!(0);
    applied["at_ns"] = json!("14");
    let publish = json!({"marker":ROOT_QUEUE_PROGRESS,"event":"published","execution_id":"1:2:1",
        "backend":"a","stage":"1","task":"1","sequence":"2","accepted_consumed":"0","at_ns":"16"});
    let mut ack = publish.clone();
    ack["event"] = json!("fetch_ack");
    ack["accepted_consumed"] = json!("1");
    ack["sequence"] = json!("1");
    ack["at_ns"] = json!("18");
    let mut end = park.clone();
    end["event"] = json!("growth_allowed");
    end["at_ns"] = json!("20");
    let advanced = json!({"marker":novarocks_observation_markers::TASK_MEMORY_HOLD,"token":"abc","execution_id":"1:2:1","process":"a",
      "stage":"1","task":"1","operator":"2","point":"AcceptedRoot(1)","at_ns":"11","phase":"advanced","q":"101","e":"100","bytes":2*UNIT_BYTES,"restricted":"true"});
    let mut published = advanced.clone();
    published["phase"] = json!("published");
    published["sequence"] = json!("2");
    published["at_ns"] = json!("16");
    let reserved = json!({"marker":novarocks_observation_markers::TASK_MEMORY_HOLD,"token":"holder","execution_id":"1:3:1","process":"a","bytes":8*UNIT_BYTES,"query_growth":8*UNIT_BYTES,"e":12*UNIT_BYTES,"at_ns":9,"phase":"reserved"});
    let mut withdrawal = reserved.clone();
    withdrawal["at_ns"] = json!(19);
    withdrawal["phase"] = json!("withdrawing");
    withdrawal["q"] = json!(13 * UNIT_BYTES);
    let mut released = withdrawal.clone();
    released["phase"] = json!("released");
    released["q"] = json!(5 * UNIT_BYTES);
    released["at_ns"] = json!(21);
    History {
        clients: vec![
            json!({"terminal":{"execution_id":"1:2:1"}}),
            json!({"token":"holder","terminal":{"execution_id":"1:3:1"}}),
            json!({"id":[1,4]}),
        ],
        cycles: vec![json!({"process":"a"})],
        samples: vec![],
        decisions: vec![],
        conclusions: vec![],
        timeline: vec![
            json!({"event":"dispatch","stream":stream}),
            json!({"event":"paused","rows":1}),
            json!({"event":"resume","observed":1,"park":park}),
        ],
        events: vec![
            park, grant, applied, publish, ack, end, advanced, published, reserved, withdrawal,
            released,
        ],
    }
}

#[test]
fn preflight_covers_every_competing_branch_at_the_first_unit_boundary() {
    let mut open = json!({"sender_count":3,"window_bytes":budget::WINDOW,"granted_before":0,"queued_before":0});
    check_window(&open, budget::WINDOW / 3).unwrap();
    open["queued_before"] = json!(1);
    assert!(check_window(&open, budget::WINDOW / 3).is_err());
    open["sender_count"] = json!(4);
    assert!(check_window(&open, 1).is_err());
}

#[test]
fn a_large_window_cannot_hide_excess_competition_at_selection() {
    let mut h = example();
    let grant = &mut h.events[1];
    grant["selected_occupancy"] = json!(budget::WINDOW / 3);
    // The consumer released most of this space before the grant committed.
    verify(&h).unwrap();
    h.events[1]["selected_occupancy"] = json!(budget::WINDOW / 3 + 1);
    assert!(verify(&h).is_err());
    h.events[1]["selected_occupancy"] = json!(7);
    h.events[1]["window_bytes"] = json!(budget::WINDOW + 1);
    assert!(verify(&h).is_err());
}

#[test]
fn drain_arms_only_the_remote_branch_of_the_main_read() {
    let specs = Probe::Drain.statements();
    assert_eq!(specs[0].faults, [(SOURCE, HOLD)]);
    assert_eq!(specs.iter().filter(|s| !s.faults.is_empty()).count(), 2);
    let mixed = Probe::Drain
        .loads()
        .iter()
        .take(2)
        .map(Load::statements)
        .sum::<usize>();
    assert_eq!(specs[mixed].faults, [(SOURCE, HOLD)]);
    assert_eq!(specs[0].sql, specs[mixed].sql);
    let dispatch =
        json!({"source":"c","source_stage":"2","source_task":"6","execution_id":"1:2:1"});
    let log = format!(
        "{TASK_PREPARED_DOP} execution_id=1:2:1 stage=2 task=6 backend=c task_key=1:f000000000000001"
    );
    assert_eq!(
        task_key(&log, &dispatch, "source").unwrap(),
        "00000000-0000-0001-f000-000000000001"
    );
    assert!(task_key(&log.replace("backend=c", "backend=b"), &dispatch, "source").is_err());
}

#[test]
fn a_full_pool_does_not_prove_the_three_original_reservations_or_recovery() {
    let ids = [2, 3, 4].map(|low| QueryId::new(1, low));
    let u = UNIT_BYTES;
    let mut node = json!({"balances":[[1,3,8*u],[1,4,3*u],[1,2,2*u]],"accounted":13*u});
    check_balances(&node, &ids).unwrap();
    for bytes in [7 * u, 9 * u] {
        node["balances"][0][2] = json!(bytes);
        check_balances(&node, &ids).unwrap();
    }
    for bytes in [7 * u - 1, 9 * u + 1] {
        node["balances"][0][2] = json!(bytes);
        assert!(check_balances(&node, &ids).is_err());
    }
    node["balances"][0][2] = json!(8 * u);
    node["accounted"] = json!(14 * u + 1);
    assert!(check_balances(&node, &ids).is_err());
    node["accounted"] = json!(13 * u);
    node["balances"][0][0] = json!(2);
    assert!(check_balances(&node, &ids).is_err());

    for (index, key, value) in [
        (9, "q", 12 * u - 1),
        (10, "q", 6 * u + 1),
        (10, "e", 6 * u),
        (10, "at_ns", 18),
    ] {
        let mut h = example();
        h.events[index][key] = json!(value);
        assert!(verify(&h).is_err(), "{index} {key}");
    }
}

#[test]
fn drain_uses_only_the_live_original_registration() {
    let mut h = example();
    verify(&h).unwrap();
    let mut again = h.events[0].clone();
    again["parks"] = json!("2");
    again["at_ns"] = json!("11");
    h.events.insert(1, again);
    h.timeline[2]["observed"] = json!(2);
    verify(&h).unwrap();
    // Rows added to an unread tail are new output as well.
    h.events[4]["event"] = json!("extended");
    verify(&h).unwrap();
    for event in ["growth_allowed", "growth_abandoned"] {
        h.events[6]["event"] = json!(event);
        assert!(live_park(&h.events, "a", h.id(2)).unwrap().is_none());
    }
    assert!(verify(&h).is_err());
}

#[test]
fn drain_rejects_unrelated_or_incomplete_progress() {
    for (index, key, value) in [
        (0, "task_restricted", "false"),
        (0, "step_growth", "0"),
        (8, "token", "other"),
        (9, "query_growth", "0"),
        (9, "at_ns", "17"),
        (9, "at_ns", "21"),
        (6, "restricted", "false"),
        (7, "sequence", "3"),
        (1, "source_task_key", "other"),
        (1, "credit_end_offset", "11"),
        (1, "head_bytes", "10"),
        (1, "head_sequence", "2"),
        (1, "head_offset", "12"),
        (1, "granted_before", "4"),
        (1, "queued_before", "5"),
        (1, "selected_occupancy", "6"),
        (1, "previous_credit_end_offset", "1"),
        (2, "at_ns", "11"),
        (2, "execution_id", "1:2:2"),
        (2, "destination_task_key", "wrong-receiver"),
        (3, "event", "paused"),
        (6, "phase", "arrived"),
        (7, "operator", "9"),
        (1, "window_bytes", "18"),
        (2, "sequence", "2"),
        (2, "wire_bytes", "13"),
        (2, "sender_ordinal", "1"),
        (2, "event", "duplicate"),
        (2, "at_ns", "20"),
        (3, "at_ns", "9"),
        (4, "task", "2"),
        (4, "accepted_consumed", "0"),
        (4, "sequence", "0"),
        (4, "at_ns", "15"),
        (4, "at_ns", "21"),
    ] {
        let mut h = example();
        h.events[index][key] = json!(value);
        assert!(verify(&h).is_err(), "{index} {key}");
    }
    let mut h = example();
    let mut later = h.events[0].clone();
    later["growth_id"] = json!("8");
    h.events[5]["at_ns"] = json!("11");
    let mut allowed = h.events[5].clone();
    allowed["growth_id"] = json!("8");
    allowed["at_ns"] = json!("21");
    h.events.extend([later, allowed]);
    assert!(verify(&h).is_err());
}
