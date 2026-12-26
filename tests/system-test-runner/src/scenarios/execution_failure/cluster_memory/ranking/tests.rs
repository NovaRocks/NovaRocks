// SPDX-License-Identifier: Apache-2.0

use super::*;

fn check() -> Check {
    Check {
        workers: (1..=3)
            .map(|i| {
                let mut bytes = [0; 16];
                bytes[6] = 0x70;
                bytes[8] = 0x80;
                bytes[15] = i;
                WorkerProcessId::try_from_bytes(bytes).unwrap()
            })
            .collect(),
        pools: vec![12 * UNIT_BYTES; BACKENDS],
        node_limits: vec![10 * UNIT_BYTES; BACKENDS],
    }
}

const A: QueryId = QueryId::new(3, 1);
const B: QueryId = QueryId::new(3, 2);

fn report(check: &Check, units: [[u64; 2]; BACKENDS], fresh: &[usize], time: u64) -> Vec<Value> {
    units
        .iter()
        .enumerate()
        .map(|(i, &[a, b])| {
            let completed = fresh.contains(&i);
            json!({"process": check.workers[i].to_string(), "membership":[1,i], "state":"Active",
            "capacity":12 * UNIT_BYTES,"accounted":(a+b) * UNIT_BYTES,"residual":0,
            "balances":[[3,1,a * UNIT_BYTES],[3,2,b * UNIT_BYTES]],
            "usable":true, "last_success_us":time, "completed":completed, "fresh":completed})
        })
        .collect()
}

fn traversal(load: Load, scores: &[(u64, u64)]) -> Value {
    let (user, total) = load.limits();
    let rows = scores
        .iter()
        .enumerate()
        .map(|(i, &(all, blocked))| {
            json!({
                "id":[3,i+1],"generation":10+i,"user_limit":user,"total_limit":total,
                "total":(all*UNIT_BYTES).to_string(),"blocked":(blocked*UNIT_BYTES).to_string(),
                "trigger":blocked>0
            })
        })
        .collect::<Vec<_>>();
    json!({"coverage":"complete","candidates":rows})
}

fn request(stage: &str, reason: &str) -> Value {
    json!({"id":[3,1],"stage":stage,"generation":10,"result":"requested","reason":reason,"returned_us":10})
}

fn decision(load: Load, scores: &[(u64, u64)], nodes: &[Value]) -> Value {
    let stage = traversal(load, scores);
    json!({"policy":"TotalReservationOnBlockedNodes","published":true,"nodes":nodes,
        "limit":stage,"pressure":stage,"requests":[],"decision":"no_trigger","now_us":3})
}

#[test]
fn cross_ranking_uses_the_request_version_and_only_usable_preparation_reports() {
    let check = check();
    let ids = [A, B];
    let load = Load::Cross;
    let original = report(&check, [[8, 5], [0, 6], [0, 6]], &[0], 2);
    let mut round = decision(load, &[(8, 8), (17, 5)], &original);
    round["requests"] = json!([request("pressure", "pressure")]);
    round["decision"] = json!("pressure");
    let verify = |row: &Value| {
        let view = View::read(&check, &ids, row)?;
        Trial::new(&check, load, &ids)?.decision(row, &view)
    };
    assert_eq!(verify(&round).unwrap(), Some((0, 10)));
    let mut late = round.clone();
    late["nodes"][2]["usable"] = json!(false);
    late["nodes"][2]["error"] = json!([1, "timeout"]);
    assert!(verify(&late).is_err());
    late["limit"] = traversal(load, &[(8, 8), (11, 5)]);
    late["pressure"] = late["limit"].clone();
    assert!(verify(&late).is_err());
    let mut wrong = round.clone();
    wrong["requests"][0]["id"] = query_key(B);
    wrong["requests"][0]["generation"] = json!(11);
    assert!(verify(&wrong).is_err());
    round["pressure"]["candidates"][0]["generation"] = json!(77);
    assert!(verify(&round).is_err());
}

#[test]
fn blocked_trigger_is_fresh_and_ties_compare_full_signed_identity() {
    let ids = [QueryId::new(1, 1), QueryId::new(-1, 2)];
    let mut view = View {
        full: [true, false, false],
        scores: vec![
            Score {
                blocked: 1,
                total: 8,
                ..Default::default()
            },
            Score {
                blocked: 1,
                total: 1,
                ..Default::default()
            },
        ],
    };
    assert_eq!(view.expected(&ids, Load::Cross.limits()), None);
    view.scores[0].trigger = true;
    assert_eq!(
        view.expected(&ids, Load::Cross.limits()),
        Some((1, "pressure"))
    );
}

fn batch(check: &Check, case: Case) -> Vec<Value> {
    let load = Load::Distributed(case);
    let workers: Vec<_> = check.workers.iter().map(ToString::to_string).collect();
    let mut rounds = Vec::new();
    for (i, (phase, fresh, units)) in [
        ("drain", vec![], [0, 0, 0]),
        ("trigger", vec![], [0, 0, 0]),
        ("trigger", vec![0, 1], [7, 7, 0]),
        ("trigger", vec![2], [7, 7, 5]),
    ]
    .into_iter()
    .enumerate()
    {
        let mut nodes = report(check, units.map(|u| [u, 0]), &fresh, 1);
        let mut reads = Vec::new();
        for (j, node) in nodes.iter_mut().enumerate() {
            if units[j] > 0 {
                node["last_success_us"] = json!(if j == 2 { 4 } else { 3 });
            }
            if fresh.contains(&j) {
                reads.push(json!({"process":workers[j],"membership":[1,j],"invalidated":false,"started_us":2}));
            }
        }
        let mut round = decision(load, &[(units.iter().sum(), 0)], &nodes);
        round["round"] = json!(i + 1);
        round["now_us"] = json!(i + 1);
        round["version"] = json!(i.max(1));
        round["published"] = json!(!fresh.is_empty());
        round["probe"] = json!({"window":4,"phase":phase,"permit":(i==1).then_some(phase),
            "ack":(i==0 || i==3).then_some(phase),"at_us":i+1,
            "dispatched":if i==1 { workers.clone() } else { vec![] }, "reads":reads,
            "pending":0,"calls":0,"queued":0,"dirty":false,"unresolved":false});
        if i == 3 && case != Case::Success {
            let reason = if case == Case::User { "user" } else { "total" };
            round["requests"] = json!([request("limit", reason)]);
            round["decision"] = json!("limit");
            round["pressure"] = json!({"coverage":"skipped","skip_reason":"limit_requested"});
        }
        rounds.push(round);
    }
    rounds
}

#[test]
fn two_nodes_equal_the_limit_and_the_third_is_needed_on_the_original_version() {
    let check = check();
    for case in [Case::User, Case::Total, Case::Success] {
        let load = Load::Distributed(case);
        let rounds = batch(&check, case);
        let verify = |history: &[Value]| Trial::new(&check, load, &[A])?.run(history, false);
        assert_eq!(
            verify(&rounds).unwrap(),
            (case != Case::Success).then_some((0, 10))
        );
        let mut early = rounds.clone();
        early[2]["requests"] = json!([request("limit", "user")]);
        assert!(verify(&early).is_err());
        let mut stale = rounds.clone();
        stale[3]["version"] = stale[2]["version"].clone();
        assert!(verify(&stale).is_err());
        let mut replaced = rounds.clone();
        replaced[3]["nodes"][0]["membership"] = json!([2, 0]);
        assert!(verify(&replaced).is_err());
        let mut missed = rounds.clone();
        missed.remove(2);
        assert!(verify(&missed).is_err());
        let mut generation = rounds;
        generation[3]["limit"]["candidates"][0]["generation"] = json!(41);
        assert!(verify(&generation).is_err());
    }
}

#[test]
fn only_reservations_change_between_original_and_reverse_arbitration() {
    let check = check();
    for reverse in [false, true] {
        let ids = [A, B];
        let units = if reverse { [5, 8] } else { [8, 5] };
        let nodes = report(&check, [units, [0, 0], [0, 0]], &[0], 2);
        let view = View::read(&check, &ids, &json!({"nodes":nodes})).unwrap();
        view.witness(Load::Pair { reverse }, false).unwrap();
        assert!(
            view.witness(Load::Pair { reverse: !reverse }, false)
                .is_err()
        );
        assert_eq!(
            view.expected(&ids, Load::Cross.limits()),
            Some((usize::from(reverse), "pressure"))
        );
    }
}

#[test]
fn original_conclusion_must_select_the_request_and_its_generation() {
    let check = check();
    let rounds = batch(&check, Case::User);
    let accepted =
        json!({"id":[3,1],"generation":10,"conclusion":"Failed","failure":{"reason":"user"}});
    conclusions(&[A], &rounds, std::slice::from_ref(&accepted)).unwrap();
    let mut cancelled = accepted.clone();
    cancelled["conclusion"] = json!("Cancelled");
    assert!(conclusions(&[A], &rounds, &[cancelled]).is_err());
    let mut old = accepted;
    old["generation"] = json!(9);
    assert!(conclusions(&[A], &rounds, &[old]).is_err());
    let success = json!({"id":[3,1],"generation":10,"conclusion":"Succeeded"});
    conclusions(&[A], &batch(&check, Case::Success), &[success]).unwrap();
}

#[test]
fn first_pressure_request_can_use_unchanged_preparation_reports_but_not_later_ones() {
    let check = check();
    let workers: Vec<_> = check.workers.iter().map(ToString::to_string).collect();
    let mut rounds = Vec::new();
    for (i, (phase, fresh)) in [
        ("drain", vec![]),
        ("prepare", vec![]),
        ("prepare", vec![0, 1, 2]),
        ("trigger", vec![]),
        ("trigger", vec![0]),
        ("trigger", vec![1, 2]),
    ]
    .into_iter()
    .enumerate()
    {
        let (units, scores) = match i {
            0 | 1 => ([[0, 0]; BACKENDS], [(0, 0), (0, 0)]),
            2 | 3 => ([[0, 0], [0, 6], [0, 6]], [(0, 0), (12, 0)]),
            _ => ([[8, 5], [0, 6], [0, 6]], [(8, 8), (17, 5)]),
        };
        let mut nodes = report(&check, units, &fresh, 1);
        let mut reads = vec![];
        for (j, node) in nodes.iter_mut().enumerate() {
            let last = match (i, j) {
                (0..=1, _) => 1,
                (4.., 0) => 5,
                (5, _) => 6,
                _ => 3,
            };
            node["last_success_us"] = json!(last);
            if fresh.contains(&j) {
                reads.push(
                    json!({"process":workers[j],"membership":[1,j],"invalidated":false,
                    "started_us":if i==2 {2} else {4}}),
                );
            }
        }
        let mut round = decision(Load::Cross, &scores, &nodes);
        round["round"] = json!(i + 1);
        round["version"] = json!([1, 1, 2, 2, 3, 4][i]);
        round["now_us"] = json!(i + 1);
        round["published"] = json!(!fresh.is_empty());
        let issue = matches!(i, 1 | 3);
        round["probe"] = json!({"window":0,"phase":phase,"permit":issue.then_some(phase),
            "ack":matches!(i,0|2|5).then_some(phase),"at_us":i+1,
            "dispatched":if issue {workers.clone()}else{vec![]},"reads":reads,
            "pending":0,"calls":0,"queued":0,"dirty":false,"unresolved":false});
        if i == 4 {
            round["requests"] = json!([request("pressure", "pressure")]);
            round["decision"] = json!("pressure");
        }
        rounds.push(round);
    }
    let ids = [A, B];
    let samples = [
        json!({"phase":"prepare","clients_in_flight":true,"nodes":rounds[2]["nodes"]}),
        json!({"phase":"trigger","clients_in_flight":true,"nodes":rounds[4]["nodes"]}),
    ];
    check.prepared(&ids, &samples, &rounds[..3]).unwrap();
    let verify = |rows: &[Value]| check.verify(Case::Pressure, &ids, &samples, rows);
    assert_eq!(verify(&rounds).unwrap(), Some(0));
    let mut late = rounds.clone();
    late[4]["requests"] = json!([]);
    late[4]["decision"] = json!("no_trigger");
    late[5]["requests"] = json!([request("pressure", "pressure")]);
    late[5]["decision"] = json!("pressure");
    assert!(verify(&late).is_err());
    rounds[4]["nodes"][1]["balances"][1][2] = json!(5 * UNIT_BYTES);
    assert!(verify(&rounds).is_err());
}
