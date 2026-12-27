// SPDX-License-Identifier: Apache-2.0
//! The independent reverse run swaps reservations, keeping the workload
//! unchanged. Only the FE decision and original failure identify the victim.

use super::{probe::*, *};

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::member(file!())
}

pub(super) const LAYOUT: Layout = super::budget::LAYOUT;

pub(super) fn loads() -> Vec<Load> {
    ["arbitration", "arbitration-reverse"]
        .map(|name| Load {
            name,
            queries: vec![Query::groups(262_144), Query::groups(262_144)],
        })
        .into()
}

fn originals(h: &History) -> Result<[QueryId; 2]> {
    let id = |i| -> Result<QueryId> {
        Ok(QueryId::new(
            h.id(i)[0].as_i64().context("missing query namespace")?,
            h.id(i)[1].as_i64().context("missing query sequence")?,
        ))
    };
    ensure!(h.clients.len() == 2, "expected two original clients");
    Ok([id(0)?, id(1)?])
}

fn observed<'a>(h: &'a History, event: &Value) -> Result<&'a [Value]> {
    h.events
        .get(..usize::try_from(num(event, "observed")?)?)
        .context("incomplete Worker evidence")
}

// Both Tasks may have retired by the time the runner is scheduled.
// Decide which balance can be released from the original registrations,
// independently of the order in which the observer saw Task exits.
pub(super) fn survivor(events: &[Value], ids: &[Value; 2]) -> Result<Option<usize>> {
    let mut allowed = None;
    let mut complete = 0;
    for (index, id) in ids.iter().enumerate() {
        let (high, low) = (id[0].to_string(), id[1].to_string());
        let Some(first) = events.iter().find(|event| {
            event["event"] == "growth_park"
                && event["parks"] == "1"
                && event["query_high"] == high
                && event["query_low"] == low
        }) else {
            continue;
        };
        num(first, "growth_id")?;
        let Some(end) = events.iter().find(|event| ends_growth(first, event)) else {
            continue;
        };
        complete += 1;
        if end["event"] == "growth_allowed" {
            ensure!(
                allowed.replace(index).is_none(),
                "both original growths resumed"
            );
        }
    }
    if complete != 2 {
        return Ok(None);
    }
    ensure!(allowed.is_some(), "both original growths were abandoned");
    Ok(allowed)
}

// The runner's pre-permit prefix establishes causality across processes.
// Only Worker A's monotonic clock is used to compare growth intervals.
fn waiting(h: &History, winner: usize, controlled: bool) -> Result<(u64, u64)> {
    let process = h.cycles.first().context("missing Worker cycles")?["process"]
        .as_str()
        .context("missing Worker identity")?;
    let prefix = if controlled {
        let trigger = h
            .timeline
            .iter()
            .find(|e| e["event"] == "trigger")
            .context("missing trigger authorization")?;
        observed(h, trigger)?
    } else {
        &h.events[..]
    };
    let release = h
        .timeline
        .iter()
        .find(|e| e["event"] == "release")
        .context("missing release of surviving reservation")?;
    ensure!(release["index"] == 1 - winner, "wrong reservation released");
    let before_release = observed(h, release)?;
    let mut start = 0;
    let mut end = u64::MAX;
    for index in 0..2 {
        let id = h.id(index);
        let (high, low) = (id[0].to_string(), id[1].to_string());
        let park = prefix
            .iter()
            .find(|e| {
                e["event"] == "growth_park"
                    && e["process"] == process
                    && e["query_high"] == high
                    && e["query_low"] == low
                    && e["parks"] == "1"
            })
            .context("missing first original park")?;
        num(park, "growth_id")?;
        let terminal = |event: &Value| ends_growth(park, event);
        ensure!(
            !controlled || !prefix.iter().any(terminal),
            "growth ended before trigger"
        );
        let (begin, finish, allowed) = h.window(park)?;
        ensure!(
            allowed == (index != winner),
            "wrong original growth disposition"
        );
        if allowed {
            let withdrawal = h
                .events
                .iter()
                .find(|row| {
                    row["process"] == process
                        && row["phase"] == "withdrawing"
                        && row["token"] == release["token"]
                        && !row["token"].is_null()
                })
                .context("missing original survivor withdrawal")?;
            ensure!(
                num(withdrawal, "at_ns")? >= finish
                    && num(withdrawal, "query_growth")? >= num(withdrawal, "bytes")?
                    && num(withdrawal, "bytes")? > 0,
                "surviving Task released its real reservation before growth resumed"
            );
            ensure!(
                before_release
                    .iter()
                    .any(|event| terminal(event) && event["event"] == "growth_allowed"),
                "survivor was refunded before its original growth resumed"
            );
        }
        start = start.max(begin);
        end = end.min(finish);
    }
    ensure!(start < end, "original growth waits did not overlap");
    Ok((start, end))
}

fn outcomes(h: &History, (winner, generation): (usize, u64)) -> Result<()> {
    ensure!(
        h.cycles.iter().all(|c| c["protection"].is_null()),
        "Worker intervened"
    );
    ranking::conclusions(&originals(h)?, &h.decisions, &h.conclusions)?;
    let cause = h.failure(
        winner,
        131076,
        "CLUSTER_OUT_OF_MEMORY",
        "Query killed because the cluster is out of memory. Please try again in a few minutes.",
        "pressure",
    )?;
    ensure!(
        cause["generation"] == generation,
        "failure generation changed"
    );
    h.success(1 - winner)
}

pub(super) fn verify(h: &History, check: &Check, name: &str) -> Result<()> {
    let reverse = match name {
        "arbitration" => false,
        "arbitration-reverse" => true,
        _ => anyhow::bail!("unknown arbitration load: {name}"),
    };
    let selected = ranking::pair(check, &originals(h)?, &h.samples, &h.decisions, reverse)?;
    outcomes(h, selected)?;
    waiting(h, selected.0, true)?;
    Ok(())
}

// Called after History::validate has checked each physical sample and its
// correction. A missed intersection is recorded separately from daily D2.
fn reclamation_in_window(cycles: &[Value], (start, end): (u64, u64)) -> Result<bool> {
    for cycle in cycles {
        let at = num(cycle, "at_ns")?;
        let finished = num(cycle, "end_ns")?;
        ensure!(at <= finished, "inverted reclamation interval");
        if at <= start || finished >= end {
            continue;
        }
        let p = num(cycle, "p")?;
        let before = &cycle["before"];
        if u128::from(num(before, "j")?) * 10 < u128::from(p) * 9 {
            continue;
        }
        let after = &cycle["after"];
        ensure!(
            cycle["purge"] == "succeeded" && num(after, "epoch")? > num(before, "epoch")?,
            "missing real reclamation or refreshed reading"
        );
        let q = after["q"].as_i64().context("missing signed post-purge Q")?;
        if num(after, "j")? < p && i128::from(q) >= i128::from(num(cycle, "capacity")?) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn verify_natural(h: &History, check: &Check, name: &str) -> Result<bool> {
    let reverse = match name {
        "overlap" => false,
        "overlap-reverse" => true,
        _ => anyhow::bail!("unknown natural arbitration load: {name}"),
    };
    let selected = ranking::natural_pair(check, &originals(h)?, &h.decisions, reverse)?;
    outcomes(h, selected)?;
    let intersection = waiting(h, selected.0, false)?;
    reclamation_in_window(&h.cycles, intersection)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn history() -> History {
        let event = |query, name, time| {
            json!({
                "event": name, "process":"original", "attempt":"1", "stage":"1", "task":"4",
                "operator":"7","query_high":"3", "query_low":format!("{query}"),
                "growth_id":format!("{query}"),"parks":"1","at_ns":format!("{time}"),
                "step_growth":"512","task_restricted":"true","remaining_bytes":"512","registration_q":"120","registration_e":"120"
            })
        };
        History {
            clients: vec![json!({"id":[3,1]}), json!({"id":[3,2]})],
            samples: vec![],
            decisions: vec![],
            conclusions: vec![],
            cycles: vec![
                json!({"process":"original","p":100,"capacity":120,"at_ns":3,"end_ns":4,
                "purge":"succeeded","before":{"j":90,"epoch":1},"after":{"j":88,"epoch":2,"q":120}}),
            ],
            events: vec![
                event(1, "growth_park", 1),
                event(2, "growth_park", 2),
                event(1, "growth_abandoned", 5),
                event(2, "growth_allowed", 6),
                json!({"process":"original","token":"second","phase":"withdrawing","at_ns":"7","bytes":5,"query_growth":5}),
            ],
            timeline: vec![
                json!({"event":"trigger","observed":2}),
                json!({"event":"release","index":1,"observed":4,"token":"second"}),
            ],
        }
    }

    #[test]
    fn a_foreign_disposition_cannot_close_a_live_registration_or_its_recorded_window() {
        for key in [
            "process",
            "query_high",
            "query_low",
            "attempt",
            "stage",
            "task",
            "operator",
            "growth_id",
        ] {
            let mut h = history();
            let mut unrelated = h.events[2].clone();
            unrelated[key] = json!("99");
            unrelated["at_ns"] = json!("2");
            h.events.insert(2, unrelated);
            h.timeline[0]["observed"] = json!(3);
            h.timeline[1]["observed"] = json!(5);
            assert_eq!(
                pool_drain::live_park(&h.events[..3], "original", h.id(0)).unwrap(),
                Some(&h.events[0]),
                "{key}"
            );
            assert_eq!(waiting(&h, 0, true).unwrap(), (2, 5), "{key}");
            h.events.remove(3);
            assert!(h.window(&h.events[0]).is_err(), "{key}");
        }
    }

    #[test]
    fn a_late_reader_uses_the_original_growth_dispositions() {
        let mut h = history();
        let ids = [h.id(0).clone(), h.id(1).clone()];
        assert_eq!(survivor(&h.events[..3], &ids).unwrap(), None);
        assert_eq!(survivor(&h.events, &ids).unwrap(), Some(1));
        h.events.swap(2, 3);
        assert_eq!(survivor(&h.events, &ids).unwrap(), Some(1));
        h.events[2]["operator"] = json!("another");
        assert_eq!(survivor(&h.events, &ids).unwrap(), None);
        h.events[2]["operator"] = json!("7");
        h.events[2]["event"] = json!("growth_abandoned");
        assert!(survivor(&h.events, &ids).is_err());
    }

    #[test]
    fn permit_requires_two_live_parks_and_survivor_resumes_before_release() {
        let mut h = history();
        assert_eq!(waiting(&h, 0, true).unwrap(), (2, 5));
        for cutoff in [1, 3] {
            h.timeline[0]["observed"] = json!(cutoff);
            assert!(waiting(&h, 0, true).is_err());
        }
        h.timeline[0]["observed"] = json!(2);
        h.timeline[1]["observed"] = json!(3);
        assert!(waiting(&h, 0, true).is_err());
    }

    #[test]
    fn late_observation_cannot_hide_an_early_withdrawal() {
        let mut h = history();
        h.events[4]["at_ns"] = json!(5);
        assert!(waiting(&h, 0, true).is_err());
        h.events[4]["at_ns"] = json!(7);
        h.events[4]["query_growth"] = json!(0);
        assert!(waiting(&h, 0, true).is_err());
    }

    #[test]
    fn only_a_complete_real_refresh_inside_both_waits_counts_as_physical_coverage() {
        let mut h = history();
        let overlap = waiting(&h, 0, false).unwrap();
        assert!(reclamation_in_window(&h.cycles, overlap).unwrap());
        assert!(!reclamation_in_window(&h.cycles, (3, 5)).unwrap());
        assert!(!reclamation_in_window(&h.cycles, (2, 4)).unwrap());
        h.cycles[0]["after"]["epoch"] = json!(1);
        assert!(reclamation_in_window(&h.cycles, overlap).is_err());
        h.cycles[0]["before"]["j"] = json!(89);
        h.cycles[0]["purge"] = json!("none");
        h.cycles[0]["after"] = Value::Null;
        assert!(!reclamation_in_window(&h.cycles, overlap).unwrap());
        assert!(waiting(&h, 0, true).is_ok());
    }
}
