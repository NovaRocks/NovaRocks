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

use crate::scenario::ScenarioContext;
use anyhow::{Context, Result, ensure};
use reqwest::blocking::Client;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

// Convergence barriers observe actual owners. They do not change admission,
// evict replay history, or treat an absent counter as a successful zero.
fn required_count(value: &Value, key: &str) -> Result<u64> {
    value[key]
        .as_u64()
        .with_context(|| format!("missing or invalid owner counter {key}"))
}

fn data_idle(rows: &[Value]) -> Result<bool> {
    let mut idle = true;
    for kind in ["body", "data_backing"] {
        idle &= metric(
            rows,
            "novarocks_rpc_response_backings",
            &[("class", "ordinary"), ("kind", kind)],
        )? == 0;
    }
    for method in ["exchange_unit", "runtime_filter", "prune_catalogs"] {
        idle &= metric(rows, "novarocks_rpc_data_jobs", &[("method", method)])? == 0;
    }
    // Long-lived observation streams are independent of completed submissions.
    for lane in ["submission", "runtime_filter"] {
        idle &= metric(
            rows,
            "novarocks_rpc_lane_streams",
            &[
                ("lane", lane),
                ("direction", "incoming"),
                ("dimension", "used"),
            ],
        )? == 0;
    }
    Ok(idle)
}

const INGRESS_ACTIVITY: [(&str, &str); 2] = [("control", "running"), ("root_result", "running")];

fn governance_idle(governance: &Value) -> Result<bool> {
    // Historical endings stay in the diagnostic sample even after all live
    // records are gone. An unknown remote state does not prove a Worker stop.
    let remote = &governance["remote_tracking"];
    required_count(remote, "settled_with_evidence")?;
    required_count(remote, "ended_unknown")?;
    let mut idle = required_count(remote, "active")? == 0;
    for key in [
        "admitted_queries",
        "active_executions",
        "pending_terminal_deliveries",
        "queued_queries",
    ] {
        idle &= required_count(governance, key)? == 0;
    }
    let retained: [u64; 5] = serde_json::from_value(governance["result_bytes"].clone())?;
    // A replay page can outlive the statement. Observe transient production
    // independently from the immutable history and actual response aliases.
    Ok(idle && retained[..3] == [0; 3])
}

pub(super) fn metric(rows: &[Value], name: &str, labels: &[(&str, &str)]) -> Result<u64> {
    let mut matched = rows.iter().filter(|row| {
        row["tags"]["metric"] == name
            && labels
                .iter()
                .all(|(key, value)| row["tags"][*key] == *value)
    });
    let row = matched
        .next()
        .with_context(|| format!("missing metric {name} {labels:?}"))?;
    ensure!(
        matched.next().is_none(),
        "duplicate metric {name} {labels:?}"
    );
    let value = row["value"].as_f64().context("invalid metric number")?;
    ensure!(
        value.is_finite() && value >= 0.0 && value.fract() == 0.0 && value < u64::MAX as f64,
        "invalid owner metric {name}"
    );
    Ok(value as u64)
}

struct ExecutionQuiescenceObservation {
    available: u64,
    values: Option<serde_json::Map<String, Value>>,
    idle: bool,
}
fn execution_quiescence_observation(rows: &[Value]) -> Result<ExecutionQuiescenceObservation> {
    let mut idle = true;
    let available = metric(
        rows,
        "novarocks_execution_quiescence_snapshot_available",
        &[],
    )?;
    ensure!(available <= 1, "invalid execution quiescence availability");
    let execution = if available == 1 {
        let mut values = serde_json::Map::new();
        for resource in [
            "active_tasks",
            "preparing_tasks",
            "preparing_bytes",
            "requests",
            "node_executions_with_execution_custody",
            "root_data_positions",
            "root_payload_bytes",
            "root_segments",
            "root_deliveries",
            "root_queued_bytes",
            "root_output_blocked",
            "root_pool_blocked",
            "node_execution_records",
            "root_channels",
            "root_watermark_bytes",
        ] {
            let used = metric(
                rows,
                "novarocks_execution_quiescence",
                &[("resource", resource)],
            )?;
            if !matches!(
                resource,
                "node_execution_records" | "root_channels" | "root_watermark_bytes"
            ) {
                idle &= used == 0;
            }
            values.insert(resource.into(), serde_json::json!(used));
        }
        Some(values)
    } else {
        ensure!(
            !rows
                .iter()
                .any(|row| row["tags"]["metric"] == "novarocks_execution_quiescence"),
            "unavailable execution sample published stale values"
        );
        idle = false;
        None
    };
    Ok(ExecutionQuiescenceObservation {
        available,
        values: execution,
        idle,
    })
}

pub(super) fn idle_snapshot(
    context: &mut ScenarioContext,
    client: &Client,
    sample_tag: &str,
) -> Result<(Value, bool)> {
    let response = context
        .handle()
        .coordinator_management_get("/novarocks/v1/cluster", Duration::from_secs(1))?;
    std::fs::write(
        context
            .scenario_root()
            .join(format!("{sample_tag}-coordinator.body")),
        response.body.as_bytes(),
    )?;
    std::fs::write(
        context
            .scenario_root()
            .join(format!("{sample_tag}-coordinator-http.json")),
        serde_json::to_vec_pretty(
            &serde_json::json!({"path":"/novarocks/v1/cluster","status":response.status}),
        )?,
    )?;
    ensure!(
        response.status == 200,
        "owner observation returned HTTP {}",
        response.status
    );
    let coordinator: Value = serde_json::from_str(&response.body)?;
    let workload = &coordinator["workload"];
    let governance = &workload["governance"];
    let mut idle = required_count(&workload["active"], "statement")? == 0
        && required_count(&workload["active"], "background")? == 0;
    idle &= governance_idle(governance)?;
    ensure!(
        coordinator["schema_version"] == 8,
        "unexpected cluster management schema"
    );
    let positions: [usize; 4] =
        serde_json::from_value(governance["result_window_positions"].clone())?;
    idle &= positions == [0; 4];
    let ports: Vec<_> = context
        .handle()
        .runtime()
        .be
        .iter()
        .map(|be| be.http)
        .collect();
    let mut backends = Vec::new();
    for (index, port) in ports.into_iter().enumerate() {
        let url = format!("http://127.0.0.1:{port}/metrics?type=json");
        let response = client.get(&url).header("X-Trino-User", "observer").send()?;
        let status = response.status();
        let body = response.bytes()?;
        // Preserve the actual HTTP body before status/JSON/field validation.
        std::fs::write(
            context
                .scenario_root()
                .join(format!("{sample_tag}-be-{index}.body")),
            &body,
        )?;
        std::fs::write(
            context
                .scenario_root()
                .join(format!("{sample_tag}-be-{index}-http.json")),
            serde_json::to_vec_pretty(&serde_json::json!({"url":url,"status":status.as_u16()}))?,
        )?;
        ensure!(
            status.is_success(),
            "backend owner observation returned HTTP {status}"
        );
        let rows: Value = serde_json::from_slice(&body)?;
        let rows = rows.as_array().context("invalid backend metric array")?;
        let execution_observation = execution_quiescence_observation(rows)?;
        let available = execution_observation.available;
        let execution = execution_observation.values;
        idle &= execution_observation.idle;
        let mut ingress = Vec::new();
        idle &= data_idle(rows)?;
        for (class, phase) in INGRESS_ACTIVITY {
            let used = metric(
                rows,
                "novarocks_rpc_ingress_slots",
                &[("class", class), ("phase", phase), ("dimension", "used")],
            )?;
            idle &= used == 0;
            ingress.push(serde_json::json!({"class":class,"phase":phase,"used":used}));
        }
        backends.push(
            serde_json::json!({"index":index,"http_port":port,"execution_quiescence_available":available,
            "execution_quiescence":execution,"ingress":ingress}),
        );
    }
    Ok((
        serde_json::json!({"coordinator_active":workload["active"],"coordinator_governance":governance,
        "backends":backends,"idle":idle}),
        idle,
    ))
}

pub(super) fn await_idle(
    context: &mut ScenarioContext,
    window: &str,
    phase: &str,
    epoch: Instant,
) -> Result<()> {
    let deadline = context
        .deadline()
        .min(Instant::now() + Duration::from_secs(30));
    let client = Client::builder().timeout(Duration::from_secs(1)).build()?;
    let mut snapshots = Vec::new();
    let outcome = (|| -> Result<()> {
        let mut consecutive = 0;
        loop {
            context.remaining("result owner convergence barrier")?;
            let sample_tag = format!(
                "owner-barrier-{window}-{phase}-sample-{:03}",
                snapshots.len()
            );
            let (mut snapshot, idle) = idle_snapshot(context, &client, &sample_tag)?;
            snapshot["query_epoch_micros"] = serde_json::json!(epoch.elapsed().as_micros());
            snapshots.push(snapshot);
            consecutive = if idle { consecutive + 1 } else { 0 };
            ensure!(
                Instant::now() < deadline && snapshots.len() < 301,
                "result owners did not converge before {window} {phase} barrier deadline"
            );
            if consecutive == 2 {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    })();
    std::fs::write(
        context
            .scenario_root()
            .join(format!("owner-barrier-{window}-{phase}.json")),
        serde_json::to_vec_pretty(
            &serde_json::json!({"schema_version":1,"window":window,"phase":phase,
            "snapshots":snapshots,"error":outcome.as_ref().err().map(|e| format!("{e:#}"))}),
        )?,
    )?;
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn owner_observation_never_turns_missing_duplicate_or_invalid_into_idle() {
        assert!(required_count(&json!({}), "held_bytes").is_err());
        assert!(required_count(&json!({"held_bytes": -1}), "held_bytes").is_err());
        let row = json!({"tags":{"metric":"reservation","dimension":"used"},"value":0});
        assert_eq!(
            metric(
                std::slice::from_ref(&row),
                "reservation",
                &[("dimension", "used")]
            )
            .unwrap(),
            0
        );
        assert!(metric(&[], "reservation", &[("dimension", "used")]).is_err());
        assert!(metric(&[row.clone(), row], "reservation", &[("dimension", "used")]).is_err());
        for value in [json!(-1), json!(0.5), json!("0"), Value::Null] {
            assert!(
                metric(
                    &[json!({"tags":{"metric":"reservation"},"value":value})],
                    "reservation",
                    &[]
                )
                .is_err()
            );
        }
    }
}

// Original bounded Root/FE/BE/ingress observations shared by their real
// consumers. Neither a historical wire receipt nor a program variant grants
// these observations authority over a query or its resource lifetime.
const ROOT_OBSERVATION_HTTP_BYTES: u64 = 1_048_576;
pub(super) const ROOT_OBSERVATION_IDLE_SAMPLES: usize = 51;
pub(super) fn check_original_root_deadline(deadline: Instant) -> Result<()> {
    ensure!(
        Instant::now() < deadline,
        "original prelaunch exact monotonic clock expired"
    );
    Ok(())
}
pub(super) async fn sleep_original_root_sample(deadline: Instant) -> Result<()> {
    check_original_root_deadline(deadline)?;
    tokio::time::sleep(
        Duration::from_millis(100).min(deadline.saturating_duration_since(Instant::now())),
    )
    .await;
    check_original_root_deadline(deadline)
}
pub(super) struct OriginalRootCensus {
    pub roots: [BTreeMap<String, u64>; 3],
    pub created: [u64; 3],
    pub backend_idle: [bool; 3],
    pub execution: [Value; 3],
}
async fn http_json(port: u16, path: &str, deadline: Instant) -> Result<Value> {
    check_original_root_deadline(deadline)?;
    let request_deadline = deadline.min(Instant::now() + Duration::from_millis(500));
    let result = tokio::time::timeout_at(request_deadline.into(), async {
        let client = reqwest::Client::builder()
            .timeout(request_deadline.saturating_duration_since(Instant::now()))
            .build()?;
        let mut response = client
            .get(format!("http://127.0.0.1:{port}{path}"))
            .header("X-Trino-User", "observer")
            .send()
            .await?
            .error_for_status()?;
        if let Some(length) = response.content_length() {
            ensure!(
                length <= ROOT_OBSERVATION_HTTP_BYTES,
                "public observation body exceeds fixed bound"
            );
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(
                chunk.len() as u64 <= ROOT_OBSERVATION_HTTP_BYTES - bytes.len() as u64,
                "public observation body exceeds fixed bound"
            );
            bytes.extend_from_slice(&chunk);
            check_original_root_deadline(request_deadline)?;
        }
        check_original_root_deadline(request_deadline)?;
        Ok::<_, anyhow::Error>(serde_json::from_slice(&bytes)?)
    })
    .await??;
    check_original_root_deadline(deadline)?;
    Ok(result)
}
pub(super) async fn original_root_census(
    context: &mut ScenarioContext,
    deadline: Instant,
) -> Result<OriginalRootCensus> {
    let ports: [u16; 3] = context
        .handle()
        .runtime()
        .be
        .iter()
        .map(|backend| backend.http)
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| {
            anyhow::anyhow!("public original_root_census requires actual three backends")
        })?;
    let mut roots: [BTreeMap<String, u64>; 3] = std::array::from_fn(|_| BTreeMap::new());
    let mut created = [0; 3];
    let mut backend_idle = [false; 3];
    let mut execution: [Value; 3] = std::array::from_fn(|_| Value::Null);
    for index in 0..3 {
        let (rows, root) = loop {
            let Value::Array(rows) =
                http_json(ports[index], "/metrics?type=json", deadline).await?
            else {
                anyhow::bail!("public backend observation is not an array");
            };
            if let Some(root) = super::result_delivery::root_census(&rows)? {
                break (rows, root);
            }
            sleep_original_root_sample(deadline)
                .await
                .context("public context-held Root census remained unavailable")?;
        };
        let rows = &rows;
        roots[index] = root;
        created[index] = metric(rows, "novarocks_task_execution_tasks_created_total", &[])?;
        let observed = execution_quiescence_observation(rows)?;
        let mut idle = observed.idle;
        execution[index] =
            serde_json::json!({"available":observed.available,"values":observed.values});
        idle &= data_idle(rows)?;
        for (class, phase) in INGRESS_ACTIVITY {
            idle &= metric(
                rows,
                "novarocks_rpc_ingress_slots",
                &[("class", class), ("phase", phase), ("dimension", "used")],
            )? == 0;
        }
        backend_idle[index] = idle;
    }
    check_original_root_deadline(deadline)?;
    Ok(OriginalRootCensus {
        roots,
        created,
        backend_idle,
        execution,
    })
}
pub(super) async fn await_original_root_idle(
    context: &mut ScenarioContext,
    deadline: Instant,
    label: &str,
) -> Result<()> {
    for sample in 0..ROOT_OBSERVATION_IDLE_SAMPLES {
        let state = http_json(context.fe_http_port(), "/novarocks/v1/cluster", deadline).await?;
        ensure!(
            state["schema_version"] == 8,
            "unsupported coordinator schema"
        );
        let governance = &state["workload"]["governance"];
        let windows = governance["result_window_positions"]
            .as_array()
            .context("missing public window dimensions")?;
        ensure!(windows.len() == 4, "invalid public window dimensions");
        let mut idle = windows
            .iter()
            .map(|value| value.as_u64().context("invalid public window count"))
            .collect::<Result<Vec<_>>>()?
            .iter()
            .all(|value| *value == 0);
        idle &= governance_idle(governance)?;
        for name in ["statement", "background"] {
            idle &= state["workload"]["active"][name]
                .as_u64()
                .context("missing public active-work dimension")?
                == 0;
        }
        let backends = original_root_census(context, deadline).await?;
        idle &= backends.backend_idle.iter().all(|value| *value)
            && backends
                .roots
                .iter()
                .all(|root| root.values().all(|value| *value == 0));
        let record = serde_json::json!({"sample":sample,"coordinator_active":state["workload"]["active"],
            "coordinator_governance":governance,"roots":backends.roots,"created":backends.created,
            "backend_idle":backends.backend_idle,"execution":backends.execution,"idle":idle});
        let path = context
            .scenario_root()
            .join(format!("root-owner-idle-{label}-{sample:03}.json"));
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?;
        file.write_all(&serde_json::to_vec_pretty(&record)?)?;
        check_original_root_deadline(deadline)?;
        if idle {
            return Ok(());
        }
        sleep_original_root_sample(deadline).await?;
    }
    anyhow::bail!("public owners did not converge in the original bounded sample positions")
}

#[cfg(test)]
mod original_root_observation_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn idle_requires_delivery_execution_and_tracking_counts() {
        let mut counts = json!({
            "admitted_queries":0,"queued_queries":0,"pending_terminal_deliveries":0,
            "active_executions":0, "result_bytes":[0,0,0,17,21],
            "remote_tracking":{"active":0,"ended_unknown":2,"settled_with_evidence":3}
        });
        assert!(governance_idle(&counts).unwrap());
        for ptr in [
            "/pending_terminal_deliveries",
            "/active_executions",
            "/remote_tracking/active",
        ] {
            *counts.pointer_mut(ptr).unwrap() = json!(1);
            assert!(!governance_idle(&counts).unwrap());
            *counts.pointer_mut(ptr).unwrap() = Value::Null;
            assert!(governance_idle(&counts).is_err());
            *counts.pointer_mut(ptr).unwrap() = json!(0);
        }
        counts["remote_tracking"]
            .as_object_mut()
            .unwrap()
            .remove("ended_unknown");
        assert!(governance_idle(&counts).is_err());
    }

    #[test]
    fn unavailable_execution_observation_never_becomes_idle_or_accepts_stale_values() {
        let available = json!({"tags":{"metric":"novarocks_execution_quiescence_snapshot_available"},"value":0});
        let observed = execution_quiescence_observation(std::slice::from_ref(&available)).unwrap();
        assert!(!observed.idle && observed.available == 0 && observed.values.is_none());
        assert!(execution_quiescence_observation(&[]).is_err());
        assert!(execution_quiescence_observation(&[available.clone(), available.clone()]).is_err());
        let stale = json!({"tags":{"metric":"novarocks_execution_quiescence","resource":"root_queued_bytes"},"value":0});
        assert!(execution_quiescence_observation(&[available, stale]).is_err());
    }
}

/// These are independent process observations. They identify the physical
/// role and the transport class; the completion marker supplies exact Work.
#[derive(Debug, Serialize)]
pub(super) struct ProcessMemory {
    query_tagged_bytes: i64,
    residual_tagged_bytes: i64,
    transport_tagged_bytes: i64,
}

pub(super) fn observe_process_memory(
    context: &mut ScenarioContext,
    index: usize,
) -> Result<ProcessMemory> {
    let sample = context.handle().worker_metrics_text(index)?;
    let read = |field: &str| -> Result<i64> {
        sample
            .lines()
            .find_map(|line| line.strip_prefix(field)?.strip_prefix(' '))
            .with_context(|| format!("original BE {index} omitted {field}"))?
            .parse()
            .with_context(|| format!("original BE {index} returned invalid {field}"))
    };
    ensure!(
        read("novarocks_rpc_transport_attribution_covered")? == 1,
        "original BE {index} did not bind RPC transport attribution"
    );
    Ok(ProcessMemory {
        query_tagged_bytes: read(
            "novarocks_memory_attributed_bytes{band=\"tagged\",class=\"query\"}",
        )?,
        residual_tagged_bytes: read(
            "novarocks_memory_attributed_bytes{band=\"tagged\",class=\"residual\"}",
        )?,
        transport_tagged_bytes: read("novarocks_rpc_transport_attributed_bytes")?,
    })
}
