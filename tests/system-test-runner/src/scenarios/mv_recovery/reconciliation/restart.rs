// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this
// file to you under the Apache License, Version 2.0 (the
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

//! Drain one sleeping reader and another reader blocked inside the first response.

use super::*;

pub(super) const FILE: &str = file!();

pub(super) fn run(
    context: &mut ScenarioContext,
    lake: &Lake,
    peer: &mut CrossProcessCluster,
) -> Result<()> {
    context.action("prove the fixed aggregate at an ordinary uncontrolled launch");
    let mut sql = connect(context)?;
    let mv = Target::create(context, &mut sql, lake, "ns", "cold_total")?;
    mv.verify(context, lake, "ordinary", true)?;
    drop(sql);

    restart_coordinator(context, "start a cold reader on the same three backends")?;
    let reader = lake.reader.control()?;
    let scan = Scan::new(context, "cold");
    scan.ready(context.handle(), &[A])?;
    let start = reader.request_observations()?.len();
    let hold = reader.arm_wire_target(
        namespace_list(),
        PublicationFault::BeforeDispatchHoldForConcurrentShell,
    )?;
    let phase = (|| {
        scan.release("first")?;
        hold.wait_until_entered(context.deadline())?;
        let events = scan.events(context.handle())?;
        entries(detail(&events, 1, "begin")?, &[])?;
        ensure!(
            !events.iter().any(|e| e["event"] == "published"),
            "first scan was not blocked"
        );
        context.action("run an ordinary fallback query during the first namespace request");
        mv.verify(context, lake, "cold", false)
    })();
    let after_sql = reader.request_observations()?.len();
    control_plan::with_cleanup(
        phase,
        scan.finish(hold, "cold-list", "before-requirement-check-hold"),
    )?;
    let events = scan.published(context.handle(), 1)?;
    publication(&events, 1, "regular", "complete", &[&mv])?;
    ensure!(catalog(&events, 1, "coverage", A)?["views"] == json!([mv.uuid]));
    background(&reader, after_sql)?;
    responses(
        &reader.request_observations()?[start..],
        &namespace_list(),
        &[(Some(200), 200)],
    )?;
    mv.verify(context, lake, "warm", true)?;

    // The second FE talks to the same lake through its own direct listener.
    // Keep the primary alive until the peer proof is complete.
    context.action("stop a reader inside a partially delivered namespace response");
    let stream = Scan::new(context, "stream");
    stream.ready(peer, &[A])?;
    let proxy = lake.writer.control()?;
    let start = proxy.request_observations()?.len();
    let guard = proxy.arm_wire_target(namespace_list(), PublicationFault::StreamResponse)?;
    let deadline = context.deadline();
    let result =
        (|| {
            stream.release("first")?;
            guard.wait_until_stream_paused(deadline)?;
            let before = guard.trace();
            stream.evidence("before-stop", &before)?;
            let trace = before.as_array().context("stream trace")?;
            let index = |name: &str| {
                trace
                    .iter()
                    .position(|e| e["event"] == name)
                    .with_context(|| format!("missing {name} in {before}"))
            };
            ensure!(
                index("response-stream-chunk")? < index("response-stream-paused")?
                    && !trace.iter().any(|e| e["event"] == "response-stream-exited"
                        || e["event"] == "control-release"),
                "no pending stream: {before}"
            );
            let paused = background(&proxy, start)?;
            responses(&paused, &namespace_list(), &[(Some(200), 200)])?;
            stop(&stream, peer, deadline, true)?;
            guard.wait_until_stream_exited(deadline)?;
            let after = background(&proxy, start)?;
            ensure!(
                after == paused,
                "reader dispatched after stopping: {after:?}"
            );
            let trace = guard.trace();
            stream.evidence("before-release", &trace)?;
            ensure!(
                !trace
                    .as_array()
                    .context("stream exit trace")?
                    .iter()
                    .any(|e| e["event"] == "control-release"),
                "stream was released before exit"
            );
            Ok(())
        })();
    control_plan::with_cleanup(
        result,
        stream.finish(guard, "stream", "response-stream-exited"),
    )?;

    context.action("stop the idle reader before the next regular round");
    context.finish_work_audit()?;
    stop(&scan, context.handle(), deadline, false)
}

#[cfg(unix)]
fn stop(
    scan: &Scan,
    cluster: &mut CrossProcessCluster,
    deadline: Instant,
    in_flight: bool,
) -> Result<()> {
    cluster.begin_fe_drain()?;
    cluster.wait_fe_exit_until(deadline)?;
    let events = scan.events(cluster)?;
    scan.evidence("stopped", &json!(events))?;
    let phases = events
        .iter()
        .filter_map(|event| event["event"].as_str())
        .filter(|phase| {
            matches!(
                *phase,
                "begin" | "published" | "abandoned" | "stop" | "joined" | "catalog-close"
            )
        })
        .collect::<Vec<_>>();
    let expected = if in_flight {
        ensure!(
            detail(&events, 1, "abandoned")?["stopped"] == true,
            "the cancelled round was not abandoned"
        );
        ["begin", "stop", "abandoned", "joined", "catalog-close"]
    } else {
        ["begin", "published", "stop", "joined", "catalog-close"]
    };
    ensure!(
        phases == expected && detail(&events, 1, "joined")?["success"] == true,
        "invalid reconciliation stop order: {events:?}"
    );
    Ok(())
}

#[cfg(not(unix))]
fn stop(_: &Scan, _: &mut CrossProcessCluster, _: Instant, _: bool) -> Result<()> {
    bail!("the graceful reconciliation shutdown scenario requires SIGTERM")
}
