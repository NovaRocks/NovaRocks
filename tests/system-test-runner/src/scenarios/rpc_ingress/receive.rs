// SPDX-License-Identifier: Apache-2.0
//! Hold only the last DATA byte. The original Worker reports each prefix,
//! terminal body outcome and allocator epoch independently of the sender.
use super::*;
use crate::scenarios::{
    rpc::{PartialUnary, RAW_ORDINARY_RESPONSE_MAX_BYTES},
    task_creation::observe_task_terminal_and_stopped,
};
use novarocks_cluster_harness::process_resources::ProcessResourceMonitor;
use serde_json::json;

pub(in crate::scenarios) const INPUT: &str = file!();
const LARGE: usize = 9 * 1024 * 1024;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Input {
    Boundary,
    Create,
    Header,
    Reset,
    Deadline,
}
const LEVELS: &[(Input, usize)] = &[
    (Input::Boundary, 1),
    (Input::Boundary, 2),
    (Input::Create, 1),
    (Input::Create, 8),
    (Input::Create, 9),
    (Input::Header, 9),
    (Input::Reset, 9),
    (Input::Deadline, 9),
];

#[derive(Default)]
pub(super) struct ConcurrentReceive {
    intent: DirectIntentOwner,
}
impl Scenario for ConcurrentReceive {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "rpc.ingress",
            secondary: &["query.memory", "task.lifecycle"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut d = ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize a single receive observation per original Apply stream",
            ));
        d.owned_inputs
            .extend(ScenarioDeclaration::container(super::INGRESS_INPUT).owned_inputs);
        d
    }
    fn name(&self) -> &'static str {
        "rpc-ingress/concurrent-frame-receive"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }
    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        validate_fault_profile(profile, self.name())
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let n = LEVELS.iter().map(|(_, n)| n).sum();
        let targets = (0..n).map(|i| (0, i, None)).collect::<Vec<_>>();
        self.intent
            .freeze("ingress-receive", n, &targets, false, size, deadline)
            .map(Some)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let intent = self.intent.get()?;
        let mut first = 0;
        for &(input, count) in LEVELS {
            receive(context, &intent, first, input, count, |ctx, send| send(ctx))?;
            first += count;
        }
        Ok(())
    }
}

pub(in crate::scenarios) type SendTails<'a> = &'a mut dyn FnMut(&mut ScenarioContext) -> Result<()>;

pub(in crate::scenarios) fn with_creates(
    context: &mut ScenarioContext,
    intent: &DirectIntent,
    run: impl FnOnce(&mut ScenarioContext, SendTails<'_>) -> Result<()>,
) -> Result<()> {
    receive(context, intent, 0, Input::Create, 9, run)
}

struct Pending {
    session: RawBackendSession,
    stream: Option<PartialUnary>,
    create: Option<(proto::TaskIdentity, proto::TaskOperationId)>,
    prefix: usize,
    ready: bool,
    established: bool,
}
impl Pending {
    fn execution(&self) -> String {
        format!(
            "{}:{}:1",
            self.session.query_id.hi, self.session.query_id.lo
        )
    }
    fn open(
        context: &mut ScenarioContext,
        intent: &DirectIntent,
        index: usize,
        backend: WorkerProcessId,
        connection: &mut Option<RawUnaryConnection>,
        input: Input,
    ) -> Result<Self> {
        let query = &intent.queries[index];
        let hold = &intent.holds[index];
        ensure!(
            hold.query_index == index && hold.backend_index == 0,
            "wrong receive grant"
        );
        let session = RawBackendSession::connect(
            context,
            0,
            Some((query.query_id, query.coordinator)),
            Some(backend),
        )?;
        if connection.is_none() {
            *connection = Some(RawUnaryConnection::connect_until(
                &session.connector,
                context.deadline(),
            )?);
        }
        let client = connection.as_ref().unwrap().client();
        let header = session
            .creation_header
            .clone()
            .context("missing original header")?;
        let (stream, create, len) = if input == Input::Create {
            let mut text = "A".repeat(LARGE);
            text.replace_range(LARGE - 1.., "Z");
            let task = RawCreate::values(&session, 1);
            let operation = task.varchar_operation(&text);
            let id = create_operation_id(&operation)?;
            let message = proto::ApplyTaskOperationsRequest {
                creation_header: Some(header),
                operations: vec![operation],
                response_max_bytes: RAW_ORDINARY_RESPONSE_MAX_BYTES,
            };
            let len = message.encoded_len();
            ensure!(
                len > LARGE && len <= ORDINARY_FRAME_MAX,
                "invalid encoded first batch {len}"
            );
            (
                client.send_prefix(
                    ORDINARY_PATH,
                    &session.authorization,
                    message,
                    Some(&hold.token),
                    None,
                    context.deadline(),
                )?,
                Some((raw_create_identity(&task), id)),
                len,
            )
        } else {
            let len = if input == Input::Boundary {
                ORDINARY_FRAME_MAX
            } else {
                LARGE
            };
            let timeout = (input == Input::Deadline).then_some(Duration::from_secs(10));
            (
                client.send_prefix(
                    ORDINARY_PATH,
                    &session.authorization,
                    pad_ordinary(header, len)?,
                    Some(&hold.token),
                    timeout,
                    context.deadline(),
                )?,
                None,
                len,
            )
        };
        Ok(Self {
            session,
            stream: Some(stream),
            create,
            prefix: len + 4,
            ready: false,
            established: false,
        })
    }

    fn finish(&mut self, context: &mut ScenarioContext, input: Input) -> Result<()> {
        let stream = self.stream.take().context("missing pending stream")?;
        if input == Input::Reset {
            stream.cancel();
            return Ok(());
        }
        let response: RawUnaryResponse<proto::ApplyTaskOperationsResponse> = stream.finish()?;
        if input == Input::Deadline {
            ensure!(
                response.grpc_status == tonic::Code::DeadlineExceeded as u16
                    && response.message.is_none(),
                "expected original timeout, got {} {:?}",
                response.grpc_status,
                response.grpc_message
            );
            return Ok(());
        }
        ensure!(
            response.grpc_status == 0 && response.ingress_rejection.is_none(),
            "unexpected first response {} {:?}",
            response.grpc_status,
            response.grpc_message
        );
        let body = response.message.context("empty first response")?;
        self.session.verify_first_header(&body)?;
        self.established = true;
        if let Some((identity, id)) = &self.create {
            let [receipt] = body.receipts.as_slice() else {
                anyhow::bail!("expected one Create receipt")
            };
            ensure!(
                receipt.operation_id.as_ref() == Some(id)
                    && outcome(receipt)? == proto::TaskOperationOutcome::Accepted
                    && matches!(receipt_verdict(receipt)?.ack.as_ref(),Some(proto::task_operation_verdict::Ack::CreateTask(ack)) if ack.identity.as_ref()==Some(identity)),
                "wrong first Create {receipt:?}"
            );
            observe_task_terminal_and_stopped(
                context,
                &self.session,
                identity,
                proto::TaskState::Finished,
            )?;
        } else {
            ensure!(body.receipts.is_empty(), "unexpected Task reply");
        }
        Ok(())
    }
}

fn receive(
    context: &mut ScenarioContext,
    intent: &DirectIntent,
    first: usize,
    input: Input,
    count: usize,
    run: impl FnOnce(&mut ScenarioContext, SendTails<'_>) -> Result<()>,
) -> Result<()> {
    use crate::scenarios::paimon::scan_statement_actor::combine;
    let backend = context.handle().worker_process_id(0)?;
    intent.verify_worker(0, backend)?;
    let name = format!("receive-{input:?}-{count}");
    let monitor = ProcessResourceMonitor::start_with_identities(
        context.process_resource_identities()?,
        name.clone(),
        Duration::from_millis(100),
    )?;
    let mut samples = vec![];
    let mut streams = vec![];
    let mut connection = None;
    let mut events = Vec::new();
    let mut result = (|| {
        wait_submissions(context, 0)?;
        wait_execution_custody(context, 0.0)?;
        sample(context, &mut samples)?;
        for index in first..first + count {
            streams.push(Pending::open(
                context,
                intent,
                index,
                backend,
                &mut connection,
                input,
            )?);
        }
        wait_submissions(context, count)?;
        events = wait_progress(context, &streams, backend, input, false)?;
        // The first aligned sample may have been published before the last
        // prefix arrived. Wait for two later samples from this exact process.
        let mut previous = sample(context, &mut samples)?;
        let mut epochs = 0;
        while epochs < 2 {
            thread::sleep(
                context
                    .remaining("wait for a fresh allocator sample")?
                    .min(Duration::from_millis(50)),
            );
            let current = sample(context, &mut samples)?;
            if current.0 > previous.0 && current.1 != previous.1 {
                previous = current;
                epochs += 1;
            }
        }
        let rows = wait_execution_custody(context, 0.0)?;
        ensure!(
            node_hot_resources(&rows)? == [0.0; 4],
            "a partial header established Worker work"
        );
        // The held streams share a time window. Complete every body before
        // waiting on any one Task's receipt or actual exit.
        let mut completed = run(context, &mut |context| {
            wait_progress(context, &streams, backend, input, false)?;
            for pending in &mut streams {
                if !matches!(input, Input::Deadline | Input::Reset) {
                    pending
                        .stream
                        .as_mut()
                        .context("missing pending stream")?
                        .send_tail()?;
                }
                pending.ready = true;
            }
            Ok(())
        });
        for pending in &mut streams {
            if pending.ready {
                completed = combine(completed, pending.finish(context, input));
            } else if let Some(stream) = pending.stream.take() {
                stream.cancel();
            }
        }
        if streams.iter().any(|p| !p.ready) {
            completed?;
            anyhow::bail!("receive window never closed");
        }
        completed = combine(completed, wait_submissions(context, 0));
        combine(
            completed,
            wait_progress(context, &streams, backend, input, true).map(|all| events = all),
        )?;
        let (mut latest, mut earliest) = (0, u64::MAX);
        let (mut last_prefix, mut first_end) = (0, u64::MAX);
        for e in &events {
            let time = e["unix_ms"]
                .as_str()
                .context("missing Worker time")?
                .parse::<u64>()?;
            let ns = e["elapsed_ns"]
                .as_str()
                .context("missing Worker offset")?
                .parse::<u64>()?;
            if e["event"] == "prefix" {
                latest = latest.max(time);
                last_prefix = last_prefix.max(ns);
            } else {
                earliest = earliest.min(time);
                first_end = first_end.min(ns);
            }
        }
        let aligned = samples
            .iter()
            .filter_map(|s| {
                let time = s["timestamp"].as_u64()?;
                (latest < time && time < earliest).then_some(s["epoch"].as_u64()?)
            })
            .collect::<std::collections::BTreeSet<_>>();
        ensure!(
            last_prefix < first_end && aligned.len() >= 2,
            "no common interval with two original allocator epochs"
        );
        if matches!(input, Input::Reset | Input::Deadline) {
            wait_execution_custody(context, 0.0)?;
            for stream in &mut streams {
                let receipt = stream.session.apply_header(
                    stream.session.creation_header.clone().unwrap(),
                    "prove the incomplete request had no effect",
                )?;
                ensure!(
                    outcome(&receipt)? == proto::TaskOperationOutcome::Accepted,
                    "incomplete request had an effect: {receipt:?}"
                );
                stream.established = true;
            }
        }
        Ok(())
    })();
    for pending in &mut streams {
        if let Some(stream) = pending.stream.take() {
            stream.cancel();
        }
        if !pending.established {
            continue;
        }
        let release = pending.session.release(context).and_then(|outcome| {
            ensure!(
                outcome == proto::ReleaseNodeExecutionOutcome::Released,
                "unexpected release {outcome:?}"
            );
            Ok(())
        });
        result = combine(result, release);
    }
    if let Some(mut connection) = connection {
        result = combine(result, connection.close());
    }
    result = combine(result, wait_execution_custody(context, 0.0).map(|_| ()));
    result = combine(result, sample(context, &mut samples).map(|_| ()));
    result = combine(
        result,
        monitor
            .finish(&context.scenario_root().join(format!("{name}-rss.json")))
            .map(|_| ()),
    );
    let facts = json!({"backend":backend.to_string(),"samples":samples,"events":events,"streams":streams.iter().map(|p|json!({"execution":p.execution(),"prefix":p.prefix})).collect::<Vec<_>>()});
    combine(
        result,
        std::fs::write(
            context.scenario_root().join(format!("{name}.json")),
            serde_json::to_vec_pretty(&facts)?,
        )
        .map_err(Into::into),
    )
}

fn sample(context: &mut ScenarioContext, samples: &mut Vec<Value>) -> Result<(u64, u64)> {
    let rows = read_worker_metrics(context, 0)?;
    let stage = &[("stage", "initial")];
    ensure!(
        metric(
            &rows,
            "novarocks_memory_pressure_sample_available",
            &[("stage", "initial"), ("source", "epoch")]
        )? == 1.0,
        "invalid initial sample"
    );
    let timestamp = metric(
        &rows,
        "novarocks_memory_pressure_sample_timestamp_milliseconds",
        stage,
    )? as u64;
    let epoch = metric(&rows, "novarocks_memory_pressure_allocator_epoch", stage)? as u64;
    let metrics = rows
        .into_iter()
        .filter(|row| {
            row["tags"]["metric"].as_str().is_some_and(|name| {
                name.starts_with("novarocks_memory_")
                    || name.starts_with("novarocks_rpc_")
                    || name.starts_with("novarocks_worker_node_")
            })
        })
        .collect::<Vec<_>>();
    samples.push(json!({"timestamp":timestamp,"epoch":epoch,"metrics":metrics}));
    Ok((timestamp, epoch))
}

fn wait_progress(
    context: &mut ScenarioContext,
    streams: &[Pending],
    worker: WorkerProcessId,
    input: Input,
    finished: bool,
) -> Result<Vec<Value>> {
    let until = context
        .deadline()
        .min(Instant::now() + Duration::from_secs(15));
    loop {
        ensure!(
            context.handle().worker_process_id(0)? == worker,
            "receive Worker was replaced"
        );
        let log = context.handle().be_current_log_contents(0)?;
        let mut all = vec![];
        let mut ready = true;
        for stream in streams {
            let id = stream.execution();
            let mut prefix = false;
            let mut end = false;
            for line in log
                .lines()
                .filter(|l| l.starts_with(novarocks_observation_markers::RPC_RECEIVE_PROGRESS))
            {
                let fields: Value = line
                    .split_ascii_whitespace()
                    .filter_map(|v| v.split_once('='))
                    .map(|(k, v)| (k.to_owned(), json!(v)))
                    .collect::<serde_json::Map<_, _>>()
                    .into();
                if fields["execution_id"] != id {
                    continue;
                }
                ensure!(
                    fields["backend"] == worker.to_string(),
                    "wrong receive Worker"
                );
                let bytes = fields["bytes"]
                    .as_str()
                    .context("missing bytes")?
                    .parse::<usize>()?;
                if fields["event"] == "prefix" {
                    ensure!(
                        !prefix && !end && bytes == stream.prefix,
                        "invalid original prefix {fields}"
                    );
                    prefix = true;
                } else {
                    ensure!(
                        finished
                            && prefix
                            && !end
                            && bytes
                                == stream.prefix
                                    + usize::from(!matches!(input, Input::Reset | Input::Deadline)),
                        "early or duplicate body exit {fields}"
                    );
                    end = true;
                }
                all.push(fields);
            }
            ready &= prefix && end == finished;
        }
        if ready {
            return Ok(all);
        }
        ensure!(Instant::now() < until, "missing receive evidence {all:?}");
        thread::sleep(Duration::from_millis(20));
    }
}
