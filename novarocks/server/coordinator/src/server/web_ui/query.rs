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

//! The query list, one query's details and its termination. The query service
//! decides every right. These handlers only write what Trino's pages read.

// Design: ADR-0465 (docs/adr/ADR-0465-describe-client-queries-from-facts-fixed-on-the-original-statement.md)
use super::{
    MonitorReaders,
    scans::{self, Scan},
    stage::{self, Stages},
};
use axum::{
    Extension, Router,
    body::{Body, Bytes},
    extract::{Path, RawQuery, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, put},
};
use chrono::{DateTime, SecondsFormat, Utc};
use novarocks_access_control::{AccessError, StatementAccess};
use novarocks_config_value::DurationValue;
use novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY;
use novarocks_http_access::{AccessLevel, HttpAccess, PublicOrigin};
use novarocks_query::{
    query_control::{
        ClientQueryDescription, ClientQueryFailure, ClientQueryTime, KillClientQueryError,
        ManagementCancellationRequest, VisibleQuery,
    },
    session_control::{QueryControlService, QueryViewLookup},
};
use novarocks_web_ui::QueryAccess;
use serde::{Serialize, Serializer};
use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime},
};

#[cfg(test)]
mod tests;

pub(super) fn routes(access: HttpAccess, readers: MonitorReaders) -> Router {
    let mut routes = Router::new();
    for (path, methods) in [
        ("/query", get(list)),
        ("/query/:id", get(detail)),
        ("/query/:id/killed", put(kill)),
    ] {
        routes = access.route(routes, path, AccessLevel::WebUi, methods);
    }
    routes.with_state(readers)
}

impl MonitorReaders {
    pub(super) fn control(&self) -> Result<&QueryControlService, StatusCode> {
        self.queries.get().ok_or(StatusCode::SERVICE_UNAVAILABLE)
    }
}

/// A filter that is ignored would look as if it had been applied.
fn without_parameters(RawQuery(query): RawQuery) -> Result<(), StatusCode> {
    query.map_or(Ok(()), |_| Err(StatusCode::BAD_REQUEST))
}

fn unavailable(_: AccessError) -> StatusCode {
    StatusCode::SERVICE_UNAVAILABLE
}

pub(super) fn json(body: Body) -> Response {
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

pub(super) fn encode(value: &impl Serialize, into: &mut Vec<u8>) -> Result<(), StatusCode> {
    serde_json::to_writer(into, value).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

/// The response starts only after every batch was authorized. A batch is
/// written row by row, so SQL on this listener keeps running, and the batches
/// are never joined into one copy.
async fn list(
    State(readers): State<MonitorReaders>,
    Extension(origin): Extension<PublicOrigin>,
    QueryAccess(access): QueryAccess,
    parameters: RawQuery,
) -> Result<Response, StatusCode> {
    without_parameters(parameters)?;
    let control = readers.control()?;
    let batch = ENGINE_OUTPUT_POLICY.max_rows.get() as usize;
    let now = ClientQueryTime::now();
    let mut blocks = Vec::new();
    let mut after = None;
    let mut separator = b'[';
    loop {
        let (visible, cursor) = control
            .visible_queries(&access, None, after.as_deref(), batch, now)
            .await
            .map_err(unavailable)?;
        let mut block = Vec::new();
        for target in &visible {
            if let Some(query) = control.describe_query(target, now) {
                block.push(separator);
                separator = b',';
                encode(&QuerySummary::new(&query, &origin.base), &mut block)?;
            }
            tokio::task::yield_now().await;
        }
        if !block.is_empty() {
            blocks.push(Bytes::from(block));
        }
        after = cursor;
        if after.is_none() {
            break;
        }
    }
    blocks.push(Bytes::from_static(if separator == b'[' {
        b"[]"
    } else {
        b"]"
    }));
    let blocks = blocks.into_iter().map(Ok::<_, std::convert::Infallible>);
    Ok(json(Body::from_stream(futures::stream::iter(blocks))))
}

/// Whether the viewer may see this query decides before anything else about
/// it is looked up.
pub(super) async fn authorize_view(
    control: &QueryControlService,
    access: &StatementAccess,
    id: &str,
) -> Result<VisibleQuery, StatusCode> {
    match control
        .authorize_query_view(access, id, ClientQueryTime::now())
        .await
        .map_err(unavailable)?
    {
        QueryViewLookup::Visible(target) => Ok(target),
        QueryViewLookup::Forbidden => Err(StatusCode::FORBIDDEN),
        QueryViewLookup::Missing => Err(StatusCode::GONE),
    }
}

async fn detail(
    State(readers): State<MonitorReaders>,
    Extension(origin): Extension<PublicOrigin>,
    Path(id): Path<String>,
    QueryAccess(access): QueryAccess,
    parameters: RawQuery,
) -> Result<Response, StatusCode> {
    without_parameters(parameters)?;
    let control = readers.control()?;
    let target = authorize_view(control, &access, &id).await?;
    let (query, output) = control
        .describe_query_output(&target, ClientQueryTime::now())
        .ok_or(StatusCode::GONE)?;
    let stages = match &output {
        Some(output) => stage::project(&query, output).await,
        None => None,
    };
    let mut body = Vec::new();
    let scans = output
        .as_ref()
        .and_then(|output| scans::project(&query, output));
    encode(
        &QueryDetail::new(&query, &origin.base, stages, scans),
        &mut body,
    )?;
    Ok(json(Body::from(body)))
}

/// Accepting a request does not promise that it stops the query. An earlier
/// conclusion or cancellation stands, and the page keeps reading the query.
async fn kill(
    State(readers): State<MonitorReaders>,
    Path(id): Path<String>,
    QueryAccess(access): QueryAccess,
    parameters: RawQuery,
    message: String,
) -> Result<StatusCode, StatusCode> {
    without_parameters(parameters)?;
    let control = readers.control()?;
    let request = ManagementCancellationRequest::Kill {
        user: access.subject.user().clone(),
        message: message.into_boxed_str(),
    };
    let outcome = control
        .authorize_query_cancellation(&access, &id, request, ClientQueryTime::now())
        .await
        .and_then(|checked| control.cancel_authorized_query(checked, ClientQueryTime::now()));
    match outcome {
        Ok(_) => Ok(StatusCode::ACCEPTED),
        Err(error) => Err(match error {
            KillClientQueryError::NotRunning => StatusCode::CONFLICT,
            KillClientQueryError::NotFound => StatusCode::GONE,
            KillClientQueryError::PermissionDenied => StatusCode::FORBIDDEN,
            KillClientQueryError::InvalidId => StatusCode::BAD_REQUEST,
            KillClientQueryError::Authorization(_) => StatusCode::SERVICE_UNAVAILABLE,
            KillClientQueryError::UnknownRequester | KillClientQueryError::Work(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        }),
    }
}

pub(super) fn timestamp(time: SystemTime) -> String {
    DateTime::<Utc>::from(time).to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub(super) fn duration(time: Duration) -> String {
    DurationValue::succinct(time).canonical_text()
}

/// Airlift's JSON form, which keeps the exact count.
pub(super) struct Bytes64(pub(super) u64);

impl Serialize for Bytes64 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&format_args!("{}B", self.0))
    }
}

/// Java counts UTF-16 units. It would cut a surrogate pair in half, which no
/// JSON text can carry, so the broken character is left out.
fn preview(text: &str) -> String {
    const LIMIT: usize = 300;
    let mut units = 0;
    let mut cut = 0;
    for (start, character) in text.char_indices() {
        units += character.len_utf16();
        if units < LIMIT {
            cut = start + character.len_utf8();
        }
        if units > LIMIT {
            return format!("{} ...", &text[..cut]);
        }
    }
    text.to_owned()
}

#[derive(Serialize)]
struct ErrorCode {
    code: i32,
    name: &'static str,
    #[serde(rename = "type")]
    error_type: &'static str,
}

impl From<ClientQueryFailure> for ErrorCode {
    fn from(failure: ClientQueryFailure) -> Self {
        Self {
            code: failure.code,
            name: failure.name,
            error_type: failure.error_type,
        }
    }
}

/// Fields that both forms have. The pages cannot show an unknown, so a count
/// is the sum of what was reported so far. Abilities this engine does not have
/// are left out instead of reading zero.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CommonStats {
    create_time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    end_time: Option<String>,
    queued_time: String,
    elapsed_time: String,
    execution_time: String,
    analysis_time: String,
    planning_time: String,
    finishing_time: String,
    total_drivers: u64,
    queued_drivers: u64,
    running_drivers: u64,
    completed_drivers: u64,
    blocked_drivers: u64,
    processed_input_positions: u64,
    physical_input_data_size: Bytes64,
    physical_written_data_size: Bytes64,
    internal_network_input_data_size: Bytes64,
    cumulative_user_memory: f64,
    user_memory_reservation: Bytes64,
    total_memory_reservation: Bytes64,
    peak_user_memory_reservation: Bytes64,
    peak_total_memory_reservation: Bytes64,
    fully_blocked: bool,
    blocked_reasons: &'static [&'static str],
    #[serde(skip_serializing_if = "Option::is_none")]
    progress_percentage: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    running_percentage: Option<f64>,
}

impl CommonStats {
    fn new(query: &ClientQueryDescription) -> Self {
        let row = &query.observation;
        let usage = &row.usage;
        let execution = row.started.map_or(Duration::ZERO, |started| {
            let before = started.duration_since(row.created).unwrap_or_default();
            query.elapsed.saturating_sub(before)
        });
        Self {
            create_time: timestamp(row.created),
            end_time: row.end.map(timestamp),
            queued_time: duration(row.queued),
            elapsed_time: duration(query.elapsed),
            execution_time: duration(execution),
            analysis_time: duration(row.analysis.unwrap_or_default()),
            planning_time: duration(row.planning.unwrap_or_default()),
            finishing_time: duration(row.finishing.unwrap_or_default()),
            total_drivers: usage.total_drivers,
            queued_drivers: usage.queued_drivers,
            running_drivers: usage.runnable_drivers,
            completed_drivers: usage.completed_drivers,
            blocked_drivers: usage.blocked_drivers,
            processed_input_positions: usage.query.scanned_rows,
            physical_input_data_size: Bytes64(usage.work.physical_input_bytes),
            physical_written_data_size: Bytes64(usage.query.physical_written_bytes),
            internal_network_input_data_size: Bytes64(usage.work.network_input_bytes),
            cumulative_user_memory: usage.reported_user_memory_byte_millis,
            // Every accounted byte belongs to user memory.
            user_memory_reservation: Bytes64(usage.user_memory_bytes),
            total_memory_reservation: Bytes64(usage.user_memory_bytes),
            peak_user_memory_reservation: Bytes64(usage.peak_user_memory_bytes),
            peak_total_memory_reservation: Bytes64(usage.peak_user_memory_bytes),
            fully_blocked: usage.fully_blocked,
            blocked_reasons: if usage.waiting_for_memory {
                &["WAITING_FOR_MEMORY"]
            } else {
                &[]
            },
            progress_percentage: usage.progress_percentage,
            running_percentage: usage.running_percentage,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SummaryStats {
    #[serde(flatten)]
    common: CommonStats,
    total_cpu_time: String,
    total_scheduled_time: String,
    physical_input_read_time: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DetailStats {
    #[serde(flatten)]
    common: CommonStats,
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_start_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_heartbeat: Option<String>,
    planning_cpu_time: String,
    total_cpu_time: String,
    total_scheduled_time: String,
    physical_input_read_time: String,
    physical_input_positions: u64,
    internal_network_input_positions: u64,
    processed_input_data_size: Bytes64,
    output_positions: u64,
    output_data_size: Bytes64,
    written_positions: u64,
    logical_written_data_size: Bytes64,
}

/// What both forms say outside the statistics.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Common<'a> {
    query_id: &'a str,
    state: &'static str,
    /// The native details, whose address does not depend on this UI.
    #[serde(rename = "self")]
    uri: String,
    scheduled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    resource_group_id: Option<&'a [String]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    query_type: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    update_type: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prepared_query: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_type: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_code: Option<ErrorCode>,
    retry_policy: &'static str,
}

impl<'a> Common<'a> {
    fn new(query: &'a ClientQueryDescription, base: &str) -> Self {
        let row = &query.observation;
        let id = row.query_id.as_str();
        Self {
            query_id: id,
            state: row.state.as_str(),
            uri: format!("{base}/v1/query/{id}"),
            scheduled: row.usage.scheduled,
            resource_group_id: row
                .admission
                .as_ref()
                .and_then(|admission| admission.group())
                .map(|group| group.segments()),
            query_type: query.facts.query_type().map(|kind| kind.as_str()),
            update_type: query.facts.update_type(),
            prepared_query: query.facts.prepared_text(),
            error_type: row.error.map(|error| error.error_type),
            error_code: row.error.map(Into::into),
            retry_policy: "NONE",
        }
    }
}

/// The original statement always has a user. The text is gone only when its
/// copy could not be kept.
fn text(value: &Option<novarocks_query::query_control::ClientQueryText>) -> &str {
    value.as_ref().map_or("", |text| text.as_str())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QuerySummary<'a> {
    #[serde(flatten)]
    common: Common<'a>,
    session_user: &'a str,
    session_principal: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_source: Option<&'a str>,
    query_text_preview: String,
    client_tags: &'a novarocks_resource_group_types::ClientTags,
    #[serde(skip_serializing_if = "Option::is_none")]
    trace_token: Option<&'a str>,
    query_stats: SummaryStats,
}

impl<'a> QuerySummary<'a> {
    fn new(query: &'a ClientQueryDescription, base: &str) -> Self {
        let row = &query.observation;
        let nanos = |nanos| duration(Duration::from_nanos(nanos));
        Self {
            common: Common::new(query, base),
            session_user: text(&row.user),
            session_principal: &query.principal,
            session_source: row.source.as_ref().map(|source| source.as_str()),
            query_text_preview: preview(text(&row.query)),
            client_tags: &query.facts.submitted().client_tags,
            trace_token: query.facts.submitted().trace_token.as_deref(),
            query_stats: SummaryStats {
                common: CommonStats::new(query),
                total_cpu_time: nanos(row.usage.work.cpu_time_nanos),
                total_scheduled_time: nanos(row.usage.query.scheduled_nanos),
                physical_input_read_time: nanos(row.usage.query.physical_input_read_nanos),
            },
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Session<'a> {
    query_id: &'a str,
    user: &'a str,
    original_user: &'a str,
    principal: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    catalog: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    time_zone: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    remote_user_address: Option<&'a str>,
    client_tags: &'a novarocks_resource_group_types::ClientTags,
    #[serde(skip_serializing_if = "Option::is_none")]
    trace_token: Option<&'a str>,
    start: String,
    system_properties: BTreeMap<&'a str, &'a str>,
    catalog_properties: BTreeMap<&'a str, BTreeMap<&'a str, &'a str>>,
}

impl<'a> Session<'a> {
    fn new(query: &'a ClientQueryDescription) -> Self {
        let row = &query.observation;
        let submitted = query.facts.submitted();
        let mut system_properties = BTreeMap::new();
        let mut catalog_properties = BTreeMap::<_, BTreeMap<_, _>>::new();
        for (name, value) in query.facts.properties() {
            match name.split_once('.') {
                None => {
                    system_properties.insert(name.as_str(), value.as_str());
                }
                Some((catalog, name)) => {
                    let of_catalog = catalog_properties.entry(catalog).or_default();
                    of_catalog.insert(name, value.as_str());
                }
            }
        }
        Self {
            query_id: row.query_id.as_str(),
            user: text(&row.user),
            original_user: &query.original_user,
            principal: &query.principal,
            source: row.source.as_ref().map(|source| source.as_str()),
            catalog: submitted.catalog.as_deref(),
            schema: submitted.schema.as_deref(),
            time_zone: query.facts.time_zone(),
            remote_user_address: submitted.client_address.as_deref(),
            client_tags: &submitted.client_tags,
            trace_token: submitted.trace_token.as_deref(),
            start: timestamp(row.created),
            system_properties,
            catalog_properties,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReferencedTable<'a> {
    catalog: &'a str,
    schema: &'a str,
    table: &'a str,
    authorization: &'a str,
    directly_referenced: bool,
}

#[derive(Serialize)]
struct Routine<'a> {
    routine: &'a str,
    authorization: &'a str,
}

/// The page hides the whole error without this, and prints the name alone
/// when the message is an explicit null.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FailureInfo<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    message: Option<&'a str>,
    error_code: ErrorCode,
    stack: [(); 0],
    suppressed: [(); 0],
}

#[derive(Serialize)]
struct WarningCode {
    code: u32,
    name: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Warning {
    warning_code: WarningCode,
    message: &'static str,
}

/// `stages` is left out while the output graph cannot be shown whole. The
/// pages say so themselves.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QueryDetail<'a> {
    #[serde(flatten)]
    common: Common<'a>,
    session: Session<'a>,
    query: &'a str,
    query_stats: DetailStats,
    warnings: Vec<Warning>,
    #[serde(skip_serializing_if = "Option::is_none")]
    referenced_tables: Option<Vec<ReferencedTable<'a>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    routines: Option<Vec<Routine<'a>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure_info: Option<FailureInfo<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stages: Option<Stages<'a>>,
    /// Not a field of Trino. The JSON view of the page shows it as it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    scans: Option<Vec<Scan>>,
    pruned: bool,
    final_query_info: bool,
}

impl<'a> QueryDetail<'a> {
    fn new(
        query: &'a ClientQueryDescription,
        base: &str,
        stages: Option<Stages<'a>>,
        scans: Option<Vec<Scan>>,
    ) -> Self {
        let row = &query.observation;
        let usage = &row.usage;
        let references = query.facts.references();
        let user = text(&row.user);
        Self {
            common: Common::new(query, base),
            session: Session::new(query),
            query: text(&row.query),
            query_stats: DetailStats {
                common: CommonStats::new(query),
                execution_start_time: row.started.map(timestamp),
                last_heartbeat: row.last_heartbeat.map(timestamp),
                planning_cpu_time: duration(Duration::from_nanos(usage.query.planning_cpu_nanos)),
                total_cpu_time: duration(Duration::from_nanos(usage.work.cpu_time_nanos)),
                total_scheduled_time: duration(Duration::from_nanos(usage.query.scheduled_nanos)),
                physical_input_read_time: duration(Duration::from_nanos(
                    usage.query.physical_input_read_nanos,
                )),
                physical_input_positions: usage.query.physical_input_rows,
                internal_network_input_positions: usage.query.network_input_rows,
                processed_input_data_size: Bytes64(usage.query.scanned_bytes),
                output_positions: usage.query.output_rows,
                output_data_size: Bytes64(usage.query.output_bytes),
                written_positions: usage.query.written_rows,
                logical_written_data_size: Bytes64(usage.query.logical_written_bytes),
            },
            warnings: query
                .facts
                .warnings()
                .iter()
                .map(|warning| Warning {
                    warning_code: WarningCode {
                        code: warning.code,
                        name: warning.name,
                    },
                    message: warning.message,
                })
                .collect(),
            referenced_tables: references.map(|references| {
                references
                    .relations
                    .iter()
                    .map(|relation| ReferencedTable {
                        catalog: &relation.catalog,
                        schema: &relation.schema,
                        table: &relation.table,
                        authorization: relation.user.as_deref().unwrap_or(user),
                        directly_referenced: relation.direct,
                    })
                    .collect()
            }),
            routines: references.map(|references| {
                references
                    .functions
                    .iter()
                    .map(|function| Routine {
                        routine: &function.name,
                        authorization: function.user.as_deref().unwrap_or(user),
                    })
                    .collect()
            }),
            failure_info: row.error.map(|error| FailureInfo {
                kind: error.name,
                message: query
                    .failure_message
                    .as_ref()
                    .map(|message| message.as_str()),
                error_code: error.into(),
                stack: [],
                suppressed: [],
            }),
            stages,
            scans,
            pruned: query.pruned,
            final_query_info: query.finalized,
        }
    }
}
