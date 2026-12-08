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

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

use crate::actors::trino_protocol::{RawResponse, TrinoClient};
use crate::scenarios::trino_protocol::{success, terminal};

fn session_changes(pages: &[RawResponse]) -> Result<Vec<(&'static str, String)>> {
    let mut changes = Vec::new();
    for page in pages {
        for name in ["x-trino-set-catalog", "x-trino-set-schema"] {
            for value in page.headers.get_all(name) {
                changes.push((name, value.to_str()?.to_owned()));
            }
        }
    }
    changes.sort();
    Ok(changes)
}

pub(super) fn observe(client: &TrinoClient, schema: &str) -> Result<Value> {
    let missing_schema = format!("{schema}_absent");
    let cases = [
        (
            format!("USE ice_rest.{missing_schema}"),
            "NOT_FOUND",
            5,
            None,
        ),
        (
            format!("USE cfg3i_absent_catalog.{schema}"),
            "CATALOG_NOT_FOUND",
            44,
            None,
        ),
        (
            format!("SELECT * FROM cfg3i_absent_catalog.{schema}.t"),
            "CATALOG_NOT_FOUND",
            44,
            Some((1, 15)),
        ),
        (
            format!("SELECT * FROM ice_rest.{missing_schema}.t"),
            "SCHEMA_NOT_FOUND",
            45,
            Some((1, 15)),
        ),
        (
            format!("SELECT * FROM ice_rest.{schema}.absent"),
            "TABLE_NOT_FOUND",
            46,
            Some((1, 15)),
        ),
        (
            format!("USE {schema}"),
            "MISSING_CATALOG_NAME",
            56,
            Some((1, 1)),
        ),
    ];
    let mut observations = Vec::new();
    for (sql, name, code, expected_location) in cases {
        let pages = client.execute(&sql)?;
        let page = terminal(&pages)?;
        ensure!(page.status == 200, "{sql}: observed HTTP {}", page.status);
        let body = page.json()?;
        let error = body
            .get("error")
            .context("expected terminal SQL object error")?;
        let location = error.get("errorLocation");
        let expected_location = expected_location
            .map(|(line, column)| json!({"lineNumber":line,"columnNumber":column}));
        ensure!(
            error["errorName"] == name
                && error["errorCode"] == code
                && error["errorType"] == "USER_ERROR"
                && location == expected_location.as_ref()
                && session_changes(&pages)?.is_empty(),
            "{sql}: unexpected terminal error {error}"
        );
        observations.push(json!({
            "sql":sql, "errorName":error["errorName"], "errorCode":error["errorCode"],
            "errorType":error["errorType"], "message":error["message"],
            "location":location,
        }));
    }

    let quoted = format!("USE \"ICE_REST\".\"{}\"", schema.to_ascii_uppercase());
    let pages = success(client, &quoted)?;
    let changes = session_changes(&pages)?;
    ensure!(
        changes.as_slice()
            == [
                ("x-trino-set-catalog", "ice_rest".to_owned()),
                ("x-trino-set-schema", schema.to_owned())
            ],
        "{quoted}: unexpected session changes {changes:?}"
    );
    let selected = client.with_session(&[
        ("x-trino-catalog", &changes[0].1),
        ("x-trino-schema", &changes[1].1),
    ]);

    let unqualified = format!("USE {schema}");
    let pages = success(&selected, &unqualified)?;
    let unqualified_changes = session_changes(&pages)?;
    ensure!(
        unqualified_changes.as_slice() == [("x-trino-set-schema", schema.to_owned())],
        "{unqualified}: unexpected session changes {unqualified_changes:?}"
    );
    let failure = format!("USE {missing_schema}");
    let pages = selected.execute(&failure)?;
    let body = terminal(&pages)?.json()?;
    ensure!(
        body["error"]["errorCode"] == 5 && session_changes(&pages)?.is_empty(),
        "{failure}: unexpected session failure {body}"
    );
    let pages = success(&selected, "SELECT CURRENT_CATALOG, CURRENT_SCHEMA")?;
    let mut rows = Vec::new();
    for page in pages {
        if let Some(data) = page.json()?["data"].as_array() {
            rows.extend_from_slice(data);
        }
    }
    ensure!(
        rows.as_slice() == [json!(["ice_rest", schema])],
        "current session differs after failed USE: {rows:?}"
    );
    Ok(json!({
        "errors":observations, "qualified_sql":quoted, "qualified_changes":changes,
        "unqualified_sql":unqualified, "unqualified_changes":unqualified_changes,
        "failed_unqualified_sql":failure, "failed_unqualified_message":body["error"]["message"],
        "current_session":rows,
    }))
}
