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

//! Exact REST routing facts, independent of catalog ownership conclusions.

use axum::http::{Method, Uri};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::borrow::Cow;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum CatalogWireAction {
    NamespaceList,
    ListTables,
    ListViews,
    LoadTable,
    LoadView,
    HeadView,
    CreateTable,
    StageTable,
    PublishStagedTable,
    ResetStorage,
    CommitTable,
    DropTable,
    PurgeTable,
    CreateView,
    ReplaceView,
    PatchView,
    DropView,
    RenameView,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CatalogObjectName {
    pub namespace: Vec<String>,
    pub name: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CatalogWireTarget {
    pub action: CatalogWireAction,
    pub namespace: Vec<String>,
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination: Option<CatalogObjectName>,
}

impl CatalogWireTarget {
    pub(super) fn is_valid_for(&self, fault: super::PublicationFault) -> bool {
        if fault == super::PublicationFault::HoldStateCreateSuccess {
            return self.action == CatalogWireAction::PublishStagedTable
                && self.name.is_none()
                && self.destination.is_none()
                && !self.namespace.is_empty()
                && self
                    .namespace
                    .iter()
                    .all(|part| !part.is_empty() && !part.contains(['/', '\u{1f}']));
        }
        self.is_valid()
    }

    pub(super) fn is_valid(&self) -> bool {
        use CatalogWireAction as A;
        let namespace_only = matches!(self.action, A::NamespaceList | A::ListTables | A::ListViews);
        let renamed = self.action == A::RenameView;
        let valid_component = |part: &str| !part.is_empty() && !part.contains(['/', '\u{1f}']);
        self.name.is_none() == namespace_only
            && self.namespace.is_empty() == (self.action == A::NamespaceList)
            && self.namespace.iter().all(|part| valid_component(part))
            && self.name.as_deref().is_none_or(valid_component)
            && self.destination.is_some() == renamed
            && self.destination.as_ref().is_none_or(|destination| {
                !destination.namespace.is_empty()
                    && destination
                        .namespace
                        .iter()
                        .all(|part| valid_component(part))
                    && valid_component(&destination.name)
            })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum PurgeQuery {
    True,
    False,
    Invalid,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum PrivateTableName {
    Storage,
    AggregateState,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CatalogWireRequest {
    #[serde(flatten)]
    pub target: CatalogWireTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_table_name: Option<PrivateTableName>,
    /// The UUID supplied by the request's requirement, when present.
    pub required_uuid: Option<String>,
    /// This field observes only the named standard query, never opaque tokens.
    pub purge_query: Option<PurgeQuery>,
    pub page_size: Option<usize>,
    pub has_page_token: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CatalogResponseObject {
    /// The UUID that the downstream response actually described.
    pub uuid: String,
    pub metadata_location: Option<String>,
}

pub(super) fn response_object(body: &[u8]) -> Option<CatalogResponseObject> {
    let response: Value = serde_json::from_slice(body).ok()?;
    let metadata = response.get("metadata")?;
    let uuid = match (metadata.get("table-uuid"), metadata.get("view-uuid")) {
        (Some(value), None) | (None, Some(value)) => wire_uuid(value)?,
        _ => return None,
    };
    let metadata_location = response["metadata-location"]
        .as_str()
        .filter(|path| path.len() <= 4096)
        .filter(|path| {
            reqwest::Url::parse(path).is_ok_and(|uri| {
                matches!(uri.scheme(), "s3" | "s3a" | "file" | "memory")
                    && uri.query().is_none()
                    && uri.fragment().is_none()
                    && uri.username().is_empty()
                    && uri.password().is_none()
            })
        })
        .map(str::to_owned);
    Some(CatalogResponseObject {
        uuid,
        metadata_location,
    })
}

pub(super) fn observe(method: &Method, uri: &Uri, body: &[u8]) -> Option<CatalogWireRequest> {
    use CatalogWireAction as A;
    let (_, route) = uri.path().split_once("/v1/")?;
    let route: Vec<&str> = route.split('/').collect();
    let value = if method == Method::POST {
        Some(serde_json::from_slice::<Value>(body).ok()?)
    } else {
        None
    };
    let mut destination = None;
    let mut purge_query = None;
    let mut required_uuid = None;
    let (action, namespace, name, private_name) = match (method, route.as_slice()) {
        (&Method::GET, [.., "namespaces", ns, "views"]) => {
            (A::ListViews, namespace(ns)?, None, None)
        }
        (&Method::GET, [.., "namespaces", ns, "tables"]) => {
            (A::ListTables, namespace(ns)?, None, None)
        }
        (method, [.., "namespaces", ns, "views", name]) => {
            let action = match *method {
                Method::GET => A::LoadView,
                Method::HEAD => A::HeadView,
                Method::DELETE => A::DropView,
                Method::POST => {
                    let value = value.as_ref()?;
                    required_uuid = required_uuid_of(value, "assert-view-uuid");
                    let updates = value["updates"].as_array()?;
                    if updates
                        .iter()
                        .any(|update| update["action"] == "add-view-version")
                    {
                        A::ReplaceView
                    } else if updates.iter().all(|update| {
                        matches!(
                            update["action"].as_str(),
                            Some("set-properties" | "remove-properties")
                        )
                    }) && !updates.is_empty()
                    {
                        A::PatchView
                    } else {
                        return None;
                    }
                }
                _ => return None,
            };
            (
                action,
                namespace(ns)?,
                Some(decode_component(name)?.into_owned()),
                None,
            )
        }
        (method, [.., "namespaces", ns, "tables", name]) => {
            let name = decode_component(name)?.into_owned();
            let private_name = private_table_name(&name);
            let action = match *method {
                Method::GET => A::LoadTable,
                Method::DELETE => {
                    purge_query = observe_purge_query(uri);
                    if purge_query == Some(PurgeQuery::True) {
                        A::PurgeTable
                    } else {
                        A::DropTable
                    }
                }
                Method::POST => {
                    let value = value.as_ref()?;
                    let updates = value["updates"].as_array()?;
                    let requirements = value["requirements"].as_array()?;
                    required_uuid = required_uuid_of(value, "assert-table-uuid");
                    if matches!(requirements.as_slice(), [only] if only["type"] == "assert-create")
                    {
                        A::PublishStagedTable
                    } else if private_name == Some(PrivateTableName::Storage)
                        && required_uuid.is_some()
                        && is_reset(value, updates)
                    {
                        A::ResetStorage
                    } else {
                        A::CommitTable
                    }
                }
                _ => return None,
            };
            (action, namespace(ns)?, Some(name), private_name)
        }
        (&Method::POST, [.., "namespaces", ns, "views"]) => (
            A::CreateView,
            namespace(ns)?,
            Some(value.as_ref()?["name"].as_str()?.to_owned()),
            None,
        ),
        (&Method::POST, [.., "namespaces", ns, "tables"]) => {
            let value = value.as_ref()?;
            let name = value["name"].as_str()?.to_owned();
            let action = match value.get("stage-create") {
                Some(Value::Bool(true)) => A::StageTable,
                None | Some(Value::Bool(false)) => A::CreateTable,
                _ => return None,
            };
            let private_name = private_table_name(&name);
            (action, namespace(ns)?, Some(name), private_name)
        }
        (&Method::POST, [.., "views", "rename"]) => {
            let value = value.as_ref()?;
            let source = identifier(&value["source"])?;
            destination = Some(identifier(&value["destination"])?);
            (A::RenameView, source.namespace, Some(source.name), None)
        }
        (&Method::GET, [.., "namespaces"]) => (A::NamespaceList, Vec::new(), None, None),
        _ => return None,
    };
    let target = CatalogWireTarget {
        action,
        namespace,
        name,
        destination,
    };
    if !target.is_valid() {
        return None;
    }
    let page_size = (matches!(action, A::NamespaceList | A::ListTables | A::ListViews))
        .then(|| once_query_value(uri, "pageSize").flatten()?.parse().ok())
        .flatten();
    let has_page_token = matches!(action, A::NamespaceList | A::ListTables | A::ListViews)
        && once_query_value(uri, "pageToken").is_some();
    Some(CatalogWireRequest {
        target,
        required_uuid,
        private_table_name: private_name,
        purge_query,
        page_size,
        has_page_token,
    })
}

fn once_query_value<'a>(uri: &'a Uri, key: &str) -> Option<Option<&'a str>> {
    let mut found = uri.query()?.split('&').filter_map(|pair| {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        (name == key).then_some(value)
    });
    let value = found.next()?;
    Some(if found.next().is_some() {
        None
    } else {
        Some(value)
    })
}

fn observe_purge_query(uri: &Uri) -> Option<PurgeQuery> {
    match once_query_value(uri, "purgeRequested")? {
        Some("true") => Some(PurgeQuery::True),
        Some("false") => Some(PurgeQuery::False),
        _ => Some(PurgeQuery::Invalid),
    }
}

fn private_table_name(name: &str) -> Option<PrivateTableName> {
    fn begins_with(name: &str, prefix: &str) -> bool {
        name.get(..prefix.len())
            .is_some_and(|part| part.eq_ignore_ascii_case(prefix))
    }
    if begins_with(name, "__novarocks_mv_storage_") {
        Some(PrivateTableName::Storage)
    } else if begins_with(name, "__novarocks_mv_state_") {
        Some(PrivateTableName::AggregateState)
    } else {
        None
    }
}

fn identifier(value: &Value) -> Option<CatalogObjectName> {
    Some(CatalogObjectName {
        namespace: value["namespace"]
            .as_array()?
            .iter()
            .map(|part| part.as_str().map(str::to_owned))
            .collect::<Option<_>>()?,
        name: value["name"].as_str()?.to_owned(),
    })
}

fn decode_component(component: &str) -> Option<Cow<'_, str>> {
    let bytes = component.as_bytes();
    if bytes.iter().enumerate().any(|(index, byte)| {
        *byte == b'%'
            && !(bytes.get(index + 1).is_some_and(u8::is_ascii_hexdigit)
                && bytes.get(index + 2).is_some_and(u8::is_ascii_hexdigit))
    }) {
        return None;
    }
    // Iceberg REST path components use form encoding. Decode raw plus
    // signs before percent escapes so %2B remains a literal plus.
    if component.contains('+') {
        return percent_encoding::percent_decode_str(&component.replace('+', " "))
            .decode_utf8()
            .ok()
            .map(|value| Cow::Owned(value.into_owned()));
    }
    percent_encoding::percent_decode_str(component)
        .decode_utf8()
        .ok()
}

fn namespace(encoded: &str) -> Option<Vec<String>> {
    Some(
        decode_component(encoded)?
            .split('\u{1f}')
            .map(str::to_owned)
            .collect(),
    )
}

fn wire_uuid(value: &Value) -> Option<String> {
    let value = value.as_str()?;
    if value.len() != 36
        || value.bytes().enumerate().any(|(index, byte)| {
            if [8, 13, 18, 23].contains(&index) {
                byte != b'-'
            } else {
                !byte.is_ascii_hexdigit()
            }
        })
    {
        return None;
    }
    Some(value.to_owned())
}

fn required_uuid_of(value: &Value, requirement: &str) -> Option<String> {
    let mut selected = value["requirements"]
        .as_array()?
        .iter()
        .filter(|item| item["type"] == requirement);
    let uuid = wire_uuid(&selected.next()?["uuid"])?;
    selected.next().is_none().then_some(uuid)
}

fn is_reset(value: &Value, updates: &[Value]) -> bool {
    let expected_main = super::expected_main_requirement(value);
    if !expected_main.is_some_and(|value| value.is_i64() || value.is_null()) {
        return false;
    }
    let Some(main) = super::new_main_snapshot(updates) else {
        return false;
    };
    updates.iter().any(|update| {
        update["action"] == "add-snapshot"
            && update["snapshot"]["snapshot-id"].as_i64() == Some(main)
            && update["snapshot"]["summary"]["operation"] == "delete"
            && update["snapshot"]["summary"]["novarocks.doc.v2.record.novarocks.mv~storage-reset"]
                .is_string()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const V: &str = "01010101-0101-0101-0101-010101010101";

    fn classify(method: Method, path: &str, body: Value) -> Option<CatalogWireRequest> {
        observe(
            &method,
            &path.parse().unwrap(),
            &serde_json::to_vec(&body).unwrap(),
        )
    }

    #[test]
    fn form_encoded_resource_names_keep_spaces_distinct_from_literal_plus_signs() {
        let request = classify(
            Method::GET,
            "/v1/namespaces/a+b%1Fa%2Bb/tables/a+b%2Bc",
            Value::Null,
        )
        .unwrap();
        assert_eq!(request.target.namespace, ["a b", "a+b"]);
        assert_eq!(request.target.name.as_deref(), Some("a b+c"));
    }

    #[test]
    fn distinguishes_views_and_exact_rename_destination_from_table_requests() {
        use CatalogWireAction as A;
        let update = json!({"requirements":[{"type":"assert-view-uuid","uuid":V}],
            "updates":[{"action":"add-view-version"}]});
        let observed = classify(
            Method::POST,
            "/root/v1/prefix/namespaces/a%1Fb/views/rename",
            update,
        )
        .unwrap();
        assert_eq!(observed.target.action, A::ReplaceView);
        assert_eq!(observed.target.namespace, ["a", "b"]);
        assert_eq!(observed.target.name.as_deref(), Some("rename"));
        assert_eq!(observed.required_uuid.as_deref(), Some(V));
        let observed = classify(
            Method::POST,
            "/v1/prefix/views/rename",
            json!({
                "source":{"namespace":["a","b"],"name":"rename"},
                "destination":{"namespace":["x"],"name":"ready"},
            }),
        )
        .unwrap();
        assert_eq!(observed.target.action, A::RenameView);
        assert_eq!(observed.target.destination.unwrap().name, "ready");
        let observed = classify(
            Method::GET,
            "/v1/namespaces/ns/views?pageSize=1&pageToken=opaque",
            Value::Null,
        )
        .unwrap();
        assert_eq!(observed.target.action, A::ListViews);
        assert_eq!(observed.page_size, Some(1));
        assert!(observed.has_page_token);
        assert!(!serde_json::to_string(&observed).unwrap().contains("opaque"));
        assert!(
            classify(
                Method::DELETE,
                "/v1/namespaces/ns/views/bad%2Fname",
                Value::Null
            )
            .is_none()
        );
        assert!(
            classify(
                Method::DELETE,
                "/v1/namespaces/ns/views/bad%name",
                Value::Null
            )
            .is_none()
        );
        for (method, path, body, action) in [
            (
                Method::POST,
                "/v1/namespaces/ns/views",
                json!({"name":"v"}),
                A::CreateView,
            ),
            (
                Method::GET,
                "/v1/namespaces/ns/views/namespaces",
                Value::Null,
                A::LoadView,
            ),
            (
                Method::HEAD,
                "/v1/namespaces/ns/views/v",
                Value::Null,
                A::HeadView,
            ),
            (
                Method::POST,
                "/v1/namespaces/ns/views/v",
                json!({"updates":[{"action":"set-properties"}]}),
                A::PatchView,
            ),
            (
                Method::DELETE,
                "/v1/namespaces/ns/views/v",
                Value::Null,
                A::DropView,
            ),
        ] {
            assert_eq!(classify(method, path, body).unwrap().target.action, action);
        }
    }

    #[test]
    fn exact_create_publish_reset_and_purge_require_the_original_wire_conditions() {
        use CatalogWireAction as A;
        let s_path = "/v1/namespaces/ns/tables/__novarocks_mv_storage_s";
        let t_path = "/v1/namespaces/ns/tables/__novarocks_mv_state_t";
        let stage = classify(
            Method::POST,
            "/v1/namespaces/ns/tables",
            json!({
                "name":"__novarocks_mv_state_t","stage-create":true
            }),
        )
        .unwrap();
        assert_eq!(stage.target.action, A::StageTable);
        assert_eq!(
            stage.private_table_name,
            Some(PrivateTableName::AggregateState)
        );
        let publish = classify(
            Method::POST,
            s_path,
            json!({
                "requirements":[{"type":"assert-create"}],"updates":[]
            }),
        )
        .unwrap();
        assert_eq!(publish.target.action, A::PublishStagedTable);
        assert_eq!(publish.private_table_name, Some(PrivateTableName::Storage));
        let expected = json!({
            "requirements":[{"type":"assert-table-uuid","uuid":V},
                {"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":null}],
            "updates":[
              {"action":"add-snapshot","snapshot":{
                 "snapshot-id":37,"summary":{"operation":"delete","novarocks.doc.v2.record.novarocks.mv~storage-reset":"bound-record"}}},
              {"action":"set-snapshot-ref","ref-name":"main","snapshot-id":37}
            ],
        });
        let actual = classify(Method::POST, s_path, expected.clone()).unwrap();
        assert_eq!(actual.target.action, A::ResetStorage);
        assert_eq!(actual.required_uuid.as_deref(), Some(V));
        assert_eq!(
            classify(Method::POST, t_path, expected.clone())
                .unwrap()
                .target
                .action,
            A::CommitTable
        );
        let mut other = expected;
        other["updates"][1]["snapshot-id"] = 38.into();
        assert_eq!(
            classify(Method::POST, s_path, other).unwrap().target.action,
            A::CommitTable
        );
        for (query, expected, action) in [
            ("", None, A::DropTable),
            (
                "?purgeRequested=true",
                Some(PurgeQuery::True),
                A::PurgeTable,
            ),
            (
                "?purgeRequested=false",
                Some(PurgeQuery::False),
                A::DropTable,
            ),
            (
                "?purgeRequested=false&purgeRequested=true",
                Some(PurgeQuery::Invalid),
                A::DropTable,
            ),
        ] {
            let actual =
                classify(Method::DELETE, &format!("{s_path}{query}"), Value::Null).unwrap();
            assert_eq!(actual.target.action, action);
            assert_eq!(actual.purge_query, expected);
            assert!(actual.required_uuid.is_none());
        }
        let observed = response_object(
            &serde_json::to_vec(&json!({
                "metadata":{"table-uuid":V},"metadata-location":"s3://bucket/key/metadata.json",
                "storage-credentials":[{"token":"response-secret"}],
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(observed.uuid, V);
        assert_eq!(
            observed.metadata_location.as_deref(),
            Some("s3://bucket/key/metadata.json")
        );
        assert!(
            !serde_json::to_string(&observed)
                .unwrap()
                .contains("response-secret")
        );
    }
}
