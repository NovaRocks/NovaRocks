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

//! Independent Java catalog client. Path expectations are literal test data,
//! separate from both the connector and the proxy's decoded target.
use super::*;
use reqwest::{Method, StatusCode};
use std::io::Write;

#[derive(Clone, Copy)]
pub(super) struct Namespace(pub &'static [&'static str], pub &'static str);

impl Namespace {
    pub fn path(self, collection: &str) -> String {
        format!("/v1/namespaces/{}/{collection}", self.1)
    }
}

pub(super) struct Object {
    pub ns: Namespace,
    pub kind: &'static str,
    pub name: String,
    encoded: String,
}

impl Object {
    pub fn new(ns: Namespace, kind: &'static str, name: &str) -> Self {
        let encoded = match name {
            "a+b" => "a%2Bb",
            "a b" => "a+b",
            _ => name,
        };
        Self {
            ns,
            kind,
            name: name.to_owned(),
            encoded: encoded.to_owned(),
        }
    }

    pub fn path(&self) -> String {
        format!("{}/{}", self.ns.path(self.kind), self.encoded)
    }

    pub fn identifier(&self) -> Value {
        json!({"namespace":self.ns.0, "name":self.name})
    }

    pub fn uuid(&self, metadata: &Value) -> Result<Uuid> {
        let key = if self.kind == "tables" {
            "table-uuid"
        } else {
            "view-uuid"
        };
        Ok(Uuid::parse_str(metadata[key].as_str().with_context(
            || format!("missing {key} at {}", self.path()),
        )?)?)
    }
}

pub(super) struct Java {
    http: Client,
    pub root: String,
    warehouse: String,
    deadline: Instant,
    trace: fs::File,
}

impl Java {
    pub fn new(context: &ScenarioContext, fixture: &ManagedMvRestFixture) -> Result<Self> {
        Ok(Self {
            http: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            root: fixture.rest_uri().trim_end_matches('/').into(),
            warehouse: fixture
                .rest_fixture()?
                .endpoints()
                .rest_mv_warehouse
                .clone(),
            deadline: context.deadline(),
            trace: fs::File::create_new(context.scenario_root().join("identity-java.jsonl"))?,
        })
    }

    pub fn record(&self, value: Value) -> Result<()> {
        writeln!(&self.trace, "{value}")?;
        Ok(())
    }

    fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        allow_missing: bool,
    ) -> Result<Option<Value>> {
        let remaining = self
            .deadline
            .checked_duration_since(Instant::now())
            .context("Java identity deadline elapsed")?;
        let mut request = self
            .http
            .request(method.clone(), format!("{}{path}", self.root))
            .timeout(remaining);
        if let Some(body) = &body {
            request = request.json(body);
        }
        let response = request
            .send()
            .with_context(|| format!("Java {method} {path}"))?;
        let status = response.status();
        let bytes = response.bytes()?;
        let result: Value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .with_context(|| format!("invalid Java {method} {path} {status} response"))?
        };
        self.record(json!({
            "method":method.as_str(),"path":path,"status":status.as_u16(),
            "name":body.as_ref().and_then(|b|b.get("name")),"namespace":result.get("namespace"),
            "source":body.as_ref().and_then(|b|b.get("source")),
            "destination":body.as_ref().and_then(|b|b.get("destination")),
            "namespaces":result.get("namespaces"),"identifiers":result.get("identifiers"),
            "table_uuid":result["metadata"].get("table-uuid"),"view_uuid":result["metadata"].get("view-uuid"),
            "head":result["metadata"].get("current-snapshot-id"),"error":result["error"].get("type")
        }))?;
        if allow_missing && status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        ensure!(
            status.is_success(),
            "Java {method} {path} returned {status}: {}",
            result["error"]["message"]
        );
        Ok(Some(result))
    }

    pub fn get(&self, path: &str) -> Result<Value> {
        self.request(Method::GET, path, None, false)?
            .context("missing catalog response")
    }

    pub fn load(&self, object: &Object) -> Result<Value> {
        let mut value = self.get(&object.path())?;
        let metadata = value["metadata"].take();
        object.uuid(&metadata)?;
        Ok(metadata)
    }

    pub fn absent(&self, object: &Object) -> Result<()> {
        ensure!(
            self.request(Method::GET, &object.path(), None, true)?
                .is_none(),
            "still present: {}",
            object.path()
        );
        Ok(())
    }

    pub fn unchanged(&self, object: &Object, metadata: &Value) -> Result<()> {
        ensure!(
            &self.load(object)? == metadata,
            "unexpected change at {}",
            object.path()
        );
        Ok(())
    }

    pub fn create_namespace(&self, ns: Namespace) -> Result<()> {
        let reply = self
            .request(
                Method::POST,
                "/v1/namespaces",
                Some(json!({"namespace":ns.0,"properties":{}})),
                false,
            )?
            .context("missing namespace receipt")?;
        ensure!(reply["namespace"] == json!(ns.0));
        let loaded = self.get(&format!("/v1/namespaces/{}", ns.1))?;
        ensure!(
            loaded["namespace"] == json!(ns.0),
            "wrong namespace at {}",
            ns.1
        );
        Ok(())
    }

    pub fn create(&self, object: &Object) -> Result<Value> {
        let mut payload = json!({
            "name":object.name, "location":format!("{}/identity/{}",self.warehouse,Uuid::now_v7()),
            "schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]},
            "properties":{}
        });
        if object.kind == "views" {
            payload["view-version"] = json!({
                "version-id":1, "schema-id":0, "timestamp-ms":1700000000000i64,
                "default-namespace":object.ns.0, "summary":{"engine-name":"independent"},
                "representations":[{"type":"sql","dialect":"trino","sql":"SELECT BIGINT '1' AS id"}]
            });
        } else {
            payload["properties"]["format-version"] = json!("3");
        }
        let reply = self
            .request(
                Method::POST,
                &object.ns.path(object.kind),
                Some(payload),
                false,
            )?
            .context("missing object receipt")?;
        let metadata = self.load(object)?;
        ensure!(
            object.uuid(&reply["metadata"])? == object.uuid(&metadata)?,
            "create and read disagree at {}",
            object.path()
        );
        Ok(metadata)
    }

    pub fn rename(&self, from: &Object, to: &Object) -> Result<()> {
        self.request(
            Method::POST,
            "/v1/tables/rename",
            Some(json!({"source":from.identifier(),"destination":to.identifier()})),
            false,
        )?;
        Ok(())
    }

    pub fn collection(&self, ns: Namespace, kind: &'static str, names: &[&str]) -> Result<()> {
        let listing = self.get(&ns.path(kind))?;
        let ids = listing["identifiers"]
            .as_array()
            .context("missing Java identifiers")?;
        ensure!(
            listing["next-page-token"].is_null()
                && ids.len() == names.len()
                && names
                    .iter()
                    .all(|name| ids.contains(&Object::new(ns, kind, name).identifier())),
            "wrong identifier set at {}",
            ns.path(kind)
        );
        Ok(())
    }

    pub fn remove(&self, object: &Object) -> Result<()> {
        let path = object.path();
        let suffix = if object.kind == "tables" {
            "?purgeRequested=true"
        } else {
            ""
        };
        self.request(Method::DELETE, &format!("{path}{suffix}"), None, true)?;
        self.absent(object)
    }

    pub fn exists(&self, ns: Namespace) -> Result<bool> {
        Ok(self
            .request(Method::GET, &format!("/v1/namespaces/{}", ns.1), None, true)?
            .is_some())
    }

    pub fn remove_namespace(&self, ns: Namespace) -> Result<()> {
        let path = format!("/v1/namespaces/{}", ns.1);
        self.request(Method::DELETE, &path, None, true)?;
        ensure!(
            self.request(Method::GET, &path, None, true)?.is_none(),
            "namespace survived: {path}"
        );
        Ok(())
    }
}
