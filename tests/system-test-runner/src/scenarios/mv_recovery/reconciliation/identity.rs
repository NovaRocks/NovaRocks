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

//! Java REST round trips in an isolated namespace set on the shared test lake.
use super::super::*;
use evidence::Window;
use rest::{Java, Namespace, Object};
use serde_json::{Value, json};
use uuid::Uuid;

mod evidence;
mod owner;
mod rest;

const TABLES: Namespace = Namespace(&["identity_tables"], "identity_tables");
const VIEWS: Namespace = Namespace(&["identity_views"], "identity_views");
const PLUS: Namespace = Namespace(&["scope+x"], "scope%2Bx");
const SPACE: Namespace = Namespace(&["scope x"], "scope+x");
const INNER_PLUS: Namespace = Namespace(&["scope+x", "east+west"], "scope%2Bx%1Feast%2Bwest");
const INNER_SPACE: Namespace = Namespace(&["scope x", "east west"], "scope+x%1Feast+west");
const SCOPES: [Namespace; 6] = [TABLES, VIEWS, PLUS, SPACE, INNER_PLUS, INNER_SPACE];

fn fixture_names(ns: Namespace) -> (&'static str, &'static [&'static str]) {
    match ns.1 {
        "identity_tables" => ("tables", &["a+b", "a b"]),
        "identity_views" => ("views", &["a+b", "a b"]),
        _ => ("views", &["marker"]),
    }
}

struct Captured {
    object: Object,
    uuid: Uuid,
    metadata: Value,
}

impl Captured {
    fn capture(java: &Java, object: Object) -> Result<Self> {
        let metadata = java.load(&object)?;
        Self::from_metadata(object, metadata)
    }

    fn create(java: &Java, object: Object) -> Result<Self> {
        let metadata = java.create(&object)?;
        Self::from_metadata(object, metadata)
    }

    fn from_metadata(object: Object, metadata: Value) -> Result<Self> {
        let uuid = object.uuid(&metadata)?;
        Ok(Self {
            object,
            uuid,
            metadata,
        })
    }

    fn unchanged(&self, java: &Java) -> Result<()> {
        java.unchanged(&self.object, &self.metadata)
    }
}

struct External {
    pairs: Vec<Captured>,
}

impl External {
    fn prepare(java: &Java) -> Result<Self> {
        for ns in SCOPES {
            java.create_namespace(ns)?;
        }
        let roots = java.get("/v1/namespaces")?;
        let listed = roots["namespaces"]
            .as_array()
            .context("no root namespaces")?;
        for ns in SCOPES {
            ensure!(
                listed.contains(&json!(ns.0)) == (ns.0.len() == 1),
                "unexpected root membership: {}",
                ns.1
            );
        }
        for (parent, child) in [(PLUS, INNER_PLUS), (SPACE, INNER_SPACE)] {
            let children = java.get(&format!("/v1/namespaces?parent={}", parent.1))?;
            ensure!(
                children["namespaces"] == json!([child.0]),
                "wrong children at {}",
                parent.1
            );
        }
        let mut pairs = Vec::new();
        for ns in SCOPES {
            let (kind, names) = fixture_names(ns);
            for name in names {
                let captured = Captured::create(java, Object::new(ns, kind, name))?;
                ensure!(
                    pairs
                        .iter()
                        .all(|other: &Captured| other.uuid != captured.uuid),
                    "two raw names returned the same UUID"
                );
                pairs.push(captured);
            }
            java.collection(ns, kind, names)?;
        }
        Ok(Self { pairs })
    }

    fn views(&self, window: &Window, paged: bool) -> Result<()> {
        for view in self.pairs.iter().filter(|item| item.object.kind == "views") {
            let ns = view.object.ns;
            if paged && ns.0.len() != 1 {
                continue;
            }
            let listed = window.listing(&ns.path("views"), paged)?;
            window.loads(&view.object, view.uuid, listed)?;
        }
        Ok(())
    }

    fn cascade(
        &self,
        java: &Java,
        conn: &mut SqlSession,
        proxy: &FixtureControl,
        catalog: &str,
    ) -> Result<()> {
        for item in &self.pairs {
            item.unchanged(java)?;
        }
        // A quoted SQL identifier does not widen NovaRocks' catalog naming scope.
        let start = Window::start(proxy)?;
        for name in ["a+b", "a b"] {
            let failure = conn
                .execute(format!(
                    r#"SELECT * FROM {catalog}.identity_tables."{name}""#
                ))
                .err()
                .context("a raw identity bypassed SQL name admission")?;
            let error = mv_public_error(&failure)?;
            java.record(json!({"sql_refusal":error.message,"name":name,"type":error.error_type,"code":error.error_name}))?;
            ensure!(
                error.error_type == "USER_ERROR"
                    || error.message.contains("unsupported identifier"),
                "unrelated raw name refusal: {error:?}"
            );
        }
        Window::since(proxy, start)?.read_only()?;
        for ns in [TABLES, VIEWS] {
            let start = Window::start(proxy)?;
            conn.execute(format!("DROP SCHEMA {catalog}.{} CASCADE", ns.1))?;
            let window = Window::since(proxy, start)?;
            for item in &self.pairs {
                if item.object.ns.1 == ns.1 {
                    window.require_cascade_drop(&item.object, item.uuid)?;
                    java.absent(&item.object)?;
                } else if item.object.ns.1 != TABLES.1 {
                    item.unchanged(java)?;
                }
            }
        }
        Ok(())
    }
}

pub(super) fn run(
    context: &mut ScenarioContext,
    rest: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    catalog: &str,
) -> Result<()> {
    let java = Java::new(context, rest)?;
    let result = (|| -> Result<()> {
        context.action(
            "fix independent Java create receipts and readbacks for plus and space siblings",
        );
        let external = External::prepare(&java)?;
        let aggregate = owner::Aggregate::prepare(context, &java, proxy, catalog)?;
        // Restart the FE that created the aggregate before any maintenance.
        // Its successor has no inherited MV activity and a ten-minute interval.
        let start = Window::start(proxy)?;
        let events = super::identity_scan(context)?;
        let scan = Window::since(proxy, start)?;
        scan.read_only()?;
        external.views(&scan, true)?;
        aggregate.check_discovery(&events, &scan, catalog)?;
        let mut conn = connect(context)?;
        context.action(
            "protect T through complete owner lookup before and after an external S rename",
        );
        aggregate.verify(context, &java, &mut conn, proxy, catalog, &external)?;
        context.action("check raw CASCADE victims and surviving sibling namespaces");
        external.cascade(&java, &mut conn, proxy, catalog)?;
        Ok(())
    })();
    // The fixture owns this whole private lake; remove only the independent
    // namespace set here. Keep cleanup diagnostics alongside a primary failure.
    let mut cleanup = Ok(());
    for ns in SCOPES.into_iter().rev() {
        let clear = (|| -> Result<()> {
            if !java.exists(ns)? {
                return Ok(());
            }
            let (kind, names) = fixture_names(ns);
            for name in names {
                java.remove(&Object::new(ns, kind, name))?;
            }
            java.remove_namespace(ns)
        })();
        cleanup = control_plan::with_cleanup(cleanup, clear);
    }
    control_plan::with_cleanup(result, cleanup)
}
