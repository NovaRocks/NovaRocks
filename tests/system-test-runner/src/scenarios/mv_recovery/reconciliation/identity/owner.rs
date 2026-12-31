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

//! Exercise the public DROP guard with real S/T documents and an independently
//! renamed owner, then restore the owner before normal SQL cleanup.
use super::*;
use crate::scenarios::mv_uea7_documents::wire::Slot;
use CatalogWireAction::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

const NS: Namespace = Namespace(&["identity_owner"], "identity_owner");
const TARGET: &str = "owner_mv";
const SOURCE: &str = "orders";
const OWNER_SLOT: &str = "novarocks.doc.v2.slot.novarocks.mv.aggregate-state~owner";
const REFERENCED: &str =
    "Private aggregate state is still referenced by its storage owner's current root";

fn table(name: &str) -> Object {
    Object::new(NS, "tables", name)
}
fn view(name: &str) -> Object {
    Object::new(NS, "views", name)
}

pub(super) struct Aggregate {
    public: Captured,
    result: Captured,
    state: Captured,
    source: Captured,
    sibling: Captured,
}

impl Aggregate {
    pub fn prepare(
        context: &mut ScenarioContext,
        java: &Java,
        proxy: &FixtureControl,
        catalog: &str,
    ) -> Result<Self> {
        context.action("create a dedicated SQL source, aggregate view and its real private tables");
        let mut conn = connect(context)?;
        conn.execute(format!("CREATE SCHEMA {catalog}.{}", NS.1))?;
        conn.execute(format!("USE {catalog}.{}", NS.1))?;
        let sibling = Captured::create(java, view("owner_mv_neighbor"))?;
        let start = Window::start(proxy)?;
        conn.execute(
            "CREATE TABLE orders (region VARCHAR, amount DECIMAL(20,0)) WITH (format_version = 3)",
        )?;
        let initial = Captured::capture(java, table(SOURCE))?;
        // The warehouse resolves a location before creation. Both the stage
        // and its assert-create publication must identify the visible table.
        let creation = Window::since(proxy, start)?;
        creation.mutation(StageTable, &NS.path("tables"), SOURCE, Some(initial.uuid))?;
        creation.mutation(
            PublishStagedTable,
            &initial.object.path(),
            SOURCE,
            Some(initial.uuid),
        )?;
        sibling.unchanged(java)?;
        let start = Window::start(proxy)?;
        conn.execute("INSERT INTO orders VALUES ('east',30), ('east',70)")?;
        let source = Captured::capture(java, table(SOURCE))?;
        ensure!(
            source.uuid == initial.uuid
                && source.metadata["current-snapshot-id"]
                    .as_i64()
                    .is_some_and(|v| v > 0)
                && source.metadata["current-snapshot-id"]
                    != initial.metadata["current-snapshot-id"]
        );
        Window::since(proxy, start)?.mutation(
            CommitTable,
            &source.object.path(),
            SOURCE,
            Some(source.uuid),
        )?;
        sibling.unchanged(java)?;
        let start = Window::start(proxy)?;
        conn.execute("CREATE MATERIALIZED VIEW owner_mv AS SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM orders GROUP BY region")?;
        let public = Captured::capture(java, view(TARGET))?;
        Window::since(proxy, start)?.mutation(
            CreateView,
            &NS.path("views"),
            TARGET,
            Some(public.uuid),
        )?;
        conn.execute("REFRESH MATERIALIZED VIEW owner_mv")?;
        let storage = current_mv_storage_name(context, &java.root, NS.1, TARGET)?;
        let result = Captured::capture(java, table(&storage))?;
        let (name, uuid) = private_aggregate::state_binding(&result.metadata)?;
        let state = Captured::capture(java, table(&name))?;
        let slot: Slot = serde_json::from_str(
            state.metadata["properties"][OWNER_SLOT]
                .as_str()
                .context("T owner slot missing")?,
        )?;
        ensure!(
            state.uuid.to_string() == uuid
                && slot.name == "owner"
                && slot.writer.is_none()
                && URL_SAFE_NO_PAD.decode(slot.content)? == result.uuid.to_string().as_bytes(),
            "S and T do not identify each other"
        );
        let published = Captured::capture(java, view(TARGET))?;
        ensure!(public.uuid == published.uuid);
        sibling.unchanged(java)?;
        source.unchanged(java)?;
        java.record(json!({"aggregate":public.uuid,"storage":storage,"storage_uuid":result.uuid,"state":name,"state_uuid":uuid}))?;
        Ok(Self {
            public: published,
            result,
            state,
            source,
            sibling,
        })
    }

    pub fn check_discovery(&self, events: &[Value], window: &Window, catalog: &str) -> Result<()> {
        let entries = events
            .iter()
            .find(|e| e["event"] == "published")
            .and_then(|e| e["detail"]["entries"].as_array())
            .context("missing identity scan publication")?;
        ensure!(
            entries.len() == 1
                && entries[0]["namespace"] == NS.1
                && entries[0]["catalog"] == catalog
                && entries[0]["view"] == TARGET
                && entries[0]["uuid"] == json!(self.public.uuid),
            "unexpected identity scan entries: {entries:?}"
        );
        window.untouched(&self.source.object)?;
        window.untouched(&self.state.object)?;
        let list = window.listing(&NS.path("views"), true)?;
        let reads = window.loads(&self.public.object, self.public.uuid, list)?;
        window.loads(&self.result.object, self.result.uuid, reads[0])?;
        Ok(())
    }

    fn refuse_state_drop(
        &self,
        java: &Java,
        conn: &mut SqlSession,
        proxy: &FixtureControl,
        owner: &Object,
        other: Option<&Captured>,
        external: &External,
    ) -> Result<()> {
        for table in [owner, &self.state.object] {
            ensure!(
                proxy
                    .mutation_counts(NS.1, &table.name)
                    .table_commit_pending
                    == 0,
                "unfinished table commit: {}",
                table.name
            );
        }
        // The only pointer in this namespace belongs to V and names S, never T.
        // A direct T reference elsewhere would return before the required ListTables.
        java.collection(NS, "views", &[TARGET, "owner_mv_neighbor"])?;
        java.unchanged(owner, &self.result.metadata)?;
        self.state.unchanged(java)?;
        self.public.unchanged(java)?;
        let start = Window::start(proxy)?;
        let refusal = conn
            .execute(format!("DROP TABLE {}", self.state.object.name))
            .err()
            .context("DROP TABLE removed the still owned T")?;
        let error = mv_public_error(&refusal)?;
        java.record(
            json!({"refused_t":self.state.uuid,"owner":owner.name,"reason":error.message}),
        )?;
        let window = Window::since(proxy, start)?;
        window.read_only()?;
        external.views(&window, false)?;
        let inventory = window.listing(&NS.path("tables"), false)?;
        let reads = window.loads(owner, self.result.uuid, inventory)?;
        if let Some(other) = other {
            let sibling_reads = window.loads(&other.object, other.uuid, inventory)?;
            other.unchanged(java)?;
            java.record(
                json!({"inventory":inventory,"owner_reads":reads,"adjacent_reads":sibling_reads,
                "owner_uuid":self.result.uuid,"adjacent_uuid":other.uuid}),
            )?;
        }
        ensure!(
            reads.len() >= 2 && error.message.contains(REFERENCED),
            "T lookup did not refuse the exact current owner after {} GETs: {}",
            reads.len(),
            error.message
        );
        self.state.unchanged(java)?;
        java.unchanged(owner, &self.result.metadata)?;
        self.sibling.unchanged(java)?;
        self.source.unchanged(java)?;
        Ok(())
    }

    pub fn verify(
        &self,
        context: &mut ScenarioContext,
        java: &Java,
        conn: &mut SqlSession,
        proxy: &FixtureControl,
        catalog: &str,
        external: &External,
    ) -> Result<()> {
        conn.execute(format!("USE {catalog}.{}", NS.1))?;
        let start = Window::start(proxy)?;
        let refusal = conn
            .execute(format!("DROP TABLE {}", self.result.object.name))
            .err()
            .context("DROP TABLE removed S while referenced by its public view")?;
        let error = mv_public_error(&refusal)?;
        ensure!(
            error
                .message
                .contains("Private MV storage is referenced by view identity_owner.owner_mv"),
            "wrong S refusal: {}",
            error.message
        );
        let window = Window::since(proxy, start)?;
        window.read_only()?;
        let list = window.listing(&NS.path("views"), false)?;
        window.loads(&self.public.object, self.public.uuid, list)?;
        self.refuse_state_drop(java, conn, proxy, &self.result.object, None, external)?;

        let moved = table("a+b");
        java.rename(&self.result.object, &moved)?;
        let test = (|| -> Result<()> {
            java.absent(&self.result.object)?;
            java.unchanged(&moved, &self.result.metadata)?;
            let other = Captured::create(java, table("a b"))?;
            ensure!(other.uuid != self.result.uuid);
            java.collection(
                NS,
                "tables",
                &[SOURCE, "a+b", "a b", &self.state.object.name],
            )?;
            self.refuse_state_drop(java, conn, proxy, &moved, Some(&other), external)?;
            other.unchanged(java)
        })();
        let restore = (|| -> Result<()> {
            let original = java.load(&moved)?;
            ensure!(
                moved.uuid(&original)? == self.result.uuid,
                "refusing to restore an unrelated S"
            );
            java.rename(&moved, &self.result.object)?;
            self.result.unchanged(java)?;
            java.absent(&moved)
        })();
        let cleanup = control_plan::with_cleanup(restore, java.remove(&table("a b")));
        control_plan::with_cleanup(test, cleanup)?;
        context.action(
            "check the restored V rename, public DROP, private purges and ordinary table DROP",
        );
        let start = Window::start(proxy)?;
        conn.execute("ALTER MATERIALIZED VIEW owner_mv RENAME TO owner_report")?;
        let rename = Window::since(proxy, start)?;
        let wire = rename.mutation(RenameView, "/v1/views/rename", TARGET, None)?;
        ensure!(
            wire.target.namespace == [NS.1]
                && wire
                    .target
                    .destination
                    .as_ref()
                    .is_some_and(|to| to.namespace == [NS.1] && to.name == "owner_report")
        );
        let renamed = view("owner_report");
        java.absent(&self.public.object)?;
        java.unchanged(&renamed, &self.public.metadata)?;
        self.sibling.unchanged(java)?;
        self.result.unchanged(java)?;
        self.state.unchanged(java)?;
        let start = Window::start(proxy)?;
        conn.execute("DROP MATERIALIZED VIEW owner_report")?;
        let drop = Window::since(proxy, start)?;
        drop.mutation(DropView, &renamed.path(), &renamed.name, None)?;
        java.absent(&renamed)?;
        for victim in [&self.result, &self.state] {
            drop.mutation(PurgeTable, &victim.object.path(), &victim.object.name, None)?;
            java.absent(&victim.object)?;
        }
        self.sibling.unchanged(java)?;
        self.source.unchanged(java)?;
        let start = Window::start(proxy)?;
        conn.execute("DROP TABLE orders")?;
        Window::since(proxy, start)?.mutation(
            DropTable,
            &self.source.object.path(),
            SOURCE,
            None,
        )?;
        java.absent(&self.source.object)?;
        self.sibling.unchanged(java)?;
        java.remove(&self.sibling.object)?;
        java.remove_namespace(NS)
    }
}
