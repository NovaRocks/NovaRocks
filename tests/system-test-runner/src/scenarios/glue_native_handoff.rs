// SPDX-License-Identifier: Apache-2.0

//! Cross-check the SQL result with Glue requests and the original Iceberg files.
use super::{
    connector::{require_three_backends, sql_endpoint},
    glue_native_lifecycle::{DeleteFault, GlueNativeLifecycle},
    mv_uea7::require_preconfigured_catalog,
};
use crate::{
    actors::sql::{SqlSession, StatementFailure, expect_error, integer_column},
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use std::{path::Path, time::Instant};

#[derive(Default)]
pub(super) struct GlueNativeHandoff(GlueNativeLifecycle);

impl Scenario for GlueNativeHandoff {
    fn name(&self) -> &'static str {
        "connector/glue-native-handoff"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.ddl")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = self.0.declaration();
        declaration.owned_inputs = ScenarioDeclaration::member(file!()).owned_inputs;
        declaration
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        self.0.launch(root, deadline, true)
    }
    fn teardown(&self) -> Result<()> {
        self.0.teardown()
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (user, port) = sql_endpoint(context);
        let mut sql = SqlSession::new(&user, port, context.deadline())?;
        for catalog in ["lake", "orders_native"] {
            require_preconfigured_catalog(&mut sql, catalog, context.deadline())?;
        }
        let fixture = self.0.fixtures.lock().unwrap();
        let fixture = fixture.as_ref().context("missing Glue fixture")?;
        let state = || fixture.state.lock().unwrap();
        let record = |name: &str| {
            state()
                .tables
                .get(name)
                .cloned()
                .context("missing catalog entry")
        };
        let pointer = |name: &str| -> Result<String> {
            Ok(record(name)?["Parameters"]["metadata_location"]
                .as_str()
                .context("missing pointer")?
                .to_owned())
        };
        let objects = || fixture.storage.object_snapshot_for_test();
        let mutations = || {
            fixture
                .storage
                .request_log()
                .iter()
                .filter(|r| matches!(r.method.as_str(), "PUT" | "POST" | "DELETE"))
                .count()
        };

        context.action("rename a populated table and reopen its new Glue version");
        sql.execute("CREATE SCHEMA lake.orders")?;
        sql.execute("CREATE TABLE lake.orders.items (id bigint)")?;
        sql.execute("INSERT INTO lake.orders.items VALUES (7)")?;
        let source = record("items")?;
        let original = pointer("items")?;
        let listing = |name: &str| {
            format!(
                "SELECT count(*) FROM lake.information_schema.tables WHERE table_schema='orders' AND table_name='{name}'"
            )
        };
        ensure!(integer_column(&sql.execute(listing("items"))?)? == [1]);
        ensure!(integer_column(&sql.execute("SELECT id FROM lake.orders.items")?)? == [7]);
        let files = objects();
        let before = mutations();
        let actor = crate::actors::trino_protocol::TrinoClient::new(
            port,
            &user,
            context.deadline(),
            &context.scenario_root().join("rename-replay"),
        )?;
        let pages = actor.execute("ALTER TABLE lake.orders.items RENAME TO moved")?;
        let [.., previous, terminal] = &pages[..] else {
            anyhow::bail!("rename did not expose a terminal cursor")
        };
        terminal.assert_success()?;
        let counts = || {
            let catalog = state();
            (catalog.creates, catalog.deletes)
        };
        let completed = counts();
        let repeated = actor.get(&previous.next_uri()?.context("missing terminal cursor")?)?;
        ensure!(
            terminal.status == repeated.status
                && terminal.body == repeated.body
                && terminal.semantic_headers() == repeated.semantic_headers()
        );
        ensure!(counts() == completed);
        sql.execute("ALTER TABLE IF EXISTS lake.orders.items RENAME TO skipped")?;
        ensure!(!state().tables.contains_key("items"));
        ensure!(!state().tables.contains_key("skipped"));
        ensure!(pointer("moved")? == original);
        let target = record("moved")?;
        ensure!(target["Owner"] == source["Owner"]);
        ensure!(target["StorageDescriptor"]["Location"] == source["StorageDescriptor"]["Location"]);
        ensure!(integer_column(&sql.execute(listing("items"))?)? == [0]);
        ensure!(integer_column(&sql.execute(listing("moved"))?)? == [1]);
        ensure!(files == objects() && mutations() == before);
        state().transfer_schema = Some(serde_json::json!({"Name":"archive"}));
        sql.execute("ALTER TABLE lake.orders.moved RENAME TO archive.incoming")?;
        ensure!(integer_column(&sql.execute(listing("moved"))?)? == [0]);
        ensure!(
            integer_column(&sql.execute(listing("incoming").replace("orders", "archive"))?)? == [1]
        );
        ensure!(pointer("incoming")? == original);
        sql.execute("ALTER TABLE lake.archive.incoming RENAME TO orders.moved")?;
        ensure!(pointer("moved")? == original && files == objects() && mutations() == before);
        sql.execute("INSERT INTO lake.orders.moved VALUES (8)")?;
        ensure!(pointer("moved")? != original);

        context.action("unregister without storage writes and register the selected snapshot");
        let path = pointer("moved")?;
        let (root, file) = path
            .rsplit_once("/metadata/")
            .context("unexpected metadata path")?;
        let files = objects();
        let before = mutations();
        for (query, code, name) in [
            (
                "CALL lake.system.unregister_table('absent','missing')",
                45,
                "SCHEMA_NOT_FOUND",
            ),
            (
                "CALL lake.system.unregister_table('orders','missing')",
                46,
                "TABLE_NOT_FOUND",
            ),
            (
                "ALTER TABLE lake.orders.missing RENAME TO absent",
                46,
                "TABLE_NOT_FOUND",
            ),
        ] {
            expect_error(
                &sql.execute(query).expect_err("accepted missing object"),
                code,
                name,
            )?;
        }
        let disabled = format!("CALL lake.system.register_table('orders','denied','{root}')");
        expect_error(
            &sql.execute(disabled)
                .expect_err("registration enabled by default"),
            4,
            "PERMISSION_DENIED",
        )?;
        sql.execute("CALL lake.system.unregister_table('orders', 'moved')")?;
        ensure!(!state().tables.contains_key("moved"));
        let explicit = format!(
            "CALL orders_native.system.register_table(table_name => 'restored', schema_name => 'orders', metadata_location => '{root}/metadata', table_location => '{root}', metadata_file_name => '{file}')"
        );
        sql.execute(explicit.clone())?;
        ensure!(pointer("restored")? == path);
        expect_error(
            &sql.execute(explicit).expect_err("overwrote table"),
            50,
            "TABLE_ALREADY_EXISTS",
        )?;
        ensure!(
            integer_column(
                &sql.execute("SELECT id FROM orders_native.orders.restored ORDER BY id")?
            )? == [7, 8]
        );
        sql.execute("CALL orders_native.system.unregister_table('orders','restored')")?;
        let auto = format!("CALL orders_native.system.register_table('orders','active','{root}')");
        sql.execute(auto)?;
        ensure!(pointer("active")? == path);
        let missing = format!(
            "CALL orders_native.system.register_table('orders','missing','{root}','missing.metadata.json')"
        );
        expect_error(
            &sql.execute(missing)
                .expect_err("registered missing metadata"),
            30,
            "INVALID_PROCEDURE_ARGUMENT",
        )?;
        ensure!(files == objects() && mutations() == before);

        context
            .action("compensate a definite rejection and preserve both names after a lost create");
        cancel_before_create(&mut sql, &fixture.state, context.deadline())?;
        exercise_compensation(&mut sql, &fixture.state, &path)?;
        let deletes = state().deletes;
        state().delete_faults.push_back(DeleteFault::Deny);
        rejected(
            &mut sql,
            "ALTER TABLE lake.orders.active RENAME TO temporary_name",
        )?;
        ensure!(state().deletes == deletes + 2);
        ensure!(pointer("active")? == path);
        ensure!(!state().tables.contains_key("temporary_name"));
        state().lose_create = true;
        rejected(
            &mut sql,
            "ALTER TABLE lake.orders.active RENAME TO uncertain",
        )?;
        ensure!(pointer("active")? == path && pointer("uncertain")? == path);
        ensure!(state().deletes == deletes + 2);
        rejected(
            &mut sql,
            "ALTER TABLE lake.orders.active RENAME TO uncertain",
        )?;
        ensure!(state().deletes == deletes + 2);
        sql.execute("CALL lake.system.unregister_table('orders','uncertain')")?;

        context.action("retain the sole target after lost removal and never retry the unregister");
        state().delete_faults.push_back(DeleteFault::LoseReply);
        rejected(
            &mut sql,
            "ALTER TABLE lake.orders.active RENAME TO remaining",
        )?;
        ensure!(!state().tables.contains_key("active"));
        ensure!(pointer("remaining")? == path);
        ensure!(state().deletes == deletes + 4);
        state().delete_faults.push_back(DeleteFault::LoseReply);
        rejected(
            &mut sql,
            "CALL lake.system.unregister_table('orders','remaining')",
        )?;
        ensure!(state().deletes == deletes + 5);
        ensure!(state().tables.is_empty());
        state().lose_create = true;
        rejected(
            &mut sql,
            &format!(
                "CALL orders_native.system.register_table('orders','confirmed_manually','{root}')"
            ),
        )?;
        ensure!(pointer("confirmed_manually")? == path);
        ensure!(state().deletes == deletes + 5);
        ensure!(files == objects() && mutations() == before);
        ensure!(!state().invalid);
        Ok(())
    }
}

fn cancel_before_create(
    sql: &mut SqlSession,
    state: &std::sync::Mutex<super::glue_native_lifecycle::Catalog>,
    deadline: Instant,
) -> Result<()> {
    use std::sync::mpsc;
    let catalog = || state.lock().unwrap();
    let previous = {
        let current = catalog();
        (current.creates, current.deletes)
    };
    let (notify, phase) = mpsc::channel();
    let entered = notify.clone();
    let (release, resume) = mpsc::channel::<()>();
    catalog().interleave = Some(Box::new(move |op, _| {
        if op != "GetTable" {
            return false;
        }
        if entered.send(true).is_ok() {
            let _ = resume.recv_timeout(deadline.saturating_duration_since(Instant::now()));
        }
        true
    }));
    let pending = sql.submit("ALTER TABLE lake.orders.active RENAME TO cancelled")?;
    let cancel = pending.cancel_handle();
    let (observed, cancelled, terminal) = std::thread::scope(|scope| {
        let client = scope.spawn(move || {
            let outcome = sql.run_pending(pending);
            let _ = notify.send(false);
            outcome
        });
        let observed = phase.recv_timeout(deadline.saturating_duration_since(Instant::now()));
        let cancelled = cancel.delete(deadline);
        drop(release);
        (observed, cancelled, client.join())
    });
    let terminal = terminal.map_err(|_| anyhow::anyhow!("rename client panicked"))?;
    ensure!(observed?, "rename ended before source lookup: {terminal:?}");
    cancelled?;
    expect_error(
        &terminal.expect_err("cancelled rename succeeded"),
        3,
        "USER_CANCELED",
    )?;
    let current = catalog();
    ensure!((current.creates, current.deletes) == previous);
    Ok(())
}

fn exercise_compensation(
    sql: &mut SqlSession,
    state: &std::sync::Mutex<super::glue_native_lifecycle::Catalog>,
    path: &str,
) -> Result<()> {
    let catalog = || state.lock().unwrap();
    let initial = catalog().deletes;
    // A competitor can win CreateTable with precisely the same pointer.
    catalog().interleave = Some(Box::new(|op, tables| {
        if op != "CreateTable" {
            return false;
        }
        let mut entry = tables["active"].clone();
        entry["Name"] = serde_json::json!("occupied");
        tables.insert("occupied".into(), entry);
        true
    }));
    let conflict = sql
        .execute("ALTER TABLE lake.orders.active RENAME TO occupied")
        .expect_err("stole an existing name");
    expect_error(&conflict, 50, "TABLE_ALREADY_EXISTS")?;
    ensure!(catalog().deletes == initial);
    ensure!(catalog().tables["occupied"]["Parameters"]["metadata_location"] == path);
    sql.execute("CALL lake.system.unregister_table('orders','occupied')")?;

    for (name, faults, attempts) in [
        ("refused", vec![DeleteFault::Deny, DeleteFault::Deny], 2),
        (
            "recreated",
            vec![DeleteFault::Deny, DeleteFault::Recreate],
            2,
        ),
        ("retained", vec![DeleteFault::Recreate], 1),
    ] {
        let before = catalog().deletes;
        catalog().delete_faults = faults.into();
        rejected(
            sql,
            &format!("ALTER TABLE lake.orders.active RENAME TO {name}"),
        )?;
        ensure!(catalog().deletes == before + attempts);
        for key in ["active", name] {
            ensure!(catalog().tables[key]["Parameters"]["metadata_location"] == path);
        }
        sql.execute(format!(
            "CALL lake.system.unregister_table('orders','{name}')"
        ))?;
    }
    Ok(())
}

fn rejected(sql: &mut SqlSession, query: &str) -> Result<()> {
    let error = sql
        .execute(query)
        .expect_err("ambiguous or rejected mutation returned success");
    ensure!(
        matches!(error, StatementFailure::Trino(_)),
        "expected SQL failure, got {error}"
    );
    Ok(())
}
