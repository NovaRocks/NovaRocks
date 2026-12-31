// SPDX-License-Identifier: Apache-2.0

//! Compare native HMS reads with the distributions' own administration clients.
//! Preparation and destruction belong to docker/iceberg-hive/protocol.py.

use super::{
    connector::{ACCEPTANCE_WORKERS, require_three_backends},
    declarations::PREPARED_DATASET,
};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioFeatures, ScenarioFixture,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::hive_input::HiveInput;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::OperationIdentity;
use novarocks_hive_metastore::{Bounds, Client, ColumnStatistics, Parameters, Storage, Values};
use novarocks_resource_api::stop::StopSource;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, sync::Mutex};

const INPUT: ScenarioEnv = ScenarioEnv::required_file(
    "NOVA_HIVE_PREPARED_INPUT",
    "Isolated HMS interoperability matrix from protocol.py",
);
const DATES: [&str; 2] = ["2025-12-31", "2026-01-01"];
const REMOVED: &str = "2026-01-02";

#[derive(Deserialize)]
struct Matrix {
    version: u32,
    services: Vec<Service>,
}

#[derive(Deserialize)]
struct Service {
    version: String,
    image_id: String,
    container: String,
    removed: String,
    prepared: HiveInput,
}

#[derive(Default)]
pub(super) struct HiveHmsProtocol {
    services: Mutex<Vec<Service>>,
}

impl Scenario for HiveHmsProtocol {
    fn name(&self) -> &'static str {
        "connector/hive-hms-protocol"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("hive.hms-interop")
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::Docker)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&[INPUT])
            .with_programs(&["docker"]);
        for path in [
            "docker/iceberg-hive/protocol.py",
            "tests/sql/fixtures/hive/Catalogs.java",
            "tests/sql/fixtures/hive/v3/Statistics.java",
            "tests/sql/fixtures/hive/v4/Statistics.java",
            "tests/sql/fixtures/hive/fixture.py",
            "tests/sql/fixtures/hive/files.py",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: path.into(),
                kind: InputKind::Member,
            });
        }
        declaration
    }

    fn bind_run_inputs(
        &self,
        inspect: &mut dyn FnMut(&str) -> Result<(String, String)>,
    ) -> Result<Value> {
        let mut matrix: Matrix = serde_json::from_slice(&fs::read(INPUT.read()?)?)?;
        ensure!(
            matrix.version == 1 && matrix.services.len() == 3,
            "expected the complete HMS matrix"
        );
        let mut entries = Vec::new();
        let (mut ports, mut runs, mut containers) =
            (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        for (service, version) in matrix.services.iter_mut().zip(["3.1.3", "4.0.0", "4.0.1"]) {
            ensure!(
                service.version == version && service.removed == REMOVED,
                "expected HMS {version} with a deleted partition"
            );
            let (image, platform) =
                inspect(&format!("novarocks/fixture-hive-metastore:{version}"))?;
            ensure!(
                platform == "linux/amd64" && image == service.image_id,
                "HMS {version} image mismatch"
            );
            service.prepared.validate()?;
            let input = &service.prepared;
            let port: u16 = input
                .endpoints
                .hms_host
                .strip_prefix("thrift://127.0.0.1:")
                .context("expected loopback HMS")?
                .parse()?;
            ensure!(
                port != 0
                    && ports.insert(port)
                    && runs.insert(input.run_id.clone())
                    && service.container.len() == 64
                    && service.container.bytes().all(|b| b.is_ascii_hexdigit())
                    && containers.insert(service.container.clone()),
                "HMS {version} is not isolated"
            );
            entries.push(
                json!({"version": version, "image": image, "container": service.container,
                "port": port, "run_id": input.run_id}),
            );
        }
        *self.services.lock().unwrap() = matrix.services;
        Ok(json!({"hms": entries}))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let services = std::mem::take(&mut *self.services.lock().unwrap());
        ensure!(!services.is_empty(), "missing HMS input binding");
        let stop = StopSource::new();
        let request = ConnectorRequestContext::try_new(
            context.deadline(),
            stop.view(),
            OperationIdentity::Background,
        )?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let mut failures = Vec::new();
        for service in services {
            let version = &service.version;
            let mut evidence = Vec::new();
            for alias in ["hive", "hive_named", "hive"] {
                match runtime.block_on(read_catalog(&request, &service.prepared, alias)) {
                    Ok(facts) => evidence.push(facts),
                    Err(error) => {
                        failures.push(format!("HMS {version} {alias}: {error}"));
                        evidence.push(json!({"alias":alias, "error":error.to_string()}));
                    }
                }
            }
            let report = json!({"version": version, "image": service.image_id,
                "container":service.container, "run_id":service.prepared.run_id, "reads": evidence});
            fs::write(
                context.scenario_root().join(format!("hms-{version}.json")),
                serde_json::to_vec_pretty(&report)?,
            )?;
        }
        ensure!(failures.is_empty(), "{}", failures.join(", "));
        Ok(())
    }
}

fn check_stats(
    parameters: &Option<Parameters>,
    columns: &ColumnStatistics,
    expected: (i64, i64, i64),
) -> Result<Value> {
    let rows: i64 = parameters
        .as_ref()
        .and_then(|params| params.get("numRows"))
        .context("missing numRows")?
        .parse()?;
    let amount = columns.get("amount").context("missing amount statistics")?;
    let (count, low, high) = expected;
    ensure!(
        rows == count
            && columns.len() == 1
            && amount.hive_type == "bigint"
            && amount.nulls == 0
            && amount.values
                == Values::Long(Bounds {
                    low: Some(low),
                    high: Some(high)
                }),
        "incorrect row count or amount bounds"
    );
    Ok(json!({"numRows": rows, "amount": [low, high]}))
}

fn verify_location(storage: &Option<Storage>, expected: &str) -> Result<()> {
    ensure!(
        storage.as_ref().and_then(|sd| sd.location.as_deref()) == Some(expected),
        "unexpected storage location"
    );
    Ok(())
}

async fn read_catalog(
    ctx: &ConnectorRequestContext,
    input: &HiveInput,
    alias: &str,
) -> Result<Value> {
    let db = &input.schema;
    let named = alias == "hive_named";
    let side = &input.catalogs[alias];
    let client = Client::from_properties(|key| match key {
        "hive.metastore.uri" => Some(input.endpoints.hms_host.as_str()),
        "hive.metastore.username" => Some("hive"),
        "hive.metastore.thrift.catalog-name" => named.then_some(side.catalog.as_str()),
        "hive.metastore.thrift.client.max-retries" => Some("0"),
        _ => None,
    })?;
    ensure!(
        client.databases(ctx).await?.contains(db),
        "schema missing from listing"
    );
    let database = client
        .database(ctx, db)
        .await?
        .context("missing database")?;
    ensure!(
        database.catalog.as_ref() == Some(&side.catalog),
        "wrong database catalog"
    );
    let mut tables = client
        .tables(ctx, db)
        .await?
        .into_iter()
        .map(|table| table.name)
        .collect::<Vec<_>>();
    tables.sort();
    ensure!(
        tables == ["flat_orders", "orders", "refunds"],
        "unexpected table listing"
    );
    ensure!(
        client.table(ctx, db, "absent").await?.is_none(),
        "expected missing table"
    );

    let flat = client
        .table(ctx, db, "flat_orders")
        .await?
        .context("missing flat table")?;
    verify_location(&flat.storage, &side.flat_orders.location)?;
    let fields = client
        .fields(ctx, db, "flat_orders")
        .await?
        .context("missing fields")?;
    ensure!(
        flat.storage.as_ref().and_then(|sd| sd.columns.as_ref()) == Some(&fields),
        "field listing mismatch"
    );
    let stats = client
        .table_statistics(ctx, db, "flat_orders", vec!["amount".into(), "note".into()])
        .await?
        .context("missing flat statistics")?;
    let flat_stats = check_stats(
        &flat.parameters,
        &stats.data,
        if named { (2, 30, 80) } else { (3, 3, 8) },
    )?;

    let table = client
        .table(ctx, db, "orders")
        .await?
        .context("missing orders")?;
    verify_location(&table.storage, &side.orders.location)?;
    let names = DATES.map(|date| format!("ds={date}"));
    let mut all = client
        .partition_names(ctx, db, "orders", None)
        .await?
        .context("missing partition names")?;
    all.sort();
    ensure!(all == names, "unexpected partition names");
    let filtered = client
        .partition_names(ctx, db, "orders", Some(vec![DATES[1].into()]))
        .await?;
    ensure!(
        filtered == Some(vec![names[1].clone()]),
        "unexpected filtered partition names"
    );
    let batch = client
        .partitions_by_names(ctx, db, "orders", &names)
        .await?
        .context("missing partitions")?;
    let stats = client
        .partition_statistics(
            ctx,
            db,
            "orders",
            vec!["amount".into(), "user_id".into()],
            names.to_vec(),
        )
        .await?
        .context("missing partition statistics")?;
    let mut partitions = Vec::new();
    let expected = if named {
        [(1, 70, 70), (3, 50, 250)]
    } else {
        [(1, 7, 7), (2, 10, 25)]
    };
    for ((name, date), bounds) in names.iter().zip(DATES).zip(expected) {
        let single = client
            .partition(ctx, db, "orders", &[date.to_owned()])
            .await?
            .context("missing single partition")?;
        let item = batch
            .get(name)
            .and_then(Option::as_ref)
            .context("missing batch partition")?;
        let location = &side.orders.partitions[name].location;
        verify_location(&single.storage, location)?;
        verify_location(&item.storage, location)?;
        let observed = check_stats(
            &single.parameters,
            stats.data.get(name).context("missing partition column")?,
            bounds,
        )?;
        partitions.push(
            json!({"name":name, "values":single.values, "location":location, "stats":observed}),
        );
    }
    ensure!(
        client
            .partition(ctx, db, "orders", &[REMOVED.to_owned()])
            .await?
            .is_none(),
        "deleted partition still visible"
    );

    let refunds = client
        .table(ctx, db, "refunds")
        .await?
        .context("missing refunds")?;
    let params = refunds.parameters.context("missing refund parameters")?;
    ensure!(
        params.get("metadata_location") == Some(&side.refunds.metadata_location)
            && params
                .get("table_type")
                .is_some_and(|kind| kind == "ICEBERG"),
        "wrong refund metadata pointer"
    );
    // The producer read this UUID from the exact metadata file addressed by HMS.
    Ok(
        json!({"catalog":side.catalog, "schema":db, "tables":tables, "flat_orders":flat_stats,
        "orders":partitions, "deleted":REMOVED, "metadata_location":side.refunds.metadata_location,
        "table_uuid":side.refunds.table_uuid}),
    )
}
