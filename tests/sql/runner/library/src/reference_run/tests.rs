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

use super::*;
use novarocks_test_trino_client::{Column, StatementResult, TypeSignature};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;

const CONTAINER: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

/// Serves `/v1/info` and answers every statement with one column of catalogs.
/// The accepting thread ends with the test process.
fn trino_server(catalogs: &[&str]) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let rows = catalogs.iter().map(|name| [name]).collect::<Vec<_>>();
    let statement = serde_json::json!({
        "id": "q", "infoUri": format!("http://127.0.0.1:{port}/ui/q"),
        "columns": [{"name": "Catalog", "type": "varchar", "typeSignature": {
            "rawType": "varchar", "arguments": [{"kind": "LONG", "value": 2147483647}]}}],
        "data": rows, "stats": {"state": "FINISHED"},
    })
    .to_string();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header.trim().is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            reader.read_exact(&mut vec![0; length]).unwrap();
            let body = if request.starts_with("GET /v1/info ") {
                r#"{"nodeVersion":{"version":"999-other"},"starting":false}"#
            } else {
                &statement
            };
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    port
}

/// Stand-ins for `trino_run.py` and the Docker CLI over one state directory.
struct FakeTools(tempfile::TempDir);

impl FakeTools {
    fn new(health: &str, port: u16) -> Self {
        novarocks_test_support::ensure_run_retention(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let fake = Self(tempfile::tempdir().unwrap());
        fake.write(
            "helper.sh",
            r#"state=$(dirname "$0")
echo "$*" >> "$state/calls"
if [ "$1" = stop ]; then
    [ ! -e "$state/stop-fails" ] || { echo "original stop failure" >&2; exit 1; }
    exit 0
fi
while [ "$#" -gt 0 ]; do
    if [ "$1" = --config-dir ] && [ -d "$2/catalog" ] && [ -f "$state/capture-catalogs" ]; then
        cp -R "$2/catalog" "$state/catalog"
    fi
    if [ "$1" = --cidfile ] && [ ! -e "$state/never-created" ]; then
        cp "$state/id" "$2"
    fi
    shift
done
[ ! -e "$state/start-fails" ] || { echo "original start failure" >&2; exit 1; }
cat "$state/id"
"#,
        );
        fake.write(
            "docker.sh",
            r#"state=$(dirname "$0")
case "$*" in
    *Health*) cat "$state/health" ;;
    *) cat "$state/ports" ;;
esac
"#,
        );
        fake.write("id", CONTAINER);
        fake.write("health", health);
        fake.write(
            "ports",
            &format!(r#"[{{"HostIp":"127.0.0.1","HostPort":"{port}"}}]"#),
        );
        fake
    }

    fn write(&self, name: &str, content: &str) {
        std::fs::write(self.0.path().join(name), content).unwrap();
    }

    fn start(&self) -> Result<ReferenceRun> {
        self.start_for(Path::new("/repository"), true, None)
    }

    fn start_for(
        &self,
        root: &Path,
        rest: bool,
        hive: Option<&crate::hive_input::PreparedInput>,
    ) -> Result<ReferenceRun> {
        let script = |name: &str| vec!["sh".into(), self.0.path().join(name).into()];
        let health_timeout = Duration::from_millis(500);
        ReferenceRun::start_with(
            Tools {
                helper: script("helper.sh"),
                docker: script("docker.sh"),
                launch_timeout: Duration::from_secs(20),
                health_timeout,
                // A permanently starting fake needs one retry. Leave time to
                // spawn its monitor instead of polling up to the deadline.
                health_interval: health_timeout / 2,
            },
            root,
            rest.then_some(Path::new("/fixture/env.sh")),
            &image(Some("sha256:bound")),
            None,
            hive,
        )
    }

    fn calls(&self) -> Vec<String> {
        std::fs::read_to_string(self.0.path().join("calls"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// Exactly one stop, addressed to the created container.
    fn assert_stopped_once(&self) {
        let calls = self.calls();
        let stops = calls
            .iter()
            .filter(|call| call.starts_with("stop "))
            .collect::<Vec<_>>();
        assert_eq!(stops.len(), 1, "{calls:?}");
        assert!(stops[0].contains(&format!("--container {CONTAINER}")));
        assert!(stops[0].contains("--env-file /fixture/env.sh"));
    }
}

fn image(image_id: Option<&str>) -> TrinoImageRef {
    TrinoImageRef {
        alias: "reference-alias".into(),
        image_id: image_id.map(str::to_owned),
        version: "declared".into(),
    }
}

fn names(values: &[&str]) -> BTreeSet<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

#[test]
fn image_binding_keeps_the_declaration_and_adds_the_observed_id() {
    let declared = || ResolvedReference {
        trino_image: Some(image(None)),
        ..Default::default()
    };
    let bound = bind_image(declared(), |alias| {
        assert_eq!(alias, "reference-alias");
        Ok("sha256:bound".into())
    })
    .unwrap();
    assert_eq!(bound, image(Some("sha256:bound")));

    let missing = bind_image(declared(), |_| {
        Err(anyhow!("absent locally").context(InputCategory("missing_input")))
    })
    .unwrap_err();
    let message = format!("{missing:#}");
    assert!(message.contains("reference-alias"), "{message}");
    assert!(message.contains(PROVISION_IMAGE), "{message}");
    assert!(message.contains("absent locally"), "{message}");
    // Preflight classifies the failure through the original category.
    assert_eq!(
        missing.downcast_ref::<InputCategory>().unwrap().0,
        "missing_input"
    );

    let service = bind_image(declared(), |_| {
        Err(anyhow!("DockerUnavailable").context(InputCategory("service")))
    })
    .unwrap_err();
    assert!(!format!("{service:#}").contains(PROVISION_IMAGE));
}

#[test]
fn started_reference_records_its_identity_and_stops_the_exact_container() {
    let fake = FakeTools::new("healthy", trino_server(&["ice_rest", "system"]));
    let run = fake.start().unwrap();
    assert_eq!(
        serde_json::to_value(run.identity()).unwrap(),
        serde_json::json!({
            "image_id": "sha256:bound", "container_id": CONTAINER, "version": "999-other"
        })
    );
    let start = &fake.calls()[0];
    for argument in [
        "start --publish-http",
        "--image sha256:bound",
        "--env-file /fixture/env.sh",
        "--config-dir /repository/docker/iceberg-rest/reference-trino",
        "--name nr-sql-reference-",
    ] {
        assert!(start.contains(argument), "{start}");
    }
    run.require_catalogs(&names(&["ice_rest"])).unwrap();
    let error = run
        .require_catalogs(&names(&["ice_hms", "ice_rest", "ice_ssb"]))
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "reference Trino lacks required catalogs: ice_hms, ice_ssb"
    );
    assert_eq!(
        serde_json::to_value(run.stop().unwrap()).unwrap(),
        serde_json::json!({"reference": "removed", "container_id": CONTAINER})
    );
    fake.assert_stopped_once();
}

#[test]
fn hive_uses_the_shared_network_but_installs_rest_only_when_selected() {
    let mut input = crate::hive_input::tests::prepared();
    input.env_file = Some("/fixture/env.sh".into());
    for rest in [false, true] {
        let fake = FakeTools::new("healthy", trino_server(&["hive", "hive_named"]));
        let root = fake.0.path();
        let template = root.join(CONFIG_DIRECTORY).join("catalog");
        std::fs::create_dir_all(&template).unwrap();
        std::fs::write(
            template.join("ice_rest.properties"),
            "connector.name=iceberg",
        )
        .unwrap();
        fake.write("capture-catalogs", "");
        let run = fake.start_for(root, rest, Some(&input)).unwrap();
        let start = &fake.calls()[0];
        assert_eq!(start.contains("--without-rest"), !rest);
        assert!(start.contains("--env-file /fixture/env.sh"));
        let catalog = root.join("catalog");
        assert!(catalog.join("hive.properties").is_file());
        assert!(catalog.join("hive_named.properties").is_file());
        assert_eq!(catalog.join("ice_rest.properties").exists(), rest);
        assert!(
            run.require_hive(&input)
                .unwrap_err()
                .to_string()
                .contains("Trino 484")
        );
        run.stop().unwrap();
        fake.assert_stopped_once();
    }
}

#[test]
fn attached_catalog_names_alone_cannot_establish_a_hive_reference() {
    let port = trino_server(&["hive", "hive_named"]);
    let run = ReferenceRun::connect(&format!("http://127.0.0.1:{port}")).unwrap();
    run.require_catalogs(&names(&["hive", "hive_named"]))
        .unwrap();
    let error = run
        .require_hive(&crate::hive_input::tests::prepared())
        .unwrap_err();
    assert!(error.to_string().contains("Trino 484"));
    assert_eq!(run.stop().unwrap(), ReferenceExit::NotOwned);
}

#[test]
fn dropping_a_started_reference_stops_it() {
    let fake = FakeTools::new("healthy", trino_server(&[]));
    drop(fake.start().unwrap());
    fake.assert_stopped_once();
}

#[test]
fn every_failure_after_creation_stops_the_container() {
    let port = trino_server(&[]);
    // The helper reports a failure although the container exists.
    let created = FakeTools::new("healthy", port);
    created.write("start-fails", "");
    let error = format!("{:#}", created.start().unwrap_err());
    assert!(error.contains("original start failure"), "{error}");
    created.assert_stopped_once();

    let unhealthy = FakeTools::new("starting", port);
    let error = format!("{:#}", unhealthy.start().unwrap_err());
    assert!(error.contains("did not become healthy"), "{error}");
    unhealthy.assert_stopped_once();

    let exposed = FakeTools::new("healthy", port);
    exposed.write("ports", r#"[{"HostIp":"0.0.0.0","HostPort":"8080"}]"#);
    let error = format!("{:#}", exposed.start().unwrap_err());
    assert!(error.contains("one published loopback port"), "{error}");
    exposed.assert_stopped_once();
}

#[test]
fn a_failure_before_creation_has_nothing_to_stop() {
    let fake = FakeTools::new("healthy", 1);
    fake.write("never-created", "");
    fake.write("start-fails", "");
    let error = format!("{:#}", fake.start().unwrap_err());
    assert!(error.contains("original start failure"), "{error}");
    assert_eq!(fake.calls().len(), 1);
}

#[test]
fn stop_failures_are_reported_alone_and_beside_the_original_failure() {
    let fake = FakeTools::new("healthy", trino_server(&[]));
    let run = fake.start().unwrap();
    fake.write("stop-fails", "");
    let error = format!("{:#}", run.stop().unwrap_err());
    assert!(error.contains("original stop failure"), "{error}");
    assert!(error.contains(CONTAINER), "{error}");
    fake.assert_stopped_once();

    let fake = FakeTools::new("starting", 1);
    fake.write("stop-fails", "");
    let error = format!("{:#}", fake.start().unwrap_err());
    assert!(error.contains("did not become healthy"), "{error}");
    assert!(error.contains("original stop failure"), "{error}");
    fake.assert_stopped_once();
}

#[test]
fn connected_reference_is_recorded_and_never_owned() {
    let port = trino_server(&["ice_rest"]);
    let url = format!("http://127.0.0.1:{port}");
    let run = ReferenceRun::connect(&format!("{url}/")).unwrap();
    // The server reports a version other than the declared one.
    assert_eq!(
        serde_json::to_value(run.identity()).unwrap(),
        serde_json::json!({"url": url, "version": "999-other"})
    );
    run.require_catalogs(&names(&["ice_rest"])).unwrap();
    assert!(run.container.is_none());
    assert_eq!(run.stop().unwrap(), ReferenceExit::NotOwned);

    for invalid in [
        "127.0.0.1:8080",
        "https://127.0.0.1:8080",
        "http://name:secret@127.0.0.1:8080",
        "http://127.0.0.1:8080/ui",
    ] {
        let error = format!("{:#}", ReferenceRun::connect(invalid).unwrap_err());
        assert!(error.contains("http://host:port"), "{error}");
    }
}

#[test]
fn client_connection_keeps_the_logical_session_and_drops_the_builtin_catalog() {
    let run = ReferenceRun {
        host: "127.0.0.1".into(),
        port: 18080,
        identity: ReferenceIdentity::Connected {
            url: "http://127.0.0.1:18080".into(),
            version: "declared".into(),
        },
        container: None,
    };
    let mut logical = ConnectionConfig {
        time_zone: "Asia/Shanghai".into(),
        host: "target".into(),
        port: "1".into(),
        user: "root".into(),
        catalog: Some("ice_rest".into()),
        db: Some("case_schema".into()),
    };
    let actual = run.client_connection(&logical);
    assert_eq!(
        (actual.host.as_str(), actual.port.as_str()),
        ("127.0.0.1", "18080")
    );
    assert_eq!(
        (actual.time_zone.as_str(), actual.user.as_str()),
        ("Asia/Shanghai", "root")
    );
    assert_eq!(actual.catalog.as_deref(), Some("ice_rest"));
    assert_eq!(actual.db.as_deref(), Some("case_schema"));

    logical.catalog = Some("default_catalog".into());
    let actual = run.client_connection(&logical);
    assert_eq!((actual.catalog, actual.db), (None, None));
}

#[test]
fn cleaning_one_side_leaves_the_other_side_and_both_ready_schemas() {
    use crate::fixture_context::{RunNames, cleanup_shared_namespaces};
    let (target, reference) = (fresh_run_id(), fresh_run_id());
    assert_ne!(target, reference);
    assert!(!target.starts_with(&reference) && !reference.starts_with(&target));

    let side = |run: &str| {
        let ready = RunNames::prepare(run, &BTreeMap::new())
            .unwrap()
            .ready_schema(0)
            .unwrap();
        (format!("{run}_d0000"), ready)
    };
    let (target_case, target_ready) = side(&target);
    let (reference_case, reference_ready) = side(&reference);
    let schemas = [
        &target_case,
        &target_ready,
        &reference_case,
        &reference_ready,
    ];
    for (run, own_case, own_ready) in [
        (&target, &target_case, &target_ready),
        (&reference, &reference_case, &reference_ready),
    ] {
        let mut dropped = Vec::new();
        let observations = cleanup_shared_namespaces(
            run,
            &BTreeSet::from([own_ready.clone()]),
            &BTreeMap::from([("rest".into(), "ice_rest".into())]),
            |sql| {
                if sql.starts_with("DROP") {
                    dropped.push(sql.to_owned());
                    return Ok(Vec::new());
                }
                Ok(vec![schema_listing(&schemas)])
            },
        );
        assert_eq!(observations.len(), 1);
        assert_eq!(
            dropped,
            [format!(
                r#"DROP SCHEMA IF EXISTS "ice_rest"."{own_case}" CASCADE"#
            )]
        );
    }
}

fn schema_listing(schemas: &[&String]) -> StatementResult {
    StatementResult {
        columns: vec![Column {
            name: "Schema".into(),
            type_name: "varchar".into(),
            type_signature: TypeSignature {
                raw_type: "varchar".into(),
                arguments: vec![],
            },
        }],
        rows: schemas
            .iter()
            .map(|schema| vec![TrinoValue::Text((*schema).clone())])
            .collect(),
        query_id: "listing".into(),
        pages: 1,
        update_type: None,
        update_count: None,
        terminal_stats: None,
    }
}

#[test]
fn catalog_needs_follow_the_effective_conditions() {
    use crate::suite_manifest::{DatasetName, PreparedDatasetRequirement};
    let mut case = CaseRequirements::default();
    assert_eq!(catalog_needs(&case), CatalogNeeds::default());

    // The built-in NovaRocks catalog is no reference requirement.
    case.conditions.default_catalog = Some("default_catalog".into());
    assert_eq!(catalog_needs(&case), CatalogNeeds::default());

    case.conditions.catalogs = Some(vec![CatalogPurpose::RestAddFiles, CatalogPurpose::Hms]);
    case.conditions.default_catalog = Some("ice_rest".into());
    case.conditions.prepared_dataset = Some(PreparedDatasetRequirement {
        dataset: DatasetName::TpcH,
        scale: "1".into(),
    });
    assert_eq!(
        catalog_needs(&case),
        CatalogNeeds {
            needed: names(&["ice_hms", "ice_rest", "ice_rest_add_files", "ice_tpch"]),
            unprovided: names(&["ice_hms"]),
        }
    );
}

#[test]
fn ordinary_hive_has_no_implicit_rest_requirement() {
    let mut case = CaseRequirements::default();
    case.conditions.hive_prepared_input = Some(true);
    assert!(!case.requires_rest());
    assert_eq!(
        catalog_needs(&case),
        CatalogNeeds {
            needed: names(&["hive", "hive_named"]),
            unprovided: BTreeSet::new(),
        }
    );
    case.conditions.catalogs = Some(vec![CatalogPurpose::RestAddFiles]);
    assert!(case.requires_rest());
    assert_eq!(
        catalog_needs(&case).needed,
        names(&["hive", "hive_named", "ice_rest_add_files"])
    );
}

#[test]
fn provided_catalogs_are_exactly_the_configured_ones() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(4)
        .unwrap();
    let configured = std::fs::read_dir(root.join(CONFIG_DIRECTORY).join("catalog"))
        .unwrap()
        .map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            name.strip_suffix(".properties").unwrap().to_owned()
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        configured,
        names(&PROVIDED_CATALOGS.map(CatalogPurpose::name))
    );
}

#[test]
fn mysql_reference_config_keeps_the_template_and_rest_catalogs_separate() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("template");
    std::fs::create_dir_all(source.join("catalog")).unwrap();
    std::fs::write(source.join("jvm.config"), "-Xmx1G\n").unwrap();
    std::fs::write(
        source.join("catalog/ice_rest.properties"),
        "connector.name=iceberg",
    )
    .unwrap();
    let catalog = crate::mysql::Catalogs {
        network: "mysql-test",
        properties: BTreeMap::from([(
            "mysql",
            BTreeMap::from([("connector.name".into(), "mysql".into())]),
        )]),
    };
    for rest in [false, true] {
        let output = root.path().join(if rest { "both" } else { "mysql" });
        create_config(&source, &output, rest, Some(&catalog), None).unwrap();
        assert_eq!(output.join("catalog/ice_rest.properties").exists(), rest);
        assert!(output.join("catalog/mysql.properties").exists());
        assert!(
            std::fs::read_to_string(output.join("jvm.config"))
                .unwrap()
                .contains("-Duser.timezone=UTC")
        );
    }
    assert!(!source.join("catalog/mysql.properties").exists());
    assert_eq!(
        std::fs::read_to_string(source.join("jvm.config")).unwrap(),
        "-Xmx1G\n"
    );
}

#[test]
fn reciprocal_and_direct_pairs_use_isolated_hms_batches() {
    let mut case = CaseRequirements::default();
    case.conditions.hive_prepared_input = Some(true);
    let batch = |mode| {
        let mut case = case.clone();
        case.conditions.hive_iceberg = Some(mode);
        assert!(!case.requires_rest());
        assert_eq!(
            catalog_needs(&case),
            CatalogNeeds {
                needed: names(&["hive", "iceberg", "hive_named", "iceberg_named"]),
                unprovided: BTreeSet::new()
            }
        );
        crate::run_variant::offline_fixture_label(&case)
    };
    assert_ne!(
        batch(crate::hive_input::Mixed::Direct),
        batch(crate::hive_input::Mixed::Both)
    );
}
