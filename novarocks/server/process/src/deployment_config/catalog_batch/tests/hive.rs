// SPDX-License-Identifier: Apache-2.0

//! A binary peer checks the installed catalog at the actual HMS boundary.
//! Reply fields come from the HMS IDL, independently of the generated client.
use super::super::{CatalogName, ClusterRole, PreparedCatalogDeployment, PreparedRoleCatalog};
use super::{missing, prepare_plugins_and_catalogs, role_directory, write};
use novarocks_catalog::connector::schema_creation::load_coordinator_table_async;
use novarocks_connector_api::connector::read_stack::ConnectorSession;
use novarocks_connector_api::connector::{
    ConnectorCatalogControlFactory, ConnectorControlRoleBindingFactory, ConnectorRequestContext,
    ConnectorTableRequest, ConnectorTableResolution, MaterializationContext,
};
use novarocks_connector_types::ConnectorValue;
use novarocks_connector_types::{ConnectorIdentity, ConnectorTableIdentity, OperationIdentity};
use novarocks_resource_api::stop::StopSource;
use novarocks_scalar_types::{TemporalPrecision, TemporalType, ValueKind};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn text(value: &str) -> Vec<u8> {
    [
        (value.len() as i32).to_be_bytes().as_slice(),
        value.as_bytes(),
    ]
    .concat()
}
fn field(id: u8, value: &str) -> Vec<u8> {
    [vec![11, 0, id], text(value)].concat()
}
fn header(method: &str, kind: u8, seq: u8) -> Vec<u8> {
    [vec![128, 1, 0, kind], text(method), vec![0, 0, 0, seq]].concat()
}
async fn serve(peer: &TcpListener, service: &str, catalog: &str, name: &str) {
    let (mut socket, _) = peer.accept().await.unwrap();
    let init = [
        header("set_ugi", 1, 1),
        field(1, service),
        vec![15, 0, 2, 11, 0, 0, 0, 0, 0],
    ]
    .concat();
    let mut request = vec![0; init.len()];
    socket.read_exact(&mut request).await.unwrap();
    assert_eq!(request, init);
    socket
        .write_all(&[header("set_ugi", 2, 1), vec![15, 0, 0, 11, 0, 0, 0, 0, 0]].concat())
        .await
        .unwrap();

    let call = [
        header("get_table_req", 1, 2),
        vec![12, 0, 1],
        field(1, "sales"),
        field(2, name),
        vec![12, 0, 3, 15, 0, 1, 8, 0, 0, 0, 1, 0, 0, 0, 2, 0],
        field(4, catalog),
        vec![0, 0],
    ]
    .concat();
    let mut request = vec![0; call.len()];
    socket.read_exact(&mut request).await.unwrap();
    assert_eq!(request, call);
    // StorageDescriptor.cols, followed by the partition key ds.
    let reply = [
        header("get_table_req", 2, 2),
        vec![12, 0, 0, 12, 0, 1],
        field(1, name),
        field(2, "sales"),
        vec![12, 0, 7, 15, 0, 1, 12, 0, 0, 0, 1],
        field(1, "created"),
        field(2, "timestamp"),
        vec![0, 0],
        vec![15, 0, 8, 12, 0, 0, 0, 1],
        field(1, "ds"),
        field(2, "timestamp"),
        vec![0],
        field(12, "EXTERNAL_TABLE"),
        field(17, catalog),
        vec![0, 0, 0],
    ]
    .concat();
    socket.write_all(&reply).await.unwrap();
    assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn installed_hive_catalog_keeps_service_identity_separate_from_sql_callers() {
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let stop = StopSource::new();
    for (catalog, service) in [("east", "warehouse_reader"), ("west", "archive_reader")] {
        write(
            root.path(),
            "role/catalog/shop.properties",
            &format!(
                "connector.name=hive\nhive.metastore.uri=thrift://{}\nhive.metastore.username={service}\nhive.metastore.thrift.catalog-name={catalog}\nhive.metastore.thrift.client.max-retries=0\n",
                peer.local_addr().unwrap()
            ),
        );
        let mut directory =
            role_directory(root.path(), ClusterRole::Coordinator, "", true, missing).unwrap();
        let deployment = prepare_plugins_and_catalogs(&mut directory).unwrap();
        let properties = deployment
            .static_desired_state_snapshot()
            .unwrap()
            .unwrap()
            .catalog_properties()
            .unwrap()
            .remove(0);
        let PreparedCatalogDeployment::Static(entries) = deployment else {
            panic!("static")
        };
        let shop = CatalogName::parse("shop").unwrap();
        let PreparedRoleCatalog::Hive {
            configuration,
            handle,
            ..
        } = &entries[&shop]
        else {
            panic!("Hive")
        };
        let mut factory = novarocks_hive::role::Factory::default();
        factory
            .catalogs
            .insert(handle.clone(), configuration.clone());
        factory.policies.insert(
            handle.clone(),
            Arc::new(novarocks_access_control_rules::AllowAll),
        );
        let p = factory.normalize_and_validate(properties).unwrap();
        let installed = factory
            .materialize(p, MaterializationContext::new(deadline))
            .await
            .unwrap();
        assert!(installed.read().is_none() && installed.write().is_none());
        let metadata = installed.control().metadata();
        for (user, name) in [
            ("alice", "orders"),
            ("bob", "orders"),
            ("bob", "orders$properties"),
            ("bob", "orders$partitions"),
        ] {
            let context = ConnectorRequestContext::try_new(
                deadline,
                stop.view(),
                OperationIdentity::Statement(
                    ConnectorIdentity::new(user, vec!["sql-group".to_owned()]).unwrap(),
                ),
            )
            .unwrap();
            let expected_runtime = installed.control().control_runtime_id();
            let expected_epoch = installed.control().incarnation();
            let session = ConnectorSession::try_new(
                "hive-discovery",
                user,
                "UTC",
                "en-US",
                std::time::SystemTime::now(),
            )
            .unwrap();
            let context = context.with_statement_session(
                session,
                Arc::new(move |key, runtime| {
                    assert_eq!(key.incarnation, expected_epoch);
                    assert_eq!(runtime, expected_runtime);
                    if user == "bob" {
                        std::collections::BTreeMap::from([(
                            "timestamp_precision".into(),
                            ConnectorValue::Varchar("NANOSECONDS".into()),
                        )])
                    } else {
                        Default::default()
                    }
                }),
            );
            let request = ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: shop.clone(),
                    namespace: "sales".into(),
                    table: name.into(),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context,
            };
            let (result, ()) = tokio::time::timeout_at(deadline.into(), async {
                tokio::join!(
                    load_coordinator_table_async(metadata.as_ref(), request),
                    serve(&peer, service, catalog, "orders")
                )
            })
            .await
            .unwrap();
            let table = result.unwrap();
            let facts = &table.planning_facts;
            assert_eq!(table.identity.table.as_ref(), name);
            if name == "orders" {
                use novarocks_connector_types::{
                    ConnectorTableColumnRole, ConnectorTableColumnVisibility,
                };
                assert!(facts.connector_column_source().is_none());
                assert_eq!(
                    table
                        .schema()
                        .fields()
                        .iter()
                        .skip(2)
                        .map(|f| f.name().as_str())
                        .collect::<Vec<_>>(),
                    ["$path", "$file_size", "$file_modified_time", "$partition"]
                );
                assert!(
                    facts.column_facts()[2..]
                        .iter()
                        .all(
                            |fact| fact.visibility() == ConnectorTableColumnVisibility::Hidden
                                && fact.role() == ConnectorTableColumnRole::FileMetadata
                        )
                );
                assert_eq!(table.schema().field(0).name(), "created");
                let bindings = table.execution_schema().bindings();
                let timestamp = |digits| {
                    ValueKind::Temporal(TemporalType::Timestamp(
                        TemporalPrecision::new(digits).unwrap(),
                    ))
                };
                assert_eq!(
                    bindings[0].value_type().kind(),
                    &timestamp(if user == "bob" { 9 } else { 3 })
                );
                assert_eq!(bindings[1].value_type().kind(), &timestamp(3));
                assert_eq!(table.schema().field(1).name(), "ds");
            } else {
                assert_eq!(
                    facts.connector_column_source().map(AsRef::as_ref),
                    Some("orders")
                );
                if name == "orders$partitions" {
                    assert_eq!(table.schema().fields().len(), 1);
                    assert_eq!(table.schema().field(0).name(), "ds");
                    assert_eq!(
                        table.execution_schema().bindings()[0].value_type().kind(),
                        &ValueKind::Temporal(TemporalType::Timestamp(
                            TemporalPrecision::new(3).unwrap()
                        ))
                    );
                } else {
                    assert!(table.schema().fields().is_empty());
                }
            }
        }
    }
}

#[test]
fn storage_is_role_local_and_independent_of_metastore_authentication() {
    use novarocks_storage_deployment::S3DeploymentAuthority;
    let dir = tempfile::tempdir().unwrap();
    let prepare = |role, extra: &str| {
        write(
            dir.path(),
            "role/catalog/shop.properties",
            &format!("connector.name=hive\nhive.metastore.uri=thrift://hms:9083\n{extra}"),
        );
        let mut input = role_directory(dir.path(), role, "", true, move |key| match (role, key) {
            (ClusterRole::Coordinator, "ACCESS") => Some("list-only".into()),
            (ClusterRole::Worker, "ACCESS") => Some("read-only".into()),
            (_, "SECRET") => Some("private-canary".into()),
            _ => None,
        })
        .unwrap();
        prepare_plugins_and_catalogs(&mut input)
    };
    let config = "fs.native-s3.enabled=true\ns3.endpoint=http://objects.invalid:9000\ns3.region=us-east-1\ns3.path-style-access=true\ns3.aws-access-key=${ENV:ACCESS}\ns3.aws-secret-key=${ENV:SECRET}\n";
    let mut roots = Vec::new();
    for (role, access) in [
        (ClusterRole::Coordinator, "list-only"),
        (ClusterRole::Worker, "read-only"),
    ] {
        let installed = prepare(role, config).unwrap();
        roots.push(installed.manifest().unwrap().root().to_owned());
        let PreparedCatalogDeployment::Static(entries) = installed else {
            panic!("static")
        };
        let PreparedRoleCatalog::Hive {
            storage: Some(storage),
            ..
        } = &entries[&CatalogName::parse("shop").unwrap()]
        else {
            panic!("storage")
        };
        assert_eq!(storage.role(), role);
        let S3DeploymentAuthority::Static(material) = storage.authority() else {
            panic!("static credentials")
        };
        assert!(material.access_key_id.expose_secret() == access);
        for bad in [
            "s3.aws-access-key=private-canary",
            "fs.s3.enabled=true\ns3.aws-secret-key=private-canary",
            "fs.s3.enabled=true\ns3.session-token=private-canary",
            "fs.s3.enabled=true\nfs.native-s3.enabled=true",
            "fs.s3.enabled=true\ns3.storage-protocol=oss",
        ] {
            let error = prepare(role, bad).err().expect("invalid storage property");
            assert!(!format!("{error:#}").contains("private-canary"));
        }
    }
    assert_eq!(roots[0], roots[1]);
    let changed = prepare(
        ClusterRole::Worker,
        &config.replace("objects.invalid", "other.invalid"),
    )
    .unwrap();
    assert_ne!(changed.manifest().unwrap().root(), roots[0]);
}

#[test]
fn hive_extension_freezes_both_role_scopes_for_the_same_public_catalog() {
    use novarocks_storage_deployment::S3DeploymentAuthority;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(
        root,
        "role/catalog/shop.properties",
        "connector.name=hive\nhive.metastore.uri=thrift://hms:9083\nfs.s3.enabled=true\ns3.region=cn-beijing\ns3.endpoint=https://oss-cn-beijing.aliyuncs.com\n",
    );
    write(
        root,
        "role/novarocks/catalog-extensions/shop.properties",
        "s3.storage-protocol=oss\ns3.credential-source=aliyun-ecs-ram-role\ns3.role-name=reader\ns3.metadata.scope-prefixes-file=meta.json\ns3.data.scope-prefixes-file=data.json\n",
    );
    write(
        root,
        "role/novarocks/catalog-extensions/meta.json",
        r#"["s3://warehouse/meta/"]"#,
    );
    let load = |role, prefix: &str| {
        write(
            root,
            "role/novarocks/catalog-extensions/data.json",
            &format!(r#"["s3://warehouse/{prefix}/"]"#),
        );
        let mut input = role_directory(root, role, "", true, missing).unwrap();
        let installed = prepare_plugins_and_catalogs(&mut input).unwrap();
        let manifest = installed.manifest().unwrap();
        let PreparedCatalogDeployment::Static(entries) = installed else {
            panic!("static")
        };
        let PreparedRoleCatalog::Hive {
            storage: Some(storage),
            ..
        } = &entries[&CatalogName::parse("shop").unwrap()]
        else {
            panic!("storage")
        };
        assert!(matches!(storage.authority(), S3DeploymentAuthority::Ecs(_)));
        manifest.root().to_owned()
    };
    let first = load(ClusterRole::Coordinator, "data");
    assert_eq!(first, load(ClusterRole::Worker, "data"));
    assert_ne!(first, load(ClusterRole::Coordinator, "changed"));
}
