// SPDX-License-Identifier: Apache-2.0

use super::rpc::{HEARTBEAT_PATH, authorization_header, raw_unary_response_until, raw_unary_until};
use super::static_catalog_placement::StaticRestCatalogs;
use crate::actors::sql::{SqlSession, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::preconfigured_catalog::PreparedRoleCatalogDirectory;
use novarocks_execution_contract::{
    CatalogManifestProgress, CatalogManifestReader, CatalogManifestRoot, VerifiedCatalogManifest,
};
use novarocks_proto::{catalog, novarocks as proto};
use novarocks_proto_codec::catalog_manifest::{
    CatalogManifestPageRequest, CatalogManifestPageResponse,
};
use novarocks_rpc_trust::RpcEndpointConnector;
use novarocks_types::identity::{BackendProcessId, FrontendProcessId};
use std::num::NonZeroUsize;
use std::path::Path;
use std::time::Instant;

#[derive(Default)]
pub(super) struct CatalogManifestPages {
    rest_catalogs: StaticRestCatalogs,
}

const MANIFEST_PATH: &str = "/novarocks.NovaRocksGrpc/FetchCatalogManifestPage";
const PAGE_BYTES: usize = 2048;
const CATALOG_COUNT: usize = 48;

impl Scenario for CatalogManifestPages {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.placement")
    }

    fn name(&self) -> &'static str {
        "membership/catalog-manifest-pages"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration =
            super::declarations::for_module("backend_membership", self.name(), true);
        declaration.impact.paths.extend([
            "novarocks/execution-contract/src/membership/catalog_manifest.rs".into(),
            "novarocks/server/frontend/src/topology/catalog_manifest/**".into(),
            "novarocks/server/frontend/src/topology/catalog_manifest.rs".into(),
            "novarocks/native-adapter/src/backend_catalog_manifest.rs".into(),
            "novarocks/proto-codec/src/catalog_manifest.rs".into(),
            "tests/system-test-runner/src/scenarios/catalog_manifest_pages.rs".into(),
            "tests/system-test-runner/src/scenarios/rpc.rs".into(),
        ]);
        declaration.basis = Some("Fresh role configuration and isolated REST warehouse");
        declaration
    }

    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &novarocks_cluster_harness::fixture_run::RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        let catalogs = (0..CATALOG_COUNT)
            .map(|ordinal| {
                self.rest_catalogs.catalog(
                    root,
                    budget,
                    &fixture_name(ordinal),
                    "manifest-warehouse",
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let fe = PreparedRoleCatalogDirectory::prepare(&root.join("manifest-fe"), &[])?;
        let large =
            PreparedRoleCatalogDirectory::prepare(&root.join("manifest-be-large"), &catalogs)?;
        let empty = PreparedRoleCatalogDirectory::prepare(&root.join("manifest-be-empty"), &[])?;
        let paging =
            format!("[runtime.native_ingress]\ncontrol_response_max_bytes = {PAGE_BYTES}\n");
        let mut launch = ScenarioLaunchConfig::default();
        launch.config_overlay.fe = Some(fe.apply_to_config(&paging)?);
        launch.config_overlay.fe_catalog_root = Some(fe.root().to_owned());
        launch.config_overlay.be = Some(empty.apply_to_config(&paging)?);
        launch.config_overlay.be_catalog_root = Some(empty.root().to_owned());
        launch
            .config_overlay
            .be_by_index
            .insert(0, large.overlay()?);
        launch
            .config_overlay
            .be_catalog_roots
            .insert(0, large.root().to_owned());
        Ok(launch)
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == 3,
            "manifest scenario requires 1FE+3BE"
        );
        let deadline = context.deadline();
        let exact = context.handle().launched_backend_topology()?;
        let old_process = exact[0].process_id.parse::<BackendProcessId>()?;
        let empty_process = exact[1].process_id.parse::<BackendProcessId>()?;
        let original = ManifestProbe::new(context, 0)?;
        let empty = ManifestProbe::new(context, 1)?;
        let old_root = original.commitment(old_process, deadline)?;
        let empty_root = empty.commitment(empty_process, deadline)?;
        ensure!(
            old_root != empty_root,
            "nonempty and empty backends advertised one root"
        );
        let expected = (0..CATALOG_COUNT).map(fixture_name).collect::<Vec<_>>();
        let (page_count, last_page, _) =
            original.read(old_process, old_root, &expected, deadline)?;
        ensure!(page_count > 1, "the fixture did not cross a page boundary");
        ensure!(
            empty.read(empty_process, empty_root, &[], deadline)?.0 == 1,
            "empty manifest used multiple pages"
        );

        context.handle().restart_be_until(0, deadline)?;
        let replacement_rows = context.handle().launched_backend_topology()?;
        let replacement = replacement_rows[0].process_id.parse::<BackendProcessId>()?;
        ensure!(
            old_process != replacement && replacement_rows[1].process_id == exact[1].process_id,
            "the designated backend process was not replaced exactly"
        );
        let probe = ManifestProbe::new(context, 0)?;
        let refused = raw_unary_response_until::<_, proto::FetchCatalogManifestPageResponse>(
            &probe.connector,
            MANIFEST_PATH,
            &probe.authorization,
            CatalogManifestPageRequest::new(old_process, old_root, last_page, page_grant())
                .to_proto(),
            deadline,
        )?;
        ensure!(
            refused.grpc_status == tonic::Code::FailedPrecondition as u16
                && refused.message.is_none(),
            "a replacement backend supplied a page for the prior process"
        );
        ensure!(
            probe.commitment(replacement, deadline)? == old_root,
            "restarting an unchanged BE altered the immutable deployment root"
        );
        ensure!(
            probe.read(replacement, old_root, &expected, deadline)?.0 == page_count,
            "the replacement manifest did not converge to the same page count"
        );

        let previous_fe = coordinator(context)?;
        context.handle().restart_fe_until(deadline)?;
        ensure!(
            coordinator(context)? != previous_fe,
            "the FE identity did not change"
        );
        let after_restart = context.handle().launched_backend_topology()?;
        ensure!(
            after_restart
                .iter()
                .zip(&replacement_rows)
                .all(|(actual, expected)| {
                    actual.process_id == expected.process_id
                        && actual.node_version == expected.node_version
                }),
            "the restarted FE did not restore the same eligible backend roster"
        );
        std::fs::write(
            context.scenario_root().join("catalog-manifest-pages.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "page_count": page_count,
                "grant_bytes": PAGE_BYTES,
                "catalog_count": CATALOG_COUNT,
                "old_backend": old_process.to_string(),
                "replacement_backend": replacement.to_string(),
                "old_process_page": "failed_precondition",
            }))?,
        )?;
        context.action("Verified multipage and empty manifests on live control ingress, exact BE replacement and FE recollection");
        Ok(())
    }
}

struct ManifestProbe {
    connector: RpcEndpointConnector,
    authorization: String,
}

impl ManifestProbe {
    fn new(context: &mut ScenarioContext, index: usize) -> Result<Self> {
        let handle = context.handle();
        let trust = handle.rpc_probe_trust()?;
        let connector = handle.rpc_probe_connector(
            handle.rpc_be_control_endpoint(index)?,
            handle.rpc_trust_mode(),
        )?;
        Ok(Self {
            connector,
            authorization: authorization_header(&trust)?,
        })
    }

    fn commitment(
        &self,
        process: BackendProcessId,
        deadline: Instant,
    ) -> Result<CatalogManifestRoot> {
        let response: proto::HeartbeatResponse = raw_unary_until(
            self.connector.clone(),
            HEARTBEAT_PATH,
            &self.authorization,
            proto::HeartbeatRequest {
                expected_process_id: Some(proto::BackendProcessId {
                    value: process.to_bytes().to_vec(),
                }),
            },
            deadline,
        )?;
        let commitment = response
            .descriptor
            .and_then(|descriptor| descriptor.catalog_manifest)
            .context("exact heartbeat omitted the catalog commitment")?;
        ensure!(
            commitment.mode == catalog::CatalogManagementMode::Static as i32,
            "manifest mode was not static"
        );
        Ok(CatalogManifestRoot::from_bytes(
            commitment
                .root
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid commitment root width"))?,
        ))
    }

    fn read(
        &self,
        process: BackendProcessId,
        root: CatalogManifestRoot,
        catalog_names: &[String],
        deadline: Instant,
    ) -> Result<(usize, u64, VerifiedCatalogManifest)> {
        let mut reader = CatalogManifestReader::new(process, root);
        for pages in 1..=catalog_names.len().max(1) {
            let offset = reader.next_offset();
            let request = CatalogManifestPageRequest::new(process, root, offset, page_grant());
            let response = raw_unary_until(
                self.connector.clone(),
                MANIFEST_PATH,
                &self.authorization,
                request.to_proto(),
                deadline,
            )?;
            let response = CatalogManifestPageResponse::parse_for_request(response, request)?;
            match reader.accept_page(response.page())? {
                CatalogManifestProgress::NeedPage(next) => reader = next,
                CatalogManifestProgress::Verified(manifest) => {
                    ensure!(
                        manifest
                            .handles()
                            .iter()
                            .map(|handle| handle.catalog_name().as_str())
                            .eq(catalog_names.iter().map(String::as_str)),
                        "unexpected catalog handles: {:?}",
                        manifest.handles()
                    );
                    return Ok((pages, offset, manifest));
                }
            }
        }
        anyhow::bail!("manifest did not finish within the bounded fixture page count")
    }
}

pub(super) fn read_single_static_catalog(
    context: &mut ScenarioContext,
    index: usize,
    process: BackendProcessId,
    catalog: &str,
) -> Result<novarocks_spi::connector::CatalogHandle> {
    let deadline = context.deadline();
    let probe = ManifestProbe::new(context, index)?;
    let committed = probe.commitment(process, deadline)?;
    let (_, _, manifest) = probe.read(process, committed, &[catalog.to_owned()], deadline)?;
    let [handle] = manifest.handles() else {
        anyhow::bail!("expected one verified catalog handle for {catalog}");
    };
    Ok(handle.clone())
}

fn coordinator(context: &ScenarioContext) -> Result<FrontendProcessId> {
    let mut session =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    let result = session.execute("SELECT node_id FROM system.runtime.nodes WHERE coordinator")?;
    let [row] = result.rows.as_slice() else {
        anyhow::bail!("expected one exact FE coordinator row");
    };
    let [TrinoValue::Text(node_id)] = row.as_slice() else {
        anyhow::bail!("coordinator did not expose its exact process identity");
    };
    Ok(node_id.parse()?)
}

fn fixture_name(ordinal: usize) -> String {
    format!("manifest_catalog_{ordinal:02}")
}

fn page_grant() -> NonZeroUsize {
    NonZeroUsize::new(PAGE_BYTES).expect("positive manifest fixture budget")
}
