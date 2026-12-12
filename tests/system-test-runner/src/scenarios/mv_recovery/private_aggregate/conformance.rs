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
use crate::scenario::ScenarioFeatures;
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};

#[derive(Clone, Copy)]
enum ConformanceCase {
    EmptyScope,
    JoinEmptyScope,
    PresentScope,
    Avg,
    Extrema,
    FloatingExtremaRefusal,
    Hll(hll_conformance::Overload),
}

pub(in crate::scenarios::mv_recovery) struct AggregateConformance {
    case: ConformanceCase,
    fixture: Mutex<
        Option<(
            ManagedMvRestFixture,
            PublicationCatalogFixture,
            S3WriteFault,
        )>,
    >,
}

impl AggregateConformance {
    pub(in crate::scenarios::mv_recovery) fn empty_scope() -> Self {
        Self::new(ConformanceCase::EmptyScope)
    }

    pub(in crate::scenarios::mv_recovery) fn join_empty_scope() -> Self {
        Self::new(ConformanceCase::JoinEmptyScope)
    }

    pub(in crate::scenarios::mv_recovery) fn present_scope() -> Self {
        Self::new(ConformanceCase::PresentScope)
    }

    pub(in crate::scenarios::mv_recovery) fn avg() -> Self {
        Self::new(ConformanceCase::Avg)
    }

    pub(in crate::scenarios::mv_recovery) fn extrema() -> Self {
        Self::new(ConformanceCase::Extrema)
    }

    pub(in crate::scenarios::mv_recovery) fn floating_extrema_refusal() -> Self {
        Self::new(ConformanceCase::FloatingExtremaRefusal)
    }

    pub(in crate::scenarios::mv_recovery) fn hll_default() -> Self {
        Self::new(ConformanceCase::Hll(hll_conformance::Overload::Default))
    }

    pub(in crate::scenarios::mv_recovery) fn hll_explicit() -> Self {
        Self::new(ConformanceCase::Hll(hll_conformance::Overload::Explicit))
    }

    pub(in crate::scenarios::mv_recovery) fn hll_explicit_p14() -> Self {
        Self::new(ConformanceCase::Hll(hll_conformance::Overload::ExplicitP14))
    }

    fn new(case: ConformanceCase) -> Self {
        Self {
            case,
            fixture: Mutex::new(None),
        }
    }
}

impl Scenario for AggregateConformance {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.aggregate")
    }

    fn name(&self) -> &'static str {
        match self.case {
            ConformanceCase::EmptyScope => "mv/private-aggregate-conformance/empty-repair-scope",
            ConformanceCase::JoinEmptyScope => {
                "mv/private-aggregate-conformance/join-empty-repair-scope"
            }
            ConformanceCase::PresentScope => {
                "mv/private-aggregate-conformance/present-repair-scope"
            }
            ConformanceCase::Avg => "mv/private-aggregate-conformance/bigint-avg",
            ConformanceCase::Extrema => "mv/private-aggregate-conformance/integral-extrema",
            ConformanceCase::FloatingExtremaRefusal => {
                "mv/private-aggregate-conformance/floating-extrema-refusal"
            }
            ConformanceCase::Hll(overload) => overload.scenario(),
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        const LEAVES: &str = "tests/system-test-runner/src/scenarios/mv_recovery/private_aggregate";
        let (assertions, oracle) = match self.case {
            ConformanceCase::EmptyScope => {
                ("distinct_all_null.rs", Some("distinct_all_null.scala"))
            }
            ConformanceCase::JoinEmptyScope => {
                ("join_empty_scope.rs", Some("join_empty_scope.scala"))
            }
            ConformanceCase::PresentScope => {
                ("distinct_present.rs", Some("distinct_present.scala"))
            }
            ConformanceCase::Avg => ("avg_conformance.rs", Some("avg_conformance.scala")),
            ConformanceCase::Extrema => ("scoped_extrema.rs", Some("scoped_extrema.scala")),
            ConformanceCase::FloatingExtremaRefusal => ("floating_extrema_refusal.rs", None),
            ConformanceCase::Hll(_) => ("hll_conformance.rs", Some("hll_conformance.scala")),
        };
        let kind = if matches!(self.case, ConformanceCase::Hll(_)) {
            InputKind::Container
        } else {
            InputKind::Member
        };
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(WORKERS)
            .with_fixture(if oracle.is_some() {
                ScenarioFixture::PrivateRestWithSpark
            } else {
                ScenarioFixture::PrivateRest
            })
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::DuringExecution(
                "Bind the selected provider observations and its exact query results",
            ));
        declaration.owned_inputs.push(OwnedInput {
            path: format!("{LEAVES}/{assertions}"),
            kind,
        });
        if let Some(source) = oracle {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("{LEAVES}/{source}"),
                kind,
            });
        }
        if matches!(
            self.case,
            ConformanceCase::JoinEmptyScope | ConformanceCase::Hll(_)
        ) {
            declaration.with_heavy(crate::scenarios::declarations::PROVIDER_FIXTURE)
        } else {
            declaration
        }
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let rest = ManagedMvRestFixture::start_unbound(root, deadline)?;
        let catalog = PublicationCatalogFixture::start(rest.rest_uri().to_owned())?;
        let objects = S3WriteFault::start(rest.object_store_endpoint(), Duration::from_secs(30))?;
        let mut launch = rest.static_launch_with_s3(
            &root.join("catalog-snapshot"),
            MvExternallyTriggeredRefresh::CATALOG,
            catalog.uri(),
            objects.endpoint(),
        )?;
        disable_aggregate_observation_caches(&mut launch);
        let mut owned = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
        ensure!(
            owned.is_none(),
            "aggregate conformance fixture initialized twice"
        );
        *owned = Some((rest, catalog, objects));
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
        let (rest, catalog, objects) = fixture.as_ref().context("missing MV fixture")?;
        let proxy = catalog.control()?;
        let mut conn = connect(context)?;
        require_preconfigured_catalog(
            &mut conn,
            MvExternallyTriggeredRefresh::CATALOG,
            context.deadline(),
        )?;
        execute(
            context,
            &mut conn,
            "create the isolated conformance namespace",
            "CREATE SCHEMA system_mv_external.ns",
        )?;
        match self.case {
            ConformanceCase::EmptyScope => {
                distinct_all_null::verify(context, conn, rest, &proxy, objects)
            }
            ConformanceCase::JoinEmptyScope => {
                join_empty_scope::verify(context, conn, rest, &proxy, objects)
            }
            ConformanceCase::PresentScope => {
                distinct_present::verify(context, conn, rest, &proxy, objects)
            }
            ConformanceCase::Avg => avg_conformance::verify(context, conn, rest, &proxy, objects),
            ConformanceCase::Extrema => {
                scoped_extrema::verify(context, conn, rest, &proxy, objects)
            }
            ConformanceCase::FloatingExtremaRefusal => {
                floating_extrema_refusal::verify(context, conn, rest, &proxy)
            }
            ConformanceCase::Hll(overload) => {
                hll_conformance::verify(context, conn, rest, &proxy, objects, overload)
            }
        }
    }

    fn teardown(&self) -> Result<()> {
        let mut fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
        if let Some((mut rest, mut catalog, mut objects)) = fixture.take() {
            let relays =
                control_plan::with_cleanup(catalog.shutdown(), objects.shutdown().map(|_| ()));
            control_plan::with_cleanup(relays, rest.shutdown())
        } else {
            Ok(())
        }
    }
}
