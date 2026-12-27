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
use novarocks_connector_api::connector::ConnectorPlanningContext;
use novarocks_connector_api::connector::read_stack::ConnectorReadRequestControl;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_query::statement_error::StatementError;
use std::sync::atomic::{AtomicUsize, Ordering};

struct OriginalReadFactory {
    selected: SharedDependency,
    visits: AtomicUsize,
}
impl ConnectorReadRequestControlFactory for OriginalReadFactory {
    fn visit_planning_dependencies(
        &self,
        visit: &mut dyn FnMut(&SharedDependency) -> Result<(), ConnectorError>,
    ) -> Result<(), ConnectorError> {
        self.visits.fetch_add(1, Ordering::SeqCst);
        visit(&self.selected)
    }
    fn for_planning(
        &self,
        _: &ConnectorPlanningContext,
    ) -> Result<ConnectorReadRequestControl, ConnectorError> {
        panic!(
            "no request control or physical preparation before original binding and child admission"
        )
    }
}
fn selected_factory() -> OriginalReadFactory {
    let selected = url::Url::parse("http://actual-read-catalog.example:8181/v1").unwrap();
    OriginalReadFactory {
        selected: SharedDependency::Network(
            novarocks_resource_api::NetworkServiceOrigin::from_selected_url(&selected).unwrap(),
        ),
        visits: AtomicUsize::new(0),
    }
}

#[test]
fn factory_refusal_keeps_original_connector_source_and_fact_in_the_same_binding() {
    use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};
    struct RefusingFactory {
        error: ConnectorError,
        visits: AtomicUsize,
    }
    impl ConnectorReadRequestControlFactory for RefusingFactory {
        fn visit_planning_dependencies(
            &self,
            _: &mut dyn FnMut(&SharedDependency) -> Result<(), ConnectorError>,
        ) -> Result<(), ConnectorError> {
            self.visits.fetch_add(1, Ordering::SeqCst);
            Err(self.error.clone())
        }
        fn for_planning(
            &self,
            _: &ConnectorPlanningContext,
        ) -> Result<ConnectorReadRequestControl, ConnectorError> {
            panic!("a refused original factory cannot dispatch a read")
        }
    }
    // Deliberately distinct outer kind: only the original producer fact may
    // choose Control, never a facade label or the resulting diagnostic.
    let error = ConnectorError::from_domain(
        ConnectorErrorKind::ResourceExhausted,
        StatementError::Cancelled(novarocks_query_admission::CancellationReason::Requested),
    );
    let cause = std::error::Error::source(&error)
        .and_then(|source| source.downcast_ref::<SharedFailureCause>())
        .unwrap()
        .clone();
    let factory = RefusingFactory {
        error,
        visits: AtomicUsize::new(0),
    };
    let refusal = planning_dependencies(&factory).unwrap_err();
    assert_eq!(refusal.fact(), Some(cause.failure_fact()));
    assert_eq!(refusal.fact().unwrap().class(), FailureClass::Control);
    let same = refusal
        .into_original_cause()
        .expect("actual producer failure");
    assert_eq!(same, cause);
    assert_eq!(factory.visits.load(Ordering::SeqCst), 1);
}

#[test]
fn planning_reads_only_the_original_selected_factory() {
    let factory = selected_factory();
    assert_eq!(
        planning_dependencies(&factory).unwrap(),
        vec![factory.selected]
    );
    assert_eq!(factory.visits.load(Ordering::SeqCst), 1);
}
