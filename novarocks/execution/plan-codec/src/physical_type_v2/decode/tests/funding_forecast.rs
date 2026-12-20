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

use super::super::*;
use novarocks_scalar_types::{ValueSchemaCreationFactory, ValueSchemaScopeBeginFailure};

struct UnqualifiedFactory;
struct UnopenedScope;
impl ValueSchemaCreationScope<Infallible> for UnopenedScope {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        unreachable!("numeric forecast must not construct a scope")
    }
    fn request_layout(&mut self, _: Layout) -> Result<(), Infallible> {
        unreachable!("numeric forecast must not request capacity")
    }
    fn observe_opaque_upper_bound(&mut self, _: usize) -> Result<(), Infallible> {
        unreachable!("numeric forecast must not request capacity")
    }
}
impl ValueSchemaCreationFactory<Infallible> for UnqualifiedFactory {
    type Scope<'a> = UnopenedScope;
    fn begin_scope(&self) -> Result<Self::Scope<'_>, Infallible> {
        unreachable!("numeric forecast must not construct a scope")
    }
    fn begin_scope_observed<O>(
        &self,
        _: &mut dyn FnMut(Layout) -> Result<(), O>,
    ) -> Result<Self::Scope<'_>, ValueSchemaScopeBeginFailure<O, Infallible>> {
        unreachable!("numeric forecast must not construct a scope")
    }
}
struct Control;
impl novarocks_scalar_types::PureCompileControl for Control {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), CompileControlError> {
        Ok(())
    }
}
#[test]
fn physical_tail_forecast_rejects_absent_scope_geometry_without_opening_scope() {
    let table = wire::TypeTable {
        carriers: vec![wire::CarrierTypeDefinition {
            id: 1,
            kind: Some(Kind::Primitive(plan::ArrowPrimitiveType::Int64 as i32)),
        }],
        fields: vec![wire::FieldDefinition {
            id: 2,
            name: "original".into(),
            nullable: false,
            carrier_type_id: Some(1),
            ..Default::default()
        }],
        ..Default::default()
    };
    let limits = TypeProjectionLimits {
        max_definitions: 8,
        max_expanded_nodes: 32,
        max_string_bytes: 1024,
    };
    let mut work =
        CompileCheckpoints::try_new(&Control, novarocks_scalar_types::CompilePhase::Decode)
            .unwrap();
    let mut receiver: Option<Receiver<'_, '_, '_, Infallible>> = None;
    let (index, _) = preflight(&table, limits, &mut work, &mut receiver, None).unwrap();
    let (order, _, _, summaries) =
        topology(&index, &table, limits, &mut work, &mut receiver).unwrap();
    let result = physical_tail_funding_facts(
        super::super::super::PackageTypeProjectionFacts::default(),
        &table,
        &index,
        &order,
        &summaries,
        Some(&UnqualifiedFactory),
    );
    assert!(matches!(
        result,
        Err(ProjectionFailure::Codec(E::ResourceSource(
            "type backing lifetime holder source model drift"
        )))
    ));
}
