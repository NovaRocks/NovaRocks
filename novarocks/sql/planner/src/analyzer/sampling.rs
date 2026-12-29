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

//! TABLESAMPLE BERNOULLI keeps each row of one FROM relation on its own.

use novarocks_expression::typing::NodeShape;
use novarocks_scalar_types::{FunctionValueType, OperatorFunction};
use novarocks_sql_parser::ast;

use super::resolve_from::RelationAlias;
use super::scope::AnalyzerScope;
use crate::analysis::{ExprKind, Relation, SampledRelation, TypedExpr};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use crate::common::LiteralValue;

impl super::AnalyzerContext<'_> {
    // Design: ADR-0439 (docs/adr/ADR-0439-sample-rows-with-a-filter-at-the-relation.md)
    pub(super) fn analyze_sampled_relation(
        &self,
        node: &ast::SampledRelation,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let percentage = self.bind_sample_percentage(&node.sample_percentage)?;
        // A sampled relation does not see the left side of its join.
        let (input, scope) = self.analyze_relation_with_alias(&node.relation, None, alias)?;
        let base = match node.relation.as_ref() {
            ast::Relation::Aliased(aliased) => aliased.relation.as_ref(),
            relation => relation,
        };
        if let ast::Relation::TableFunction(call) = base
            && (crate::compiler::table_changes::is_table_changes(&call.name)
                || super::table_expansion::Expansion::lookup(&call.name)?.is_some())
        {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::InvalidTableFunctionInvocation,
                "Cannot apply sample to polymorphic table function invocation",
                node.relation.span(),
            ));
        }
        // Bind the call even when the percentage needs no random value. The
        // definition of a view or materialized view stays volatile.
        let span = node.span;
        let random = self.type_scalar_call(
            NodeShape::CatalogCall {
                name: "random",
                expected_result: None,
            },
            vec![],
            span,
        )?;
        let literal = |value, data_type| TypedExpr {
            kind: ExprKind::Literal(value),
            value_type: FunctionValueType::new(data_type, false),
        };
        let filter = match percentage {
            Some(100.0) => return Ok((input, scope)),
            Some(0.0) => literal(
                LiteralValue::Bool(false),
                arrow::datatypes::DataType::Boolean,
            ),
            // The value of a schema-only pass is never executed.
            _ => {
                let random = TypedExpr {
                    value_type: random.value_type().clone(),
                    kind: ExprKind::FunctionCall {
                        name: "random".to_owned(),
                        args: random.args.into(),
                        distinct: false,
                        volatility: random.binding.semantics.volatility,
                        binding: random.binding,
                    },
                };
                let ratio = literal(
                    LiteralValue::Float(percentage.unwrap_or(50.0) / 100.0),
                    arrow::datatypes::DataType::Float64,
                );
                self.analyze_binary_operator(OperatorFunction::LessThan, random, ratio, span)?
            }
        };
        Ok((
            Relation::Sampled(ast::AstBox::new(SampledRelation { input, filter })),
            scope,
        ))
    }
}
