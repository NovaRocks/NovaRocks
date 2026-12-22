// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Constant and expression projections for writer statistics.
use crate::{
    physical_expression_v2::{DecodedExpressions, EncodedExpressions, expression_tree_lookup_work},
    physical_node_v2::*,
};
use novarocks_physical_plan as p;
use novarocks_proto::physical_package_v2 as wire;
use novarocks_scalar_types::{CompileCheckpoints, PureCompileControl};
type Error = NodeCodecError;

pub(crate) trait Expressions {
    fn control(&self) -> &dyn PureCompileControl;
    fn floor(&self, w: &mut CompileCheckpoints<'_>) -> Result<usize, Error>;
    fn lookup_work(&self) -> Result<usize, Error>;
    fn pools(&self) -> &p::ConstantPools;
    fn scalar(&self, id: u32, w: &mut CompileCheckpoints<'_>) -> Result<(), Error>;
}
impl Expressions for EncodedExpressions<'_, '_, '_> {
    fn control(&self) -> &dyn PureCompileControl {
        self.original_control()
    }
    fn floor(&self, w: &mut CompileCheckpoints<'_>) -> Result<usize, Error> {
        Ok(self.retained_floor_observed(w)?)
    }
    fn lookup_work(&self) -> Result<usize, Error> {
        Ok(self.lookup_work_upper_bound()?)
    }
    fn pools(&self) -> &p::ConstantPools {
        self.pools()
    }
    fn scalar(&self, id: u32, w: &mut CompileCheckpoints<'_>) -> Result<(), Error> {
        let constant = self.root_expression_observed(id, w)?.is_some_and(|expr| {
            matches!(expr.kind, novarocks_expression_types::ExprKind::Constant(_))
        });
        w.step()?;
        if constant {
            Ok(())
        } else {
            Err(invalid(
                "Unpivot scalar is not an original Constant expression",
            ))
        }
    }
}
impl Expressions for DecodedExpressions<'_, '_, '_> {
    fn control(&self) -> &dyn PureCompileControl {
        self.original_control()
    }
    fn floor(&self, w: &mut CompileCheckpoints<'_>) -> Result<usize, Error> {
        Ok(self.retained_floor_observed(w)?)
    }
    fn lookup_work(&self) -> Result<usize, Error> {
        Ok(self.lookup_work_upper_bound()?)
    }
    fn pools(&self) -> &p::ConstantPools {
        self.pools()
    }
    fn scalar(&self, id: u32, w: &mut CompileCheckpoints<'_>) -> Result<(), Error> {
        let constant = self.root_definition_observed(id, w)?.is_some_and(|expr| {
            matches!(
                expr.kind,
                Some(wire::expression_definition::Kind::Constant(_))
            )
        });
        w.step()?;
        if constant {
            Ok(())
        } else {
            Err(invalid(
                "Unpivot scalar is not an original received Literal expression",
            ))
        }
    }
}
pub(crate) fn address(
    reference: p::ConstantReference,
    expressions: &impl Expressions,
    w: &mut CompileCheckpoints<'_>,
) -> Result<(), Error> {
    // Address only, with original pool/type/Field/selected ordinal preserved.
    // No bucketed full-type comparator or collection payload scan is needed.
    w.flush()?;
    let result = expressions.pools().resolve_source_observed(reference, w);
    let selected = result?;
    w.flush()?;
    drop(selected);
    w.step()?;
    Ok(())
}
fn decode_address(input: &wire::ConstantReference) -> Result<p::ConstantReference, Error> {
    Ok(p::ConstantReference {
        pool: p::ConstantPoolId::new(
            input
                .pool_id
                .ok_or_else(|| invalid("Unpivot constant pool ID is absent"))?,
        ),
        ordinal: input.row_ordinal,
    })
}
fn encode_address(input: p::ConstantReference) -> wire::ConstantReference {
    wire::ConstantReference {
        pool_id: Some(input.pool.get()),
        row_ordinal: input.ordinal,
    }
}
pub(crate) fn delegate_counts(
    model: &mut Model,
    scalars: usize,
    pools: usize,
    expressions: &impl Expressions,
) -> Result<(), Error> {
    model.delegated_work = add(
        model.delegated_work,
        mul(scalars, expressions.lookup_work()?)?,
    )?;
    model.delegated_work = add(
        model.delegated_work,
        mul(
            pools,
            expression_tree_lookup_work(expressions.pools().entries().len())?,
        )?,
    )?;
    Ok(())
}
pub(crate) fn encode_constant(input: &p::UnpivotConstant) -> wire::UnpivotConstant {
    let kind = match input {
        p::UnpivotConstant::Scalar(id) => wire::unpivot_constant::Kind::ScalarRoot(id.get()),
        p::UnpivotConstant::Int32List(reference) => {
            wire::unpivot_constant::Kind::Int32List(encode_address(*reference))
        }
        p::UnpivotConstant::Utf8Map(reference) => {
            wire::unpivot_constant::Kind::Utf8Map(encode_address(*reference))
        }
    };
    wire::UnpivotConstant { kind: Some(kind) }
}
pub(crate) fn decode_constant(input: &wire::UnpivotConstant) -> Result<p::UnpivotConstant, Error> {
    Ok(
        match input
            .kind
            .as_ref()
            .ok_or_else(|| invalid("prepared Unpivot constant kind is absent"))?
        {
            wire::unpivot_constant::Kind::ScalarRoot(id) => {
                p::UnpivotConstant::Scalar(novarocks_expression_types::RootOrdinal::new(*id))
            }
            wire::unpivot_constant::Kind::Int32List(reference) => {
                p::UnpivotConstant::Int32List(decode_address(reference)?)
            }
            wire::unpivot_constant::Kind::Utf8Map(reference) => {
                p::UnpivotConstant::Utf8Map(decode_address(reference)?)
            }
        },
    )
}
