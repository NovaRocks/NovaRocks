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

mod state_scalar;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBundleContributor, FunctionCatalogError,
};

mod aggregate;
mod mv_extremum_kernel;
mod mv_extremum_owner;
mod mv_extremum_signed_owner;
mod mv_numeric_kernel;
mod mv_numeric_owner;
mod mv_sketch_kernel;
mod mv_sketch_owner;

mod extremum;
mod numeric;
mod registration;
mod sketch;

pub struct MvFunctions;

impl FunctionBundleContributor for MvFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        state_scalar::register(builder)?;
        numeric::register(builder)?;
        extremum::register(builder)?;
        sketch::register(builder)?;
        mv_numeric_owner::register(builder)?;
        mv_extremum_owner::register(builder)?;
        mv_sketch_owner::register(builder)?;
        Ok(())
    }
}
