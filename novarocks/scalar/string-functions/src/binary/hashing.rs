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

use super::{
    digest::{Observation, digest_bytes, hmac_bytes},
    hashes::{murmur3_bytes, spooky_hash64, xxhash64_bytes},
    invalid_argument,
};
use md5::Md5;
use novarocks_functions::{
    FunctionBindingRequest, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl,
        row::{
            ByteValue, ByteWriter, Bytes, RowFailure, RowFunction, RowResult, RowWork,
            TextPreflight,
        },
    },
};
use sha1::Sha1;
use sha2::{Sha256, Sha512};

pub(super) enum Digest {
    Md5,
    Sha1,
    Sha256,
    Sha512,
    Murmur3,
    Spooky32,
    Spooky64,
    XxHash64,
}
pub(super) enum Hmac {
    Md5,
    Sha1,
    Sha256,
    Sha512,
}

fn observe(work: &RowWork<'_>, event: Observation) -> Result<(), KernelFailure> {
    match event {
        Observation::Step => work.charge(1),
        Observation::OpaqueBoundary => work.opaque(|| ()),
    }
}

impl RowFunction for Digest {
    type Inputs = Bytes;
    type Output = Bytes;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<ByteValue<'batch, 'row, 'control>>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let Some(_) = input else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(match self {
            Self::Md5 | Self::Murmur3 => 16,
            Self::Sha1 => 20,
            Self::Sha256 => 32,
            Self::Sha512 => 64,
            Self::Spooky32 => 4,
            Self::Spooky64 | Self::XxHash64 => 8,
        }))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<ByteValue<'batch, 'row, 'control>>,
        out: &mut ByteWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        let bytes = input.as_bytes()?;
        let mut progress = |event| observe(work, event);
        match self {
            Self::Md5 => out.append(&digest_bytes::<Md5, _>(bytes, &mut progress)?)?,
            Self::Sha1 => out.append(&digest_bytes::<Sha1, _>(bytes, &mut progress)?)?,
            Self::Sha256 => out.append(&digest_bytes::<Sha256, _>(bytes, &mut progress)?)?,
            Self::Sha512 => out.append(&digest_bytes::<Sha512, _>(bytes, &mut progress)?)?,
            Self::Murmur3 => out.append(&murmur3_bytes(bytes, &mut progress)?)?,
            Self::Spooky32 => {
                out.append(&(spooky_hash64(bytes, &mut progress)? as u32).to_be_bytes())?
            }
            Self::Spooky64 => out.append(&spooky_hash64(bytes, &mut progress)?.to_be_bytes())?,
            Self::XxHash64 => out.append(&xxhash64_bytes(bytes, &mut progress)?)?,
        }
        Ok(RowResult::Value(()))
    }
}

impl RowFunction for Hmac {
    type Inputs = (Bytes, Bytes);
    type Output = Bytes;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (input, key): (
            Option<ByteValue<'batch, 'row, 'control>>,
            Option<ByteValue<'batch, 'row, 'control>>,
        ),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(_), Some(key)) = (input, key) else {
            return Ok(RowResult::Null);
        };
        if key.byte_len() == 0 {
            return Err(invalid_argument("Empty key"));
        }
        Ok(RowResult::Value(match self {
            Self::Md5 => 16,
            Self::Sha1 => 20,
            Self::Sha256 => 32,
            Self::Sha512 => 64,
        }))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (input, key): (
            Option<ByteValue<'batch, 'row, 'control>>,
            Option<ByteValue<'batch, 'row, 'control>>,
        ),
        out: &mut ByteWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(input), Some(key)) = (input, key) else {
            return Ok(RowResult::Null);
        };
        if key.byte_len() == 0 {
            return Err(invalid_argument("Empty key"));
        }
        let key = key.as_bytes()?;
        let bytes = input.as_bytes()?;
        let mut progress = |event| observe(work, event);
        match self {
            Self::Md5 => out.append(&hmac_bytes::<Md5>(bytes, key, &mut progress)?)?,
            Self::Sha1 => out.append(&hmac_bytes::<Sha1>(bytes, key, &mut progress)?)?,
            Self::Sha256 => out.append(&hmac_bytes::<Sha256>(bytes, key, &mut progress)?)?,
            Self::Sha512 => out.append(&hmac_bytes::<Sha512>(bytes, key, &mut progress)?)?,
        }
        Ok(RowResult::Value(()))
    }
}
