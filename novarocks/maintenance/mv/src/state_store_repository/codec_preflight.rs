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

//! Borrowed structural preflight of the registered keyed projection datum.
//! The envelope's registered schema and fingerprint are checked by the caller.
//! No Avro Value, ByteBuf or document model exists until this check succeeds.

pub(super) fn projection(payload: &[u8]) -> Result<(), String> {
    let mut input = Datum { remaining: payload };
    input.long()?; // mv_id
    let definition = input.bytes()?;
    let interpretation = input.bytes()?;
    let configuration = input.bytes()?;
    input.optional(Datum::bytes)?;
    input.provider_version()?;
    input.optional(Datum::provider_version)?;
    input.optional(Datum::long)?;
    // MvAcceleratorSourceRevisionV3, in registered schema order.
    input.string()?;
    input.string()?;
    input.string()?;
    input.bytes()?; // opaque target object ID
    input.version_revision()?;
    input.string()?;
    input.string()?;
    input.optional(Datum::string)?;
    input.optional(Datum::version_revision)?;
    input.string()?;
    let binding = input.optional(Datum::bytes)?;
    input.optional(Datum::long)?;
    input.optional(Datum::long)?;
    let mapping = input.optional(Datum::bytes)?;
    input.optional(Datum::boolean)?;
    input.optional(Datum::string)?;
    let aggregate_layout = input.optional(Datum::bytes)?;
    input.optional(|value| {
        value.string()?;
        value.string()?;
        let uuid = value.bytes()?;
        let version = value.long()?;
        let root = value.bytes()?;
        if uuid.len() != 16 || i32::try_from(version).is_err() || root.len() != 32 {
            return Err("Invalid durable public MV view pointer".into());
        }
        Ok(())
    })?;
    input.optional(Datum::long)?;
    input.optional(|state| {
        let version = state.long()?;
        let timestamp = state.long()?;
        if i32::try_from(version).is_err() || timestamp < 0 {
            return Err("MV Accelerator publication refresh state is invalid".into());
        }
        state.array(|source| {
            source.string()?;
            source.array(|namespace| namespace.string().map(drop))?;
            source.string()?;
            if source.bytes()?.len() != 16 {
                return Err("MV Accelerator publication source UUID is invalid".into());
            }
            source.optional(Datum::long)?;
            source.optional(Datum::string)?;
            if source
                .optional(Datum::long)?
                .is_some_and(|version| i32::try_from(version).is_err())
            {
                return Err("MV Accelerator publication source version exceeds i32".into());
            }
            Ok(())
        })
    })?;
    if !input.remaining.is_empty() {
        return Err("MV Accelerator Avro payload has trailing bytes".into());
    }
    if let Some(content) = aggregate_layout {
        crate::persistence::codec::preflight_aggregate_state_layout(content)
            .map_err(|error| error.to_string())?;
    }
    if let (Some(binding), Some(mapping)) = (binding, mapping) {
        crate::persistence::codec::keyed::preflight_keyed_document_set(
            definition,
            interpretation,
            binding,
            mapping,
            Some(configuration),
        )
        .map_err(|e| e.to_string())?;
        return Ok(());
    }
    Err("MV projection has no keyed binding or storage mapping".into())
}

/// The registered dependency V3 is a fixed record, with no collections.
pub(super) fn dependency_v3(payload: &[u8]) -> Result<(), String> {
    let mut input = Datum { remaining: payload };
    input.long()?;
    input.long()?;
    input.bytes()?;
    input.optional(Datum::string)?;
    input.string()?;
    input.string()?;
    if !(0..=2).contains(&input.long()?) || !(0..=3).contains(&input.long()?) {
        return Err("MV dependency Avro enum index is invalid".into());
    }
    input.long()?;
    if !input.remaining.is_empty() {
        return Err("MV dependency Avro payload has trailing bytes".into());
    }
    Ok(())
}

struct Datum<'a> {
    remaining: &'a [u8],
}

impl<'a> Datum<'a> {
    fn long(&mut self) -> Result<i64, String> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let (&byte, rest) = self
                .remaining
                .split_first()
                .ok_or("MV Accelerator Avro integer is truncated")?;
            self.remaining = rest;
            if shift == 63 && byte > 1 {
                return Err("MV Accelerator Avro integer overflows".into());
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(((value >> 1) as i64) ^ -((value & 1) as i64));
            }
        }
        Err("MV Accelerator Avro integer overflows".into())
    }

    fn boolean(&mut self) -> Result<(), String> {
        let (&value, rest) = self
            .remaining
            .split_first()
            .ok_or("MV Accelerator Avro boolean is truncated")?;
        if value > 1 {
            return Err("MV Accelerator Avro boolean must be 0 or 1".into());
        }
        self.remaining = rest;
        Ok(())
    }

    fn bytes(&mut self) -> Result<&'a [u8], String> {
        let length = usize::try_from(self.long()?)
            .map_err(|_| "MV Accelerator Avro byte length is negative or overflows")?;
        if length > self.remaining.len() {
            return Err("MV Accelerator Avro bytes are truncated".into());
        }
        let (value, rest) = self.remaining.split_at(length);
        self.remaining = rest;
        Ok(value)
    }

    fn string(&mut self) -> Result<&'a str, String> {
        std::str::from_utf8(self.bytes()?)
            .map_err(|_| "MV Accelerator Avro string is not UTF-8".into())
    }

    fn optional<T>(
        &mut self,
        read: impl FnOnce(&mut Self) -> Result<T, String>,
    ) -> Result<Option<T>, String> {
        match self.long()? {
            0 => Ok(None),
            1 => read(self).map(Some),
            _ => Err("MV Accelerator Avro optional union index is invalid".into()),
        }
    }

    fn array(
        &mut self,
        mut read: impl FnMut(&mut Self) -> Result<(), String>,
    ) -> Result<(), String> {
        loop {
            let count = self.long()?;
            if count == 0 {
                return Ok(());
            }
            if count < 0 {
                let mut block = Datum {
                    remaining: self.bytes()?,
                };
                for _ in 0..count.unsigned_abs() {
                    read(&mut block)?;
                }
                if !block.remaining.is_empty() {
                    return Err("MV Accelerator Avro array block has trailing bytes".into());
                }
            } else {
                for _ in 0..count {
                    read(self)?;
                }
            }
        }
    }

    fn provider_version(&mut self) -> Result<(), String> {
        self.bytes()?;
        self.optional(Datum::long)?;
        Ok(())
    }

    fn version_revision(&mut self) -> Result<(), String> {
        self.string()?;
        self.optional(Datum::long)?;
        Ok(())
    }
}
