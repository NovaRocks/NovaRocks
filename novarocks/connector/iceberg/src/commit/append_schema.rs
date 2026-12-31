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

//! Compatibility of an already written file with the receiving table.

use super::manifest_encoding::can_promote;
use crate::iceberg::spec::{FormatVersion, NestedField, Schema, StructType, TableMetadata, Type};

/// Writers materialize every field. Registered files can omit fields and
/// therefore depend on their initial defaults, never on their write defaults.
pub(crate) fn validate(
    original: &Schema,
    base: &TableMetadata,
    bound_leaves: Option<&[i32]>,
) -> Result<(), String> {
    let current = base.current_schema().as_struct();
    let check = FileBinding {
        version: base.format_version(),
        bound_leaves,
    };
    check.structure(original.as_struct(), current)
}

struct FileBinding<'a> {
    version: FormatVersion,
    bound_leaves: Option<&'a [i32]>,
}

impl FileBinding<'_> {
    fn structure(&self, original: &StructType, current: &StructType) -> Result<(), String> {
        for old in original.fields() {
            // Looking up IDs within their parent rejects reparenting. Names
            // and positions may change without changing the file binding.
            if let Some(new) = current.field_by_id(old.id) {
                self.field(old, new)?;
            } else if self.present(old) {
                return Err(format!(
                    "Iceberg append field {} is absent from its original parent",
                    old.id
                ));
            }
        }
        for new in current.fields() {
            if new.required
                && new.initial_default.is_none()
                && original.field_by_id(new.id).is_none()
            {
                return Err(format!(
                    "Iceberg append lacks required field {} without an initial default",
                    new.id
                ));
            }
        }
        Ok(())
    }

    fn present(&self, field: &NestedField) -> bool {
        let Some(ids) = self.bound_leaves else {
            return true;
        };
        match field.field_type.as_ref() {
            Type::Primitive(_) | Type::Variant(_) => ids.binary_search(&field.id).is_ok(),
            Type::Struct(s) => s.fields().iter().any(|child| self.present(child)),
            Type::List(l) => self.present(&l.element_field),
            Type::Map(m) => self.present(&m.key_field) || self.present(&m.value_field),
        }
    }

    fn field(&self, old: &NestedField, new: &NestedField) -> Result<(), String> {
        let incompatible = || {
            format!(
                "Iceberg append field {} is incompatible with the current schema",
                old.id
            )
        };
        let present = self.present(old);
        if old.id != new.id
            || (new.required && !old.required && (present || new.initial_default.is_none()))
        {
            return Err(incompatible());
        }
        if !present
            && !crate::schema_mapping::promotion::same_initial_default(self.version, old, new)
                .map_err(|error| error.to_string())?
        {
            return Err(format!(
                "Iceberg registered file depends on the original default of field {}",
                old.id
            ));
        }
        match (old.field_type.as_ref(), new.field_type.as_ref()) {
            (Type::Primitive(a), Type::Primitive(b)) if can_promote(self.version, a, b) => Ok(()),
            (Type::Variant(_), Type::Variant(_)) => Ok(()),
            (Type::Struct(a), Type::Struct(b)) => self.structure(a, b),
            (Type::List(a), Type::List(b)) => self.field(&a.element_field, &b.element_field),
            (Type::Map(a), Type::Map(b)) => {
                self.field(&a.key_field, &b.key_field)?;
                self.field(&a.value_field, &b.value_field)
            }
            _ => Err(incompatible()),
        }
    }
}

#[cfg(test)]
mod tests;
