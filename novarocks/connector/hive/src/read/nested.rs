// SPDX-License-Identifier: Apache-2.0

//! Bind one file in its original leaf order. For a ROW, use the first
//! mapped descendant to recover validity even if its scalar value is null.
mod levels;
#[cfg(test)]
mod tests;

use super::*;
use arrow_schema::{FieldRef, Fields};
use parquet::{
    basic::Repetition,
    schema::types::{SchemaDescriptor, Type},
};

fn malformed() -> Error {
    bad_metadata("Invalid nested Parquet structure for Hive column")
}

pub(super) struct Branch<'a> {
    field: &'a Type,
    ordinal: usize,
    definition: i16,
    children: Vec<Branch<'a>>,
}

impl<'a> Branch<'a> {
    pub(super) fn roots(schema: &'a SchemaDescriptor) -> Vec<Self> {
        let mut next = 0;
        schema
            .root_schema()
            .get_fields()
            .iter()
            .map(|field| Self::new(field, 0, &mut next))
            .collect()
    }
    fn new(field: &'a Type, parent: i16, next: &mut usize) -> Self {
        let definition =
            parent + i16::from(field.get_basic_info().repetition() != Repetition::REQUIRED);
        let ordinal = *next;
        let children = if field.is_primitive() {
            *next += 1;
            vec![]
        } else {
            field
                .get_fields()
                .iter()
                .map(|f| Self::new(f, definition, next))
                .collect()
        };
        Self {
            field,
            ordinal,
            definition,
            children,
        }
    }

    pub(super) fn named<'b>(fields: &'b [Self], name: &str) -> Option<&'b Self> {
        fields.iter().find(|f| f.field.name() == name).or_else(|| {
            fields
                .iter()
                .find(|f| f.field.name().to_lowercase() == name)
        })
    }
    fn repeated(&self) -> bool {
        self.field.get_basic_info().repetition() == Repetition::REPEATED
    }
    fn entries(&self) -> Result<&Self, Error> {
        let mut next = self;
        while !next.repeated() {
            let [item] = next.children.as_slice() else {
                return Err(malformed());
            };
            next = item;
        }
        Ok(next)
    }
    fn item(&self, target: &HiveType, parent: &str) -> &Self {
        // Parquet LIST compatibility rules for old two-level encodings.
        if let [item] = self.children.as_slice()
            && self.field.get_basic_info().logical_type_ref().is_none()
            && (!matches!(target, HiveType::Row(_))
                || (self.field.name() != "array"
                    && self.field.name().strip_suffix("_tuple") != Some(parent)))
        {
            return item;
        }
        self
    }
}

#[derive(Debug)]
pub(super) enum Node {
    Missing(DataType),
    Leaf(usize, scalar::Leaf),
    Row {
        definition: i16,
        fields: Fields,
        children: Vec<Node>,
    },
    List {
        definition: i16,
        entry: i16,
        field: FieldRef,
        item: Box<Node>,
    },
    Map {
        definition: i16,
        entry: i16,
        field: FieldRef,
        key: Box<Node>,
        value: Box<Node>,
    },
}

impl Node {
    pub(super) fn first(&self) -> Option<usize> {
        match self {
            Self::Missing(_) => None,
            Self::Leaf(i, _) => Some(*i),
            Self::Row { children, .. } => children.iter().find_map(Self::first),
            Self::List { item, .. } => item.first(),
            Self::Map { key, .. } => key.first(),
        }
    }
}

pub(super) struct Binding<'a> {
    pub(super) schema: &'a SchemaDescriptor,
    pub(super) leaves: BTreeSet<usize>,
}

impl Binding<'_> {
    pub(super) fn bind(
        &mut self,
        file: &Branch<'_>,
        from: &HiveType,
        to: &HiveType,
        paths: &[&[usize]],
        layout: &DataType,
    ) -> Result<Node, Error> {
        self.child(file, from, to, paths, layout, false)
    }

    fn child(
        &mut self,
        file: &Branch<'_>,
        from: &HiveType,
        to: &HiveType,
        paths: &[&[usize]],
        layout: &DataType,
        element: bool,
    ) -> Result<Node, Error> {
        use HiveType::{Array, Map, Row, Scalar};
        let definition = file.definition;
        let repeated = file.repeated() && !element;
        let node = match (from, to, layout) {
            (Scalar(source), Scalar(target), _) if file.field.is_primitive() && !repeated => {
                let i = file.ordinal;
                let leaf = scalar::Leaf::bind(&self.schema.column(i), *source, *target)?;
                self.leaves.insert(i);
                Node::Leaf(i, leaf)
            }
            (Row(source), Row(target), DataType::Struct(fields))
                if !file.field.is_primitive() && !repeated =>
            {
                let mut children = Vec::with_capacity(fields.len());
                for (i, (name, ty)) in target.iter().enumerate() {
                    let layout = fields[i].data_type();
                    let suffixes = paths
                        .iter()
                        .filter_map(|path| path.strip_prefix(&[i]))
                        .collect::<Vec<_>>();
                    let selected = paths.is_empty() || !suffixes.is_empty();
                    let paths = if suffixes.iter().any(|p| p.is_empty()) {
                        &[][..]
                    } else {
                        &suffixes
                    };
                    let child = match (source.get(i), Branch::named(&file.children, name)) {
                        (Some((_, src)), Some(field)) if selected => {
                            self.bind(field, src, ty, paths, layout)?
                        }
                        _ => Node::Missing(layout.clone()),
                    };
                    children.push(child);
                }
                Node::Row {
                    definition,
                    fields: fields.clone(),
                    children,
                }
            }
            (Array(src), Array(target), DataType::List(field)) => {
                let entries = if repeated {
                    file
                } else {
                    let [child] = file.children.as_slice() else {
                        return Err(malformed());
                    };
                    child.entries()?
                };
                let item = if repeated {
                    file
                } else {
                    entries.item(target, file.field.name())
                };
                let child = self.child(
                    item,
                    src,
                    target,
                    &[],
                    field.data_type(),
                    std::ptr::eq(item, entries),
                )?;
                Node::List {
                    definition: definition - i16::from(repeated),
                    entry: entries.definition,
                    field: field.clone(),
                    item: Box::new(child),
                }
            }
            (Map(sk, sv), Map(tk, tv), DataType::Map(field, _)) if !repeated => {
                let entries = file.entries()?;
                let [key, value] = entries.children.as_slice() else {
                    return Err(malformed());
                };
                let DataType::Struct(fields) = field.data_type() else {
                    return Err(invalid());
                };
                let key = self.bind(key, sk, tk, &[], fields[0].data_type())?;
                if key.first().is_none() {
                    return Err(malformed());
                }
                let value = self.bind(value, sv, tv, &[], fields[1].data_type())?;
                Node::Map {
                    definition,
                    entry: entries.definition,
                    field: field.clone(),
                    key: Box::new(key),
                    value: Box::new(value),
                }
            }
            _ => return Err(unavailable("Unsupported Hive type for Parquet column")),
        };
        // A ROW with no mapped children has no observable parent validity.
        // Never select an obsolete file leaf merely to manufacture one.
        Ok(if node.first().is_none() {
            Node::Missing(layout.clone())
        } else {
            node
        })
    }
}
