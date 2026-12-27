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

//! Structural source type identity owned by the observing connector.

use super::{ConnectorError, ConnectorErrorKind};
use novarocks_scalar_types::CanonicalFactWriter;
use sha2::{Digest, Sha256};
use std::fmt;
use std::sync::Arc;

const ICEBERG_SOURCE_TYPE_DOMAIN: &str = "novarocks.iceberg.source-type";

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorSourceType {
    Iceberg(IcebergSourceType),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergSourceType {
    nodes: Arc<[IcebergSourceTypeNode]>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergSourcePrimitive {
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Decimal { precision: u32, scale: u32 },
    Date,
    Time,
    Timestamp,
    Timestamptz,
    TimestampNs,
    TimestamptzNs,
    String,
    Uuid,
    Fixed(u64),
    Binary,
    Variant,
}

/// A preorder node. Struct children are field nodes followed by their type.
/// List and map children are type nodes, with key preceding value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IcebergSourceTypeNode {
    Primitive(IcebergSourcePrimitive),
    Struct {
        field_count: u32,
    },
    Field {
        id: i32,
        name: Arc<str>,
        required: bool,
    },
    List {
        element_id: i32,
        element_required: bool,
    },
    Map {
        key_id: i32,
        value_id: i32,
        value_required: bool,
    },
}

#[derive(Clone, Copy)]
enum ExpectedNode {
    Type,
    Field,
}

impl IcebergSourceType {
    pub const FORMAT_VERSION: u32 = 1;

    pub fn try_new(nodes: Vec<IcebergSourceTypeNode>) -> Result<Self, ConnectorError> {
        use IcebergSourceTypeNode as Node;
        let mut pending = vec![(ExpectedNode::Type, 1)];
        for node in &nodes {
            let (expected, count) = pending.pop().ok_or_else(invalid_structure)?;
            if count > 1 {
                pending.push((expected, count - 1));
            }
            match (expected, node) {
                (ExpectedNode::Field, Node::Field { .. })
                | (ExpectedNode::Type, Node::List { .. }) => {
                    pending.push((ExpectedNode::Type, 1));
                }
                (ExpectedNode::Type, Node::Map { .. }) => {
                    pending.push((ExpectedNode::Type, 2));
                }
                (ExpectedNode::Type, Node::Struct { field_count }) => {
                    if *field_count != 0 {
                        pending.push((ExpectedNode::Field, *field_count));
                    }
                }
                (ExpectedNode::Type, Node::Primitive(_)) => {}
                _ => return Err(invalid_structure()),
            }
        }
        if !pending.is_empty() {
            return Err(invalid_structure());
        }
        Ok(Self {
            nodes: nodes.into(),
        })
    }

    pub fn nodes(&self) -> &[IcebergSourceTypeNode] {
        &self.nodes
    }
}

fn invalid_structure() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        "Iceberg source type is not a complete preorder type tree",
    )
}

impl ConnectorSourceType {
    pub fn canonical_bytes(&self) -> Vec<u8> {
        match self {
            Self::Iceberg(source) => {
                let mut writer = CanonicalFactWriter::new(
                    ICEBERG_SOURCE_TYPE_DOMAIN,
                    IcebergSourceType::FORMAT_VERSION,
                );
                writer.sequence(source.nodes.len());
                for node in source.nodes() {
                    write_node(&mut writer, node);
                }
                writer.finish()
            }
        }
    }

    /// Read the connector-authored versioned preorder identity used by durable
    /// bindings. The flat framing bounds the allocation by the available input.
    pub fn from_canonical_bytes(mut input: &[u8]) -> Result<Self, ConnectorError> {
        let domain = take_framed(&mut input)?;
        let version = u32::from_be_bytes(take_fixed(&mut input)?);
        if domain != ICEBERG_SOURCE_TYPE_DOMAIN.as_bytes()
            || version != IcebergSourceType::FORMAT_VERSION
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "unsupported connector source type domain or format version",
            ));
        }
        let count = take_length(&mut input)?;
        if count > input.len() / std::mem::size_of::<u32>() {
            return Err(invalid_structure());
        }
        let mut nodes = Vec::with_capacity(count);
        for _ in 0..count {
            nodes.push(read_node(&mut input)?);
        }
        if !input.is_empty() {
            return Err(invalid_structure());
        }
        Ok(Self::Iceberg(IcebergSourceType::try_new(nodes)?))
    }

    pub fn sub_digest(&self) -> [u8; 32] {
        Sha256::digest(self.canonical_bytes()).into()
    }

    pub fn retained_bytes(&self) -> usize {
        match self {
            Self::Iceberg(source) => {
                source
                    .nodes()
                    .iter()
                    .fold(
                        std::mem::size_of_val(source.nodes()),
                        |bytes, node| match node {
                            IcebergSourceTypeNode::Field { name, .. } => {
                                bytes.saturating_add(name.len())
                            }
                            _ => bytes,
                        },
                    )
            }
        }
    }

    /// Compare across tables without assigning meaning to their separate ID spaces.
    pub fn shape(&self) -> ConnectorSourceTypeShape<'_> {
        ConnectorSourceTypeShape(self)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ConnectorSourceTypeShape<'a>(&'a ConnectorSourceType);

impl PartialEq for ConnectorSourceTypeShape<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self.0, other.0) {
            (ConnectorSourceType::Iceberg(left), ConnectorSourceType::Iceberg(right)) => {
                left.nodes.len() == right.nodes.len()
                    && left
                        .nodes
                        .iter()
                        .zip(right.nodes.iter())
                        .all(|(left, right)| {
                            use IcebergSourceTypeNode as Node;
                            match (left, right) {
                                (
                                    Node::Field {
                                        name: left_name,
                                        required: left_required,
                                        ..
                                    },
                                    Node::Field {
                                        name: right_name,
                                        required: right_required,
                                        ..
                                    },
                                ) => left_name == right_name && left_required == right_required,
                                (
                                    Node::List {
                                        element_required: left,
                                        ..
                                    },
                                    Node::List {
                                        element_required: right,
                                        ..
                                    },
                                )
                                | (
                                    Node::Map {
                                        value_required: left,
                                        ..
                                    },
                                    Node::Map {
                                        value_required: right,
                                        ..
                                    },
                                ) => left == right,
                                _ => left == right,
                            }
                        })
            }
        }
    }
}

impl Eq for ConnectorSourceTypeShape<'_> {}

fn take_fixed<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], ConnectorError> {
    let (head, tail) = input.split_at_checked(N).ok_or_else(invalid_structure)?;
    *input = tail;
    Ok(head.try_into().expect("the slice has the checked size"))
}

fn take_length(input: &mut &[u8]) -> Result<usize, ConnectorError> {
    usize::try_from(u64::from_be_bytes(take_fixed(input)?)).map_err(|_| invalid_structure())
}

fn take_framed<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], ConnectorError> {
    let length = take_length(input)?;
    let (head, tail) = input
        .split_at_checked(length)
        .ok_or_else(invalid_structure)?;
    *input = tail;
    Ok(head)
}

fn read_bool(input: &mut &[u8]) -> Result<bool, ConnectorError> {
    match take_fixed(input)? {
        [0] => Ok(false),
        [1] => Ok(true),
        _ => Err(invalid_structure()),
    }
}

fn read_node(input: &mut &[u8]) -> Result<IcebergSourceTypeNode, ConnectorError> {
    use IcebergSourceTypeNode as Node;
    Ok(match u32::from_be_bytes(take_fixed(input)?) {
        1 => Node::Primitive(read_primitive(input)?),
        2 => Node::Struct {
            field_count: u32::from_be_bytes(take_fixed(input)?),
        },
        3 => Node::Field {
            id: i32::from_be_bytes(take_fixed(input)?),
            name: std::str::from_utf8(take_framed(input)?)
                .map_err(|_| invalid_structure())?
                .into(),
            required: read_bool(input)?,
        },
        4 => Node::List {
            element_id: i32::from_be_bytes(take_fixed(input)?),
            element_required: read_bool(input)?,
        },
        5 => Node::Map {
            key_id: i32::from_be_bytes(take_fixed(input)?),
            value_id: i32::from_be_bytes(take_fixed(input)?),
            value_required: read_bool(input)?,
        },
        _ => return Err(invalid_structure()),
    })
}

fn read_primitive(input: &mut &[u8]) -> Result<IcebergSourcePrimitive, ConnectorError> {
    use IcebergSourcePrimitive as Primitive;
    Ok(match u32::from_be_bytes(take_fixed(input)?) {
        1 => Primitive::Boolean,
        2 => Primitive::Int,
        3 => Primitive::Long,
        4 => Primitive::Float,
        5 => Primitive::Double,
        6 => Primitive::Decimal {
            precision: u32::from_be_bytes(take_fixed(input)?),
            scale: u32::from_be_bytes(take_fixed(input)?),
        },
        7 => Primitive::Date,
        8 => Primitive::Time,
        9 => Primitive::Timestamp,
        10 => Primitive::Timestamptz,
        11 => Primitive::TimestampNs,
        12 => Primitive::TimestamptzNs,
        13 => Primitive::String,
        14 => Primitive::Uuid,
        15 => Primitive::Fixed(u64::from_be_bytes(take_fixed(input)?)),
        16 => Primitive::Binary,
        17 => Primitive::Variant,
        _ => return Err(invalid_structure()),
    })
}

fn write_node(writer: &mut CanonicalFactWriter, node: &IcebergSourceTypeNode) {
    use IcebergSourceTypeNode as Node;
    match node {
        Node::Primitive(primitive) => {
            writer.u32(1);
            primitive.write_identity(writer);
        }
        Node::Struct { field_count } => {
            writer.u32(2);
            writer.u32(*field_count);
        }
        Node::Field { id, name, required } => {
            writer.u32(3);
            writer.i32(*id);
            writer.text(name);
            writer.boolean(*required);
        }
        Node::List {
            element_id,
            element_required,
        } => {
            writer.u32(4);
            writer.i32(*element_id);
            writer.boolean(*element_required);
        }
        Node::Map {
            key_id,
            value_id,
            value_required,
        } => {
            writer.u32(5);
            writer.i32(*key_id);
            writer.i32(*value_id);
            writer.boolean(*value_required);
        }
    }
}

impl IcebergSourcePrimitive {
    fn write_identity(self, writer: &mut CanonicalFactWriter) {
        writer.u32(match self {
            Self::Boolean => 1,
            Self::Int => 2,
            Self::Long => 3,
            Self::Float => 4,
            Self::Double => 5,
            Self::Decimal { .. } => 6,
            Self::Date => 7,
            Self::Time => 8,
            Self::Timestamp => 9,
            Self::Timestamptz => 10,
            Self::TimestampNs => 11,
            Self::TimestamptzNs => 12,
            Self::String => 13,
            Self::Uuid => 14,
            Self::Fixed(_) => 15,
            Self::Binary => 16,
            Self::Variant => 17,
        });
        match self {
            Self::Decimal { precision, scale } => {
                writer.u32(precision);
                writer.u32(scale);
            }
            Self::Fixed(width) => writer.u64(width),
            _ => {}
        }
    }
}

impl fmt::Display for IcebergSourcePrimitive {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            Self::Boolean => "boolean",
            Self::Int => "int",
            Self::Long => "long",
            Self::Float => "float",
            Self::Double => "double",
            Self::Decimal { precision, scale } => {
                return write!(f, "decimal({precision}, {scale})");
            }
            Self::Date => "date",
            Self::Time => "time",
            Self::Timestamp => "timestamp",
            Self::Timestamptz => "timestamptz",
            Self::TimestampNs => "timestamp_ns",
            Self::TimestamptzNs => "timestamptz_ns",
            Self::String => "string",
            Self::Uuid => "uuid",
            Self::Fixed(width) => return write!(f, "fixed({width})"),
            Self::Binary => "binary",
            Self::Variant => "variant",
        })
    }
}

impl fmt::Display for ConnectorSourceType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Iceberg(source) => write_type_display(f, &mut source.nodes().iter()),
        }
    }
}

fn write_type_display(
    f: &mut fmt::Formatter<'_>,
    nodes: &mut std::slice::Iter<'_, IcebergSourceTypeNode>,
) -> fmt::Result {
    use IcebergSourceTypeNode as Node;
    match nodes.next().ok_or(fmt::Error)? {
        Node::Primitive(value) => write!(f, "{value}"),
        Node::Struct { field_count } => {
            f.write_str("struct<")?;
            for _ in 0..*field_count {
                if !matches!(nodes.next(), Some(Node::Field { .. })) {
                    return Err(fmt::Error);
                }
                write_type_display(f, nodes)?;
            }
            f.write_str(">")
        }
        Node::List { .. } => {
            skip_display_types(nodes, 1)?;
            f.write_str("list")
        }
        Node::Map { .. } => {
            skip_display_types(nodes, 2)?;
            f.write_str("map")
        }
        Node::Field { .. } => Err(fmt::Error),
    }
}

fn skip_display_types(
    nodes: &mut std::slice::Iter<'_, IcebergSourceTypeNode>,
    mut remaining: usize,
) -> fmt::Result {
    use IcebergSourceTypeNode as Node;
    while remaining != 0 {
        remaining -= 1;
        let children = match nodes.next().ok_or(fmt::Error)? {
            Node::Primitive(_) => 0,
            Node::Field { .. } | Node::List { .. } => 1,
            Node::Map { .. } => 2,
            Node::Struct { field_count } => *field_count as usize,
        };
        remaining = remaining.checked_add(children).ok_or(fmt::Error)?;
    }
    Ok(())
}
