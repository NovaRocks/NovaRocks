// SPDX-License-Identifier: Apache-2.0

//! HMS declarations retain Hive scalar semantics at every depth. In
//! particular a wide timestamp and binary data have different meanings.
use super::*;
use arrow_schema::Field as ArrowField;
use novarocks_scalar_types::{MAX_VALUE_TYPE_DEPTH, ValueField, ValueTypeStorageLifetime};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum HiveType {
    Scalar(Scalar),
    Row(Vec<(String, HiveType)>),
    Array(Box<HiveType>),
    Map(Box<HiveType>, Box<HiveType>),
}

fn malformed() -> Error {
    invalid("Invalid nested Hive type")
}

struct Parser<'a> {
    rest: &'a str,
    precision: &'a str,
}

impl Parser<'_> {
    fn take(&mut self, c: char) -> bool {
        self.rest = self.rest.trim_start();
        if let Some(tail) = self.rest.strip_prefix(c) {
            self.rest = tail;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, c: char) -> Result<(), Error> {
        self.take(c).then_some(()).ok_or_else(malformed)
    }

    fn word(&mut self) -> Result<&str, Error> {
        let n = self
            .rest
            .find(['<', '>', ':', ',', '(', ')'])
            .unwrap_or(self.rest.len());
        let (name, rest) = self.rest.split_at(n);
        self.rest = rest;
        let name = name.trim();
        if name.is_empty() {
            return Err(malformed());
        }
        Ok(name)
    }

    fn child(&mut self, depth: usize) -> Result<HiveType, Error> {
        self.parse(depth + 1)?.ok_or_else(|| {
            Error::new(Kind::Unsupported, "Unsupported nested Hive type")
                .with_public_failure_detail()
        })
    }

    fn parse(&mut self, depth: usize) -> Result<Option<HiveType>, Error> {
        if depth > MAX_VALUE_TYPE_DEPTH {
            return Err(invalid("Hive type exceeds the supported value depth"));
        }
        let start = self.rest;
        let ty = self.word()?.to_ascii_lowercase();
        let result = match ty.as_str() {
            "struct" => {
                self.expect('<')?;
                let mut fields = Vec::new();
                let mut names = BTreeSet::new();
                loop {
                    let name = self.word()?.to_lowercase();
                    if !names.insert(name.clone()) {
                        return Err(invalid("Duplicate Hive struct field"));
                    }
                    self.expect(':')?;
                    fields.push((name, self.child(depth)?));
                    if !self.take(',') {
                        break;
                    }
                }
                self.expect('>')?;
                HiveType::Row(fields)
            }
            "map" => {
                self.expect('<')?;
                let key = self.child(depth)?;
                self.expect(',')?;
                let value = self.child(depth)?;
                self.expect('>')?;
                HiveType::Map(Box::new(key), Box::new(value))
            }
            "array" => {
                self.expect('<')?;
                let item = self.child(depth)?;
                self.expect('>')?;
                HiveType::Array(Box::new(item))
            }
            _ => {
                if self.take('(') {
                    let (_, rest) = self.rest.split_once(')').ok_or_else(malformed)?;
                    self.rest = rest;
                }
                return Ok(
                    Scalar::parse(&start[..start.len() - self.rest.len()], self.precision)?
                        .map(HiveType::Scalar),
                );
            }
        };
        Ok(Some(result))
    }
}

impl HiveType {
    pub(crate) fn parse(raw: &str, precision: &str) -> Result<Option<Self>, Error> {
        let mut parser = Parser {
            rest: raw,
            precision,
        };
        let result = parser.parse(1)?;
        if !parser.rest.trim().is_empty() {
            return Err(malformed());
        }
        Ok(result)
    }

    pub(crate) fn heap_bytes(&self) -> usize {
        match self {
            Self::Scalar(_) => 0,
            Self::Row(fields) => fields
                .iter()
                .map(|(name, t)| size_of::<(String, Self)>() + name.len() + t.heap_bytes())
                .sum(),
            Self::Array(item) => size_of::<Self>() + item.heap_bytes(),
            Self::Map(key, value) => 2 * size_of::<Self>() + key.heap_bytes() + value.heap_bytes(),
        }
    }

    pub(crate) fn layout(&self) -> Result<DataType, Error> {
        if let Self::Scalar(s) = self {
            return layout(&s.kind()?);
        }
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = Creation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut work);
        self.author(true, &mut creation)
            .map(|(ty, _)| ty)
            .map_err(|e| match e {
                Compile::Connector(e) => e,
                Compile::Control(_) => invalid("Failed to create Hive value layout"),
            })
    }

    pub(crate) fn typed(
        &self,
        creation: &mut Creation<'_>,
    ) -> Result<(DataType, FunctionValueType), Compile<Error>> {
        let (ty, value) = self.author(true, creation)?;
        let layout = ValueLayout::try_new(&ty, creation.storage()).map_err(|_| malformed())?;
        let binding = FunctionValueType::try_from_value(value, layout).map_err(|_| malformed())?;
        Ok((ty, binding))
    }

    fn author(
        &self,
        nullable: bool,
        creation: &mut Creation<'_>,
    ) -> Result<(DataType, ValueTypeRef), Compile<Error>> {
        let storage = creation.storage();
        let (ty, kind) = match self {
            Self::Scalar(s) => {
                let kind = s.kind()?;
                (layout(&kind)?, kind)
            }
            Self::Row(fields) => {
                let mut layouts = creation.reserve(fields.len())?;
                let mut semantic = creation.reserve(fields.len())?;
                for (name, child) in fields {
                    let (ty, value) = child.author(true, creation)?;
                    let label = creation.text(name)?;
                    layouts.push(creation.arc(ArrowField::new(label, ty, true))?);
                    let name = creation.text(name)?.into_boxed_str();
                    creation.request(
                        ValueField::storage_allocation_layout().map_err(|_| malformed())?,
                    )?;
                    creation.work(1)?;
                    semantic.push(ValueField::new(name, value, storage.clone()));
                }
                (
                    DataType::Struct(creation.arrow_fields(layouts)?),
                    ValueKind::Struct(semantic.into_boxed_slice()),
                )
            }
            Self::Array(item) => {
                let (ty, child) = item.author(true, creation)?;
                let label = creation.text("item")?;
                (
                    DataType::List(creation.arc(ArrowField::new(label, ty, true))?),
                    ValueKind::List(child),
                )
            }
            Self::Map(k, v) => {
                let (k, key) = k.author(false, creation)?;
                let (v, value) = v.author(true, creation)?;
                let mut entries = creation.reserve(2)?;
                for (label, ty, nullable) in [("key", k, false), ("value", v, true)] {
                    let name = creation.text(label)?;
                    entries.push(creation.arc(ArrowField::new(name, ty, nullable))?);
                }
                let entries = DataType::Struct(creation.arrow_fields(entries)?);
                let label = creation.text("entries")?;
                (
                    DataType::Map(creation.arc(ArrowField::new(label, entries, false))?, false),
                    ValueKind::Map { key, value },
                )
            }
        };
        creation.request(ValueTypeRef::storage_allocation_layout().map_err(|_| malformed())?)?;
        creation.work(1)?;
        let value = ValueTypeRef::try_new(kind, nullable, storage).map_err(|_| malformed())?;
        Ok((ty, value))
    }
}
