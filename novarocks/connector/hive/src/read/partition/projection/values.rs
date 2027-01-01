// SPDX-License-Identifier: Apache-2.0

//! Per-key generators. The domain here is the compact offer, never the SQL residual.
use super::{date::DateSeries, *};
use chrono::{NaiveDate, NaiveDateTime};

pub(super) enum Values {
    List(Vec<String>),
    Integer(IntegerSeries),
    Date(DateSeries),
}

pub(super) struct Properties<'a> {
    pub(super) name: &'a str,
    attributes: &'a Parameters,
}

impl<'a> Properties<'a> {
    pub(super) fn get(&self, suffix: &str) -> Option<&'a str> {
        self.attributes
            .get(&format!("projection.{}.{suffix}", self.name))
            .map(String::as_str)
    }
    pub(super) fn error(&self, detail: &str) -> Error {
        column_error(self.name, detail)
    }
    pub(super) fn require(&self, key: &str) -> Result<&'a str, Error> {
        self.get(key).ok_or_else(|| {
            self.error(&format!(
                "Missing required property: 'partition_projection_{key}'"
            ))
        })
    }
    fn number(&self, key: &str) -> Result<Option<i32>, Error> {
        self.get(key)
            .map(|s| s.parse().map_err(|_| self.error(&format!("Invalid {key}"))))
            .transpose()
    }
    fn list(&self, key: &str) -> Result<impl Iterator<Item = &'a str>, Error> {
        Ok(self
            .require(key)?
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty()))
    }
    pub(super) fn range(&self) -> Result<[&'a str; 2], Error> {
        self.list("range")?
            .collect::<Vec<_>>()
            .try_into()
            .map_err(|_| self.error("Expected two range bounds"))
    }
}

fn injected(p: &Properties<'_>, domain: Option<&Domain>) -> Result<Vec<String>, Error> {
    let values = domain.and_then(|d| d.values().discrete_values())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| p.error("Injected projection requires a discrete predicate for its column in the WHERE clause"))?;
    values
        .into_iter()
        .map(|value| {
            Ok(match value {
                Value::Varchar(s) => s.to_string(),
                Value::Integer(i) => i.to_string(),
                Value::BigInt(i) => i.to_string(),
                Value::Date(days) => NaiveDate::from_epoch_days(*days)
                    .ok_or_else(|| p.error("Date outside supported range"))?
                    .to_string(),
                _ => return Err(p.error("Unsupported injected type")),
            })
        })
        .collect()
}

pub(super) struct IntegerSeries {
    low: i32,
    high: i32,
    step: i32,
    width: usize,
}

impl IntegerSeries {
    fn parse(p: &Properties<'_>, step: i32, digits: Option<i32>) -> Result<Self, Error> {
        let [a, b] = p.range()?;
        let bad = || p.error("Invalid integer range or digits");
        let low = a.parse().map_err(|_| bad())?;
        let high = b.parse().map_err(|_| bad())?;
        if digits.is_some_and(|n| n <= 0) {
            return Err(bad());
        }
        Ok(Self {
            low,
            high,
            step,
            width: digits.unwrap_or_default() as usize,
        })
    }

    fn render(&self, n: i32) -> Result<String, Error> {
        let text = n.to_string();
        if self.width <= text.len() {
            return Ok(text);
        }
        // Property values are i32 in the metastore. Avoid narrowing to
        // the formatting runtime's width and include the sign in the width.
        let mut out = String::new();
        out.try_reserve_exact(self.width).map_err(|_| {
            Error::new(
                Kind::ResourceExhausted,
                "Cannot allocate projected partition value",
            )
        })?;
        if n < 0 {
            out.push('-');
        }
        out.extend(std::iter::repeat_n('0', self.width - text.len()));
        out.push_str(text.trim_start_matches('-'));
        Ok(out)
    }

    fn numbers(&self, domain: Option<&Domain>) -> Box<dyn Iterator<Item = i32> + Send + '_> {
        // Restrict by the original progression even for a discrete offer on a
        // padded VARCHAR. The caller tests the formatted spelling as well.
        let number = |v: &Value| match v {
            Value::Integer(i) => Some(i64::from(*i)),
            Value::BigInt(i) => Some(*i),
            _ => None,
        };
        let base = i64::from(self.low);
        let step = i64::from(self.step);
        if let Some(items) = domain.and_then(|d| d.values().discrete_values()) {
            let values = items
                .into_iter()
                .filter_map(|v| match v {
                    Value::Varchar(s) => s.parse::<i32>().ok(),
                    _ => i32::try_from(number(v)?).ok(),
                })
                .filter(|&i| i >= self.low && i <= self.high && (i64::from(i) - base) % step == 0)
                .collect::<BTreeSet<_>>();
            return Box::new(values.into_iter());
        }
        let ranges = domain.map(|d| d.values().ranges()).unwrap_or_default();
        let low = ranges
            .first()
            .and_then(|r| r.low().value())
            .and_then(number)
            .unwrap_or(base)
            .max(base);
        let end = i64::from(self.high);
        let high = ranges
            .last()
            .and_then(|r| r.high().value())
            .and_then(number)
            .unwrap_or(end)
            .min(end);
        if low > high {
            return Box::new(std::iter::empty());
        }
        let first = low + (base - low).rem_euclid(step);
        Box::new((first..=high).step_by(self.step as usize).map(|i| i as i32))
    }
}

pub(super) type Iter<'a> = Box<dyn Iterator<Item = Result<String, Error>> + Send + 'a>;

impl Values {
    pub(super) fn parse(
        key: &FieldRead,
        attributes: &Parameters,
        domain: Option<&Domain>,
        now: NaiveDateTime,
    ) -> Result<Self, Error> {
        let PhysicalType::Partition(ty) = key.ty else {
            return Err(invalid());
        };
        let p = Properties {
            name: &key.name,
            attributes,
        };
        let interval = p.number("interval")?.unwrap_or(1);
        let digits = p.number("digits")?;
        let kind = p.require("type")?.to_ascii_uppercase();
        if matches!(kind.as_str(), "INTEGER" | "DATE") && interval <= 0 {
            return Err(p.error("Interval must advance the projection"));
        }
        match (kind.as_str(), ty) {
            ("ENUM", KeyType::String) => {
                let mut seen = BTreeSet::new();
                Ok(Self::List(
                    p.list("values")?
                        .filter(|s| seen.insert(*s))
                        .map(String::from)
                        .collect(),
                ))
            }
            ("INJECTED", _) => Ok(Self::List(injected(&p, domain)?)),
            ("INTEGER", KeyType::Integer | KeyType::Bigint | KeyType::String) => {
                Ok(Self::Integer(IntegerSeries::parse(&p, interval, digits)?))
            }
            ("DATE", KeyType::String | KeyType::Date) => {
                Ok(Self::Date(DateSeries::parse(&p, interval, ty, now)?))
            }
            _ => Err(p.error("Unsupported projection or column type")),
        }
    }

    pub(super) fn iter<'a>(
        &'a self,
        domain: Option<&Domain>,
        stop: &'a FileCancellation,
    ) -> Iter<'a> {
        match self {
            Self::List(v) => Box::new(v.iter().cloned().map(Ok)),
            Self::Integer(s) => Box::new(s.numbers(domain).map(|n| s.render(n))),
            Self::Date(d) => d.iter(domain, stop),
        }
    }

    pub(super) fn location(&self, text: &str) -> Result<String, Error> {
        match self {
            Self::Date(d) => d.location(text),
            _ => Ok(text.to_owned()),
        }
    }
}
