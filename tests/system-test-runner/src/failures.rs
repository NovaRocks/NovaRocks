// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

//! Record only failures the caller actually observed. Opaque scenario errors
//! stop collection, even if a process happened to exit with status one.
use anyhow::{Error, Result};
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Source {
    Assertion,
    Preparation,
    Service,
    Driver,
    Timeout,
    Observation,
    Cleanup,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Failure {
    pub source: Source,
    pub phase: String,
}

impl Source {
    pub fn at(self, phase: &str) -> Failure {
        Failure {
            source: self,
            phase: phase.to_owned(),
        }
    }
}

impl Failure {
    pub fn attach(self, error: Error) -> Error {
        error.context(Failures(vec![self]))
    }
}

#[derive(Debug)]
pub(crate) struct Failures(pub Vec<Failure>);

impl fmt::Display for Failures {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.0)
    }
}

pub(crate) fn causes(error: &Error) -> Vec<Failure> {
    error
        .downcast_ref::<Failures>()
        .map(|f| f.0.clone())
        .unwrap_or_else(|| vec![Source::Unknown.at("scenario")])
}

/// Keep the primary diagnostic and each independently observed failure.
pub(crate) fn combine<T>(primary: Result<T>, other: Result<()>, failure: Failure) -> Result<T> {
    match (primary, other) {
        (result, Ok(())) => result,
        (Ok(_), Err(error)) => Err(failure.attach(error)),
        (Err(error), Err(additional)) => {
            let mut failures = causes(&error);
            let diagnostic = format!("{}: {additional:#}", failure.phase);
            failures.push(failure);
            Err(error.context(diagnostic).context(Failures(failures)))
        }
    }
}
