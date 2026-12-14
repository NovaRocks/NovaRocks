// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

/// Product disposition of a materialized-view refresh failure.
///
/// Keep the original failure and publication evidence. A temporary shortage
/// ends this refresh step. A later submission must verify any pending work.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvRefreshFailureClass {
    InconsistentContent,
    IncompleteEvidence,
    PublicationNotApplied,
    AdmissionRefused,
    NotStarted,
    MarkerOutcomeUnknown,
    TemporaryShortage,
    BindingChanged,
    RecoveryUnavailable,
    InvalidDataOrFormat,
}
