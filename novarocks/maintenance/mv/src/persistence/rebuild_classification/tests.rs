// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use super::*;

fn facts(byte: u8) -> DocumentRevision {
    DocumentRevision::try_from_bytes(&[byte; 32]).unwrap()
}

fn evidence() -> RebuildEvidence {
    RebuildEvidence {
        binding: BindingDigests {
            resolution: facts(1),
            dependencies: facts(2),
            outputs: facts(3),
        },
        interpretation: facts(4),
        mapping: facts(5),
    }
}

#[test]
fn classification_prioritizes_output_changes_and_preserves_transient_causes() {
    let stored = evidence();
    let mut current = stored;
    current.binding.resolution = facts(6);
    current.binding.outputs = facts(7);
    for replacement in [
        ReplacementEvidence::Complete(current),
        ReplacementEvidence::ChangedOutput(current.binding),
        ReplacementEvidence::IncompatibleStorage {
            binding: current.binding,
            target_revision: facts(9),
            cause: "physical mapping refusal",
        },
    ] {
        assert_eq!(
            classify_current_binding(stored, Ok(replacement)),
            Err(BindingRefusal::ChangedOutput),
        );
    }
    assert_eq!(
        classify_current_binding(
            stored,
            Err(DefinitionAnalysisFailure::Transient("cancelled"))
        ),
        Err(BindingRefusal::Transient("cancelled")),
    );
    assert_eq!(
        classify_current_binding(
            stored,
            Err(DefinitionAnalysisFailure::Deterministic("missing source")),
        ),
        Err(BindingRefusal::Analysis("missing source")),
    );
}

#[test]
fn compatible_changes_require_full_computation_only_while_the_facts_differ() {
    let stored = evidence();
    let classify = |current| {
        classify_current_binding::<String>(stored, Ok(ReplacementEvidence::Complete(current)))
    };
    let changes: [fn(&mut RebuildEvidence); 4] = [
        |value| value.binding.resolution = facts(6),
        |value| value.binding.dependencies = facts(7),
        |value| value.interpretation = facts(8),
        |value| value.mapping = facts(9),
    ];
    for change in changes {
        let mut current = stored;
        change(&mut current);
        assert_eq!(classify(current), Ok(CurrentBinding::FullRefresh));
        assert_eq!(classify(stored), Ok(CurrentBinding::Unchanged));
    }
}

#[test]
fn storage_refusal_keeps_the_original_cause() {
    let original = evidence();
    let incompatible = ReplacementEvidence::IncompatibleStorage {
        binding: original.binding,
        target_revision: facts(9),
        cause: "original physical mapping refusal",
    };
    assert_eq!(
        classify_current_binding(original, Ok(incompatible)),
        Err(BindingRefusal::IncompatibleStorage(
            "original physical mapping refusal"
        )),
    );
}
