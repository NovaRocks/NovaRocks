// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use novarocks_connector_api::connector::{
    ConnectorDocumentVersion, DocumentIdentity, KeyedDocumentView,
};

use super::aggregate_state::{
    AGGREGATE_STATE_DOCUMENT_OWNER, BINDING_LAYOUT_REFERENCE, LAYOUT_FORMAT_VERSION, LAYOUT_NAME,
};
#[cfg(any(test, novarocks_dev_controls))]
use super::codec::DEFINITION_FORMAT_VERSION;
#[cfg(any(test, novarocks_dev_controls))]
use super::codec::keyed::{
    AGGREGATE_BINDING_FORMAT_VERSION, BINDING_FORMAT_VERSION, KEYED_INTERPRETATION_FORMAT_VERSION,
};
use super::codec::keyed::{VIEW_BINDING_FORMAT_VERSION, VIEW_INTERPRETATION_FORMAT_VERSION};
use super::codec::{PersistenceCodecError, STORAGE_MAPPING_FORMAT_VERSION};
use super::documents::MvDocumentError;
use super::keyed_documents::MV_DOCUMENT_OWNER;

#[cfg(any(test, novarocks_dev_controls))]
pub(crate) struct BindingEnvelope<'a> {
    pub binding: &'a ConnectorDocumentVersion,
    pub definition: &'a ConnectorDocumentVersion,
    pub interpretation: &'a ConnectorDocumentVersion,
    pub mapping: &'a ConnectorDocumentVersion,
    pub aggregate_layout: Option<&'a ConnectorDocumentVersion>,
}

pub(crate) struct ViewBindingEnvelope<'a> {
    pub binding: &'a ConnectorDocumentVersion,
    pub interpretation: &'a ConnectorDocumentVersion,
    pub mapping: &'a ConnectorDocumentVersion,
    pub aggregate_layout: Option<&'a ConnectorDocumentVersion>,
}

#[cfg(any(test, novarocks_dev_controls))]
pub(crate) fn inspect_binding(
    view: &KeyedDocumentView,
    root: DocumentIdentity,
) -> Result<BindingEnvelope<'_>, MvDocumentError> {
    let binding = exact_envelope(view, root, MV_DOCUMENT_OWNER, "binding")?;
    let reference_count = match binding.format().version() {
        BINDING_FORMAT_VERSION => 3,
        AGGREGATE_BINDING_FORMAT_VERSION => 4,
        version => {
            return Err(PersistenceCodecError::UnknownFormatVersion {
                document: "binding",
                version,
            }
            .into());
        }
    };
    if binding.references().len() != reference_count {
        return Err(invalid("unexpected binding references"));
    }

    let definition_id = required_reference(binding, "definition")?;
    let definition = exact_envelope(view, definition_id, MV_DOCUMENT_OWNER, "definition")?;
    let interpretation = exact_envelope(
        view,
        required_reference(binding, "interpretation")?,
        MV_DOCUMENT_OWNER,
        "interpretation",
    )?;
    if definition.format().version() != DEFINITION_FORMAT_VERSION
        || interpretation.format().version() != KEYED_INTERPRETATION_FORMAT_VERSION
        || !definition.references().is_empty()
        || interpretation.references().len() != 1
        || required_reference(interpretation, "definition")? != definition_id
    {
        return Err(invalid("incompatible D/L definition reference closure"));
    }

    let mapping = exact_envelope(
        view,
        required_reference(binding, "mapping")?,
        MV_DOCUMENT_OWNER,
        "mapping",
    )?;
    if mapping.format().version() != STORAGE_MAPPING_FORMAT_VERSION
        || !mapping.references().is_empty()
    {
        return Err(invalid("invalid storage mapping envelope"));
    }
    let aggregate_layout = if binding.format().version() == AGGREGATE_BINDING_FORMAT_VERSION {
        Some(layout_envelope(
            view,
            required_reference(binding, BINDING_LAYOUT_REFERENCE)?,
        )?)
    } else {
        None
    };
    Ok(BindingEnvelope {
        binding,
        definition,
        interpretation,
        mapping,
        aggregate_layout,
    })
}

pub(crate) fn inspect_view_binding(
    view: &KeyedDocumentView,
    root: DocumentIdentity,
) -> Result<ViewBindingEnvelope<'_>, MvDocumentError> {
    let binding = exact_envelope(view, root, MV_DOCUMENT_OWNER, "binding")?;
    if binding.format().version() != VIEW_BINDING_FORMAT_VERSION {
        return Err(PersistenceCodecError::UnknownFormatVersion {
            document: "binding",
            version: binding.format().version(),
        }
        .into());
    }
    let interpretation = exact_envelope(
        view,
        required_reference(binding, "interpretation")?,
        MV_DOCUMENT_OWNER,
        "interpretation",
    )?;
    let mapping = exact_envelope(
        view,
        required_reference(binding, "mapping")?,
        MV_DOCUMENT_OWNER,
        "mapping",
    )?;
    if interpretation.format().version() != VIEW_INTERPRETATION_FORMAT_VERSION
        || !interpretation.references().is_empty()
        || mapping.format().version() != STORAGE_MAPPING_FORMAT_VERSION
        || !mapping.references().is_empty()
    {
        return Err(invalid(
            "invalid view binding interpretation or mapping envelope",
        ));
    }
    let aggregate_layout = binding
        .references()
        .get(BINDING_LAYOUT_REFERENCE)
        .map(|id| layout_envelope(view, *id))
        .transpose()?;
    if binding.references().len() != 2 + usize::from(aggregate_layout.is_some()) {
        return Err(invalid("unexpected view binding references"));
    }
    Ok(ViewBindingEnvelope {
        binding,
        interpretation,
        mapping,
        aggregate_layout,
    })
}

fn layout_envelope(
    view: &KeyedDocumentView,
    id: DocumentIdentity,
) -> Result<&ConnectorDocumentVersion, MvDocumentError> {
    let layout = exact_envelope(view, id, AGGREGATE_STATE_DOCUMENT_OWNER, LAYOUT_NAME)?;
    if layout.format().version() != LAYOUT_FORMAT_VERSION || !layout.references().is_empty() {
        return Err(invalid("invalid aggregate state layout envelope"));
    }
    Ok(layout)
}

fn exact_envelope<'a>(
    view: &'a KeyedDocumentView,
    id: DocumentIdentity,
    owner: &str,
    name: &str,
) -> Result<&'a ConnectorDocumentVersion, MvDocumentError> {
    let version = view
        .versions
        .get(&id)
        .ok_or_else(|| invalid(format!("missing MV document version {name}")))?;
    if version.owner() != owner
        || version.name() != name
        || version.format().owner() != owner
        || version.format().name() != name
        || version.identity() != id
    {
        return Err(invalid(format!("invalid MV document envelope {name}")));
    }
    Ok(version)
}

fn required_reference(
    version: &ConnectorDocumentVersion,
    name: &str,
) -> Result<DocumentIdentity, MvDocumentError> {
    version
        .references()
        .get(name)
        .copied()
        .ok_or_else(|| invalid(format!("{} lacks {name} reference", version.name())))
}

fn invalid(message: impl Into<String>) -> MvDocumentError {
    MvDocumentError::Contract(message.into())
}
