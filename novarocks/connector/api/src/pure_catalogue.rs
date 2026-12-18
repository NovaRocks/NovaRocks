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

//! Installed pure preparation ports, independent of runtime connector bindings.

use crate::{
    ConnectorReadProgramCompileError, ConnectorReadProgramCompiler, ConnectorReadProgramRecipe,
    ConnectorWriteLayoutRecipe, ConnectorWriteLayoutRecipeCompiler, ConnectorWriteRecipe,
    ConnectorWriteRecipeCompileError, ConnectorWriteRecipeCompiler,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorName, ConnectorWriteLayoutRecipeDraft, ConnectorWriteRecipeDraft,
    FrozenConnectorRead,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::{collections::BTreeMap, error::Error, fmt, sync::Arc};

/// Authored by the host's complete connector manifest, independently of which
/// definitions were successfully installed. Facets describe pure port coverage;
/// an individual port still validates every relation kind and input shape.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PureConnectorManifestEntry {
    connector: ConnectorName,
    read: bool,
    write: bool,
    write_layout: bool,
}
impl PureConnectorManifestEntry {
    pub const fn new(connector: ConnectorName, read: bool, write: bool) -> Self {
        Self {
            connector,
            read,
            write,
            write_layout: false,
        }
    }
    pub const fn with_write_layout(mut self) -> Self {
        self.write_layout = true;
        self
    }
    pub const fn connector(&self) -> &ConnectorName {
        &self.connector
    }
    pub const fn read(&self) -> bool {
        self.read
    }
    pub const fn write(&self) -> bool {
        self.write
    }
}

/// Pure compilers receive complete inputs before Task resources are opened.
pub struct PureConnectorProgramDefinition<E: Error + 'static> {
    connector: ConnectorName,
    read: Option<Arc<dyn ConnectorReadProgramCompiler<Error = E>>>,
    write: Option<Arc<dyn ConnectorWriteRecipeCompiler<Error = E>>>,
    write_layout: Option<Arc<dyn ConnectorWriteLayoutRecipeCompiler<Error = E>>>,
}
impl<E: Error + 'static> PureConnectorProgramDefinition<E> {
    pub fn new(
        connector: ConnectorName,
        read: Option<Arc<dyn ConnectorReadProgramCompiler<Error = E>>>,
        write: Option<Arc<dyn ConnectorWriteRecipeCompiler<Error = E>>>,
    ) -> Self {
        Self {
            connector,
            read,
            write,
            write_layout: None,
        }
    }
    pub fn with_write_layout(
        mut self,
        layout: Arc<dyn ConnectorWriteLayoutRecipeCompiler<Error = E>>,
    ) -> Self {
        self.write_layout = Some(layout);
        self
    }
    pub const fn connector(&self) -> &ConnectorName {
        &self.connector
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PureConnectorCatalogError {
    DuplicateManifest(ConnectorName),
    EmptyManifestEntry(ConnectorName),
    DuplicateDefinition(ConnectorName),
    MissingDefinition(ConnectorName),
    UnexpectedDefinition(ConnectorName),
    CapabilityMismatch(ConnectorName),
    MissingConnector(ConnectorName),
    ReadUnavailable(ConnectorName),
    WriteUnavailable(ConnectorName),
    WriteLayoutUnavailable(ConnectorName),
    Control(CompileControlError),
}
impl fmt::Display for PureConnectorCatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (reason, connector) = match self {
            Self::DuplicateManifest(p) => ("duplicate manifest entry", p),
            Self::EmptyManifestEntry(p) => ("manifest entry has no pure facet", p),
            Self::DuplicateDefinition(p) => ("duplicate installed definition", p),
            Self::MissingDefinition(p) => ("manifest definition is not installed", p),
            Self::UnexpectedDefinition(p) => {
                ("installed definition is absent from the manifest", p)
            }
            Self::CapabilityMismatch(p) => ("installed pure facets differ from the manifest", p),
            Self::MissingConnector(p) => {
                ("connector is absent from the installed pure catalogue", p)
            }
            Self::ReadUnavailable(p) => ("connector has no pure read port", p),
            Self::WriteUnavailable(p) => ("connector has no pure write port", p),
            Self::WriteLayoutUnavailable(p) => ("connector has no pure write layout port", p),
            Self::Control(e) => return fmt::Display::fmt(e, f),
        };
        write!(f, "pure connector '{}': {reason}", connector.as_str())
    }
}
impl Error for PureConnectorCatalogError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Control(e) => Some(e),
            _ => None,
        }
    }
}
impl From<CompileControlError> for PureConnectorCatalogError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}

#[derive(Debug)]
pub enum PureConnectorProgramError<E: Error + 'static> {
    Catalog(PureConnectorCatalogError),
    Contract(ConnectorError),
    Connector(E),
    Control(CompileControlError),
}
impl<E: Error + 'static> fmt::Display for PureConnectorProgramError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Catalog(e) => fmt::Display::fmt(e, f),
            Self::Contract(e) => fmt::Display::fmt(e, f),
            Self::Connector(e) => fmt::Display::fmt(e, f),
            Self::Control(e) => fmt::Display::fmt(e, f),
        }
    }
}
impl<E: Error + 'static> Error for PureConnectorProgramError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Catalog(e) => Some(e),
            Self::Contract(e) => Some(e),
            Self::Connector(e) => Some(e),
            Self::Control(e) => Some(e),
        }
    }
}
impl<E: Error + 'static> From<CompileControlError> for PureConnectorProgramError<E> {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl<E: Error + 'static> From<PureConnectorCatalogError> for PureConnectorProgramError<E> {
    fn from(error: PureConnectorCatalogError) -> Self {
        match error {
            PureConnectorCatalogError::Control(e) => Self::Control(e),
            e => Self::Catalog(e),
        }
    }
}
impl<E: Error + 'static> From<ConnectorReadProgramCompileError<E>>
    for PureConnectorProgramError<E>
{
    fn from(error: ConnectorReadProgramCompileError<E>) -> Self {
        match error {
            ConnectorReadProgramCompileError::Contract(e) => Self::Contract(e),
            ConnectorReadProgramCompileError::Connector(e) => Self::Connector(e),
            ConnectorReadProgramCompileError::Control(e) => Self::Control(e),
        }
    }
}
impl<E: Error + 'static> From<ConnectorWriteRecipeCompileError<E>>
    for PureConnectorProgramError<E>
{
    fn from(error: ConnectorWriteRecipeCompileError<E>) -> Self {
        match error {
            ConnectorWriteRecipeCompileError::Contract(e) => Self::Contract(e),
            ConnectorWriteRecipeCompileError::Connector(e) => Self::Connector(e),
            ConnectorWriteRecipeCompileError::Control(e) => Self::Control(e),
        }
    }
}

/// Immutable installed definitions shared by task preparation. The catalogue
/// retains neither caller control nor read/write execution capabilities.
pub struct PureConnectorProgramCatalog<E: Error + 'static> {
    definitions: BTreeMap<ConnectorName, PureConnectorProgramDefinition<E>>,
}
impl<E: Error + 'static> PureConnectorProgramCatalog<E> {
    pub fn try_new(
        manifest: &[PureConnectorManifestEntry],
        definitions: Vec<PureConnectorProgramDefinition<E>>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, PureConnectorCatalogError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)?;
        let result = (|| {
            let mut expected = BTreeMap::new();
            for entry in manifest {
                let old = expected.insert(
                    entry.connector.clone(),
                    (entry.read, entry.write, entry.write_layout),
                );
                work.step()?;
                if old.is_some() {
                    return Err(PureConnectorCatalogError::DuplicateManifest(
                        entry.connector.clone(),
                    ));
                }
                if !entry.read && !entry.write && !entry.write_layout {
                    return Err(PureConnectorCatalogError::EmptyManifestEntry(
                        entry.connector.clone(),
                    ));
                }
            }
            let mut installed = BTreeMap::new();
            for definition in definitions {
                let id = definition.connector.clone();
                let expected_facets = expected.get(&id).copied();
                work.step()?;
                let Some((read, write, write_layout)) = expected_facets else {
                    return Err(PureConnectorCatalogError::UnexpectedDefinition(id));
                };
                if definition.read.is_some() != read
                    || definition.write.is_some() != write
                    || definition.write_layout.is_some() != write_layout
                {
                    return Err(PureConnectorCatalogError::CapabilityMismatch(id));
                }
                let duplicate = installed.insert(id.clone(), definition).is_some();
                work.step()?;
                if duplicate {
                    return Err(PureConnectorCatalogError::DuplicateDefinition(id));
                }
            }
            for id in expected.keys() {
                let installed_here = installed.contains_key(id);
                work.step()?;
                if !installed_here {
                    return Err(PureConnectorCatalogError::MissingDefinition(id.clone()));
                }
            }
            Ok(Self {
                definitions: installed,
            })
        })();
        if matches!(&result, Err(PureConnectorCatalogError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    }

    pub fn connector_count(&self) -> usize {
        self.definitions.len()
    }

    pub fn compile_read(
        &self,
        frozen: &FrozenConnectorRead,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadProgramRecipe, PureConnectorProgramError<E>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)?;
        let result = (|| {
            let id = &frozen.scan().recipe().binding().descriptor().connector_name;
            let definition = self.definitions.get(id);
            work.step()?;
            let definition = definition
                .ok_or_else(|| PureConnectorCatalogError::MissingConnector(id.clone()))?;
            let port = definition
                .read
                .as_ref()
                .ok_or_else(|| PureConnectorCatalogError::ReadUnavailable(id.clone()))?;
            work.flush()?;
            let recipe = ConnectorReadProgramRecipe::try_compile_with_connector(
                frozen,
                port.as_ref(),
                work.control(),
            )?;
            work.step()?;
            Ok(recipe)
        })();
        work.finish_result(result, PureConnectorProgramError::Control)
    }

    pub fn compile_write_layout(
        &self,
        draft: &ConnectorWriteLayoutRecipeDraft,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorWriteLayoutRecipe, PureConnectorProgramError<E>> {
        let id = &draft.binding().descriptor().connector_name;
        let definition = self
            .definitions
            .get(id)
            .ok_or_else(|| PureConnectorCatalogError::MissingConnector(id.clone()))?;
        let port = definition
            .write_layout
            .as_ref()
            .ok_or_else(|| PureConnectorCatalogError::WriteLayoutUnavailable(id.clone()))?;
        ConnectorWriteLayoutRecipe::compile(draft, port.as_ref(), control)
    }

    pub fn compile_write(
        &self,
        draft: &ConnectorWriteRecipeDraft,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorWriteRecipe, PureConnectorProgramError<E>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)?;
        let result = (|| {
            let id = &draft.binding().descriptor().connector_name;
            let definition = self.definitions.get(id);
            work.step()?;
            let definition = definition
                .ok_or_else(|| PureConnectorCatalogError::MissingConnector(id.clone()))?;
            let port = definition
                .write
                .as_ref()
                .ok_or_else(|| PureConnectorCatalogError::WriteUnavailable(id.clone()))?;
            work.flush()?;
            let recipe = ConnectorWriteRecipe::try_compile_with_connector(
                draft,
                port.as_ref(),
                work.control(),
            )?;
            work.step()?;
            Ok(recipe)
        })();
        work.finish_result(result, PureConnectorProgramError::Control)
    }
}

#[cfg(test)]
mod tests;
