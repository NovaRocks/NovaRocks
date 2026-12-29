// SPDX-License-Identifier: Apache-2.0

use aws_config::{
    imds::region::ImdsRegionProvider, meta::region::ProvideRegion,
    profile::ProfileFileRegionProvider,
};

use crate::{IdentityError, Region, config};

/// Region discovery is independent of credential discovery, including for
/// anonymous requests and credentials delegated by an Iceberg REST catalog.
pub async fn resolve_region(explicit: Option<&str>) -> Result<Region, IdentityError> {
    if let Some(region) = explicit {
        return valid(region.to_owned()).ok_or(IdentityError::Region);
    }
    if let Ok(region) = std::env::var("AWS_REGION")
        && let Some(region) = valid(region)
    {
        return Ok(region);
    }
    // The SDK merges the credentials file over the config file.
    if let Some(region) = ProfileFileRegionProvider::builder()
        .profile_name(std::env::var("AWS_PROFILE").unwrap_or_else(|_| "default".into()))
        .build()
        .region()
        .await
        && !region.as_ref().trim().is_empty()
    {
        return Ok(region);
    }
    ImdsRegionProvider::builder()
        .configure(&config(None))
        .build()
        .region()
        .await
        .filter(|region| !region.as_ref().trim().is_empty())
        .ok_or(IdentityError::Region)
}

fn valid(region: String) -> Option<Region> {
    (!region.trim().is_empty()).then(|| Region::new(region))
}
