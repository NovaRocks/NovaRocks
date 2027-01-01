// SPDX-License-Identifier: Apache-2.0

//! Object names are not filesystem paths. Keep OpenDAL's reader, resource
//! limits, retry, signing and HTTP admission. Resolve the exact key before
//! signing and decode ListObjectsV2 names before any filesystem conversion.

use super::{
    BoundFile, FileCancellation, FileError, FileResult, FsListEntry, FsListStream, FsLocation,
    FsScheme, ObjectStoreEndpointIdentity, S3Archive, map_opendal_error,
    object_store_signing::invalid,
};
use http::{Method, Request, Response, StatusCode, Uri};
use opendal::{
    Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter, MetadataBuilder,
    OperationContext, Operator,
    options::ListOptions,
    raw::{
        OpList, Service, Timestamp,
        oio::{self, List},
        percent_encode_path,
    },
};
use serde::Deserialize;
use std::{borrow::Cow, sync::Arc};
use url::Url;

pub(super) fn validate(path: &str) -> FileResult<()> {
    // URL transports resolve these components even if the service treats
    // them literally. Never redirect the caller to a different object.
    if path.split('/').any(|part| matches!(part, "." | "..")) {
        return Err(FileError::unsupported(
            "object keys containing dot segments cannot be carried by the HTTP transport",
        ));
    }
    Ok(())
}

// Only keys which the high-level API would normalize need a private
// request view. The SDK still prepares the range and all preconditions.
pub(super) fn read_view(file: &BoundFile) -> (Cow<'_, Operator>, &str) {
    let operator = &file.access.operator;
    let key = file.operator_relative_path();
    if file.access.scheme != FsScheme::ObjectStore
        || (key.trim() == key
            && !key.contains("//")
            && !key.starts_with('/')
            && !key.ends_with('/'))
    {
        return (Cow::Borrowed(operator), key);
    }
    let base = operator.base_context();
    let transport = HttpTransporter::new(ObjectKey {
        key: percent_encode_path(key),
        inner: base.http_transport().clone(),
    });
    let view = operator
        .clone()
        .with_context(base.with_http_transport(transport));
    (Cow::Owned(view), "object")
}

struct ObjectKey {
    key: String,
    inner: HttpTransporter,
}
impl HttpTransport for ObjectKey {
    async fn fetch(&self, mut request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        if !matches!(*request.method(), Method::GET | Method::HEAD) {
            return Err(invalid("object read view only allows GET and HEAD"));
        }
        let uri = request.uri();
        let base = uri
            .path()
            .strip_suffix("/object")
            .ok_or_else(|| invalid("unexpected object read path"))?;
        let mut path = format!("{base}/{}", self.key);
        if let Some(query) = uri.query() {
            path.push('?');
            path.push_str(query);
        }
        let mut parts = uri.clone().into_parts();
        parts.path_and_query = Some(
            path.parse()
                .map_err(|_| invalid("invalid object request path"))?,
        );
        *request.uri_mut() =
            Uri::from_parts(parts).map_err(|_| invalid("invalid object request URI"))?;
        self.inner.fetch(request).await
    }
}

pub(super) fn bucket_url(endpoint: &ObjectStoreEndpointIdentity) -> FileResult<Arc<str>> {
    let mut url = Url::parse(&endpoint.endpoint)
        .map_err(|_| FileError::invalid("invalid object endpoint"))?;
    if endpoint.use_path_style {
        url.path_segments_mut()
            .map_err(|_| FileError::invalid("invalid object endpoint"))?
            .pop_if_empty()
            .push(&endpoint.bucket);
    } else {
        let host = format!(
            "{}.{}",
            endpoint.bucket,
            url.host_str()
                .ok_or_else(|| FileError::invalid("missing object endpoint host"))?
        );
        url.set_host(Some(&host))
            .map_err(|_| FileError::invalid("invalid bucket hostname"))?;
    }
    Ok(Arc::from(url.as_str()))
}

pub(super) fn list(
    operator: &Operator,
    location: FsLocation,
    mut key: String,
    recursive: bool,
    cancellation: FileCancellation,
) -> FileResult<FsListStream> {
    if !key.is_empty() && !key.ends_with('/') {
        key.push('/');
    }
    // Empty is the bucket root. An absolute path includes exactly one
    // separator followed by the complete (possibly slash-prefixed) key.
    let path = if key.is_empty() {
        key
    } else {
        format!("/{key}")
    };
    let entries = operator
        .service()
        .list(
            operator.context(),
            &path,
            ListOptions {
                recursive,
                ..Default::default()
            }
            .into(),
        )
        .map_err(|error| map_opendal_error("start listing objects", error))?;
    let bucket = format!(
        "{}://{}/",
        location.uri_scheme().expect("object scheme"),
        location.authority().expect("object bucket")
    );
    let next = move |mut entries: oio::Lister| {
        let root = bucket.clone();
        let cancel = cancellation.clone();
        async move {
            cancel.check()?;
            let result = tokio::select! {
              biased;
              err=cancel.ended()=>return Err(err),
              result=entries.next()=>result.map_err(|error|map_opendal_error("list objects",error))?
            };
            let Some(entry) = result else { return Ok(None) };
            let file = FsListEntry {
                location: format!("{root}{}", entry.path()),
                size: entry.metadata().content_length(),
                is_dir: entry.metadata().is_dir(),
                modified_ms: entry
                    .metadata()
                    .last_modified()
                    .map(|t| t.into_inner().as_millisecond()),
                archive: entry.metadata().user_metadata().and_then(|values| {
                    let restored = values.get("restore-expiry").is_some();
                    match values.get("archive")? {
                        "GLACIER" => Some(S3Archive::Glacier { restored }),
                        "DEEP_ARCHIVE" => Some(S3Archive::DeepArchive { restored }),
                        _ => None,
                    }
                }),
            };
            Ok(Some((file, entries)))
        }
    };
    Ok(Box::pin(futures::stream::try_unfold(entries, next)))
}

struct ListObjects {
    ctx: OperationContext,
    target: Arc<str>,
    prefix: String,
    recursive: bool,
    s3: bool,
}
pub(super) fn pages(
    ctx: &OperationContext,
    target: Arc<str>,
    absolute: &str,
    args: OpList,
    s3: bool,
) -> opendal::Result<oio::Lister> {
    let prefix = absolute.strip_prefix('/').unwrap_or_default().to_owned();
    Ok(Box::new(oio::PageLister::new(ListObjects {
        ctx: ctx.clone(),
        target,
        prefix,
        recursive: args.recursive(),
        s3,
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Page {
    is_truncated: bool,
    next_continuation_token: Option<String>,
    encoding_type: Option<String>,
    #[serde(default)]
    contents: Vec<Object>,
    #[serde(default)]
    common_prefixes: Vec<Directory>,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Object {
    key: String,
    size: u64,
    last_modified: Option<String>,
    storage_class: Option<String>,
    restore_status: Option<RestoreStatus>,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RestoreStatus {
    restore_expiry_date: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Directory {
    prefix: String,
}

impl oio::PageList for ListObjects {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> opendal::Result<()> {
        let mut query = format!("{}?list-type=2&encoding-type=url", self.target);
        if !self.prefix.is_empty() {
            query.push_str("&prefix=");
            query.push_str(&percent_encode_path(&self.prefix));
        }
        if !self.recursive {
            query.push_str("&delimiter=/");
        }
        if !ctx.token.is_empty() {
            query.push_str("&continuation-token=");
            query.push_str(&percent_encode_path(&ctx.token));
        }
        let mut request = Request::get(query);
        if self.s3 {
            request = request.header("x-amz-optional-object-attributes", "RestoreStatus");
        }
        let request = request
            .body(Buffer::new())
            .map_err(|_| invalid("invalid ListObjectsV2 request"))?;
        let response = self.ctx.http_transport().send(request).await?;
        let status = response.status();
        if status != StatusCode::OK {
            let error = match status {
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                    Error::new(ErrorKind::PermissionDenied, "object listing denied")
                }
                StatusCode::NOT_FOUND => Error::new(ErrorKind::NotFound, "object bucket not found"),
                StatusCode::TOO_MANY_REQUESTS => {
                    Error::new(ErrorKind::RateLimited, "object listing throttled").set_temporary()
                }
                _ if status.is_server_error() => {
                    Error::new(ErrorKind::Unexpected, "object listing failed").set_temporary()
                }
                _ => invalid("unexpected ListObjectsV2 response"),
            };
            return Err(error.with_context("status", status.as_str()));
        }
        let body = response.into_body().to_bytes();
        let page: Page = quick_xml::de::from_reader(body.as_ref())
            .map_err(|e| invalid("invalid ListObjectsV2 XML").set_source(e))?;
        let encoded = match page.encoding_type.as_deref() {
            Some("url") => true,
            None => false,
            _ => return Err(invalid("unknown object key encoding")),
        };
        let decode = |key: String| -> opendal::Result<String> {
            let key = if encoded {
                percent_encoding::percent_decode_str(&key)
                    .decode_utf8()
                    .map_err(|_| invalid("object key is not UTF-8"))?
                    .into_owned()
            } else {
                key
            };
            if key.is_empty() || !key.starts_with(&self.prefix) {
                return Err(invalid(
                    "object listing returned a key outside the requested prefix",
                ));
            }
            Ok(key)
        };
        let token = if page.is_truncated {
            page.next_continuation_token
                .filter(|s| !s.is_empty() && s != &ctx.token)
                .ok_or_else(|| invalid("truncated object listing did not advance"))?
        } else {
            String::new()
        };
        let mut entries = Vec::with_capacity(page.contents.len() + page.common_prefixes.len());
        for dir in page.common_prefixes {
            let key = decode(dir.prefix)?;
            if !key.ends_with('/') {
                return Err(invalid("object listing returned a malformed directory"));
            }
            entries.push(oio::Entry::with(key, MetadataBuilder::dir().build()));
        }
        for object in page.contents {
            let key = decode(object.key)?;
            let metadata = if key.ends_with('/') {
                MetadataBuilder::dir()
            } else {
                let mut metadata = MetadataBuilder::file(object.size);
                if let Some(modified) = object.last_modified {
                    metadata.last_modified(modified.parse::<Timestamp>()?);
                }
                // This private lister builds the metadata from the service XML.
                // It never accepts user-provided object metadata as archive facts.
                if self.s3
                    && let Some(class @ ("GLACIER" | "DEEP_ARCHIVE")) =
                        object.storage_class.as_deref()
                {
                    let mut archive = vec![("archive".to_owned(), class.to_owned())];
                    if let Some(expiry) = object.restore_status.and_then(|s| s.restore_expiry_date)
                    {
                        archive.push((
                            "restore-expiry".to_owned(),
                            expiry.parse::<Timestamp>()?.to_string(),
                        ));
                    }
                    metadata.user_metadata(archive);
                }
                metadata
            };
            entries.push(oio::Entry::with(key, metadata.build()));
        }
        ctx.entries.extend(entries);
        ctx.done = !page.is_truncated;
        ctx.token = token;
        Ok(())
    }
}
