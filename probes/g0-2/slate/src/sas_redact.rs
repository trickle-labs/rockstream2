//! Sanitizes all SAS-backed store errors while preserving object-store categories.
use async_trait::async_trait;
use futures_util::{stream::BoxStream, TryFutureExt, TryStreamExt};
use sha2::{Digest, Sha256};
use slatedb::object_store::{self as os, path::Path, ObjectStore};
use std::{fmt, sync::Arc};

pub(crate) fn redacted_path_digest(path: &str) -> String {
    format!("[redacted:{:x}]", Sha256::digest(path.as_bytes()))
}

fn sanitized(error: os::Error) -> os::Error {
    let source = || -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(std::io::Error::other("Azure SAS operation failed"))
    };
    match error {
        os::Error::NotFound { path, .. } => os::Error::NotFound {
            path: redacted_path_digest(&path),
            source: source(),
        },
        os::Error::AlreadyExists { .. } => os::Error::AlreadyExists {
            path: "[redacted]".into(),
            source: source(),
        },
        os::Error::Precondition { .. } => os::Error::Precondition {
            path: "[redacted]".into(),
            source: source(),
        },
        os::Error::NotModified { .. } => os::Error::NotModified {
            path: "[redacted]".into(),
            source: source(),
        },
        os::Error::PermissionDenied { .. } => os::Error::PermissionDenied {
            path: "[redacted]".into(),
            source: source(),
        },
        os::Error::Unauthenticated { .. } => os::Error::Unauthenticated {
            path: "[redacted]".into(),
            source: source(),
        },
        os::Error::NotSupported { .. } => os::Error::NotSupported { source: source() },
        _ => os::Error::Generic {
            store: "Azure SAS",
            source: source(),
        },
    }
}

pub struct RedactedStore(pub Arc<dyn ObjectStore>);
impl fmt::Debug for RedactedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Azure SAS store")
    }
}
impl fmt::Display for RedactedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Azure SAS store")
    }
}
struct RedactedUpload(Box<dyn os::MultipartUpload>);
impl fmt::Debug for RedactedUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Azure SAS upload")
    }
}
#[async_trait]
impl os::MultipartUpload for RedactedUpload {
    fn put_part(&mut self, data: os::PutPayload) -> os::UploadPart {
        Box::pin(self.0.put_part(data).map_err(sanitized))
    }
    async fn complete(&mut self) -> os::Result<os::PutResult> {
        self.0.complete().await.map_err(sanitized)
    }
    async fn abort(&mut self) -> os::Result<()> {
        self.0.abort().await.map_err(sanitized)
    }
}
#[async_trait]
impl ObjectStore for RedactedStore {
    async fn put_opts(
        &self,
        p: &Path,
        v: os::PutPayload,
        o: os::PutOptions,
    ) -> os::Result<os::PutResult> {
        self.0.put_opts(p, v, o).await.map_err(sanitized)
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: os::PutMultipartOptions,
    ) -> os::Result<Box<dyn os::MultipartUpload>> {
        Ok(Box::new(RedactedUpload(
            self.0.put_multipart_opts(p, o).await.map_err(sanitized)?,
        )))
    }
    async fn get_opts(&self, p: &Path, o: os::GetOptions) -> os::Result<os::GetResult> {
        let mut r = self.0.get_opts(p, o).await.map_err(sanitized)?;
        r.payload = match r.payload {
            os::GetResultPayload::Stream(stream) => {
                os::GetResultPayload::Stream(Box::pin(stream.map_err(sanitized)))
            }
            _ => {
                return Err(sanitized(os::Error::NotSupported {
                    source: Box::new(std::io::Error::other("unsupported")),
                }))
            }
        };
        Ok(r)
    }
    fn delete_stream(
        &self,
        p: BoxStream<'static, os::Result<Path>>,
    ) -> BoxStream<'static, os::Result<Path>> {
        Box::pin(
            self.0
                .delete_stream(Box::pin(p.map_err(sanitized)))
                .map_err(sanitized),
        )
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        Box::pin(self.0.list(p).map_err(sanitized))
    }
    fn list_with_offset(
        &self,
        p: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        Box::pin(self.0.list_with_offset(p, offset).map_err(sanitized))
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> os::Result<os::ListResult> {
        self.0.list_with_delimiter(p).await.map_err(sanitized)
    }
    async fn copy_opts(&self, from: &Path, to: &Path, o: os::CopyOptions) -> os::Result<()> {
        self.0.copy_opts(from, to, o).await.map_err(sanitized)
    }
    async fn rename_opts(&self, from: &Path, to: &Path, o: os::RenameOptions) -> os::Result<()> {
        self.0.rename_opts(from, to, o).await.map_err(sanitized)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn categories_and_debug_never_reveal_paths_or_sources() {
        let secret = "secret-marker-sig";
        let source = || -> Box<dyn std::error::Error + Send + Sync> {
            Box::new(std::io::Error::other(secret))
        };
        for error in [
            os::Error::NotFound {
                path: secret.into(),
                source: source(),
            },
            os::Error::AlreadyExists {
                path: secret.into(),
                source: source(),
            },
            os::Error::Precondition {
                path: secret.into(),
                source: source(),
            },
            os::Error::PermissionDenied {
                path: secret.into(),
                source: source(),
            },
            os::Error::Generic {
                store: "Azure",
                source: source(),
            },
        ] {
            let safe = sanitized(error);
            assert!(!format!("{safe:?} {safe}").contains(secret));
        }
        assert!(matches!(
            sanitized(os::Error::Precondition {
                path: secret.into(),
                source: source()
            }),
            os::Error::Precondition { .. }
        ));
        assert!(matches!(
            sanitized(os::Error::AlreadyExists {
                path: secret.into(),
                source: source()
            }),
            os::Error::AlreadyExists { .. }
        ));
    }
}
