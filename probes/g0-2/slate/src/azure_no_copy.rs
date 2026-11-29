//! Fail closed on Azure server-side copy in the diagnostic; not a cleanup barrier.

use async_trait::async_trait;
use futures_util::stream::BoxStream;
use slatedb::object_store::{self as os, path::Path, ObjectStore};
use std::{fmt, sync::Arc};

#[derive(Debug)]
pub struct AzureNoCopyStore {
    inner: Arc<dyn ObjectStore>,
}

impl AzureNoCopyStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self { inner }
    }
}

impl fmt::Display for AzureNoCopyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "azure-no-copy({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for AzureNoCopyStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: os::PutPayload,
        options: os::PutOptions,
    ) -> os::Result<os::PutResult> {
        self.inner.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: os::PutMultipartOptions,
    ) -> os::Result<Box<dyn os::MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }
    async fn get_opts(&self, path: &Path, options: os::GetOptions) -> os::Result<os::GetResult> {
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, os::Result<Path>>,
    ) -> BoxStream<'static, os::Result<Path>> {
        self.inner.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> os::Result<os::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: os::CopyOptions) -> os::Result<()> {
        Err(os::Error::NotSupported {
            source: Box::new(std::io::Error::other(
                "Azure diagnostic copy disabled before dispatch",
            )),
        })
    }
}
