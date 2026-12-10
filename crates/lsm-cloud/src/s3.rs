use std::future::Future;
use std::path::Path;

use bytes::Bytes;
use lsm_engine::{Error, Result, schemaless::BlobStore};
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStoreExt, WriteMultipart};
use tokio::io::AsyncReadExt;
use tokio::runtime::{Builder, Runtime};

const PART_BYTES: usize = 8 << 20;

#[derive(Clone)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "asterix-lsm".into(),
            access_key: "rustfsadmin".into(),
            secret_key: "rustfsadmin".into(),
            region: "us-east-1".into(),
        }
    }
}

impl S3Config {
    pub fn from_env() -> Self {
        let defaults = Self::default();
        Self {
            endpoint: std::env::var("S3_ENDPOINT").unwrap_or(defaults.endpoint),
            bucket: std::env::var("S3_BUCKET").unwrap_or(defaults.bucket),
            access_key: std::env::var("S3_ACCESS_KEY").unwrap_or(defaults.access_key),
            secret_key: std::env::var("S3_SECRET_KEY").unwrap_or(defaults.secret_key),
            region: std::env::var("S3_REGION").unwrap_or(defaults.region),
        }
    }
}

pub struct S3BlobStore {
    store: std::sync::Arc<AmazonS3>,
    runtime: Option<Runtime>,
}

impl S3BlobStore {
    pub fn new(config: &S3Config) -> Result<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()?;
        let store = {
            let _entered = runtime.enter();
            AmazonS3Builder::new()
                .with_endpoint(&config.endpoint)
                .with_bucket_name(&config.bucket)
                .with_access_key_id(&config.access_key)
                .with_secret_access_key(&config.secret_key)
                .with_region(&config.region)
                .with_allow_http(true)
                .with_virtual_hosted_style_request(false)
                .build()
                .map_err(s3_error)?
        };
        Ok(Self {
            store: store.into(),
            runtime: Some(runtime),
        })
    }

    fn run<T: Send + 'static>(
        &self,
        operation: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        // Wait for a task on the dedicated I/O runtime. This also works when a
        // synchronous caller is already on a DataFusion/Tokio worker.
        let task = self.runtime.as_ref().unwrap().spawn(operation);
        futures::executor::block_on(task).map_err(std::io::Error::other)?
    }
}

impl Drop for S3BlobStore {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

fn s3_error(error: object_store::Error) -> Error {
    let kind = match error {
        object_store::Error::NotFound { .. } => std::io::ErrorKind::NotFound,
        object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. } => std::io::ErrorKind::PermissionDenied,
        _ => std::io::ErrorKind::Other,
    };
    std::io::Error::new(kind, error).into()
}

fn path(key: &str) -> Result<ObjectPath> {
    ObjectPath::parse(key)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error).into())
}

impl BlobStore for S3BlobStore {
    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        let key = path(key)?;
        let data = Bytes::copy_from_slice(data);
        let store = self.store.clone();
        self.run(async move {
            store.put(&key, data.into()).await.map_err(s3_error)?;
            Ok(())
        })
    }

    fn put_file(&self, key: &str, path_on_disk: &Path) -> Result<()> {
        let key = path(key)?;
        let path_on_disk = path_on_disk.to_owned();
        let store = self.store.clone();
        self.run(async move {
            let mut file = tokio::fs::File::open(path_on_disk).await?;
            let mut remaining = file.metadata().await?.len();
            if remaining == 0 {
                store
                    .put(&key, Bytes::new().into())
                    .await
                    .map_err(s3_error)?;
                return Ok(());
            }
            let upload = store.put_multipart(&key).await.map_err(s3_error)?;
            let mut writer = WriteMultipart::new_with_chunk_size(upload, PART_BYTES);
            let transfer = async {
                while remaining > 0 {
                    writer.wait_for_capacity(4).await.map_err(s3_error)?;
                    let mut bytes = vec![0; remaining.min(PART_BYTES as u64) as usize];
                    file.read_exact(&mut bytes).await?;
                    remaining -= bytes.len() as u64;
                    writer.put(bytes.into());
                }
                Result::Ok(())
            }
            .await;
            if let Err(error) = transfer {
                let _ = writer.abort().await;
                return Err(error);
            }
            writer.finish().await.map_err(s3_error)?;
            Ok(())
        })
    }

    fn put_file_request_count(&self, bytes: u64) -> u64 {
        if bytes == 0 {
            1
        } else {
            2 + bytes.div_ceil(PART_BYTES as u64)
        }
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        let key = path(key)?;
        let store = self.store.clone();
        self.run(async move {
            let result = store.get(&key).await.map_err(s3_error)?;
            Ok(result.bytes().await.map_err(s3_error)?.to_vec())
        })
    }

    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let end = offset.checked_add(len as u64).ok_or(Error::Exhausted)?;
        if len == 0 {
            if offset > self.head_len(key)? {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
            return Ok(Vec::new());
        }
        let key = path(key)?;
        let store = self.store.clone();
        self.run(async move {
            let bytes = store.get_range(&key, offset..end).await.map_err(s3_error)?;
            if bytes.len() != len {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
            Ok(bytes.to_vec())
        })
    }

    fn head_len(&self, key: &str) -> Result<u64> {
        let key = path(key)?;
        let store = self.store.clone();
        self.run(async move { Ok(store.head(&key).await.map_err(s3_error)?.size) })
    }

    fn delete(&self, key: &str) -> Result<()> {
        let key = path(key)?;
        let store = self.store.clone();
        self.run(async move {
            match store.delete(&key).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(error) => Err(s3_error(error)),
            }
        })
    }

    fn exists(&self, key: &str) -> Result<bool> {
        match self.head_len(key) {
            Ok(_) => Ok(true),
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }
}
