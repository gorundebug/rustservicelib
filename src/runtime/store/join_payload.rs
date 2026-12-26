use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};

use async_trait::async_trait;

use super::{DynValue, JoinValues};
use crate::runtime::{
    config::{AerospikeJoinStorageConfig, JoinStorageGroup, RocksDBJoinStorageConfig},
    environment::{RuntimeError, RuntimeResult},
    serde::StreamSerde,
};

pub(crate) fn storage_error(error: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::JoinStorage(error.to_string())
}

#[async_trait]
pub(crate) trait JoinPayload: Send + Sync {
    async fn start(&self) -> RuntimeResult<()>;
    async fn stop(&self);
    async fn get(&self, id: &str) -> RuntimeResult<Vec<u8>>;
    async fn put(&self, id: &str, data: Vec<u8>, ttl: Duration) -> RuntimeResult<()>;
    async fn delete(&self, id: &str) -> RuntimeResult<()>;
}

trait ValueCodec: Send + Sync {
    fn encode(&self, value: &DynValue) -> RuntimeResult<Vec<u8>>;
    fn decode(&self, data: &[u8]) -> RuntimeResult<DynValue>;
}

struct TypedValueCodec<T>(Arc<dyn StreamSerde<T>>);

impl<T: Send + Sync + 'static> ValueCodec for TypedValueCodec<T> {
    fn encode(&self, value: &DynValue) -> RuntimeResult<Vec<u8>> {
        let value = value
            .downcast_ref::<T>()
            .ok_or_else(|| storage_error("invalid join input type"))?;
        self.0.serialize(value).map_err(storage_error)
    }

    fn decode(&self, data: &[u8]) -> RuntimeResult<DynValue> {
        Ok(Arc::new(self.0.deserialize(data).map_err(storage_error)?))
    }
}

#[derive(Default)]
pub(crate) struct JoinCodecs(RwLock<HashMap<usize, Box<dyn ValueCodec>>>);

impl JoinCodecs {
    pub(crate) fn register<T: Send + Sync + 'static>(
        &self,
        index: usize,
        serde: Arc<dyn StreamSerde<T>>,
    ) {
        self.0
            .write()
            .expect("join codecs poisoned")
            .insert(index, Box::new(TypedValueCodec(serde)));
    }

    pub(crate) fn encode(&self, values: &JoinValues) -> RuntimeResult<Vec<u8>> {
        fn count(output: &mut Vec<u8>, count: usize) -> RuntimeResult<()> {
            output.extend(u32::try_from(count).map_err(storage_error)?.to_be_bytes());
            Ok(())
        }
        let codecs = self.0.read().expect("join codecs poisoned");
        let mut output = Vec::new();
        count(&mut output, values.len())?;
        for (index, group) in values.iter().enumerate() {
            count(&mut output, group.len())?;
            if group.is_empty() {
                continue;
            }
            let codec = codecs
                .get(&index)
                .ok_or_else(|| storage_error(format!("join input {index} has no serializer")))?;
            for value in group {
                let encoded = codec.encode(value)?;
                count(&mut output, encoded.len())?;
                output.extend(encoded);
            }
        }
        Ok(output)
    }

    pub(crate) fn decode(&self, mut data: &[u8]) -> RuntimeResult<JoinValues> {
        fn count(data: &mut &[u8]) -> RuntimeResult<usize> {
            let (prefix, rest) = data
                .split_at_checked(4)
                .ok_or_else(|| storage_error("invalid join payload length"))?;
            let count = u32::from_be_bytes(prefix.try_into().expect("four bytes")) as usize;
            if count > rest.len() {
                return Err(storage_error("invalid join payload length"));
            }
            *data = rest;
            Ok(count)
        }
        let codecs = self.0.read().expect("join codecs poisoned");
        let mut values = Vec::new();
        for index in 0..count(&mut data)? {
            let mut group = Vec::new();
            let size = count(&mut data)?;
            if size > 0 {
                let codec = codecs.get(&index).ok_or_else(|| {
                    storage_error(format!("join input {index} has no serializer"))
                })?;
                for _ in 0..size {
                    let size = count(&mut data)?;
                    let (value, rest) = data.split_at(size);
                    group.push(codec.decode(value)?);
                    data = rest;
                }
            }
            values.push(group);
        }
        if !data.is_empty() {
            return Err(storage_error("trailing bytes in join payload"));
        }
        Ok(values)
    }
}

pub(crate) fn make_payload(
    storage: &JoinStorageGroup,
    service: &str,
    stream: &str,
) -> RuntimeResult<(&'static str, Option<Arc<dyn JoinPayload>>)> {
    storage.validate()?;
    if let Some(config) = &storage.rocksdb {
        return Ok(("rocksdb", Some(make_rocksdb(config, service, stream)?)));
    }
    if let Some(config) = &storage.aerospike {
        return Ok(("aerospike", Some(Arc::new(AerospikePayload::new(config)))));
    }
    Ok(("hashmap", None))
}

#[cfg(not(feature = "rocksdb"))]
fn make_rocksdb(
    _: &RocksDBJoinStorageConfig,
    _: &str,
    _: &str,
) -> RuntimeResult<Arc<dyn JoinPayload>> {
    Err(RuntimeError::InvalidConfiguration(
        "RocksDB Join requires the rocksdb Cargo feature".into(),
    ))
}

#[cfg(feature = "rocksdb")]
fn make_rocksdb(
    config: &RocksDBJoinStorageConfig,
    service: &str,
    stream: &str,
) -> RuntimeResult<Arc<dyn JoinPayload>> {
    use sha2::{Digest, Sha256};
    let root = &config.path;
    let digest = Sha256::digest(format!("{service}\0{stream}").as_bytes());
    let id = digest[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    Ok(Arc::new(RocksPayload {
        path: std::path::Path::new(&root).join(format!("join-{id}")),
        db: Arc::new(RwLock::new(None)),
    }))
}

#[cfg(feature = "rocksdb")]
struct RocksPayload {
    path: std::path::PathBuf,
    db: Arc<RwLock<Option<rocksdb::DB>>>,
}

#[cfg(feature = "rocksdb")]
impl RocksPayload {
    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&rocksdb::DB) -> RuntimeResult<T> + Send + 'static,
    ) -> RuntimeResult<T> {
        let holder = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let guard = holder.read().expect("RocksDB lock poisoned");
            operation(
                guard
                    .as_ref()
                    .ok_or_else(|| RuntimeError::ResourceStopped("RocksDB Join".into()))?,
            )
        })
        .await
        .map_err(storage_error)?
    }
}

#[cfg(feature = "rocksdb")]
#[async_trait]
impl JoinPayload for RocksPayload {
    async fn start(&self) -> RuntimeResult<()> {
        let holder = Arc::clone(&self.db);
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = holder.write().expect("RocksDB lock poisoned");
            std::fs::create_dir_all(path.parent().expect("join path has parent"))
                .map_err(storage_error)?;
            let mut options = rocksdb::Options::default();
            options.create_if_missing(true);
            if path.exists() {
                rocksdb::DB::destroy(&options, &path).map_err(storage_error)?;
            }
            *guard = Some(rocksdb::DB::open(&options, &path).map_err(storage_error)?);
            Ok(())
        })
        .await
        .map_err(storage_error)?
    }

    async fn stop(&self) {
        let holder = Arc::clone(&self.db);
        let path = self.path.clone();
        let result = tokio::task::spawn_blocking(move || {
            let mut guard = holder.write().expect("RocksDB lock poisoned");
            if guard.take().is_some() {
                rocksdb::DB::destroy(&rocksdb::Options::default(), &path).map_err(storage_error)?;
            }
            Ok::<(), RuntimeError>(())
        })
        .await;
        if let Err(error) = result.map_err(storage_error).and_then(|result| result) {
            ::tracing::error!(%error, "RocksDB Join stop failed");
        }
    }

    async fn get(&self, id: &str) -> RuntimeResult<Vec<u8>> {
        let id = id.to_owned();
        self.run(move |db| {
            db.get(id)
                .map_err(storage_error)?
                .ok_or_else(|| storage_error("join payload not found"))
        })
        .await
    }

    async fn put(&self, id: &str, data: Vec<u8>, _: Duration) -> RuntimeResult<()> {
        let id = id.to_owned();
        self.run(move |db| {
            let mut options = rocksdb::WriteOptions::default();
            options.disable_wal(true);
            db.put_opt(id, data, &options).map_err(storage_error)
        })
        .await
    }

    async fn delete(&self, id: &str) -> RuntimeResult<()> {
        let id = id.to_owned();
        self.run(move |db| db.delete(id).map_err(storage_error))
            .await
    }
}

struct AerospikePayload {
    hosts: String,
    namespace: String,
    set: String,
    user: String,
    password: String,
    timeout_ms: u32,
    client: tokio::sync::RwLock<Option<aerospike::Client>>,
}

impl AerospikePayload {
    fn new(config: &AerospikeJoinStorageConfig) -> Self {
        Self {
            hosts: config.hosts.clone(),
            namespace: config.namespace.clone(),
            set: config.set.clone(),
            user: config.username.clone(),
            password: config.password.clone(),
            timeout_ms: config.timeout_ms as u32,
            client: tokio::sync::RwLock::new(None),
        }
    }

    fn key(&self, id: &str) -> RuntimeResult<aerospike::Key> {
        aerospike::Key::new(
            &self.namespace,
            &self.set,
            aerospike::Value::String(id.to_owned()),
        )
        .map_err(storage_error)
    }

    fn timeout(&self, policy: &mut aerospike::policy::BasePolicy) {
        policy.total_timeout = self.timeout_ms;
        policy.socket_timeout = self.timeout_ms;
        policy.max_retries = 0;
        policy.read_touch_ttl = aerospike::policy::ReadTouchTtl::DontReset;
    }

    fn write_policy(&self, ttl: Duration) -> aerospike::WritePolicy {
        let seconds = ttl.as_secs().saturating_add(61).min((u32::MAX - 2) as u64) as u32;
        let mut policy =
            aerospike::WritePolicy::new(0, aerospike::policy::Expiration::Seconds(seconds));
        self.timeout(&mut policy.base_policy);
        policy
    }
}

#[async_trait]
impl JoinPayload for AerospikePayload {
    async fn start(&self) -> RuntimeResult<()> {
        let mut guard = self.client.write().await;
        let mut policy = aerospike::ClientPolicy {
            timeout: self.timeout_ms,
            ..Default::default()
        };
        if !self.user.is_empty() {
            policy.set_auth_mode(aerospike::policy::AuthMode::Internal(
                self.user.clone(),
                self.password.clone(),
            ));
        }
        let client = aerospike::Client::new(&policy, &self.hosts)
            .await
            .map_err(storage_error)?;
        let key = self.key(&format!("probe-{}", uuid::Uuid::new_v4()))?;
        let write_policy = self.write_policy(Duration::from_secs(1));
        let result = async {
            client
                .put(
                    &write_policy,
                    &key,
                    &[aerospike::Bin::new(
                        "payload",
                        aerospike::Value::Blob(vec![0]),
                    )],
                )
                .await?;
            client.delete(&write_policy, &key).await?;
            Ok::<(), aerospike::Error>(())
        }
        .await;
        if let Err(error) = result {
            let _ = client.close().await;
            return Err(storage_error(error));
        }
        *guard = Some(client);
        Ok(())
    }

    async fn stop(&self) {
        if let Some(client) = self.client.write().await.take()
            && let Err(error) = client.close().await
        {
            ::tracing::error!(%error, "Aerospike Join stop failed");
        }
    }

    async fn get(&self, id: &str) -> RuntimeResult<Vec<u8>> {
        let guard = self.client.read().await;
        let client = guard
            .as_ref()
            .ok_or_else(|| RuntimeError::ResourceStopped("Aerospike Join".into()))?;
        let mut policy = aerospike::ReadPolicy::default();
        self.timeout(&mut policy.base_policy);
        let record = client
            .get(&policy, &self.key(id)?, aerospike::Bins::All)
            .await
            .map_err(storage_error)?;
        match record.bins.get("payload") {
            Some(aerospike::Value::Blob(data)) => Ok(data.clone()),
            _ => Err(storage_error("invalid join payload")),
        }
    }

    async fn put(&self, id: &str, data: Vec<u8>, ttl: Duration) -> RuntimeResult<()> {
        let guard = self.client.read().await;
        let client = guard
            .as_ref()
            .ok_or_else(|| RuntimeError::ResourceStopped("Aerospike Join".into()))?;
        client
            .put(
                &self.write_policy(ttl),
                &self.key(id)?,
                &[aerospike::Bin::new("payload", aerospike::Value::Blob(data))],
            )
            .await
            .map_err(storage_error)
    }

    async fn delete(&self, id: &str) -> RuntimeResult<()> {
        let guard = self.client.read().await;
        let client = guard
            .as_ref()
            .ok_or_else(|| RuntimeError::ResourceStopped("Aerospike Join".into()))?;
        client
            .delete(&self.write_policy(Duration::ZERO), &self.key(id)?)
            .await
            .map_err(storage_error)?;
        Ok(())
    }
}
