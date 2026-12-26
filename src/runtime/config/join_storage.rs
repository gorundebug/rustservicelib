use serde::{Deserialize, Serialize};

use crate::runtime::environment::{RuntimeError, RuntimeResult};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HashMapJoinStorageConfig {}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RocksDBJoinStorageConfig {
    pub path: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AerospikeJoinStorageConfig {
    pub hosts: String,
    pub namespace: String,
    pub set: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    pub timeout_ms: i32,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct JoinStorageGroup {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash_map: Option<HashMapJoinStorageConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rocksdb: Option<RocksDBJoinStorageConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aerospike: Option<AerospikeJoinStorageConfig>,
}

impl JoinStorageGroup {
    pub fn validate(&self) -> RuntimeResult<()> {
        let count = usize::from(self.hash_map.is_some())
            + usize::from(self.rocksdb.is_some())
            + usize::from(self.aerospike.is_some());
        if count != 1 {
            return Err(RuntimeError::InvalidConfiguration(
                "exactly one join storage must be specified".into(),
            ));
        }
        if self
            .rocksdb
            .as_ref()
            .is_some_and(|config| config.path.trim().is_empty())
        {
            return Err(RuntimeError::InvalidConfiguration(
                "RocksDB path is required".into(),
            ));
        }
        if self.aerospike.as_ref().is_some_and(|config| {
            config.hosts.trim().is_empty()
                || config.namespace.trim().is_empty()
                || config.set.trim().is_empty()
                || config.timeout_ms <= 0
        }) {
            return Err(RuntimeError::InvalidConfiguration(
                "Aerospike hosts, namespace, set and positive timeoutMs are required".into(),
            ));
        }
        Ok(())
    }
}
