use super::*;

/// Fully-resolved FUSE client configuration.
///
/// Mirrors the layered pattern of [`WorkerConfig`]: a resolved struct plus an
/// optional-field [`FuseConfigPatch`] folded across defaults < file < env < CLI.
/// The FUSE client is read-only; these knobs tune where it mounts, which
/// coordinator it asks for placement, and its client-side caching / readahead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuseConfig {
    /// Directory to mount the Talon filesystem at.
    pub mountpoint: PathBuf,
    /// Address of the coordinator to resolve placement + membership against.
    pub coordinator: String,
    /// Mount-relative backend namespace to enumerate at startup.
    ///
    /// Must name at least a backend and bucket/container, for example
    /// `s3/my-bucket` or `az/my-container/datasets`.
    pub namespace_prefix: String,
    /// Logical block size in bytes (must match the cluster's; 256 MiB default).
    pub block_size: u32,
    /// Placement-cache entry TTL in milliseconds.
    ///
    /// A cached block→owners mapping is treated as a miss once older than this,
    /// bounding how long a client can act on stale placement before refreshing.
    pub placement_ttl_ms: u64,
    /// Number of blocks to prefetch ahead once a sequential read run is detected.
    ///
    /// `0` disables readahead entirely.
    pub readahead_blocks: u32,
}

mod fuse_defaults {
    pub const MOUNTPOINT: &str = "/mnt/talon";
    pub const COORDINATOR: &str = "127.0.0.1:7000";

    scalar_defaults! {
        BLOCK_SIZE: u32 = 268435456,
        PLACEMENT_TTL_MS: u64 = 5000,
        READAHEAD_BLOCKS: u32 = 4,
    }
}

impl Default for FuseConfig {
    fn default() -> Self {
        Self {
            mountpoint: PathBuf::from(fuse_defaults::MOUNTPOINT),
            coordinator: fuse_defaults::COORDINATOR.into(),
            namespace_prefix: String::new(),
            block_size: fuse_defaults::BLOCK_SIZE,
            placement_ttl_ms: fuse_defaults::PLACEMENT_TTL_MS,
            readahead_blocks: fuse_defaults::READAHEAD_BLOCKS,
        }
    }
}

/// An optional-field overlay for [`FuseConfig`].
///
/// Deserialized from the config file, and also assembled from env and CLI
/// layers. Every field is optional so a layer only overrides what it sets.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FuseConfigPatch {
    /// Override for [`FuseConfig::mountpoint`].
    pub mountpoint: Option<PathBuf>,
    /// Override for [`FuseConfig::coordinator`].
    pub coordinator: Option<String>,
    /// Override for [`FuseConfig::namespace_prefix`].
    pub namespace_prefix: Option<String>,
    /// Override for [`FuseConfig::block_size`].
    pub block_size: Option<u32>,
    /// Override for [`FuseConfig::placement_ttl_ms`].
    pub placement_ttl_ms: Option<u64>,
    /// Override for [`FuseConfig::readahead_blocks`].
    pub readahead_blocks: Option<u32>,
}

impl Patch for FuseConfigPatch {
    fn merge(self, base: Self) -> Self {
        Self {
            mountpoint: self.mountpoint.or(base.mountpoint),
            coordinator: self.coordinator.or(base.coordinator),
            namespace_prefix: self.namespace_prefix.or(base.namespace_prefix),
            block_size: self.block_size.or(base.block_size),
            placement_ttl_ms: self.placement_ttl_ms.or(base.placement_ttl_ms),
            readahead_blocks: self.readahead_blocks.or(base.readahead_blocks),
        }
    }
}

/// Single source of truth for the FUSE client's `TALON_FUSE_*` environment
/// variables, shared by the parser and the documentation generator.
pub const FUSE_ENV_SCHEMA: &[ConfigVar] = &[
    ConfigVar {
        env: "TALON_FUSE_MOUNTPOINT",
        key: "mountpoint",
        default: Some(fuse_defaults::MOUNTPOINT),
        cli: true,
        secret: false,
        help: "Directory to mount the Talon filesystem at.",
    },
    ConfigVar {
        env: "TALON_FUSE_COORDINATOR",
        key: "coordinator",
        default: Some(fuse_defaults::COORDINATOR),
        cli: true,
        secret: false,
        help: "Coordinator address for placement and membership.",
    },
    ConfigVar {
        env: "TALON_FUSE_NAMESPACE_PREFIX",
        key: "namespace_prefix",
        default: None,
        cli: true,
        secret: false,
        help: "Backend namespace to enumerate (for example, `az/container`).",
    },
    ConfigVar {
        env: "TALON_FUSE_BLOCK_SIZE",
        key: "block_size",
        default: Some(fuse_defaults::text::BLOCK_SIZE),
        cli: true,
        secret: false,
        help: "Logical block size (bytes); must match the cluster.",
    },
    ConfigVar {
        env: "TALON_FUSE_PLACEMENT_TTL_MS",
        key: "placement_ttl_ms",
        default: Some(fuse_defaults::text::PLACEMENT_TTL_MS),
        cli: false,
        secret: false,
        help: "Placement-cache entry TTL (ms).",
    },
    ConfigVar {
        env: "TALON_FUSE_READAHEAD_BLOCKS",
        key: "readahead_blocks",
        default: Some(fuse_defaults::text::READAHEAD_BLOCKS),
        cli: false,
        secret: false,
        help: "Client-side readahead depth in blocks.",
    },
];

pub(crate) mod fuse_env {
    pub const MOUNTPOINT: &str = "TALON_FUSE_MOUNTPOINT";
    pub const COORDINATOR: &str = "TALON_FUSE_COORDINATOR";
    pub const NAMESPACE_PREFIX: &str = "TALON_FUSE_NAMESPACE_PREFIX";
    pub const BLOCK_SIZE: &str = "TALON_FUSE_BLOCK_SIZE";
    pub const PLACEMENT_TTL_MS: &str = "TALON_FUSE_PLACEMENT_TTL_MS";
    pub const READAHEAD_BLOCKS: &str = "TALON_FUSE_READAHEAD_BLOCKS";
}

impl FuseConfigPatch {
    /// Parse a patch from a TOML config-file string.
    pub fn from_toml(s: &str) -> Result<Self> {
        toml::from_str(s).map_err(|e| Error::Other(format!("invalid config file: {e}")))
    }

    /// Read a patch from a TOML file path. A missing file yields an empty patch.
    pub fn from_file(path: &std::path::Path) -> Result<Self> {
        match std::fs::read_to_string(path) {
            Ok(s) => Self::from_toml(&s),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e.into()),
        }
    }

    /// Assemble a patch from `TALON_FUSE_*` environment variables.
    ///
    /// Recognized keys: `TALON_FUSE_MOUNTPOINT`, `TALON_FUSE_COORDINATOR`,
    /// `TALON_FUSE_NAMESPACE_PREFIX`, `TALON_FUSE_BLOCK_SIZE`,
    /// `TALON_FUSE_PLACEMENT_TTL_MS`, `TALON_FUSE_READAHEAD_BLOCKS`.
    pub fn from_env() -> Result<Self> {
        Self::from_env_with(|k| std::env::var(k).ok())
    }

    /// Like [`from_env`](Self::from_env) but with an injectable lookup, for tests.
    pub fn from_env_with(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let parse_u32 = |v: String, k: &str| {
            v.parse::<u32>()
                .map_err(|_| Error::Other(format!("{k}: invalid u32: {v:?}")))
        };
        let parse_u64 = |v: String, k: &str| {
            v.parse::<u64>()
                .map_err(|_| Error::Other(format!("{k}: invalid u64: {v:?}")))
        };
        Ok(Self {
            mountpoint: get(fuse_env::MOUNTPOINT).map(PathBuf::from),
            coordinator: get(fuse_env::COORDINATOR),
            namespace_prefix: get(fuse_env::NAMESPACE_PREFIX),
            block_size: get(fuse_env::BLOCK_SIZE)
                .map(|v| parse_u32(v, fuse_env::BLOCK_SIZE))
                .transpose()?,
            placement_ttl_ms: get(fuse_env::PLACEMENT_TTL_MS)
                .map(|v| parse_u64(v, fuse_env::PLACEMENT_TTL_MS))
                .transpose()?,
            readahead_blocks: get(fuse_env::READAHEAD_BLOCKS)
                .map(|v| parse_u32(v, fuse_env::READAHEAD_BLOCKS))
                .transpose()?,
        })
    }
}

impl FuseConfig {
    /// Resolve config across all layers: defaults < file < env < CLI.
    pub fn resolve(
        file: FuseConfigPatch,
        env: FuseConfigPatch,
        cli: FuseConfigPatch,
    ) -> Result<Self> {
        let merged = cli.merge(env).merge(file);
        let d = FuseConfig::default();
        let cfg = FuseConfig {
            mountpoint: merged.mountpoint.unwrap_or(d.mountpoint),
            coordinator: merged.coordinator.unwrap_or(d.coordinator),
            namespace_prefix: merged.namespace_prefix.unwrap_or(d.namespace_prefix),
            block_size: merged.block_size.unwrap_or(d.block_size),
            placement_ttl_ms: merged.placement_ttl_ms.unwrap_or(d.placement_ttl_ms),
            readahead_blocks: merged.readahead_blocks.unwrap_or(d.readahead_blocks),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Fail fast on invalid configuration with an actionable message.
    pub fn validate(&self) -> Result<()> {
        if self.mountpoint.as_os_str().is_empty() {
            return Err(Error::Other("mountpoint must not be empty".into()));
        }
        if self.coordinator.is_empty() {
            return Err(Error::Other("coordinator address must not be empty".into()));
        }
        // Accept the historical absolute-looking spelling (`/s3/bucket`), but
        // otherwise require a canonical namespace path. Empty, `.` and `..`
        // components are ambiguous once the prefix is mapped into the FUSE
        // tree and can cause the mounted path to address a different object.
        // One trailing slash is meaningful after a non-empty key prefix (for
        // example, `s3/bucket/dir/` must not also match `dir2`) and is retained.
        let trimmed = self
            .namespace_prefix
            .strip_prefix('/')
            .unwrap_or(&self.namespace_prefix);
        if trimmed.starts_with('/') {
            return Err(Error::Other(format!(
                "namespace_prefix must not contain multiple leading slashes: {:?}",
                self.namespace_prefix
            )));
        }
        let parts: Vec<&str> = trimmed.split('/').collect();
        let backend = parts.first().copied().unwrap_or_default();
        if !matches!(
            backend.parse::<crate::Backend>(),
            Ok(parsed) if parsed.prefix() == backend
        ) {
            return Err(Error::Other(format!(
                "namespace_prefix must start with a supported backend (s3, gcs, or az): {:?}",
                self.namespace_prefix
            )));
        }
        let bucket = parts.get(1).copied().unwrap_or_default();
        if matches!(bucket, "" | "." | "..") {
            return Err(Error::Other(format!(
                "namespace_prefix must name a bucket/container (for example, az/container): {:?}",
                self.namespace_prefix
            )));
        }
        const MAX_FUSE_COMPONENT_BYTES: usize = 255;
        let invalid_component = parts.iter().enumerate().any(|(index, component)| {
            let is_key_trailing_slash =
                index + 1 == parts.len() && index >= 3 && component.is_empty();
            matches!(*component, "." | "..")
                || (component.is_empty() && !is_key_trailing_slash)
                || component.as_bytes().contains(&0)
                || component.len() > MAX_FUSE_COMPONENT_BYTES
        });
        if invalid_component {
            return Err(Error::Other(format!(
                "namespace_prefix contains an empty, `.` or `..` component, a NUL byte, or a component longer than {MAX_FUSE_COMPONENT_BYTES} bytes: {:?}",
                self.namespace_prefix
            )));
        }
        if self.block_size == 0 {
            return Err(Error::Other("block_size must be > 0".into()));
        }
        Ok(())
    }
}
