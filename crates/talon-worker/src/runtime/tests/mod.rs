use std::collections::hash_map::DefaultHasher;
use std::collections::VecDeque;
use std::hash::{Hash, Hasher};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::SystemTime;

use async_trait::async_trait;
use bytes::Bytes;
use talon_core::{Backend, Error, ListPage, ListedObject, ObjectStat, Result};

use super::*;

fn expect_test_version(if_match: Option<&Version>, current: &str) -> Result<()> {
    if let Some(expected) = if_match {
        if expected.as_str() != current {
            return Err(Error::VersionMismatch {
                expected: expected.0.clone(),
                found: current.to_owned(),
            });
        }
    }
    Ok(())
}

struct MockBackend {
    calls: AtomicUsize,
}

#[async_trait]
impl BackendStore for MockBackend {
    async fn fetch_range(&self, object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if object.object_path == "failure" {
            Err(Error::Backend("simulated failure".into()))
        } else {
            Ok(Bytes::from_static(b"abcdefgh"))
        }
    }

    async fn fetch_range_if_match(
        &self,
        object: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
    ) -> Result<Bytes> {
        expect_test_version(if_match, "v1")?;
        self.fetch_range(object, offset, len).await
    }

    async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
        Ok(ObjectStat {
            len: 8,
            version: Version::new("v1"),
        })
    }

    async fn delete(&self, _object: &ObjectId) -> Result<()> {
        Ok(())
    }
}

mod paged;
mod routing;
mod versions;
mod whole;

fn request(path: &str) -> RangeRequest {
    RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", path),
        offset: 0,
        len: 4,
    }
}

fn runtime(backend: Arc<MockBackend>, metrics: WorkerMetrics, root: &PathBuf) -> WorkerRuntime {
    WorkerRuntime::new(
        WholeBlockStore::open(root).unwrap(),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend,
        8,
        0,
        metrics,
    )
    .with_test_maintenance()
    // Most tests assert version-sensitivity per read; a zero TTL keeps the
    // resolved-version cache from masking a source overwrite between reads.
    .with_version_ttl(Duration::ZERO)
}
fn runtime_l1(
    backend: Arc<MockBackend>,
    metrics: WorkerMetrics,
    root: &PathBuf,
    l2_capacity: u64,
    l1_capacity: u64,
    l1_page_size: u64,
) -> WorkerRuntime {
    WorkerRuntime::new_with_l1(
        WholeBlockStore::open(root).unwrap(),
        None,
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend,
        8,
        l2_capacity.div_ceil(8) * disk_unit(),
        l1_capacity,
        l1_page_size,
        metrics,
    )
    .with_version_ttl(Duration::ZERO)
}
/// Read the bytes a `Sendfile` outcome would transmit, straight from its fd.
pub(super) fn read_handle(outcome: ServeOutcome) -> Vec<u8> {
    use std::io::{Read, Seek, SeekFrom};
    match outcome {
        ServeOutcome::Sendfile(handle) => {
            // Dup: the descriptor is shared, so this reader must not close it.
            let mut f = std::fs::File::from(handle.fd.try_clone().unwrap());
            f.seek(SeekFrom::Start(handle.offset)).unwrap();
            let mut buf = vec![0u8; handle.len as usize];
            f.read_exact(&mut buf).unwrap();
            buf
        }
        ServeOutcome::SendfileMany(handles) => {
            // Concatenate the segments in order: this is what the wire sees
            // after N sendfile calls, so tests can assert on the payload.
            let mut out = Vec::new();
            for handle in handles {
                let mut f = std::fs::File::from(handle.fd.try_clone().unwrap());
                f.seek(SeekFrom::Start(handle.offset)).unwrap();
                let mut buf = vec![0u8; handle.len as usize];
                f.read_exact(&mut buf).unwrap();
                out.extend_from_slice(&buf);
            }
            out
        }
        ServeOutcome::Bytes(_) => panic!("expected Sendfile, got Bytes"),
    }
}
/// A backend whose block content is deterministic per absolute offset, so a
/// stitched multi-block read can be verified byte-for-byte.
struct RampBackend {
    block_size: u64,
}
#[async_trait]
impl BackendStore for RampBackend {
    async fn fetch_range(&self, _object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
        // Return one block worth of bytes starting at `offset`; byte i has
        // value (offset + i) % 251 (prime, so no accidental alignment).
        let n = len.min(self.block_size) as usize;
        let buf: Vec<u8> = (0..n).map(|i| ((offset + i as u64) % 251) as u8).collect();
        Ok(Bytes::from(buf))
    }

    async fn fetch_range_if_match(
        &self,
        object: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
    ) -> Result<Bytes> {
        expect_test_version(if_match, "v1")?;
        self.fetch_range(object, offset, len).await
    }

    async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
        Ok(ObjectStat {
            len: u64::MAX,
            version: Version::new("v1"),
        })
    }
}

struct CountingRampBackend {
    block_size: u64,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl BackendStore for CountingRampBackend {
    async fn fetch_range(&self, _object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let n = len.min(self.block_size) as usize;
        let buf: Vec<u8> = (0..n).map(|i| ((offset + i as u64) % 251) as u8).collect();
        Ok(Bytes::from(buf))
    }

    async fn fetch_range_if_match(
        &self,
        object: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
    ) -> Result<Bytes> {
        expect_test_version(if_match, "v1")?;
        self.fetch_range(object, offset, len).await
    }

    async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
        Ok(ObjectStat {
            len: u64::MAX,
            version: Version::new("v1"),
        })
    }
}

fn expected(offset: u64, len: u64) -> Bytes {
    Bytes::from(
        (0..len)
            .map(|i| ((offset + i) % 251) as u8)
            .collect::<Vec<u8>>(),
    )
}

fn runtime_with<B: BackendStore + 'static>(
    backend: Arc<B>,
    metrics: WorkerMetrics,
    root: &PathBuf,
    block_size: u32,
) -> WorkerRuntime {
    WorkerRuntime::new(
        WholeBlockStore::open(root).unwrap(),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend,
        block_size,
        0,
        metrics,
    )
    // Default to always-resolve so version-sensitivity assertions are not
    // masked by the version cache; caching is exercised explicitly below.
    .with_version_ttl(Duration::ZERO)
}
fn tmp_root() -> PathBuf {
    let mut hasher = DefaultHasher::new();
    SystemTime::now().hash(&mut hasher);
    std::thread::current().id().hash(&mut hasher);
    std::env::temp_dir().join(format!(
        "talon-runtime-{}-{}",
        std::process::id(),
        hasher.finish()
    ))
}
struct MutableBackend {
    body: std::sync::Mutex<Option<Bytes>>,
    version: std::sync::Mutex<String>,
    fetches: AtomicUsize,
    puts: AtomicUsize,
    deletes: AtomicUsize,
}

#[async_trait]
impl BackendStore for MutableBackend {
    async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        self.body
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Error::NotFound("deleted".into()))
    }

    async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
        let body = self.body.lock().unwrap();
        let body = body
            .as_ref()
            .ok_or_else(|| Error::NotFound("deleted".into()))?;
        Ok(ObjectStat {
            len: body.len() as u64,
            version: Version::new(self.version.lock().unwrap().clone()),
        })
    }

    async fn put(&self, _object: &ObjectId, body: Bytes) -> Result<Version> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        *self.body.lock().unwrap() = Some(body);
        *self.version.lock().unwrap() = "written-v2".into();
        Ok(Version::new("written-v2"))
    }

    async fn delete(&self, _object: &ObjectId) -> Result<()> {
        self.deletes.fetch_add(1, Ordering::SeqCst);
        *self.body.lock().unwrap() = None;
        Ok(())
    }
}

/// A backend whose reported version and body are swappable at runtime, and
/// which counts fetches, so a source "overwrite" can be simulated.
struct VersionedBackend {
    version: std::sync::Mutex<String>,
    body: std::sync::Mutex<Bytes>,
    fetches: AtomicUsize,
}

#[async_trait]
impl BackendStore for VersionedBackend {
    async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        Ok(self.body.lock().unwrap().clone())
    }

    async fn fetch_range_if_match(
        &self,
        object: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
    ) -> Result<Bytes> {
        let current = self.version.lock().unwrap().clone();
        expect_test_version(if_match, &current)?;
        self.fetch_range(object, offset, len).await
    }

    async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
        Ok(ObjectStat {
            len: self.body.lock().unwrap().len() as u64,
            version: Version::new(self.version.lock().unwrap().clone()),
        })
    }
}
