use super::*;
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    rc::Rc,
};
use xxhash_rust::xxh3::xxh3_64;

const CURRENT_MAGIC: &[u8; 8] = b"TLNJCU01";
pub(crate) const MAX_GENERATIONS: usize = 64;
#[derive(Clone)]
pub(crate) struct Current {
    snapshot: u64,
    lsn: u64,
    bytes: u64,
    records: u64,
    logs: Vec<u64>,
    garbage: Vec<(bool, u64)>,
    pending: u64,
}
impl Current {
    pub(crate) fn encode(&self) -> io::Result<Bytes> {
        if self.logs.len() > MAX_GENERATIONS || self.garbage.len() > MAX_GENERATIONS * 2 {
            return Err(invalid("too many journal generations"));
        }
        let mut b = CURRENT_MAGIC.to_vec();
        for n in [
            self.snapshot,
            self.lsn,
            self.bytes,
            self.records,
            self.pending,
            self.logs.len() as u64,
            self.garbage.len() as u64,
        ] {
            b.extend_from_slice(&n.to_le_bytes());
        }
        for n in &self.logs {
            b.extend_from_slice(&n.to_le_bytes());
        }
        for (snapshot, n) in &self.garbage {
            b.extend_from_slice(&u64::from(*snapshot).to_le_bytes());
            b.extend_from_slice(&n.to_le_bytes());
        }
        b.extend_from_slice(&xxh3_64(&b).to_le_bytes());
        Ok(b.into())
    }
    pub(crate) fn decode(b: &[u8]) -> io::Result<Self> {
        if b.len() < 72
            || !b.starts_with(CURRENT_MAGIC)
            || xxh3_64(&b[..b.len() - 8])
                != u64::from_le_bytes(b[b.len() - 8..].try_into().unwrap())
        {
            return Err(invalid("journal CURRENT version/checksum"));
        }
        let mut input = &b[8..b.len() - 8];
        fn n(b: &mut &[u8]) -> io::Result<u64> {
            if b.len() < 8 {
                return Err(invalid("truncated CURRENT"));
            }
            let v = u64::from_le_bytes(b[..8].try_into().unwrap());
            *b = &b[8..];
            Ok(v)
        }
        let snapshot = n(&mut input)?;
        let lsn = n(&mut input)?;
        let bytes = n(&mut input)?;
        let records = n(&mut input)?;
        let pending = n(&mut input)?;
        let logs = n(&mut input)?;
        let garbage = n(&mut input)?;
        if logs == 0 || logs > MAX_GENERATIONS as u64 || garbage > 2 * MAX_GENERATIONS as u64 {
            return Err(invalid("CURRENT generation count"));
        }
        let logs = (0..logs)
            .map(|_| n(&mut input))
            .collect::<io::Result<Vec<_>>>()?;
        let garbage = (0..garbage)
            .map(|_| {
                let kind = n(&mut input)?;
                if kind > 1 {
                    return Err(invalid("CURRENT file kind"));
                }
                Ok((kind == 1, n(&mut input)?))
            })
            .collect::<io::Result<Vec<_>>>()?;
        if !input.is_empty()
            || snapshot == 0
            || logs[0] != snapshot
            || logs.windows(2).any(|p| Some(p[1]) != p[0].checked_add(1))
            || (pending != 0 && (pending == snapshot || pending != *logs.last().unwrap()))
            || garbage
                .iter()
                .any(|(s, g)| (*s && *g == snapshot) || (!s && logs.contains(g)))
        {
            return Err(invalid("CURRENT recovery set"));
        }
        Ok(Self {
            snapshot,
            lsn,
            bytes,
            records,
            logs,
            garbage,
            pending,
        })
    }
}
fn path(root: &Path, snapshot: bool, generation: u64) -> PathBuf {
    root.join(format!(
        "{}.{generation:020}",
        if snapshot { "snapshot" } else { "journal" }
    ))
}
fn stat(path: &Path) -> io::Result<u64> {
    Ok(std::fs::metadata(path)?.blocks() * 512)
}
fn write_sync(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut f = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}
fn publish_sync(root: &Path, current: &Current) -> io::Result<()> {
    write_sync(&root.join("CURRENT.tmp"), &current.encode()?)?;
    std::fs::rename(root.join("CURRENT.tmp"), root.join("CURRENT"))?;
    File::open(root)?.sync_all()
}
fn remove_sync(path: &Path) -> io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        r => r,
    }
}

pub(crate) struct Accounting {
    files: Mutex<BTreeMap<PathBuf, u64>>,
    total: Arc<AtomicU64>,
}
impl Accounting {
    fn set(&self, path: PathBuf, n: u64) {
        let mut files = self.files.lock().unwrap();
        files.insert(path, n);
        self.total.store(files.values().sum(), Ordering::Relaxed);
    }
    fn remove(&self, path: &Path) {
        let mut files = self.files.lock().unwrap();
        files.remove(path);
        self.total.store(files.values().sum(), Ordering::Relaxed);
    }
    fn rename(&self, from: &Path, to: PathBuf) {
        let mut files = self.files.lock().unwrap();
        let allocated = files.remove(from).unwrap_or(0);
        files.insert(to, allocated);
        self.total.store(files.values().sum(), Ordering::Relaxed);
    }
}
pub(crate) struct Disk {
    #[cfg(test)]
    control: Arc<crate::tests::Control>,
    root: PathBuf,
    current: Current,
    file: Rc<monoio::fs::File>,
    offset: u64,
    staged: Option<StagedWal>,
    options: StreamOptions,
    accounting: Arc<Accounting>,
}
struct StagedWal {
    file: Rc<monoio::fs::File>,
    start: u64,
}
struct Recovered<M> {
    root: PathBuf,
    current: Current,
    offset: u64,
    lsn: u64,
    machine: M,
    files: BTreeMap<PathBuf, u64>,
}
fn recover<M: Machine>(root: PathBuf, mut machine: M, threads: usize) -> io::Result<Recovered<M>> {
    std::fs::create_dir_all(&root)?;
    let current_bytes = (|| {
        let f = File::open(root.join("CURRENT"))?;
        let mut bytes = Vec::new();
        f.take(65537).read_to_end(&mut bytes)?;
        if bytes.len() > 65536 {
            return Err(invalid("journal CURRENT too large"));
        }
        Ok(bytes)
    })();
    let mut current = match current_bytes {
        Ok(b) => Current::decode(&b)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let c = Current {
                snapshot: 1,
                lsn: 0,
                bytes: 0,
                records: 0,
                logs: vec![1],
                garbage: Vec::new(),
                pending: 0,
            };
            write_sync(&path(&root, true, 1), &[])?;
            write_sync(&path(&root, false, 1), &[])?;
            File::open(&root)?.sync_all()?;
            publish_sync(&root, &c)?;
            c
        }
        Err(e) => return Err(e),
    };
    let snapshot_started = std::time::Instant::now();
    let snapshot = path(&root, true, current.snapshot);
    if std::fs::metadata(&snapshot)?.len() != current.bytes {
        return Err(invalid("snapshot length mismatch"));
    }
    let mut ordinal = 0;
    replay::read(&snapshot, false, threads, M::decode_snapshot, |n, r| {
        ordinal += 1;
        if n != ordinal {
            return Err(invalid("snapshot ordinal gap"));
        }
        machine.restore(r)
    })?;
    if ordinal != current.records {
        return Err(invalid("snapshot record count mismatch"));
    }
    machine.finish_snapshot_restore()?;
    let snapshot_ms = snapshot_started.elapsed().as_secs_f64() * 1000.0;
    let wal_started = std::time::Instant::now();
    let mut lsn = current.lsn;
    let mut offset = 0;
    let mut wal_bytes = 0;
    for (i, g) in current.logs.iter().enumerate() {
        offset = replay::read(
            &path(&root, false, *g),
            i + 1 == current.logs.len(),
            threads,
            M::decode,
            |n, r| {
                if Some(n) != lsn.checked_add(1) {
                    return Err(invalid("journal LSN gap"));
                }
                machine.apply(n, r)?;
                lsn = n;
                Ok(())
            },
        )?;
        wal_bytes += offset;
    }
    tracing::info!(path = %root.display(), snapshot_ms,
        wal_ms = wal_started.elapsed().as_secs_f64() * 1000.0,
        snapshot_bytes = current.bytes, wal_bytes, snapshot_records = ordinal,
        wal_records = lsn - current.lsn, recovery_threads = threads,
        "journal replay phases");
    let last = path(&root, false, *current.logs.last().unwrap());
    let file = OpenOptions::new().write(true).open(&last)?;
    if file.metadata()?.len() != offset {
        file.set_len(offset)?;
        file.sync_all()?;
    }
    for (s, g) in &current.garbage {
        remove_sync(&path(&root, *s, *g))?;
    }
    if current.pending != 0 {
        remove_sync(&path(&root, true, current.pending))?;
    }
    // A crash before CURRENT publication can leave the next generation named
    // on disk. It was never selected for replay by the current recovery set.
    if let Some(next) = current.logs.last().unwrap().checked_add(1) {
        remove_sync(&path(&root, true, next))?;
        remove_sync(&path(&root, false, next))?;
    }
    for name in ["CURRENT.tmp", "journal.tmp", "snapshot.tmp"] {
        remove_sync(&root.join(name))?;
    }
    current.garbage.clear();
    current.pending = 0;
    File::open(&root)?.sync_all()?;
    publish_sync(&root, &current)?;
    let mut files = BTreeMap::new();
    for p in std::iter::once(snapshot)
        .chain(current.logs.iter().map(|g| path(&root, false, *g)))
        .chain(std::iter::once(root.join("CURRENT")))
    {
        files.insert(p.clone(), stat(&p)?);
    }
    Ok(Recovered {
        root,
        current,
        offset,
        lsn,
        machine,
        files,
    })
}
async fn create(path: &Path) -> io::Result<monoio::fs::File> {
    monoio::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)
        .await
}
async fn remove(path: &Path) -> io::Result<()> {
    match monoio::fs::remove_file(path).await {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        r => r,
    }
}
async fn sync_dir(root: &Path) -> io::Result<()> {
    let f = monoio::fs::File::open(root).await?;
    f.sync_all().await?;
    f.close().await
}
impl Disk {
    #[cfg(test)]
    pub fn with_control(mut self, control: Arc<crate::tests::Control>) -> Self {
        self.control = control;
        self
    }
    pub async fn open<M: Machine>(
        root: PathBuf,
        machine: M,
        options: StreamOptions,
        threads: usize,
        total: Arc<AtomicU64>,
    ) -> io::Result<(Self, M, Lsn)> {
        let (send, wait) = oneshot::channel();
        std::thread::Builder::new()
            .name("journal-recover".into())
            .spawn(move || {
                let _ = send.send(recover(root, machine, threads));
            })?;
        let r = wait.await.map_err(io::Error::other)??;
        let file = monoio::fs::OpenOptions::new()
            .write(true)
            .open(path(&r.root, false, *r.current.logs.last().unwrap()))
            .await?;
        total.store(r.files.values().sum(), Ordering::Relaxed);
        Ok((
            Self {
                #[cfg(test)]
                control: Default::default(),
                root: r.root,
                current: r.current,
                offset: r.offset,
                staged: None,
                file: Rc::new(file),
                options,
                accounting: Arc::new(Accounting {
                    files: Mutex::new(r.files),
                    total,
                }),
            },
            r.machine,
            r.lsn,
        ))
    }
    pub fn checkpoint_due(&self) -> bool {
        self.offset >= self.options.checkpoint_bytes
    }
    pub fn append(&mut self, bytes: Bytes) -> io::Result<LocalBoxFuture<'static, io::Result<()>>> {
        let offset = self.offset;
        self.offset = offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| invalid("journal offset overflow"))?;
        let file = self.file.clone();
        let accounting = self.accounting.clone();
        let path = path(&self.root, false, *self.current.logs.last().unwrap());
        let staged = self.staged.as_ref().map(|wal| {
            (
                wal.file.clone(),
                offset - wal.start,
                self.root.join("journal.tmp"),
                bytes.clone(),
            )
        });
        #[cfg(test)]
        let control = self.control.clone();
        Ok(Box::pin(async move {
            #[cfg(test)]
            {
                control.writes.fetch_add(1, Ordering::Relaxed);
                crate::tests::pause(&control.write_pause).await;
            }
            file.write_all_at(bytes, offset).await.0?;
            if let Some((file, offset, path, bytes)) = staged {
                file.write_all_at(bytes, offset).await.0?;
                accounting.set(path, file.metadata().await?.blocks() * 512);
            }
            let n = file.metadata().await?.blocks() * 512;
            let old = accounting
                .files
                .lock()
                .unwrap()
                .get(&path)
                .copied()
                .unwrap_or(0);
            accounting.set(path, n.max(old));
            Ok(())
        }))
    }
    pub fn sync(&self) -> LocalBoxFuture<'static, io::Result<()>> {
        let f = self.file.clone();
        #[cfg(test)]
        let control = self.control.clone();
        Box::pin(async move {
            #[cfg(test)]
            {
                control.syncs.fetch_add(1, Ordering::Relaxed);
                crate::tests::pause(&control.sync_pause).await;
                if control.fail_sync.load(Ordering::Relaxed) {
                    return Err(io::Error::other("injected sync failure"));
                }
            }
            f.sync_all().await
        })
    }
    async fn publish(&self) -> io::Result<()> {
        let temp = self.root.join("CURRENT.tmp");
        let f = create(&temp).await?;
        f.write_all_at(self.current.encode()?, 0).await.0?;
        f.sync_all().await?;
        let n = f.metadata().await?.blocks() * 512;
        f.close().await?;
        monoio::fs::rename(temp, self.root.join("CURRENT")).await?;
        sync_dir(&self.root).await?;
        self.accounting.set(self.root.join("CURRENT"), n);
        Ok(())
    }
    pub async fn begin_checkpoint(&mut self) -> io::Result<u64> {
        self.sync().await?;
        let generation = self
            .current
            .logs
            .last()
            .unwrap()
            .checked_add(1)
            .ok_or_else(|| invalid("journal generation overflow"))?;
        let tmp = self.root.join("journal.tmp");
        let f = create(&tmp).await?;
        if self.current.logs.len() == MAX_GENERATIONS {
            // CURRENT has no room for another WAL. Mirror records after the
            // cut while the old WAL remains authoritative for acknowledgements.
            self.staged = Some(StagedWal {
                file: Rc::new(f),
                start: self.offset,
            });
            return Ok(generation);
        }
        f.sync_all().await?;
        let p = path(&self.root, false, generation);
        monoio::fs::rename(tmp, &p).await?;
        sync_dir(&self.root).await?;
        self.accounting.set(p, f.metadata().await?.blocks() * 512);
        self.current.logs.push(generation);
        self.current.pending = generation;
        self.publish().await?;
        #[cfg(test)]
        crate::tests::crash("rotate");
        self.file = Rc::new(f);
        self.offset = 0;
        Ok(generation)
    }
    pub fn snapshot<M: Machine>(
        &self,
        generation: u64,
        lsn: u64,
        snapshot: M::Snapshot,
        policy: Option<Arc<dyn Maintenance>>,
        slots: Arc<Semaphore>,
        life: Arc<lifecycle::Life>,
    ) -> LocalBoxFuture<'static, io::Result<Option<Snapshot>>> {
        let root = self.root.clone();
        let accounting = self.accounting.clone();
        #[cfg(test)]
        let control = self.control.clone();
        Box::pin(async move {
            // One shared service bounds snapshot encoder threads/buffers even
            // if thousands of namespaces cross the rotation threshold together.
            let Some(slot) = life.until_maintenance_end(slots.acquire_owned()).await else {
                return Ok(None);
            };
            let slot = Arc::new(slot.map_err(io::Error::other)?);
            let encoder_slot = slot.clone();
            // At most four chunks beyond the encoder's current frame. Blocking
            // sends happen only on the CPU encoder, never on the I/O runtime.
            let (send, mut receive) = mpsc::channel::<io::Result<Bytes>>(4);
            std::thread::Builder::new()
                .name("journal-snapshot".into())
                .spawn(move || {
                    let _slot = encoder_slot;
                    let mut buffer = Vec::new();
                    let mut ordinal = 0;
                    let result = (|| {
                        for item in snapshot {
                            if send.is_closed() {
                                return Err(stopped());
                            }
                            let bytes = item?;
                            ordinal += 1;
                            if !buffer.is_empty()
                                && buffer.len() + frame::HEADER + bytes.len() > 256 << 10
                            {
                                send.blocking_send(Ok(std::mem::take(&mut buffer).into()))
                                    .map_err(|_| stopped())?;
                            }
                            frame::encode_into(&mut buffer, ordinal, &bytes)?;
                        }
                        if !buffer.is_empty() {
                            send.blocking_send(Ok(buffer.into()))
                                .map_err(|_| stopped())?;
                        }
                        Ok::<_, io::Error>(())
                    })();
                    match result {
                        Err(e) => {
                            let _ = send.blocking_send(Err(e));
                        }
                        Ok(()) => {
                            let _ = send.blocking_send(Ok(Bytes::new()));
                        }
                    }
                })?;
            let temp = root.join("snapshot.tmp");
            let f = {
                let _io = match &policy {
                    Some(p) => match life.until_maintenance_end(p.io()).await {
                        Some(permit) => Some(permit),
                        None => return Ok(None),
                    },
                    None => None,
                };
                create(&temp).await?
            };
            let mut offset = 0;
            let mut records = 0;
            let mut encoded_all = false;
            while let Some(chunk) = life.until_maintenance_end(receive.recv()).await {
                let Some(bytes) = chunk else {
                    return Err(io::Error::other("snapshot encoder stopped"));
                };
                let bytes = bytes?;
                if bytes.is_empty() {
                    encoded_all = true;
                    break;
                }
                // Count validated local frames without decoding business state.
                let mut pos = 0;
                while pos < bytes.len() {
                    let n =
                        u32::from_le_bytes(bytes[pos + 8..pos + 12].try_into().unwrap()) as usize;
                    pos += frame::HEADER + n;
                    records += 1;
                }
                if let Some(p) = &policy {
                    if life
                        .until_maintenance_end(p.bytes(bytes.len()))
                        .await
                        .is_none()
                    {
                        return Ok(None);
                    }
                }
                let _io = match &policy {
                    Some(p) => match life.until_maintenance_end(p.io()).await {
                        Some(permit) => Some(permit),
                        None => return Ok(None),
                    },
                    None => None,
                };
                let n = bytes.len() as u64;
                f.write_all_at(bytes, offset).await.0?;
                offset += n;
                accounting.set(temp.clone(), f.metadata().await?.blocks() * 512);
            }
            if !encoded_all {
                return Ok(None);
            }
            #[cfg(test)]
            if life
                .until_maintenance_end(crate::tests::pause(&control.snapshot_finalize_pause))
                .await
                .is_none()
            {
                return Ok(None);
            }
            // Acquire outside the writer loop, which must keep serving callers
            // that can hold this permit. Retain it through CURRENT and cleanup.
            let io = match &policy {
                Some(p) => match life.until_maintenance_end(p.io()).await {
                    Some(permit) => Some(permit),
                    None => return Ok(None),
                },
                None => None,
            };
            f.sync_all().await?;
            accounting.set(temp, f.metadata().await?.blocks() * 512);
            f.close().await?;
            Ok(Some(Snapshot {
                generation,
                lsn,
                bytes: offset,
                records,
                policy,
                _io: io,
            }))
        })
    }
    pub async fn discard_snapshot(&mut self) {
        let staged = self.staged.take().is_some();
        for name in std::iter::once("snapshot.tmp").chain(staged.then_some("journal.tmp")) {
            let path = self.root.join(name);
            let unlink = async {
                #[cfg(test)]
                if self.control.fail_discard.load(Ordering::Relaxed) {
                    return Err(io::Error::other("injected checkpoint unlink failure"));
                }
                remove(&path).await
            };
            match unlink.await {
                Ok(()) => self.accounting.remove(&path),
                Err(error) => tracing::warn!(%error, path = %path.display(),
                    "leaving cancelled checkpoint file for recovery"),
            }
        }
    }
    pub async fn publish_snapshot(
        &mut self,
        snapshot: &Snapshot,
        life: &lifecycle::Life,
    ) -> io::Result<bool> {
        // The writer drained accepted batches before entering the handoff.
        // Both recovery sets must cover those appends before either can win.
        if let Some(wal) = &self.staged {
            self.file.sync_all().await?;
            wal.file.sync_all().await?;
            self.accounting.set(
                self.root.join("journal.tmp"),
                wal.file.metadata().await?.blocks() * 512,
            );
            #[cfg(test)]
            let _ = life
                .until_maintenance_end(crate::tests::pause(&self.control.handoff_pause))
                .await;
        }
        if life.maintenance_stopped() {
            return Ok(false);
        }

        let generation = snapshot.generation;
        let snapshot_tmp = self.root.join("snapshot.tmp");
        self.rename_accounted(snapshot_tmp, path(&self.root, true, generation))
            .await?;
        if self.staged.is_some() {
            let wal_tmp = self.root.join("journal.tmp");
            self.rename_accounted(wal_tmp, path(&self.root, false, generation))
                .await?;
        }
        sync_dir(&self.root).await?;
        #[cfg(test)]
        crate::tests::crash("snapshot_file");

        self.current.garbage.push((true, self.current.snapshot));
        for &g in &self.current.logs {
            if g < snapshot.generation {
                self.current.garbage.push((false, g));
            }
        }
        self.current.snapshot = snapshot.generation;
        self.current.lsn = snapshot.lsn;
        self.current.bytes = snapshot.bytes;
        self.current.records = snapshot.records;
        self.current.pending = 0;
        self.current.logs.clear();
        self.current.logs.push(generation);
        self.publish().await?;
        #[cfg(test)]
        crate::tests::crash("snapshot_current");
        #[cfg(test)]
        let _ = life
            .until_maintenance_end(crate::tests::pause(&self.control.handoff_published_pause))
            .await;
        // Once CURRENT is published, finish the switch even if stop arrived
        // during publication. The old WAL is no longer the recovery tail.
        if let Some(wal) = self.staged.take() {
            self.file = wal.file;
            self.offset -= wal.start;
        }
        Ok(true)
    }
    async fn rename_accounted(&self, from: PathBuf, to: PathBuf) -> io::Result<()> {
        monoio::fs::rename(&from, &to).await?;
        self.accounting.rename(&from, to);
        Ok(())
    }
    pub fn clean_snapshot(
        &self,
        snapshot: Snapshot,
        life: Arc<lifecycle::Life>,
    ) -> LocalBoxFuture<'static, io::Result<Option<Snapshot>>> {
        let garbage = self.current.garbage.clone();
        let root = self.root.clone();
        let accounting = self.accounting.clone();
        Box::pin(async move {
            for (s, g) in garbage {
                if life.maintenance_stopped() {
                    return Ok(None);
                }
                if let Some(p) = &snapshot.policy {
                    if life.until_maintenance_end(p.delete()).await.is_none() {
                        return Ok(None);
                    }
                }
                let p = path(&root, s, g);
                remove(&p).await?;
                accounting.remove(&p);
            }
            sync_dir(&root).await?;
            Ok(Some(snapshot))
        })
    }
    pub async fn finish_cleanup(&mut self) -> io::Result<()> {
        self.current.garbage.clear();
        #[cfg(test)]
        crate::tests::crash("cleanup");
        self.publish().await
    }
}
pub(crate) struct Snapshot {
    generation: u64,
    lsn: u64,
    bytes: u64,
    records: u64,
    policy: Option<Arc<dyn Maintenance>>,
    _io: Option<Box<dyn Send>>,
}
