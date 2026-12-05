//! Startup-only data cleanup belongs to the residency adapter, not talon-journal.
//! Each cleanup is idempotent and resolved durably before paths can be reused.
use super::paged_paths::{disk_dir, page_file, remove_empty_disk_dir, staged_file};
use super::*;
use std::{fs, io};

fn remove(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn sync_dir(path: &Path) -> io::Result<()> {
    match fs::File::open(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result?.sync_all(),
    }
}

impl Catalog {
    pub(super) fn reconcile(&self) -> anyhow::Result<()> {
        let pending = self.live.pending.read().unwrap();
        if pending.is_empty() {
            return Ok(());
        }
        let intents = pending.snapshot();
        drop(pending);
        let result = (|| {
            for (transaction, intent) in intents {
                let disk_id = intent.disk_id.expect("catalog transaction disk ID");
                let root = self.root.join(&intent.store);
                if Path::new(&intent.store)
                    .file_name()
                    .is_some_and(|name| name == "whole")
                {
                    let path = disk_id.path(&root, "blk");
                    remove(&path)?;
                    remove(&path.with_extension(format!("blk.catalog.{transaction}")))?;
                    sync_dir(path.parent().unwrap())?;
                } else {
                    let dir = disk_dir(&root, disk_id);
                    match intent.operation {
                        Operation::Put { page, .. } | Operation::DeletePage { page } => {
                            let path = page_file(&dir, page);
                            remove(&path)?;
                            remove(&staged_file(&path, transaction))?;
                            sync_dir(&dir)?;
                            remove_empty_disk_dir(&dir)?;
                        }
                        Operation::DeleteBlock => {
                            let pages = futures::executor::block_on(tokio::task::unconstrained(
                                self.pages(&intent.store, &intent.block),
                            ))?;
                            for page in pages {
                                remove(&page_file(&dir, page))?;
                            }
                            sync_dir(&dir)?;
                            match fs::remove_dir(&dir) {
                                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                                result => result?,
                            }
                            if let Some(parent) = dir.parent() {
                                sync_dir(parent)?;
                            }
                        }
                        Operation::PutWhole { .. } => unreachable!("validated store geometry"),
                    }
                }
                // A crash before this ack repeats the exact cleanup. A crash
                // after it cannot revive the pending intent or its residency.
                futures::executor::block_on(tokio::task::unconstrained(
                    self.journal
                        .append(Record::Resolve { transaction }, Ack::Durable),
                ))?;
            }
            // Durable Resolve records finish recovery. Checkpoint scheduling
            // starts after the residency index and access ages are restored.
            Ok(())
        })();
        if result.is_err() {
            self.journal.poison();
        }
        result
    }
}
