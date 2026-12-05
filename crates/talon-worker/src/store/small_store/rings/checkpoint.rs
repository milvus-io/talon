//! Store-side recency tracking and checkpoint admission.
use super::SmallObjectStore;
use crate::meta::packed::catalog::AccessHandle;
use crate::meta::packed::key::{SmallIdentity, SmallKey, SmallStoreKey};
use crate::small_store::{
    access::{encode_keyed_age, open_access, Flush},
    format,
};
use bytes::Bytes;
use std::{io, sync::Arc};
use tokio::{sync::watch, time::Instant as TokioInstant};

const SHUTDOWN_DELTA_BYTES: u64 = 16 << 20;

impl SmallObjectStore {
    /// Startup/configuration only; normal flushes do not walk resident keys.
    pub(crate) fn enable_access_tracking(&self) -> io::Result<()> {
        if self.access_dirty.enable() {
            return Ok(());
        }
        if self.has_recency() {
            self.journal.restore_compact_access(open_access);
            return Ok(());
        }
        let restore = self
            .policy()
            .map_or(true, |policy| policy.enable_small_clock());
        for stream in self.streams() {
            let mut directory = stream.entries.write().unwrap();
            let entries: Vec<_> = directory.iter().collect();
            for (key, loc) in entries {
                if let Some(access) = loc.access {
                    let access = self.attach_access(key.clone(), access.enable_clock(), false);
                    directory.attach_access(&key, access);
                }
            }
        }
        if restore {
            self.restore_access();
        }
        Ok(())
    }

    pub(crate) fn track_access(&self, id: &(impl SmallStoreKey + ?Sized)) -> io::Result<()> {
        format::validate_key(&id.view())?;
        if !self.access_dirty.enabled() {
            return Ok(());
        }
        if self.has_recency() {
            if let Some(loc) = self.lookup_entry(&id.view())? {
                loc.touch();
            }
            return Ok(());
        }
        for stream in self.streams() {
            let mut entries = stream.entries.write().unwrap();
            let key = entries
                .get_key_value(&id.view())
                .map(|(key, _)| key.clone());
            if let Some(key) = key {
                let loc = entries.get(&key).unwrap();
                if let Some(access) = loc.access {
                    let access = self.attach_access(key.clone(), access, true);
                    entries.attach_access(&key, access);
                }
                break;
            }
        }
        Ok(())
    }

    pub(in crate::store::small_store) fn attach_access(
        &self,
        key: SmallKey,
        access: AccessHandle,
        dirty: bool,
    ) -> AccessHandle {
        let token = self.access_dirty.attach(key, access.clock().clone(), dirty);
        access.track_small(token)
    }

    pub(crate) async fn checkpoint_access(
        self: &Arc<Self>,
        budget: Option<Arc<crate::background::BackgroundBudget>>,
        stop: Option<&watch::Receiver<bool>>,
    ) -> io::Result<()> {
        let stop = stop.cloned();
        let store = self.clone();
        self.tasks
            .run(async move {
                store
                    .flush_access(budget.as_deref(), Flush::Periodic(stop.as_ref()))
                    .await
            })
            .await
    }

    pub(crate) async fn checkpoint_access_on_shutdown(
        self: &Arc<Self>,
        budget: Option<Arc<crate::background::BackgroundBudget>>,
        deadline: TokioInstant,
    ) -> io::Result<()> {
        let store = self.clone();
        self.tasks
            .run(async move {
                store
                    .flush_access(
                        budget.as_deref(),
                        Flush::Shutdown {
                            deadline,
                            bytes: SHUTDOWN_DELTA_BYTES,
                        },
                    )
                    .await
            })
            .await
    }

    pub(in crate::store::small_store) async fn flush_access(
        self: &Arc<Self>,
        budget: Option<&crate::background::BackgroundBudget>,
        flush: Flush<'_>,
    ) -> io::Result<()> {
        let _gate = flush.wait(self.access_checkpoint.lock()).await?;
        self.enable_access_tracking()?;
        let result = if self.has_recency() {
            self.journal.checkpoint_compact_access(budget, flush).await
        } else {
            self.checkpoint_keyed_access(budget, flush).await
        };
        self.journal.finish_access_checkpoint(flush, result).await
    }

    async fn checkpoint_keyed_access(
        self: &Arc<Self>,
        budget: Option<&crate::background::BackgroundBudget>,
        flush: Flush<'_>,
    ) -> io::Result<()> {
        let prepare = self.clone();
        let stop = match flush {
            Flush::Periodic(stop) => stop.cloned(),
            _ => None,
        };
        let shutdown = match flush {
            Flush::Shutdown { deadline, bytes } => Some((deadline, bytes)),
            _ => None,
        };
        let Some((state, full, bytes)) = tokio::task::spawn_blocking(move || -> io::Result<_> {
            let flush = shutdown.map_or(Flush::Periodic(stop.as_ref()), |(deadline, bytes)| {
                Flush::Shutdown { deadline, bytes }
            });
            let (mut state, full) = prepare
                .journal
                .prepare_keyed_checkpoint(|| prepare.access_dirty.take_overflow());
            if full && !flush.allows_full() {
                return Ok(None);
            }
            flush.check()?;
            let pending = prepare.access_dirty.take_pending();
            let mut bytes = Vec::new();
            if full {
                bytes = state.start_keyed_snapshot()?;
                for stream in prepare.streams() {
                    flush.check()?;
                    let entries: Vec<_> = stream
                        .entries
                        .read()
                        .unwrap()
                        .iter()
                        .filter_map(|(key, loc)| {
                            loc.access.clone().map(|access| (key.clone(), access))
                        })
                        .collect();
                    for (key, access) in entries {
                        flush.check()?;
                        encode_keyed_age(&mut bytes, &key, access.sample_small())?;
                    }
                }
            } else {
                for token in pending {
                    flush.check()?;
                    let key = token.consume();
                    if let Some(last_access) = prepare
                        .lookup_entry(key)?
                        .and_then(|loc| loc.access)
                        .and_then(|access| access.sample_dirty(&token))
                    {
                        encode_keyed_age(&mut bytes, key, last_access)?;
                        if bytes.len() as u64 > flush.byte_limit() {
                            return Err(io::ErrorKind::Interrupted.into());
                        }
                    }
                }
            }
            Ok(Some((state, full, Bytes::from(bytes))))
        })
        .await
        .map_err(io::Error::other)??
        else {
            return Ok(());
        };
        #[cfg(test)]
        self.journal.control.access.pause_access_flush().await;
        self.journal
            .write_keyed_checkpoint(state, full, bytes, budget, flush)
            .await
    }
}
