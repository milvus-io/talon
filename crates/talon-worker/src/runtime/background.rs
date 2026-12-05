//! Worker maintenance registrations; scheduling policy lives in `background`.
use super::{
    async_eviction::EvictionCycle, namespaces::CacheIdentity, ownership_gc::OwnershipGc, Worker,
    WorkerRuntime,
};
use crate::background::{BackgroundBudget, BackgroundHandle, BackgroundScheduler};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use talon_core::WorkerConfig;

/// Unified worker GC, checkpoint, disk cleanup, and capacity eviction lifecycle.
pub struct WorkerBackground {
    scheduler: BackgroundHandle,
    worker: Arc<Worker>,
}
impl WorkerBackground {
    /// Start maintenance using validated configuration.
    /// Ownership cleanup requires the resolved persistent identity in `config.node_id`.
    pub fn start(worker: Arc<Worker>, config: &WorkerConfig) -> Self {
        Self::start_with_stale_policy(worker, config, super::stale_gc::DEFAULT_STALE_GC_POLICY)
    }

    pub(super) fn start_with_stale_policy(
        worker: Arc<Worker>,
        config: &WorkerConfig,
        policy: super::stale_gc::StaleGcPolicy,
    ) -> Self {
        let runtime = worker.default_runtime();
        let mut scheduler = BackgroundScheduler::new(config.background_task_concurrency)
            .with_metrics(runtime.metrics.registry.clone());
        let w = worker.clone();
        scheduler.register("small_object_gc", Duration::from_secs(1), move || {
            let w = w.clone();
            async move {
                for namespace in w.namespace_runtimes() {
                    namespace
                        .gc_small_idle_at(crate::residency::clock::access_millis())
                        .await;
                    namespace.maintain_small_background().await;
                }
            }
        });
        let global_gc = crate::page_gc::PageGcConfig::from(config);
        let initial_namespaces = worker.namespace_runtimes();
        let period = WorkerRuntime::tti_gc_period(&initial_namespaces, runtime, &global_gc);
        let w = worker.clone();
        let gc_schedule = Arc::new(tokio::sync::Mutex::new(SliceSchedule::default()));
        scheduler.register_adaptive("tti_gc", period, move || {
            let w = w.clone();
            let schedule = gc_schedule.clone();
            async move {
                let mut schedule = schedule.lock().await;
                for namespace in w.namespace_runtimes() {
                    namespace.run_tti_gc_slice(&mut schedule).await;
                }
                Some(schedule.delay(period))
            }
        });
        let w = worker.clone();
        let cleanup_period = Duration::from_secs(config.file_cleanup_interval_hours * 3600);
        let cleanup_schedule = Arc::new(tokio::sync::Mutex::new(SliceSchedule::default()));
        scheduler.register_adaptive("file_cleanup", cleanup_period, move || {
            let w = w.clone();
            let schedule = cleanup_schedule.clone();
            async move {
                let mut schedule = schedule.lock().await;
                for namespace in w.namespace_runtimes() {
                    namespace
                        .run_file_cleanup_slice(&mut schedule, cleanup_period)
                        .await;
                }
                Some(schedule.delay(cleanup_period))
            }
        });
        {
            let w = worker.clone();
            let period =
                WorkerRuntime::access_checkpoint_period(&initial_namespaces, runtime, &global_gc);
            let last_checkpoint = Arc::new(Mutex::new(HashMap::new()));
            let last_small_checkpoint = Arc::new(Mutex::new(HashMap::new()));
            let stop = scheduler.stop_signal();
            scheduler.register("access_checkpoint", period, move || {
                let w = w.clone();
                let last = last_checkpoint.clone();
                let last_small = last_small_checkpoint.clone();
                let stop = stop.clone();
                async move {
                    for namespace in w.namespace_runtimes() {
                        if !namespace
                            .checkpoint_due_access(&last, &last_small, &stop)
                            .await
                        {
                            break;
                        }
                    }
                }
            });
        }
        if config.stale_gc_enabled {
            let w = worker.clone();
            let states = Arc::new(tokio::sync::Mutex::new((
                SliceSchedule::default(),
                HashMap::new(),
            )));
            let config = Arc::new(config.clone());
            let heads = Arc::new(crate::background::Rate::new(
                config.stale_gc_head_max_per_sec,
            ));
            scheduler.register_adaptive("stale_gc", policy.round_interval, move || {
                let w = w.clone();
                let states = states.clone();
                let config = config.clone();
                let heads = heads.clone();
                async move {
                    let mut states = states.lock().await;
                    let (schedule, collectors) = &mut *states;
                    for namespace in w.namespace_runtimes() {
                        if namespace.schedule_ready(schedule) {
                            let gc = namespace.namespace_state(collectors, || {
                                super::stale_gc::StaleGc::with_head_rate(
                                    &config,
                                    heads.clone(),
                                    policy,
                                )
                            });
                            let delay = gc
                                .run_slice(&namespace)
                                .await
                                .unwrap_or(policy.round_interval);
                            namespace.schedule_defer(schedule, delay);
                        }
                    }
                    Some(schedule.delay(policy.round_interval))
                }
            });
        }
        if config.ownership_gc_enabled {
            let states = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
            let config = Arc::new(config.clone());
            let w = worker.clone();
            scheduler.register_triggered(
                "ownership_gc",
                runtime.subscribe_membership_changes(),
                move || {
                    let w = w.clone();
                    let states = states.clone();
                    let config = config.clone();
                    async move {
                        let view = w.default_runtime().membership_snapshot()?;
                        let membership = (view.generation, view.validity_epoch);
                        let mut states = states.lock().await;
                        let mut next = None;
                        for namespace in w.namespace_runtimes() {
                            let state =
                                namespace.namespace_state(&mut states, || NamespaceOwnership {
                                    gc: OwnershipGc::new(&config),
                                    membership: None,
                                    next: None,
                                });
                            if state.membership != Some(membership)
                                || state
                                    .next
                                    .is_some_and(|at| at <= tokio::time::Instant::now())
                            {
                                state.gc.run_slice(&namespace).await;
                                state.membership = Some(membership);
                                state.next = state
                                    .gc
                                    .next_delay(&namespace)
                                    .map(|delay| tokio::time::Instant::now() + delay);
                            }
                            next = next.into_iter().chain(state.next).min();
                        }
                        next.map(|at| at.saturating_duration_since(tokio::time::Instant::now()))
                    }
                },
            );
        }
        if config.async_eviction_enabled && runtime.capacity_bytes > 0 {
            let cycle = Arc::new(tokio::sync::Mutex::new(EvictionCycle::new(
                runtime.capacity_bytes,
                config,
            )));
            let w = worker.clone();
            let period = Duration::from_secs(config.async_eviction_check_interval_minutes * 60);
            scheduler.register_adaptive("cache_eviction", period, move || {
                let w = w.clone();
                let cycle = cycle.clone();
                async move {
                    let mut cycle = cycle.lock().await;
                    cycle.tick(w.default_runtime()).await;
                    cycle.next_delay(period)
                }
            });
        }
        Self {
            scheduler: scheduler.start(),
            worker,
        }
    }
    /// Stop scheduling maintenance as soon as the worker starts draining requests.
    pub fn begin_shutdown(&self) {
        self.scheduler.begin_shutdown();
        self.worker.default_runtime().stop_background_heads();
        self.worker.stop_storage_checkpoints();
    }

    /// Drain active maintenance and durable payload mutations, then give
    /// advisory access ages a shared shutdown window.
    pub async fn shutdown(self) {
        self.begin_shutdown();
        self.scheduler.shutdown().await;
        self.worker.drain_namespace_initializers().await;
        let namespaces = self.worker.namespace_runtimes();
        for namespace in &namespaces {
            namespace.drain_page_mutations().await;
            namespace.seal_small_for_shutdown().await;
        }
        // Small Store and paged access deltas share the deadline across namespaces.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        for namespace in &namespaces {
            namespace
                .checkpoint_small_access_on_shutdown(deadline)
                .await;
        }
        let budget = Arc::new(super::page_maintenance::ShutdownCheckpoint::new(
            deadline,
            16 << 20,
        ));
        for namespace in namespaces {
            if !budget.can_start() {
                break;
            }
            namespace.checkpoint_shutdown(budget.clone()).await;
        }
    }
}

struct NamespaceOwnership {
    gc: OwnershipGc,
    // Namespace publication shares the membership wake channel. Only a new
    // placement generation or restored validity can interrupt an existing delay.
    membership: Option<(u64, u64)>,
    next: Option<tokio::time::Instant>,
}

impl WorkerRuntime {
    #[cfg(test)]
    pub(super) async fn maintain_small(&self, checkpoint: bool) -> talon_core::Result<()> {
        self.maintain_small_budget(checkpoint, None).await
    }

    async fn maintain_small_budget(
        &self,
        checkpoint: bool,
        budget: Option<Arc<BackgroundBudget>>,
    ) -> talon_core::Result<()> {
        if let Some(small) = &self.small {
            small.maintain_with_budget(checkpoint, budget).await?;
        }
        Ok(())
    }

    pub(super) async fn maintain_small_background(&self) {
        // Do not relocate halfway through capacity victim selection. Hold the
        // same gate through maintenance so a new selection plan cannot overlap.
        let capacity = self.small_capacity_eviction.lock().await;
        if *capacity != super::async_eviction::SmallCapacityPhase::Idle {
            return;
        }
        if let Err(error) = self
            .maintain_small_budget(false, self.background_budget.clone())
            .await
        {
            tracing::warn!(%error, "small object maintenance failed");
        }
    }

    fn tti_gc_period(
        namespaces: &[Arc<Self>],
        default_runtime: &Self,
        global: &crate::page_gc::PageGcConfig,
    ) -> Duration {
        Duration::from_millis(
            namespaces
                .iter()
                .map(|w| w.page_gc_config.interval_ms)
                .chain([
                    default_runtime.page_gc_config.interval_ms,
                    global.interval_ms,
                ])
                .min()
                .unwrap(),
        )
    }

    fn access_checkpoint_period(
        namespaces: &[Arc<Self>],
        default_runtime: &Self,
        global: &crate::page_gc::PageGcConfig,
    ) -> Duration {
        Duration::from_millis(
            (namespaces
                .iter()
                .map(|w| w.page_gc_config.checkpoint_interval_ms)
                .chain([
                    default_runtime.page_gc_config.checkpoint_interval_ms,
                    global.checkpoint_interval_ms,
                ])
                .min()
                .unwrap()
                / crate::index::pages::SHARDS as u64)
                .max(1),
        )
    }

    async fn run_tti_gc_slice(&self, schedule: &mut SliceSchedule) {
        if schedule.ready(&self.cache_identity) {
            let delay = if self.gc_next_batch().await.completed_scan {
                Duration::from_millis(self.page_gc_config.interval_ms)
            } else {
                Duration::ZERO
            };
            schedule.defer(&self.cache_identity, delay);
        }
    }

    async fn run_file_cleanup_slice(&self, schedule: &mut SliceSchedule, cleanup_period: Duration) {
        if schedule.ready(&self.cache_identity) {
            let delay = if self.cleanup_page_files_batch(4096, 64).await.completed_scan {
                cleanup_period
            } else {
                Duration::ZERO
            };
            schedule.defer(&self.cache_identity, delay);
        }
    }

    async fn checkpoint_due_access(
        &self,
        last_page: &Mutex<HashMap<CacheIdentity, Instant>>,
        last_small: &Mutex<HashMap<CacheIdentity, Instant>>,
        stop: &tokio::sync::watch::Receiver<bool>,
    ) -> bool {
        if *stop.borrow() {
            return false;
        }
        if due(
            last_page,
            &self.cache_identity,
            (self.page_gc_config.checkpoint_interval_ms / crate::index::pages::SHARDS as u64)
                .max(1),
        ) {
            self.checkpoint_next_shard().await;
        }
        if *stop.borrow() {
            return false;
        }
        if due(
            last_small,
            &self.cache_identity,
            self.page_gc_config.checkpoint_interval_ms,
        ) {
            self.checkpoint_small_access(Some(stop)).await;
        }
        true
    }

    fn schedule_ready(&self, schedule: &SliceSchedule) -> bool {
        schedule.ready(&self.cache_identity)
    }

    fn schedule_defer(&self, schedule: &mut SliceSchedule, delay: Duration) {
        schedule.defer(&self.cache_identity, delay);
    }

    fn namespace_state<'a, T>(
        &self,
        states: &'a mut HashMap<CacheIdentity, T>,
        init: impl FnOnce() -> T,
    ) -> &'a mut T {
        states
            .entry(self.cache_identity.clone())
            .or_insert_with(init)
    }
}

fn due(last: &Mutex<HashMap<CacheIdentity, Instant>>, name: &CacheIdentity, millis: u64) -> bool {
    let mut last = last.lock().unwrap();
    let now = Instant::now();
    if last
        .get(name)
        .is_some_and(|previous| now.duration_since(*previous) < Duration::from_millis(millis))
    {
        return false;
    }
    last.insert(name.to_owned(), now);
    true
}

// A namespace that finishes early must stay idle while another continues scanning.
#[derive(Default)]
struct SliceSchedule {
    next: HashMap<CacheIdentity, tokio::time::Instant>,
}
impl SliceSchedule {
    fn ready(&self, name: &CacheIdentity) -> bool {
        self.next
            .get(name)
            .map_or(true, |next| *next <= tokio::time::Instant::now())
    }
    fn defer(&mut self, name: &CacheIdentity, delay: Duration) {
        self.next
            .insert(name.to_owned(), tokio::time::Instant::now() + delay);
    }
    fn delay(&self, idle: Duration) -> Duration {
        let now = tokio::time::Instant::now();
        self.next
            .values()
            .map(|next| next.saturating_duration_since(now))
            .fold(idle, Duration::min)
    }
}

#[cfg(test)]
#[path = "background/ownership_tests.rs"]
mod ownership_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn namespace_slices_continue_without_rescanning_completed_namespaces() {
        let mut schedule = SliceSchedule::default();
        let idle = Duration::from_secs(3600);
        let new = CacheIdentity::new(&talon_core::NamespaceId::named("new"), None);
        let finished = CacheIdentity::new(&talon_core::NamespaceId::named("finished"), None);
        let scanning = CacheIdentity::new(&talon_core::NamespaceId::named("scanning"), None);
        let scoped = CacheIdentity::new(
            &talon_core::NamespaceId::named("finished"),
            Some(format!("v1-{}", "a".repeat(64)).parse().unwrap()),
        );
        assert!(schedule.ready(&new));
        schedule.defer(&finished, idle);
        schedule.defer(&scanning, Duration::ZERO);
        assert!(!schedule.ready(&finished));
        assert!(
            schedule.ready(&scoped),
            "one credential scope cannot defer another"
        );
        assert!(schedule.ready(&scanning));
        assert_eq!(schedule.delay(idle), Duration::ZERO);
        schedule.defer(&scanning, idle);
        assert_eq!(schedule.delay(idle), idle);
        tokio::time::advance(idle).await;
        assert!(schedule.ready(&finished));
        assert!(schedule.ready(&scanning));
        assert_eq!(schedule.delay(idle), Duration::ZERO);
    }
}
