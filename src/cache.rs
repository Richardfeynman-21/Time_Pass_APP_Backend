use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    modules::{
        confessions::CachedConfessionsPage,
        feed::{CachedFeedPage, DiscoveryResponse},
    },
};

pub const MAX_PRIORITY_EVENTS: usize = 3;
pub const REPORTS_PER_HOUR_LIMIT: usize = 5;
pub const REPORTS_PER_DAY_LIMIT: usize = 15;
const REPORT_HOUR_WINDOW: Duration = Duration::from_secs(60 * 60);
const REPORT_DAY_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);

fn format_retry_wait(remaining: Duration) -> String {
    let secs = remaining.as_secs().max(60);
    let mins = (secs + 59) / 60;
    let hours = mins / 60;
    let rem_mins = mins % 60;
    if hours > 0 && rem_mins > 0 {
        format!("{hours}h {rem_mins}m")
    } else if hours > 0 {
        format!("{hours}h")
    } else {
        format!("{rem_mins}m")
    }
}

/// Thread-safe, in-memory sliding-window rate limiter shared across all report
/// endpoints (5/hr and 15/24h per account). Expired entries are pruned on write
/// and periodically by the background cleanup worker.
pub struct ReportRateLimiter {
    entries: DashMap<Uuid, Vec<Instant>>,
}

impl ReportRateLimiter {
    pub fn new() -> Self {
        Self {
            entries: DashMap::new(),
        }
    }

    pub fn check_and_record(&self, user_id: Uuid) -> AppResult<()> {
        self.check_and_record_at(user_id, Instant::now())
    }

    fn check_and_record_at(&self, user_id: Uuid, now: Instant) -> AppResult<()> {
        let mut entry = self.entries.entry(user_id).or_default();
        let timestamps = entry.value_mut();
        timestamps.retain(|&ts| now.saturating_duration_since(ts) < REPORT_DAY_WINDOW);

        if timestamps.len() >= REPORTS_PER_DAY_LIMIT {
            let oldest = timestamps[0];
            let remaining = REPORT_DAY_WINDOW.saturating_sub(now.saturating_duration_since(oldest));
            let wait = format_retry_wait(remaining);
            return Err(AppError::RateLimited(format!(
                "Daily report limit ({REPORTS_PER_DAY_LIMIT}) reached. Try again in {wait}."
            )));
        }

        let in_hour_start = timestamps
            .iter()
            .position(|&ts| now.saturating_duration_since(ts) < REPORT_HOUR_WINDOW);
        if let Some(start_idx) = in_hour_start {
            let in_hour_count = timestamps.len() - start_idx;
            if in_hour_count >= REPORTS_PER_HOUR_LIMIT {
                let oldest = timestamps[start_idx];
                let remaining =
                    REPORT_HOUR_WINDOW.saturating_sub(now.saturating_duration_since(oldest));
                let wait = format_retry_wait(remaining);
                return Err(AppError::RateLimited(format!(
                    "Hourly report limit ({REPORTS_PER_HOUR_LIMIT}) reached. Try again in {wait}."
                )));
            }
        }

        timestamps.push(now);
        Ok(())
    }

    pub fn purge_expired(&self) {
        self.purge_expired_at(Instant::now());
    }

    fn purge_expired_at(&self, now: Instant) {
        self.entries.retain(|_, timestamps| {
            timestamps.retain(|&ts| now.saturating_duration_since(ts) < REPORT_DAY_WINDOW);
            !timestamps.is_empty()
        });
    }
}

/// Thread-safe, strictly bounded in-RAM list of prioritized campus event IDs (preserving order).
pub struct PriorityEventsStore {
    inner: RwLock<Vec<Uuid>>,
}

impl PriorityEventsStore {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(Vec::with_capacity(MAX_PRIORITY_EVENTS)),
        }
    }

    pub fn get(&self) -> Vec<Uuid> {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Deduplicates while preserving order, validates the max limit, and atomically replaces the list.
    pub fn set(&self, event_ids: Vec<Uuid>) -> AppResult<Vec<Uuid>> {
        let deduped = Self::normalize(&event_ids)?;
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        *guard = deduped.clone();
        Ok(deduped)
    }

    pub fn normalize(event_ids: &[Uuid]) -> AppResult<Vec<Uuid>> {
        let mut deduped = Vec::with_capacity(event_ids.len().min(MAX_PRIORITY_EVENTS));
        for &id in event_ids {
            if !deduped.contains(&id) {
                deduped.push(id);
            }
        }
        if deduped.len() > MAX_PRIORITY_EVENTS {
            return Err(AppError::validation_field(
                "event_ids",
                format!("You can set at most {MAX_PRIORITY_EVENTS} priority campus events."),
            ));
        }
        Ok(deduped)
    }

    pub fn remove(&self, event_id: Uuid) -> bool {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let before = guard.len();
        guard.retain(|&id| id != event_id);
        guard.len() != before
    }
}

#[derive(Debug, Default, Clone)]
pub struct AuthorPatch {
    pub handle: Option<String>,
    pub avatar_emoji: Option<String>,
    pub gender: Option<String>,
}

struct CacheEntry<T> {
    value: Arc<T>,
    stored_at: Instant,
}

/// Thread-safe, bounded single-slot TTL cache with single-flight coalescing
/// and generation guards to prevent stale in-flight writes after invalidation.
pub struct CacheSlot<T> {
    ttl: Duration,
    generation: AtomicU64,
    inner: RwLock<Option<CacheEntry<T>>>,
    refresh_lock: Mutex<()>,
}

impl<T> CacheSlot<T> {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            generation: AtomicU64::new(0),
            inner: RwLock::new(None),
            refresh_lock: Mutex::new(()),
        }
    }

    pub fn get_if_fresh(&self) -> Option<Arc<T>> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard
            .as_ref()
            .filter(|entry| entry.stored_at.elapsed() < self.ttl)
            .map(|entry| entry.value.clone())
    }

    pub async fn get_or_load<F, Fut>(&self, loader: F) -> AppResult<Arc<T>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = AppResult<T>>,
    {
        if let Some(hit) = self.get_if_fresh() {
            return Ok(hit);
        }

        let _refresh_guard = self.refresh_lock.lock().await;
        if let Some(hit) = self.get_if_fresh() {
            return Ok(hit);
        }

        let gen_before = self.generation.load(Ordering::Acquire);
        let loaded = Arc::new(loader().await?);

        if self.generation.load(Ordering::Acquire) == gen_before {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            *guard = Some(CacheEntry {
                value: loaded.clone(),
                stored_at: Instant::now(),
            });
        }

        Ok(loaded)
    }

    pub fn invalidate(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        *guard = None;
    }

    /// Patches the cached value in place when present, fresh, and `has_match` holds.
    /// Avoids cloning or invalidating the cache when the target entity is not in the slot.
    pub fn update_if_present<P, F>(&self, has_match: P, apply: F) -> bool
    where
        T: Clone,
        P: Fn(&T) -> bool,
        F: FnOnce(&mut T),
    {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = guard.as_mut() else {
            return false;
        };
        if entry.stored_at.elapsed() >= self.ttl || !has_match(&entry.value) {
            return false;
        }
        let mut updated = (*entry.value).clone();
        apply(&mut updated);
        entry.value = Arc::new(updated);
        true
    }
}

/// Fixed-size in-process hot cache for high-traffic read endpoints.
/// Memory stays strictly bounded to 4 feed Page-1 slots + 1 discovery payload + 1 confessions Page-1 slot.
pub struct HotCache {
    feeds: [CacheSlot<CachedFeedPage>; 4],
    pub discovery: CacheSlot<DiscoveryResponse>,
    pub confessions: CacheSlot<CachedConfessionsPage>,
}

impl HotCache {
    pub fn new() -> Self {
        let feed_ttl = Duration::from_secs(15);
        Self {
            feeds: [
                CacheSlot::new(feed_ttl),
                CacheSlot::new(feed_ttl),
                CacheSlot::new(feed_ttl),
                CacheSlot::new(feed_ttl),
            ],
            discovery: CacheSlot::new(Duration::from_secs(45)),
            confessions: CacheSlot::new(Duration::from_secs(15)),
        }
    }

    pub fn feed_slot(&self, filter: &str) -> &CacheSlot<CachedFeedPage> {
        let idx = match filter {
            "confessions" => 1,
            "movies" => 2,
            "whisper" => 3,
            _ => 0, // "all"
        };
        &self.feeds[idx]
    }

    pub fn invalidate_feeds(&self) {
        for slot in &self.feeds {
            slot.invalidate();
        }
    }

    pub fn invalidate_discovery(&self) {
        self.discovery.invalidate();
    }

    pub fn invalidate_confessions(&self) {
        self.confessions.invalidate();
    }

    pub fn invalidate_all_content(&self) {
        self.invalidate_feeds();
        self.invalidate_discovery();
        self.invalidate_confessions();
    }

    /// Updates cached Page-1 entries for a single author in RAM instead of dropping the whole cache.
    pub fn patch_author(&self, author_id: Uuid, patch: &AuthorPatch) {
        for slot in &self.feeds {
            slot.update_if_present(
                |page| page.has_author(author_id),
                |page| page.apply_author_patch(author_id, patch),
            );
        }
        self.confessions.update_if_present(
            |page| page.has_author(author_id),
            |page| page.apply_author_patch(author_id, patch),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[tokio::test]
    async fn cache_slot_hits_until_invalidated() {
        let slot = CacheSlot::new(Duration::from_secs(30));
        let calls = Arc::new(AtomicUsize::new(0));

        let v1 = slot
            .get_or_load(|| {
                let c = calls.clone();
                async move {
                    Ok(c.fetch_add(1, Ordering::SeqCst) + 1)
                }
            })
            .await
            .unwrap();
        let v2 = slot
            .get_or_load(|| {
                let c = calls.clone();
                async move {
                    Ok(c.fetch_add(1, Ordering::SeqCst) + 1)
                }
            })
            .await
            .unwrap();

        assert_eq!(*v1, 1);
        assert_eq!(*v2, 1);
        assert!(Arc::ptr_eq(&v1, &v2));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        slot.invalidate();
        let v3 = slot
            .get_or_load(|| {
                let c = calls.clone();
                async move {
                    Ok(c.fetch_add(1, Ordering::SeqCst) + 1)
                }
            })
            .await
            .unwrap();

        assert_eq!(*v3, 2);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cache_slot_skips_storing_stale_inflight_write_after_invalidation() {
        let slot = Arc::new(CacheSlot::new(Duration::from_secs(30)));
        let slot_bg = slot.clone();

        let v1 = slot
            .get_or_load(|| async move {
                slot_bg.invalidate();
                Ok(42_usize)
            })
            .await
            .unwrap();

        assert_eq!(*v1, 42);
        assert!(slot.get_if_fresh().is_none());
    }

    #[tokio::test]
    async fn update_if_present_patches_matching_cache_without_reload() {
        let slot = CacheSlot::new(Duration::from_secs(30));
        let calls = Arc::new(AtomicUsize::new(0));

        // Empty cache is a no-op.
        assert!(!slot.update_if_present(|v: &Vec<i32>| v.contains(&1), |v| v[0] = 99));

        let c = calls.clone();
        let initial = slot
            .get_or_load(|| async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(vec![1, 2, 3])
            })
            .await
            .unwrap();
        assert_eq!(*initial, vec![1, 2, 3]);

        // Non-matching predicate skips cloning and keeps the same Arc allocation.
        assert!(!slot.update_if_present(|v| v.contains(&999), |v| v[0] = 42));
        let c2 = calls.clone();
        let hit_same = slot
            .get_or_load(|| async move {
                c2.fetch_add(1, Ordering::SeqCst);
                Ok(vec![0])
            })
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&initial, &hit_same));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Matching predicate patches in place without triggering a reload.
        assert!(slot.update_if_present(|v| v.contains(&2), |v| v[1] = 20));
        let c3 = calls.clone();
        let hit_patched = slot
            .get_or_load(|| async move {
                c3.fetch_add(1, Ordering::SeqCst);
                Ok(vec![0])
            })
            .await
            .unwrap();
        assert_eq!(*hit_patched, vec![1, 20, 3]);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn priority_events_store_dedups_orders_caps_and_removes() {
        let store = PriorityEventsStore::new();
        assert!(store.get().is_empty());

        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let c = Uuid::new_v4();
        let d = Uuid::new_v4();

        // Deduplicates while preserving order.
        let saved = store.set(vec![b, a, b, c]).unwrap();
        assert_eq!(saved, vec![b, a, c]);
        assert_eq!(store.get(), vec![b, a, c]);

        // Rejects more than MAX_PRIORITY_EVENTS distinct IDs without mutating existing state.
        let err = store.set(vec![a, b, c, d]).unwrap_err();
        assert!(matches!(err, AppError::Validation { .. }));
        assert_eq!(store.get(), vec![b, a, c]);

        // Removing an event evicts it while preserving order.
        assert!(store.remove(a));
        assert!(!store.remove(a));
        assert_eq!(store.get(), vec![b, c]);

        // Empty vec clears all priorities.
        let cleared = store.set(vec![]).unwrap();
        assert!(cleared.is_empty());
        assert!(store.get().is_empty());
    }

    #[test]
    fn report_rate_limiter_enforces_hourly_daily_caps_and_purges() {
        let limiter = ReportRateLimiter::new();
        let user_id = Uuid::new_v4();
        let other_user = Uuid::new_v4();
        let base = Instant::now();

        // 5 reports within the first hour are allowed.
        for i in 0..REPORTS_PER_HOUR_LIMIT {
            let ts = base + Duration::from_secs((i as u64) * 60);
            assert!(limiter.check_and_record_at(user_id, ts).is_ok());
        }

        // 6th report in the same hour is blocked with hourly limit message.
        match limiter.check_and_record_at(user_id, base + Duration::from_secs(10 * 60)) {
            Err(AppError::RateLimited(msg)) => {
                assert!(msg.contains("Hourly report limit (5)"), "unexpected msg: {msg}");
            }
            other => panic!("expected hourly RateLimited, got {other:?}"),
        }

        // Another user is unaffected.
        assert!(limiter
            .check_and_record_at(other_user, base + Duration::from_secs(10 * 60))
            .is_ok());

        // 5 more after 2h and 5 more after 4h reach 15 total in 24h.
        for i in 0..5 {
            let ts = base + Duration::from_secs(2 * 3600 + (i as u64) * 60);
            assert!(limiter.check_and_record_at(user_id, ts).is_ok());
        }
        for i in 0..5 {
            let ts = base + Duration::from_secs(4 * 3600 + (i as u64) * 60);
            assert!(limiter.check_and_record_at(user_id, ts).is_ok());
        }

        // 16th report within 24h is blocked with daily limit message.
        match limiter.check_and_record_at(user_id, base + Duration::from_secs(6 * 3600)) {
            Err(AppError::RateLimited(msg)) => {
                assert!(msg.contains("Daily report limit (15)"), "unexpected msg: {msg}");
            }
            other => panic!("expected daily RateLimited, got {other:?}"),
        }

        // After 24h+, purge removes expired entries and reporting is allowed again.
        let next_day = base + Duration::from_secs(24 * 3600 + 5 * 60);
        limiter.purge_expired_at(next_day);
        assert!(limiter.entries.contains_key(&user_id));
        assert!(limiter.check_and_record_at(user_id, next_day).is_ok());

        let way_later = base + Duration::from_secs(48 * 3600 + 10 * 60);
        limiter.purge_expired_at(way_later);
        assert!(limiter.entries.is_empty());
    }
}
