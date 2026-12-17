use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
    time::{Duration, Instant},
};

use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{
    error::AppResult,
    modules::{
        confessions::CachedConfessionsPage,
        feed::{CachedFeedPage, DiscoveryResponse},
    },
};

#[derive(Debug, Default, Clone)]
pub struct AuthorPatch {
    pub handle: Option<String>,
    pub avatar_emoji: Option<String>,
    pub gender: Option<String>,
    pub anonymous_confession_mode: Option<bool>,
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
}
