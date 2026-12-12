use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
    time::{Duration, Instant},
};

use tokio::sync::Mutex;

use crate::{
    error::AppResult,
    modules::{
        confessions::CachedConfessionsPage,
        feed::{CachedFeedPage, DiscoveryResponse},
    },
};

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
}

/// Fixed-size in-process hot cache for high-traffic read endpoints.
/// Memory stays strictly bounded to 6 feed Page-1 slots + 1 discovery payload + 1 confessions Page-1 slot.
pub struct HotCache {
    feeds: [CacheSlot<CachedFeedPage>; 6],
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
                CacheSlot::new(feed_ttl),
                CacheSlot::new(feed_ttl),
            ],
            discovery: CacheSlot::new(Duration::from_secs(45)),
            confessions: CacheSlot::new(Duration::from_secs(15)),
        }
    }

    pub fn feed_slot(&self, filter: &str) -> &CacheSlot<CachedFeedPage> {
        let idx = match filter {
            "hot" => 0,
            "top" => 1,
            "confessions" => 2,
            "movies" => 3,
            "whisper" => 4,
            _ => 5, // "fresh"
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
}
