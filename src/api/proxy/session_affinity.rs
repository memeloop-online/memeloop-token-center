//! Process-local session affinity.
//!
//! The request path only reads this map. A miss schedules one background read,
//! and a successful response records the account directly. Idle entries leave
//! from the oldest end, and a cancelled read always drops its in-flight mark.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use uuid::Uuid;

use crate::{AppState, config::Config, db::allocation::AllocationSession, model::AuthenticatedKey};

use super::session_preferences::identity;

#[derive(Clone, Copy)]
struct Entry {
    account_id: Uuid,
    observed_at: i64,
    expires_at: Instant,
    generation: u64,
    /// The account came from the published routing row. A later local success
    /// may renew the idle time, but it does not replace this account.
    published: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Aged {
    expires_at: Instant,
    generation: u64,
    id: [u8; 32],
}

struct Store {
    entries: HashMap<[u8; 32], Entry>,
    by_age: BTreeSet<Aged>,
    refreshing: HashSet<[u8; 32]>,
    next_generation: u64,
}

impl Store {
    fn generation(&mut self) -> u64 {
        self.next_generation = self.next_generation.wrapping_add(1);
        self.next_generation
    }

    fn release_expired(&mut self, now: Instant) {
        let mut removed = false;
        while let Some(oldest) = self.by_age.first().copied() {
            if oldest.expires_at > now {
                break;
            }
            self.by_age.pop_first();
            self.entries.remove(&oldest.id);
            removed = true;
        }
        if removed {
            self.shrink();
        }
    }

    fn remove_age(&mut self, id: [u8; 32], entry: Entry) {
        self.by_age.remove(&Aged {
            expires_at: entry.expires_at,
            id,
            generation: entry.generation,
        });
    }

    fn renew(&mut self, id: [u8; 32], existing: Entry, expires_at: Instant) {
        let generation = self.generation();
        self.remove_age(id, existing);
        self.entries.insert(
            id,
            Entry {
                expires_at,
                generation,
                ..existing
            },
        );
        self.by_age.insert(Aged {
            expires_at,
            id,
            generation,
        });
    }

    fn evict_oldest(&mut self, capacity: usize) {
        while self.entries.len() >= capacity {
            let Some(oldest) = self.by_age.pop_first() else {
                break;
            };
            self.entries.remove(&oldest.id);
        }
        self.shrink();
    }

    fn shrink(&mut self) {
        if self.entries.capacity() > self.entries.len().saturating_mul(2).max(8) {
            self.entries.shrink_to_fit();
        }
        if self.refreshing.capacity() > self.refreshing.len().saturating_mul(2).max(8) {
            self.refreshing.shrink_to_fit();
        }
    }
}

struct RefreshGuard {
    cache: Arc<SessionAffinity>,
    id: [u8; 32],
}

impl Drop for RefreshGuard {
    fn drop(&mut self) {
        if let Ok(mut store) = self.cache.store.lock() {
            if store.refreshing.remove(&self.id) {
                store.shrink();
            }
        }
    }
}

pub(crate) struct SessionAffinity {
    capacity: usize,
    ttl: Duration,
    refresh_timeout: Duration,
    store: Mutex<Store>,
}

impl SessionAffinity {
    pub(crate) fn from_config(config: &Config) -> Self {
        Self {
            capacity: usize::try_from(config.session_affinity_capacity).unwrap_or(usize::MAX),
            ttl: duration_from_seconds(config.session_affinity_ttl_seconds),
            refresh_timeout: Duration::from_millis(u64::from(
                config.session_affinity_refresh_timeout_millis,
            )),
            store: Mutex::new(Store {
                entries: HashMap::new(),
                by_age: BTreeSet::new(),
                refreshing: HashSet::new(),
                next_generation: 0,
            }),
        }
    }

    fn enabled(&self) -> bool {
        self.capacity > 0 && !self.ttl.is_zero()
    }

    pub(crate) fn lookup(
        &self,
        key: &AuthenticatedKey,
        session: &str,
        model: &str,
        protocol: &str,
    ) -> Option<Uuid> {
        self.lookup_at(key, session, model, protocol, Instant::now())
    }

    fn lookup_at(
        &self,
        key: &AuthenticatedKey,
        session: &str,
        model: &str,
        protocol: &str,
        now: Instant,
    ) -> Option<Uuid> {
        if !self.enabled() {
            return None;
        }
        let id = identity(key, session, model, protocol);
        let Ok(mut store) = self.store.lock() else {
            return None;
        };
        store.release_expired(now);
        store.entries.get(&id).map(|entry| entry.account_id)
    }

    pub(crate) fn remember(
        &self,
        key: &AuthenticatedKey,
        session: &str,
        model: &str,
        protocol: &str,
        account_id: Uuid,
        observed_at: i64,
    ) {
        self.remember_at(
            key,
            session,
            model,
            protocol,
            account_id,
            observed_at,
            false,
            Instant::now(),
        );
    }

    pub(crate) fn remember_published(
        &self,
        key: &AuthenticatedKey,
        session: &str,
        model: &str,
        protocol: &str,
        account_id: Uuid,
        observed_at: i64,
    ) {
        self.remember_at(
            key,
            session,
            model,
            protocol,
            account_id,
            observed_at,
            true,
            Instant::now(),
        );
    }

    fn remember_at(
        &self,
        key: &AuthenticatedKey,
        session: &str,
        model: &str,
        protocol: &str,
        account_id: Uuid,
        observed_at: i64,
        published: bool,
        now: Instant,
    ) {
        if !self.enabled() {
            return;
        }
        let id = identity(key, session, model, protocol);
        let Ok(mut store) = self.store.lock() else {
            return;
        };
        store.release_expired(now);
        let existing = store.entries.get(&id).copied();
        if let Some(existing) = existing {
            if published && existing.published && existing.observed_at > observed_at {
                return;
            }
            if !published && existing.published {
                store.renew(id, existing, now + self.ttl);
                return;
            }
            if !published && existing.observed_at > observed_at {
                return;
            }
            if existing.observed_at == observed_at
                && existing.account_id == account_id
                && existing.published == published
            {
                return;
            }
        }
        let generation = store.generation();
        if let Some(existing) = existing {
            store.remove_age(id, existing);
        } else {
            store.evict_oldest(self.capacity);
            if store.entries.len() >= self.capacity {
                return;
            }
        }
        store.entries.insert(
            id,
            Entry {
                account_id,
                observed_at,
                expires_at: now + self.ttl,
                generation,
                published,
            },
        );
        store.by_age.insert(Aged {
            expires_at: now + self.ttl,
            id,
            generation,
        });
    }

    pub(crate) fn schedule_refresh(
        self: &Arc<Self>,
        state: &AppState,
        key: &AuthenticatedKey,
        session: &str,
        model: &str,
        protocol: &str,
    ) {
        if !self.enabled() {
            return;
        }
        let id = identity(key, session, model, protocol);
        {
            let Ok(mut store) = self.store.lock() else {
                return;
            };
            if store.refreshing.contains(&id) {
                return;
            }
            store.refreshing.insert(id);
        }
        let database = state.routing_persistence_db.clone();
        let owned_key = key.clone();
        let session = session.to_owned();
        let model = model.to_owned();
        let protocol = protocol.to_owned();
        let timeout = self.refresh_timeout;
        let guard = RefreshGuard {
            cache: Arc::clone(self),
            id,
        };
        state.routing_persistence.submit(8192, async move {
            let _guard = guard;
            let read = database.session_affinity_record(
                AllocationSession {
                    key: &owned_key,
                    session: &session,
                    model: &model,
                    protocol: &protocol,
                },
                crate::db::unix_millis(),
            );
            if let Ok(Ok(Some((account, observed_at)))) = tokio::time::timeout(timeout, read).await
            {
                if let Ok(account_id) = Uuid::parse_str(&account) {
                    _guard.cache.remember_published(
                        &owned_key,
                        &session,
                        &model,
                        &protocol,
                        account_id,
                        observed_at,
                    );
                }
            }
            Ok(())
        });
    }
}

fn duration_from_seconds(seconds: u64) -> Duration {
    match seconds.checked_mul(1_000_000_000) {
        Some(nanos) => Duration::from_nanos(nanos),
        None => Duration::from_secs(u64::MAX / 1_000_000_000),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> AuthenticatedKey {
        AuthenticatedKey {
            key_id: Uuid::nil(),
            tenant_id: Uuid::nil(),
            principal_id: Uuid::nil(),
            account_id: Uuid::nil(),
            alias: String::new(),
            currency: String::new(),
            credential_generation: 1,
            policy: crate::model::KeyPolicy::default(),
        }
    }

    fn cache(capacity: u32, ttl_seconds: u64) -> SessionAffinity {
        SessionAffinity::from_config(&Config::for_test("postgres://unused".to_owned()))
            .with_limits(capacity, ttl_seconds)
    }

    impl SessionAffinity {
        fn with_limits(mut self, capacity: u32, ttl_seconds: u64) -> Self {
            self.capacity = usize::try_from(capacity).unwrap_or(usize::MAX);
            self.ttl = duration_from_seconds(ttl_seconds);
            self
        }

        fn len(&self) -> usize {
            self.store.lock().expect("affinity").entries.len()
        }

        fn queued(&self) -> usize {
            self.store.lock().expect("affinity").by_age.len()
        }
    }

    #[test]
    fn newer_observation_replaces_the_cached_account() {
        let cache = cache(8, 60);
        let key = key();
        let now = Instant::now();
        let first = Uuid::now_v7();
        let second = Uuid::now_v7();
        cache.remember_at(
            &key,
            "session",
            "gpt-6.2-sol",
            "openai",
            first,
            10,
            false,
            now,
        );
        cache.remember_at(
            &key,
            "session",
            "gpt-6.2-sol",
            "openai",
            second,
            11,
            false,
            now,
        );
        assert_eq!(
            cache.lookup_at(&key, "session", "gpt-6.2-sol", "openai", now),
            Some(second)
        );
        cache.remember_at(
            &key,
            "session",
            "gpt-6.2-sol",
            "openai",
            first,
            10,
            false,
            now,
        );
        assert_eq!(
            cache.lookup_at(&key, "session", "gpt-6.2-sol", "openai", now),
            Some(second)
        );
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.queued(), 1);
    }

    #[test]
    fn equal_timestamp_can_correct_the_account() {
        let cache = cache(8, 60);
        let key = key();
        let now = Instant::now();
        let actual = Uuid::now_v7();
        let published = Uuid::now_v7();
        cache.remember_at(
            &key,
            "session",
            "gpt-6.2-sol",
            "openai",
            actual,
            20,
            false,
            now,
        );
        cache.remember_at(
            &key,
            "session",
            "gpt-6.2-sol",
            "openai",
            published,
            20,
            false,
            now,
        );
        assert_eq!(
            cache.lookup_at(&key, "session", "gpt-6.2-sol", "openai", now),
            Some(published)
        );
    }

    #[test]
    fn expired_entries_leave_without_being_read_again() {
        let cache = cache(8, 10);
        let key = key();
        let now = Instant::now();
        cache.remember_at(
            &key,
            "idle",
            "gpt-6.2-sol",
            "openai",
            Uuid::now_v7(),
            1,
            false,
            now,
        );
        cache.remember_at(
            &key,
            "later",
            "gpt-6.2-sol",
            "openai",
            Uuid::now_v7(),
            2,
            false,
            now,
        );
        let after = now + Duration::from_secs(11);
        assert_eq!(
            cache.lookup_at(&key, "later", "gpt-6.2-sol", "openai", after),
            None
        );
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.queued(), 0);
    }

    #[test]
    fn capacity_drops_the_oldest_session() {
        let cache = cache(2, 60);
        let key = key();
        let now = Instant::now();
        let oldest = Uuid::now_v7();
        let middle = Uuid::now_v7();
        let newest = Uuid::now_v7();
        cache.remember_at(&key, "a", "gpt-6.2-sol", "openai", oldest, 1, false, now);
        cache.remember_at(&key, "b", "gpt-6.2-sol", "openai", middle, 2, false, now);
        cache.remember_at(&key, "c", "gpt-6.2-sol", "openai", newest, 3, false, now);
        assert_eq!(
            cache.lookup_at(&key, "a", "gpt-6.2-sol", "openai", now),
            None
        );
        assert_eq!(
            cache.lookup_at(&key, "c", "gpt-6.2-sol", "openai", now),
            Some(newest)
        );
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn zero_capacity_keeps_nothing() {
        let cache = cache(0, 60);
        let key = key();
        cache.remember(&key, "session", "gpt-6.2-sol", "openai", Uuid::now_v7(), 1);
        assert_eq!(cache.lookup(&key, "session", "gpt-6.2-sol", "openai"), None);
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn cancelled_refresh_releases_its_mark() {
        let cache = Arc::new(cache(8, 60));
        let id = [7_u8; 32];
        cache.store.lock().expect("affinity").refreshing.insert(id);
        let guard = RefreshGuard {
            cache: Arc::clone(&cache),
            id,
        };
        drop(guard);
        assert!(
            !cache
                .store
                .lock()
                .expect("affinity")
                .refreshing
                .contains(&id)
        );
    }

    #[test]
    fn published_account_overrides_a_newer_local_choice() {
        let cache = cache(8, 60);
        let key = key();
        let now = Instant::now();
        let local = Uuid::now_v7();
        let published = Uuid::now_v7();
        cache.remember_at(
            &key,
            "session",
            "gpt-6.2-sol",
            "openai",
            local,
            30,
            false,
            now,
        );
        cache.remember_at(
            &key,
            "session",
            "gpt-6.2-sol",
            "openai",
            published,
            10,
            true,
            now,
        );
        assert_eq!(
            cache.lookup_at(&key, "session", "gpt-6.2-sol", "openai", now),
            Some(published)
        );
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.queued(), 1);
    }

    #[test]
    fn local_success_does_not_hide_the_next_published_version() {
        for same_account in [false, true] {
            let cache = cache(8, 60);
            let key = key();
            let now = Instant::now();
            let first = Uuid::now_v7();
            let second = Uuid::now_v7();
            cache.remember_at(&key, "session", "model", "openai", first, 10, true, now);
            let local = if same_account { first } else { Uuid::now_v7() };
            cache.remember_at(
                &key,
                "session",
                "model",
                "openai",
                local,
                40,
                false,
                now + Duration::from_secs(1),
            );
            cache.remember_at(
                &key,
                "session",
                "model",
                "openai",
                second,
                20,
                true,
                now + Duration::from_secs(2),
            );
            assert_eq!(
                cache.lookup_at(
                    &key,
                    "session",
                    "model",
                    "openai",
                    now + Duration::from_secs(2)
                ),
                Some(second)
            );
            assert_eq!(cache.queued(), 1);
        }
    }

    #[test]
    fn older_published_version_replaces_newer_local_observation_without_inheriting_its_clock() {
        let cache = cache(8, 60);
        let key = key();
        let now = Instant::now();
        let first = Uuid::now_v7();
        let second = Uuid::now_v7();
        cache.remember_at(
            &key,
            "session",
            "model",
            "openai",
            Uuid::now_v7(),
            40,
            false,
            now,
        );
        cache.remember_at(&key, "session", "model", "openai", first, 10, true, now);
        cache.remember_at(&key, "session", "model", "openai", second, 20, true, now);
        assert_eq!(
            cache.lookup_at(&key, "session", "model", "openai", now),
            Some(second)
        );
        // A delayed older publication cannot replace the actual newest publication.
        cache.remember_at(&key, "session", "model", "openai", first, 15, true, now);
        assert_eq!(
            cache.lookup_at(&key, "session", "model", "openai", now),
            Some(second)
        );
    }

    #[test]
    fn renewal_keeps_one_expiry_key_and_releases_the_other_expired_entry() {
        let cache = cache(2, 10);
        let key = key();
        let now = Instant::now();
        let account = Uuid::now_v7();
        cache.remember_at(&key, "renewed", "model", "openai", account, 10, true, now);
        cache.remember_at(&key, "idle", "model", "openai", account, 10, true, now);
        for seconds in 1..=9 {
            cache.remember_at(
                &key,
                "renewed",
                "model",
                "openai",
                account,
                20 + seconds,
                false,
                now + Duration::from_secs(seconds as u64),
            );
            assert_eq!(cache.queued(), 2);
        }
        let later = now + Duration::from_secs(11);
        assert_eq!(
            cache.lookup_at(&key, "idle", "model", "openai", later),
            None
        );
        assert_eq!(
            cache.lookup_at(&key, "renewed", "model", "openai", later),
            Some(account)
        );
        assert_eq!(cache.queued(), 1);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn later_local_success_keeps_the_published_account() {
        let cache = cache(8, 60);
        let key = key();
        let now = Instant::now();
        let published = Uuid::now_v7();
        let local = Uuid::now_v7();
        cache.remember_at(
            &key,
            "session",
            "gpt-6.2-sol",
            "openai",
            published,
            10,
            true,
            now,
        );
        cache.remember_at(
            &key,
            "session",
            "gpt-6.2-sol",
            "openai",
            local,
            40,
            false,
            now,
        );
        assert_eq!(
            cache.lookup_at(&key, "session", "gpt-6.2-sol", "openai", now),
            Some(published)
        );
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.queued(), 1);
    }
}
