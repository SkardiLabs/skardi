//! Process-wide sharing of PostgreSQL connection pools.
//!
//! Every registered Postgres source used to build its own pools, so an engine
//! serving fifty tables from one database held fifty independent pools against
//! it. [`SharedPools`] hands every source with the same [`PoolKey`] the same
//! pool instead, and keeps only a [`Weak`] reference itself: the pool closes as
//! soon as the last source using it is dropped, so a removed source never pins
//! connections.

use anyhow::{Result, anyhow};
use secrecy::{ExposeSecret, SecretString};
use std::collections::HashMap;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::runtime::{Handle, Id as RuntimeId};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::timeout;

/// Connection parameters whose values are credentials. They are kept as
/// [`SecretString`] (zeroized on drop) and never handed out by the key.
const SECRET_PARAMS: &[&str] = &["pass", "password"];

/// A credential compared and hashed through its exposed value, so it can take
/// part in a key without being stored as a plain `String`.
#[derive(Clone)]
struct KeySecret(SecretString);

impl PartialEq for KeySecret {
    fn eq(&self, other: &Self) -> bool {
        self.0.expose_secret() == other.0.expose_secret()
    }
}

impl Eq for KeySecret {}

impl Hash for KeySecret {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.expose_secret().hash(state);
    }
}

/// Everything that decides what a pooled connection can do.
///
/// `params` and `secrets` together hold every connection parameter the pools
/// are built from: host, port, database, user, password and every
/// connection-string query parameter (`sslmode`, `sslrootcert`,
/// `application_name`, `options`, pool sizes, ...). Two sources share a pool
/// only when all of them are equal, so a different credential, TLS setting or
/// session option always gets its own pool. Credentials live only in
/// `secrets`, as [`SecretString`]s.
///
/// `read_write` separates read-only and read-write registrations. Connections
/// are configured identically for both today (read-only is enforced by the
/// table provider, not by the session), so this costs at most one extra pool
/// per target, and it keeps any future per-mode session setting from leaking
/// into the other mode's queries.
///
/// `runtime` keeps pools on the Tokio runtime that created them: a pool's
/// connection tasks live on that runtime and stop working once it shuts down.
///
/// Deliberately not `Debug`: the key holds the password, if only as a
/// [`SecretString`].
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct PoolKey {
    runtime: Option<RuntimeId>,
    read_write: bool,
    params: Vec<(String, String)>,
    secrets: Vec<(String, KeySecret)>,
}

impl PoolKey {
    /// Build a key from resolved connection parameters. Names in `ignore` only
    /// bound how long pool construction may take and do not change what a
    /// connection can do, so they are left out.
    pub(crate) fn new(
        params: &HashMap<String, SecretString>,
        ignore: &[&str],
        read_write: bool,
    ) -> Self {
        let mut plain = Vec::new();
        let mut secrets = Vec::new();
        for (name, value) in params {
            if ignore.contains(&name.as_str()) {
                continue;
            }
            if SECRET_PARAMS.contains(&name.as_str()) {
                secrets.push((name.clone(), KeySecret(value.clone())));
            } else {
                plain.push((name.clone(), value.expose_secret().to_string()));
            }
        }
        plain.sort();
        secrets.sort_by(|a, b| a.0.cmp(&b.0));
        Self {
            runtime: Handle::try_current().ok().map(|handle| handle.id()),
            read_write,
            params: plain,
            secrets,
        }
    }

    /// The value of one non-credential connection parameter in this key.
    /// Credentials are never returned.
    #[cfg(test)]
    pub(crate) fn param(&self, name: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

/// One slot per key. The async mutex serializes creation for that key only,
/// so concurrent registrations of one target build a single pool while other
/// targets proceed in parallel.
type Slot<P> = Arc<AsyncMutex<Weak<P>>>;

/// A cache of pools keyed by [`PoolKey`] that never keeps a pool alive itself.
pub(crate) struct SharedPools<P> {
    slots: Mutex<HashMap<PoolKey, Slot<P>>>,
}

impl<P> Default for SharedPools<P> {
    fn default() -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
        }
    }
}

impl<P> SharedPools<P> {
    /// Return the live pool for `key`, or build one with `create`.
    ///
    /// A failed `create` caches nothing, so the next caller retries. Waiting
    /// for another caller that is creating the same pool is bounded by `wait`:
    /// the key leaves out the initialization budget, so the creator may be
    /// working to a longer budget than this caller was given, and this caller
    /// must not wait past its own.
    pub(crate) async fn get_or_create<F, Fut>(
        &self,
        key: PoolKey,
        wait: Duration,
        create: F,
    ) -> Result<Arc<P>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<P>>,
    {
        let slot = {
            let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
            // Drop slots whose pool is gone. A slot is only cloned under this
            // lock, so a strong count of one means no caller is between taking
            // the slot and locking it; removing it then cannot let a second
            // pool appear for the same key.
            slots.retain(|_, slot| {
                Arc::strong_count(slot) > 1
                    || slot.try_lock().is_ok_and(|pool| pool.strong_count() > 0)
            });
            Arc::clone(slots.entry(key).or_default())
        };
        let mut pool = timeout(wait, slot.lock()).await.map_err(|_| {
            anyhow!(
                "Timed out after {}s waiting for another registration to create the shared pool",
                wait.as_secs()
            )
        })?;
        if let Some(existing) = pool.upgrade() {
            return Ok(existing);
        }
        let created = Arc::new(create().await?);
        *pool = Arc::downgrade(&created);
        Ok(created)
    }

    /// Number of keys whose pool is still alive.
    pub(crate) fn live_pools(&self) -> usize {
        self.live_pools_where(|_| true)
    }

    /// Number of keys matching `select` whose pool is still alive.
    #[cfg(test)]
    pub(crate) fn live_pools_where(&self, select: impl Fn(&PoolKey) -> bool) -> usize {
        let slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        slots
            .iter()
            .filter(|(key, slot)| {
                select(key) && slot.try_lock().is_ok_and(|pool| pool.strong_count() > 0)
            })
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::join_all;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(30);

    fn key(pairs: &[(&str, &str)], read_write: bool) -> PoolKey {
        let params = pairs
            .iter()
            .map(|(name, value)| {
                (
                    name.to_string(),
                    SecretString::new(value.to_string().into_boxed_str()),
                )
            })
            .collect();
        PoolKey::new(&params, &["connection_init_timeout_seconds"], read_write)
    }

    #[tokio::test]
    async fn equal_keys_share_one_pool_until_the_last_user_drops_it() {
        let pools = SharedPools::<usize>::default();
        let counter = AtomicUsize::new(0);
        let created = &counter;
        let make = || async move { Ok::<_, anyhow::Error>(created.fetch_add(1, Ordering::SeqCst)) };
        let target = [("host", "db"), ("db", "app"), ("user", "u")];
        let first = pools
            .get_or_create(key(&target, false), WAIT, make)
            .await
            .unwrap();
        let second = pools
            .get_or_create(key(&target, false), WAIT, make)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(counter.load(Ordering::SeqCst), 1);

        drop(first);
        assert_eq!(pools.live_pools(), 1, "one user still holds the pool");
        drop(second);
        assert_eq!(pools.live_pools(), 0, "the cache must not pin the pool");

        pools
            .get_or_create(key(&target, false), WAIT, make)
            .await
            .unwrap();
        assert_eq!(
            counter.load(Ordering::SeqCst),
            2,
            "a dropped pool is rebuilt"
        );
    }

    #[tokio::test]
    async fn a_failed_creation_is_not_cached() {
        let pools = SharedPools::<u8>::default();
        let target = [("host", "db")];
        let failed = pools
            .get_or_create(key(&target, false), WAIT, || async {
                Err(anyhow!("refused"))
            })
            .await;
        assert!(failed.is_err());
        let pool = pools
            .get_or_create(key(&target, false), WAIT, || async { Ok(7) })
            .await
            .unwrap();
        assert_eq!(*pool, 7);
    }

    #[tokio::test]
    async fn the_init_budget_does_not_split_a_target() {
        let pools = SharedPools::<u8>::default();
        let a = pools
            .get_or_create(
                key(
                    &[("host", "db"), ("connection_init_timeout_seconds", "5")],
                    false,
                ),
                WAIT,
                || async { Ok::<_, anyhow::Error>(1) },
            )
            .await
            .unwrap();
        let b = pools
            .get_or_create(
                key(
                    &[("host", "db"), ("connection_init_timeout_seconds", "30")],
                    false,
                ),
                WAIT,
                || async { Ok::<_, anyhow::Error>(2) },
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&a, &b));
    }

    #[tokio::test]
    async fn concurrent_creation_for_one_key_builds_one_pool() {
        let pools = SharedPools::<usize>::default();
        let counter = AtomicUsize::new(0);
        let created = &counter;
        let registrations = (0..32).map(|_| {
            pools.get_or_create(key(&[("host", "db")], true), WAIT, move || async move {
                // Hold the creation open so the other registrations pile up
                // behind it instead of finding a finished pool.
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok::<_, anyhow::Error>(created.fetch_add(1, Ordering::SeqCst))
            })
        });
        let handed_out = join_all(registrations)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(counter.load(Ordering::SeqCst), 1);
        assert!(
            handed_out
                .iter()
                .all(|pool| Arc::ptr_eq(pool, &handed_out[0]))
        );
    }

    /// A caller waiting behind another caller's creation gives up at its own
    /// budget instead of inheriting the creator's, and the creator still
    /// finishes and caches the pool.
    #[tokio::test]
    async fn waiting_for_a_shared_pool_is_bounded_by_the_callers_budget() {
        let pools = SharedPools::<u8>::default();
        let target = [("host", "db")];
        let slow_creator = pools.get_or_create(key(&target, false), WAIT, || async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            Ok(1)
        });
        let impatient = async {
            // Let the creator take the slot first.
            tokio::time::sleep(Duration::from_millis(20)).await;
            pools
                .get_or_create(key(&target, false), Duration::from_millis(50), || async {
                    Ok(2)
                })
                .await
        };
        let (created, waited) = tokio::join!(slow_creator, impatient);
        assert_eq!(*created.unwrap(), 1);
        let error = waited.unwrap_err().to_string();
        assert!(
            error.contains("waiting for another registration"),
            "{error}"
        );
    }

    /// The password decides sharing but is kept only as a secret: two keys
    /// that differ only in password differ, and the key never hands it out.
    #[test]
    fn the_password_splits_keys_but_is_never_exposed() {
        let a = key(
            &[("host", "db"), ("user", "u"), ("pass", "secret-a")],
            false,
        );
        let b = key(
            &[("host", "db"), ("user", "u"), ("pass", "secret-b")],
            false,
        );
        let a_again = key(
            &[("host", "db"), ("user", "u"), ("pass", "secret-a")],
            false,
        );
        assert!(a != b, "a different password must not share pools");
        assert!(a == a_again);
        assert_eq!(a.param("user"), Some("u"));
        assert_eq!(a.param("pass"), None);
        assert!(a.params.iter().all(|(_, value)| value != "secret-a"));
        let url_password = key(&[("host", "db"), ("password", "secret-c")], false);
        assert_eq!(url_password.param("password"), None);
    }
}
