//! The change stream each storage backend publishes.
//!
//! A backend describes its cost-tracking reporting with a [`CostTrackerStreamConfig`];
//! the service describes where those records go with a [`CostTrackerConfig`], shared by
//! every backend. [`ChangeStreamFactory`] pairs the two into a [`ChangeStream`].
//!
//! Backends wrap that stream on construction in a handle that fixes the [`RecordOrder`]
//! of what they report: a [`WriteOnceStream`] for their
//! [`Backend`](crate::backend::common::Backend) operations, an [`UnversionedStream`] if
//! they implement [`HighVolumeBackend`](crate::backend::common::HighVolumeBackend), and a
//! [`VersionedStream`] if they implement
//! [`ObjectRegistry`](crate::backend::common::registry::ObjectRegistry).
//!
//! Behind the `storage-cogs` feature. Without it every backend gets a [`NoopStream`] and
//! the transport is left out of the binary.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use objectstore_types::time::Timestamp;

use crate::backend::common::registry::Version;
use crate::id::AsStoragePath;

#[cfg(feature = "storage-cogs")]
mod cost_tracker;
mod factory;
#[cfg(test)]
pub(crate) mod testing;

#[cfg(feature = "storage-cogs")]
pub use cost_tracker::CostTrackerStream;
pub use factory::ChangeStreamFactory;
#[cfg(feature = "storage-cogs")]
pub use factory::CostTrackerConfig;

#[cfg(all(test, feature = "storage-cogs"))]
pub(crate) use factory::dummy_factory;

/// How long a backend waits for reported records to be handed off during shutdown.
pub const FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Scope key holding the Sentry organization ID.
#[cfg(feature = "storage-cogs")]
const SCOPE_ORGANIZATION: &str = "org";
/// Scope key holding the Sentry project ID.
#[cfg(feature = "storage-cogs")]
const SCOPE_PROJECT: &str = "project";

/// What a single backend reports for cost tracking, and how much of it.
///
/// A backend without one reports nothing.
///
/// # Example
///
/// ```yaml
/// storage_cogs:
///   shared_resource_id: bigtable_objectstore
///   sample_rate: 1.0
/// ```
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CostTrackerStreamConfig {
    /// Identifies the storage backend resource.
    ///
    /// This is meant to correspond to a `shared_resource_id` label on a provisioned
    /// storage resource so that change stream data can be joined with other data about
    /// the storage resource.
    pub shared_resource_id: String,

    /// Proportion of records to report, in `[0, 1]`.
    ///
    /// `1.0` reports every change. It can be lowered if the stream is under too much load
    /// but beware: when the sample rate decreases, records that used to be tracked will
    /// no longer be tracked. Stream consumers may have inconsistent state for them until
    /// they expire.
    #[serde(default = "default_sample_rate")]
    pub sample_rate: f64,
}

/// Reports everything by default.
fn default_sample_rate() -> f64 {
    1.0
}

/// Publishes the changes a single backend makes to the entries it stores.
///
/// Every change names the [`AsStoragePath`] the backend touched. Its [`Namespace`](crate::id::Namespace)
/// tells an object apart from internal entries kept for the same ID, such as resumable upload
/// markers.
///
/// Backends call `begin_*` before a storage operation that creates data or extends its
/// lifetime, and `commit_*` after a storage operation succeeds. A failed `begin_*` fails
/// the request before storage is touched. A `begin_*` is not always followed by a
/// `commit_*` (e.g. when the storage operation fails), so consumers that must never
/// underestimate what is stored should treat `begin_*` as an upper bound.
///
/// All methods but [`join`](Self::join) default to doing nothing. Backends await them
/// on the request path, so they add to request latency.
///
/// Consider spawning and independent task or using a queue in your implementation of the
/// methods if you only need best-effort delivery.
///
/// Every method but [`join`](Self::join) takes a [`RecordOrder`] that tells consumers how
/// to order the records reported for each key. Backends don't pick one per call: they
/// report through a [`WriteOnceStream`], [`VersionedStream`], or [`UnversionedStream`],
/// which supplies it.
///
/// See [module docs](self).
#[async_trait::async_trait]
pub trait ChangeStream: fmt::Debug + Send + Sync + 'static {
    /// Announces that `path` is about to be written. Used for new writes and overwrites.
    async fn begin_write(
        &self,
        path: AsStoragePath<'_>,
        order: RecordOrder,
        expires_at: Option<Timestamp>,
    ) -> Result<(), ChangeStreamError> {
        let _ = (path, order, expires_at);
        Ok(())
    }

    /// Reports that `path` now occupies `size` bytes. Used for new writes and overwrites.
    async fn commit_write(
        &self,
        path: AsStoragePath<'_>,
        order: RecordOrder,
        size: u64,
        expires_at: Option<Timestamp>,
    ) {
        let _ = (path, order, size, expires_at);
    }

    /// Announces that `path`'s expiration is about to move out to `expires_at`.
    async fn begin_update(
        &self,
        path: AsStoragePath<'_>,
        order: RecordOrder,
        expires_at: Option<Timestamp>,
    ) -> Result<(), ChangeStreamError> {
        let _ = (path, order, expires_at);
        Ok(())
    }

    /// Reports that `path`'s expiration moved, with its stored size unchanged.
    async fn commit_update(
        &self,
        path: AsStoragePath<'_>,
        order: RecordOrder,
        expires_at: Option<Timestamp>,
    ) {
        let _ = (path, order, expires_at);
    }

    /// Reports that `path` was deleted explicitly. Does not account for automatic GC.
    async fn commit_delete(&self, path: AsStoragePath<'_>, order: RecordOrder) {
        let _ = (path, order);
    }

    /// Blocks until reported records have been delivered, or `timeout` elapses.
    ///
    /// Call this during shutdown to drain the change stream queue.
    /// Waits for reported records to be delivered, or until `timeout` elapses.
    ///
    /// Awaited from [`Backend::join`](crate::backend::common::Backend::join) so records
    /// reported just before shutdown are not lost.
    async fn join(&self, timeout: Duration);
}

/// How a consumer orders the [`ChangeStream`] records reported for one key.
///
/// Records may be delivered out of order, so consumers that derive state from them need
/// to know how records for the same key relate to each other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordOrder {
    /// The key is mutable. Apply its records in `(generation, metageneration)` order.
    ///
    /// This is the [`Version`] the change stamps on the key: the new version for writes
    /// and deletes, and the patched version for updates.
    Versioned(Version),
    /// The key is written at most once, its expiry only grows, and its deletion is
    /// final, so its records can be applied in any order.
    ///
    /// Long-term backends report this for the unique revision keys they store.
    WriteOnce,
    /// The key is mutable but its backend does not track a [`Version`] for it yet, so
    /// consumers have no way to order its records.
    ///
    /// Temporary: high-volume backends report this until the transition to
    /// `ObjectRegistry` is complete.
    Unversioned,
}

/// Why a [`ChangeStream`] could not begin a change.
///
/// The variant determines the [`ErrorKind`](crate::error::ErrorKind) of the failed
/// request. The source carries the details and can be a plain message:
///
/// ```
/// use objectstore_service::change_stream::ChangeStreamError;
///
/// let error = ChangeStreamError::Failure("constraint violated".into());
/// assert_eq!(error.to_string(), "change stream failed");
/// ```
#[derive(Debug, thiserror::Error)]
pub enum ChangeStreamError {
    /// The sink is temporarily unavailable.
    #[error("change stream unavailable")]
    Unavailable(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The sink did not respond in time.
    #[error("change stream timed out")]
    Timeout(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Any other failure.
    #[error("change stream failed")]
    Failure(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Reports to a [`ChangeStream`] with [`RecordOrder::WriteOnce`].
///
/// Backends report their [`Backend`](crate::backend::common::Backend) operations through
/// this, since every key those store is a revision that is written at most once.
#[derive(Clone, Debug)]
pub struct WriteOnceStream(Arc<dyn ChangeStream>);

impl WriteOnceStream {
    /// Reports to `stream`.
    pub fn new(stream: Arc<dyn ChangeStream>) -> Self {
        Self(stream)
    }

    /// See [`ChangeStream::begin_write`].
    pub async fn begin_write(
        &self,
        path: AsStoragePath<'_>,
        expires_at: Option<Timestamp>,
    ) -> Result<(), ChangeStreamError> {
        self.0
            .begin_write(path, RecordOrder::WriteOnce, expires_at)
            .await
    }

    /// See [`ChangeStream::commit_write`].
    pub async fn commit_write(
        &self,
        path: AsStoragePath<'_>,
        size: u64,
        expires_at: Option<Timestamp>,
    ) {
        self.0
            .commit_write(path, RecordOrder::WriteOnce, size, expires_at)
            .await
    }

    /// See [`ChangeStream::begin_update`].
    pub async fn begin_update(
        &self,
        path: AsStoragePath<'_>,
        expires_at: Option<Timestamp>,
    ) -> Result<(), ChangeStreamError> {
        self.0
            .begin_update(path, RecordOrder::WriteOnce, expires_at)
            .await
    }

    /// See [`ChangeStream::commit_update`].
    pub async fn commit_update(&self, path: AsStoragePath<'_>, expires_at: Option<Timestamp>) {
        self.0
            .commit_update(path, RecordOrder::WriteOnce, expires_at)
            .await
    }

    /// See [`ChangeStream::commit_delete`].
    pub async fn commit_delete(&self, path: AsStoragePath<'_>) {
        self.0.commit_delete(path, RecordOrder::WriteOnce).await
    }

    /// Drains the stream, bounded by [`FLUSH_TIMEOUT`].
    ///
    /// Backends call this from [`Backend::join`](crate::backend::common::Backend::join) so
    /// records reported just before shutdown are not silently lost.
    pub async fn flush(&self) {
        self.0.join(FLUSH_TIMEOUT).await;
    }
}

/// Reports to a [`ChangeStream`] with [`RecordOrder::Unversioned`].
///
/// Backends report their [`HighVolumeBackend`](crate::backend::common::HighVolumeBackend)
/// operations through this until those carry a [`Version`].
///
/// It has no `flush`: every high-volume backend is also a
/// [`Backend`](crate::backend::common::Backend), so it flushes through the
/// [`WriteOnceStream`] wrapping the same [`ChangeStream`].
#[derive(Clone, Debug)]
pub struct UnversionedStream(Arc<dyn ChangeStream>);

impl UnversionedStream {
    /// Reports to `stream`.
    pub fn new(stream: Arc<dyn ChangeStream>) -> Self {
        Self(stream)
    }

    /// See [`ChangeStream::begin_write`].
    pub async fn begin_write(
        &self,
        path: AsStoragePath<'_>,
        expires_at: Option<Timestamp>,
    ) -> Result<(), ChangeStreamError> {
        self.0
            .begin_write(path, RecordOrder::Unversioned, expires_at)
            .await
    }

    /// See [`ChangeStream::commit_write`].
    pub async fn commit_write(
        &self,
        path: AsStoragePath<'_>,
        size: u64,
        expires_at: Option<Timestamp>,
    ) {
        self.0
            .commit_write(path, RecordOrder::Unversioned, size, expires_at)
            .await
    }

    /// See [`ChangeStream::begin_update`].
    pub async fn begin_update(
        &self,
        path: AsStoragePath<'_>,
        expires_at: Option<Timestamp>,
    ) -> Result<(), ChangeStreamError> {
        self.0
            .begin_update(path, RecordOrder::Unversioned, expires_at)
            .await
    }

    /// See [`ChangeStream::commit_update`].
    pub async fn commit_update(&self, path: AsStoragePath<'_>, expires_at: Option<Timestamp>) {
        self.0
            .commit_update(path, RecordOrder::Unversioned, expires_at)
            .await
    }

    /// See [`ChangeStream::commit_delete`].
    pub async fn commit_delete(&self, path: AsStoragePath<'_>) {
        self.0.commit_delete(path, RecordOrder::Unversioned).await
    }
}

/// Reports to a [`ChangeStream`] with [`RecordOrder::Versioned`].
///
/// Backends report their [`ObjectRegistry`](crate::backend::common::registry::ObjectRegistry)
/// operations through this.
#[derive(Clone, Debug)]
pub struct VersionedStream(Arc<dyn ChangeStream>);

impl VersionedStream {
    /// Reports to `stream`.
    pub fn new(stream: Arc<dyn ChangeStream>) -> Self {
        Self(stream)
    }

    /// See [`ChangeStream::begin_write`].
    pub async fn begin_write(
        &self,
        path: AsStoragePath<'_>,
        version: Version,
        expires_at: Option<Timestamp>,
    ) -> Result<(), ChangeStreamError> {
        self.0
            .begin_write(path, RecordOrder::Versioned(version), expires_at)
            .await
    }

    /// See [`ChangeStream::commit_write`].
    pub async fn commit_write(
        &self,
        path: AsStoragePath<'_>,
        version: Version,
        size: u64,
        expires_at: Option<Timestamp>,
    ) {
        self.0
            .commit_write(path, RecordOrder::Versioned(version), size, expires_at)
            .await
    }

    /// See [`ChangeStream::begin_update`].
    pub async fn begin_update(
        &self,
        path: AsStoragePath<'_>,
        version: Version,
        expires_at: Option<Timestamp>,
    ) -> Result<(), ChangeStreamError> {
        self.0
            .begin_update(path, RecordOrder::Versioned(version), expires_at)
            .await
    }

    /// See [`ChangeStream::commit_update`].
    pub async fn commit_update(
        &self,
        path: AsStoragePath<'_>,
        version: Version,
        expires_at: Option<Timestamp>,
    ) {
        self.0
            .commit_update(path, RecordOrder::Versioned(version), expires_at)
            .await
    }

    /// See [`ChangeStream::commit_delete`].
    pub async fn commit_delete(&self, path: AsStoragePath<'_>, version: Version) {
        self.0
            .commit_delete(path, RecordOrder::Versioned(version))
            .await
    }

    /// Drains the stream, bounded by [`FLUSH_TIMEOUT`].
    pub async fn flush(&self) {
        self.0.join(FLUSH_TIMEOUT).await;
    }
}

/// A [`ChangeStream`] that reports nothing.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopStream;

#[async_trait::async_trait]
impl ChangeStream for NoopStream {
    async fn join(&self, _timeout: Duration) {}
}

/// Reads a scope value off `path` as an integer, if present and well-formed.
#[cfg(feature = "storage-cogs")]
fn scope_id(path: AsStoragePath<'_>, scope: &str) -> Option<u64> {
    path.id().scopes().get_value(scope)?.parse().ok()
}
