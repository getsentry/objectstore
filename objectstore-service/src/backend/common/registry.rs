//! Types for Objectstore's Compare-and-Swap (CAS) protocol.
//!
//! The CAS protocol is defined by the [`ObjectRegistry`] trait. Every object (and
//! resumeable upload session) in Objectstore is represented by a [`RegistryKey`] and has
//! a corresponding [`Entry`] stored in the registry. The [`ObjectRegistry`] trait defines
//! lookup methods and CAS operations for those entries which Objectstore uses to maintain
//! consistency even amidst concurrent or interrupted requests.
//!
//! While each [`Entry`] contains its expiration time, the registry doesn't filter expired
//! data out of lookups or CAS operations. Resolving expiration times and filtering
//! expired entries is the caller's responsibility.
//!
//! A successful CAS operation returns an [`OperationResult`] indicating whether the
//! operation was applied or not. [`OperationResult::Rejected`] doesn't necessarily
//! indicate failure; see each method's documentation under [`ObjectRegistry`] for how it
//! should be handled.
//!
//! A failed CAS operation returns a [`RegistryError`]. CAS operations are idempotent and
//! safe to retry so callers may retry until an [`OperationResult`] is returned. Note that
//! [`ObjectRegistry::blind_compare_and_write`] has an important edge case that must be
//! handled if `Ambiguous` errors prompted retries. See its documentation for more.
//!
//! [`OperationRunner`] drives these retries for callers, including the re-read that a
//! rejection after an `Ambiguous` error requires.
//!
//! # Data model
//!
//! Each entry in the registry is identified by a [`RegistryKey`]. A `RegistryKey` can be
//! thought of as a namespaced [`ObjectId`] so the registry can distinguish between an
//! ongoing [`RegistryKey::UploadSession`] and the [`RegistryKey::Object`] that it
//! replaces. In practice, a `RegistryKey::Object` is expected to wrap a "logical"
//! `ObjectId` while a `RegistryKey::UploadSession` is expected to wrap a logical ID
//! suffixed by a unique "revision" so there would be no collision, but `RegistryKey`
//! makes the distinction explicit.
//!
//! Each entry has an expiration time, a `generation` / `metageneration` pair, and an
//! [`EntryPayload`]. There are a few variants of [`EntryPayload`]; see its documentation
//! for more detail.
//!
//! The CAS protocol relies on a pair of [`TimeBasedId`] values:
//! - `generation`: Uniquely identifies the content version of the object or resumeable
//!   upload session for a given key. `generation` is updated when performing
//!   [`ObjectRegistry::compare_and_write`] or [`ObjectRegistry::blind_compare_and_write`]
//!   operations. It must always ratchet upwards for a given key (see
//!   [`Version::for_write`]).
//! - `metageneration`: Uniquely identifies the current state of the entry stored under a
//!   given key. `metageneration` is updated when performing _any_ CAS operation. When
//!   performing [`ObjectRegistry::compare_and_update`] operations, it must ratchet upwards
//!   (see [`Version::for_update`]).
//!
//! These values are encapsulated in the [`Version`] and [`ObservedVersion`] types.
//!
//! By defining CAS predicates in terms of `generation` and `metageneration`, CAS
//! operations are made idempotent and safe to retry when a [`RegistryError`] is returned.
//! Downstream observers (e.g. [`crate::change_stream::ChangeStream`] implementations) can
//! also order events by `(generation, metageneration)` to derive state consistent with
//! what is stored in Objectstore due to their ratcheting semantics.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use bytes::Bytes;

use objectstore_types::metadata::{ExpirationPolicy, Metadata};
use objectstore_types::time::Timestamp;

use crate::change_stream::ChangeStreamError;
use crate::id::{ObjectId, StoragePath};

pub use crate::backend::bigtable::BigtableRegistry;
pub use crate::backend::in_memory::InMemoryRegistry;

/// Unix timestamp of the [`TimeBasedId`] epoch, 2026-01-01T00:00:00Z, in milliseconds.
const EPOCH_UNIX_MILLIS: u64 = 1_767_225_600_000;

/// Number of low bits holding random data.
const RANDOM_BITS: u32 = 20;
/// Number of bits holding the millisecond timestamp.
const TIMESTAMP_BITS: u32 = 43;

const RANDOM_MASK: u64 = (1 << RANDOM_BITS) - 1;
const TIMESTAMP_MAX: u64 = (1 << TIMESTAMP_BITS) - 1;

/// Holds the core pair of values used for conditional writes under the CAS protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version {
    /// Indicates the state of object data for a registry entry. Not affected by metadata
    /// changes or expiry updates.
    ///
    /// For a given entry, this must ratchet upwards.
    pub generation: TimeBasedId,
    /// Indicates the state of a registry entry overall. Affected by changes to object
    /// data, metadata, and expiry updates.
    ///
    /// For a given entry + `generation`, this must ratchet upwards.
    pub metageneration: TimeBasedId,
}

impl Version {
    /// Creates a fresh `Version` from the current time.
    pub fn now() -> Self {
        Self {
            generation: TimeBasedId::now(),
            metageneration: TimeBasedId::now(),
        }
    }

    /// Creates the [`Version`] to stamp on an entry written over `observed` for use in
    /// [`ObjectRegistry::compare_and_write`] or [`ObjectRegistry::blind_compare_and_write`].
    ///
    /// Missing and [`ObservedVersion::Legacy`] entries get a fresh version.
    pub fn for_write<P>(observed: &RegistryRead<P>) -> Self {
        let RegistryRead::Exists(entry) = observed else {
            return Self::now();
        };

        match &entry.version {
            // No previous `generation` to compare to so anything we generate will work.
            ObservedVersion::Legacy => Self::now(),
            // Bump `generation` as it must be monotonic. Generate a new `metageneration`.
            ObservedVersion::V(version) => Self {
                generation: TimeBasedId::after(&version.generation),
                metageneration: TimeBasedId::now(),
            },
        }
    }

    /// Creates the [`Version`] to stamp on an entry when patching it, for use in an
    /// [`Update`] passed to [`ObjectRegistry::compare_and_update`].
    pub fn for_update<P>(observed: &Entry<ObservedVersion, P>) -> Self {
        match &observed.version {
            // We never want to write `metageneration` without `generation`. Since the
            // entry had no `generation` before, we write a sentinel value of 0.
            ObservedVersion::Legacy => Self {
                generation: TimeBasedId::ZERO,
                metageneration: TimeBasedId::now(),
            },
            // Leave `generation` alone and bump `metageneration`.
            ObservedVersion::V(version) => Self {
                generation: version.generation,
                metageneration: TimeBasedId::after(&version.metageneration),
            },
        }
    }
}

/// The observed [`Version`] of an entry that exists in the registry.
#[derive(Clone, Copy, Debug)]
pub enum ObservedVersion {
    /// The entry exists but was created under an older version of the CAS protocol.
    Legacy,
    /// The entry exists and has complete CAS information.
    V(Version),
}

/// The operation that consumed a resumeable upload session token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConsumedBy {
    /// The resumeable upload was finalized.
    Finalize,
    /// The resumeable upload was cancelled.
    Cancel,
}

/// The state and content of a registry entry.
///
/// Generic around `P` to allow different operations to deal with inlined object payloads
/// in an appropriate way.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntryPayload<P> {
    /// The entry contains an object's metadata and inlined payload.
    ///
    /// Registries store the entry's [`Entry::expiry`] as `Metadata::time_expires` and the
    /// inline payload's length as `Metadata::size`, overwriting the values written. Reads
    /// therefore always return `time_expires` equal to the entry's expiry.
    ///
    /// Metadata-only reads should be returned with the `P` type parameter given as `()`.
    Inline(Metadata, P),
    /// The entry contains a redirect pointer to an object's data in another backend.
    Redirect(ObjectId),
    /// The entry contains a tombstone indicating explicit deletion.
    ///
    /// The purpose of deletion markers is to ensure `generation` ratchets upwards. They
    /// only need a short TTL.
    DeletionMarker,
    /// The entry is a token representing an ongoing resumeable upload session.
    UploadSessionMarker,
    /// The entry indicates a resumeable upload session token has been consumed and future
    /// operations on that session should not proceed.
    ///
    /// The purpose of consumption markers is partially shared with deletion markers: they
    /// ensure `generation` ratchets upwards. They only need a short TTL.
    UploadSessionConsumptionMarker(ConsumedBy),
}

/// The time at which a registry entry should expire.
pub type ExpirationTime = Timestamp;

/// A registry entry.
///
/// Generic around `V` so reads can report an [`ObservedVersion`] while writes carry a
/// concrete [`Version`], and around `P` like [`EntryPayload`]. See [`MetaEntry`],
/// [`ObjectEntry`], and [`WriteEntry`] for the combinations in use.
#[derive(Clone, Debug)]
pub struct Entry<V, P> {
    /// The time at which the entry is set to expire. `None` for manual expiration.
    pub expiry: Option<ExpirationTime>,
    /// The entry's version for use in the CAS protocol.
    pub version: V,
    /// The content of the entry. See [`EntryPayload`].
    pub payload: EntryPayload<P>,
}

/// An entry read by [`ObjectRegistry::get_entry`], without inline payload data.
pub type MetaEntry = Entry<ObservedVersion, ()>;
/// An entry read by [`ObjectRegistry::get_entry_with_payload`], with inline payload data.
pub type ObjectEntry = Entry<ObservedVersion, Bytes>;
/// An entry to store with [`ObjectRegistry::compare_and_write`] or
/// [`ObjectRegistry::blind_compare_and_write`].
pub type WriteEntry = Entry<Version, Bytes>;

impl WriteEntry {
    /// Returns `true` if `read` shows that this entry was written.
    ///
    /// Compares `generation` only: a later [`ObjectRegistry::compare_and_update`] may have
    /// bumped `metageneration` over a write that did land. Use this to interpret the
    /// re-read in [`OperationRunner::run_mutation_safely`].
    pub fn landed(&self, read: &MetaRead) -> bool {
        matches!(
            read,
            RegistryRead::Exists(Entry {
                version: ObservedVersion::V(version),
                ..
            }) if version.generation == self.version.generation
        )
    }
}

/// The result of a registry lookup. [`RegistryRead::Exists`] does not imply that the
/// entry hasn't expired.
///
/// Generic around `P` so [`ObjectRegistry::get_entry`] can omit inline payload data and
/// [`ObjectRegistry::get_entry_with_payload`] can include it.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum RegistryRead<P> {
    /// No entry exists.
    ///
    /// Not related to liveness; `NotFound` means the entry physically doesn't exist.
    NotFound,
    /// An entry exists.
    ///
    /// Not related to liveness; an expired entry may still physically exist.
    Exists(Entry<ObservedVersion, P>),
}

impl<P> RegistryRead<P> {
    /// If the entry is a redirect, return the redirect target.
    pub fn redirect_target(&self) -> Option<&ObjectId> {
        match self {
            Self::Exists(Entry {
                payload: EntryPayload::Redirect(target),
                ..
            }) => Some(target),
            _ => None,
        }
    }
}

/// The result of a registry lookup that omits inline payload data. Used as the return
/// type of [`ObjectRegistry::get_entry`].
pub type MetaRead = RegistryRead<()>;
/// The result of a registry lookup that includes inline payload data. Used as the return
/// type of [`ObjectRegistry::get_entry_with_payload`].
pub type ObjectRead = RegistryRead<Bytes>;

/// A patch operation to be applied on a registry entry as part of an [`Update`].
#[derive(Debug)]
pub enum Patch {
    /// Sets the entry's expiry. For [`EntryPayload::Inline`] entries, this also sets the
    /// object's `Metadata::time_expires` and, if given, `Metadata::expiration_policy`.
    ///
    /// The caller resolves and validates both values before building the patch; the
    /// registry stores them as-is.
    SetExpiry {
        /// The entry's new expiry.
        expiry: ExpirationTime,
        /// The object's new expiration policy, such as a TTL extended to match `expiry`.
        ///
        /// `None` keeps the stored policy. Ignored for entries other than
        /// [`EntryPayload::Inline`], which store no policy.
        expiration_policy: Option<ExpirationPolicy>,
    },
}

/// A partial-row update to apply to a registry entry with
/// [`ObjectRegistry::compare_and_update`].
#[derive(Debug)]
pub struct Update {
    /// The entry's new version; see [`Version::for_update`].
    pub version: Version,
    /// The change to apply to the entry.
    pub patch: Patch,
}

/// The definitive result of a CAS operation.
///
/// Failures, including attempts whose outcome is unknown, are reported as a
/// [`RegistryError`] instead.
#[derive(Debug)]
#[must_use]
pub enum OperationResult {
    /// The operation was committed.
    Applied,
    /// The operation was not committed due to a predicate failure.
    ///
    /// Usually this occurs when an operation loses a race. It may occur if an operation
    /// is superceded during a retry loop or when attempting
    /// [`ObjectRegistry::blind_compare_and_write`] with a slow clock.
    Rejected,
}

impl OperationResult {
    /// Returns [`Applied`](Self::Applied) if `applied`, otherwise
    /// [`Rejected`](Self::Rejected).
    pub fn applied_if(applied: bool) -> Self {
        if applied {
            Self::Applied
        } else {
            Self::Rejected
        }
    }
}

/// A boxed error carried as the source of a [`RegistryError`].
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Why an [`ObjectRegistry`] operation failed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistryErrorKind {
    /// The registry is temporarily unavailable, and the operation was not applied.
    ///
    /// Safe to retry. Use this when it is clear the operation was not applied (connection
    /// failures, rate limits).
    Unavailable,
    /// The operation may or may not have been applied.
    ///
    /// Safe to retry because registry operations are idempotent. Use this when it's
    /// unclear whether the operation was applied or not.
    ///
    /// Note: a subsequent [`OperationResult::Rejected`] doesn't necessarily mean the
    /// operation was never applied. It could have been applied, overwritten, and then
    /// rejected due to predicate failure upon retry.
    Ambiguous,
    /// The operation failed and retrying will not help.
    ///
    /// Use this for violated invariants or invalid requests.
    Failure,
}

impl RegistryErrorKind {
    /// Returns `true` if an operation failing with this kind may succeed when retried.
    pub fn is_retryable(self) -> bool {
        !matches!(self, Self::Failure)
    }

    /// Returns a short, stable name for this kind, for use in metric tags.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::Ambiguous => "ambiguous",
            Self::Failure => "failure",
        }
    }
}

impl fmt::Display for RegistryErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable => f.write_str("registry unavailable"),
            Self::Ambiguous => f.write_str("registry operation outcome unknown"),
            Self::Failure => f.write_str("registry operation failed"),
        }
    }
}

/// An error returned by an [`ObjectRegistry`] operation.
///
/// Carries a [`RegistryErrorKind`] describing whether the operation may have been applied
/// and whether it is safe to retry, along with the underlying source error.
#[derive(Debug, thiserror::Error)]
#[error("{kind}")]
pub struct RegistryError {
    kind: RegistryErrorKind,
    #[source]
    source: BoxError,
}

impl RegistryError {
    /// Creates an error of the given `kind` caused by `source`.
    pub fn new(kind: RegistryErrorKind, source: impl Into<BoxError>) -> Self {
        Self {
            kind,
            source: source.into(),
        }
    }

    /// Returns this error's kind.
    pub fn kind(&self) -> RegistryErrorKind {
        self.kind
    }

    /// Returns `true` if the operation may succeed when retried.
    pub fn is_retryable(&self) -> bool {
        self.kind.is_retryable()
    }
}

impl From<ChangeStreamError> for RegistryError {
    /// Maps a failed `begin_*` record, which is sent before the registry is touched.
    ///
    /// The source is wrapped in a service [`Error`](crate::error::Error) so its
    /// [`ErrorKind`](crate::error::ErrorKind), such as a timeout, survives the conversion.
    fn from(source: ChangeStreamError) -> Self {
        let kind = match source {
            ChangeStreamError::Failure(_) => RegistryErrorKind::Failure,
            _ => RegistryErrorKind::Unavailable,
        };
        Self::new(kind, crate::error::Error::from(source))
    }
}

/// Result type for [`ObjectRegistry`] operations.
pub type RegistryResult<T> = Result<T, RegistryError>;

/// The ID of a registry entry.
///
/// Entries are namespaced so that the key for an upload session doesn't collide with the
/// key for the object that session is building.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum RegistryKey {
    /// Identifies a registry entry for an object stored in Objectstore.
    Object(ObjectId),
    /// Identifies a registry entry for resumeable upload session state.
    UploadSession(ObjectId),
}

impl RegistryKey {
    /// Extracts the `ObjectId` of a namespaced key.
    pub fn id(&self) -> &ObjectId {
        match self {
            Self::Object(id) => id,
            Self::UploadSession(id) => id,
        }
    }

    /// Returns the storage path of this entry, in the namespace matching its kind.
    ///
    /// Objects map to [`ObjectId::as_storage_path`] and upload sessions to the internal
    /// uploads namespace, so the two never collide even when they wrap the same ID.
    pub fn as_storage_path(&self) -> StoragePath<'_> {
        match self {
            Self::Object(id) => id.as_storage_path(),
            Self::UploadSession(id) => id.as_upload_path(),
        }
    }
}

/// The interface and specification for Objectstore's CAS protocol.
///
/// CAS operations are idempotent and safe to retry. Driving retries is the caller's
/// responsibility; `ObjectRegistry` implementations should make a single attempt per call
/// and report failures as [`RegistryError`].
#[async_trait::async_trait]
pub trait ObjectRegistry: Send + Sync {
    /// Given a namespaced `key`, return the corresponding registry entry if it exists
    /// minus any inline object data.
    async fn get_entry(&self, key: &RegistryKey) -> RegistryResult<MetaRead>;

    /// Given a namespaced `key`, return the corresponding registry entry if it exists
    /// including any inline object data.
    async fn get_entry_with_payload(&self, key: &RegistryKey) -> RegistryResult<ObjectRead>;

    /// Stores `write` in the registry entry for `key` as long as its state matches what
    /// was previously read in `observed`. `write.version` becomes the entry's new version.
    /// See [`Version::for_write`].
    ///
    /// If a `compare_and_write` operation returns `Ok(OperationResult::Rejected)` it has
    /// lost a race against a concurrent operation. The caller may generally act as if the
    /// operation was applied successfully and then immediately overwritten, returning a
    /// successful result. The exception is when writing an upload session consumption
    /// marker. In this case, the caller will want to re-read `observed` to see which type
    /// of operation beat it to the punch.
    ///
    /// However, if the `OperationResult::Rejected` result _came after an `Ambiguous`
    /// error rather than from the caller's very first attempt_, it's possible that the
    /// operation was _applied_ and then had its `metageneration` bumped by
    /// [`ObjectRegistry::compare_and_update`]. In that case it's incorrect to treat the
    /// operation as a lost race (e.g. by cleaning up a redirect target it just wrote). So,
    /// if the result came after any `Ambiguous` errors, the caller must call
    /// [`ObjectRegistry::get_entry`] to read the current entry state:
    /// - If its `generation` matches ours, our earlier attempt succeeded after all. Treat
    ///   it as `OperationResult::Applied`.
    /// - Otherwise, our operation either lost a race or was applied and then overwritten.
    ///   Both are equivalent to a lost race, so treat it as `OperationResult::Rejected`.
    ///
    /// `compare_and_write` operations are idempotent. The caller may retry with the same
    /// arguments when a retryable [`RegistryError`] is returned until an
    /// [`OperationResult`] is returned.
    ///
    /// A `compare_and_write` operation is applied if:
    /// - the entry is absent (`RegistryRead::NotFound`)
    /// - OR the stored entry is missing its CAS fields
    /// - OR the stored `generation` matches the previously-read value in
    ///   `observed.generation`
    /// - OR the stored `metageneration` matches the new value we're writing in
    ///   `write.version.metageneration` (this makes operations idempotent)
    ///
    /// When `observed` contains `ObservedVersion::Legacy`, its `generation` is treated
    /// as equal to `TimeBasedId::ZERO`. This is a sentinel value that
    /// [`Version::for_update`] chooses when it is updating `metageneration` for an entry
    /// that has no `generation` and it is written by [`ObjectRegistry::compare_and_update`].
    async fn compare_and_write(
        &self,
        key: &RegistryKey,
        observed: &MetaRead,
        write: &WriteEntry,
    ) -> RegistryResult<OperationResult>;

    /// Applies `update.patch` to the registry entry for `key` as long as its state
    /// matches what was previously read in `observed`. `update.version` becomes the
    /// entry's new version. See [`Version::for_update`].
    ///
    /// If a `compare_and_update` operation returns `Ok(OperationResult::Rejected)` it has
    /// lost a race against a concurrent operation. If the caller wants to ensure that all
    /// concurrent operations are applied, it must re-fetch `observed`, generate a new
    /// value for `update.version`, and attempt the operation again.
    ///
    /// `compare_and_update` operations are idempotent. The caller may retry with the same
    /// arguments when a retryable [`RegistryError`] is returned until an
    /// [`OperationResult`] is returned.
    ///
    /// A `compare_and_update` operation is applied if the stored entry exists and:
    /// - the stored entry is missing its CAS fields
    /// - OR the stored `metageneration` matches `observed.metageneration`
    /// - OR the stored `metageneration` matches `update.version.metageneration` (this
    ///   makes operations idempotent)
    ///
    /// Note that the entry's expiry is not checked. If the caller wants to avoid updating
    /// expired entries, it should enforce that check before calling `compare_and_update`.
    ///
    /// Because some backends don't support partial-row updates, `observed` is an
    /// [`ObjectEntry`] that includes inlined payload data. Otherwise, such backends would
    /// need an additional round-trip to get inlined payload data so they can write a
    /// complete, patched row into the registry, and it's ambiguous what should happen if
    /// the internal read disagrees with `observed`.
    async fn compare_and_update(
        &self,
        key: &RegistryKey,
        observed: &ObjectEntry,
        update: &Update,
    ) -> RegistryResult<OperationResult>;

    /// Optimistically attempts to store `write` in the registry entry for `key`.
    /// `write.version` becomes the entry's new version. Unlike
    /// [`ObjectRegistry::compare_and_write`], this is computed with [`TimeBasedId::now`]
    /// and isn't based on any previously-read state.
    ///
    /// `blind_compare_and_write` operations are idempotent. The caller may retry with the
    /// same arguments when a retryable [`RegistryError`] is returned until an
    /// [`OperationResult`] is returned.
    ///
    /// Unlike `compare_and_write`, if a `blind_compare_and_write` operation returns
    /// `Ok(OperationResult::Rejected)` on the caller's very first attempt, the caller
    /// can't simply treat it as a lost race. This can also occur if the Objectstore
    /// instance's clock is running slow and the `write.version` it generates is rejected,
    /// in which case it's incorrect to drop the operation without applying it. Instead,
    /// the caller must call [`ObjectRegistry::get_entry`] and fall back to
    /// [`ObjectRegistry::compare_and_write`].
    ///
    /// As with `compare_and_write`, if the `OperationResult::Rejected` result _came after
    /// an `Ambiguous` error_, it's possible that the operation was _applied and then
    /// overwritten_, in which case falling back to `compare_and_write` would incorrectly
    /// re-apply it. So, if the result came after any `Ambiguous` errors, the caller must
    /// call [`ObjectRegistry::get_entry`] to read the current entry state:
    /// - If its `generation` matches ours, our earlier attempt succeeded after all. Treat
    ///   it as `OperationResult::Applied`.
    /// - Otherwise, it's impossible to know whether our operation lost a race, was
    ///   applied and then overwritten, or was never applied due to clock drift. We must
    ///   return an error (e.g. HTTP 500 response code).
    ///
    /// A `blind_compare_and_write` operation is applied if:
    /// - the stored entry doesn't exist
    /// - OR the stored `metageneration` is equal to `write.version.metageneration` (this
    ///   makes operations idempotent)
    /// - OR the stored entry isn't a redirect and has a stored `generation` strictly less
    ///   than `write.version.generation` (or is missing)
    ///
    /// Apart from that retry case, a `blind_compare_and_write` operation MUST be rejected
    /// if the currently-stored entry contains [`EntryPayload::Redirect`]. Overwriting a
    /// redirect without reading it leaves the redirect target orphaned. A matching
    /// `metageneration` means the stored redirect was written by this very operation, so
    /// re-applying it orphans nothing.
    ///
    /// `blind_compare_and_write()` relies on the `generation` and `metageneration` fields
    /// using [`TimeBasedId`]. Assuming races or close-together mutations on the same key
    /// are rare, [`TimeBasedId::now`] will probably generate a `generation` and
    /// `metageneration` that are accepted over the stored state without having to look up
    /// the stored state first.
    async fn blind_compare_and_write(
        &self,
        key: &RegistryKey,
        write: &WriteEntry,
    ) -> RegistryResult<OperationResult>;

    /// Waits for background work, such as change stream records, to finish during
    /// shutdown.
    ///
    /// Defaults to doing nothing.
    async fn join(&self) {}
}

/// Test-only operations on an [`ObjectRegistry`], such as storing entries written before
/// the CAS protocol existed.
///
/// Available with `cfg(test)` or the `test-utils` feature so production code can't use
/// them. Compliance tests require it to exercise [`ObservedVersion::Legacy`] handling.
#[cfg(any(test, feature = "test-utils"))]
#[async_trait::async_trait]
pub trait TestRegistry: ObjectRegistry {
    /// Stores an entry without CAS fields under `key`, bypassing the CAS protocol.
    ///
    /// Inline metadata is stored as described on [`EntryPayload::Inline`].
    async fn insert_legacy(
        &self,
        key: &RegistryKey,
        expiry: Option<ExpirationTime>,
        payload: EntryPayload<Bytes>,
    );
}

/// Drives [`ObjectRegistry`] operations under a retry policy.
///
/// [`ObjectRegistry`] implementations make a single attempt per call. `OperationRunner`
/// retries retryable [`RegistryError`]s immediately and, for CAS operations, resolves
/// rejections that follow an `Ambiguous` error.
#[derive(Clone, Debug)]
pub struct OperationRunner {
    /// Number of retries after the first attempt.
    pub retries: u8,
}

impl Default for OperationRunner {
    fn default() -> Self {
        Self { retries: 3 }
    }
}

impl OperationRunner {
    /// Runs `attempt` until it succeeds, fails with a non-retryable error, or exhausts the
    /// retries. For `compare_and_write` and `blind_compare_and_write`, use
    /// [`run_mutation_safely`](Self::run_mutation_safely) instead.
    ///
    /// Returns the last attempt's result.
    ///
    /// ```no_run
    /// # use objectstore_service::backend::common::registry::*;
    /// # async fn example(registry: InMemoryRegistry, key: RegistryKey) -> RegistryResult<()> {
    /// let runner = OperationRunner::default();
    /// let observed = runner.run("get_entry", || registry.get_entry(&key)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn run<T, F, Fut>(&self, action: &'static str, attempt: F) -> RegistryResult<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = RegistryResult<T>>,
    {
        self.retry(action, attempt).await.1
    }

    /// Runs `attempt` until it succeeds, fails with a non-retryable error, or exhausts the
    /// retries. Usable with [`ObjectRegistry`]'s CAS operations. Attempts to resolve
    /// situations where it's unclear whether the operation was applied or not.
    ///
    /// Unlike [`run`](Self::run), this method is aware of some special handling needed by
    /// [`ObjectRegistry::compare_and_write`] and [`ObjectRegistry::blind_compare_and_write`]:
    /// if an [`OperationResult::Rejected`] was preceded by an attempt that returned
    /// [`RegistryErrorKind::Ambiguous`], it's unclear whether the operation was applied and
    /// superseded or never applied at all. When this happens, `run_mutation_safely` will
    /// re-read the stored entry and pass it into `resolve` to ascertain what happened.
    ///
    /// - For [`ObjectRegistry::compare_and_write`], an entry that doesn't show our write
    ///   means we lost a race: return [`OperationResult::Rejected`].
    /// - For [`ObjectRegistry::blind_compare_and_write`], it's unknown whether our write
    ///   was applied: return a [`RegistryErrorKind::Failure`] error.
    ///
    /// ```no_run
    /// # use objectstore_service::backend::common::registry::*;
    /// # async fn example(
    /// #     registry: InMemoryRegistry,
    /// #     key: RegistryKey,
    /// #     write: WriteEntry,
    /// # ) -> RegistryResult<()> {
    /// let runner = OperationRunner::default();
    /// let observed = runner.run("get_entry", || registry.get_entry(&key)).await?;
    /// let result = runner
    ///     .run_mutation_safely(
    ///         "compare_and_write",
    ///         &registry,
    ///         &key,
    ///         || registry.compare_and_write(&key, &observed, &write),
    ///         |read| Ok(OperationResult::applied_if(write.landed(read))),
    ///     )
    ///     .await?;
    ///
    /// let blind_result = runner
    ///     .run_mutation_safely(
    ///         "blind_compare_and_write",
    ///         &registry,
    ///         &key,
    ///         || registry.blind_compare_and_write(&key, &write),
    ///         |read| {
    ///             write
    ///                 .landed(read)
    ///                 .then_some(OperationResult::Applied)
    ///                 .ok_or_else(|| {
    ///                     let msg = "ambiguous blind write outcome";
    ///                     RegistryError::new(RegistryErrorKind::Failure, msg)
    ///                 })
    ///         },
    ///     )
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn run_mutation_safely<F, Fut>(
        &self,
        action: &'static str,
        registry: &dyn ObjectRegistry,
        key: &RegistryKey,
        attempt: F,
        resolve: impl FnOnce(&MetaRead) -> RegistryResult<OperationResult>,
    ) -> RegistryResult<OperationResult>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = RegistryResult<OperationResult>>,
    {
        let (saw_ambiguous, result) = self.retry(action, attempt).await;
        match result? {
            OperationResult::Rejected if saw_ambiguous => {
                let resolved = match self.run("get_entry", || registry.get_entry(key)).await {
                    Ok(read) => resolve(&read),
                    Err(error) => Err(error),
                };
                let outcome_tag = match &resolved {
                    Ok(OperationResult::Applied) => "applied",
                    Ok(OperationResult::Rejected) => "rejected",
                    Err(_) => "error",
                };
                objectstore_metrics::count!(
                    "registry.ambiguous_rejections",
                    action = action,
                    outcome = outcome_tag
                );
                resolved
            }
            result => Ok(result),
        }
    }

    /// Runs `attempt` until it succeeds, fails with a non-retryable error, or exhausts the
    /// retries. Returns the final attempt's result and whether any attempt failed with an
    /// `Ambiguous` error.
    async fn retry<T, F, Fut>(
        &self,
        action: &'static str,
        mut attempt: F,
    ) -> (bool, RegistryResult<T>)
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = RegistryResult<T>>,
    {
        let mut saw_ambiguous = false;
        let mut retries_left = self.retries;

        loop {
            let mut timer =
                objectstore_metrics::timer!("registry.attempt.latency", action = action);
            let result = attempt().await;
            let error = match &result {
                Ok(_) => {
                    timer.set_tag("result", "ok");
                    timer.record();
                    return (saw_ambiguous, result);
                }
                Err(error) => error,
            };

            let kind = error.kind();
            // Dropping the timer records the attempt with `success:false`.
            timer.set_tag("result", kind.as_str());
            drop(timer);

            saw_ambiguous |= kind == RegistryErrorKind::Ambiguous;
            if !kind.is_retryable() || retries_left == 0 {
                objectstore_metrics::count!(
                    "registry.failures",
                    action = action,
                    kind = kind.as_str()
                );
                return (saw_ambiguous, result);
            }

            retries_left -= 1;
            objectstore_metrics::count!("registry.retries", action = action, kind = kind.as_str());
        }
    }
}

/// A 64-bit, Snowflake-like identifier ordered by creation time.
///
/// | Bit (MSB first) | 0      | 1..=43                        | 44..=63 |
/// |-----------------|--------|-------------------------------|---------|
/// | Value           | 0      | Milliseconds since 2026-01-01 | Random  |
///
/// The top bit is always zero so the value is positive as both `u64` and `i64`. Unlike
/// Snowflake IDs, the low bits are random rather than host-based.
///
/// IDs are serialized as 8-byte big-endian integers to ensure byte-wise indexes will
/// order them numerically.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct TimeBasedId(u64);

impl TimeBasedId {
    /// Sentinel value for data written before `TimeBasedId` was introduced.
    pub const ZERO: Self = Self(0);

    /// Creates a `TimeBasedId` with a sentinel value of 0.
    pub const fn zero() -> Self {
        Self::ZERO
    }

    /// Creates a `TimeBasedId` from its raw representation.
    pub const fn from_u64(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw representation.
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Encodes the ID as 8 big-endian bytes.
    pub fn to_be_bytes(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }

    /// Decodes an ID from 8 big-endian bytes.
    ///
    /// Returns `None` if `bytes` is not exactly 8 bytes long.
    pub fn from_be_bytes(bytes: &[u8]) -> Option<Self> {
        Some(Self(u64::from_be_bytes(bytes.try_into().ok()?)))
    }

    /// Creates a `TimeBasedId` based on the current system time and random bits.
    ///
    /// Guaranteed to be recent, but not necessarily monotonic amidst concurrent requests.
    pub fn now() -> Self {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
            .as_millis() as u64;
        Self::from_parts(millis.saturating_sub(EPOCH_UNIX_MILLIS), rand::random())
    }

    /// Creates a `TimeBasedId` that is strictly larger than `self` by incrementing
    /// `self`'s time component and regenerating the random component.
    ///
    /// Guaranteed to be strictly larger than `self`, but not necessarily recent.
    pub fn bump(&self) -> Self {
        Self::from_parts(self.timestamp_millis().saturating_add(1), rand::random())
    }

    /// Creates a `TimeBasedId` that is guaranteed to be both recent and strictly larger
    /// than `other`.
    ///
    /// Use this method to create `TimeBasedId`s when it's important that the value
    /// ratchet upwards.
    pub fn after(other: &Self) -> Self {
        std::cmp::max(Self::now(), other.bump())
    }

    /// Returns the timestamp component: milliseconds since the ID epoch.
    pub fn timestamp_millis(&self) -> u64 {
        self.0 >> RANDOM_BITS
    }

    fn from_parts(millis: u64, random: u64) -> Self {
        let millis = millis.min(TIMESTAMP_MAX);
        Self((millis << RANDOM_BITS) | (random & RANDOM_MASK))
    }
}

impl fmt::Display for TimeBasedId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use objectstore_types::scope::{Scope, Scopes};

    use super::*;
    use crate::id::ObjectContext;

    /// A runner that retries up to three times.
    fn runner() -> OperationRunner {
        OperationRunner { retries: 3 }
    }

    fn error(kind: RegistryErrorKind) -> RegistryError {
        RegistryError::new(kind, "injected")
    }

    /// Returns an attempt closure that replays `script`, one result per call.
    fn scripted<T: Send + 'static>(
        script: &mut VecDeque<RegistryResult<T>>,
    ) -> impl FnMut() -> std::future::Ready<RegistryResult<T>> + '_ {
        || std::future::ready(script.pop_front().expect("attempted too many times"))
    }

    fn make_key() -> RegistryKey {
        RegistryKey::Object(ObjectId::random(ObjectContext {
            usecase: "testing".parse().unwrap(),
            scopes: Scopes::from_iter([Scope::create("testing", "value").unwrap()]),
        }))
    }

    fn deletion_marker(generation: u64, metageneration: u64) -> WriteEntry {
        Entry {
            expiry: None,
            version: Version {
                generation: TimeBasedId::from_u64(generation),
                metageneration: TimeBasedId::from_u64(metageneration),
            },
            payload: EntryPayload::DeletionMarker,
        }
    }

    fn landed_or_rejected(
        write: &WriteEntry,
    ) -> impl FnOnce(&MetaRead) -> RegistryResult<OperationResult> + '_ {
        |read| Ok(OperationResult::applied_if(write.landed(read)))
    }

    #[tokio::test]
    async fn run_retries_retryable_errors() {
        let mut script = VecDeque::from([
            Err(error(RegistryErrorKind::Unavailable)),
            Err(error(RegistryErrorKind::Ambiguous)),
            Ok(5),
        ]);
        let result = runner().run("test", scripted(&mut script)).await;
        assert_eq!(result.unwrap(), 5);
        assert!(script.is_empty());
    }

    #[tokio::test]
    async fn run_stops_on_failure() {
        let mut script = VecDeque::from([Err(error(RegistryErrorKind::Failure)), Ok(5)]);
        let result = runner().run("test", scripted(&mut script)).await;
        // Make sure we return the failed result
        assert_eq!(result.unwrap_err().kind(), RegistryErrorKind::Failure);
        // Make sure we didn't keep going after the failure
        assert_eq!(script.len(), 1);
    }

    #[tokio::test]
    async fn run_returns_last_error_after_retries() {
        let mut script: VecDeque<RegistryResult<()>> = VecDeque::from([
            Err(error(RegistryErrorKind::Ambiguous)),
            Err(error(RegistryErrorKind::Unavailable)),
            Err(error(RegistryErrorKind::Unavailable)),
            Err(error(RegistryErrorKind::Unavailable)),
            Err(error(RegistryErrorKind::Failure)),
        ]);
        let result = runner().run("test", scripted(&mut script)).await;
        // Make sure we return the last attempt's result
        assert_eq!(result.unwrap_err().kind(), RegistryErrorKind::Unavailable);
        // Make sure we stopped retrying after since the limit was hit
        assert_eq!(script.len(), 1);
    }

    #[tokio::test]
    async fn mutation_rejected_without_ambiguous_is_rejected() {
        let registry = InMemoryRegistry::new();
        let mut script = VecDeque::from([
            Err(error(RegistryErrorKind::Unavailable)),
            Ok(OperationResult::Rejected),
        ]);
        let result = runner()
            .run_mutation_safely(
                "test",
                &registry,
                &make_key(),
                scripted(&mut script),
                |_| panic!("resolve must not be called without an Ambiguous error"),
            )
            .await;
        assert!(
            matches!(result, Ok(OperationResult::Rejected)),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn mutation_applied_after_ambiguous_is_applied() {
        let registry = InMemoryRegistry::new();
        let mut script = VecDeque::from([
            Err(error(RegistryErrorKind::Ambiguous)),
            Ok(OperationResult::Applied),
        ]);
        let result = runner()
            .run_mutation_safely(
                "test",
                &registry,
                &make_key(),
                scripted(&mut script),
                |_| panic!("resolve must not be called for an applied operation"),
            )
            .await;
        assert!(matches!(result, Ok(OperationResult::Applied)), "{result:?}");
    }

    #[tokio::test]
    async fn mutation_rejected_after_ambiguous_resolves_landed_write() {
        let registry = InMemoryRegistry::new();
        let key = make_key();
        let write = deletion_marker(10, 11);
        // Our "ambiguous" attempt actually landed.
        let applied = registry
            .blind_compare_and_write(&key, &write)
            .await
            .unwrap();
        assert!(matches!(applied, OperationResult::Applied));

        let mut script = VecDeque::from([
            Err(error(RegistryErrorKind::Ambiguous)),
            Ok(OperationResult::Rejected),
        ]);
        let result = runner()
            .run_mutation_safely(
                "test",
                &registry,
                &key,
                scripted(&mut script),
                landed_or_rejected(&write),
            )
            .await;
        assert!(matches!(result, Ok(OperationResult::Applied)), "{result:?}");
    }

    #[tokio::test]
    async fn mutation_rejected_after_ambiguous_resolves_lost_race() {
        let registry = InMemoryRegistry::new();
        let key = make_key();
        let write = deletion_marker(10, 11);
        // Another writer's entry is in place instead of ours.
        let other = deletion_marker(20, 21);
        let applied = registry
            .blind_compare_and_write(&key, &other)
            .await
            .unwrap();
        assert!(matches!(applied, OperationResult::Applied));

        let mut script = VecDeque::from([
            Err(error(RegistryErrorKind::Ambiguous)),
            Ok(OperationResult::Rejected),
        ]);
        let result = runner()
            .run_mutation_safely(
                "test",
                &registry,
                &key,
                scripted(&mut script),
                landed_or_rejected(&write),
            )
            .await;
        assert!(
            matches!(result, Ok(OperationResult::Rejected)),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn mutation_runs_registry_operations() {
        let registry = InMemoryRegistry::new();
        let runner = runner();
        let key = make_key();
        let write = deletion_marker(10, 11);

        let observed = runner
            .run("get_entry", || registry.get_entry(&key))
            .await
            .unwrap();
        let result = runner
            .run_mutation_safely(
                "test",
                &registry,
                &key,
                || registry.compare_and_write(&key, &observed, &write),
                landed_or_rejected(&write),
            )
            .await;
        assert!(matches!(result, Ok(OperationResult::Applied)), "{result:?}");

        let read = runner
            .run("get_entry", || registry.get_entry(&key))
            .await
            .unwrap();
        assert!(write.landed(&read));
    }

    #[tokio::test]
    async fn mutation_unresolved_blind_write_fails() {
        let registry = InMemoryRegistry::new();
        let key = make_key();
        let write = deletion_marker(10, 11);
        // Another writer's entry is in place instead of ours.
        let other = deletion_marker(20, 21);
        let applied = registry
            .blind_compare_and_write(&key, &other)
            .await
            .unwrap();
        assert!(matches!(applied, OperationResult::Applied));

        let mut script = VecDeque::from([
            Err(error(RegistryErrorKind::Ambiguous)),
            Ok(OperationResult::Rejected),
        ]);
        let result = runner()
            .run_mutation_safely(
                "blind_compare_and_write",
                &registry,
                &key,
                scripted(&mut script),
                |read| {
                    write
                        .landed(read)
                        .then_some(OperationResult::Applied)
                        .ok_or_else(|| {
                            let msg = "ambiguous blind write outcome";
                            RegistryError::new(RegistryErrorKind::Failure, msg)
                        })
                },
            )
            .await;
        assert_eq!(result.unwrap_err().kind(), RegistryErrorKind::Failure);
    }

    /// Returns the captured metrics named `name`, with the timer's duration value stripped.
    fn captured(metrics: &[String], name: &str) -> Vec<String> {
        metrics
            .iter()
            .filter(|metric| metric.starts_with(&format!("{name}:")))
            .map(|metric| match metric.split_once('|') {
                Some((_, rest)) if name.ends_with(".latency") => format!("{name}|{rest}"),
                _ => metric.clone(),
            })
            .collect()
    }

    #[tokio::test]
    async fn runner_emits_metrics() {
        let registry = InMemoryRegistry::new();
        let key = make_key();
        let write = deletion_marker(10, 11);
        let metrics = objectstore_metrics::with_capturing_test_client_async(async {
            let mut script = VecDeque::from([
                Err(error(RegistryErrorKind::Ambiguous)),
                Ok(OperationResult::Rejected),
            ]);
            let result = runner()
                .run_mutation_safely(
                    "blind_compare_and_write",
                    &registry,
                    &key,
                    scripted(&mut script),
                    landed_or_rejected(&write),
                )
                .await;
            assert!(
                matches!(result, Ok(OperationResult::Rejected)),
                "{result:?}"
            );

            let mut script: VecDeque<RegistryResult<()>> =
                VecDeque::from([Err(error(RegistryErrorKind::Failure))]);
            let _ = runner().run("get_entry", scripted(&mut script)).await;
        })
        .await;

        assert_eq!(
            captured(&metrics, "registry.attempt.latency"),
            [
                "registry.attempt.latency|d|#action:blind_compare_and_write,result:ambiguous,success:false",
                "registry.attempt.latency|d|#action:blind_compare_and_write,result:ok,success:true",
                "registry.attempt.latency|d|#action:get_entry,result:ok,success:true",
                "registry.attempt.latency|d|#action:get_entry,result:failure,success:false",
            ]
        );
        assert_eq!(
            captured(&metrics, "registry.retries"),
            ["registry.retries:+1|c|#action:blind_compare_and_write,kind:ambiguous"]
        );
        assert_eq!(
            captured(&metrics, "registry.ambiguous_rejections"),
            ["registry.ambiguous_rejections:+1|c|#action:blind_compare_and_write,outcome:rejected"]
        );
        assert_eq!(
            captured(&metrics, "registry.failures"),
            ["registry.failures:+1|c|#action:get_entry,kind:failure"]
        );
    }

    #[test]
    fn landed_compares_generation_only() {
        let write = deletion_marker(10, 11);
        let read = |version| {
            RegistryRead::Exists(Entry {
                expiry: None,
                version,
                payload: EntryPayload::<()>::DeletionMarker,
            })
        };

        // A later update bumped `metageneration`; the write still landed.
        let bumped = deletion_marker(10, 12).version;
        assert!(write.landed(&read(ObservedVersion::V(bumped))));

        let overwritten = deletion_marker(20, 21).version;
        assert!(!write.landed(&read(ObservedVersion::V(overwritten))));
        assert!(!write.landed(&read(ObservedVersion::Legacy)));
        assert!(!write.landed(&RegistryRead::NotFound));
    }

    #[test]
    fn time_based_id_sign_bit() {
        let id = TimeBasedId::from_parts(u64::MAX, u64::MAX);
        assert_eq!(id.as_u64() >> 63, 0);

        let u = id.as_u64();
        let i: i64 = u.try_into().unwrap();
        assert_eq!(u, i as u64);

        assert_eq!(u, 0x7FFFFFFFFFFFFFFF);
        assert_eq!(i, (0x7FFFFFFFFFFFFFFFu64 as i64));
    }

    #[test]
    fn time_based_id_bump() {
        let id = TimeBasedId::from_parts(1000, RANDOM_MASK);
        let bumped = id.bump();
        assert!(bumped > id);
        assert_eq!(bumped.timestamp_millis(), 1001);
    }

    #[test]
    fn time_based_id_after() {
        // Do we choose `other.bump()` for IDs past `now()`?
        let future = TimeBasedId::from_parts(TimeBasedId::now().timestamp_millis() + 60_000, 0);
        let next = TimeBasedId::after(&future);
        assert!(next > future);
        assert_eq!(next.timestamp_millis(), future.timestamp_millis() + 1);

        // Do we choose `now()` when `other.bump()` is old?
        let old = TimeBasedId::from_parts(5, 0);
        let next = TimeBasedId::after(&old);
        // `other.bump()` has a millisecond component of 6. The epoch is 2026-01-01 so
        // `now()` will certainly be higher than 6.
        assert!(next.timestamp_millis() > 6);
    }
}
