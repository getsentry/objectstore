//! Shared trait definition and types for all backends.

use std::fmt;
use std::num::NonZeroU64;
use std::time::Duration;

use objectstore_types::metadata::{ExpirationPolicy, Metadata};
use objectstore_types::range::{ByteRange, ContentRange};
use objectstore_types::resumable::UploadProgress;
use objectstore_types::time::Timestamp;

use crate::error::{Error, ErrorKind, Result};
use crate::id::ObjectId;
use crate::resumable::{BackendToken, Session};
use crate::stream::{ClientStream, PayloadStream};

/// Backend response for put operations.
pub type PutResponse = ();
/// Backend response for get operations.
pub type GetResponse = Option<(Metadata, Option<ContentRange>, PayloadStream)>;
/// Backend response for metadata-only get operations.
pub type MetadataResponse = Option<Metadata>;
/// Backend response for delete operations.
pub type DeleteResponse = ();

/// The outcome of an expiry update.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetExpiryResponse {
    /// The deadline was extended or already satisfied the request.
    ///
    /// Contains the resolved requested deadline, not necessarily the stored deadline.
    Satisfied(Timestamp),
    /// The object or redirect was observed to be absent or expired.
    NotFound,
    /// The update could not be satisfied.
    ///
    /// The entry is non-expiring, lacks required creation metadata, or conflicts
    /// with the conditional update. A failed conditional write does not establish
    /// absence, even if a concurrent deletion caused it to fail.
    Rejected,
}

/// The requested minimum deadline for an expiry update.
///
/// [`ExpiryTarget::At`] is already resolved. [`ExpiryTarget::FromCreation`]
/// is resolved by the backend from the creation time read by the update
/// operation itself. Zero durations and resolved deadlines in the past remain
/// valid minimum-deadline requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpiryTarget {
    /// An absolute deadline.
    At(Timestamp),
    /// A deadline relative to the object's creation time.
    FromCreation(Duration),
}

impl ExpiryTarget {
    /// Resolves this target against an optional creation time.
    ///
    /// Returns `None` when a creation-relative target has no creation time.
    /// Creation-relative deadlines use the timestamp's existing rounding and
    /// clamp to its maximum value on overflow.
    pub fn resolve(self, time_created: Option<Timestamp>) -> Option<Timestamp> {
        match self {
            Self::At(deadline) => Some(deadline),
            Self::FromCreation(duration) => {
                time_created.map(|created| created.saturating_add(duration))
            }
        }
    }
}

/// An expiry target and optional limit on the remaining lifetime it requests.
///
/// The limit is measured from the operation's `access_time`, regardless of the target's
/// anchor. It does not change the policy kind or shorten existing deadlines.
/// Repeated updates can therefore keep an object alive indefinitely.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpiryUpdate {
    /// The requested minimum deadline.
    pub target: ExpiryTarget,
    /// Maximum remaining lifetime. `None` means no limit.
    pub max: Option<Duration>,
}

impl From<ExpiryTarget> for ExpiryUpdate {
    fn from(target: ExpiryTarget) -> Self {
        Self { target, max: None }
    }
}

impl ExpiryUpdate {
    /// Resolves and validates the requested deadline using the stored object metadata.
    ///
    /// Returns `None` if the creation-time anchor is required but unavailable.
    ///
    /// Returns [`ErrorKind::InvalidMetadata`] if the requested deadline exceeds
    /// `access_time + max`, even if the existing deadline already satisfies it.
    /// Timestamp addition rounds up to seconds and saturates at the supported maximum.
    pub fn resolve(
        self,
        time_created: Option<Timestamp>,
        access_time: Timestamp,
    ) -> Result<Option<Timestamp>> {
        let Some(deadline) = self.target.resolve(time_created) else {
            return Ok(None);
        };

        if let Some(max) = self.max
            && deadline > access_time.saturating_add(max)
        {
            return Err(Error::new(
                ErrorKind::InvalidMetadata,
                "requested expiry exceeds maximum remaining lifetime",
            ));
        }
        Ok(Some(deadline))
    }
}

/// Derives a TTL matching an extended deadline, leaving other policies unchanged.
///
/// Uses creation time when available, otherwise infers the original lifetime from
/// the previous deadline and TTL. The inferred creation time is not persisted.
/// Rounds to the coarsest whole day, hour, or minute within 1% of the duration,
/// falling back to whole seconds. The deadline itself must remain exact.
///
/// Returns corrupt-data errors for inconsistent creation times or duration overflow.
pub(crate) fn extended_expiration_policy(
    policy: ExpirationPolicy,
    time_created: Option<Timestamp>,
    old_expiry: Timestamp,
    new_expiry: Timestamp,
) -> Result<ExpirationPolicy> {
    let ExpirationPolicy::TimeToLive(ttl) = policy else {
        return Ok(policy);
    };

    let duration_opt = match time_created {
        Some(created) => new_expiry.checked_duration_since(created),
        None => new_expiry
            .checked_duration_since(old_expiry)
            .and_then(|extension| ttl.checked_add(extension)),
    };

    let duration = duration_opt
        .ok_or_else(|| Error::new(ErrorKind::CorruptData, "invalid TTL expiry metadata"))?;
    Ok(ExpirationPolicy::TimeToLive(round_duration(duration)))
}

/// Rounds a duration to the coarsest whole day, hour, or minute within 1%, otherwise seconds.
fn round_duration(duration: Duration) -> Duration {
    let mut seconds = duration.as_secs();

    // Match Timestamp's upward rounding for legacy fractional durations.
    if duration.subsec_nanos() != 0 {
        seconds = seconds.saturating_add(1);
    }

    for unit in [86_400, 3_600, 60] {
        let rounded = seconds.saturating_add(unit / 2) / unit * unit;
        if rounded.abs_diff(seconds) <= seconds / 100 {
            return Duration::from_secs(rounded);
        }
    }

    Duration::from_secs(seconds)
}

/// Trait implemented by all storage backends.
///
/// Object operations take `access_time`, the timestamp of the caller's operation.
/// Use it to decide whether an object or redirect has expired, so all steps of
/// an operation use the same time, including retries and calls to other backends.
/// An object is expired when its deadline is strictly earlier than `access_time`.
/// Writes preserve the creation time and deadline in the supplied metadata.
#[async_trait::async_trait]
pub trait Backend: fmt::Debug + Send + Sync + 'static {
    /// The backend name, used for diagnostics.
    fn name(&self) -> &'static str;

    /// Returns the upload granularity for sessions opened by this backend, in bytes.
    ///
    /// A value of zero means these uploads have no granularity. A positive value means that a
    /// non-final chunk can persist only a multiple of this value. Implementations must reject a
    /// non-empty, non-final chunk shorter than one unit with [`ErrorKind::ChunkTooSmall`].
    fn upload_granularity(&self) -> u64 {
        0
    }

    /// Stores an object at the given path with the given metadata.
    async fn put_object(
        &self,
        id: &ObjectId,
        metadata: &Metadata,
        stream: ClientStream,
        access_time: Timestamp,
    ) -> Result<PutResponse>;

    /// Retrieves (part of) an object at the given path, returning its metadata, a description of
    /// the part being returned, and the payload.
    async fn get_object(
        &self,
        id: &ObjectId,
        access_time: Timestamp,
        range: Option<ByteRange>,
    ) -> Result<GetResponse>;

    /// Retrieves only the metadata for an object, without the payload.
    async fn get_metadata(
        &self,
        id: &ObjectId,
        access_time: Timestamp,
    ) -> Result<MetadataResponse> {
        Ok(self
            .get_object(id, access_time, None)
            .await?
            .map(|(metadata, _range, _stream)| metadata))
    }

    /// Extends the deadline of an existing object with expiration policy.
    ///
    /// Actual extensions also update TTL durations to approximately match the time since
    /// creation. TTI durations, payload, and other metadata remain unchanged.
    ///
    /// Returns [`SetExpiryResponse::Satisfied`] when extended or already satisfied,
    /// [`SetExpiryResponse::NotFound`] when observed absent or expired, or
    /// [`SetExpiryResponse::Rejected`] when ineligible or conflicting.
    /// Limit violations return [`ErrorKind::InvalidMetadata`]; backend failures also
    /// return errors. Limits are checked before reporting an already-satisfied request.
    async fn set_expiry(
        &self,
        id: &ObjectId,
        target: ExpiryUpdate,
        access_time: Timestamp,
    ) -> Result<SetExpiryResponse>;

    /// Deletes the object at the given path.
    async fn delete_object(&self, id: &ObjectId, access_time: Timestamp) -> Result<DeleteResponse>;

    /// Waits for any outstanding background operations to complete before shutdown.
    ///
    /// The default implementation is a no-op. Backends that spawn background tasks
    /// (such as [`TieredStorage`](super::tiered::TieredStorage)) should override this
    /// to wait for those tasks to complete.
    async fn join(&self) {}

    /// Creates a resumable upload session for the object at `id`.
    ///
    /// Object metadata and its total length are declared upfront and cannot be mutated
    /// during the upload.
    ///
    /// The returned string is opaque backend-defined state. [`StorageService`](crate::StorageService)
    /// protects it before exposing the session token outside the service layer.
    ///
    /// Returns `Ok(None)` when this backend cannot store the described object resumably. Declining
    /// is a routine outcome rather than an error, and the default implementation declines.
    ///
    /// # Errors
    ///
    /// Returns an error only when the backend supports resumable uploads but failed to open the
    /// session.
    async fn create_upload_session(
        &self,
        id: &ObjectId,
        metadata: &Metadata,
        upload_length: NonZeroU64,
    ) -> Result<Option<BackendToken>> {
        let _ = (id, metadata, upload_length);
        Ok(None)
    }

    /// Writes a chunk of `content_length` bytes at `offset` into an open session.
    ///
    /// A backend may acknowledge fewer bytes than the chunk supplied, for example by persisting
    /// only an aligned prefix. Callers must continue from the authoritative offset in the returned
    /// [`UploadProgress`], or query [`Self::upload_offset`] after an ambiguous failure. A backend
    /// may or may not accept a replay starting before its persisted offset.
    ///
    /// [`UploadProgress::Complete`] means the upload is terminal and the object is available
    /// through this backend's normal read methods. A backend that composes another backend must
    /// finish its own publication work before returning that outcome.
    ///
    /// A `content_length` of zero is valid. It writes nothing and reports the offset the backend
    /// holds.
    ///
    /// Returns [`ErrorKind::UnknownUploadSession`] when `session` does not identify an open session,
    /// and [`ErrorKind::ChunkExceedsUploadLength`] when the chunk would exceed the total length
    /// declared when the session was created. Returns [`ErrorKind::ChunkTooSmall`] when a non-empty,
    /// non-final chunk is shorter than the upload granularity.
    async fn put_chunk(
        &self,
        session: &Session,
        offset: u64,
        content_length: u64,
        stream: ClientStream,
    ) -> Result<UploadProgress> {
        let _ = (session, offset, content_length, stream);
        Err(ErrorKind::Unsupported.into())
    }

    /// Reports how far the session has progressed.
    ///
    /// This can return [`UploadProgress::Complete`] repeatedly after the final chunk, including
    /// when its original response was lost. A composed backend may finish pending idempotent
    /// publication work before returning that terminal outcome.
    ///
    /// Returns [`ErrorKind::UnknownUploadSession`] when `session` does not identify a known session.
    async fn upload_offset(&self, session: &Session) -> Result<UploadProgress> {
        let _ = session;
        Err(ErrorKind::Unsupported.into())
    }

    /// Cancels an upload session, discarding whatever was uploaded.
    ///
    /// Returns [`ErrorKind::UnknownUploadSession`] when `session` does not identify an open session.
    async fn cancel_upload(&self, session: &Session) -> Result<()> {
        let _ = session;
        Err(ErrorKind::Unsupported.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extended_ttl_rounding() {
        let created = Timestamp::from_unix_secs(1_700_000_000).unwrap();
        let policy = ExpirationPolicy::TimeToLive(Duration::from_hours(1));
        for (seconds, rounded) in [
            (0, 0),
            (59, 59),
            (61, 61),
            (119, 120),
            (121, 120),
            (3598, 3600),
            (3602, 3600),
            (86_398, 86_400),
            (86_402, 86_400),
            (90 * 86_400 - 2, 90 * 86_400),
            (90 * 86_400 + 2, 90 * 86_400),
            (40_000, 39_600), // Exactly 1% rounds to hours.
            (40_001, 40_020), // Just outside 1% falls back to minutes.
        ] {
            assert_eq!(
                extended_expiration_policy(
                    policy,
                    Some(created),
                    created,
                    created + Duration::from_secs(seconds)
                )
                .unwrap(),
                ExpirationPolicy::TimeToLive(Duration::from_secs(rounded)),
                "{seconds} seconds",
            );
        }

        assert_eq!(
            round_duration(Duration::MAX),
            Duration::from_secs(u64::MAX - u64::MAX % 86_400),
        );
    }

    #[test]
    fn extended_ttl_without_creation_time() {
        // The inferred creation time may precede the epoch.
        let epoch = Timestamp::from_unix_secs(0).unwrap();
        let policy = ExpirationPolicy::TimeToLive(Duration::from_hours(1));
        let first_expiry = epoch + Duration::from_hours(1);
        let extended = extended_expiration_policy(policy, None, epoch, first_expiry).unwrap();
        assert_eq!(
            extended,
            ExpirationPolicy::TimeToLive(Duration::from_hours(2))
        );

        let next_expiry = first_expiry + Duration::from_hours(1);
        let extended_again =
            extended_expiration_policy(extended, None, first_expiry, next_expiry).unwrap();
        assert_eq!(
            extended_again,
            ExpirationPolicy::TimeToLive(Duration::from_hours(3))
        );
    }

    #[test]
    fn extended_ttl_fractional_duration() {
        let epoch = Timestamp::from_unix_secs(0).unwrap();
        assert_eq!(
            extended_expiration_policy(
                ExpirationPolicy::TimeToLive(Duration::from_millis(1500)),
                None,
                epoch,
                epoch + Duration::from_secs(1)
            )
            .unwrap(),
            ExpirationPolicy::TimeToLive(Duration::from_secs(3)),
        );
    }

    #[test]
    fn extended_ttl_invalid_creation_time() {
        let expiry = Timestamp::from_unix_secs(1_700_000_000).unwrap();
        let created = expiry + Duration::from_secs(1);
        let policy = ExpirationPolicy::TimeToLive(Duration::from_hours(1));
        assert_eq!(
            extended_expiration_policy(policy, Some(created), expiry, expiry)
                .unwrap_err()
                .kind(),
            ErrorKind::CorruptData
        );
    }

    #[test]
    fn extended_ttl_duration_overflow() {
        let epoch = Timestamp::from_unix_secs(0).unwrap();
        assert_eq!(
            extended_expiration_policy(
                ExpirationPolicy::TimeToLive(Duration::MAX),
                None,
                epoch,
                epoch + Duration::from_secs(1),
            )
            .unwrap_err()
            .kind(),
            ErrorKind::CorruptData
        );
    }

    #[test]
    fn extended_ttl_saturated_deadline() {
        let max = Timestamp::from_unix_secs(253_402_300_799).unwrap();
        assert_eq!(
            extended_expiration_policy(
                ExpirationPolicy::TimeToLive(Duration::from_hours(3)),
                Some(max - Duration::from_hours(1)),
                max - Duration::from_secs(1),
                max.saturating_add(Duration::from_hours(1))
            )
            .unwrap(),
            ExpirationPolicy::TimeToLive(Duration::from_hours(1))
        );
    }

    #[test]
    fn expiry_target_resolution() {
        let created = Timestamp::from_unix_secs(1_700_000_000).unwrap();
        assert_eq!(
            ExpiryTarget::FromCreation(Duration::ZERO).resolve(Some(created)),
            Some(created)
        );
        assert_eq!(ExpiryTarget::At(created).resolve(None), Some(created));
        assert_eq!(
            ExpiryTarget::FromCreation(Duration::ZERO).resolve(None),
            None
        );
        let max = Timestamp::from_unix_secs(253_402_300_799).unwrap();
        assert_eq!(
            ExpiryTarget::FromCreation(Duration::from_secs(1)).resolve(Some(max)),
            Some(max)
        );

        // The cap is measured from access time, not creation.
        let deadline = created + Duration::from_hours(3);
        let access_time = created + Duration::from_hours(1);
        for target in [
            ExpiryTarget::At(deadline),
            ExpiryTarget::FromCreation(Duration::from_hours(3)),
        ] {
            let update = ExpiryUpdate {
                target,
                max: Some(Duration::from_hours(1)),
            };
            assert_eq!(
                update
                    .resolve(Some(created), access_time)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidMetadata
            );
            assert_eq!(
                update
                    .resolve(Some(created), access_time + Duration::from_hours(1))
                    .unwrap(),
                Some(deadline)
            );
        }
    }
}
