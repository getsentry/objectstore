//! In-memory backend for tests.
//!
//! This provides a [`Backend`](crate::storage::backend::Backend) backed by a `HashMap`,
//! removing the need for filesystem tempdir management in unit tests. The
//! backend is [`Clone`] so tests can hold a handle for direct inspection while
//! the service owns a boxed copy.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use objectstore_types::time::Timestamp;

use bytes::{Bytes, BytesMut};
use objectstore_types::metadata::Metadata;

use crate::storage::backend::{ExpiryUpdate, SetExpiryResponse, extended_expiration_policy};

use crate::change_stream::{ChangeStream, NoopStream};
use crate::error::{ErrorKind, Result};
use crate::id::ObjectId;
use crate::resumable::{BackendToken, Session};
use crate::storage::high_volume::Tombstone;

mod backend;
mod high_volume;

/// An entry in the in-memory store.
#[derive(Clone, Debug)]
enum StoreEntry {
    Object(Metadata, Bytes),
    Tombstone(Tombstone),
}

impl StoreEntry {
    fn is_expired(&self, now: Timestamp) -> bool {
        match self {
            StoreEntry::Object(metadata, _) => metadata.is_expired(now),
            StoreEntry::Tombstone(tombstone) => tombstone.is_expired(now),
        }
    }

    /// Number of bytes an entry occupies (payload plus serialized metadata)
    pub(crate) fn stored_size(&self) -> usize {
        match self {
            StoreEntry::Object(metadata, payload) => json_len(metadata) + payload.len(),
            // A tombstone carries no payload: its bytes are the redirect target plus the
            // deadline stored alongside it.
            StoreEntry::Tombstone(tombstone) => {
                tombstone.target.as_storage_path().to_string().len()
                    + tombstone.time_expires.map_or(0, |d| json_len(&d))
            }
        }
    }
}

type Store = HashMap<ObjectId, StoreEntry>;

#[derive(Debug)]
struct ResumableUpload {
    metadata: Metadata,
    data: BytesMut,
}

// None marks a removed session for operations already waiting on its mutex.
type ResumableSession = Arc<tokio::sync::Mutex<Option<ResumableUpload>>>;
type ResumableStore = HashMap<(ObjectId, BackendToken), ResumableSession>;

/// In-memory [`Backend`](crate::storage::backend::Backend) backed by a `HashMap`.
///
/// Removes the need for filesystem tempdir management in unit tests. The
/// backend is [`Clone`] so tests can hold a handle for direct inspection while
/// the service owns a boxed copy.
#[derive(Debug, Clone)]
pub struct InMemoryBackend {
    name: &'static str,
    store: Arc<Mutex<Store>>,
    resumable_store: Arc<Mutex<ResumableStore>>,
    upload_markers: Arc<Mutex<HashMap<ObjectId, Timestamp>>>,
    change_stream: Arc<dyn ChangeStream>,
}

impl InMemoryBackend {
    /// Creates a new `InMemoryBackend` with the given diagnostic `name`.
    pub fn new(name: &'static str) -> Self {
        Self {
            name,
            store: Arc::new(Mutex::new(HashMap::new())),
            resumable_store: Arc::new(Mutex::new(HashMap::new())),
            upload_markers: Arc::new(Mutex::new(HashMap::new())),
            change_stream: Arc::new(NoopStream),
        }
    }

    fn upload_session(&self, session: &Session) -> Result<ResumableSession> {
        self.resumable_store
            .lock()
            .unwrap()
            .get(&(session.object_id.clone(), session.backend_token.clone()))
            // Clone the session handle so that the `resumable_store` mutex is released immediately.
            .cloned()
            .ok_or_else(|| ErrorKind::UnknownUploadSession.into())
    }

    /// Publishes this backend's changes to `change_stream`.
    pub fn with_change_stream(mut self, change_stream: Arc<dyn ChangeStream>) -> Self {
        self.change_stream = change_stream;
        self
    }

    /// Applies `extend` to `id`'s entry, calling [`ChangeStream::begin_update`] first.
    ///
    /// Like a conditional write, this is rejected if the entry changed in the meantime.
    async fn update_expiry(
        &self,
        id: &ObjectId,
        access_time: Timestamp,
        extend: impl Fn(&mut StoreEntry) -> Result<ExpiryOutcome> + Send + Sync,
    ) -> Result<SetExpiryResponse> {
        let try_extend = |store: &Store| -> Result<(ExpiryOutcome, Option<StoreEntry>)> {
            match store.get(id) {
                Some(entry) if !entry.is_expired(access_time) => {
                    let mut updated = entry.clone();
                    let outcome = extend(&mut updated)?;
                    Ok((outcome, Some(updated)))
                }
                _ => Ok((ExpiryOutcome::NotFound, None)),
            }
        };

        let (outcome, _) = try_extend(&self.store.lock().unwrap())?;
        let ExpiryOutcome::Extended(expire_at) = outcome else {
            return Ok(outcome.response());
        };
        self.change_stream.begin_update(id, Some(expire_at)).await?;

        {
            let mut store = self.store.lock().unwrap();
            match try_extend(&store)? {
                (ExpiryOutcome::Extended(t), Some(updated)) if t == expire_at => {
                    store.insert(id.clone(), updated);
                }
                _ => return Ok(SetExpiryResponse::Rejected),
            }
        }
        self.change_stream.commit_update(id, Some(expire_at)).await;
        Ok(outcome.response())
    }

    /// Returns the stored entry for `id`, for direct inspection in tests.
    pub fn get(&self, id: &ObjectId) -> Entry {
        match self.store.lock().unwrap().get(id).cloned() {
            None => Entry::NotFound,
            Some(StoreEntry::Tombstone(tombstone)) => Entry::Tombstone(tombstone),
            Some(StoreEntry::Object(metadata, bytes)) => Entry::Object(metadata, bytes),
        }
    }

    /// Returns `true` if the backend contains an entry for the given id.
    pub fn contains(&self, id: &ObjectId) -> bool {
        self.store.lock().unwrap().contains_key(id)
    }

    /// Returns `true` if the backend has no stored objects.
    pub fn is_empty(&self) -> bool {
        self.store.lock().unwrap().is_empty()
    }

    /// Removes an entry directly, bypassing the `Backend` trait.
    ///
    /// Useful for simulating partial failures (e.g. orphan tombstones).
    pub fn remove(&self, id: &ObjectId) {
        self.store.lock().unwrap().remove(id);
    }
}

/// Serialized length of `value`, or `0` if it cannot be serialized.
fn json_len<T: serde::Serialize>(value: &T) -> usize {
    serde_json::to_string(value).map_or(0, |json| json.len())
}

/// What [`extend_expiry`] did to an entry's deadline.
///
/// Callers need to tell a deadline that actually moved apart from one that already
/// covered the request, because only the former is a change worth reporting to the
/// [`ChangeStream`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExpiryOutcome {
    /// The entry is absent or expired.
    NotFound,
    /// The entry was not eligible or the target could not be resolved.
    Rejected,
    /// The stored deadline already covered `expire_at`. Nothing was written.
    AlreadySatisfied(Timestamp),
    /// The stored deadline moved out to `expire_at`.
    Extended(Timestamp),
}

impl ExpiryOutcome {
    /// Converts the internal mutation outcome to the backend response.
    fn response(self) -> SetExpiryResponse {
        match self {
            Self::NotFound => SetExpiryResponse::NotFound,
            Self::Rejected => SetExpiryResponse::Rejected,
            Self::AlreadySatisfied(deadline) | Self::Extended(deadline) => {
                SetExpiryResponse::Satisfied(deadline)
            }
        }
    }
}

/// Extends an object's deadline and TTL together, leaving metadata intact on error.
fn extend_object_expiry(
    metadata: &mut Metadata,
    target: ExpiryUpdate,
    access_time: Timestamp,
) -> Result<ExpiryOutcome> {
    let Some(original_expires) = metadata.time_expires else {
        return Ok(ExpiryOutcome::Rejected); // entry without a deadline
    };

    // Only write `updated_expires` back if `extended_expiration_policy` also succeeds
    let mut updated_expires = Some(original_expires);
    let outcome = extend_expiry(
        &mut updated_expires,
        target,
        metadata.time_created,
        access_time,
    )?;

    if let ExpiryOutcome::Extended(expire_at) = outcome {
        let updated_policy = extended_expiration_policy(
            metadata.expiration_policy,
            metadata.time_created,
            original_expires,
            expire_at,
        )?;

        metadata.time_expires = updated_expires;
        metadata.expiration_policy = updated_policy;
    }

    Ok(outcome)
}

/// Resolves `target` and extends an active expiry time where valid.
///
/// Eligibility is checked before target resolution.
fn extend_expiry(
    field: &mut Option<Timestamp>,
    target: ExpiryUpdate,
    time_created: Option<Timestamp>,
    access_time: Timestamp,
) -> Result<ExpiryOutcome> {
    let Some(time_expires) = *field else {
        return Ok(ExpiryOutcome::Rejected); // entries without a deadline cannot be extended
    };

    if time_expires < access_time {
        return Ok(ExpiryOutcome::NotFound); // already expired
    }

    let Some(expire_at) = target.resolve(time_created, access_time)? else {
        return Ok(ExpiryOutcome::Rejected);
    };
    if time_expires >= expire_at {
        Ok(ExpiryOutcome::AlreadySatisfied(expire_at))
    } else {
        *field = Some(expire_at);
        Ok(ExpiryOutcome::Extended(expire_at))
    }
}

/// Type returned by [`InMemoryBackend::get`] for direct inspection of stored entries.
#[derive(Clone, Debug)]
pub enum Entry {
    /// No entry exists at this key.
    NotFound,
    /// A real object with its metadata and payload bytes.
    Object(Metadata, Bytes),
    /// A redirect tombstone indicating the real object lives in the long-term backend.
    Tombstone(Tombstone),
}

impl Entry {
    /// Returns `true` if the entry is [`Entry::NotFound`].
    pub fn is_not_found(&self) -> bool {
        matches!(self, Entry::NotFound)
    }

    /// Returns `true` if the entry is [`Entry::Object`].
    pub fn is_object(&self) -> bool {
        matches!(self, Entry::Object(_, _))
    }

    /// Returns `true` if the entry is [`Entry::Tombstone`].
    pub fn is_tombstone(&self) -> bool {
        matches!(self, Entry::Tombstone(_))
    }

    /// Panics unless the entry is [`Entry::NotFound`].
    pub fn expect_not_found(&self) {
        match self {
            Entry::NotFound => (),
            _ => panic!("expected not found entry, got {self:?}"),
        }
    }

    /// Returns the metadata and payload bytes, panicking if the entry is not [`Entry::Object`].
    pub fn expect_object(&self) -> (Metadata, Bytes) {
        match self {
            Entry::Object(metadata, bytes) => (metadata.clone(), bytes.clone()),
            _ => panic!("expected object entry, got {self:?}"),
        }
    }

    /// Returns the tombstone, panicking if the entry is not [`Entry::Tombstone`].
    pub fn expect_tombstone(&self) -> Tombstone {
        match self {
            Entry::Tombstone(tombstone) => tombstone.clone(),
            _ => panic!("expected tombstone entry, got {self:?}"),
        }
    }
}

#[cfg(test)]
mod tests {

    use std::time::Duration;

    #[cfg(feature = "storage-cogs")]
    use objectstore_inventory_tracker::test_utils::DummyProducer;
    use objectstore_types::metadata::ExpirationPolicy;
    use objectstore_types::scope::{Scope, Scopes};

    use super::*;
    use crate::id::ObjectContext;
    use crate::storage::backend::ExpiryTarget;

    pub(super) fn make_id() -> ObjectId {
        ObjectId::random(ObjectContext {
            usecase: "testing".parse().unwrap(),
            scopes: Scopes::from_iter([Scope::create("testing", "value").unwrap()]),
        })
    }

    #[test]
    fn extend_object_expiry_preserves_metadata_on_error() {
        let access_time = Timestamp::from_unix_secs(1_700_000_000).unwrap();
        let original_expiry = access_time + Duration::from_hours(1);
        let requested = original_expiry + Duration::from_hours(1);
        for (time_created, ttl) in [
            (
                Some(requested + Duration::from_secs(1)),
                Duration::from_hours(1),
            ),
            (None, Duration::MAX),
        ] {
            let original = Metadata {
                expiration_policy: ExpirationPolicy::TimeToLive(ttl),
                time_created,
                time_expires: Some(original_expiry),
                ..Default::default()
            };
            let mut metadata = original.clone();
            for _ in 0..2 {
                assert_eq!(
                    extend_object_expiry(
                        &mut metadata,
                        ExpiryTarget::At(requested).into(),
                        access_time,
                    )
                    .unwrap_err()
                    .kind(),
                    ErrorKind::CorruptData
                );
                assert_eq!(metadata, original);
            }
        }
    }

    #[cfg(feature = "storage-cogs")]
    pub(super) fn backend_with_change_stream() -> (InMemoryBackend, DummyProducer) {
        use crate::change_stream::CostTrackerStreamConfig;

        let (streams, producer) = crate::change_stream::dummy_factory();
        let change_stream = streams.build(Some(&CostTrackerStreamConfig {
            shared_resource_id: "in_memory_objectstore".into(),
            sample_rate: 1.0,
        }));
        (
            InMemoryBackend::new("test").with_change_stream(change_stream),
            producer,
        )
    }
}
