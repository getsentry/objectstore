//! In-memory backend for tests.
//!
//! This provides a [`Backend`](super::common::Backend) backed by a `HashMap`,
//! removing the need for filesystem tempdir management in unit tests. The
//! backend is [`Clone`] so tests can hold a handle for direct inspection while
//! the service owns a boxed copy.
//!
//! It also provides [`InMemoryRegistry`], an in-memory
//! [`ObjectRegistry`] for tests.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};

use objectstore_types::range::ByteRange;
use objectstore_types::time::Timestamp;

use bytes::{Bytes, BytesMut};
use futures_util::TryStreamExt;
use objectstore_types::metadata::Metadata;

use crate::backend::common::registry::{
    self, EntryPayload, MetaRead, ObjectEntry, ObjectRead, ObjectRegistry, ObservedVersion,
    OperationResult, Patch, RegistryKey, RegistryRead, RegistryResult, TimeBasedId, Update,
    WriteEntry,
};
use crate::backend::common::{
    self, DeleteResponse, ExpiryUpdate, GetResponse, HighVolumeBackend, PutResponse,
    SetExpiryResponse, TieredGet, TieredMetadata, TieredUpdate, TieredWrite, Tombstone,
};
use crate::change_stream::{ChangeStream, NoopStream, UnversionedStream, WriteOnceStream};
use crate::error::{ErrorKind, Result};
use crate::id::ObjectId;
use crate::resumable::{BackendToken, Session, UploadProgress};
use crate::stream::ClientStream;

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

/// In-memory [`Backend`](super::common::Backend) backed by a `HashMap`.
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
    write_once_stream: WriteOnceStream,
    unversioned_stream: UnversionedStream,
}

impl InMemoryBackend {
    /// Creates a new `InMemoryBackend` with the given diagnostic `name`.
    pub fn new(name: &'static str) -> Self {
        Self {
            name,
            store: Arc::new(Mutex::new(HashMap::new())),
            resumable_store: Arc::new(Mutex::new(HashMap::new())),
            upload_markers: Arc::new(Mutex::new(HashMap::new())),
            write_once_stream: WriteOnceStream::new(Arc::new(NoopStream)),
            unversioned_stream: UnversionedStream::new(Arc::new(NoopStream)),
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
        self.write_once_stream = WriteOnceStream::new(change_stream.clone());
        self.unversioned_stream = UnversionedStream::new(change_stream);
        self
    }

    /// Applies `extend` to `id`'s entry, calling [`ChangeStream::begin_update`] first.
    ///
    /// Like a conditional write, this is rejected if the entry changed in the meantime.
    /// `caller` picks the stream the change is reported to.
    async fn update_expiry(
        &self,
        caller: Caller,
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
        match caller {
            Caller::Backend => {
                self.write_once_stream
                    .begin_update(id.as_storage_path(), Some(expire_at))
                    .await?
            }
            Caller::HighVolumeBackend => {
                self.unversioned_stream
                    .begin_update(id.as_storage_path(), Some(expire_at))
                    .await?
            }
        }

        {
            let mut store = self.store.lock().unwrap();
            match try_extend(&store)? {
                (ExpiryOutcome::Extended(t), Some(updated)) if t == expire_at => {
                    store.insert(id.clone(), updated);
                }
                _ => return Ok(SetExpiryResponse::Rejected),
            }
        }
        match caller {
            Caller::Backend => {
                self.write_once_stream
                    .commit_update(id.as_storage_path(), Some(expire_at))
                    .await
            }
            Caller::HighVolumeBackend => {
                self.unversioned_stream
                    .commit_update(id.as_storage_path(), Some(expire_at))
                    .await
            }
        }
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

#[async_trait::async_trait]
impl super::common::Backend for InMemoryBackend {
    fn name(&self) -> &'static str {
        self.name
    }

    async fn put_object(
        &self,
        id: &ObjectId,
        metadata: &Metadata,
        stream: ClientStream,
        _access_time: Timestamp,
    ) -> Result<PutResponse> {
        self.write_once_stream
            .begin_write(id.as_storage_path(), metadata.time_expires)
            .await?;
        let bytes: BytesMut = stream.try_collect().await?;
        let entry = StoreEntry::Object(metadata.clone(), bytes.freeze());
        let size = entry.stored_size();
        self.store.lock().unwrap().insert(id.clone(), entry);
        self.write_once_stream
            .commit_write(id.as_storage_path(), size as u64, metadata.time_expires)
            .await;
        Ok(())
    }

    async fn get_object(
        &self,
        id: &ObjectId,
        access_time: Timestamp,
        range: Option<ByteRange>,
    ) -> Result<GetResponse> {
        let entry = self.store.lock().unwrap().get(id).cloned();
        match entry {
            None => Ok(None),
            Some(entry) if entry.is_expired(access_time) => Ok(None),
            Some(StoreEntry::Tombstone(_)) => Err(ErrorKind::UnexpectedTombstone.into()),
            Some(StoreEntry::Object(mut metadata, bytes)) => {
                let total = bytes.len() as u64;
                metadata.size = Some(bytes.len());
                let (content_range, payload) = match range {
                    Some(range) => {
                        let content_range = range
                            .resolve(total)
                            .ok_or(ErrorKind::RangeNotSatisfiable { total })?;
                        let sliced =
                            bytes.slice(content_range.start as usize..=content_range.end as usize);
                        (Some(content_range), sliced)
                    }
                    None => (None, bytes),
                };
                Ok(Some((
                    metadata,
                    content_range,
                    crate::stream::single(payload),
                )))
            }
        }
    }

    async fn set_expiry(
        &self,
        id: &ObjectId,
        target: ExpiryUpdate,
        access_time: Timestamp,
    ) -> Result<SetExpiryResponse> {
        self.update_expiry(Caller::Backend, id, access_time, |entry| match entry {
            StoreEntry::Object(metadata, _) => extend_object_expiry(metadata, target, access_time),
            StoreEntry::Tombstone(_) => Ok(ExpiryOutcome::Rejected),
        })
        .await
    }

    async fn delete_object(
        &self,
        id: &ObjectId,
        _access_time: Timestamp,
    ) -> Result<DeleteResponse> {
        if self.store.lock().unwrap().remove(id).is_some() {
            self.write_once_stream
                .commit_delete(id.as_storage_path())
                .await;
        }
        Ok(())
    }

    async fn create_upload_session(
        &self,
        id: &ObjectId,
        metadata: &Metadata,
        _upload_length: NonZeroU64,
    ) -> Result<Option<BackendToken>> {
        self.write_once_stream
            .begin_write(id.as_storage_path(), metadata.time_expires)
            .await?;
        let token = uuid::Uuid::now_v7().to_string();
        let upload = ResumableUpload {
            metadata: metadata.clone(),
            data: BytesMut::new(),
        };
        self.resumable_store.lock().unwrap().insert(
            (id.clone(), token.clone()),
            Arc::new(tokio::sync::Mutex::new(Some(upload))),
        );
        Ok(Some(token))
    }

    async fn put_chunk(
        &self,
        session: &Session,
        offset: u64,
        content_length: u64,
        mut stream: ClientStream,
    ) -> Result<UploadProgress> {
        let upload_session = self.upload_session(session)?;
        let mut guard = upload_session.lock().await;
        let upload = guard.as_mut().ok_or(ErrorKind::UnknownUploadSession)?;
        offset
            .checked_add(content_length)
            .filter(|end| *end <= session.upload_length.get())
            .ok_or(ErrorKind::ChunkExceedsUploadLength {
                offset,
                content_length,
                upload_length: session.upload_length.get(),
            })?;
        if content_length != 0 && offset != upload.data.len() as u64 {
            return Err(ErrorKind::UploadOffsetMismatch {
                offset: upload.data.len() as u64,
            }
            .into());
        }

        let mut remaining = content_length;
        while remaining > 0 {
            let Some(chunk) = stream.try_next().await? else {
                break;
            };
            let count = remaining.min(chunk.len() as u64) as usize;
            upload.data.extend_from_slice(&chunk[..count]);
            remaining -= count as u64;
        }

        let offset = upload.data.len() as u64;
        if offset != session.upload_length.get() {
            return Ok(UploadProgress::Incomplete { offset });
        }

        let upload = guard.take().unwrap();
        let metadata = upload.metadata;
        let expires_at = metadata.time_expires;
        let entry = StoreEntry::Object(metadata, upload.data.freeze());
        let size = entry.stored_size();
        self.store
            .lock()
            .unwrap()
            .insert(session.object_id.clone(), entry);

        self.write_once_stream
            .commit_write(session.object_id.as_storage_path(), size as u64, expires_at)
            .await;
        self.resumable_store
            .lock()
            .unwrap()
            .remove(&(session.object_id.clone(), session.backend_token.clone()));

        Ok(UploadProgress::Complete)
    }

    async fn upload_offset(&self, session: &Session) -> Result<UploadProgress> {
        let upload_session = self.upload_session(session)?;
        let guard = upload_session.lock().await;
        let upload = guard.as_ref().ok_or(ErrorKind::UnknownUploadSession)?;
        Ok(UploadProgress::Incomplete {
            offset: upload.data.len() as u64,
        })
    }

    async fn cancel_upload(&self, session: &Session) -> Result<()> {
        let upload_session = self.upload_session(session)?;
        let mut guard = upload_session.lock().await;
        guard.take().ok_or(ErrorKind::UnknownUploadSession)?;
        self.resumable_store
            .lock()
            .unwrap()
            .remove(&(session.object_id.clone(), session.backend_token.clone()));
        Ok(())
    }

    async fn join(&self) {
        self.write_once_stream.flush().await;
    }
}

#[async_trait::async_trait]
impl HighVolumeBackend for InMemoryBackend {
    async fn create_upload_marker(
        &self,
        revision: &ObjectId,
        time_expires: Timestamp,
    ) -> Result<()> {
        self.unversioned_stream
            .begin_write(revision.as_upload_path(), Some(time_expires))
            .await?;
        self.upload_markers
            .lock()
            .unwrap()
            .insert(revision.clone(), time_expires);
        self.unversioned_stream
            .commit_write(revision.as_upload_path(), 1, Some(time_expires))
            .await;
        Ok(())
    }

    async fn has_upload_marker(&self, revision: &ObjectId, access_time: Timestamp) -> Result<bool> {
        Ok(self
            .upload_markers
            .lock()
            .unwrap()
            .get(revision)
            .is_some_and(|expiry| *expiry >= access_time))
    }

    async fn delete_upload_marker(
        &self,
        revision: &ObjectId,
        access_time: Timestamp,
    ) -> Result<bool> {
        let deleted = self
            .upload_markers
            .lock()
            .unwrap()
            .remove(revision)
            .is_some_and(|expiry| expiry >= access_time);
        if deleted {
            self.unversioned_stream
                .commit_delete(revision.as_upload_path())
                .await;
        }
        Ok(deleted)
    }

    async fn put_non_tombstone(
        &self,
        id: &ObjectId,
        metadata: &Metadata,
        payload: Bytes,
        access_time: Timestamp,
    ) -> Result<Option<Tombstone>> {
        self.unversioned_stream
            .begin_write(id.as_storage_path(), metadata.time_expires)
            .await?;
        let (size, expires_at) = {
            let mut store = self.store.lock().unwrap();
            if let Some(StoreEntry::Tombstone(tombstone)) = store.get(id)
                && !tombstone.is_expired(access_time)
            {
                return Ok(Some(tombstone.clone()));
            }

            let mut metadata = metadata.clone();
            metadata.size = Some(payload.len());
            let expires_at = metadata.time_expires;
            let entry = StoreEntry::Object(metadata, payload);
            let size = entry.stored_size();
            store.insert(id.clone(), entry);
            (size, expires_at)
        };

        self.unversioned_stream
            .commit_write(id.as_storage_path(), size as u64, expires_at)
            .await;
        Ok(None)
    }

    async fn get_tiered_object(
        &self,
        id: &ObjectId,
        access_time: Timestamp,
        range: Option<ByteRange>,
    ) -> Result<TieredGet> {
        let entry = self.store.lock().unwrap().get(id).cloned();
        Ok(match entry {
            None => TieredGet::NotFound,
            Some(entry) if entry.is_expired(access_time) => TieredGet::NotFound,
            Some(StoreEntry::Tombstone(tombstone)) => TieredGet::Tombstone(tombstone),
            Some(StoreEntry::Object(mut metadata, bytes)) => {
                let total = bytes.len() as u64;
                metadata.size = Some(bytes.len());
                let (content_range, payload) = match range {
                    Some(range) => {
                        let content_range = range
                            .resolve(total)
                            .ok_or(ErrorKind::RangeNotSatisfiable { total })?;
                        let sliced =
                            bytes.slice(content_range.start as usize..=content_range.end as usize);
                        (Some(content_range), sliced)
                    }
                    None => (None, bytes),
                };
                TieredGet::Object(metadata, content_range, crate::stream::single(payload))
            }
        })
    }

    async fn get_tiered_metadata(
        &self,
        id: &ObjectId,
        access_time: Timestamp,
    ) -> Result<TieredMetadata> {
        let entry = self.store.lock().unwrap().get(id).cloned();
        Ok(match entry {
            None => TieredMetadata::NotFound,
            Some(entry) if entry.is_expired(access_time) => TieredMetadata::NotFound,
            Some(StoreEntry::Tombstone(tombstone)) => TieredMetadata::Tombstone(tombstone),
            Some(StoreEntry::Object(metadata, _bytes)) => TieredMetadata::Object(metadata),
        })
    }

    async fn delete_non_tombstone(
        &self,
        id: &ObjectId,
        access_time: Timestamp,
    ) -> Result<Option<Tombstone>> {
        let removed = {
            let mut store = self.store.lock().unwrap();
            if let Some(StoreEntry::Tombstone(tombstone)) = store.get(id).cloned()
                && !tombstone.is_expired(access_time)
            {
                return Ok(Some(tombstone));
            }

            store.remove(id).is_some()
        };

        if removed {
            self.unversioned_stream
                .commit_delete(id.as_storage_path())
                .await;
        }
        Ok(None)
    }

    async fn compare_and_update(
        &self,
        id: &ObjectId,
        current: Option<&ObjectId>,
        update: TieredUpdate,
        access_time: Timestamp,
    ) -> Result<SetExpiryResponse> {
        let TieredUpdate::SetExpiry(expiry_target) = update;
        self.update_expiry(Caller::HighVolumeBackend, id, access_time, |entry| {
            match (entry, current) {
                (StoreEntry::Object(metadata, _), None) => {
                    extend_object_expiry(metadata, expiry_target, access_time)
                }
                (StoreEntry::Tombstone(t), Some(target)) if t.target == *target => {
                    extend_expiry(&mut t.time_expires, expiry_target, None, access_time)
                }
                _ => Ok(ExpiryOutcome::Rejected),
            }
        })
        .await
    }

    async fn compare_and_write(
        &self,
        id: &ObjectId,
        current: Option<&ObjectId>,
        write: TieredWrite,
        access_time: Timestamp,
    ) -> Result<bool> {
        match &write {
            TieredWrite::Tombstone(tombstone) => {
                self.unversioned_stream
                    .begin_write(id.as_storage_path(), tombstone.time_expires)
                    .await?;
            }
            TieredWrite::Object(metadata, _) => {
                self.unversioned_stream
                    .begin_write(id.as_storage_path(), metadata.time_expires)
                    .await?;
            }
            TieredWrite::Delete => {}
        }

        let mut written = None;
        let mut deleted = false;
        let matches = {
            let mut store = self.store.lock().unwrap();

            let actual = store.get(id);
            let matches_current = matches_redirect(actual, current, access_time);
            let matches_next = matches_redirect(actual, write.target(), access_time);

            if matches_current {
                match write {
                    TieredWrite::Tombstone(tombstone) => {
                        let expires_at = tombstone.time_expires;
                        let entry = StoreEntry::Tombstone(tombstone);
                        written = Some((entry.stored_size(), expires_at));
                        store.insert(id.clone(), entry);
                    }
                    TieredWrite::Object(metadata, payload) => {
                        let expires_at = metadata.time_expires;
                        let entry = StoreEntry::Object(metadata, payload);
                        written = Some((entry.stored_size(), expires_at));
                        store.insert(id.clone(), entry);
                    }
                    TieredWrite::Delete => deleted = store.remove(id).is_some(),
                }
            }

            matches_current || matches_next
        };

        if let Some((size, expires_at)) = written {
            self.unversioned_stream
                .commit_write(id.as_storage_path(), size as u64, expires_at)
                .await;
        }
        if deleted {
            self.unversioned_stream
                .commit_delete(id.as_storage_path())
                .await;
        }

        Ok(matches)
    }
}

/// Serialized length of `value`, or `0` if it cannot be serialized.
fn json_len<T: serde::Serialize>(value: &T) -> usize {
    serde_json::to_string(value).map_or(0, |json| json.len())
}

/// Returns `true` if `entry` matches the expected tombstone redirect state.
///
/// - `expected = None`: matches any non-tombstone (absent or inline object).
/// - `expected = Some(target)`: matches a tombstone whose redirect target equals `target`.
fn matches_redirect(
    entry: Option<&StoreEntry>,
    expected: Option<&ObjectId>,
    now: Timestamp,
) -> bool {
    match entry {
        None | Some(StoreEntry::Object(..)) => expected.is_none(),
        Some(StoreEntry::Tombstone(tombstone)) => match expected {
            None => tombstone.is_expired(now),
            Some(target) => tombstone.target == *target && !tombstone.is_expired(now),
        },
    }
}

/// The trait whose method is calling a helper shared between them.
///
/// Decides which stream the helper reports to, since each trait's keys are ordered
/// differently.
#[derive(Clone, Copy, Debug)]
enum Caller {
    /// A [`HighVolumeBackend`] method. Reports to the [`UnversionedStream`].
    HighVolumeBackend,
    /// A [`Backend`](super::common::Backend) method. Reports to the [`WriteOnceStream`].
    Backend,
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
        let updated_policy = common::extended_expiration_policy(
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

type StoredEntry = registry::Entry<ObservedVersion, Bytes>;

/// In-memory [`ObjectRegistry`] backed by a `HashMap`.
///
/// Clones share the same store, so tests can keep a handle while the service owns a boxed
/// copy.
///
/// # Change stream
///
/// Writes report `begin_write` before the write and `commit_write` after the write. Note
/// that [`EntryPayload::DeletionMarker`] and [`EntryPayload::UploadSessionConsumptionMarker`]
/// entries take up space and need to be garbage collected so, while they logically
/// represent deletions, they don't call `commit_delete`.
///
/// Updates report `begin_update` before the update and `commit_update` afterwards.
///
/// A rejected operation reports only its `begin_*` record. Upload session entries are
/// reported in the uploads namespace, so they never collide with the object they build.
#[derive(Clone, Debug)]
pub struct InMemoryRegistry {
    /// The entries stored in this registry.
    ///
    /// Stored entries are [`StoredEntry`] instances which have [`ObservedVersion`] as
    /// their version rather than [`Version`](registry::Version). This way, tests
    /// may inject legacy rows to exercise backcompat scenarios. Also, it is more
    /// convenient when implementing
    /// [`ObjectRegistry::get_entry`] which expects to return an `ObservedVersion`.
    pub(crate) entries: Arc<Mutex<HashMap<RegistryKey, StoredEntry>>>,
    change_stream: Arc<dyn ChangeStream>,
}

impl Default for InMemoryRegistry {
    fn default() -> Self {
        Self {
            entries: Default::default(),
            change_stream: Arc::new(NoopStream),
        }
    }
}

impl InMemoryRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Publishes this registry's changes to `change_stream`.
    pub fn with_change_stream(mut self, change_stream: Arc<dyn ChangeStream>) -> Self {
        self.change_stream = change_stream;
        self
    }

    /// Read an entry from the store. The `inline` argument allows [`Self::get_entry`] and
    /// [`Self::get_entry_with_payload`] to omit or include inlined payload data.
    fn read<P>(&self, key: &RegistryKey, inline: impl FnOnce(&Bytes) -> P) -> RegistryRead<P> {
        let entries = self.entries.lock().unwrap();
        let Some(entry) = entries.get(key) else {
            return RegistryRead::NotFound;
        };
        RegistryRead::Exists(registry::Entry {
            expiry: entry.expiry,
            version: entry.version,
            payload: map_payload(&entry.payload, inline),
        })
    }

    /// Reports the `begin_*` record for `write`, failing the operation if that fails.
    async fn begin_write(&self, key: &RegistryKey, write: &WriteEntry) -> RegistryResult<()> {
        let order = RecordOrder::Versioned(write.version);
        Ok(self
            .change_stream
            .begin_write(key.as_storage_path(), order, write.expiry)
            .await?)
    }

    /// Reports the `commit_*` record for an applied `write`.
    async fn commit_write(&self, key: &RegistryKey, write: &WriteEntry) {
        let order = RecordOrder::Versioned(write.version);
        let size = stored_size(&stored_entry(write).payload) as u64;
        self.change_stream
            .commit_write(key.as_storage_path(), order, size, write.expiry)
            .await;
    }

    /// Inserts `write` under `key` if `applies` accepts the currently stored entry.
    fn insert_if(
        &self,
        key: &RegistryKey,
        write: &WriteEntry,
        applies: impl FnOnce(Option<&StoredEntry>) -> bool,
    ) -> bool {
        let mut entries = self.entries.lock().unwrap();
        let applies = applies(entries.get(key));
        if applies {
            entries.insert(key.clone(), stored_entry(write));
        }
        applies
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[async_trait::async_trait]
impl registry::TestRegistry for InMemoryRegistry {
    async fn insert_legacy(
        &self,
        key: &RegistryKey,
        expiry: Option<registry::ExpirationTime>,
        payload: EntryPayload<Bytes>,
    ) {
        let entry = registry::Entry {
            expiry,
            version: ObservedVersion::Legacy,
            payload: stored_payload(payload, expiry),
        };
        self.entries.lock().unwrap().insert(key.clone(), entry);
    }
}

#[async_trait::async_trait]
impl ObjectRegistry for InMemoryRegistry {
    async fn get_entry(&self, key: &RegistryKey) -> RegistryResult<MetaRead> {
        Ok(self.read(key, |_| ()))
    }

    async fn get_entry_with_payload(&self, key: &RegistryKey) -> RegistryResult<ObjectRead> {
        Ok(self.read(key, Bytes::clone))
    }

    async fn compare_and_write(
        &self,
        key: &RegistryKey,
        observed: &MetaRead,
        write: &WriteEntry,
    ) -> RegistryResult<OperationResult> {
        let observed_generation = match observed {
            RegistryRead::Exists(registry::Entry {
                version: ObservedVersion::V(version),
                ..
            }) => version.generation,
            _ => TimeBasedId::ZERO,
        };

        self.begin_write(key, write).await?;
        let applied = self.insert_if(key, write, |stored| match stored.map(|e| &e.version) {
            // Accept the write if the row is absent or missing CAS fields
            None | Some(ObservedVersion::Legacy) => true,
            // Otherwise, accept the write if the stored metageneration matches ours (we
            // are a retry) or the stored generation matches our observed generation.
            Some(ObservedVersion::V(stored)) => {
                stored.metageneration == write.version.metageneration
                    || stored.generation == observed_generation
            }
        });
        if applied {
            self.commit_write(key, write).await;
        }
        Ok(OperationResult::applied_if(applied))
    }

    async fn compare_and_update(
        &self,
        key: &RegistryKey,
        observed: &ObjectEntry,
        update: &Update,
    ) -> RegistryResult<OperationResult> {
        let observed_metageneration = match &observed.version {
            ObservedVersion::Legacy => TimeBasedId::ZERO,
            ObservedVersion::V(version) => version.metageneration,
        };
        let Patch::SetExpiry {
            expiry,
            expiration_policy,
        } = update.patch;
        let order = RecordOrder::Versioned(update.version);

        self.change_stream
            .begin_update(key.as_storage_path(), order, Some(expiry))
            .await?;

        let applied = {
            let mut entries = self.entries.lock().unwrap();
            let Some(stored) = entries.get_mut(key) else {
                return Ok(OperationResult::Rejected);
            };
            let applies = match &stored.version {
                // Apply the update if the stored version is missing CAS fields
                ObservedVersion::Legacy => true,
                // Otherwise, apply the update if the stored metageneration matches our
                // observed metageneration or if it matches ours (we are a retry).
                ObservedVersion::V(version) => {
                    version.metageneration == observed_metageneration
                        || version.metageneration == update.version.metageneration
                }
            };
            if applies {
                stored.expiry = Some(expiry);
                stored.version = ObservedVersion::V(update.version);
                if let EntryPayload::Inline(metadata, _) = &mut stored.payload {
                    metadata.time_expires = Some(expiry);
                    if let Some(policy) = expiration_policy {
                        metadata.expiration_policy = policy;
                    }
                }
            }
            applies
        };

        if applied {
            self.change_stream
                .commit_update(key.as_storage_path(), order, Some(expiry))
                .await;
        }
        Ok(OperationResult::applied_if(applied))
    }

    async fn blind_compare_and_write(
        &self,
        key: &RegistryKey,
        write: &WriteEntry,
    ) -> RegistryResult<OperationResult> {
        self.begin_write(key, write).await?;
        let applied = self.insert_if(key, write, |stored| {
            // Auto-apply the write if the entry is empty. No conflict.
            let Some(stored) = stored else {
                return true;
            };
            match &stored.version {
                // Apply the write if the stored metageneration matches ours (we are a
                // retry). This takes precedence over the redirect check below: a matching
                // redirect is one this write already stored.
                ObservedVersion::V(version)
                    if version.metageneration == write.version.metageneration =>
                {
                    true
                }
                // Reject the write if the entry is a redirect, because otherwise we would
                // leave the redirect target orphaned.
                _ if matches!(stored.payload, EntryPayload::Redirect(_)) => false,
                // Apply the write if the stored entry is missing its CAS fields.
                ObservedVersion::Legacy => true,
                // Apply the write if the stored `generation` is _strictly less than_
                // ours. We are replacing an older non-tombstone.
                ObservedVersion::V(version) => version.generation < write.version.generation,
            }
        });
        if applied {
            self.commit_write(key, write).await;
        }
        Ok(OperationResult::applied_if(applied))
    }

    async fn join(&self) {
        flush_change_stream(&self.change_stream).await;
    }
}

/// Approximates the bytes `payload` occupies, for change stream records.
///
/// Mirrors [`InMemoryBackend`]: JSON metadata
/// plus inline bytes, or the length of a redirect's target path.
fn stored_size(payload: &EntryPayload<Bytes>) -> usize {
    match payload {
        EntryPayload::Inline(metadata, payload) => json_len(metadata) + payload.len(),
        EntryPayload::Redirect(target) => target.as_storage_path().to_string().len(),
        EntryPayload::DeletionMarker
        | EntryPayload::UploadSessionMarker
        | EntryPayload::UploadSessionConsumptionMarker(_) => 0,
    }
}

fn stored_entry(write: &WriteEntry) -> StoredEntry {
    registry::Entry {
        expiry: write.expiry,
        version: ObservedVersion::V(write.version),
        payload: stored_payload(map_payload(&write.payload, Bytes::clone), write.expiry),
    }
}

/// Returns `payload` as stored under `expiry`.
///
/// Inline metadata takes the entry's expiry as `time_expires` and the inline payload's
/// length as `size`, as described on [`EntryPayload::Inline`].
fn stored_payload(
    mut payload: EntryPayload<Bytes>,
    expiry: Option<registry::ExpirationTime>,
) -> EntryPayload<Bytes> {
    if let EntryPayload::Inline(metadata, bytes) = &mut payload {
        metadata.time_expires = expiry;
        metadata.size = Some(bytes.len());
    }
    payload
}

fn map_payload<P, Q>(payload: &EntryPayload<P>, inline: impl FnOnce(&P) -> Q) -> EntryPayload<Q> {
    match payload {
        EntryPayload::Inline(metadata, payload) => {
            EntryPayload::Inline(metadata.clone(), inline(payload))
        }
        EntryPayload::Redirect(target) => EntryPayload::Redirect(target.clone()),
        EntryPayload::DeletionMarker => EntryPayload::DeletionMarker,
        EntryPayload::UploadSessionMarker => EntryPayload::UploadSessionMarker,
        EntryPayload::UploadSessionConsumptionMarker(by) => {
            EntryPayload::UploadSessionConsumptionMarker(*by)
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;
    use std::time::Duration;

    #[cfg(feature = "storage-cogs")]
    use objectstore_inventory_tracker::{OpType, test_utils::DummyProducer};
    use objectstore_types::metadata::ExpirationPolicy;
    use objectstore_types::scope::{Scope, Scopes};

    use super::*;
    use crate::backend::common::{Backend, ExpiryTarget};
    use crate::id::ObjectContext;
    use crate::stream;

    fn make_id() -> ObjectId {
        ObjectId::random(ObjectContext {
            usecase: "testing".parse().unwrap(),
            scopes: Scopes::from_iter([Scope::create("testing", "value").unwrap()]),
        })
    }

    async fn create_session(backend: &InMemoryBackend, id: &ObjectId, length: u64) -> Session {
        let backend_token = backend
            .create_upload_session(id, &Metadata::default(), NonZeroU64::new(length).unwrap())
            .await
            .unwrap()
            .unwrap();
        Session {
            object_id: id.clone(),
            upload_length: NonZeroU64::new(length).unwrap(),
            backend_token,
        }
    }

    #[tokio::test]
    async fn resumable_upload() {
        let backend = InMemoryBackend::new("test");
        let id = make_id();
        let metadata = Metadata {
            custom: [("preserved".into(), "yes".into())].into(),
            ..Default::default()
        };

        // Upload an object and create a session for the same key.
        backend
            .put_object(
                &id,
                &Metadata::default(),
                stream::single("old"),
                Timestamp::now(),
            )
            .await
            .unwrap();
        let upload_length = NonZeroU64::new(3).unwrap();
        let token = backend
            .create_upload_session(&id, &metadata, upload_length)
            .await
            .unwrap()
            .unwrap();
        let token = Session {
            object_id: id.clone(),
            upload_length,
            backend_token: token,
        };
        assert_eq!(
            backend.upload_offset(&token).await.unwrap(),
            UploadProgress::Incomplete { offset: 0 }
        );

        // Upload a prefix. The session advances, and the old object remains visible.
        assert_eq!(
            backend
                .put_chunk(&token, 0, 1, stream::single("a"))
                .await
                .unwrap(),
            UploadProgress::Incomplete { offset: 1 }
        );
        assert_eq!(backend.get(&id).expect_object().1, "old");
        assert_eq!(
            backend
                .put_chunk(&token, 0, 0, stream::single(""))
                .await
                .unwrap(),
            UploadProgress::Incomplete { offset: 1 }
        );
        let error = backend
            .put_chunk(&token, 0, 1, stream::single("a"))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UploadOffsetMismatch { offset: 1 });

        // Upload the suffix. Publication replaces the object and deletes the session.
        assert_eq!(
            backend
                .put_chunk(&token, 1, 2, stream::single("bc"))
                .await
                .unwrap(),
            UploadProgress::Complete
        );
        let (actual, bytes) = backend.get(&id).expect_object();
        assert_eq!(bytes, "abc");
        assert_eq!(actual.custom, metadata.custom);
        assert_eq!(actual.size, metadata.size);
        assert_eq!(
            backend.upload_offset(&token).await.unwrap_err().kind(),
            ErrorKind::UnknownUploadSession
        );
    }

    #[tokio::test]
    async fn resumable_cancel_and_invalid_sessions() {
        let backend = InMemoryBackend::new("test");
        let id = make_id();
        let token = create_session(&backend, &id, 3).await;

        // The backend rejects a chunk whose declared range exceeds the session length.
        let error = backend
            .put_chunk(&token, 3, 1, stream::single("x"))
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            ErrorKind::ChunkExceedsUploadLength {
                offset: 3,
                content_length: 1,
                upload_length: 3
            }
        );

        // Cancellation discards partial progress and makes the token unknown to the backend.
        backend
            .put_chunk(&token, 0, 1, stream::single("a"))
            .await
            .unwrap();
        backend.cancel_upload(&token).await.unwrap();
        assert!(!backend.contains(&id));
        assert_eq!(
            backend.upload_offset(&token).await.unwrap_err().kind(),
            ErrorKind::UnknownUploadSession
        );
    }

    #[tokio::test]
    async fn failed_resumable_chunk_preserves_partial_progress() {
        let backend = InMemoryBackend::new("test");
        let id = make_id();
        let token = create_session(&backend, &id, 4).await;

        // Persist a prefix, then disconnect after writing one byte of the next chunk.
        backend
            .put_chunk(&token, 0, 2, stream::single("ab"))
            .await
            .unwrap();
        let body = futures_util::stream::iter([
            Ok(Bytes::from_static(b"c")),
            Err(stream::ClientError::new(std::io::Error::other(
                "interrupted",
            ))),
        ])
        .boxed();
        assert_eq!(
            backend
                .put_chunk(&token, 2, 2, body)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::ClientStream
        );

        // Resume from the partial byte and verify the complete object.
        assert_eq!(
            backend.upload_offset(&token).await.unwrap(),
            UploadProgress::Incomplete { offset: 3 }
        );
        assert_eq!(
            backend
                .put_chunk(&token, 3, 1, stream::single("d"))
                .await
                .unwrap(),
            UploadProgress::Complete
        );
        assert_eq!(backend.get(&id).expect_object().1, "abcd");
    }

    #[tokio::test]
    async fn resumable_serializes_session_operations() {
        let backend = InMemoryBackend::new("test");
        let id = make_id();
        let token = create_session(&backend, &id, 1).await;
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let body = futures_util::stream::once(async { Ok(receiver.await.unwrap()) }).boxed();

        // An offset query waits while a chunk holds the session lock.
        let request = backend.put_chunk(&token, 0, 1, body);
        tokio::pin!(request);
        assert!(futures_util::poll!(&mut request).is_pending());
        let query = backend.upload_offset(&token);
        tokio::pin!(query);
        assert!(futures_util::poll!(&mut query).is_pending());

        // Completion wakes the query, which observes that the session is now missing.
        sender.send(Bytes::from_static(b"x")).unwrap();
        assert_eq!(request.await.unwrap(), UploadProgress::Complete);
        assert_eq!(
            query.await.unwrap_err().kind(),
            ErrorKind::UnknownUploadSession
        );
        assert_eq!(backend.get(&id).expect_object().1, "x");
    }

    #[cfg(feature = "storage-cogs")]
    #[tokio::test]
    async fn resumable_emits_only_publication() {
        let (backend, producer) = backend_with_change_stream();
        let id = make_id();
        let token = create_session(&backend, &id, 2).await;

        // Partial session state is not reported as a stored object.
        backend
            .put_chunk(&token, 0, 1, stream::single("a"))
            .await
            .unwrap();
        assert!(producer.records().is_empty());

        // Completion emits exactly one write for the published object.
        backend
            .put_chunk(&token, 1, 1, stream::single("b"))
            .await
            .unwrap();
        let records = producer.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].op_type, OpType::Write);
    }

    #[tokio::test]
    async fn set_expiry() {
        let access_time = Timestamp::from_unix_secs(1_700_000_000).unwrap();
        for policy in [
            ExpirationPolicy::TimeToLive(Duration::from_hours(1)),
            ExpirationPolicy::TimeToIdle(Duration::from_hours(1)),
        ] {
            let original_expiry = access_time + Duration::from_hours(1);
            let requested = original_expiry + Duration::from_hours(1) + Duration::from_nanos(999);
            for target in [
                ExpiryTarget::At(requested),
                ExpiryTarget::FromCreation(Duration::from_hours(2) + Duration::from_nanos(999)),
            ] {
                let backend = InMemoryBackend::new("test");
                let id = make_id();
                let metadata = Metadata {
                    expiration_policy: policy,
                    time_created: Some(access_time),
                    time_expires: Some(original_expiry),
                    custom: [("preserved".into(), "yes".into())].into(),
                    ..Default::default()
                };
                backend
                    .put_object(&id, &metadata, stream::single("payload"), access_time)
                    .await
                    .unwrap();

                let restricted = ExpiryUpdate {
                    max: Some(Duration::ZERO),
                    target,
                };
                assert_eq!(
                    backend
                        .set_expiry(&id, restricted, access_time)
                        .await
                        .unwrap_err()
                        .kind(),
                    ErrorKind::InvalidMetadata,
                );
                let target = ExpiryUpdate {
                    max: Some(Duration::from_hours(100)),
                    target,
                };
                assert_eq!(
                    backend.set_expiry(&id, target, access_time).await.unwrap(),
                    SetExpiryResponse::Satisfied(requested)
                );
                assert_eq!(
                    backend
                        .set_expiry(&id, restricted, access_time)
                        .await
                        .unwrap_err()
                        .kind(),
                    ErrorKind::InvalidMetadata,
                );
                let (updated, payload) = backend.get(&id).expect_object();
                let expected_policy = match policy {
                    ExpirationPolicy::TimeToLive(_) => {
                        ExpirationPolicy::TimeToLive(Duration::from_hours(2))
                    }
                    other => other,
                };
                assert_eq!(updated.expiration_policy, expected_policy);
                assert_eq!(updated.time_created, metadata.time_created);
                assert_eq!(updated.custom, metadata.custom);
                assert_eq!(payload, Bytes::from_static(b"payload"));
                assert_eq!(updated.time_expires, Some(requested));

                assert_eq!(
                    backend
                        .set_expiry(&id, ExpiryTarget::At(original_expiry).into(), access_time)
                        .await
                        .unwrap(),
                    SetExpiryResponse::Satisfied(original_expiry)
                );
                assert_eq!(backend.get(&id).expect_object().0, updated);
            }
        }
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

    #[tokio::test]
    async fn set_expiry_rejected() {
        let access_time = Timestamp::from_unix_secs(1_700_000_000).unwrap();
        let backend = InMemoryBackend::new("test");
        let absent = make_id();
        assert_eq!(
            backend
                .set_expiry(
                    &absent,
                    ExpiryTarget::At(access_time + Duration::from_hours(1)).into(),
                    access_time,
                )
                .await
                .unwrap(),
            SetExpiryResponse::NotFound
        );

        let missing_creation = make_id();
        let original_expiry = access_time + Duration::from_hours(1);
        backend
            .put_object(
                &missing_creation,
                &Metadata {
                    expiration_policy: ExpirationPolicy::TimeToLive(Duration::from_hours(1)),
                    time_expires: Some(original_expiry),
                    ..Default::default()
                },
                stream::single("legacy"),
                access_time,
            )
            .await
            .unwrap();
        let absolute = original_expiry + Duration::from_hours(1);
        assert_eq!(
            backend
                .set_expiry(
                    &missing_creation,
                    ExpiryTarget::At(absolute).into(),
                    access_time
                )
                .await
                .unwrap(),
            SetExpiryResponse::Satisfied(absolute)
        );
        let updated = backend.get(&missing_creation).expect_object().0;
        assert_eq!(
            updated.expiration_policy,
            ExpirationPolicy::TimeToLive(Duration::from_hours(2))
        );
        assert_eq!(updated.time_created, None);
        assert_eq!(
            backend
                .set_expiry(
                    &missing_creation,
                    ExpiryTarget::FromCreation(Duration::ZERO).into(),
                    access_time,
                )
                .await
                .unwrap(),
            SetExpiryResponse::Rejected
        );

        let manual = make_id();
        backend
            .put_object(
                &manual,
                &Metadata::default(),
                stream::single("manual"),
                access_time,
            )
            .await
            .unwrap();
        assert_eq!(
            backend
                .set_expiry(
                    &manual,
                    ExpiryTarget::At(access_time + Duration::from_hours(1)).into(),
                    access_time,
                )
                .await
                .unwrap(),
            SetExpiryResponse::Rejected
        );

        let expired = make_id();
        let metadata = Metadata {
            expiration_policy: ExpirationPolicy::TimeToLive(Duration::from_hours(1)),
            time_expires: Some(access_time - Duration::from_secs(1)),
            ..Default::default()
        };
        backend
            .put_object(&expired, &metadata, stream::single("expired"), access_time)
            .await
            .unwrap();
        let deadline = metadata.time_expires.unwrap();
        for time in [deadline - Duration::from_secs(1), deadline] {
            assert!(
                backend
                    .get_object(&expired, time, None)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        assert!(
            backend
                .get_object(&expired, access_time, None)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            backend
                .set_expiry(
                    &expired,
                    ExpiryTarget::At(access_time + Duration::from_hours(1)).into(),
                    access_time,
                )
                .await
                .unwrap(),
            SetExpiryResponse::NotFound
        );
    }

    #[tokio::test]
    async fn redirect_expiry() {
        let access_time = Timestamp::from_unix_secs(1_700_000_000).unwrap();
        let backend = InMemoryBackend::new("test");
        let id = make_id();
        let target = make_id();
        let other = make_id();
        let old_expiry = access_time + Duration::from_hours(1);
        backend
            .compare_and_write(
                &id,
                None,
                TieredWrite::Tombstone(Tombstone {
                    target: target.clone(),
                    time_expires: Some(old_expiry),
                }),
                access_time,
            )
            .await
            .unwrap();

        assert!(
            backend
                .get_object(&id, access_time, None)
                .await
                .is_err_and(|error| error.kind() == ErrorKind::UnexpectedTombstone)
        );
        assert!(
            backend
                .get_metadata(&id, access_time)
                .await
                .is_err_and(|error| error.kind() == ErrorKind::UnexpectedTombstone)
        );

        let new_expiry = old_expiry + Duration::from_hours(1);
        assert_eq!(
            backend
                .compare_and_update(
                    &id,
                    Some(&other),
                    TieredUpdate::SetExpiry(ExpiryTarget::At(new_expiry).into()),
                    access_time,
                )
                .await
                .unwrap(),
            SetExpiryResponse::Rejected
        );
        assert_eq!(
            backend.get(&id).expect_tombstone().time_expires,
            Some(old_expiry)
        );
        assert_eq!(
            backend
                .compare_and_update(
                    &id,
                    Some(&target),
                    TieredUpdate::SetExpiry(
                        ExpiryTarget::FromCreation(Duration::from_hours(2)).into()
                    ),
                    access_time,
                )
                .await
                .unwrap(),
            SetExpiryResponse::Rejected
        );
        assert_eq!(
            backend
                .compare_and_update(
                    &id,
                    Some(&target),
                    TieredUpdate::SetExpiry(ExpiryTarget::At(new_expiry).into()),
                    access_time
                )
                .await
                .unwrap(),
            SetExpiryResponse::Satisfied(new_expiry)
        );
        assert_eq!(
            backend.get(&id).expect_tombstone().time_expires,
            Some(new_expiry)
        );
    }

    #[cfg(feature = "storage-cogs")]
    fn backend_with_change_stream() -> (InMemoryBackend, DummyProducer) {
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

    #[cfg(feature = "storage-cogs")]
    #[tokio::test]
    async fn change_stream_reports_writes_and_deletes() {
        let (backend, producer) = backend_with_change_stream();
        let id = make_id();
        let metadata = Metadata::default();
        let payload = b"hello";

        backend
            .put_object(
                &id,
                &metadata,
                stream::single(payload.to_vec()),
                Timestamp::now(),
            )
            .await
            .unwrap();
        backend.delete_object(&id, Timestamp::now()).await.unwrap();
        // The object is already gone, so this reports nothing.
        backend.delete_object(&id, Timestamp::now()).await.unwrap();

        let records = producer.records();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].op_type, OpType::Write);
        assert_eq!(records[0].app_feature, "testing");
        assert_eq!(
            records[0].size,
            Some((json_len(&metadata) + payload.len()) as u64),
            "the reported size covers metadata as well as the payload"
        );
        assert!(json_len(&metadata) > 0, "metadata must contribute bytes");
        assert_eq!(records[1].op_type, OpType::Delete);
    }

    #[cfg(feature = "storage-cogs")]
    #[tokio::test]
    async fn change_stream_reports_expiry_extension_as_update() {
        let (backend, producer) = backend_with_change_stream();
        let id = make_id();
        let access_time = Timestamp::now();
        let expires = access_time + Duration::from_secs(3600);
        let metadata = Metadata {
            time_expires: Some(expires),
            ..Default::default()
        };

        backend
            .put_object(
                &id,
                &metadata,
                stream::single(b"hello".to_vec()),
                access_time,
            )
            .await
            .unwrap();
        producer.clear();

        let extended = expires + Duration::from_secs(3600);
        assert_eq!(
            backend
                .set_expiry(&id, ExpiryTarget::At(extended).into(), access_time)
                .await
                .unwrap(),
            SetExpiryResponse::Satisfied(extended)
        );

        let records = producer.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].op_type, OpType::Update);

        // A deadline that already covers the request writes nothing, so it reports nothing.
        producer.clear();
        let requested = expires + Duration::from_secs(60);
        assert_eq!(
            backend
                .set_expiry(&id, ExpiryTarget::At(requested).into(), access_time)
                .await
                .unwrap(),
            SetExpiryResponse::Satisfied(requested)
        );
        assert!(producer.records().is_empty());
    }

    #[cfg(feature = "storage-cogs")]
    #[tokio::test]
    async fn change_stream_reports_tombstone_expiry_extension() {
        let (backend, producer) = backend_with_change_stream();
        let id = make_id();
        let target = make_id();
        let access_time = Timestamp::now();
        let expires = access_time + Duration::from_secs(3600);

        backend
            .compare_and_write(
                &id,
                None,
                TieredWrite::Tombstone(Tombstone {
                    target: target.clone(),
                    time_expires: Some(expires),
                }),
                access_time,
            )
            .await
            .unwrap();
        producer.clear();

        let extended = expires + Duration::from_secs(3600);
        assert_eq!(
            backend
                .compare_and_update(
                    &id,
                    Some(&target),
                    TieredUpdate::SetExpiry(ExpiryTarget::At(extended).into()),
                    access_time,
                )
                .await
                .unwrap(),
            SetExpiryResponse::Satisfied(extended)
        );

        let records = producer.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].op_type, OpType::Update);
    }
}

#[cfg(test)]
mod registry_tests {
    use std::time::Duration;

    use objectstore_types::metadata::Metadata;
    use objectstore_types::scope::{Scope, Scopes};
    use objectstore_types::time::Timestamp;

    use super::*;
    use crate::backend::common::registry::{Entry, RegistryErrorKind, Version};
    use crate::change_stream::testing::{Record, RecordingStream};
    use crate::id::{ObjectContext, ObjectId};

    fn now() -> Timestamp {
        Timestamp::from_unix_secs(1_700_000_000).unwrap()
    }

    async fn read_entry(registry: &InMemoryRegistry, key: &RegistryKey) -> ObjectEntry {
        match registry.get_entry_with_payload(key).await.unwrap() {
            RegistryRead::Exists(entry) => entry,
            RegistryRead::NotFound => panic!("expected an entry for {key:?}"),
        }
    }

    fn make_key() -> RegistryKey {
        RegistryKey::Object(ObjectId::random(ObjectContext {
            usecase: "testing".parse().unwrap(),
            scopes: Scopes::from_iter([Scope::create("testing", "value").unwrap()]),
        }))
    }

    fn version(generation: u64, metageneration: u64) -> Version {
        Version {
            generation: TimeBasedId::from_u64(generation),
            metageneration: TimeBasedId::from_u64(metageneration),
        }
    }

    fn inline(version: Version, payload: &'static str) -> WriteEntry {
        Entry {
            expiry: None,
            version,
            payload: EntryPayload::Inline(
                Metadata::default(),
                Bytes::from_static(payload.as_bytes()),
            ),
        }
    }

    fn assert_applied(result: RegistryResult<OperationResult>) {
        assert!(matches!(result, Ok(OperationResult::Applied)), "{result:?}");
    }

    fn assert_rejected(result: RegistryResult<OperationResult>) {
        assert!(
            matches!(result, Ok(OperationResult::Rejected)),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn reads_return_written_entry() {
        let registry = InMemoryRegistry::new();
        let key = make_key();
        let write = inline(version(10, 11), "hello world");
        assert_applied(
            registry
                .compare_and_write(&key, &RegistryRead::NotFound, &write)
                .await,
        );

        let RegistryRead::Exists(meta) = registry.get_entry(&key).await.unwrap() else {
            panic!("expected an entry");
        };
        assert!(
            matches!(meta.version, ObservedVersion::V(v) if v.generation == write.version.generation)
        );
        assert!(matches!(meta.payload, EntryPayload::Inline(_, ())));

        let read = registry.get_entry_with_payload(&key).await.unwrap();
        let RegistryRead::Exists(Entry {
            payload: EntryPayload::Inline(_, payload),
            ..
        }) = read
        else {
            panic!("expected an inline entry");
        };
        assert_eq!(payload, Bytes::from_static(b"hello world"));
    }

    #[tokio::test]
    async fn compare_and_write_retries_idempotent_until_overwritten() {
        let registry = InMemoryRegistry::new();
        let key = make_key();
        let first = inline(version(10, 11), "first");
        let second = inline(version(20, 21), "second");

        assert_applied(
            registry
                .compare_and_write(&key, &RegistryRead::NotFound, &first)
                .await,
        );
        // A retry whose earlier attempt was applied is still applied.
        assert_applied(
            registry
                .compare_and_write(&key, &RegistryRead::NotFound, &first)
                .await,
        );

        let observed = registry.get_entry(&key).await.unwrap();
        assert_applied(registry.compare_and_write(&key, &observed, &second).await);

        // Once overwritten, neither a retry nor a write based on a stale read is applied.
        assert_rejected(
            registry
                .compare_and_write(&key, &RegistryRead::NotFound, &first)
                .await,
        );
        assert_rejected(
            registry
                .compare_and_write(&key, &observed, &inline(version(30, 31), "third"))
                .await,
        );
    }

    /// Inserts an entry without CAS fields, as written before the CAS protocol existed.
    fn insert_legacy(registry: &InMemoryRegistry) -> RegistryKey {
        let key = make_key();
        registry.entries.lock().unwrap().insert(
            key.clone(),
            Entry {
                expiry: None,
                version: ObservedVersion::Legacy,
                payload: EntryPayload::Inline(Metadata::default(), Bytes::new()),
            },
        );
        key
    }

    #[tokio::test]
    async fn legacy_entries_accept_writes_and_updates() {
        let registry = InMemoryRegistry::new();

        // Missing CAS fields are functionally the same as missing rows
        let key = insert_legacy(&registry);
        assert_applied(
            registry
                .compare_and_write(&key, &RegistryRead::NotFound, &inline(version(10, 11), "a"))
                .await,
        );

        let key = insert_legacy(&registry);
        let observed = read_entry(&registry, &key).await;
        let update = Update {
            version: version(10, 11),
            patch: Patch::SetExpiry {
                expiry: now() + Duration::from_secs(60),
                expiration_policy: None,
            },
        };
        assert_applied(registry.compare_and_update(&key, &observed, &update).await);
    }

    #[tokio::test]
    async fn compare_and_update_retries_are_idempotent() {
        let registry = InMemoryRegistry::new();
        let key = make_key();
        let write = inline(version(10, 11), "payload");
        assert_applied(
            registry
                .compare_and_write(&key, &RegistryRead::NotFound, &write)
                .await,
        );

        let observed = read_entry(&registry, &key).await;
        let expiry = now() + Duration::from_secs(60);
        let update = Update {
            version: version(10, 12),
            patch: Patch::SetExpiry {
                expiry,
                expiration_policy: None,
            },
        };
        assert_applied(registry.compare_and_update(&key, &observed, &update).await);
        assert_applied(registry.compare_and_update(&key, &observed, &update).await);

        let stale = Update {
            version: version(10, 13),
            patch: Patch::SetExpiry {
                expiry,
                expiration_policy: None,
            },
        };
        assert_rejected(registry.compare_and_update(&key, &observed, &stale).await);
    }

    #[tokio::test]
    async fn blind_compare_and_write_respects_redirects_and_newer_generations() {
        let registry = InMemoryRegistry::new();
        let key = make_key();
        let redirect = Entry {
            expiry: None,
            version: version(10, 11),
            payload: EntryPayload::Redirect(key.id().clone()),
        };
        // Unusual but technically you can blind-insert a redirect
        assert_applied(registry.blind_compare_and_write(&key, &redirect).await);

        // You just can't blind-insert _over_ a redirect
        assert_rejected(
            registry
                .blind_compare_and_write(&key, &inline(version(20, 21), "new"))
                .await,
        );

        let other = make_key();
        assert_applied(
            registry
                .blind_compare_and_write(&other, &inline(version(20, 21), "a"))
                .await,
        );
        // Attempt a blind write with a slow clock
        assert_rejected(
            registry
                .blind_compare_and_write(&other, &inline(version(15, 16), "b"))
                .await,
        );
        // A retry of the applied write is still applied via idempotency rule
        assert_applied(
            registry
                .blind_compare_and_write(&other, &inline(version(20, 21), "a"))
                .await,
        );
    }

    fn recording_registry() -> (InMemoryRegistry, Arc<RecordingStream>) {
        let stream = Arc::new(RecordingStream::default());
        let registry = InMemoryRegistry::new().with_change_stream(stream.clone());
        (registry, stream)
    }

    /// The stored size of an inline entry with default metadata, no expiry, and `payload`.
    fn inline_size(payload: &str) -> u64 {
        let metadata = Metadata {
            size: Some(payload.len()),
            ..Metadata::default()
        };
        (json_len(&metadata) + payload.len()) as u64
    }

    /// The `begin_write` record the registry reports for `write` under `key`.
    fn begin_write(key: &RegistryKey, write: &WriteEntry) -> Record {
        Record::BeginWrite {
            path: key.as_storage_path().to_string(),
            order: RecordOrder::Versioned(write.version),
            expires_at: write.expiry,
        }
    }

    /// The `commit_write` record the registry reports for `write` under `key`.
    fn commit_write(key: &RegistryKey, write: &WriteEntry, size: u64) -> Record {
        Record::CommitWrite {
            path: key.as_storage_path().to_string(),
            order: RecordOrder::Versioned(write.version),
            size,
            expires_at: write.expiry,
        }
    }

    #[tokio::test]
    async fn change_stream_reports_applied_writes_and_updates() {
        let (registry, stream) = recording_registry();
        let key = make_key();
        let write = inline(version(10, 11), "hello");
        assert_applied(
            registry
                .compare_and_write(&key, &RegistryRead::NotFound, &write)
                .await,
        );
        assert_eq!(
            stream.take(),
            [
                begin_write(&key, &write),
                commit_write(&key, &write, inline_size("hello")),
            ]
        );

        let observed = read_entry(&registry, &key).await;
        let expiry = now() + Duration::from_secs(60);
        let update = Update {
            version: version(10, 12),
            patch: Patch::SetExpiry {
                expiry,
                expiration_policy: None,
            },
        };
        assert_applied(registry.compare_and_update(&key, &observed, &update).await);
        let path = key.as_storage_path().to_string();
        let order = RecordOrder::Versioned(update.version);
        assert_eq!(
            stream.take(),
            [
                Record::BeginUpdate {
                    path: path.clone(),
                    order,
                    expires_at: Some(expiry),
                },
                Record::CommitUpdate {
                    path,
                    order,
                    expires_at: Some(expiry),
                },
            ]
        );

        let blind = inline(version(20, 21), "blind");
        assert_applied(registry.blind_compare_and_write(&key, &blind).await);
        assert_eq!(
            stream.take(),
            [
                begin_write(&key, &blind),
                commit_write(&key, &blind, inline_size("blind")),
            ]
        );
    }

    #[tokio::test]
    async fn change_stream_reports_only_begin_for_rejected_operations() {
        let (registry, stream) = recording_registry();
        let key = make_key();
        let first = inline(version(10, 11), "first");
        assert_applied(
            registry
                .compare_and_write(&key, &RegistryRead::NotFound, &first)
                .await,
        );
        stream.take();

        let stale = inline(version(20, 21), "stale");
        assert_rejected(
            registry
                .compare_and_write(&key, &RegistryRead::NotFound, &stale)
                .await,
        );
        assert_eq!(stream.take(), [begin_write(&key, &stale)]);
    }

    #[tokio::test]
    async fn change_stream_reports_upload_sessions_in_uploads_namespace() {
        let (registry, stream) = recording_registry();
        let key = RegistryKey::UploadSession(make_key().id().clone());
        let marker = Entry {
            expiry: Some(now() + Duration::from_secs(600)),
            version: version(10, 11),
            payload: EntryPayload::UploadSessionMarker,
        };
        assert_applied(
            registry
                .compare_and_write(&key, &RegistryRead::NotFound, &marker)
                .await,
        );
        let upload_path = key.id().as_upload_path().to_string();
        let records = stream.take();
        assert_eq!(records.len(), 2, "{records:?}");
        for record in records {
            let (Record::BeginWrite { path, .. } | Record::CommitWrite { path, .. }) = record
            else {
                panic!("expected a write record, got {record:?}");
            };
            assert_eq!(path, upload_path);
        }
    }

    #[tokio::test]
    async fn failed_begin_fails_operation_before_writing() {
        let (registry, stream) = recording_registry();
        stream.set_fail_begin(true);
        let key = make_key();
        let result = registry
            .compare_and_write(&key, &RegistryRead::NotFound, &inline(version(10, 11), "a"))
            .await;
        assert!(
            matches!(&result, Err(e) if e.kind() == RegistryErrorKind::Unavailable),
            "{result:?}"
        );
        assert!(matches!(
            registry.get_entry(&key).await.unwrap(),
            RegistryRead::NotFound
        ));
    }
}
