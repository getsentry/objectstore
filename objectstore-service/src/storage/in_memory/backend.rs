//! [`Backend`](crate::storage::backend::Backend) implementation for [`InMemoryBackend`].

use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::BytesMut;
use futures_util::TryStreamExt;
use objectstore_types::metadata::Metadata;
use objectstore_types::range::ByteRange;
use objectstore_types::time::Timestamp;

use crate::change_stream::flush_change_stream;
use crate::error::{ErrorKind, Result};
use crate::id::ObjectId;
use crate::resumable::{BackendToken, Session, UploadProgress};
use crate::storage::backend::{
    DeleteResponse, ExpiryUpdate, GetResponse, PutResponse, SetExpiryResponse,
};
use crate::stream::ClientStream;

use super::{ExpiryOutcome, InMemoryBackend, ResumableUpload, StoreEntry, extend_object_expiry};

#[async_trait::async_trait]
impl crate::storage::backend::Backend for InMemoryBackend {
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
        self.change_stream
            .begin_write(id, metadata.time_expires)
            .await?;
        let bytes: BytesMut = stream.try_collect().await?;
        let entry = StoreEntry::Object(metadata.clone(), bytes.freeze());
        let size = entry.stored_size();
        self.store.lock().unwrap().insert(id.clone(), entry);
        self.change_stream
            .commit_write(id, size as u64, metadata.time_expires)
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
        self.update_expiry(id, access_time, |entry| match entry {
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
            self.change_stream.commit_delete(id).await;
        }
        Ok(())
    }

    async fn create_upload_session(
        &self,
        id: &ObjectId,
        metadata: &Metadata,
        _upload_length: NonZeroU64,
    ) -> Result<Option<BackendToken>> {
        self.change_stream
            .begin_write(id, metadata.time_expires)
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

        self.change_stream
            .commit_write(&session.object_id, size as u64, expires_at)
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
        flush_change_stream(&self.change_stream).await;
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;
    use std::time::Duration;

    #[cfg(feature = "storage-cogs")]
    use objectstore_inventory_tracker::OpType;
    use objectstore_types::metadata::ExpirationPolicy;

    use super::super::tests::*;
    use super::super::*;
    use super::*;

    use crate::storage::backend::{Backend, ExpiryTarget};
    use crate::stream;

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
}
