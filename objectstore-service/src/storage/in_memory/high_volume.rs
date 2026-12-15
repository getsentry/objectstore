//! [`HighVolumeBackend`] implementation for [`InMemoryBackend`].

use bytes::Bytes;
use objectstore_types::metadata::Metadata;
use objectstore_types::range::ByteRange;
use objectstore_types::time::Timestamp;

use crate::error::{ErrorKind, Result};
use crate::id::ObjectId;
use crate::storage::backend::SetExpiryResponse;
use crate::storage::high_volume::{
    HighVolumeBackend, TieredGet, TieredMetadata, TieredUpdate, TieredWrite, Tombstone,
};

use super::{ExpiryOutcome, InMemoryBackend, StoreEntry, extend_expiry, extend_object_expiry};

#[async_trait::async_trait]
impl HighVolumeBackend for InMemoryBackend {
    async fn create_upload_marker(
        &self,
        revision: &ObjectId,
        time_expires: Timestamp,
    ) -> Result<()> {
        self.change_stream
            .begin_write(revision, Some(time_expires))
            .await?;
        self.upload_markers
            .lock()
            .unwrap()
            .insert(revision.clone(), time_expires);
        self.change_stream
            .commit_write(revision, 1, Some(time_expires))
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
            self.change_stream.commit_delete(revision).await;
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
        self.change_stream
            .begin_write(id, metadata.time_expires)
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

        self.change_stream
            .commit_write(id, size as u64, expires_at)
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
            self.change_stream.commit_delete(id).await;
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
        self.update_expiry(id, access_time, |entry| match (entry, current) {
            (StoreEntry::Object(metadata, _), None) => {
                extend_object_expiry(metadata, expiry_target, access_time)
            }
            (StoreEntry::Tombstone(t), Some(target)) if t.target == *target => {
                extend_expiry(&mut t.time_expires, expiry_target, None, access_time)
            }
            _ => Ok(ExpiryOutcome::Rejected),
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
                self.change_stream
                    .begin_write(id, tombstone.time_expires)
                    .await?;
            }
            TieredWrite::Object(metadata, _) => {
                self.change_stream
                    .begin_write(id, metadata.time_expires)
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
            self.change_stream
                .commit_write(id, size as u64, expires_at)
                .await;
        }
        if deleted {
            self.change_stream.commit_delete(id).await;
        }

        Ok(matches)
    }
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

#[cfg(test)]
mod tests {

    use std::time::Duration;

    #[cfg(feature = "storage-cogs")]
    use objectstore_inventory_tracker::OpType;

    use super::super::tests::*;
    use super::super::*;
    use super::*;

    use crate::storage::backend::{Backend, ExpiryTarget};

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
