//! In-memory [`ObjectRegistry`] for tests.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use objectstore_types::metadata::Metadata;

use crate::change_stream::{ChangeStream, NoopStream, RecordOrder, flush_change_stream};
use crate::registry::{
    Entry, EntryPayload, MetaRead, ObjectRead, ObjectRegistry, ObservedVersion, OperationResult,
    Patch, RegistryError, RegistryErrorKind, RegistryKey, RegistryRead, RegistryResult,
    TimeBasedId, Update, WriteEntry,
};

type StoredEntry = Entry<ObservedVersion, Bytes>;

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
    /// their version rather than [`Version`](crate::registry::Version). This way, tests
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

    /// Stores `entry` under `key` directly, bypassing the CAS protocol and change stream.
    ///
    /// Lets tests set up states the protocol can't produce, such as legacy entries.
    pub fn insert(&self, key: RegistryKey, entry: Entry<ObservedVersion, Bytes>) {
        self.entries.lock().unwrap().insert(key, entry);
    }

    /// Read an entry from the store. The `inline` argument allows [`Self::get_entry`] and
    /// [`Self::get_entry_with_payload`] to omit or include inlined payload data.
    fn read<P>(&self, key: &RegistryKey, inline: impl FnOnce(&Bytes) -> P) -> RegistryRead<P> {
        let entries = self.entries.lock().unwrap();
        let Some(entry) = entries.get(key) else {
            return RegistryRead::NotFound;
        };
        RegistryRead::Exists(Entry {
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
        let size = stored_size(&write.payload) as u64;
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
            RegistryRead::Exists(Entry {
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
        observed: &ObjectRead,
        update: &Update,
    ) -> RegistryResult<OperationResult> {
        let RegistryRead::Exists(observed) = observed else {
            return Err(invalid_request(
                "compare_and_update requires an existing entry",
            ));
        };
        let observed_metageneration = match &observed.version {
            ObservedVersion::Legacy => TimeBasedId::ZERO,
            ObservedVersion::V(version) => version.metageneration,
        };
        let Patch::SetExpiry(expiry) = update.patch;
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
                // retry).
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
/// Mirrors [`InMemoryBackend`](crate::backend::in_memory::InMemoryBackend): JSON metadata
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

fn json_len(metadata: &Metadata) -> usize {
    serde_json::to_string(metadata).map_or(0, |json| json.len())
}

fn stored_entry(write: &WriteEntry) -> StoredEntry {
    Entry {
        expiry: write.expiry,
        version: ObservedVersion::V(write.version),
        payload: map_payload(&write.payload, Bytes::clone),
    }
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

fn invalid_request(message: &'static str) -> RegistryError {
    RegistryError::new(RegistryErrorKind::Failure, message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use objectstore_types::metadata::Metadata;
    use objectstore_types::scope::{Scope, Scopes};
    use objectstore_types::time::Timestamp;

    use super::*;
    use crate::change_stream::testing::{Record, RecordingStream};
    use crate::id::{ObjectContext, ObjectId};
    use crate::registry::Version;

    fn now() -> Timestamp {
        Timestamp::from_unix_secs(1_700_000_000).unwrap()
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
        let observed = registry.get_entry_with_payload(&key).await.unwrap();
        let update = Update {
            version: version(10, 11),
            patch: Patch::SetExpiry(now() + Duration::from_secs(60)),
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

        let observed = registry.get_entry_with_payload(&key).await.unwrap();
        let expiry = now() + Duration::from_secs(60);
        let update = Update {
            version: version(10, 12),
            patch: Patch::SetExpiry(expiry),
        };
        assert_applied(registry.compare_and_update(&key, &observed, &update).await);
        assert_applied(registry.compare_and_update(&key, &observed, &update).await);

        let stale = Update {
            version: version(10, 13),
            patch: Patch::SetExpiry(expiry),
        };
        assert_rejected(registry.compare_and_update(&key, &observed, &stale).await);

        // Updates never create entries.
        let result = registry
            .compare_and_update(&key, &RegistryRead::NotFound, &update)
            .await;
        assert!(
            matches!(&result, Err(e) if e.kind() == RegistryErrorKind::Failure),
            "{result:?}"
        );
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

    fn inline_size(payload: &str) -> u64 {
        (json_len(&Metadata::default()) + payload.len()) as u64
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

        let observed = registry.get_entry_with_payload(&key).await.unwrap();
        let expiry = now() + Duration::from_secs(60);
        let update = Update {
            version: version(10, 12),
            patch: Patch::SetExpiry(expiry),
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
