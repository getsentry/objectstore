//! Compliance tests for [`ObjectRegistry`] implementations.
//!
//! Use the [`registry_compliance_tests`] and [`legacy_compliance_tests`] macros to
//! generate a suite of test cases for each `ObjectRegistry` implementation. Both macros
//! take a single argument: an expression that instantiates a registry.
//!
//! The parts of the protocol that concern pre-existing data are tested under the
//! [`legacy_compliance_tests`] macro which requires a registry that implements
//! [`TestRegistry`] to allow the test to seed legacy data.
//!
//! Cases use fresh random keys and never assume an empty store, so they can run against
//! shared external storage.
//!
//! If possible, disable garbage collection or compaction for registries under test. Some
//! cases intentionally test behavior on expired entries and if the backend deletes them
//! the test won't behave properly.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::time::Duration;

use bytes::Bytes;
use futures::future::join_all;
use objectstore_service::backend::common::registry::{
    ConsumedBy, Entry, EntryPayload, InMemoryRegistry, MetaRead, ObjectEntry, ObjectRead,
    ObjectRegistry, ObservedVersion, OperationResult, Patch, RegistryKey, RegistryRead,
    RegistryResult, TestRegistry, TimeBasedId, Update, Version, WriteEntry,
};
use objectstore_service::id::{ObjectContext, ObjectId};
use objectstore_types::metadata::{Compression, ExpirationPolicy, Metadata};
use objectstore_types::scope::{Scope, Scopes};
use objectstore_types::time::Timestamp;

/// Generates a `#[tokio::test]` per case that evaluates `$registry` and passes the result
/// to the case.
macro_rules! test_cases {
    ($registry:expr; $($case:ident),+ $(,)?) => {
        $(
            #[tokio::test]
            async fn $case() {
                let registry = $registry;
                crate::$case(&registry).await;
            }
        )+
    };
}

/// Generates the cases every [`ObjectRegistry`] must pass.
macro_rules! registry_compliance_tests {
    ($registry:expr) => {
        test_cases!($registry;
            // Reads
            reads_return_not_found_for_absent_key,
            reads_return_each_payload_variant,
            reads_return_expired_entries,
            independent_object_and_upload_session_keys,
            independent_distinct_keys,
            // compare_and_write
            compare_and_write_applies_to_absent_entry,
            compare_and_write_applies_to_absent_entry_after_stale_read,
            compare_and_write_replaces_entire_entry,
            compare_and_write_applies_when_only_metageneration_changed,
            compare_and_write_rejects_entry_created_after_not_found_read,
            compare_and_write_rejects_changed_generation,
            compare_and_write_retry_of_applied_write_is_applied,
            compare_and_write_applies_when_metageneration_matches_write,
            compare_and_write_does_not_confuse_generation_and_metageneration,
            compare_and_write_retry_after_overwrite_is_rejected,
            compare_and_write_retry_after_update_is_rejected,
            compare_and_write_does_not_enforce_generation_order,
            compare_and_write_concurrent_writes_apply_once,
            compare_and_write_wins_race_with_update_from_same_read,
            // compare_and_update
            compare_and_update_applies_when_metageneration_matches,
            compare_and_update_preserves_inline_payload_and_sets_metadata_expiry,
            compare_and_update_preserves_each_payload_variant,
            compare_and_update_sets_expiration_policy_on_inline_entries,
            compare_and_update_retry_of_applied_update_is_applied,
            compare_and_update_applies_when_metageneration_matches_other_update,
            compare_and_update_ignores_generation,
            compare_and_update_does_not_confuse_generation_and_metageneration,
            compare_and_update_rejects_changed_metageneration,
            compare_and_update_rejects_rewritten_entry,
            compare_and_update_rejects_absent_entry,
            compare_and_update_applies_to_expired_entry,
            compare_and_update_stores_expiry_as_given,
            compare_and_update_applies_to_upload_session_keys,
            compare_and_update_concurrent_updates_apply_once,
            // blind_compare_and_write
            blind_compare_and_write_applies_to_absent_entry,
            blind_compare_and_write_applies_over_older_generation,
            blind_compare_and_write_rejects_newer_generation,
            blind_compare_and_write_rejects_equal_generation,
            blind_compare_and_write_rejects_redirect,
            blind_compare_and_write_retry_of_applied_write_is_applied,
            blind_compare_and_write_applies_when_metageneration_matches_other_write,
            blind_compare_and_write_retry_after_overwrite_is_rejected,
            blind_compare_and_write_retry_after_update_is_rejected,
            blind_compare_and_write_retry_of_applied_redirect_is_applied,
            blind_compare_and_write_concurrent_writes_keep_highest_generation,
            // Protocol scenarios
            scenario_versions_ratchet_through_lifecycle,
            scenario_stale_retry_after_delete_is_rejected,
            scenario_slow_clock_blind_write_falls_back_to_compare_and_write,
            join_completes,
        );
    };
}

/// Generates the cases for registries that implement [`TestRegistry`] and may deal with
/// pre-existing data.
macro_rules! legacy_compliance_tests {
    ($registry:expr) => {
        test_cases!($registry;
            legacy_entries_read_as_legacy,
            legacy_compare_and_write_applies_after_any_read,
            legacy_compare_and_write_rejects_after_concurrent_versioned_write,
            legacy_compare_and_write_applies_to_patched_entry_after_legacy_read,
            legacy_compare_and_write_rejects_patched_entry_after_versioned_read,
            legacy_compare_and_update_applies_after_legacy_read,
            legacy_compare_and_update_applies_after_any_read,
            legacy_compare_and_update_rejects_after_concurrent_versioned_write,
            legacy_compare_and_update_retry_is_applied,
            legacy_compare_and_update_rejects_second_update_from_same_read,
            legacy_blind_compare_and_write_applies_over_inline,
            legacy_blind_compare_and_write_rejects_redirect,
            legacy_blind_compare_and_write_applies_over_patched_entry,
        );
    };
}

mod in_memory {
    use super::InMemoryRegistry;

    registry_compliance_tests!(InMemoryRegistry::new());
    legacy_compliance_tests!(InMemoryRegistry::new());
}

/// Runs against the Bigtable emulator, which CI starts automatically. Locally, start it
/// with `devservices up --mode=full`.
mod bigtable {
    use std::time::Duration;

    use objectstore_service::backend::bigtable::{
        BigTableBackend, BigTableConfig, BigtableRegistry,
    };
    use objectstore_service::change_stream::ChangeStreamFactory;

    async fn connect() -> BigtableRegistry {
        let config = BigTableConfig {
            endpoint: Some("localhost:8086".into()),
            project_id: "testing".into(),
            instance_name: "objectstore".into(),
            table_name: "objectstore".into(),
            connections: None,
            rpc_timeout: Duration::from_secs(2),
            cogs: None,
        };
        let backend = BigTableBackend::new(config, &ChangeStreamFactory::default())
            .await
            .expect("connect to the Bigtable emulator");
        BigtableRegistry::new(backend)
    }

    registry_compliance_tests!(connect().await);
    legacy_compliance_tests!(connect().await);
}

fn context() -> ObjectContext {
    ObjectContext {
        usecase: "testing".parse().unwrap(),
        scopes: Scopes::from_iter([Scope::create("testing", "value").unwrap()]),
    }
}

fn object_key() -> RegistryKey {
    RegistryKey::Object(ObjectId::random(context()))
}

fn session_key() -> RegistryKey {
    RegistryKey::UploadSession(ObjectId::random(context()))
}

/// A fixed time `seconds` after a base far in the future (2096), so expiries built from it
/// stay unexpired for backends that act on them.
fn at(seconds: u64) -> Timestamp {
    Timestamp::from_unix_secs(4_000_000_000 + seconds).unwrap()
}

fn v(generation: u64, metageneration: u64) -> Version {
    Version {
        generation: TimeBasedId::from_u64(generation),
        metageneration: TimeBasedId::from_u64(metageneration),
    }
}

fn entry(version: Version, payload: EntryPayload<Bytes>) -> WriteEntry {
    Entry {
        expiry: None,
        version,
        payload,
    }
}

fn inline(version: Version, payload: &'static [u8]) -> WriteEntry {
    entry(
        version,
        EntryPayload::Inline(Metadata::default(), Bytes::from_static(payload)),
    )
}

fn redirect(version: Version) -> WriteEntry {
    entry(version, EntryPayload::Redirect(ObjectId::random(context())))
}

fn rich_metadata() -> Metadata {
    Metadata {
        expiration_policy: ExpirationPolicy::TimeToIdle(Duration::from_secs(3600)),
        time_created: Some(at(0)),
        time_expires: Some(at(3600)),
        content_type: "application/json".into(),
        compression: Some(Compression::Zstd),
        origin: Some("203.0.113.7".into()),
        filename: Some("report.json".into()),
        size: Some(1234),
        custom: BTreeMap::from([("team".into(), "storage".into())]),
    }
}

/// Every payload variant, each with a distinct inline buffer or target.
fn every_payload() -> Vec<EntryPayload<Bytes>> {
    vec![
        EntryPayload::Inline(rich_metadata(), Bytes::from_static(b"inline payload")),
        EntryPayload::Inline(Metadata::default(), Bytes::new()),
        EntryPayload::Redirect(ObjectId::random(context())),
        EntryPayload::DeletionMarker,
        EntryPayload::UploadSessionMarker,
        EntryPayload::UploadSessionConsumptionMarker(ConsumedBy::Finalize),
        EntryPayload::UploadSessionConsumptionMarker(ConsumedBy::Cancel),
    ]
}

/// A read observing an existing entry at `version`, for keys whose stored state differs.
/// Returns `MetaRead` for use with `compare_and_write`.
///
/// The protocol only cares about `version` so `expiry` and `payload` don't matter.
fn observed_meta(version: ObservedVersion) -> MetaRead {
    RegistryRead::Exists(Entry {
        expiry: None,
        version,
        payload: EntryPayload::DeletionMarker,
    })
}

/// A read observing an existing entry at `version`, for keys whose stored state differs.
/// Returns `ObjectEntry` for use with `compare_and_update`.
///
/// Only use this for convenience when asserting that updates will be rejected. Some
/// backends rewrite the entire entry in `compare_and_update` based on what is passed in
/// for `observed` so the stubbed `payload` and `expiry` here will corrupt the entry.
fn observed_object(version: ObservedVersion) -> ObjectEntry {
    Entry {
        expiry: None,
        version,
        payload: EntryPayload::DeletionMarker,
    }
}

/// `payload` as a registry stores it under `expiry`.
///
/// Inline metadata takes the entry's expiry as `time_expires` and the inline payload's
/// length as `size`, as documented on [`EntryPayload::Inline`].
fn as_stored(payload: &EntryPayload<Bytes>, expiry: Option<Timestamp>) -> EntryPayload<Bytes> {
    let mut stored = payload.clone();
    if let EntryPayload::Inline(metadata, bytes) = &mut stored {
        metadata.time_expires = expiry;
        metadata.size = Some(bytes.len());
    }
    stored
}

/// `payload` as it reads after an update sets its expiry to `expiry`.
fn with_metadata_expiry(payload: &EntryPayload<Bytes>, expiry: Timestamp) -> EntryPayload<Bytes> {
    let mut new = payload.clone();
    if let EntryPayload::Inline(metadata, _) = &mut new {
        metadata.time_expires = Some(expiry);
    }
    new
}

fn set_expiry(version: Version, expiry: Timestamp) -> Update {
    Update {
        version,
        patch: Patch::SetExpiry {
            expiry,
            expiration_policy: None,
        },
    }
}

fn set_expiry_and_policy(version: Version, expiry: Timestamp, policy: ExpirationPolicy) -> Update {
    Update {
        version,
        patch: Patch::SetExpiry {
            expiry,
            expiration_policy: Some(policy),
        },
    }
}

async fn read(registry: &impl ObjectRegistry, key: &RegistryKey) -> ObjectRead {
    registry
        .get_entry_with_payload(key)
        .await
        .expect("read entry")
}

/// Reads the entry at `key`, panicking if there is none.
async fn read_entry(registry: &impl ObjectRegistry, key: &RegistryKey) -> ObjectEntry {
    match read(registry, key).await {
        RegistryRead::Exists(entry) => entry,
        RegistryRead::NotFound => panic!("expected an entry for {key:?}"),
    }
}

async fn read_meta(registry: &impl ObjectRegistry, key: &RegistryKey) -> MetaRead {
    registry.get_entry(key).await.expect("read entry")
}

/// Writes `write` to an absent `key`, asserting that it was applied.
async fn seed(registry: &impl ObjectRegistry, key: &RegistryKey, write: &WriteEntry) {
    assert_applied(
        registry
            .compare_and_write(key, &RegistryRead::NotFound, write)
            .await,
    );
}

/// `payload` without its inline data, as a metadata-only read returns it.
fn without_inline(payload: &EntryPayload<Bytes>) -> EntryPayload<()> {
    match payload {
        EntryPayload::Inline(metadata, _) => EntryPayload::Inline(metadata.clone(), ()),
        EntryPayload::Redirect(target) => EntryPayload::Redirect(target.clone()),
        EntryPayload::DeletionMarker => EntryPayload::DeletionMarker,
        EntryPayload::UploadSessionMarker => EntryPayload::UploadSessionMarker,
        EntryPayload::UploadSessionConsumptionMarker(by) => {
            EntryPayload::UploadSessionConsumptionMarker(*by)
        }
    }
}

#[track_caller]
fn assert_applied(result: RegistryResult<OperationResult>) {
    assert!(
        matches!(result, Ok(OperationResult::Applied)),
        "expected Applied, got {result:?}"
    );
}

#[track_caller]
fn assert_rejected(result: RegistryResult<OperationResult>) {
    assert!(
        matches!(result, Ok(OperationResult::Rejected)),
        "expected Rejected, got {result:?}"
    );
}

#[track_caller]
fn assert_not_found<P: Debug>(read: &RegistryRead<P>) {
    assert!(
        matches!(read, RegistryRead::NotFound),
        "expected NotFound, got {read:?}"
    );
}

/// Asserts that `read` holds exactly `expected`: expiry, version, and payload.
#[track_caller]
fn assert_entry(read: &ObjectRead, expected: &WriteEntry) {
    let RegistryRead::Exists(actual) = read else {
        panic!("expected {expected:?}, got NotFound");
    };
    assert_eq!(actual.expiry, expected.expiry, "expiry of {actual:?}");
    assert!(
        matches!(actual.version, ObservedVersion::V(version) if version == expected.version),
        "expected version {:?}, got {:?}",
        expected.version,
        actual.version
    );
    assert_eq!(
        actual.payload,
        as_stored(&expected.payload, expected.expiry),
        "payload of {actual:?}"
    );
    assert_inline_expiry(actual);
}

/// Like [`assert_entry`], for a read without inline payload data.
#[track_caller]
fn assert_meta_entry(read: &MetaRead, expected: &WriteEntry) {
    let RegistryRead::Exists(actual) = read else {
        panic!("expected {expected:?}, got NotFound");
    };
    assert_eq!(actual.expiry, expected.expiry, "expiry of {actual:?}");
    assert!(
        matches!(actual.version, ObservedVersion::V(version) if version == expected.version),
        "expected version {:?}, got {:?}",
        expected.version,
        actual.version
    );
    assert_eq!(
        actual.payload,
        without_inline(&as_stored(&expected.payload, expected.expiry)),
        "payload of {actual:?}"
    );
    assert_inline_expiry(actual);
}

/// Asserts that an inline entry's `Metadata::time_expires` matches the entry's expiry.
#[track_caller]
fn assert_inline_expiry<P: Debug>(entry: &Entry<ObservedVersion, P>) {
    if let EntryPayload::Inline(metadata, _) = &entry.payload {
        assert_eq!(
            metadata.time_expires, entry.expiry,
            "metadata expiry of {entry:?}"
        );
    }
}

#[track_caller]
fn assert_version<P: Debug>(read: &RegistryRead<P>, expected: Version) {
    assert!(
        matches!(read, RegistryRead::Exists(Entry { version: ObservedVersion::V(v), .. }) if *v == expected),
        "expected version {expected:?}, got {read:?}"
    );
}

#[track_caller]
fn version_of<P: Debug>(read: &RegistryRead<P>) -> Version {
    match read {
        RegistryRead::Exists(Entry {
            version: ObservedVersion::V(version),
            ..
        }) => *version,
        other => panic!("expected a versioned entry, got {other:?}"),
    }
}

#[track_caller]
fn expiry_of<P: Debug>(read: &RegistryRead<P>) -> Option<Timestamp> {
    match read {
        RegistryRead::Exists(entry) => entry.expiry,
        other => panic!("expected an entry, got {other:?}"),
    }
}

/*----- Test cases -----*/

async fn reads_return_not_found_for_absent_key(r: &impl ObjectRegistry) {
    let key = object_key();
    assert_not_found(&read_meta(r, &key).await);
    assert_not_found(&read(r, &key).await);
}

async fn reads_return_each_payload_variant(r: &impl ObjectRegistry) {
    for (i, payload) in every_payload().into_iter().enumerate() {
        for expiry in [None, Some(at(600))] {
            let key = object_key();
            let write = Entry {
                expiry,
                version: v(10 + i as u64, 20 + i as u64),
                payload: payload.clone(),
            };
            seed(r, &key, &write).await;

            assert_meta_entry(&read_meta(r, &key).await, &write);
            assert_entry(&read(r, &key).await, &write);
            // Reads don't change the entry.
            assert_entry(&read(r, &key).await, &write);
        }
    }
}

async fn reads_return_expired_entries(r: &impl ObjectRegistry) {
    let key = object_key();
    let expired = Timestamp::from_unix_secs(1_000_000).unwrap();
    let write = Entry {
        expiry: Some(expired),
        ..inline(v(10, 11), b"expired")
    };
    seed(r, &key, &write).await;
    assert_entry(&read(r, &key).await, &write);
}

async fn independent_object_and_upload_session_keys(r: &impl ObjectRegistry) {
    let id = ObjectId::random(context());
    let object = RegistryKey::Object(id.clone());
    let session = RegistryKey::UploadSession(id);

    let marker = entry(v(10, 11), EntryPayload::UploadSessionMarker);
    seed(r, &session, &marker).await;
    assert_not_found(&read(r, &object).await);

    let object_write = inline(v(20, 21), b"object");
    seed(r, &object, &object_write).await;
    assert_entry(&read(r, &session).await, &marker);
    assert_entry(&read(r, &object).await, &object_write);
}

async fn independent_distinct_keys(r: &impl ObjectRegistry) {
    let (a, b) = (object_key(), object_key());
    let write_a = inline(v(10, 11), b"a");
    let write_b = inline(v(10, 11), b"b");
    seed(r, &a, &write_a).await;
    seed(r, &b, &write_b).await;
    assert_entry(&read(r, &a).await, &write_a);
    assert_entry(&read(r, &b).await, &write_b);
}

async fn compare_and_write_applies_to_absent_entry(r: &impl ObjectRegistry) {
    let key = object_key();
    let write = inline(v(10, 11), b"first");
    assert_applied(
        r.compare_and_write(&key, &RegistryRead::NotFound, &write)
            .await,
    );
    assert_entry(&read(r, &key).await, &write);
}

/// An entry that disappears after being read (e.g. garbage collected) accepts any write.
async fn compare_and_write_applies_to_absent_entry_after_stale_read(r: &impl ObjectRegistry) {
    let key = object_key();
    let stale = observed_meta(ObservedVersion::V(v(10, 11)));
    let write = inline(v(20, 21), b"new");
    assert_applied(r.compare_and_write(&key, &stale, &write).await);
    assert_entry(&read(r, &key).await, &write);
}

async fn compare_and_write_replaces_entire_entry(r: &impl ObjectRegistry) {
    // Make sure there's no special payload type that we can't overwrite
    for payload in every_payload() {
        let key = object_key();
        let first = Entry {
            expiry: Some(at(600)),
            ..entry(v(10, 11), payload)
        };
        seed(r, &key, &first).await;

        let observed = read_meta(r, &key).await;
        let marker = entry(v(20, 21), EntryPayload::DeletionMarker);
        assert_applied(r.compare_and_write(&key, &observed, &marker).await);
        assert_entry(&read(r, &key).await, &marker);
    }
}

/// `compare_and_write` predicates compare generations, so expiry updates between the read
/// and the write don't block it.
async fn compare_and_write_applies_when_only_metageneration_changed(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"first")).await;
    let observed = read_meta(r, &key).await;

    let before_update = read_entry(r, &key).await;
    assert_applied(
        r.compare_and_update(&key, &before_update, &set_expiry(v(10, 12), at(600)))
            .await,
    );

    let write = inline(v(20, 21), b"second");
    assert_applied(r.compare_and_write(&key, &observed, &write).await);
    assert_entry(&read(r, &key).await, &write);
}

async fn compare_and_write_rejects_entry_created_after_not_found_read(r: &impl ObjectRegistry) {
    let key = object_key();
    let winner = inline(v(10, 11), b"winner");
    seed(r, &key, &winner).await;

    let loser = inline(v(20, 21), b"loser");
    assert_rejected(
        r.compare_and_write(&key, &RegistryRead::NotFound, &loser)
            .await,
    );
    assert_entry(&read(r, &key).await, &winner);
}

async fn compare_and_write_rejects_changed_generation(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"first")).await;
    let stale = read_meta(r, &key).await;

    // Reuse `11` as metageneration to ensure the failing predicate checks `generation`
    let winner = inline(v(20, 11), b"winner");
    assert_applied(r.compare_and_write(&key, &stale, &winner).await);

    let loser = inline(v(30, 31), b"loser");
    assert_rejected(r.compare_and_write(&key, &stale, &loser).await);
    assert_entry(&read(r, &key).await, &winner);
}

async fn compare_and_write_retry_of_applied_write_is_applied(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"first")).await;
    let observed = read_meta(r, &key).await;

    let write = inline(v(20, 21), b"second");
    assert_applied(r.compare_and_write(&key, &observed, &write).await);
    assert_applied(r.compare_and_write(&key, &observed, &write).await);
    assert_entry(&read(r, &key).await, &write);

    // Retrying the very first write, based on a `NotFound` read, is also applied.
    let fresh = object_key();
    let first = inline(v(10, 11), b"first");
    assert_applied(
        r.compare_and_write(&fresh, &RegistryRead::NotFound, &first)
            .await,
    );
    assert_applied(
        r.compare_and_write(&fresh, &RegistryRead::NotFound, &first)
            .await,
    );
    assert_entry(&read(r, &fresh).await, &first);
}

/// A matching metageneration applies the write even when no generation matches. Never
/// happens in practice since metagenerations are unique to each write.
async fn compare_and_write_applies_when_metageneration_matches_write(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"first")).await;
    let stale = read_meta(r, &key).await;
    assert_applied(
        r.compare_and_write(&key, &stale, &inline(v(30, 21), b"other"))
            .await,
    );

    let write = inline(v(20, 21), b"retry");
    assert_applied(r.compare_and_write(&key, &stale, &write).await);
}

async fn compare_and_write_does_not_confuse_generation_and_metageneration(r: &impl ObjectRegistry) {
    let key = object_key();
    let stored = inline(v(10, 20), b"stored");
    seed(r, &key, &stored).await;

    let observed = observed_meta(ObservedVersion::V(v(20, 10)));
    let write = inline(v(20, 10), b"write");
    assert_rejected(r.compare_and_write(&key, &observed, &write).await);
    assert_entry(&read(r, &key).await, &stored);
}

async fn compare_and_write_retry_after_overwrite_is_rejected(r: &impl ObjectRegistry) {
    let key = object_key();
    let first = inline(v(10, 11), b"first");
    seed(r, &key, &first).await;

    let observed = read_meta(r, &key).await;
    let second = inline(v(20, 21), b"second");
    assert_applied(r.compare_and_write(&key, &observed, &second).await);

    assert_rejected(
        r.compare_and_write(&key, &RegistryRead::NotFound, &first)
            .await,
    );
    assert_entry(&read(r, &key).await, &second);
}

/// A write applied and then updated is rejected on retry, but a re-read shows its
/// generation. Callers rely on this after `Ambiguous` errors.
async fn compare_and_write_retry_after_update_is_rejected(r: &impl ObjectRegistry) {
    let key = object_key();
    let write = inline(v(10, 11), b"first");
    seed(r, &key, &write).await;

    let observed = read_entry(r, &key).await;
    assert_applied(
        r.compare_and_update(&key, &observed, &set_expiry(v(10, 12), at(600)))
            .await,
    );

    assert_rejected(
        r.compare_and_write(&key, &RegistryRead::NotFound, &write)
            .await,
    );
    assert_eq!(
        version_of(&read_meta(r, &key).await).generation,
        write.version.generation
    );
}

/// Ratcheting generations is the caller's job (see `Version::for_write`).
async fn compare_and_write_does_not_enforce_generation_order(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(50, 51), b"first")).await;
    let observed = read_meta(r, &key).await;

    let lower = inline(v(10, 11), b"lower");
    assert_applied(r.compare_and_write(&key, &observed, &lower).await);
    assert_entry(&read(r, &key).await, &lower);
}

/// This test does not ensure that the registry implements its internal check-and-mutate
/// atomically. It's a smoke test that _may_ catch a registry that fails to do so.
async fn compare_and_write_concurrent_writes_apply_once(r: &impl ObjectRegistry) {
    let key = object_key();
    let writes: Vec<_> = (1..=8)
        .map(|i| inline(v(100 + i, 200 + i), b"contender"))
        .collect();
    let results = join_all(
        writes
            .iter()
            .map(|write| r.compare_and_write(&key, &RegistryRead::NotFound, write)),
    )
    .await;

    let winners: Vec<_> = results
        .iter()
        .enumerate()
        .filter_map(|(i, result)| match result {
            Ok(OperationResult::Applied) => Some(i),
            Ok(OperationResult::Rejected) => None,
            Err(error) => panic!("unexpected error: {error:?}"),
        })
        .collect();
    assert_eq!(winners.len(), 1, "{results:?}");
    assert_entry(&read(r, &key).await, &writes[winners[0]]);
}

/// A write and an expiry update based on the same read race. Whichever lands first, the
/// write applies (its generation still matches) and the update can't land on top of it.
///
/// This test does not ensure that the registry implements its internal check-and-mutate
/// atomically. It may incidentally catch a registry that fails to do so.
async fn compare_and_write_wins_race_with_update_from_same_read(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"first")).await;
    let observed_meta = read_meta(r, &key).await;
    let observed = read_entry(r, &key).await;

    let write = inline(v(20, 21), b"second");
    let update = set_expiry(v(10, 12), at(600));
    let (write_result, update_result) = futures::join!(
        r.compare_and_write(&key, &observed_meta, &write),
        r.compare_and_update(&key, &observed, &update),
    );
    assert_applied(write_result);
    assert!(update_result.is_ok(), "{update_result:?}");
    assert_entry(&read(r, &key).await, &write);
}

async fn compare_and_update_applies_when_metageneration_matches(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"payload")).await;
    let observed = read_entry(r, &key).await;

    let update = set_expiry(v(10, 12), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &update).await);

    let after = read(r, &key).await;
    assert_version(&after, update.version);
    assert_eq!(expiry_of(&after), Some(at(600)));
}

/// Expiry updates keep the inline payload and other metadata, but set
/// `Metadata::time_expires` to match the entry's new expiry.
async fn compare_and_update_preserves_inline_payload_and_sets_metadata_expiry(
    r: &impl ObjectRegistry,
) {
    let key = object_key();
    let write = entry(
        v(10, 11),
        EntryPayload::Inline(rich_metadata(), Bytes::from_static(b"keep me")),
    );
    seed(r, &key, &write).await;
    let observed = read_entry(r, &key).await;

    let update = set_expiry(v(10, 12), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &update).await);

    let mut metadata = rich_metadata();
    metadata.time_expires = Some(at(600));
    assert_entry(
        &read(r, &key).await,
        &Entry {
            expiry: Some(at(600)),
            version: update.version,
            payload: EntryPayload::Inline(metadata, Bytes::from_static(b"keep me")),
        },
    );
}

async fn compare_and_update_preserves_each_payload_variant(r: &impl ObjectRegistry) {
    for payload in every_payload() {
        let key = object_key();
        let write = entry(v(10, 11), payload);
        seed(r, &key, &write).await;
        let observed = read_entry(r, &key).await;

        let update = set_expiry(v(10, 12), at(600));
        assert_applied(r.compare_and_update(&key, &observed, &update).await);
        assert_entry(
            &read(r, &key).await,
            &Entry {
                expiry: Some(at(600)),
                version: update.version,
                payload: with_metadata_expiry(&write.payload, at(600)),
            },
        );
    }
}

/// A given expiration policy replaces the stored policy of inline entries. Other payloads
/// store no policy, so it doesn't affect them.
async fn compare_and_update_sets_expiration_policy_on_inline_entries(r: &impl ObjectRegistry) {
    let policy = ExpirationPolicy::TimeToLive(Duration::from_secs(600));
    for payload in every_payload() {
        let key = object_key();
        let write = entry(v(10, 11), payload);
        seed(r, &key, &write).await;
        let observed = read_entry(r, &key).await;

        let update = set_expiry_and_policy(v(10, 12), at(600), policy);
        assert_applied(r.compare_and_update(&key, &observed, &update).await);

        let mut expected = with_metadata_expiry(&write.payload, at(600));
        if let EntryPayload::Inline(metadata, _) = &mut expected {
            metadata.expiration_policy = policy;
        }
        assert_entry(
            &read(r, &key).await,
            &Entry {
                expiry: Some(at(600)),
                version: update.version,
                payload: expected,
            },
        );
    }
}

async fn compare_and_update_retry_of_applied_update_is_applied(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"payload")).await;
    let observed = read_entry(r, &key).await;

    let update = set_expiry(v(10, 12), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &update).await);
    assert_applied(r.compare_and_update(&key, &observed, &update).await);
    assert_version(&read(r, &key).await, update.version);
}

/// A matching metageneration applies the update even when the generation differs. Never
/// happens in practice since metagenerations are unique to each mutation.
async fn compare_and_update_applies_when_metageneration_matches_other_update(
    r: &impl ObjectRegistry,
) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"payload")).await;
    let observed = read_entry(r, &key).await;
    assert_applied(
        r.compare_and_update(&key, &observed, &set_expiry(v(10, 12), at(600)))
            .await,
    );

    let retry = set_expiry(v(20, 12), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &retry).await);
}

/// Only metagenerations are compared, and `update.version` is stored as given.
///
/// Callers may observe that `generation` has changed while trying to apply an
/// update and decide to drop the update but the registry doesn't do that.
async fn compare_and_update_ignores_generation(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"payload")).await;
    let mut observed = read_entry(r, &key).await;
    observed.version = ObservedVersion::V(v(20, 11));

    let update = set_expiry(v(30, 12), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &update).await);
    assert_version(&read(r, &key).await, update.version);
}

async fn compare_and_update_does_not_confuse_generation_and_metageneration(
    r: &impl ObjectRegistry,
) {
    let key = object_key();
    let stored = inline(v(11, 20), b"stored");
    seed(r, &key, &stored).await;
    let mut observed = read_entry(r, &key).await;
    observed.version = ObservedVersion::V(v(20, 11));

    let update = set_expiry(v(20, 11), at(600));
    assert_rejected(r.compare_and_update(&key, &observed, &update).await);
    assert_entry(&read(r, &key).await, &stored);
}

async fn compare_and_update_rejects_changed_metageneration(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"payload")).await;
    let observed = read_entry(r, &key).await;

    let winner = set_expiry(v(10, 12), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &winner).await);

    let loser = set_expiry(v(10, 13), at(1200));
    assert_rejected(r.compare_and_update(&key, &observed, &loser).await);
    let after = read(r, &key).await;
    assert_version(&after, winner.version);
    assert_eq!(expiry_of(&after), Some(at(600)));
}

async fn compare_and_update_rejects_rewritten_entry(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"first")).await;
    let observed = read_entry(r, &key).await;

    let observed_meta = read_meta(r, &key).await;
    let rewrite = inline(v(20, 21), b"second");
    assert_applied(r.compare_and_write(&key, &observed_meta, &rewrite).await);

    assert_rejected(
        r.compare_and_update(&key, &observed, &set_expiry(v(10, 12), at(600)))
            .await,
    );
    assert_entry(&read(r, &key).await, &rewrite);
}

async fn compare_and_update_rejects_absent_entry(r: &impl ObjectRegistry) {
    let key = object_key();
    let stale = observed_object(ObservedVersion::V(v(10, 11)));
    assert_rejected(
        r.compare_and_update(&key, &stale, &set_expiry(v(10, 12), at(600)))
            .await,
    );
    assert_not_found(&read(r, &key).await);
}

/// The registry doesn't check expiry; callers filter expired entries themselves.
async fn compare_and_update_applies_to_expired_entry(r: &impl ObjectRegistry) {
    let key = object_key();
    let expired = Entry {
        expiry: Some(Timestamp::from_unix_secs(1_000_000).unwrap()),
        ..inline(v(10, 11), b"expired")
    };
    seed(r, &key, &expired).await;
    let observed = read_entry(r, &key).await;

    assert_applied(
        r.compare_and_update(&key, &observed, &set_expiry(v(10, 12), at(600)))
            .await,
    );
    assert_eq!(expiry_of(&read(r, &key).await), Some(at(600)));
}

/// The registry stores the patch's expiry as-is, even if it is earlier than the current one.
async fn compare_and_update_stores_expiry_as_given(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"payload")).await;

    let observed = read_entry(r, &key).await;
    assert_applied(
        r.compare_and_update(&key, &observed, &set_expiry(v(10, 12), at(1200)))
            .await,
    );
    assert_eq!(expiry_of(&read(r, &key).await), Some(at(1200)));

    let observed = read_entry(r, &key).await;
    assert_applied(
        r.compare_and_update(&key, &observed, &set_expiry(v(10, 13), at(600)))
            .await,
    );
    assert_eq!(expiry_of(&read(r, &key).await), Some(at(600)));
}

async fn compare_and_update_applies_to_upload_session_keys(r: &impl ObjectRegistry) {
    let key = session_key();
    seed(
        r,
        &key,
        &entry(v(10, 11), EntryPayload::UploadSessionMarker),
    )
    .await;
    let observed = read_entry(r, &key).await;

    let update = set_expiry(v(10, 12), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &update).await);
    assert_version(&read(r, &key).await, update.version);
    assert_not_found(&read(r, &RegistryKey::Object(key.id().clone())).await);
}

/// This test does not ensure that the registry implements its internal check-and-mutate
/// atomically. It's a smoke test that _may_ catch a registry that fails to do so.
async fn compare_and_update_concurrent_updates_apply_once(r: &impl ObjectRegistry) {
    let key = object_key();
    seed(r, &key, &inline(v(10, 11), b"payload")).await;
    let observed = read_entry(r, &key).await;

    let updates: Vec<_> = (1..=8)
        .map(|i| set_expiry(v(10, 100 + i), at(600 + i)))
        .collect();
    let results = join_all(
        updates
            .iter()
            .map(|update| r.compare_and_update(&key, &observed, update)),
    )
    .await;

    let winners: Vec<_> = results
        .iter()
        .enumerate()
        .filter_map(|(i, result)| match result {
            Ok(OperationResult::Applied) => Some(i),
            Ok(OperationResult::Rejected) => None,
            Err(error) => panic!("unexpected error: {error:?}"),
        })
        .collect();
    assert_eq!(winners.len(), 1, "{results:?}");
    let after = read(r, &key).await;
    assert_version(&after, updates[winners[0]].version);
    assert_eq!(expiry_of(&after), Some(at(600 + 1 + winners[0] as u64)));
}

async fn blind_compare_and_write_applies_to_absent_entry(r: &impl ObjectRegistry) {
    let key = object_key();
    let write = inline(v(10, 11), b"blind");
    assert_applied(r.blind_compare_and_write(&key, &write).await);
    assert_entry(&read(r, &key).await, &write);
}

async fn blind_compare_and_write_applies_over_older_generation(r: &impl ObjectRegistry) {
    for payload in every_payload() {
        if matches!(payload, EntryPayload::Redirect(_)) {
            continue;
        }
        let key = object_key();
        seed(r, &key, &entry(v(10, 99), payload)).await;

        let write = inline(v(20, 21), b"blind");
        assert_applied(r.blind_compare_and_write(&key, &write).await);
        assert_entry(&read(r, &key).await, &write);
    }
}

async fn blind_compare_and_write_rejects_newer_generation(r: &impl ObjectRegistry) {
    let key = object_key();
    let newer = inline(v(20, 21), b"newer");
    seed(r, &key, &newer).await;

    assert_rejected(
        r.blind_compare_and_write(&key, &inline(v(10, 99), b"slow clock"))
            .await,
    );
    assert_entry(&read(r, &key).await, &newer);
}

/// Generations must be strictly lower to be replaced by a blind write.
async fn blind_compare_and_write_rejects_equal_generation(r: &impl ObjectRegistry) {
    let key = object_key();
    let stored = inline(v(20, 21), b"stored");
    seed(r, &key, &stored).await;

    assert_rejected(
        r.blind_compare_and_write(&key, &inline(v(20, 99), b"blind"))
            .await,
    );
    assert_entry(&read(r, &key).await, &stored);
}

async fn blind_compare_and_write_rejects_redirect(r: &impl ObjectRegistry) {
    let key = object_key();
    let stored = redirect(v(10, 11));
    seed(r, &key, &stored).await;

    for write in [
        inline(v(20, 21), b"blind"),
        entry(v(30, 31), EntryPayload::DeletionMarker),
        redirect(v(40, 41)),
    ] {
        assert_rejected(r.blind_compare_and_write(&key, &write).await);
    }
    assert_entry(&read(r, &key).await, &stored);
}

async fn blind_compare_and_write_retry_of_applied_write_is_applied(r: &impl ObjectRegistry) {
    let key = object_key();
    let write = inline(v(10, 11), b"blind");
    assert_applied(r.blind_compare_and_write(&key, &write).await);
    assert_applied(r.blind_compare_and_write(&key, &write).await);
    assert_entry(&read(r, &key).await, &write);
}

/// A matching metageneration applies the write even over a newer generation or a
/// redirect. Never happens in practice since metagenerations are unique to each write.
async fn blind_compare_and_write_applies_when_metageneration_matches_other_write(
    r: &impl ObjectRegistry,
) {
    for stored in [inline(v(30, 11), b"stored"), redirect(v(30, 11))] {
        let key = object_key();
        seed(r, &key, &stored).await;
        assert_applied(
            r.blind_compare_and_write(&key, &inline(v(20, 11), b"retry"))
                .await,
        );
    }
}

async fn blind_compare_and_write_retry_after_overwrite_is_rejected(r: &impl ObjectRegistry) {
    let key = object_key();
    let first = inline(v(10, 11), b"first");
    assert_applied(r.blind_compare_and_write(&key, &first).await);

    let second = inline(v(20, 21), b"second");
    assert_applied(r.blind_compare_and_write(&key, &second).await);

    assert_rejected(r.blind_compare_and_write(&key, &first).await);
    assert_entry(&read(r, &key).await, &second);
}

/// A blind write applied and then updated is rejected on retry, but a re-read shows its
/// generation. Callers rely on this after `Ambiguous` errors.
async fn blind_compare_and_write_retry_after_update_is_rejected(r: &impl ObjectRegistry) {
    let key = object_key();
    let write = inline(v(10, 11), b"blind");
    assert_applied(r.blind_compare_and_write(&key, &write).await);

    let observed = read_entry(r, &key).await;
    assert_applied(
        r.compare_and_update(&key, &observed, &set_expiry(v(10, 12), at(600)))
            .await,
    );

    assert_rejected(r.blind_compare_and_write(&key, &write).await);
    assert_eq!(
        version_of(&read_meta(r, &key).await).generation,
        write.version.generation
    );
}

/// A retry takes precedence over the rule against overwriting redirects: the stored
/// redirect is the one this write already stored.
async fn blind_compare_and_write_retry_of_applied_redirect_is_applied(r: &impl ObjectRegistry) {
    let key = object_key();
    let write = redirect(v(10, 11));
    // You wouldn't ordinarily blind-write a redirect but you can and it should still be
    // idempotent.
    assert_applied(r.blind_compare_and_write(&key, &write).await);
    assert_applied(r.blind_compare_and_write(&key, &write).await);
    assert_entry(&read(r, &key).await, &write);

    // Any other blind write still can't replace the redirect.
    assert_rejected(
        r.blind_compare_and_write(&key, &inline(v(20, 21), b"blind"))
            .await,
    );
    assert_entry(&read(r, &key).await, &write);
}

/// Concurrent blind writes leave the highest generation in place, whatever order they
/// land in.
///
/// This test does not ensure that the registry implements its internal check-and-mutate
/// atomically. It may incidentally catch a registry that fails to do so.
async fn blind_compare_and_write_concurrent_writes_keep_highest_generation(
    r: &impl ObjectRegistry,
) {
    let key = object_key();
    // Interleave generations so lower ones may land after higher ones.
    let writes: Vec<_> = [3, 7, 1, 8, 2, 6, 4, 5]
        .into_iter()
        .map(|i| inline(v(100 + i, 200 + i), b"contender"))
        .collect();
    let results = join_all(
        writes
            .iter()
            .map(|write| r.blind_compare_and_write(&key, write)),
    )
    .await;

    for result in &results {
        assert!(result.is_ok(), "{results:?}");
    }
    let highest = writes
        .iter()
        .max_by_key(|write| write.version.generation)
        .unwrap();
    assert_entry(&read(r, &key).await, highest);
}

/// Drives one key through its lifecycle with the `Version` helpers callers use.
async fn scenario_versions_ratchet_through_lifecycle(r: &impl ObjectRegistry) {
    let key = object_key();

    let observed = read_meta(r, &key).await;
    let created = Version::for_write(&observed);
    let write = inline(created, b"created");
    assert_applied(r.compare_and_write(&key, &observed, &write).await);
    assert_entry(&read(r, &key).await, &write);

    let observed = read_entry(r, &key).await;
    let updated = Version::for_update(&observed);
    assert_eq!(updated.generation, created.generation);
    assert!(updated.metageneration > created.metageneration);
    assert_applied(
        r.compare_and_update(&key, &observed, &set_expiry(updated, at(600)))
            .await,
    );

    let observed = read_meta(r, &key).await;
    let overwritten = Version::for_write(&observed);
    assert!(overwritten.generation > updated.generation);
    let write = inline(overwritten, b"overwritten");
    assert_applied(r.compare_and_write(&key, &observed, &write).await);

    let observed = read_meta(r, &key).await;
    let deleted = Version::for_write(&observed);
    assert!(deleted.generation > overwritten.generation);
    let marker = Entry {
        expiry: Some(at(600)),
        ..entry(deleted, EntryPayload::DeletionMarker)
    };
    assert_applied(r.compare_and_write(&key, &observed, &marker).await);

    let observed = read_meta(r, &key).await;
    let recreated = Version::for_write(&observed);
    assert!(recreated.generation > deleted.generation);
    let write = inline(recreated, b"recreated");
    assert_applied(r.compare_and_write(&key, &observed, &write).await);
    assert_entry(&read(r, &key).await, &write);
}

/// A write whose response was lost must not be re-applied by a retry after a delete.
async fn scenario_stale_retry_after_delete_is_rejected(r: &impl ObjectRegistry) {
    let key = object_key();

    let upload = inline(Version::for_write(&RegistryRead::<()>::NotFound), b"upload");
    seed(r, &key, &upload).await;

    let observed = read_meta(r, &key).await;
    let marker = Entry {
        expiry: Some(at(600)),
        ..entry(Version::for_write(&observed), EntryPayload::DeletionMarker)
    };
    assert_applied(r.compare_and_write(&key, &observed, &marker).await);

    assert_rejected(
        r.compare_and_write(&key, &RegistryRead::NotFound, &upload)
            .await,
    );
    assert_entry(&read(r, &key).await, &marker);
}

/// A blind write from a slow clock is rejected; falling back to `compare_and_write` with
/// `Version::for_write` orders it after the stored entry.
async fn scenario_slow_clock_blind_write_falls_back_to_compare_and_write(r: &impl ObjectRegistry) {
    let key = object_key();

    let mut future = TimeBasedId::now();
    for _ in 0..30_000 {
        future = future.bump();
    }
    let stored = inline(
        Version {
            generation: future,
            metageneration: future,
        },
        b"from the future",
    );
    seed(r, &key, &stored).await;

    let blind = inline(Version::now(), b"slow clock");
    assert_rejected(r.blind_compare_and_write(&key, &blind).await);

    let observed = read_meta(r, &key).await;
    let fallback = inline(Version::for_write(&observed), b"slow clock");
    assert!(fallback.version.generation > future);
    assert_applied(r.compare_and_write(&key, &observed, &fallback).await);
    assert_entry(&read(r, &key).await, &fallback);
}

async fn join_completes(r: &impl ObjectRegistry) {
    seed(r, &object_key(), &inline(v(10, 11), b"payload")).await;
    r.join().await;
}

fn legacy_inline() -> EntryPayload<Bytes> {
    EntryPayload::Inline(rich_metadata(), Bytes::from_static(b"legacy"))
}

async fn legacy_entries_read_as_legacy(r: &impl TestRegistry) {
    let key = object_key();
    r.insert_legacy(&key, Some(at(600)), legacy_inline()).await;

    let RegistryRead::Exists(entry) = read(r, &key).await else {
        panic!("expected an entry");
    };
    assert!(
        matches!(entry.version, ObservedVersion::Legacy),
        "{entry:?}"
    );
    assert_eq!(entry.expiry, Some(at(600)));
    assert_eq!(entry.payload, as_stored(&legacy_inline(), Some(at(600))));
    assert_inline_expiry(&entry);

    assert!(matches!(
        read_meta(r, &key).await,
        RegistryRead::Exists(Entry {
            version: ObservedVersion::Legacy,
            ..
        })
    ));
}

async fn legacy_compare_and_write_applies_after_any_read(r: &impl TestRegistry) {
    for observed in [
        RegistryRead::NotFound,
        observed_meta(ObservedVersion::Legacy),
        observed_meta(ObservedVersion::V(v(10, 11))),
    ] {
        let key = object_key();
        r.insert_legacy(&key, None, legacy_inline()).await;

        let write = inline(v(20, 21), b"versioned");
        assert_applied(r.compare_and_write(&key, &observed, &write).await);
        assert_entry(&read(r, &key).await, &write);
    }
}

/// Two writers that both read a legacy entry race: once the first stores a versioned
/// entry, the second's `Legacy` read (generation `ZERO`) no longer matches.
async fn legacy_compare_and_write_rejects_after_concurrent_versioned_write(r: &impl TestRegistry) {
    let key = object_key();
    r.insert_legacy(&key, None, legacy_inline()).await;
    let observed = read_meta(r, &key).await;

    let winner = inline(v(20, 21), b"winner");
    assert_applied(r.compare_and_write(&key, &observed, &winner).await);

    let loser = inline(v(30, 31), b"loser");
    assert_rejected(r.compare_and_write(&key, &observed, &loser).await);
    assert_entry(&read(r, &key).await, &winner);
}

/// A legacy entry replaced with a versioned one after the read rejects an update based on
/// the `Legacy` read (metageneration `ZERO`).
async fn legacy_compare_and_update_rejects_after_concurrent_versioned_write(r: &impl TestRegistry) {
    let key = object_key();
    r.insert_legacy(&key, None, legacy_inline()).await;
    let observed_meta = read_meta(r, &key).await;
    let observed = read_entry(r, &key).await;

    let rewrite = inline(v(20, 21), b"versioned");
    assert_applied(r.compare_and_write(&key, &observed_meta, &rewrite).await);

    let update = set_expiry(Version::for_update(&observed), at(600));
    assert_rejected(r.compare_and_update(&key, &observed, &update).await);
    assert_entry(&read(r, &key).await, &rewrite);
}

/// A legacy entry whose expiry was updated has generation `ZERO`, which a `Legacy` read
/// still matches.
async fn legacy_compare_and_write_applies_to_patched_entry_after_legacy_read(
    r: &impl TestRegistry,
) {
    let key = object_key();
    r.insert_legacy(&key, None, legacy_inline()).await;
    let observed_meta = read_meta(r, &key).await;

    let observed = read_entry(r, &key).await;
    let update = set_expiry(Version::for_update(&observed), at(600));
    assert_eq!(update.version.generation, TimeBasedId::ZERO);
    assert_applied(r.compare_and_update(&key, &observed, &update).await);

    let write = inline(v(20, 21), b"versioned");
    assert_applied(r.compare_and_write(&key, &observed_meta, &write).await);
    assert_entry(&read(r, &key).await, &write);
}

async fn legacy_compare_and_write_rejects_patched_entry_after_versioned_read(
    r: &impl TestRegistry,
) {
    let key = object_key();
    r.insert_legacy(&key, None, legacy_inline()).await;
    let observed = read_entry(r, &key).await;
    let update = set_expiry(Version::for_update(&observed), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &update).await);

    let stale = observed_meta(ObservedVersion::V(v(10, 11)));
    assert_rejected(
        r.compare_and_write(&key, &stale, &inline(v(20, 21), b"versioned"))
            .await,
    );
    assert_version(&read(r, &key).await, update.version);
}

async fn legacy_compare_and_update_applies_after_legacy_read(r: &impl TestRegistry) {
    let key = object_key();
    r.insert_legacy(&key, None, legacy_inline()).await;
    let observed = read_entry(r, &key).await;

    let update = set_expiry(Version::for_update(&observed), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &update).await);
    assert_entry(
        &read(r, &key).await,
        &Entry {
            expiry: Some(at(600)),
            version: update.version,
            payload: with_metadata_expiry(&legacy_inline(), at(600)),
        },
    );
}

/// The trait applies updates to stored entries without CAS fields regardless of `observed`.
async fn legacy_compare_and_update_applies_after_any_read(r: &impl TestRegistry) {
    let key = object_key();
    r.insert_legacy(&key, None, legacy_inline()).await;

    let stale = observed_object(ObservedVersion::V(v(10, 11)));
    let update = set_expiry(v(10, 12), at(600));
    assert_applied(r.compare_and_update(&key, &stale, &update).await);
    assert_version(&read(r, &key).await, update.version);
}

async fn legacy_compare_and_update_retry_is_applied(r: &impl TestRegistry) {
    let key = object_key();
    r.insert_legacy(&key, None, legacy_inline()).await;
    let observed = read_entry(r, &key).await;

    let update = set_expiry(Version::for_update(&observed), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &update).await);
    assert_applied(r.compare_and_update(&key, &observed, &update).await);
    assert_version(&read(r, &key).await, update.version);
}

async fn legacy_compare_and_update_rejects_second_update_from_same_read(r: &impl TestRegistry) {
    let key = object_key();
    r.insert_legacy(&key, None, legacy_inline()).await;
    let observed = read_entry(r, &key).await;

    let winner = set_expiry(Version::for_update(&observed), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &winner).await);

    let loser = set_expiry(Version::for_update(&observed), at(1200));
    assert_ne!(loser.version, winner.version);
    assert_rejected(r.compare_and_update(&key, &observed, &loser).await);
    assert_version(&read(r, &key).await, winner.version);
}

async fn legacy_blind_compare_and_write_applies_over_inline(r: &impl TestRegistry) {
    let key = object_key();
    r.insert_legacy(&key, None, legacy_inline()).await;

    let write = inline(v(10, 11), b"blind");
    assert_applied(r.blind_compare_and_write(&key, &write).await);
    assert_entry(&read(r, &key).await, &write);
}

async fn legacy_blind_compare_and_write_rejects_redirect(r: &impl TestRegistry) {
    let key = object_key();
    let target = ObjectId::random(context());
    r.insert_legacy(&key, None, EntryPayload::Redirect(target.clone()))
        .await;

    assert_rejected(
        r.blind_compare_and_write(&key, &inline(v(10, 11), b"blind"))
            .await,
    );
    assert_eq!(read(r, &key).await.redirect_target(), Some(&target));
}

async fn legacy_blind_compare_and_write_applies_over_patched_entry(r: &impl TestRegistry) {
    let key = object_key();
    r.insert_legacy(&key, None, legacy_inline()).await;
    let observed = read_entry(r, &key).await;
    let update = set_expiry(Version::for_update(&observed), at(600));
    assert_applied(r.compare_and_update(&key, &observed, &update).await);

    let write = inline(v(10, 11), b"blind");
    assert_applied(r.blind_compare_and_write(&key, &write).await);
    assert_entry(&read(r, &key).await, &write);
}
