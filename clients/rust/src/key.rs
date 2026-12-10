/// A key that uniquely identifies an Object within a usecase and scopes.
pub type ObjectKey = String;

/// Generates a random key for an upload that doesn't set one.
///
/// Uses a hyphenated UUIDv4, the same format the server generates for keyless uploads. Generating
/// the key on the client turns the upload into an idempotent `PUT`, so a retry overwrites the same
/// object instead of creating a new one.
pub(crate) fn generate_key() -> ObjectKey {
    uuid::Uuid::new_v4().to_string()
}
