//! Definitions for object identifiers, including usecases and scopes.
//!
//! This module contains types to define and manage object identifiers:
//!
//!  - [`ObjectId`] is the main identifier type for objects, consisting of a usecase, scopes, and a
//!    key. Every object stored in the object store has a unique `ObjectId`.
//!  - [`Scope`] and [`Scopes`] define hierarchical scopes for objects, which are part of the
//!    `ObjectId`.
//!
//! ## Usecases
//!
//! A usecase (sometimes called a "product") is a top-level namespace like
//! `"attachments"` or `"debug-files"`. It groups related objects and can have
//! usecase-specific server configuration (rate limits, killswitches, etc.).
//! [`Usecase`] validates the name when it is constructed or deserialized.
//!
//! ## Scopes
//!
//! [`Scopes`] are ordered key-value pairs that
//! form a hierarchy within a usecase — for example,
//! `organization=17, project=42`. They serve as both an organizational structure
//! and an authorization boundary. See the
//! [`objectstore-types` docs](objectstore_types) for details on scope validation
//! and formatting.
//!
//! ## Storage paths
//!
//! An [`ObjectId`] is converted to a storage path for backends via
//! [`ObjectId::as_storage_path`]:
//!
//! ```text
//! {usecase}/{scope1_key}.{scope1_value}/{scope2_key}.{scope2_value}/objects/{key}
//! ```
//!
//! For example: `attachments/org.17/project.42/objects/abc123`
//!
//! The `objects` segment is the [`Namespace`] of the path. Backends keep internal entries for an
//! ID, such as resumable upload markers, in other namespaces so they never collide with objects.
//! An [`AsStoragePath`] carries its namespace, so consumers like the
//! [`ChangeStream`](crate::change_stream::ChangeStream) can tell the two apart.

use std::fmt;

use objectstore_types::scope::{Scope, Scopes};
use objectstore_types::usecase::Usecase;

/// The fixed path segment that separates scopes from the object key in storage paths.
const KEY_DELIMITER: &str = "objects";

/// Defines where an object, or batch of objects, belongs within the object store.
///
/// This is part of the full object identifier for single objects, see [`ObjectId`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ObjectContext {
    /// The usecase, or "product" this object belongs to.
    ///
    /// This can be defined on-the-fly by the client, but special server logic
    /// (such as the concrete backend/bucket) can be tied to this as well.
    pub usecase: Usecase,

    /// The scopes of the object, used for compartmentalization and authorization.
    ///
    /// Scopes are hierarchical key-value pairs that act as containers for objects. The first,
    /// top-level scope can contain sub scopes, like a structured nested folder system. As such,
    /// scopes are used for isolation and access authorization.
    ///
    /// # Ordering
    ///
    /// Note that the order of scopes matters! For example, `organization=17,project=42` indicates
    /// that project _42_ is part of organization _17_. If an object were created with these scopes
    /// reversed, it counts as a different object.
    ///
    /// Not every object within a usecase needs to have the same scopes. It is perfectly valid to
    /// create objects with disjunct or a subset of scopes. However, by convention, we recommend to
    /// use the same scopes for all objects within a usecase where possible.
    ///
    /// # Creation
    ///
    /// To create scopes, collect from an iterator of [`Scope`]s. Since scopes must be validated,
    /// you must use [`Scope::create`] to create them:
    ///
    /// ```
    /// use objectstore_service::id::ObjectContext;
    /// use objectstore_types::scope::{Scope, Scopes};
    ///
    /// let object_id = ObjectContext {
    ///     usecase: "my_usecase".parse().unwrap(),
    ///     scopes: Scopes::from_iter([
    ///         Scope::create("organization", "17").unwrap(),
    ///         Scope::create("project", "42").unwrap(),
    ///     ]),
    /// };
    /// ```
    pub scopes: Scopes,
}

/// The fully qualified identifier of an object.
///
/// This consists of a usecase and the scopes, which make up the object's context and define where
/// the object belongs within objectstore, as well as the unique key within the context.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ObjectId {
    /// The usecase and scopes this object belongs to.
    pub context: ObjectContext,

    /// This key uniquely identifies the object within its usecase and scopes.
    ///
    /// Note that keys can be reused across different contexts. Only in combination with the context
    /// a key makes a unique identifier.
    ///
    /// Keys can be assigned by the service. For this, use [`ObjectId::random`].
    pub key: ObjectKey,
}

/// A key that uniquely identifies an object within its usecase and scopes.
pub type ObjectKey = String;

impl ObjectId {
    /// Creates a new `ObjectId` with the given `context` and `key`.
    pub fn new(context: ObjectContext, key: String) -> Self {
        Self::optional(context, Some(key))
    }

    /// Creates a new `ObjectId` from all of its parts.
    pub fn from_parts(usecase: Usecase, scopes: Scopes, key: String) -> Self {
        Self::new(ObjectContext { usecase, scopes }, key)
    }

    /// Creates a unique `ObjectId` with a random key.
    ///
    /// This can be used when creating an object with a server-generated key.
    pub fn random(context: ObjectContext) -> Self {
        Self::optional(context, None)
    }

    /// Creates a new `ObjectId`, generating a key if none is provided.
    ///
    /// This creates a unique key like [`ObjectId::random`] if no `key` is provided, or otherwise
    /// uses the provided `key`.
    pub fn optional(context: ObjectContext, key: Option<String>) -> Self {
        Self {
            context,
            key: key.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        }
    }

    /// Parses an `ObjectId` from a storage path produced by [`ObjectId::as_storage_path`].
    ///
    /// Returns `None` if the path is not a valid storage path. The inverse of
    /// `as_storage_path().to_string()`: parsing that string back must yield an
    /// equivalent `ObjectId`.
    pub fn from_storage_path(path: &str) -> Option<Self> {
        // Split off the usecase (everything before the first `/`).
        let (usecase, mut rest) = path.split_once('/')?;
        let usecase = Usecase::new(usecase).ok()?;

        let mut scopes_vec = Vec::new();
        loop {
            let (segment, after) = rest.split_once('/')?;
            rest = after;

            if segment == KEY_DELIMITER {
                break;
            }

            let (name, value) = segment.split_once('.')?;
            scopes_vec.push(Scope::create(name, value).ok()?);
        }

        match rest {
            "" => None,
            key => Some(ObjectId {
                context: ObjectContext {
                    usecase,
                    scopes: Scopes::from_iter(scopes_vec),
                },
                key: key.to_owned(),
            }),
        }
    }

    /// Returns the key of the object.
    ///
    /// See [`key`](field@ObjectId::key) for more information.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns the context of the object.
    ///
    /// See [`context`](field@ObjectId::context) for more information.
    pub fn context(&self) -> &ObjectContext {
        &self.context
    }

    /// Returns the usecase of the object.
    ///
    /// See [`ObjectContext::usecase`] for more information.
    pub fn usecase(&self) -> &Usecase {
        &self.context.usecase
    }

    /// Returns the scopes of the object.
    ///
    /// See [`ObjectContext::scopes`] for more information.
    pub fn scopes(&self) -> &Scopes {
        &self.context.scopes
    }

    /// Returns an iterator over all scopes of the object.
    ///
    /// See [`ObjectContext::scopes`] for more information.
    pub fn iter_scopes(&self) -> impl Iterator<Item = &Scope> {
        self.context.scopes.iter()
    }

    /// Returns the path of this object in the [`Namespace::Objects`] namespace.
    ///
    /// This will format a hierarchical path in the format
    /// `{usecase}/{scope1.key}.{scope1.value}/.../objects/{key}` that is intended to be used by
    /// backends to reference the object in a storage system.
    pub fn as_storage_path(&self) -> AsStoragePath<'_> {
        AsStoragePath {
            id: self,
            namespace: Namespace::Objects,
        }
    }

    /// Returns the path of this ID in the internal [`Namespace::Uploads`] namespace.
    pub(crate) fn as_upload_path(&self) -> AsStoragePath<'_> {
        AsStoragePath {
            id: self,
            namespace: Namespace::Uploads,
        }
    }
}

/// A storage namespace within an object context.
///
/// Every [`ObjectId`] can be placed in any namespace. Paths in different namespaces never collide,
/// so a backend can keep internal bookkeeping for an ID next to, but separate from, the object
/// itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Namespace {
    /// Objects as clients see them. See [`ObjectId::as_storage_path`].
    Objects,
    /// Internal markers for ongoing resumable uploads.
    Uploads,
}

impl Namespace {
    /// Returns the path segment that separates scopes from the key in this namespace.
    pub fn as_str(self) -> &'static str {
        match self {
            Namespace::Objects => KEY_DELIMITER,
            Namespace::Uploads => "uploads",
        }
    }
}

impl fmt::Display for Namespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The location of an [`ObjectId`] within one [`Namespace`] of a storage backend.
///
/// Formats as `{usecase}/{scopes}/{namespace}/{key}`. [`ObjectId::as_storage_path`] returns the
/// path of the object itself. A [`ChangeStream`](crate::change_stream::ChangeStream) receives
/// one to learn exactly which entry a backend touched.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AsStoragePath<'a> {
    id: &'a ObjectId,
    namespace: Namespace,
}

impl<'a> AsStoragePath<'a> {
    /// Returns the ID this path was derived from.
    pub fn id(&self) -> &'a ObjectId {
        self.id
    }

    /// Returns the namespace this path points into.
    pub fn namespace(&self) -> Namespace {
        self.namespace
    }
}

impl fmt::Display for AsStoragePath<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/", self.id.context.usecase)?;
        if !self.id.context.scopes.is_empty() {
            write!(f, "{}/", self.id.context.scopes.as_storage_path())?;
        }
        write!(f, "{}/{}", self.namespace, self.id.key)
    }
}

/// Serializes an [`ObjectId`] as its storage path string.
///
/// `ObjectId` does not implement `Serialize` or `Deserialize` itself. Use this module on a field
/// to encode it with [`ObjectId::as_storage_path`] and decode it with
/// [`ObjectId::from_storage_path`]:
///
/// ```ignore
/// #[derive(Serialize, Deserialize)]
/// struct Example {
///     #[serde(with = "crate::id::serde_storage_path")]
///     id: ObjectId,
/// }
/// ```
///
/// Deserialization fails if the string is not a valid storage path.
pub(crate) mod serde_storage_path {
    use serde::{Deserialize, Deserializer, Serializer, de};

    use super::ObjectId;

    /// Serializes `id` as the string form of [`ObjectId::as_storage_path`].
    pub fn serialize<S: Serializer>(id: &ObjectId, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&id.as_storage_path())
    }

    /// Deserializes an [`ObjectId`] from a storage path string.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<ObjectId, D::Error> {
        let path = String::deserialize(deserializer)?;
        ObjectId::from_storage_path(&path)
            .ok_or_else(|| de::Error::custom("invalid object storage path"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_storage_path() {
        let object_id = ObjectId {
            context: ObjectContext {
                usecase: "testing".parse().unwrap(),
                scopes: Scopes::from_iter([
                    Scope::create("org", "12345").unwrap(),
                    Scope::create("project", "1337").unwrap(),
                ]),
            },
            key: "foo/bar".to_string(),
        };

        let path = object_id.as_storage_path().to_string();
        assert_eq!(path, "testing/org.12345/project.1337/objects/foo/bar");
    }

    #[test]
    fn test_storage_path_empty_scopes() {
        let object_id = ObjectId {
            context: ObjectContext {
                usecase: "testing".parse().unwrap(),
                scopes: Scopes::empty(),
            },
            key: "foo/bar".to_string(),
        };

        let path = object_id.as_storage_path().to_string();
        assert_eq!(path, "testing/objects/foo/bar");
    }

    #[test]
    fn test_storage_path_roundtrip() {
        let cases = [
            // Multiple scopes
            ObjectId {
                context: ObjectContext {
                    usecase: "attachments".parse().unwrap(),
                    scopes: Scopes::from_iter([
                        Scope::create("org", "17").unwrap(),
                        Scope::create("project", "42").unwrap(),
                    ]),
                },
                key: "abc-123-def".to_string(),
            },
            // No scopes
            ObjectId {
                context: ObjectContext {
                    usecase: "debug-files".parse().unwrap(),
                    scopes: Scopes::empty(),
                },
                key: "simple-key".to_string(),
            },
            // Key containing slashes
            ObjectId {
                context: ObjectContext {
                    usecase: "testing".parse().unwrap(),
                    scopes: Scopes::from_iter([Scope::create("org", "12345").unwrap()]),
                },
                key: "foo/bar/baz".to_string(),
            },
            // Single scope
            ObjectId {
                context: ObjectContext {
                    usecase: "replays".parse().unwrap(),
                    scopes: Scopes::from_iter([Scope::create("org", "99").unwrap()]),
                },
                key: "some-uuid-key".to_string(),
            },
        ];

        for id in &cases {
            let path = id.as_storage_path().to_string();
            let parsed = ObjectId::from_storage_path(&path)
                .unwrap_or_else(|| panic!("failed to parse '{path}'"));
            assert_eq!(&parsed, id, "roundtrip failed for path '{path}'");
        }
    }

    #[test]
    fn test_from_storage_path_invalid() {
        // Invalid usecase names must not bypass validation through storage paths.
        for name in ["", "_", "ab", "test.name", "café", &"a".repeat(65)] {
            assert!(ObjectId::from_storage_path(&format!("{name}/objects/key")).is_none());
        }
        // Missing "objects" segment
        assert!(ObjectId::from_storage_path("usecase/org.17/mykey").is_none());
        // Empty path
        assert!(ObjectId::from_storage_path("").is_none());
        // Only "objects" with no key
        assert!(ObjectId::from_storage_path("usecase/objects").is_none());
        // Invalid scope (missing dot)
        assert!(ObjectId::from_storage_path("usecase/noscope/objects/key").is_none());
    }
}
