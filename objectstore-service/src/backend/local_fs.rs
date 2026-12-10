//! Local filesystem backend for development and testing.
//!
//! Stores each object as one file below the configured root directory. The file holds the
//! object's metadata as a single JSON line, followed by the raw payload.
//!
//! ## Layout
//!
//! ```text
//! {root}/
//! ├── {usecase}/{scopes}/objects/{key}.obj   object files
//! ├── .uploads/{upload_id}                   in-progress resumable uploads
//! └── .locks/{xx}/{yy}                       lock slots
//! ```
//!
//! Internal directories start with `.`, which usecase names cannot contain, so they never collide
//! with objects.
//!
//! Each scope becomes one directory level named `{name}.{value}`, in scope order. Objects without
//! scopes are stored directly under `{usecase}/objects/`.
//!
//! Each `/`-separated segment of the key becomes one directory level, and the last segment gets a
//! `.obj` suffix. Segments are [encoded](#key-encoding) first. For example, the key `docs/report`
//! in usecase `attachments` with scopes `org=17;project=42` is stored at
//! `attachments/org.17/project.42/objects/docs/report.obj`. Because of the suffix, keys like `a`
//! and `a/b` can coexist.
//!
//! ### Key encoding
//!
//! Key segments are stored mostly verbatim, so that paths stay readable. To keep every key inside
//! the root and every key mapped to a distinct path, these characters are percent-encoded as
//! `%XX`:
//!
//! - `%` itself and ASCII control characters, including NUL.
//! - Characters reserved on Windows: `\ < > : " | ? *`.
//! - A `.` at the start of a segment, so no segment is `.` or `..`, or a hidden file.
//! - A `.` or space at the end of a segment, which Windows would strip.
//! - The `.` of a trailing `.obj` (in any case), so no directory looks like an object file.
//!
//! Empty segments, such as in `a//b`, are stored as `%`.
//!
//! ## Concurrency
//!
//! Complete object files are published by atomically renaming same-directory drafts, so readers
//! observe either the previous or next complete file. Unpublished drafts are removed automatically
//! when dropped.
//!
//! Deleting an object also removes its directories while they are empty. This is not synchronized
//! with writers: directory removal only succeeds on empty directories, and writers recreate a
//! directory removed before they placed their file in it.
//!
//! To avoid races on metadata, expiry, and upload updates, this backend uses locks placed under
//! `.locks/` to synchronize mutations across backend instances and cooperating processes. The first
//! two bytes of the BLAKE3 hash of an object's storage path select one of 65,536 permanent lock
//! slots under `.locks/<first byte>/<second byte>` (lowercase hexadecimal). An object and all of its
//! resumable uploads share the same lock.
//!
//! Shared filesystems are supported only when locks propagate across the cluster, pathname
//! visibility is coherent, and rename is atomic.
//!
//! ## Limitations
//!
//! - Keys that differ only in case or Unicode normalization collide on filesystems that ignore
//!   those differences, such as the macOS default.
//! - Each encoded key segment must fit the filesystem's file name limit, typically 255 bytes.
//! - Windows additionally rejects reserved device names such as `CON` or `NUL`. These are stored
//!   unescaped.
//!
//! ## Permissions
//!
//! Newly created files and directories are owner-only on Unix (0600 and 0700 respectively,
//! further restricted by umask). Existing paths retain their permissions.

use std::fs::File;
use std::io;
use std::mem::DropGuard;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;

use futures_util::StreamExt;
use objectstore_types::metadata::Metadata;
use objectstore_types::range::ByteRange;
use objectstore_types::resumable::UploadProgress;
use objectstore_types::time::Timestamp;
use tokio::fs::OpenOptions;
use tokio::io::{
    AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader, BufWriter,
};
use tokio::sync::Semaphore;
use tokio_util::io::{ReaderStream, StreamReader};
use uuid::Uuid;

use crate::backend::common::{
    self, Backend, DeleteResponse, ExpiryUpdate, GetResponse, PutResponse, SetExpiryResponse,
};
use crate::change_stream::{
    ChangeStream, ChangeStreamFactory, CostTrackerStreamConfig, RecordOrder, flush_change_stream,
};
use crate::error::{Error, ErrorKind, Result, ResultExt as _};
use crate::id::ObjectId;
use crate::resumable::{BackendToken, Session};
use crate::stream::{self, ClientStream};

/// Number of times [`DraftDirectory::run`] creates the directories before giving up.
const MAX_DIRECTORY_ATTEMPTS: usize = 3;

/// Options for owner-only files on Unix, further restricted by umask.
fn file_options() -> std::fs::OpenOptions {
    let mut options = std::fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    options
}

/// Directory below the usecase and scopes that holds the object files.
const OBJECTS_DIR: &str = "objects";

/// Encoded form of an empty key segment, which escaping can never produce otherwise.
const EMPTY_KEY_SEGMENT: &str = "%";

/// Suffix appended to the last key segment to form an object's file name.
///
/// [`encode_key`] escapes the `.` of a trailing `.obj` in any case, so encoded segments never end
/// in this suffix. Object files therefore never collide with directories of keys nested below them.
const OBJECT_FILE_SUFFIX: &str = ".obj";

/// Encodes an object key into a relative path of safe directory and file names.
///
/// Each `/`-separated segment becomes one path component, and the last one gets
/// [`OBJECT_FILE_SUFFIX`]. See the [module documentation](self#key-encoding) for the escaping rules.
fn encode_key(key: &str) -> String {
    let mut encoded = String::with_capacity(key.len() + OBJECT_FILE_SUFFIX.len());
    for (segment_index, segment) in key.split('/').enumerate() {
        if segment_index > 0 {
            encoded.push('/');
        }
        if segment.is_empty() {
            encoded.push_str(EMPTY_KEY_SEGMENT);
            continue;
        }

        // Matched case-insensitively, since case-insensitive filesystems would treat them the same.
        let suffix_start = segment
            .len()
            .checked_sub(OBJECT_FILE_SUFFIX.len())
            .filter(|&start| {
                segment.as_bytes()[start..].eq_ignore_ascii_case(OBJECT_FILE_SUFFIX.as_bytes())
            });

        let last_index = segment.len() - 1;
        for (index, c) in segment.char_indices() {
            let escape = match c {
                '%' | '\\' | '<' | '>' | ':' | '"' | '|' | '?' | '*' => true,
                // Windows strips trailing dots and spaces, which would merge `a.` into `a`.
                '.' => index == 0 || index == last_index || Some(index) == suffix_start,
                ' ' => index == last_index,
                c => c.is_ascii_control(),
            };
            if escape {
                // `escape` is only true for ASCII characters, so `c as u8` is lossless.
                encoded.push_str(percent_encoding::percent_encode_byte(c as u8));
            } else {
                encoded.push(c);
            }
        }
    }
    encoded.push_str(OBJECT_FILE_SUFFIX);
    encoded
}

/// Builder for owner-only directories on Unix that leaves existing permissions unchanged.
fn directory_builder() -> std::fs::DirBuilder {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder
}

/// Creates owner-only directories on Unix without changing existing permissions.
async fn create_directories(path: &Path) -> io::Result<()> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || directory_builder().create(path))
        .await
        .map_err(io::Error::other)?
}

/// Removes the directories of a deleted object below `root` as long as they are empty.
///
/// Runs [`remove_empty_directories_sync`] on the blocking thread pool.
async fn remove_empty_directories(root: &Path, object_path: &Path) {
    let root = root.to_path_buf();
    let object_path = object_path.to_path_buf();
    let task = tokio::task::spawn_blocking(move || {
        remove_empty_directories_sync(&root, &object_path);
    });

    // A leftover empty directory is harmless, so a failed cleanup must not fail the delete.
    let _ = task.await;
}

/// Removes the directories of an object below `root` as long as they are empty.
///
/// Stops at the first directory that cannot be removed, typically because it still holds other
/// objects. Removal is atomic and only succeeds on empty directories, so this never races with
/// stored objects. Writers handle directories removed under them with [`DraftDirectory::run`].
fn remove_empty_directories_sync(root: &Path, object_path: &Path) {
    let mut object_dirs = object_path
        .ancestors()
        .skip(1)
        .take_while(|dir| *dir != root && dir.starts_with(root));

    // A leftover empty directory is harmless, so cleanup ignores failures.
    let _ = object_dirs.try_for_each(std::fs::remove_dir);
}

/// Configuration for [`LocalFsBackend`].
///
/// Stores objects as files on the local filesystem. Suitable for development, testing,
/// and single-server deployments.
///
/// # Example
///
/// ```yaml
/// storage:
///   type: filesystem
///   path: /data
/// ```
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct FileSystemConfig {
    /// Directory path for storing objects.
    ///
    /// The directory will be created if it doesn't exist. Relative paths are resolved from
    /// the server's working directory.
    ///
    /// # Default
    ///
    /// `"data"` (relative to the server's working directory)
    ///
    /// # Environment Variables
    ///
    /// - `OS__STORAGE__TYPE=filesystem`
    /// - `OS__STORAGE__PATH=/path/to/storage`
    pub path: PathBuf,

    /// Reports what this backend stores, for per-usecase cost attribution.
    ///
    /// # Default
    ///
    /// `None`, which disables reporting for this backend.
    ///
    /// # Environment Variables
    ///
    /// - `OS__STORAGE__COGS__SHARED_RESOURCE_ID=filesystem_objectstore`
    /// - `OS__STORAGE__COGS__SAMPLE_RATE=1.0` (optional)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cogs: Option<CostTrackerStreamConfig>,
}

/// Local filesystem backend for development and testing.
#[derive(Debug)]
pub struct LocalFsBackend {
    path: PathBuf,
    locks: ObjectLocks,

    change_stream: Arc<dyn ChangeStream>,
}

impl LocalFsBackend {
    /// Creates a new [`LocalFsBackend`] rooted at the directory in `config`.
    pub fn new(config: FileSystemConfig, streams: &ChangeStreamFactory) -> Self {
        let FileSystemConfig { path, cogs } = config;
        let locks = ObjectLocks::new(&path);
        Self {
            path,
            locks,
            change_stream: streams.build(cogs.as_ref()),
        }
    }

    /// Returns the filesystem path for the given object ID.
    ///
    /// See the [module documentation](self) for the layout.
    fn path(&self, id: &ObjectId) -> PathBuf {
        let mut path = self.path.join(id.usecase().as_str());
        if !id.scopes().is_empty() {
            // Scopes are `/`-separated, so each one becomes its own directory.
            path.push(id.scopes().as_storage_path().to_string());
        }
        path.push(OBJECTS_DIR);
        path.push(encode_key(id.key()));
        path
    }

    fn upload_path(&self, upload_id: Uuid) -> PathBuf {
        self.path.join(".uploads").join(upload_id.to_string())
    }
}

#[async_trait::async_trait]
impl Backend for LocalFsBackend {
    fn name(&self) -> &'static str {
        "local-fs"
    }

    #[tracing::instrument(level = "debug", fields(?id), skip_all)]
    async fn put_object(
        &self,
        id: &ObjectId,
        metadata: &Metadata,
        stream: ClientStream,
        _access_time: Timestamp,
    ) -> Result<PutResponse> {
        let path = self.path(id);
        objectstore_log::debug!(path=%path.display(), "Writing to local_fs backend");
        self.change_stream
            .begin_write(
                id.as_storage_path(),
                RecordOrder::WriteOnce,
                metadata.time_expires,
            )
            .await?;

        let mut draft = Draft::create(&self.path, &path, metadata).await?;
        let mut reader = pin!(StreamReader::new(stream));
        let payload_size = tokio::io::copy(&mut reader, draft.writer())
            .await
            .map_err(|e| match stream::unpack_client_error(&e) {
                Some(ce) => Error::from(ce),
                None => Error::with_context(
                    ErrorKind::BackendFailure,
                    "writing local-fs object payload",
                    e,
                ),
            })?;

        let stored_size = draft.preamble_len() + payload_size;

        draft.prepare().await?;
        let _guard = self.locks.acquire(id).await?;
        draft.publish().await?;

        self.change_stream
            .commit_write(
                id.as_storage_path(),
                RecordOrder::WriteOnce,
                stored_size,
                metadata.time_expires,
            )
            .await;

        Ok(())
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn get_object(
        &self,
        id: &ObjectId,
        access_time: Timestamp,
        range: Option<ByteRange>,
    ) -> Result<GetResponse> {
        objectstore_log::debug!("Reading from local_fs backend");
        let path = self.path(id);
        let Some(object) = ObjectFile::try_open(&path, access_time).await? else {
            objectstore_log::debug!("Object not found");
            return Ok(None);
        };
        let ObjectFile {
            metadata,
            preamble_len,
            payload_size,
            mut reader,
        } = object;

        let (content_range, stream) = match range {
            Some(byte_range) => {
                let content_range =
                    byte_range
                        .resolve(payload_size)
                        .ok_or(ErrorKind::RangeNotSatisfiable {
                            total: payload_size,
                        })?;
                let payload_start = preamble_len + content_range.start;
                reader
                    .seek(std::io::SeekFrom::Start(payload_start))
                    .await
                    .context(ErrorKind::BackendFailure, "seeking local-fs object payload")?;
                let limited = reader.take(content_range.len());
                (Some(content_range), ReaderStream::new(limited).boxed())
            }
            None => (None, ReaderStream::new(reader).boxed()),
        };
        Ok(Some((metadata, content_range, stream)))
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn set_expiry(
        &self,
        id: &ObjectId,
        target: ExpiryUpdate,
        access_time: Timestamp,
    ) -> Result<SetExpiryResponse> {
        let _guard = self.locks.acquire(id).await?;

        let path = self.path(id);
        let Some(object) = ObjectFile::try_open(&path, access_time).await? else {
            return Ok(SetExpiryResponse::NotFound);
        };
        let ObjectFile {
            mut metadata,
            mut reader,
            ..
        } = object;

        let Some(current_expiry) = metadata.time_expires else {
            return Ok(SetExpiryResponse::Rejected);
        };
        let Some(expire_at) = target.resolve(metadata.time_created, access_time)? else {
            return Ok(SetExpiryResponse::Rejected);
        };
        if current_expiry >= expire_at {
            return Ok(SetExpiryResponse::Satisfied(expire_at)); // already satisfied
        }
        metadata.expiration_policy = common::extended_expiration_policy(
            metadata.expiration_policy,
            metadata.time_created,
            current_expiry,
            expire_at,
        )?;
        metadata.time_expires = Some(expire_at);
        self.change_stream
            .begin_update(
                id.as_storage_path(),
                RecordOrder::WriteOnce,
                Some(expire_at),
            )
            .await?;

        let mut draft = Draft::create(&self.path, &path, &metadata).await?;
        tokio::io::copy(&mut reader, draft.writer()).await.context(
            ErrorKind::BackendFailure,
            "copying local-fs object payload for expiry extension",
        )?;

        draft.prepare().await?;
        draft.publish().await?;

        self.change_stream
            .commit_update(
                id.as_storage_path(),
                RecordOrder::WriteOnce,
                Some(expire_at),
            )
            .await;

        Ok(SetExpiryResponse::Satisfied(expire_at))
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn delete_object(
        &self,
        id: &ObjectId,
        _access_time: Timestamp,
    ) -> Result<DeleteResponse> {
        let guard = self.locks.acquire(id).await?;

        objectstore_log::debug!("Deleting from local_fs backend");
        let path = self.path(id);
        match tokio::fs::remove_file(&path).await {
            Ok(()) => {
                self.change_stream
                    .commit_delete(id.as_storage_path(), RecordOrder::WriteOnce)
                    .await;
                drop(guard);
                remove_empty_directories(&self.path, &path).await;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                objectstore_log::debug!("Object not found");
            }
            result => {
                result.context(ErrorKind::BackendFailure, "deleting local-fs object")?;
            }
        }

        Ok(())
    }

    #[tracing::instrument(level = "debug", fields(?id), skip_all)]
    async fn create_upload_session(
        &self,
        id: &ObjectId,
        metadata: &Metadata,
        _upload_length: NonZeroU64,
    ) -> Result<Option<BackendToken>> {
        self.change_stream
            .begin_write(
                id.as_storage_path(),
                RecordOrder::WriteOnce,
                metadata.time_expires,
            )
            .await?;
        let upload_id = uuid::Uuid::now_v7();
        let path = self.upload_path(upload_id);
        create_directories(path.parent().unwrap()).await.context(
            ErrorKind::BackendFailure,
            "creating local-fs object directory",
        )?;
        UploadFile::create(&path, metadata).await?;
        Ok(Some(upload_id.to_string()))
    }

    // In this backend, if all the bytes of a resumable upload have been written but publication failed,
    // an empty chunk or offset query will retry publication.
    #[tracing::instrument(level = "debug", fields(?session, offset, content_length), skip_all)]
    async fn put_chunk(
        &self,
        session: &Session,
        offset: u64,
        content_length: u64,
        stream: ClientStream,
    ) -> Result<UploadProgress> {
        let upload_id =
            Uuid::parse_str(&session.backend_token).map_err(|_| ErrorKind::UnknownUploadSession)?;
        offset
            .checked_add(content_length)
            .filter(|end| *end <= session.upload_length.get())
            .ok_or(ErrorKind::ChunkExceedsUploadLength {
                offset,
                content_length,
                upload_length: session.upload_length.get(),
            })?;
        let _guard = self.locks.acquire(&session.object_id).await?;

        let upload_path = self.upload_path(upload_id);
        let mut upload = UploadFile::open(&upload_path).await?;
        if content_length != 0 && offset != upload.offset() {
            return Err(ErrorKind::UploadOffsetMismatch {
                offset: upload.offset(),
            }
            .into());
        }

        let reader = StreamReader::new(stream).take(content_length);
        let persisted_offset = upload.append(reader).await?;

        if persisted_offset != session.upload_length.get() {
            return Ok(UploadProgress::Incomplete {
                offset: persisted_offset,
            });
        }

        let directory = DraftDirectory::new(&self.path, &self.path(&session.object_id));
        let (stored_size, expires_at) = upload.publish(directory).await?;
        self.change_stream
            .commit_write(
                session.object_id.as_storage_path(),
                RecordOrder::WriteOnce,
                stored_size,
                expires_at,
            )
            .await;
        Ok(UploadProgress::Complete)
    }

    #[tracing::instrument(level = "debug", fields(?session), skip_all)]
    async fn upload_offset(&self, session: &Session) -> Result<UploadProgress> {
        self.put_chunk(session, 0, 0, futures_util::stream::empty().boxed())
            .await
    }

    #[tracing::instrument(level = "debug", fields(?session), skip_all)]
    async fn cancel_upload(&self, session: &Session) -> Result<()> {
        let upload_id =
            Uuid::parse_str(&session.backend_token).map_err(|_| ErrorKind::UnknownUploadSession)?;
        let _guard = self.locks.acquire(&session.object_id).await?;
        let path = self.upload_path(upload_id);
        match tokio::fs::remove_file(&path).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                Err(ErrorKind::UnknownUploadSession.into())
            }
            result => result.context(
                ErrorKind::BackendFailure,
                "canceling local-fs resumable upload",
            ),
        }
    }

    async fn join(&self) {
        flush_change_stream(&self.change_stream).await;
    }
}

// Must be lower than the tokio runtime `max_blocking_threads` setting.
const MAX_BLOCKING_LOCK_WAITERS: usize = 256;

#[derive(Debug)]
struct ObjectLocks {
    root: PathBuf,
    blocking_waiters: Arc<Semaphore>,
}

impl ObjectLocks {
    pub fn new(storage_root: &Path) -> Self {
        Self {
            root: storage_root.join(".locks"),
            blocking_waiters: Arc::new(Semaphore::new(MAX_BLOCKING_LOCK_WAITERS)),
        }
    }

    fn path(&self, id: &ObjectId) -> PathBuf {
        let hash = blake3::hash(id.as_storage_path().to_string().as_bytes());
        let bytes = hash.as_bytes();
        self.root
            .join(format!("{:02x}", bytes[0]))
            .join(format!("{:02x}", bytes[1]))
    }

    /// Acquires a slot lock, released when the returned file is dropped.
    pub async fn acquire(&self, id: &ObjectId) -> Result<File> {
        let path = self.path(id);
        create_directories(path.parent().unwrap()).await.context(
            ErrorKind::BackendFailure,
            "creating local-fs object lock directory",
        )?;

        // Leave blocking-pool capacity available for the current lock holder's filesystem work.
        let permit = Arc::clone(&self.blocking_waiters)
            .acquire_owned()
            .await
            .expect("local-fs lock semaphore is never closed");

        tokio::task::spawn_blocking(move || -> io::Result<File> {
            let _permit = permit;
            let file = file_options()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&path)?;
            file.lock()?;
            Ok(file)
        })
        .await
        .context(ErrorKind::Internal, "waiting for local-fs object lock")?
        .context(ErrorKind::BackendFailure, "acquiring local-fs object lock")
    }
}

/// An open resumable upload containing a metadata preamble followed by payload bytes.
struct UploadFile {
    file: tokio::fs::File,
    path: PathBuf,
    /// Number of payload bytes stored after the metadata preamble.
    payload_size: u64,
    /// Total size and expiration, for reporting to the `ChangeStream`.
    stored_size: u64,
    expires_at: Option<Timestamp>,
}

impl UploadFile {
    async fn create(path: &Path, metadata: &Metadata) -> Result<()> {
        let mut options = OpenOptions::from(file_options());
        options.create_new(true).read(true).write(true);

        let mut file = options.open(path).await.context(
            ErrorKind::BackendFailure,
            "creating local-fs resumable upload",
        )?;
        write_metadata_preamble(&mut file, metadata).await?;
        file.sync_data().await.context(
            ErrorKind::BackendFailure,
            "syncing local-fs resumable upload",
        )
    }

    async fn open(path: &Path) -> Result<Self> {
        let file = match OpenOptions::new().read(true).write(true).open(path).await {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(ErrorKind::UnknownUploadSession.into());
            }
            result => result.context(
                ErrorKind::BackendFailure,
                "opening local-fs resumable upload",
            )?,
        };
        let mut reader = BufReader::new(file);
        let (metadata, preamble_len) = read_metadata_preamble(&mut reader).await?;
        let file = reader.into_inner();
        let stored_size = file
            .metadata()
            .await
            .context(
                ErrorKind::BackendFailure,
                "reading local-fs resumable upload size",
            )?
            .len();
        let preamble_len = preamble_len as u64;
        let payload_size = stored_size.checked_sub(preamble_len).ok_or_else(|| {
            Error::new(
                ErrorKind::CorruptData,
                "reading truncated local-fs resumable upload",
            )
        })?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
            stored_size,
            expires_at: metadata.time_expires,
            payload_size,
        })
    }

    fn offset(&self) -> u64 {
        self.payload_size
    }

    async fn append(&mut self, mut reader: impl AsyncRead + Unpin) -> Result<u64> {
        self.file.seek(std::io::SeekFrom::End(0)).await.context(
            ErrorKind::BackendFailure,
            "seeking local-fs resumable upload",
        )?;

        let copied = match tokio::io::copy(&mut reader, &mut self.file).await {
            Ok(copied) => copied,
            Err(error) => {
                let client_error = stream::unpack_client_error(&error);
                self.file.sync_data().await.context(
                    ErrorKind::BackendFailure,
                    "syncing partial local-fs resumable chunk",
                )?;
                return Err(match client_error {
                    Some(client_error) => Error::from(client_error),
                    None => Error::with_context(
                        ErrorKind::BackendFailure,
                        "writing local-fs resumable chunk",
                        error,
                    ),
                });
            }
        };

        let payload_size = self.payload_size.checked_add(copied).ok_or_else(|| {
            Error::new(
                ErrorKind::BackendFailure,
                "local-fs resumable payload size overflow",
            )
        })?;
        let stored_size = self.stored_size.checked_add(copied).ok_or_else(|| {
            Error::new(
                ErrorKind::BackendFailure,
                "local-fs resumable stored size overflow",
            )
        })?;
        self.file.sync_data().await.context(
            ErrorKind::BackendFailure,
            "syncing local-fs resumable chunk",
        )?;
        self.payload_size = payload_size;
        self.stored_size = stored_size;
        Ok(payload_size)
    }

    /// Publishes the upload; requires a successful `append()` with no subsequent writes.
    async fn publish(self, directory: DraftGuard) -> Result<(u64, Option<Timestamp>)> {
        let Self {
            file,
            path,
            stored_size,
            expires_at,
            ..
        } = self;
        drop(file);

        let target = directory.object_path().to_path_buf();
        directory
            .run(move || std::fs::rename(&path, &target))
            .await
            .context(
                ErrorKind::BackendFailure,
                "publishing local-fs resumable upload",
            )?;

        DropGuard::dismiss(directory);
        Ok((stored_size, expires_at))
    }
}

struct ObjectFile {
    metadata: Metadata,
    preamble_len: u64,
    payload_size: u64,
    reader: BufReader<tokio::fs::File>,
}

async fn write_metadata_preamble<W>(writer: &mut W, metadata: &Metadata) -> Result<u64>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let metadata_json = serde_json::to_string(metadata)
        .context(ErrorKind::Internal, "encoding local-fs object metadata")?;
    writer.write_all(metadata_json.as_bytes()).await.context(
        ErrorKind::BackendFailure,
        "writing local-fs object metadata",
    )?;
    writer.write_all(b"\n").await.context(
        ErrorKind::BackendFailure,
        "writing local-fs object metadata",
    )?;

    Ok(metadata_json.len() as u64 + 1)
}

async fn read_metadata_preamble<R>(reader: &mut R) -> Result<(Metadata, usize)>
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    let mut metadata_line = String::new();
    let preamble_len = reader.read_line(&mut metadata_line).await.context(
        ErrorKind::BackendFailure,
        "reading local-fs object metadata",
    )?;
    let metadata = serde_json::from_str(metadata_line.trim_end())
        .context(ErrorKind::CorruptData, "decoding local-fs object metadata")?;
    Ok((metadata, preamble_len))
}

impl ObjectFile {
    /// Opens an object file, returning `None` when it does not exist.
    async fn try_open(path: &Path, access_time: Timestamp) -> Result<Option<Self>> {
        let file = match OpenOptions::new().read(true).open(path).await {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            result => result.context(ErrorKind::BackendFailure, "opening local-fs object")?,
        };

        let mut reader = BufReader::new(file);
        let (mut metadata, preamble_len) = read_metadata_preamble(&mut reader).await?;

        if metadata.is_expired(access_time) {
            objectstore_log::debug!("Object found but past expiry");
            return Ok(None);
        }

        let preamble_len = preamble_len as u64;
        let file_len = reader
            .get_ref()
            .metadata()
            .await
            .context(ErrorKind::BackendFailure, "reading local-fs object size")?
            .len();

        let payload_size = file_len.checked_sub(preamble_len).ok_or_else(|| {
            Error::new(ErrorKind::CorruptData, "reading truncated local-fs object")
        })?;

        metadata.size = Some(payload_size as usize);

        Ok(Some(Self {
            metadata,
            preamble_len,
            payload_size,
            reader,
        }))
    }
}

/// A [`DraftDirectory`] that is removed again on drop.
///
/// Dismiss the guard with [`DropGuard::dismiss`] once the published object lives in it.
type DraftGuard = DropGuard<DraftDirectory, fn(DraftDirectory)>;

/// The directories of an object that is not published yet.
///
/// Writers create the directories and place their entry with [`run`](Self::run). When the
/// [`DraftGuard`] is dropped without being dismissed, for example after a failed or cancelled
/// write, this removes the directories again as long as they are empty.
struct DraftDirectory {
    root: PathBuf,
    object_path: PathBuf,
}

impl DraftDirectory {
    fn new(root: &Path, object_path: &Path) -> DraftGuard {
        let directory = Self {
            root: root.to_path_buf(),
            object_path: object_path.to_path_buf(),
        };
        DropGuard::new(directory, Self::cleanup)
    }

    /// Returns the path the object is published at.
    fn object_path(&self) -> &Path {
        &self.object_path
    }

    /// Creates the directories and runs `f` on the blocking thread pool to place a new entry in them.
    ///
    /// [`remove_empty_directories`] can remove the directories while they are being created, or
    /// before `f` places its entry. When either step fails with [`io::ErrorKind::NotFound`], both
    /// are retried, up to [`MAX_DIRECTORY_ATTEMPTS`] times in total.
    async fn run<T, F>(&self, mut f: F) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnMut() -> io::Result<T> + Send + 'static,
    {
        let dir = self.object_path.parent().map(Path::to_path_buf);
        let task = tokio::task::spawn_blocking(move || {
            let mut attempt = || {
                if let Some(dir) = &dir {
                    directory_builder().create(dir)?;
                }
                f()
            };

            // A concurrent delete can remove the empty directory before `f` places its entry in it.
            for _ in 1..MAX_DIRECTORY_ATTEMPTS {
                match attempt() {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    result => return result,
                }
            }

            attempt()
        });

        task.await.map_err(io::Error::other)?
    }

    /// Removes the directories if they are empty.
    fn cleanup(self) {
        let cleanup = move || remove_empty_directories_sync(&self.root, &self.object_path);

        // Drafts are usually dropped on an async worker, which must not block on filesystem calls.
        // Without a runtime, there is no blocking pool, so clean up in place.
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(cleanup)),
            Err(_) => cleanup(),
        }
    }
}

struct Draft {
    writer: BufWriter<tokio::fs::File>,
    path: tempfile::TempPath,
    target: PathBuf,
    /// Bytes the metadata preamble occupies, counted as it is written.
    preamble_len: u64,
    /// Declared after `path`, so an unpublished draft's file is removed before its directories.
    directory: DraftGuard,
}

impl Draft {
    async fn create(root: &Path, target: &Path, metadata: &Metadata) -> Result<Self> {
        let directory = DraftDirectory::new(root, target);
        let parent = target.parent().unwrap().to_path_buf();
        let tempfile = directory
            .run(move || create_tempfile(&parent))
            .await
            .context(ErrorKind::BackendFailure, "creating local-fs object draft")?;
        let (file, path) = tempfile.into_parts();

        let mut writer = BufWriter::new(tokio::fs::File::from_std(file));
        let preamble_len = write_metadata_preamble(&mut writer, metadata).await?;

        Ok(Self {
            writer,
            path,
            target: target.to_path_buf(),
            preamble_len,
            directory,
        })
    }

    fn writer(&mut self) -> &mut BufWriter<tokio::fs::File> {
        &mut self.writer
    }

    /// Bytes the metadata preamble occupies, for sizing the stored object.
    fn preamble_len(&self) -> u64 {
        self.preamble_len
    }

    async fn prepare(&mut self) -> Result<()> {
        self.writer
            .flush()
            .await
            .context(ErrorKind::BackendFailure, "flushing local-fs object draft")?;
        self.writer
            .get_ref()
            .sync_data()
            .await
            .context(ErrorKind::BackendFailure, "syncing local-fs object draft")
    }

    /// Publishes the draft; requires a successful `prepare()` with no subsequent writes.
    async fn publish(self) -> Result<()> {
        let Self {
            writer,
            path,
            target,
            directory,
            ..
        } = self;

        drop(writer);
        let task = tokio::task::spawn_blocking(move || {
            // The error contains the draft file. Drop it first so the directory gets cleaned up.
            path.persist(target).map_err(|error| error.error)
        });

        task.await
            .context(
                ErrorKind::Internal,
                "waiting to publish local-fs object draft",
            )?
            .context(
                ErrorKind::BackendFailure,
                "publishing local-fs object draft",
            )?;

        DropGuard::dismiss(directory);
        Ok(())
    }
}

fn create_tempfile(parent: &Path) -> io::Result<tempfile::NamedTempFile> {
    let mut builder = tempfile::Builder::new();
    builder.suffix(".draft");

    builder.tempfile_in(parent)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::{Bytes, BytesMut};
    use futures_util::{TryStreamExt, stream as futures_stream};
    use objectstore_types::metadata::{Compression, ExpirationPolicy};
    use objectstore_types::scope::{Scope, Scopes};
    use objectstore_types::time::Timestamp;

    #[cfg(feature = "storage-cogs")]
    use objectstore_inventory_tracker::OpType;
    #[cfg(feature = "storage-cogs")]
    use objectstore_inventory_tracker::test_utils::DummyProducer;

    use super::*;
    use crate::backend::common::ExpiryTarget;
    use crate::id::ObjectContext;
    use crate::stream;

    async fn upload_token(backend: &LocalFsBackend, id: &ObjectId, length: u64) -> Session {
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
        let (_tempdir, backend) = make_backend();
        let id = make_id();
        let metadata = Metadata {
            content_type: "text/resumable".into(),
            ..Default::default()
        };

        // Create a session and verify its initial state on disk.
        let upload_length = NonZeroU64::new(6).unwrap();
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
        let upload_id = Uuid::parse_str(&token.backend_token).unwrap();
        let upload_path = backend.upload_path(upload_id);
        assert_eq!(
            upload_path.parent().unwrap().file_name().unwrap(),
            ".uploads"
        );
        assert!(!backend.path(&id).exists());

        // Upload the first chunk and verify that only the session advances.
        assert_eq!(
            backend.upload_offset(&token).await.unwrap(),
            UploadProgress::Incomplete { offset: 0 }
        );
        assert_eq!(
            backend
                .put_chunk(&token, 2, 0, stream::single(""))
                .await
                .unwrap(),
            UploadProgress::Incomplete { offset: 0 }
        );
        assert_eq!(
            backend
                .put_chunk(&token, 0, 3, stream::single("abc"))
                .await
                .unwrap(),
            UploadProgress::Incomplete { offset: 3 }
        );
        assert!(!backend.path(&id).exists());
        assert_eq!(
            backend.upload_offset(&token).await.unwrap(),
            UploadProgress::Incomplete { offset: 3 }
        );

        // Zero-length chunks report current progress, while stale non-empty offsets fail.
        assert_eq!(
            backend
                .put_chunk(&token, 0, 0, stream::single(""))
                .await
                .unwrap(),
            UploadProgress::Incomplete { offset: 3 }
        );
        let error = backend
            .put_chunk(&token, 0, 3, stream::single("abc"))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UploadOffsetMismatch { offset: 3 });

        // Upload the final chunk and verify atomic publication removes the session.
        assert_eq!(
            backend
                .put_chunk(&token, 3, 3, stream::single("def"))
                .await
                .unwrap(),
            UploadProgress::Complete
        );
        assert!(!upload_path.exists());
        let (stored_metadata, _, payload) = backend
            .get_object(&id, Timestamp::now(), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored_metadata.content_type, metadata.content_type);
        assert_eq!(stream::read_to_vec(payload).await.unwrap(), b"abcdef");
        assert_eq!(
            backend.upload_offset(&token).await.unwrap_err().kind(),
            ErrorKind::UnknownUploadSession
        );
    }

    #[tokio::test]
    async fn resumable_publication_can_be_retried() {
        for query_offset in [false, true] {
            let (_tempdir, backend) = make_backend();
            let id = make_id();
            let token = upload_token(&backend, &id, 4).await;
            let object_path = backend.path(&id);

            // A directory at the destination prevents rename after all bytes are persisted.
            tokio::fs::create_dir_all(&object_path).await.unwrap();
            let error = backend
                .put_chunk(&token, 0, 4, stream::single("data"))
                .await
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::BackendFailure);
            tokio::fs::remove_dir(&object_path).await.unwrap();

            let progress = if query_offset {
                backend.upload_offset(&token).await
            } else {
                backend.put_chunk(&token, 4, 0, stream::single("")).await
            };
            assert_eq!(progress.unwrap(), UploadProgress::Complete);
            let (_, _, payload) = backend
                .get_object(&id, Timestamp::now(), None)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(stream::read_to_vec(payload).await.unwrap(), b"data");
            assert_eq!(
                backend.upload_offset(&token).await.unwrap_err().kind(),
                ErrorKind::UnknownUploadSession
            );
        }
    }

    #[tokio::test]
    async fn failed_resumable_chunk_preserves_partial_progress() {
        let (_tempdir, backend) = make_backend();
        let id = make_id();
        let token = upload_token(&backend, &id, 4).await;

        // Persist a prefix, then disconnect after writing one byte of the next chunk.
        backend
            .put_chunk(&token, 0, 2, stream::single("ab"))
            .await
            .unwrap();
        let broken = futures_stream::iter([
            Ok(Bytes::from_static(b"c")),
            Err(stream::ClientError::new(io::Error::other(
                "client disconnected",
            ))),
        ])
        .boxed();
        let error = backend.put_chunk(&token, 2, 2, broken).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ClientStream);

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
        let (_, _, payload) = backend
            .get_object(&id, Timestamp::now(), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stream::read_to_vec(payload).await.unwrap(), b"abcd");
    }

    #[tokio::test]
    async fn concurrent_uploads_for_same_object_do_not_deadlock() {
        let (_tempdir, backend) = make_backend();
        let id = make_id();
        let first = upload_token(&backend, &id, 3).await;
        let second = upload_token(&backend, &id, 3).await;

        // Complete both sessions concurrently through their shared object lock.
        let writes = async {
            tokio::join!(
                backend.put_chunk(&first, 0, 3, stream::single("one")),
                backend.put_chunk(&second, 0, 3, stream::single("two")),
            )
        };
        let (first_result, second_result) = tokio::time::timeout(Duration::from_secs(2), writes)
            .await
            .unwrap();

        // Both requests finish without deadlock; the last publication wins.
        assert_eq!(first_result.unwrap(), UploadProgress::Complete);
        assert_eq!(second_result.unwrap(), UploadProgress::Complete);
        let (_, _, payload) = backend
            .get_object(&id, Timestamp::now(), None)
            .await
            .unwrap()
            .unwrap();
        let payload = stream::read_to_vec(payload).await.unwrap();
        assert!(payload == b"one" || payload == b"two");
    }

    #[tokio::test]
    async fn stores_metadata() {
        let tempdir = tempfile::tempdir().unwrap();
        let backend = LocalFsBackend::new(
            FileSystemConfig {
                path: tempdir.path().to_path_buf(),
                cogs: None,
            },
            &ChangeStreamFactory::default(),
        );

        let id = ObjectId::random(ObjectContext {
            usecase: "testing".parse().unwrap(),
            scopes: Scopes::from_iter([Scope::create("testing", "value").unwrap()]),
        });

        let metadata = Metadata {
            content_type: "text/plain".into(),
            expiration_policy: ExpirationPolicy::TimeToIdle(Duration::from_hours(1)),
            time_created: Some(Timestamp::now()),
            time_expires: Some(Timestamp::now() + Duration::from_hours(1)),
            compression: Some(Compression::Zstd),
            origin: Some("203.0.113.42".into()),
            filename: Some("hello.txt".into()),
            custom: [("foo".into(), "bar".into())].into(),
            size: None,
        };
        backend
            .put_object(&id, &metadata, stream::single("oh hai!"), Timestamp::now())
            .await
            .unwrap();

        let (read_metadata, _, stream) = backend
            .get_object(&id, Timestamp::now(), None)
            .await
            .unwrap()
            .unwrap();
        let file_contents: BytesMut = stream.try_collect().await.unwrap();

        assert_eq!(
            read_metadata,
            Metadata {
                size: Some(file_contents.len()),
                ..metadata
            }
        );
        assert_eq!(file_contents.as_ref(), b"oh hai!");

        let lock_path = backend.locks.path(&id);
        assert!(lock_path.exists());
        backend.delete_object(&id, Timestamp::now()).await.unwrap();
        assert!(lock_path.exists());
    }

    #[tokio::test]
    async fn object_locks_coordinate_by_slot() {
        let tempdir = tempfile::tempdir().unwrap();
        let first_locks = ObjectLocks::new(tempdir.path());
        let second_locks = ObjectLocks::new(tempdir.path());
        let mut slots = HashMap::new();
        let (first_id, colliding_id) = (0..=65_536)
            .find_map(|key| {
                let id = ObjectId::from_parts(
                    "testing".parse().unwrap(),
                    Scopes::empty(),
                    key.to_string(),
                );
                let path = first_locks.path(&id);
                slots.insert(path, id.clone()).map(|first| (first, id))
            })
            .expect("65,537 keys must collide in 65,536 slots");
        let lock_path = first_locks.path(&first_id);
        let other_id = slots
            .values()
            .find(|id| first_locks.path(id) != lock_path)
            .unwrap();
        assert_eq!(second_locks.path(&colliding_id), lock_path);

        let first_guard = first_locks.acquire(&first_id).await.unwrap();
        let mut waiter =
            tokio::spawn(async move { second_locks.acquire(&colliding_id).await.unwrap() });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut waiter)
                .await
                .is_err()
        );

        let other_guard =
            tokio::time::timeout(Duration::from_secs(1), first_locks.acquire(other_id))
                .await
                .unwrap()
                .unwrap();
        drop(other_guard);
        drop(first_guard);
        let guard = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap();
        drop(guard);
        assert!(lock_path.exists());
    }

    #[tokio::test]
    async fn missing_object_expiry_does_not_block_descendant() {
        let (_tempdir, backend) = make_backend();
        let id = ObjectId::from_parts("testing".parse().unwrap(), Scopes::empty(), "foo".into());
        assert_eq!(
            backend
                .set_expiry(
                    &id,
                    ExpiryTarget::At(Timestamp::now() + Duration::from_hours(1)).into(),
                    Timestamp::now()
                )
                .await
                .unwrap(),
            SetExpiryResponse::NotFound
        );
        let descendant = ObjectId::new(id.context.clone(), "foo/bar".into());
        backend
            .put_object(
                &descendant,
                &Metadata::default(),
                stream::single("payload"),
                Timestamp::now(),
            )
            .await
            .unwrap();
        let (_, _, payload) = backend
            .get_object(&descendant, Timestamp::now(), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stream::read_to_vec(payload).await.unwrap(), b"payload");
    }

    #[tokio::test]
    async fn traversal_keys_stay_inside_root() {
        let tempdir = tempfile::tempdir().unwrap();
        let root = tempdir.path().join("root");
        let backend = LocalFsBackend::new(
            FileSystemConfig {
                path: root.clone(),
                cogs: None,
            },
            &ChangeStreamFactory::default(),
        );

        for key in [
            "..",
            "../escape",
            "../../../../escape",
            "a/../../..",
            "/abs",
            "./x",
        ] {
            let id = ObjectId::from_parts("testing".parse().unwrap(), Scopes::empty(), key.into());
            let path = backend.path(&id);
            assert!(path.starts_with(&root), "{key:?} maps to {path:?}");
            assert!(
                path.components()
                    .all(|c| !matches!(c, std::path::Component::ParentDir)),
                "{key:?} maps to {path:?}"
            );

            backend
                .put_object(
                    &id,
                    &Metadata::default(),
                    stream::single(key),
                    Timestamp::now(),
                )
                .await
                .unwrap();
            let (_, _, payload) = backend
                .get_object(&id, Timestamp::now(), None)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(stream::read_to_vec(payload).await.unwrap(), key.as_bytes());
        }

        let outside: Vec<_> = std::fs::read_dir(tempdir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(outside, ["root"]);
    }

    #[tokio::test]
    async fn parent_and_child_keys_coexist() {
        let (_tempdir, backend) = make_backend();
        let parent = ObjectId::from_parts("testing".parse().unwrap(), Scopes::empty(), "a".into());
        let child = ObjectId::new(parent.context.clone(), "a/b".into());
        // Directories named like the parent's object file must not collide with it.
        let suffixed = ObjectId::new(parent.context.clone(), "a.obj/b".into());

        for id in [&parent, &child, &suffixed] {
            backend
                .put_object(
                    id,
                    &Metadata::default(),
                    stream::single(id.key().to_owned()),
                    Timestamp::now(),
                )
                .await
                .unwrap();
        }
        backend
            .delete_object(&parent, Timestamp::now())
            .await
            .unwrap();

        assert!(
            backend
                .get_object(&parent, Timestamp::now(), None)
                .await
                .unwrap()
                .is_none()
        );
        let (_, _, payload) = backend
            .get_object(&child, Timestamp::now(), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stream::read_to_vec(payload).await.unwrap(), b"a/b");

        // Deleting the remaining objects removes their empty directories up to the root.
        for id in [&child, &suffixed] {
            backend.delete_object(id, Timestamp::now()).await.unwrap();
        }
        assert!(!backend.path.join("testing").exists());
        assert!(backend.path.exists());
    }

    #[test]
    fn distinct_keys_map_to_distinct_paths() {
        let (_tempdir, backend) = make_backend();
        let path = |key: &str| {
            let id = ObjectId::from_parts("testing".parse().unwrap(), Scopes::empty(), key.into());
            backend.path(&id)
        };

        // Ordinary keys stay readable.
        assert_eq!(
            path("docs/report.pdf"),
            backend.path.join("testing/objects/docs/report.pdf.obj")
        );

        // Escaped forms must not collide with the literal keys that produce them.
        for (key, escaped) in [
            ("a//b", "a/%/b"),    // empty segment
            ("a:b", "a%3Ab"),     // reserved character
            ("..", "%2E%2E"),     // dot segment
            ("a.obj", "a%2Eobj"), // object file suffix
        ] {
            assert_ne!(path(key), path(escaped), "{key:?} vs {escaped:?}");
        }
    }

    #[test]
    fn trailing_dots_and_spaces_are_escaped() {
        let (_tempdir, backend) = make_backend();
        let path = |key: &str| {
            let id = ObjectId::from_parts("testing".parse().unwrap(), Scopes::empty(), key.into());
            backend.path(&id)
        };

        // Windows strips trailing dots and spaces, which would turn the directory `x.obj ` into
        // `x.obj` and collide with the object file of key `x`.
        assert_eq!(
            path("x.obj /y"),
            backend.path.join("testing/objects/x.obj%20/y.obj")
        );
        assert_eq!(
            path("a./b"),
            backend.path.join("testing/objects/a%2E/b.obj")
        );
        // Only the last character needs escaping, inner spaces stay readable.
        assert_eq!(
            path("a b . /c"),
            backend.path.join("testing/objects/a b .%20/c.obj")
        );
    }

    #[tokio::test]
    async fn failed_put_preserves_published_object() {
        let (_tempdir, backend) = make_backend();
        let id = make_id();
        let original_metadata = Metadata {
            content_type: "text/original".into(),
            ..Default::default()
        };
        backend
            .put_object(
                &id,
                &original_metadata,
                stream::single("original"),
                Timestamp::now(),
            )
            .await
            .unwrap();

        let replacement_metadata = Metadata {
            content_type: "text/replacement".into(),
            ..Default::default()
        };
        let replacement = futures_stream::iter([
            Ok(Bytes::from_static(b"partial")),
            Err(stream::ClientError::new(io::Error::other(
                "replacement stream failed",
            ))),
        ])
        .boxed();
        let error = backend
            .put_object(&id, &replacement_metadata, replacement, Timestamp::now())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ClientStream);

        let (metadata, _, payload) = backend
            .get_object(&id, Timestamp::now(), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(metadata.content_type, original_metadata.content_type);
        assert_eq!(stream::read_to_vec(payload).await.unwrap(), b"original");

        assert_eq!(draft_count(&backend, &id), 0);
    }

    #[tokio::test]
    async fn cancelled_put_removes_draft() {
        let (_tempdir, backend) = make_backend();
        let backend = Arc::new(backend);
        let id = make_id();
        backend
            .put_object(
                &id,
                &Metadata::default(),
                stream::single("original"),
                Timestamp::now(),
            )
            .await
            .unwrap();

        let (writing, writing_started) = tokio::sync::oneshot::channel();
        let replacement = futures_stream::once(async move {
            let _ = writing.send(());
            Ok(Bytes::from_static(b"partial"))
        })
        .chain(futures_stream::pending())
        .boxed();

        let task = tokio::spawn({
            let backend = Arc::clone(&backend);
            let id = id.clone();
            async move {
                backend
                    .put_object(&id, &Metadata::default(), replacement, Timestamp::now())
                    .await
            }
        });

        writing_started.await.unwrap();
        assert_eq!(draft_count(&backend, &id), 1);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());

        let (_, _, payload) = backend
            .get_object(&id, Timestamp::now(), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stream::read_to_vec(payload).await.unwrap(), b"original");

        assert_eq!(draft_count(&backend, &id), 0);
    }

    #[tokio::test]
    async fn set_expiry() {
        for is_ttl in [false, true] {
            let (_tempdir, backend) = make_backend();
            let id = make_id();
            let created = Timestamp::now();
            let old_expiry = created + Duration::from_hours(1);
            let metadata = Metadata {
                expiration_policy: if is_ttl {
                    ExpirationPolicy::TimeToLive(Duration::from_hours(1))
                } else {
                    ExpirationPolicy::TimeToIdle(Duration::from_hours(1))
                },
                time_created: Some(created),
                time_expires: Some(old_expiry),
                custom: [("preserved".into(), "yes".into())].into(),
                ..Default::default()
            };
            backend
                .put_object(&id, &metadata, stream::single("payload"), Timestamp::now())
                .await
                .unwrap();

            let duration = Duration::from_hours(2) + Duration::from_nanos(999);
            let requested = created + duration;
            for target in [
                ExpiryTarget::At(requested),
                ExpiryTarget::FromCreation(duration),
            ] {
                assert_eq!(
                    backend
                        .set_expiry(&id, target.into(), Timestamp::now())
                        .await
                        .unwrap(),
                    SetExpiryResponse::Satisfied(requested)
                );
            }
            let (updated, _, payload) = backend
                .get_object(&id, Timestamp::now(), None)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                updated.expiration_policy,
                if is_ttl {
                    ExpirationPolicy::TimeToLive(Duration::from_hours(2))
                } else {
                    metadata.expiration_policy
                }
            );
            assert_eq!(updated.time_created, metadata.time_created);
            assert_eq!(updated.custom, metadata.custom);
            assert_eq!(updated.time_expires, Some(requested));
            assert_eq!(stream::read_to_vec(payload).await.unwrap(), b"payload");

            assert_eq!(draft_count(&backend, &id), 0);
        }
    }

    #[tokio::test]
    async fn expired_object() {
        let (_tempdir, backend) = make_backend();
        let id = make_id();
        let metadata = Metadata {
            expiration_policy: ExpirationPolicy::TimeToLive(Duration::from_hours(1)),
            time_expires: Some(Timestamp::now() - Duration::from_secs(1)),
            ..Default::default()
        };
        backend
            .put_object(&id, &metadata, stream::single("expired"), Timestamp::now())
            .await
            .unwrap();

        assert!(
            backend
                .get_object(&id, Timestamp::now(), None)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            backend
                .set_expiry(
                    &id,
                    ExpiryTarget::At(Timestamp::now() + Duration::from_hours(1)).into(),
                    Timestamp::now()
                )
                .await
                .unwrap(),
            SetExpiryResponse::NotFound
        );
    }

    #[tokio::test]
    async fn get_metadata_returns_metadata() {
        let tempdir = tempfile::tempdir().unwrap();
        let backend = LocalFsBackend::new(
            FileSystemConfig {
                path: tempdir.path().to_path_buf(),
                cogs: None,
            },
            &ChangeStreamFactory::default(),
        );

        let id = ObjectId::random(ObjectContext {
            usecase: "testing".parse().unwrap(),
            scopes: Scopes::from_iter([Scope::create("testing", "value").unwrap()]),
        });

        let metadata = Metadata {
            content_type: "text/plain".into(),
            compression: Some(Compression::Zstd),
            origin: Some("203.0.113.42".into()),
            custom: [("foo".into(), "bar".into())].into(),
            ..Default::default()
        };
        backend
            .put_object(&id, &metadata, stream::single("oh hai!"), Timestamp::now())
            .await
            .unwrap();

        let read_metadata = backend
            .get_metadata(&id, Timestamp::now())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            read_metadata,
            Metadata {
                size: Some(7),
                ..metadata
            }
        );
    }

    #[tokio::test]
    async fn get_metadata_nonexistent() {
        let tempdir = tempfile::tempdir().unwrap();
        let backend = LocalFsBackend::new(
            FileSystemConfig {
                path: tempdir.path().to_path_buf(),
                cogs: None,
            },
            &ChangeStreamFactory::default(),
        );

        let id = ObjectId::random(ObjectContext {
            usecase: "testing".parse().unwrap(),
            scopes: Scopes::from_iter([Scope::create("testing", "value").unwrap()]),
        });

        let result = backend.get_metadata(&id, Timestamp::now()).await.unwrap();
        assert!(result.is_none());
    }

    fn make_id() -> ObjectId {
        ObjectId::random(ObjectContext {
            usecase: "testing".parse().unwrap(),
            scopes: Scopes::from_iter([Scope::create("testing", "value").unwrap()]),
        })
    }

    #[cfg(feature = "storage-cogs")]
    fn make_backend_with_change_stream() -> (tempfile::TempDir, LocalFsBackend, DummyProducer) {
        let tempdir = tempfile::tempdir().unwrap();
        let (streams, producer) = crate::change_stream::dummy_factory();
        let backend = LocalFsBackend::new(
            FileSystemConfig {
                path: tempdir.path().to_path_buf(),
                cogs: Some(CostTrackerStreamConfig {
                    shared_resource_id: "filesystem_objectstore".into(),
                    sample_rate: 1.0,
                }),
            },
            &streams,
        );
        (tempdir, backend, producer)
    }

    fn make_backend() -> (tempfile::TempDir, LocalFsBackend) {
        let tempdir = tempfile::tempdir().unwrap();
        let backend = LocalFsBackend::new(
            FileSystemConfig {
                path: tempdir.path().to_path_buf(),
                cogs: None,
            },
            &ChangeStreamFactory::default(),
        );
        (tempdir, backend)
    }

    fn draft_count(backend: &LocalFsBackend, id: &ObjectId) -> usize {
        let object_path = backend.path(id);
        std::fs::read_dir(object_path.parent().unwrap())
            .unwrap()
            .flat_map(|entry| entry.map(|entry| entry.path()))
            .filter(|path| path.to_string_lossy().ends_with(".draft"))
            .count()
    }

    #[tokio::test]
    async fn get_object_range_bounded() {
        let (_tempdir, backend) = make_backend();
        let id = make_id();
        let metadata = Metadata::default();

        let payload = b"Hello, range requests!";
        backend
            .put_object(
                &id,
                &metadata,
                stream::single(payload.to_vec()),
                Timestamp::now(),
            )
            .await
            .unwrap();

        // Request bytes 7-11 → "range"
        let (_, content_range, body) = backend
            .get_object(&id, Timestamp::now(), Some(ByteRange::Bounded(7, 11)))
            .await
            .unwrap()
            .unwrap();
        let data: BytesMut = body.try_collect().await.unwrap();

        assert_eq!(data.as_ref(), b"range");
        let content_range = content_range.unwrap();
        assert_eq!(content_range.start, 7);
        assert_eq!(content_range.end, 11);
        assert_eq!(content_range.total, payload.len() as u64);
    }

    #[tokio::test]
    async fn get_object_range_from() {
        let (_tempdir, backend) = make_backend();
        let id = make_id();
        let metadata = Metadata::default();

        let payload = b"Hello, range requests!";
        backend
            .put_object(
                &id,
                &metadata,
                stream::single(payload.to_vec()),
                Timestamp::now(),
            )
            .await
            .unwrap();

        // Request bytes 7- → "range requests!"
        let (_, content_range, body) = backend
            .get_object(&id, Timestamp::now(), Some(ByteRange::From(7)))
            .await
            .unwrap()
            .unwrap();
        let data: BytesMut = body.try_collect().await.unwrap();

        assert_eq!(data.as_ref(), b"range requests!");
        let content_range = content_range.unwrap();
        assert_eq!(content_range.start, 7);
        assert_eq!(content_range.end, 21);
        assert_eq!(content_range.total, payload.len() as u64);
    }

    #[tokio::test]
    async fn get_object_range_last() {
        let (_tempdir, backend) = make_backend();
        let id = make_id();
        let metadata = Metadata::default();

        let payload = b"Hello, range requests!";
        backend
            .put_object(
                &id,
                &metadata,
                stream::single(payload.to_vec()),
                Timestamp::now(),
            )
            .await
            .unwrap();

        // Request last 9 bytes → "requests!"
        let (_, content_range, body) = backend
            .get_object(&id, Timestamp::now(), Some(ByteRange::Last(9)))
            .await
            .unwrap()
            .unwrap();
        let data: BytesMut = body.try_collect().await.unwrap();

        assert_eq!(data.as_ref(), b"requests!");
        let content_range = content_range.unwrap();
        assert_eq!(content_range.start, 13);
        assert_eq!(content_range.end, 21);
        assert_eq!(content_range.total, payload.len() as u64);
    }

    #[tokio::test]
    async fn get_object_range_unsatisfiable() {
        let (_tempdir, backend) = make_backend();
        let id = make_id();
        let metadata = Metadata::default();

        backend
            .put_object(
                &id,
                &metadata,
                stream::single(b"short".to_vec()),
                Timestamp::now(),
            )
            .await
            .unwrap();

        match backend
            .get_object(&id, Timestamp::now(), Some(ByteRange::From(100)))
            .await
        {
            Err(error) if matches!(error.kind(), ErrorKind::RangeNotSatisfiable { total: 5 }) => {}
            Err(other) => panic!("expected RangeNotSatisfiable, got: {other:?}"),
            Ok(_) => panic!("expected RangeNotSatisfiable, got Ok"),
        }
    }

    #[cfg(feature = "storage-cogs")]
    #[tokio::test]
    async fn change_stream_reports_size_written_to_disk() {
        let (_tempdir, backend, producer) = make_backend_with_change_stream();
        let id = make_id();
        let metadata = Metadata {
            expiration_policy: ExpirationPolicy::TimeToLive(Duration::from_hours(1)),
            time_expires: Some(Timestamp::now() + Duration::from_hours(1)),
            ..Default::default()
        };
        let payload = b"oh hai!";

        backend
            .put_object(
                &id,
                &metadata,
                stream::single(payload.to_vec()),
                Timestamp::now(),
            )
            .await
            .unwrap();

        let file = tokio::fs::read(backend.path(&id)).await.unwrap();

        let records = producer.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].op_type, OpType::Write);
        assert_eq!(records[0].shared_resource_id, "filesystem_objectstore");
        assert_eq!(records[0].app_feature, "testing");
        assert_eq!(
            records[0].size,
            Some(file.len() as u64),
            "the metadata header line counts towards the reported size"
        );
        assert!(records[0].expiration_time.is_some());
    }

    #[cfg(feature = "storage-cogs")]
    #[tokio::test]
    async fn change_stream_reports_resumable_upload_size() {
        let (_tempdir, backend, producer) = make_backend_with_change_stream();
        let id = make_id();
        let metadata = Metadata {
            expiration_policy: ExpirationPolicy::TimeToLive(Duration::from_hours(1)),
            time_expires: Some(Timestamp::now() + Duration::from_hours(1)),
            ..Default::default()
        };
        let payload = b"oh hai!";
        let upload_length = NonZeroU64::new(payload.len() as u64).unwrap();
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

        // Session creation alone does not report a stored object.
        assert!(producer.records().is_empty());

        // Completing the upload reports the published file's full stored size.
        assert_eq!(
            backend
                .put_chunk(
                    &token,
                    0,
                    payload.len() as u64,
                    stream::single(payload.to_vec()),
                )
                .await
                .unwrap(),
            UploadProgress::Complete
        );

        let file = tokio::fs::read(backend.path(&id)).await.unwrap();
        let records = producer.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].op_type, OpType::Write);
        assert_eq!(records[0].size, Some(file.len() as u64));
        assert!(records[0].expiration_time.is_some());
    }

    #[cfg(feature = "storage-cogs")]
    #[tokio::test]
    async fn change_stream_reports_deletes_on_success() {
        let (_tempdir, backend, producer) = make_backend_with_change_stream();
        let id = make_id();

        // Try to delete a non-existent object. Don't emit a message.
        backend
            .delete_object(&id, Timestamp::now())
            .await
            .expect("deleting a non-existent object returns Ok(())");
        assert!(producer.records().is_empty());

        backend
            .put_object(
                &id,
                &Metadata::default(),
                stream::single(b"hi".to_vec()),
                Timestamp::now(),
            )
            .await
            .unwrap();
        producer.clear();

        backend.delete_object(&id, Timestamp::now()).await.unwrap();

        let records = producer.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].op_type, OpType::Delete);
    }
}
