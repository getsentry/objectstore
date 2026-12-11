//! Low-level client API for resumable uploads.
//!
//! Enable the `resumable-upload-api` feature to use this API.
//! It maps directly to the server operations and is intended for advanced use cases that need
//! low-level protocol calls.
//! The client also uses this API internally for eligible `Session::put` calls.

// Automatic uploads use only part of this module when the public API is disabled.
#![cfg_attr(not(feature = "resumable-upload-api"), allow(dead_code))]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::{fmt, io};

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, future, stream};
use objectstore_types::metadata::Metadata;
use objectstore_types::resumable::{
    CompleteUploadResponse, CreateSessionResponse, HEADER_UPLOAD_LENGTH, HEADER_UPLOAD_OFFSET,
    UploadOffset,
};
use reqwest::{Body, Method, Response, StatusCode};
use serde::Serialize;
use tokio::io::AsyncRead;
use tokio_util::io::ReaderStream;

pub use objectstore_types::resumable::{SessionToken, UploadProgress};

use crate::instrument::{OperationSpan, record_field};
use crate::response::ResponseExt as _;
use crate::{ClientStream, Compression, Error, ExpirationPolicy, ObjectKey, Session};

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum UploadType {
    Resumable,
}

#[derive(Serialize)]
struct UploadTypeQuery {
    upload_type: UploadType,
}

#[derive(Serialize)]
struct SessionQuery<'a> {
    session: &'a SessionToken,
}

/// A handle bound to one resumable upload session.
///
/// See the [crate-level documentation](crate#resumable-upload-api) for more information and
/// examples on using this API.
#[derive(Clone, Debug)]
pub struct ResumableUpload {
    session: Session,
    key: ObjectKey,
    token: SessionToken,
    total_length: Option<u64>,
    granularity: Option<u64>,
}

#[cfg(feature = "resumable-upload-api")]
impl Session {
    /// Starts building a resumable upload for an object with `object_length` bytes.
    ///
    /// `object_length` is the total length of the object to be uploaded.
    /// Unlike regular uploads, the client does not automatically compress chunk contents.
    /// The caller must pre-compress the object according to `compression`, then create the upload
    /// with the post-compression `object_length`. Offsets similarly refer to the bytes after compression.
    ///
    /// The client generates a random object key unless one is supplied with
    /// [`CreateResumableUploadBuilder::key`].
    pub fn create_upload(&self, object_length: u64) -> CreateResumableUploadBuilder {
        let metadata = Metadata {
            expiration_policy: self.scope.usecase().expiration_policy(),
            ..Default::default()
        };

        CreateResumableUploadBuilder::new(
            self.clone(),
            object_length,
            crate::key::generate_key(),
            metadata,
        )
    }

    /// Reconstructs a resumable upload handle without contacting the server.
    ///
    /// The `key` and `token` must come from the same previously created upload and scope. The
    /// server rejects a mismatched or unknown token when an operation is sent.
    pub fn resume_upload(&self, key: impl Into<ObjectKey>, token: SessionToken) -> ResumableUpload {
        ResumableUpload::new(self.clone(), key.into(), token)
    }
}

impl ResumableUpload {
    fn new(session: Session, key: ObjectKey, token: SessionToken) -> Self {
        Self {
            session,
            key,
            token,
            total_length: None,
            granularity: None,
        }
    }

    /// Returns the object key bound to this upload.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns the session token bound to this upload.
    pub fn token(&self) -> &SessionToken {
        &self.token
    }

    /// Returns this upload's granularity in bytes, if known.
    ///
    /// The granularity is the persistence unit for non-final chunks: chunks shorter than one
    /// unit are rejected, and larger chunks may persist only an aligned prefix.
    pub fn granularity(&self) -> Option<u64> {
        self.granularity
    }

    /// Builds a request for the server's authoritative upload progress.
    pub fn progress(&self) -> UploadProgressBuilder {
        UploadProgressBuilder {
            upload: self.clone(),
        }
    }

    /// Builds a request to write `chunk` starting at `offset`.
    ///
    /// `put` doesn't perform any automatic compression of the payload, so the caller is
    /// responsible for applying compression to the entire payload beforehand and passing chunks
    /// of the already compressed payload to this method.
    ///
    /// The returned progress contains the authoritative server offset, which should be used for
    /// subsequent requests.
    pub fn put(&self, offset: u64, chunk: impl Into<Bytes>) -> PutChunkBuilder {
        self.put_chunk(offset, UploadChunk::Buffer(chunk.into()))
    }

    /// Builds a request to write a streaming chunk of `length` bytes at `offset`.
    ///
    /// The stream must yield exactly `length` bytes and then end successfully. The client
    /// checks this before sending the final bytes (before the request for zero-length uploads).
    ///
    /// If this upload records compression, those bytes must come from the object after it
    /// has been compressed in full.
    pub fn put_stream(&self, offset: u64, length: u64, stream: ClientStream) -> PutChunkBuilder {
        self.put_chunk(
            offset,
            UploadChunk::Stream {
                source: stream,
                length,
            },
        )
    }

    /// Builds a request to write an [`AsyncRead`] chunk of `length` bytes at `offset`.
    ///
    /// The reader must produce exactly `length` bytes and then reach EOF successfully,
    /// with the same validation as [`Self::put_stream`]. If this upload records compression,
    /// those bytes must come from the object after it has been compressed in full.
    pub fn put_read<R>(&self, offset: u64, length: u64, reader: R) -> PutChunkBuilder
    where
        R: AsyncRead + Send + Sync + 'static,
    {
        self.put_stream(offset, length, ReaderStream::new(reader).boxed())
    }

    fn put_chunk(&self, offset: u64, chunk: UploadChunk) -> PutChunkBuilder {
        PutChunkBuilder {
            upload: self.clone(),
            offset,
            chunk,
        }
    }

    fn validate_chunk_length(&self, offset: u64, chunk_length: u64) -> crate::Result<()> {
        let (Some(granularity), Some(total_length)) = (self.granularity, self.total_length) else {
            // A reconstructed handle cannot tell whether this is the final chunk. The backend
            // retains the authoritative total length and validates the request.
            return Ok(());
        };
        if granularity == 0 || chunk_length == 0 || chunk_length >= granularity {
            return Ok(());
        }
        if !offset
            .checked_add(chunk_length)
            .is_some_and(|end| end < total_length)
        {
            return Ok(());
        }

        Err(Error::ChunkTooSmall {
            chunk_length,
            upload_granularity: granularity,
        })
    }

    /// Builds a request to cancel this upload session, discarding any uploaded bytes.
    pub fn cancel(&self) -> CancelUploadBuilder {
        CancelUploadBuilder {
            upload: self.clone(),
        }
    }

    fn span(&self, op: &'static str) -> OperationSpan {
        OperationSpan::storage(op, &self.session, Some(&self.key))
    }

    fn request(&self, method: Method) -> crate::Result<reqwest::RequestBuilder> {
        Ok(self
            .session
            .request(method, &self.key)?
            .query(&SessionQuery {
                session: &self.token,
            }))
    }
}

/// A builder for creating a resumable upload.
#[derive(Debug)]
pub struct CreateResumableUploadBuilder {
    session: Session,
    total_length: u64,
    key: ObjectKey,
    metadata: Metadata,
}

impl CreateResumableUploadBuilder {
    pub(crate) fn new(
        session: Session,
        total_length: u64,
        key: ObjectKey,
        metadata: Metadata,
    ) -> Self {
        Self {
            session,
            total_length,
            key,
            metadata,
        }
    }

    /// Sets an explicit object key instead of the random one generated when this builder was
    /// created. An empty key keeps the generated one.
    pub fn key(mut self, key: impl Into<ObjectKey>) -> Self {
        let key = key.into();
        if !key.is_empty() {
            self.key = key;
        }
        self
    }

    /// Sets the object's content type.
    pub fn content_type(mut self, content_type: impl Into<Cow<'static, str>>) -> Self {
        self.metadata.content_type = content_type.into();
        self
    }

    /// Sets the object's expiration policy.
    pub fn expiration_policy(mut self, expiration_policy: ExpirationPolicy) -> Self {
        self.metadata.expiration_policy = expiration_policy;
        self
    }

    /// Sets the compression algorithm recorded in this object's metadata.
    ///
    /// Unlike regular uploads, the client does not automatically compress chunk contents.
    /// The caller must pre-compress the object according to `compression`, then create the upload
    /// with the post-compression `object_length`. Offsets similarly refer to the bytes after compression.
    ///
    /// By default, no compression is set.
    pub fn compression(mut self, compression: impl Into<Option<Compression>>) -> Self {
        self.metadata.compression = compression.into();
        self
    }

    /// Sets the origin of the object, typically the IP address of the original source.
    pub fn origin(mut self, origin: impl Into<String>) -> Self {
        self.metadata.origin = Some(origin.into());
        self
    }

    /// Sets the filename recorded for the object.
    pub fn filename(mut self, filename: impl Into<String>) -> Self {
        self.metadata.filename = Some(filename.into());
        self
    }

    /// Replaces all custom metadata for the object.
    ///
    /// Keys are validated like in [`PutBuilder::set_metadata`](crate::PutBuilder::set_metadata),
    /// but in [`send`](Self::send).
    pub fn set_metadata(mut self, metadata: impl Into<BTreeMap<String, String>>) -> Self {
        self.metadata.custom = metadata.into();
        self
    }

    /// Adds or replaces one custom metadata entry.
    ///
    /// The key is validated like in
    /// [`PutBuilder::append_metadata`](crate::PutBuilder::append_metadata), but in
    /// [`send`](Self::send).
    pub fn append_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.custom.insert(key.into(), value.into());
        self
    }

    /// Creates the resumable upload and returns a handle bound to it.
    ///
    /// Returns `None` when the server declines resumable uploads for this object.
    /// Callers should fall back to a regular [`Session::put`] in that case.
    pub async fn send(self) -> crate::Result<Option<ResumableUpload>> {
        let span = OperationSpan::storage(
            "objectstore.resumable.create",
            &self.session,
            Some(&self.key),
        );
        span.instrument(self.execute()).await
    }

    async fn execute(mut self) -> crate::Result<Option<ResumableUpload>> {
        let key = std::mem::take(&mut self.key);
        crate::metadata::normalize_keys(&mut self.metadata)?;
        let request = self
            .session
            .request(Method::PUT, &key)?
            .query(&UploadTypeQuery {
                upload_type: UploadType::Resumable,
            })
            .headers(self.metadata.to_headers("")?)
            .header(HEADER_UPLOAD_LENGTH, self.total_length.to_string());
        let response = request.send().await?;

        match response.status() {
            StatusCode::OK => {}
            StatusCode::NOT_IMPLEMENTED => {
                response.drain_body().await;
                return Ok(None);
            }
            status => {
                let response = response.error_for_status_and_drain().await?;
                response.drain_body().await;
                return Err(Error::MalformedResponse(format!(
                    "unexpected HTTP status {status} while creating a resumable upload"
                )));
            }
        }

        let response: CreateSessionResponse = response.json().await?;
        record_field("objectstore.key", response.key.as_str());
        let upload = ResumableUpload {
            session: self.session,
            key: response.key,
            token: response.session,
            total_length: Some(self.total_length),
            granularity: Some(response.granularity),
        };
        Ok(Some(upload))
    }
}

/// A builder for [`ResumableUpload::progress`].
#[derive(Debug)]
pub struct UploadProgressBuilder {
    upload: ResumableUpload,
}

impl UploadProgressBuilder {
    /// Queries the server's authoritative upload progress.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ResumableUploadUnavailable`] when the session expired, was canceled, or
    /// could not be found. The upload must be restarted with a new session in that case.
    pub async fn send(self) -> crate::Result<UploadProgress> {
        let span = self.upload.span("objectstore.resumable.progress");
        span.instrument(self.execute()).await
    }

    async fn execute(self) -> crate::Result<UploadProgress> {
        let response = self
            .upload
            .request(Method::PUT)?
            .header(HEADER_UPLOAD_OFFSET, "*")
            .send()
            .await?;
        parse_progress_response(response).await
    }
}

/// A builder for [`ResumableUpload::put`], [`ResumableUpload::put_stream`], or
/// [`ResumableUpload::put_read`].
pub struct PutChunkBuilder {
    upload: ResumableUpload,
    offset: u64,
    chunk: UploadChunk,
}

/// An upload payload whose byte count is derived from its buffer or checked against its stream.
enum UploadChunk {
    Buffer(Bytes),
    Stream { source: ClientStream, length: u64 },
}

impl UploadChunk {
    fn len(&self) -> u64 {
        match self {
            Self::Buffer(bytes) => bytes.len() as u64,
            Self::Stream { length, .. } => *length,
        }
    }

    /// Builds a body that checks the declared length and successful source EOF before
    /// yielding the final bytes, since HTTP may stop polling at Content-Length.
    async fn into_body(self) -> io::Result<Body> {
        let (stream, length) = match self {
            Self::Buffer(bytes) => return Ok(Body::from(bytes)),
            Self::Stream { source, length } => (source, length),
        };
        let stream = stream
            .try_filter(|chunk| future::ready(!chunk.is_empty()))
            .fuse();
        let stream = stream::try_unfold((stream, length), |(mut stream, remaining)| async move {
            let Some(chunk) = stream.try_next().await? else {
                return if remaining == 0 {
                    Ok(None)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "upload stream is too short",
                    ))
                };
            };
            let remaining = remaining.checked_sub(chunk.len() as u64).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "upload stream is too long")
            })?;
            if remaining == 0 && stream.try_next().await?.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "upload stream is too long",
                ));
            }
            Ok(Some((chunk, (stream, remaining))))
        });

        // A zero-length HTTP body may never be polled at all.
        if length == 0 {
            futures_util::pin_mut!(stream);
            stream.try_next().await?;
            return Ok(Body::default());
        }
        Ok(Body::wrap_stream(stream))
    }
}

impl fmt::Debug for PutChunkBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PutChunkBuilder")
            .field("upload", &self.upload)
            .field("offset", &self.offset)
            .field("length", &self.chunk.len())
            .finish()
    }
}

impl PutChunkBuilder {
    /// Writes this chunk and returns the server's authoritative progress.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UploadOffsetMismatch`] with the server's authoritative offset when
    /// `offset` differs from the server's current offset.
    /// Returns [`Error::ResumableUploadUnavailable`] when the session expired, was canceled, or
    /// could not be found. The upload must be restarted with a new session in that case.
    /// Returns [`Error::ChunkTooSmall`] before sending the request when this is known to be a
    /// non-final chunk shorter than the upload granularity.
    ///
    /// ```rust,ignore
    /// let offset = match upload.put(offset, chunk).send().await {
    ///     Ok(UploadProgress::Complete) => return Ok(()),
    ///     Ok(UploadProgress::Incomplete { offset }) => offset,
    ///     Err(Error::UploadOffsetMismatch { offset }) => offset,
    ///     Err(error @ Error::ResumableUploadUnavailable) => todo!("retry the whole upload"),
    ///     Err(error) => todo!("handle error"),
    /// };
    /// ```
    pub async fn send(self) -> crate::Result<UploadProgress> {
        let span = self.upload.span("objectstore.resumable.put");
        span.instrument(self.execute()).await
    }

    async fn execute(self) -> crate::Result<UploadProgress> {
        let length = self.chunk.len();
        record_field("objectstore.offset", self.offset);
        record_field("objectstore.size", length);
        self.upload.validate_chunk_length(self.offset, length)?;
        let body = self.chunk.into_body().await?;
        let response = self
            .upload
            .request(Method::PUT)?
            .header(HEADER_UPLOAD_OFFSET, self.offset.to_string())
            .header(reqwest::header::CONTENT_LENGTH, length)
            .body(body)
            .send()
            .await?;
        parse_progress_response(response).await
    }
}

/// A builder for [`ResumableUpload::cancel`].
#[derive(Debug)]
pub struct CancelUploadBuilder {
    upload: ResumableUpload,
}

impl CancelUploadBuilder {
    /// Cancels this upload and discards any bytes already uploaded.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ResumableUploadUnavailable`] when the session expired, was already
    /// canceled, or could not be found.
    pub async fn send(self) -> crate::Result<()> {
        let span = self.upload.span("objectstore.resumable.cancel");
        span.instrument(self.execute()).await
    }

    async fn execute(self) -> crate::Result<()> {
        let response = self.upload.request(Method::DELETE)?.send().await?;
        match response.status() {
            StatusCode::NO_CONTENT => {
                response.drain_body().await;
                Ok(())
            }
            StatusCode::NOT_FOUND | StatusCode::GONE => {
                response.drain_body().await;
                Err(Error::ResumableUploadUnavailable)
            }
            status => {
                let response = response.error_for_status_and_drain().await?;
                response.drain_body().await;
                Err(Error::MalformedResponse(format!(
                    "unexpected HTTP status {status} while canceling a resumable upload"
                )))
            }
        }
    }
}

async fn parse_progress_response(response: Response) -> crate::Result<UploadProgress> {
    match response.status() {
        status @ (StatusCode::NO_CONTENT | StatusCode::CONFLICT) => {
            let offset = parse_offset(&response);
            response.drain_body().await;
            let offset = offset.ok_or_else(|| {
                crate::Error::MalformedResponse(
                    "resumable upload response has no valid Upload-Offset header".into(),
                )
            })?;
            if status == StatusCode::CONFLICT {
                Err(Error::UploadOffsetMismatch { offset })
            } else {
                Ok(UploadProgress::Incomplete { offset })
            }
        }
        StatusCode::CREATED => {
            let _: CompleteUploadResponse = response.json().await?;
            Ok(UploadProgress::Complete)
        }
        StatusCode::NOT_FOUND | StatusCode::GONE => {
            response.drain_body().await;
            Err(Error::ResumableUploadUnavailable)
        }
        status => {
            let response = response.error_for_status_and_drain().await?;
            response.drain_body().await;
            Err(Error::MalformedResponse(format!(
                "unexpected HTTP status {status} while continuing a resumable upload"
            )))
        }
    }
}

fn parse_offset(response: &Response) -> Option<u64> {
    let value = response
        .headers()
        .get(HEADER_UPLOAD_OFFSET)?
        .to_str()
        .ok()?;
    match value.parse().ok()? {
        UploadOffset::At(offset) => Some(offset),
        UploadOffset::Unknown => None,
    }
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt;
    use http_body_util::BodyExt;

    use super::*;

    #[tokio::test]
    async fn upload_chunk_checks_length() {
        type Expected = Result<&'static [u8], ()>;
        let cases: &[(u64, &[&[u8]], Expected)] = &[
            (0, &[], Ok(b"")),
            (0, &[b"", b""], Ok(b"")),
            (0, &[b"x"], Err(())),
            (5, &[], Err(())),
            (5, &[b"hell"], Err(())),
            (5, &[b"hello!"], Err(())),
            (5, &[b"hello", b"!"], Err(())),
            (5, &[b"hello"], Ok(b"hello")),
            (5, &[b"", b"he", b"", b"llo", b""], Ok(b"hello")),
        ];
        for &(length, chunks, expected) in cases {
            let stream = stream::iter(chunks.iter().map(|c| Ok(Bytes::from_static(c)))).boxed();
            let result = async {
                let body = UploadChunk::Stream {
                    source: stream,
                    length,
                }
                .into_body()
                .await?;
                Ok::<_, Error>(body.collect().await?.to_bytes())
            }
            .await;
            assert_eq!(
                result.as_deref().map_err(|_| ()),
                expected,
                "length={length}, chunks={chunks:?}: {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn upload_chunk_checks_eof() {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        let stream = stream::unfold(receiver, |mut receiver| async {
            receiver.recv().await.map(|chunk| (Ok(chunk), receiver))
        })
        .boxed();
        let mut body = UploadChunk::Stream {
            source: stream,
            length: 5,
        }
        .into_body()
        .await
        .unwrap();

        sender.send(Bytes::from_static(b"he")).unwrap();
        let first = body
            .frame()
            .now_or_never()
            .expect("first chunk must not wait");
        assert_eq!(first.unwrap().unwrap().into_data().unwrap(), b"he"[..]);

        sender.send(Bytes::from_static(b"llo")).unwrap();
        assert!(
            body.frame().now_or_never().is_none(),
            "final chunk must wait for EOF"
        );
        drop(sender);
        assert_eq!(body.collect().await.unwrap().to_bytes(), b"llo"[..]);
    }
}
