from __future__ import annotations

import io
import random
import time
from collections.abc import Generator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from io import SEEK_END, BytesIO
from os import PathLike
from tempfile import TemporaryFile
from typing import IO, TYPE_CHECKING, cast
from urllib.parse import urlencode

import urllib3

from objectstore_client import _compression
from objectstore_client.errors import RequestError, raise_for_status
from objectstore_client.metadata import Compression, ExpirationPolicy
from objectstore_client.metrics import measure_storage_operation
from objectstore_client.tracing import storage_span

if TYPE_CHECKING:
    from _typeshed import WriteableBuffer

    from objectstore_client.client import Session


class ResumableUploadUnavailable(RequestError):
    """The upload session expired, was canceled, or could not be found."""


class UploadOffsetMismatch(RequestError):
    """The server rejected a chunk and reported its offset."""

    def __init__(self, offset: int, response: urllib3.BaseHTTPResponse):
        super().__init__(
            f"Upload offset mismatch (server holds {offset} bytes)",
            response.status,
            response.data.decode("utf-8", "replace"),
        )
        self.offset = offset


class ChunkTooSmall(ValueError):
    """A non-final chunk is shorter than the upload granularity."""


class NoUploadProgress(Exception):
    """A write completed without advancing the server's upload offset."""

    def __init__(self) -> None:
        super().__init__("Upload made no progress")


class UploadBodyTruncated(OSError):
    """The upload source ended before its declared length, e.g. a file shrank."""

    def __init__(self, missing: int) -> None:
        super().__init__(f"Upload source ended {missing} bytes early")
        self.missing = missing


@dataclass(frozen=True)
class UploadIncomplete:
    """The upload expects more bytes, starting at the given offset."""

    offset: int


@dataclass(frozen=True)
class UploadComplete:
    """The upload is complete."""


UploadProgress = UploadIncomplete | UploadComplete


def parse_progress_response(response: urllib3.BaseHTTPResponse) -> UploadProgress:
    if response.status == 409:
        raise UploadOffsetMismatch(int(response.headers["Upload-Offset"]), response)
    if response.status in (404, 410):
        raise_for_status(response, error_type=ResumableUploadUnavailable)
    raise_for_status(response)
    if response.status == 201:
        return UploadComplete()
    return UploadIncomplete(int(response.headers["Upload-Offset"]))


class ResumableUpload:
    """A handle bound to one resumable upload session."""

    def __init__(
        self,
        session: Session,
        key: str,
        token: str,
        total_length: int | None = None,
        granularity: int | None = None,
    ):
        self._session = session
        self._key = key
        self._token = token
        self._total_length = total_length
        self._granularity = granularity

    @property
    def key(self) -> str:
        return self._key

    @property
    def token(self) -> str:
        return self._token

    @property
    def granularity(self) -> int | None:
        """The persistence unit for non-final chunks, if known."""
        return self._granularity

    def progress(self) -> UploadProgress:
        """Query the server's authoritative offset.

        Raises `ResumableUploadUnavailable` for an unavailable session.
        """
        session = self._session
        query = urlencode({"session": self.token})
        headers = session._make_headers()
        headers["Upload-Offset"] = "*"
        with (
            storage_span(
                "resumable.progress", session._usecase, session._scope, key=self.key
            ),
            measure_storage_operation(
                session._metrics_backend, "resumable.progress", session._usecase.name
            ),
        ):
            response = session._pool.request(
                "PUT",
                f"{session._make_url(self.key)}?{query}",
                headers=headers,
                preload_content=True,
                decode_content=True,
            )
            return parse_progress_response(response)

    def put(
        self, offset: int, contents: bytes | tuple[IO[bytes], int]
    ) -> UploadProgress:
        """Uploads `contents` starting at `offset`.

        For streaming payloads, supply a tuple of the stream and its exact length
        in bytes.

        This method doesn't perform any automatic compression of the payload, so
        the caller is responsible for applying compression to the entire payload
        beforehand and passing chunks of the already compressed payload.

        Raises `UploadOffsetMismatch` when the server rejects the offset,
        `ResumableUploadUnavailable` for an unavailable session, or `ChunkTooSmall`
        for a non-final chunk shorter than the granularity.
        """
        if isinstance(contents, bytes):
            body: bytes | IO[bytes] = contents
            length = len(contents)
        else:
            body, length = contents

        if offset < 0 or length < 0:
            raise ValueError("Chunk offset and length must not be negative")
        if not isinstance(body, bytes):
            body = bounded_reader(body, length)
        if (
            self._granularity is not None
            and self._total_length is not None
            and 0 < length < self._granularity
            and offset + length < self._total_length
        ):
            raise ChunkTooSmall(
                f"Non-final chunk {length} is smaller than upload granularity "
                f"{self._granularity}"
            )

        session = self._session
        query = urlencode({"session": self.token})
        headers = session._make_headers()
        headers["Upload-Offset"] = str(offset)
        headers["Content-Length"] = str(length)
        # Disable pool retries that replay the body. The resumable upload loop
        # probes the persisted offset before resending data; connection retries
        # retain the pool's policy.
        retries = urllib3.Retry.from_int(session._pool.retries).new(
            read=0, status=0, other=0, raise_on_status=False
        )
        with (
            storage_span(
                "resumable.put",
                session._usecase,
                session._scope,
                key=self.key,
                offset=offset,
                size=length,
            ),
            measure_storage_operation(
                session._metrics_backend, "resumable.put", session._usecase.name
            ) as metrics,
        ):
            response = session._pool.request(
                "PUT",
                f"{session._make_url(self.key)}?{query}",
                headers=headers,
                body=body,
                retries=retries,
                preload_content=True,
                decode_content=True,
            )
            progress = parse_progress_response(response)
            metrics.record_size(length)
            return progress

    def cancel(self) -> None:
        """Cancels the upload session, discarding uploaded bytes."""
        session = self._session
        query = urlencode({"session": self.token})
        headers = session._make_headers()
        with (
            storage_span(
                "resumable.cancel", session._usecase, session._scope, key=self.key
            ),
            measure_storage_operation(
                session._metrics_backend, "resumable.cancel", session._usecase.name
            ),
        ):
            response = session._pool.request(
                "DELETE",
                f"{session._make_url(self.key)}?{query}",
                headers=headers,
                preload_content=True,
                decode_content=True,
            )
            error_type = (
                ResumableUploadUnavailable
                if response.status in (404, 410)
                else RequestError
            )
            raise_for_status(response, error_type=error_type)


@contextmanager
def prepare_body(
    contents: bytes | IO[bytes],
    source_size: int,
    compression: Compression | None,
    spool_dir: str | PathLike[str] | None,
) -> Generator[tuple[IO[bytes], int, int] | None]:
    """Yield the body, source size, and compressed size (equal if uncompressed).

    Reuse sized, seekable input when no compression is needed. Otherwise spool
    the compressed bytes without closing the caller's stream.
    Yield None if temporary-file creation fails, before consuming any input.
    """
    with (
        BytesIO(contents) if isinstance(contents, bytes) else nullcontext(contents)
    ) as source:
        if compression is None or compression == "none":
            yield source, source_size, source_size
            return

        try:
            # Owned by the `with` below; created here to catch only its OSError.
            temporary = TemporaryFile(dir=spool_dir)  # noqa: SIM115
        except OSError:
            yield None
            return

        with temporary as body:
            source_size, compressed_size = _compression.compress_into(
                source, body, compression
            )
            body.seek(0)
            yield body, source_size, compressed_size


def get_size(source: bytes | IO[bytes]) -> int | None:
    """Return the buffer length or remaining stream size, or None if unsupported.

    Streams are measured by seeking to the end, which may read data in transforming
    streams. Failure to restore the original position propagates so callers cannot
    upload from an unexpected position.
    """
    if isinstance(source, bytes):
        return len(source)

    try:
        if not source.seekable():
            return None
        start = source.tell()
    except (AttributeError, OSError):
        return None

    try:
        source.seek(0, SEEK_END)
        return max(0, source.tell() - start)
    except OSError:
        return None
    finally:
        source.seek(start)


class _BoundedReader(io.RawIOBase):
    """
    A readable stream over the next `length` bytes of `source`.

    This keeps a body within its declared `Content-Length`, even if `source` grows
    during the upload. If `source` ends early instead, reading raises
    `UploadBodyTruncated`, which aborts the request rather than leaving the server
    waiting for the missing bytes.

    Positions are those of `source`, so urllib3 can rewind a seekable body for
    retries and redirects. The stream covers positions from the start of the bound
    to its end; seeking before the start fails. If `source` is not seekable,
    neither is this reader. Closing this reader leaves `source` open.
    """

    def __init__(self, source: IO[bytes], length: int) -> None:
        if length < 0:
            raise ValueError("length must not be negative")
        self._source = source
        self._length = length
        self._remaining = length
        self._start: int | None = None
        try:
            if source.seekable():
                self._start = source.tell()
        except (AttributeError, OSError):
            pass

    def _check_open(self) -> None:
        if self.closed:
            raise ValueError("I/O operation on closed file")

    def _check_seekable(self) -> int:
        self._check_open()
        if self._start is None:
            raise io.UnsupportedOperation("source is not seekable")
        return self._start

    def readable(self) -> bool:
        self._check_open()
        return True

    def readinto(self, buffer: WriteableBuffer, /) -> int:
        self._check_open()
        view = memoryview(buffer).cast("B")
        data = self._source.read(min(len(view), self._remaining))
        if not data and view and self._remaining:
            raise UploadBodyTruncated(self._remaining)
        view[: len(data)] = data
        self._remaining -= len(data)
        return len(data)

    def seekable(self) -> bool:
        self._check_open()
        return self._start is not None

    def tell(self) -> int:
        self._check_seekable()
        return self._source.tell()

    def seek(self, offset: int, whence: int = io.SEEK_SET, /) -> int:
        start = self._check_seekable()
        end = start + self._length
        if whence == io.SEEK_SET:
            target = offset
        elif whence == io.SEEK_CUR:
            target = self._source.tell() + offset
        elif whence == io.SEEK_END:
            target = end + offset
        else:
            raise ValueError(f"invalid whence: {whence}")
        if target < start:
            raise OSError("cannot seek before the start of the stream")
        position = self._source.seek(target)
        self._remaining = max(0, end - position)
        return position


def bounded_reader(source: IO[bytes], length: int) -> IO[bytes]:
    """Return a stream yielding at most `length` bytes of `source` from its position."""
    return cast(IO[bytes], _BoundedReader(source, length))


def is_transient(error: Exception) -> bool:
    if isinstance(error, urllib3.exceptions.MaxRetryError):
        # Exhausted status retries carry ResponseError rather than the response.
        return isinstance(error.reason, urllib3.exceptions.ResponseError) or (
            isinstance(error.reason, Exception) and is_transient(error.reason)
        )
    if isinstance(error, RequestError):
        return error.status in (408, 429, 502, 503, 504)
    if isinstance(error, urllib3.exceptions.ProtocolError) and any(
        isinstance(arg, UploadBodyTruncated) for arg in error.args
    ):
        # urllib3 wraps errors from reading the body. A local source that ended
        # early fails the same way on every attempt, so it is not retried.
        return False
    return isinstance(
        error,
        (
            NoUploadProgress,
            urllib3.exceptions.ReadTimeoutError,
            urllib3.exceptions.ProtocolError,
        ),
    )


def upload(
    session: Session,
    body: IO[bytes],
    compressed_size: int,
    key: str | None = None,
    compression: Compression | None = None,
    content_type: str | None = None,
    metadata: dict[str, str] | None = None,
    expiration_policy: ExpirationPolicy | None = None,
    origin: str | None = None,
    filename: str | None = None,
) -> str | None:
    start = body.tell()
    # Any failure to start a resumable upload falls back to a single request.
    try:
        handle = session._create_upload(
            compressed_size,
            key=key,
            compression=compression,
            content_type=content_type,
            metadata=metadata,
            expiration_policy=expiration_policy,
            origin=origin,
            filename=filename,
        )
    except Exception:  # noqa: BLE001
        handle = None
    if handle is None:
        return None

    try:
        offset = 0
        retries = 0
        probe = False
        while True:
            try:
                if probe:
                    result = handle.progress()
                else:
                    body.seek(start + offset)
                    try:
                        result = handle.put(offset, (body, compressed_size - offset))
                    except UploadOffsetMismatch as error:
                        result = UploadIncomplete(error.offset)
                if (
                    isinstance(result, UploadIncomplete)
                    and result.offset == offset
                    and not probe
                ):
                    raise NoUploadProgress()
            except Exception as error:
                if not is_transient(error) or retries >= 2:
                    raise
                time.sleep(2 * 2**retries + random.uniform(0, 1))
                retries += 1
                probe = True
                continue

            if isinstance(result, UploadComplete):
                return handle.key
            if not offset <= result.offset <= compressed_size:
                raise ValueError("Invalid upload offset")
            if result.offset > offset:
                retries = 0
            offset = result.offset
            probe = False
    except Exception as error:
        # Cancellation is best effort; the upload error is raised below.
        try:
            handle.cancel()
        except Exception:  # noqa: BLE001
            pass
        status = error.status if isinstance(error, RequestError) else None
        response = error.response if isinstance(error, RequestError) else None
        raise RequestError("upload failed", status, response) from error
