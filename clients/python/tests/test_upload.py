import gzip
import uuid
from io import BytesIO
from typing import Any, cast
from unittest.mock import Mock

import pytest
import urllib3
import zstandard
from objectstore_client import Client, RequestError, Session, Usecase
from objectstore_client._resumable import NoUploadProgress
from objectstore_client.metadata import Compression


@pytest.fixture
def session(monkeypatch: pytest.MonkeyPatch) -> Session:
    monkeypatch.setattr("objectstore_client._resumable.time.sleep", Mock())
    return Client("http://localhost:8888").session(
        Usecase("test", compression="none", resumable_threshold_bytes=4)
    )


@pytest.mark.parametrize("complete", [False, True])
@pytest.mark.parametrize("offsets,delays", [([3], [2]), ([0, 3, 3, 6], [2, 4, 2, 4])])
def test_failure_recovery(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
    complete: bool,
    offsets: list[int],
    delays: list[int],
) -> None:
    failure = urllib3.exceptions.ReadTimeoutError(session._pool, "/", "lost response")
    responses: list[urllib3.HTTPResponse | Exception] = [
        urllib3.HTTPResponse(status=201, body=b'{"key":"key","session":"token"}')
    ]
    for index, offset in enumerate(offsets):
        responses.extend(
            [
                failure,
                urllib3.HTTPResponse(
                    status=201 if complete and index == len(offsets) - 1 else 204,
                    headers={"Upload-Offset": str(offset)},
                ),
            ]
        )
    responses.append(urllib3.HTTPResponse(status=201))
    outcomes = Mock(side_effect=responses)
    sleep = Mock()
    monkeypatch.setattr("objectstore_client._resumable.time.sleep", sleep)
    sent = []

    def request(*args: Any, **kwargs: Any) -> urllib3.HTTPResponse:
        if body := kwargs.get("body"):
            sent.append((kwargs["headers"]["Upload-Offset"], body.read()))
        return outcomes()

    monkeypatch.setattr(session._pool, "_make_request", request)
    source = BytesIO(b"prefixabcdefgh")
    source.seek(len(b"prefix"))
    assert session.put(source) == "key"
    assert not source.closed
    write_offsets = [0, *offsets[:-1]] if complete else [0, *offsets]
    assert sent == [(str(offset), b"abcdefgh"[offset:]) for offset in write_offsets]
    assert sleep.call_count == len(delays)
    for call, delay in zip(sleep.call_args_list, delays, strict=True):
        assert delay <= call.args[0] <= delay + 1


@pytest.mark.parametrize("failure_kind", ["timeout", "status", "no_progress"])
def test_retry_exhaustion(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
    failure_kind: str,
) -> None:
    failure = urllib3.exceptions.ReadTimeoutError(session._pool, "/", "lost response")
    sleep = Mock()
    monkeypatch.setattr("objectstore_client._resumable.time.sleep", sleep)

    def request(*args: Any, **kwargs: Any) -> urllib3.HTTPResponse:
        headers = kwargs["headers"]
        if args[1] == "DELETE":
            return urllib3.HTTPResponse(status=204)
        if "Upload-Length" in headers:
            return urllib3.HTTPResponse(
                status=201, body=b'{"key":"key","session":"token"}'
            )
        if headers["Upload-Offset"] == "*":
            return urllib3.HTTPResponse(status=204, headers={"Upload-Offset": "0"})
        if failure_kind == "status":
            return urllib3.HTTPResponse(status=503, body=b"unavailable")
        if failure_kind == "no_progress":
            return urllib3.HTTPResponse(status=204, headers={"Upload-Offset": "0"})
        raise failure

    make_request = Mock(side_effect=request)
    monkeypatch.setattr(session._pool, "_make_request", make_request)
    with pytest.raises(RequestError, match="^upload failed$") as raised:
        session.put(b"payload")
    if failure_kind == "status":
        assert isinstance(raised.value.__cause__, RequestError)
        assert raised.value.__cause__.status == 503
        assert raised.value.response == "unavailable"
    elif failure_kind == "timeout":
        assert isinstance(raised.value.__cause__, urllib3.exceptions.MaxRetryError)
        assert raised.value.__cause__.reason is failure
        assert raised.value.response is None
    else:
        assert isinstance(raised.value.__cause__, NoUploadProgress)
        assert str(raised.value.__cause__) == "Upload made no progress"
    # Creation, two progress queries, three writes, and cancellation.
    assert make_request.call_count == 1 + 2 + 3 + 1
    assert sleep.call_count == 2
    for call, delay in zip(sleep.call_args_list, [2, 4], strict=True):
        assert delay <= call.args[0] <= delay + 1


def test_sizing_must_restore_position(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = Mock(wraps=BytesIO(b"payload"))
    source.seek.side_effect = [None, OSError("cannot restore position")]
    request = Mock()
    monkeypatch.setattr(session._pool, "request", request)

    with pytest.raises(OSError, match="cannot restore position"):
        session.put(source)

    request.assert_not_called()


@pytest.mark.parametrize("compression", ["gzip", "zstd"])
def test_put_downloaded_compressed_stream(
    session: Session, monkeypatch: pytest.MonkeyPatch, compression: Compression
) -> None:
    payload = b"downloaded data" * 100
    compressed = (
        gzip.compress(payload)
        if compression == "gzip"
        else zstandard.ZstdCompressor().compress(payload)
    )
    download = urllib3.HTTPResponse(
        body=BytesIO(compressed),
        headers={"content-encoding": compression},
        preload_content=False,
        decode_content=False,
    )
    close_download = Mock(wraps=download.close)
    monkeypatch.setattr(download, "close", close_download)
    uploaded: list[bytes] = []

    def request(method: str, _url: str, **kwargs: Any) -> urllib3.HTTPResponse:
        if method == "GET":
            return download
        assert method == "PUT"
        assert "Content-Length" not in kwargs["headers"]
        uploaded.append(kwargs["body"].read())
        return urllib3.HTTPResponse(status=201, body=b'{"key":"copy"}')

    monkeypatch.setattr(session._pool, "request", request)
    retrieved = session.get("original")
    assert retrieved is not None
    assert not retrieved.payload.seekable()

    assert session.put(retrieved.payload, key="copy") == "copy"
    assert uploaded == [payload]
    assert not retrieved.payload.closed

    retrieved.payload.close()
    close_download.assert_called_once_with()


@pytest.mark.parametrize("threshold", [4, "none"])
def test_put_rejects_invalid_metadata_key_before_request(
    session: Session, monkeypatch: pytest.MonkeyPatch, threshold: int | str
) -> None:
    request = Mock()
    monkeypatch.setattr(session._pool, "request", request)
    monkeypatch.setattr(session._pool, "_make_request", request)

    with pytest.raises(ValueError, match="bad key"):
        session.put(
            b"payload",
            metadata={"ok": "1", "bad key": "2"},
            resumable_threshold_bytes=threshold,  # type: ignore[arg-type]
        )

    request.assert_not_called()


def test_put_sends_normalized_and_encoded_metadata_headers(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    request = Mock(return_value=Mock(status=200, json=Mock(return_value={"key": "k"})))
    monkeypatch.setattr(session._pool, "request", request)

    session.put(
        b"payload",
        metadata={"Source": "x", "a:b": "y", "c%d": "z"},
        resumable_threshold_bytes="none",
    )

    headers = request.call_args.kwargs["headers"]
    assert headers["x-snme-source"] == "x"
    assert headers["x-snme-a%3ab"] == "y"
    assert headers["x-snme-c%25d"] == "z"


class _ReadOnlyStream:
    """A stream that supports neither `tell` nor `seek`."""

    def __init__(self, data: bytes) -> None:
        self._inner = BytesIO(data)

    def read(self, size: int = -1) -> bytes:
        return self._inner.read(size)


def _direct_session(
    monkeypatch: pytest.MonkeyPatch, compression: Compression
) -> Session:
    """Return a session whose uploads are direct: one request, not resumable.

    Resumable uploads spool the body to a temporary file and send it in chunks
    with their own retry loop. Disabling them makes every `put` use `_put_direct`,
    whose retries come from the urllib3 pool policy.
    """
    monkeypatch.setattr(urllib3.Retry, "sleep", Mock())
    return Client("http://localhost:8888").session(
        Usecase("test", compression=compression, resumable_threshold_bytes="none")
    )


def _failure(kind: str) -> urllib3.HTTPResponse | Exception:
    if kind == "reset":
        return urllib3.exceptions.ProtocolError(
            "Connection aborted.", ConnectionResetError()
        )
    return urllib3.HTTPResponse(status=503, body=b"unavailable")


@pytest.mark.parametrize("failure_kind", ["reset", "status"])
@pytest.mark.parametrize("source_kind", ["bytes", "file", "keyless"])
def test_direct_put_replays_rewindable_body(
    monkeypatch: pytest.MonkeyPatch, failure_kind: str, source_kind: str
) -> None:
    session = _direct_session(monkeypatch, "none")
    outcomes = Mock(
        side_effect=[
            _failure(failure_kind),
            urllib3.HTTPResponse(status=200, body=b'{"key":"key"}'),
        ]
    )
    sent = []
    urls = []

    def request(
        _conn: Any, method: str, url: str, **kwargs: Any
    ) -> urllib3.HTTPResponse:
        assert method == "PUT"
        urls.append(url)
        sent.append(kwargs["body"].read())
        return outcomes()

    monkeypatch.setattr(session._pool, "_make_request", request)
    source: bytes | BytesIO = b"payload"
    if source_kind == "file":
        source = BytesIO(b"prefixpayload")
        source.seek(len(b"prefix"))
    key = None if source_kind == "keyless" else "key"

    assert session.put(source, key=key) == "key"
    assert sent == [b"payload", b"payload"]
    assert len(set(urls)) == 1


@pytest.mark.parametrize("failure_kind", ["reset", "status"])
@pytest.mark.parametrize("source_kind", ["compressed", "non_seekable"])
def test_direct_put_does_not_replay_unrewindable_body(
    monkeypatch: pytest.MonkeyPatch, failure_kind: str, source_kind: str
) -> None:
    session = _direct_session(
        monkeypatch, "zstd" if source_kind == "compressed" else "none"
    )
    make_request = Mock(side_effect=[_failure(failure_kind)])
    monkeypatch.setattr(session._pool, "_make_request", make_request)
    source = BytesIO(b"payload")
    if source_kind == "non_seekable":
        source = cast(BytesIO, _ReadOnlyStream(b"payload"))

    expected: type[Exception] = (
        RequestError if failure_kind == "status" else urllib3.exceptions.HTTPError
    )
    with pytest.raises(expected):
        session.put(source, key="key")
    assert make_request.call_count == 1


@pytest.mark.parametrize("key", [None, ""])
def test_put_without_key_generates_uuid4_key(
    monkeypatch: pytest.MonkeyPatch, key: str | None
) -> None:
    session = _direct_session(monkeypatch, "none")
    requests = []

    def request(method: str, url: str, **kwargs: Any) -> urllib3.HTTPResponse:
        requests.append((method, url))
        generated = url.rsplit("/", 1)[1]
        return urllib3.HTTPResponse(
            status=200, body=f'{{"key":"{generated}"}}'.encode()
        )

    monkeypatch.setattr(session._pool, "request", request)

    first = session.put(b"payload", key=key)
    second = session.put(b"payload", key=key)

    assert [method for method, _ in requests] == ["PUT", "PUT"]
    assert first != second
    for generated in (first, second):
        parsed = uuid.UUID(generated)
        assert parsed.version == 4
        assert str(parsed) == generated


def test_get_retries_gateway_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    session = _direct_session(monkeypatch, "none")
    make_request = Mock(
        side_effect=[
            urllib3.HTTPResponse(status=504),
            urllib3.HTTPResponse(
                status=200, body=BytesIO(b"payload"), preload_content=False
            ),
        ]
    )
    monkeypatch.setattr(session._pool, "_make_request", make_request)

    response = session.get("key")
    assert response is not None
    assert response.payload.read() == b"payload"
    assert make_request.call_count == 2
