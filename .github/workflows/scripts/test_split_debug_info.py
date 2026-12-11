import subprocess
import zipfile
from pathlib import Path
from typing import Any

import pytest
from split_debug_info import split_debug_info


def test_packages_debug_file_binary_and_sources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary = tmp_path / "objectstore"
    binary.write_bytes(b"binary")
    calls: list[tuple[str, ...]] = []

    def fake_run(args: tuple[str, ...], **kwargs: Any) -> None:
        assert kwargs == {"check": True}
        calls.append(args)
        if args[:2] == ("llvm-objcopy", "--only-keep-debug"):
            Path(args[3]).write_bytes(b"debug")
        elif args[0] == "sentry-cli":
            (tmp_path / "objectstore.src.zip").write_bytes(b"sources")

    monkeypatch.setattr(subprocess, "run", fake_run)
    output_dir = tmp_path / "artifacts" / "arm64"

    split_debug_info(binary, output_dir)

    debug_file = str(tmp_path / "objectstore.debug")
    assert calls == [
        ("llvm-objcopy", "--only-keep-debug", str(binary), debug_file),
        ("llvm-objcopy", "--strip-debug", "--strip-unneeded", str(binary)),
        ("llvm-objcopy", "--add-gnu-debuglink", debug_file, str(binary)),
        ("sentry-cli", "difutil", "bundle-sources", debug_file),
    ]
    with zipfile.ZipFile(output_dir / "objectstore-debug.zip") as archive:
        assert archive.read("objectstore.debug") == b"debug"
        assert archive.read("objectstore") == b"binary"
    assert (output_dir / "objectstore.src.zip").read_bytes() == b"sources"
    assert binary.exists(), "the stripped binary stays in place for the Docker build"


def test_fails_when_a_tool_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def failing_run(args: tuple[str, ...], **kwargs: Any) -> None:
        raise subprocess.CalledProcessError(1, args)

    monkeypatch.setattr(subprocess, "run", failing_run)

    with pytest.raises(subprocess.CalledProcessError):
        split_debug_info(tmp_path / "objectstore", tmp_path / "artifacts")
