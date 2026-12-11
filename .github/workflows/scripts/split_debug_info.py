#!/usr/bin/env python3
"""Split the debug info off a release binary and package the files Sentry needs.

Strips the binary in place, so the Docker image ships without debug info, and
writes two archives to the output directory:

- `<binary>-debug.zip` holds the debug file and the stripped binary. The debug
  file has the symbols and line tables. The stripped binary keeps the unwind
  tables (`.eh_frame`), which Sentry needs to walk the stack of a minidump.
- `<binary>.src.zip` is the source bundle for source context.
"""

import argparse
import shutil
import subprocess
import zipfile
from pathlib import Path


def run(*args: str) -> None:
    subprocess.run(args, check=True)


def split_debug_info(binary: Path, output_dir: Path) -> None:
    debug_file = binary.with_name(f"{binary.name}.debug")
    source_bundle = binary.with_name(f"{binary.name}.src.zip")

    run("llvm-objcopy", "--only-keep-debug", str(binary), str(debug_file))
    run("llvm-objcopy", "--strip-debug", "--strip-unneeded", str(binary))
    run("llvm-objcopy", "--add-gnu-debuglink", str(debug_file), str(binary))
    run("sentry-cli", "difutil", "bundle-sources", str(debug_file))

    output_dir.mkdir(parents=True, exist_ok=True)
    debug_zip = output_dir / f"{binary.name}-debug.zip"
    with zipfile.ZipFile(debug_zip, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.write(debug_file, debug_file.name)
        archive.write(binary, binary.name)
    shutil.move(source_bundle, output_dir / source_bundle.name)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="release binary to strip in place")
    parser.add_argument("output_dir", type=Path, help="directory for the archives")
    args = parser.parse_args()
    split_debug_info(args.binary, args.output_dir)


if __name__ == "__main__":
    main()
