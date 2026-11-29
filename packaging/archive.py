"""Create a Linux distribution archive with source license notices."""

import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile


def archive(binary, target, output):
    host_metadata = subprocess.check_output(["cargo", "metadata", "--locked", "--format-version=1",
                                             "--filter-platform", target], text=True)
    metadata = json.loads(host_metadata)
    package_paths = (Path(package["manifest_path"]).parent for package in metadata["packages"]
                     if package["source"] is not None)
    license_files = {}
    for package in sorted(set(package_paths)):
        for path in sorted(package.iterdir()):
            if path.is_file() and path.name.upper().startswith(("LICENSE", "LICENCE", "COPYING", "NOTICE", "UNLICENSE")):
                license_files[f"licenses/{package.name}/{path.name}"] = path
    manifest = "\n".join(sorted(f"{p['name']} {p['version']} {p['license'] or 'see source'}"
                                 for p in metadata["packages"] if p["source"] is not None)) + "\n"
    source = Path(__file__).resolve().parent.parent
    entries = {"weeny-scheduler": binary, "LICENSE": source / "LICENSE", "README.md": source / "README.md"}
    for directory in ("bench", "docs", "packaging", "tests"):
        for path in sorted((source / directory).rglob("*")):
            if path.is_file() and "__pycache__" not in path.parts:
                entries[path.relative_to(source).as_posix()] = path
    output.parent.mkdir(exist_ok=True, parents=True)
    with output.open("wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as zipped:
        with tarfile.open(fileobj=zipped, mode="w", format=tarfile.PAX_FORMAT) as archive_file:
            for name, path in sorted((entries | license_files).items()):
                data = path.read_bytes()
                info = tarfile.TarInfo(name)
                info.size = len(data)
                info.mode = 0o755 if name == "weeny-scheduler" else 0o644
                archive_file.addfile(info, io.BytesIO(data))
            info = tarfile.TarInfo("licenses/index.txt")
            manifest = manifest.encode()
            info.size = len(manifest)
            archive_file.addfile(info, io.BytesIO(manifest))
    with output.open("rb") as stream:
        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    output.with_name(output.name + ".sha256").write_text(f"{checksum}  {output.name}\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    archive(args.binary, args.target, args.output)


if __name__ == "__main__":
    main()
