"""Restore the two source inputs omitted from the original Member A GitHub upload.

Uses only Python's standard library; verify hashes before atomically creating files.
Existing identical files are reused; differing files are never overwritten.
"""

import argparse
import gzip
import hashlib
import json
import os
import tempfile
from pathlib import Path

BUNDLE_ROOT = Path(__file__).resolve().parents[1]


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1048576), b""):
            digest.update(block)
    return digest.hexdigest()


def restore(root):
    assets = BUNDLE_ROOT / "data" / "source_assets"
    manifest = json.loads((assets / "manifest.json").read_text(encoding="utf-8"))
    results = []
    for entry in manifest["files"]:
        source = assets / entry["asset"]
        destination = root / entry["destination"]
        if destination.exists():
            if sha256(destination) != entry["sha256"]:
                raise FileExistsError(
                    f"{destination} differs from the A1 snapshot. Existing file preserved; choose a separate project folder."
                )
            results.append(
                {"path": entry["destination"], "status": "already_identical"}
            )
            continue
        destination.parent.mkdir(parents=True, exist_ok=True)
        opener = gzip.open if source.suffix == ".gz" else open
        temporary = None
        try:
            with opener(source, "rb") as data, tempfile.NamedTemporaryFile(
                dir=destination.parent, delete=False
            ) as output:
                temporary = Path(output.name)
                for block in iter(lambda: data.read(1048576), b""):
                    output.write(block)
            if (
                temporary.stat().st_size != entry["size_bytes"]
                or sha256(temporary) != entry["sha256"]
            ):
                raise ValueError(
                    f'Integrity check failed for {entry["asset"]}; destination not created.'
                )
            if destination.exists():
                raise FileExistsError(
                    f"{destination} appeared during restoration; existing file preserved."
                )
            os.replace(temporary, destination)
            results.append(
                {"path": entry["destination"], "status": "restored_and_hash_verified"}
            )
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=BUNDLE_ROOT,
        help="Destination project root; normally no argument is needed",
    )
    args = parser.parse_args()
    print(json.dumps(restore(args.root.resolve()), indent=2))
