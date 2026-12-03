"""Seal or validate one delivered interval, then invoke the quality-gated warehouse."""

import argparse
import hashlib
import json
import os
import shutil
import tempfile
from datetime import date
from pathlib import Path


def sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def seal(events, oracle, root, day):
    parent = root / "deliveries" / day.isoformat()
    parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=parent) as tmp:
        candidate = Path(tmp) / "candidate"
        candidate.mkdir()
        shutil.copyfile(events, candidate / "events.jsonl")
        shutil.copyfile(oracle, candidate / "oracle.json")
        if (
            json.loads((candidate / "oracle.json").read_text())["as_of"]
            != f"{day}T23:59:59.999999Z"
        ):
            raise ValueError("Source control cutoff differs from delivery day")
        manifest = {name: sha256(candidate / name) for name in ("events.jsonl", "oracle.json")}
        contents = json.dumps(manifest, sort_keys=True).encode()
        (candidate / "manifest.json").write_bytes(contents)
        delivery = hashlib.sha256(contents).hexdigest()
        destination = parent / delivery
        try:
            os.rename(candidate, destination)
        except OSError:
            if not destination.is_dir():
                raise
        validate(root, day, delivery)
        return delivery


def validate(root, day, delivery):
    import re

    if not re.fullmatch("[0-9a-f]{64}", delivery):
        raise ValueError("Invalid delivery digest")
    folder = root / "deliveries" / day.isoformat() / delivery
    if sha256(folder / "manifest.json") != delivery:
        raise ValueError("Manifest digest mismatch")
    expected = json.loads((folder / "manifest.json").read_text())
    if set(expected) != {"events.jsonl", "oracle.json"} or any(
        sha256(folder / k) != v for k, v in expected.items()
    ):
        raise ValueError("Delivery digest mismatch")
    return folder


def resolve(root, day, requested):
    if requested:
        return requested
    candidates = [
        p.name
        for p in (root / "deliveries" / day.isoformat()).iterdir()
        if p.is_dir() and len(p.name) == 64
    ]
    if len(candidates) != 1:
        raise ValueError("Select a delivery digest for this interval")
    return candidates[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["seal", "validate", "publish"])
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument("--delivery")
    parser.add_argument("--events", type=Path)
    parser.add_argument("--oracle", type=Path)
    args = parser.parse_args()
    if args.action == "seal":
        if not args.events or not args.oracle:
            parser.error("seal needs --events and --oracle")
        print(seal(args.events, args.oracle, args.root, args.day))
        return
    selected = resolve(args.root, args.day, args.delivery)
    src = validate(args.root, args.day, selected)
    if args.action == "publish":
        from warehouse.run import publish

        result = publish(
            src / "events.jsonl",
            args.root / "warehouse" / args.day.isoformat(),
            args.day,
            src / "oracle.json",
        )
        print(result["release_id"])
    else:
        print(selected)


if __name__ == "__main__":
    main()
