"""Read a quality-gated warehouse release. A reader pins one immutable manifest."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from time import monotonic

from warehouse.common import canonical


class Unavailable(Exception):
    """A published release or one of its files could not be read."""


class DigestReader(io.RawIOBase):
    """Update the release checksum on the same reads used for CSV parsing."""

    def __init__(self, file, deadline):
        self.file = file
        self.deadline = deadline
        self.digest = hashlib.sha256()

    def readable(self):
        return True

    def readinto(self, buffer):
        if self.deadline is not None and monotonic() > self.deadline:
            raise TimeoutError("Published product read exceeded its time budget")
        size = self.file.readinto(buffer)
        self.digest.update(memoryview(buffer)[:size])
        return size


@dataclass(frozen=True)
class Release:
    directory: Path
    manifest: dict

    @classmethod
    def current(cls, state: Path) -> Release:
        try:
            pointer = json.loads((state / "current.json").read_text(encoding="utf-8"))
            release_id = pointer["release_id"]
            if not isinstance(release_id, str) or not re.fullmatch(r"[a-f0-9]{64}", release_id):
                raise ValueError("invalid release id")
            directory = state / "releases" / release_id
            manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
            content = {k: v for k, v in manifest.items() if k not in {"release_id", "published_at"}}
            published = datetime.fromisoformat(manifest["published_at"])
            if (
                manifest["release_id"] != release_id
                or (
                    "published_at" in pointer
                    and pointer["published_at"] != manifest["published_at"]
                )
                or hashlib.sha256(canonical(content).encode()).hexdigest() != release_id
                or published.utcoffset() is None
                or date.fromisoformat(manifest["as_of"]).isoformat() != manifest["as_of"]
                or manifest.get("quality_status") != "passed"
                or not isinstance(manifest["products"], dict)
            ):
                raise ValueError("inconsistent publication metadata")
            for name, product in manifest["products"].items():
                if not (
                    re.fullmatch(r"[a-z_]+", name)
                    and product["file"] == name + ".csv"
                    and type(product["rows"]) is int
                    and product["rows"] >= 0
                    and re.fullmatch(r"[a-f0-9]{64}", product["sha256"])
                ):
                    raise ValueError("invalid product metadata")
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            raise Unavailable("No readable publication") from exc
        return cls(directory, manifest)

    def product(self, name: str) -> Path:
        try:
            entry = self.manifest["products"][name]
            if entry["file"] != name + ".csv" or not re.fullmatch(r"[a-z_]+", name):
                raise ValueError("unexpected product path")
            return self.directory / entry["file"]
        except (KeyError, TypeError, ValueError) as exc:
            raise Unavailable("Published product is unavailable") from exc

    @contextmanager
    def verified_csv(self, name: str, deadline: float | None = None):
        """Hash the exact bytes consumed, including the tail after a short page."""
        try:
            with self.product(name).open("rb", buffering=0) as file:
                reader = DigestReader(file, deadline)
                with io.BufferedReader(reader, buffer_size=65536) as raw:
                    with io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as stream:
                        yield stream
                        while raw.read(1024 * 1024):
                            pass
                if reader.digest.hexdigest() != self.manifest["products"][name]["sha256"]:
                    raise Unavailable("Published product failed its checksum")
        except TimeoutError:
            raise
        except (OSError, UnicodeError, csv.Error) as exc:
            raise Unavailable("Published product could not be read") from exc

    def verify(self, name: str) -> None:
        with self.verified_csv(name):
            pass

    def page(
        self, name: str, offset: int, limit: int, filters: dict[str, str], seconds: float = 3.0
    ):
        deadline = monotonic() + seconds
        matches = 0
        rows = []
        with self.verified_csv(name, deadline) as handle:
            for row in csv.DictReader(handle):
                if monotonic() > deadline:
                    raise TimeoutError("Narrow the filters or reduce the offset")
                if any(row.get(field) != value for field, value in filters.items()):
                    continue
                if matches >= offset:
                    if len(rows) == limit:
                        return rows, offset + limit
                    rows.append(row)
                matches += 1
        return rows, None
