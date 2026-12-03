"""Read a quality-gated warehouse release. A reader pins one immutable manifest."""

from __future__ import annotations

import csv
import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from time import monotonic


class Unavailable(Exception):
    """A published release or one of its files could not be read."""


@dataclass(frozen=True)
class Release:
    directory: Path
    manifest: dict

    @classmethod
    def current(cls, state: Path) -> Release:
        try:
            pointer = json.loads((state / "current.json").read_text(encoding="utf-8"))
            release_id = pointer["release_id"]
            if not isinstance(release_id, str) or not re.fullmatch(
                r"[a-zA-Z0-9_-]{1,128}", release_id
            ):
                raise ValueError("invalid release id")
            directory = state / "releases" / release_id
            manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
            if (
                manifest["release_id"] != release_id
                or manifest.get("quality_status") != "passed"
                or not isinstance(manifest["products"], dict)
            ):
                raise ValueError("inconsistent publication metadata")
        except (OSError, ValueError, KeyError, TypeError) as exc:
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

    def verify(self, name: str) -> None:
        with self.product(name).open("rb") as handle:
            digest = hashlib.file_digest(handle, "sha256").hexdigest()
        if digest != self.manifest["products"][name]["sha256"]:
            raise Unavailable("Published product failed its checksum")

    def page(
        self, name: str, offset: int, limit: int, filters: dict[str, str], seconds: float = 3.0
    ):
        deadline = monotonic() + seconds
        matches = 0
        rows = []
        try:
            with self.product(name).open(encoding="utf-8-sig", newline="") as handle:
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
        except TimeoutError:
            raise
        except (OSError, csv.Error) as exc:
            raise Unavailable("Published product could not be read") from exc
        return rows, None
