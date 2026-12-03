"""Portable identity for independently supplied source controls."""

import hashlib
import json


def control_digest(controls: dict) -> str:
    encoded = json.dumps(
        controls, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
