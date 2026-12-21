"""Canonical JSON and payload hashing."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any

from ledger.models import REQUIRED_FIELDS


def canonical_json(obj: Any) -> str:
    """Sorted keys, no spaces, UTF-8 characters kept as-is."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def payload_hash(fields: Mapping[str, Any]) -> str:
    """sha256 of the canonical JSON of the business fields only (memo excluded)."""
    business = {k: fields[k] for k in REQUIRED_FIELDS if k in fields}
    return hashlib.sha256(canonical_json(business).encode("utf-8")).hexdigest()
