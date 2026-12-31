"""Optional on-disk cache of panel zones/areas/users (ported from src/cache.ts).

When ``cache: true`` is set, the app stores the zone/area/user/device data after
the first successful load and reuses it on subsequent starts, which avoids a slow
full re-read on every restart for large panels.
"""

from __future__ import annotations

import json
import os
from typing import Optional

DEFAULT_CACHE_FILE = "/tmp/ntex2mqtt_cache.json"


def cache_file() -> str:
    """Resolve the cache file path at call time so tests can redirect it."""
    return os.environ.get("NTEX2MQTT_CACHE_FILE", DEFAULT_CACHE_FILE)


def load_cache() -> Optional[dict]:
    try:
        with open(cache_file(), "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError):
        return None


def save_cache(cache: dict) -> bool:
    try:
        with open(cache_file(), "w", encoding="utf-8") as fh:
            json.dump(cache, fh)
        return True
    except OSError:
        return False


def delete_cache() -> None:
    try:
        os.unlink(cache_file())
    except OSError:
        pass