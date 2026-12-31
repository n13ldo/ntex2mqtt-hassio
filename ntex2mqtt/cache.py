"""Optional on-disk cache of panel zones/areas/users (ported from src/cache.ts).

When ``cache: true`` is set, the app stores the zone/area/user/device data after
the first successful load and reuses it on subsequent starts, which avoids a slow
full re-read on every restart for large panels.
"""

from __future__ import annotations

import json
import os
from typing import Optional

CACHE_FILE = os.environ.get("NTEX2MQTT_CACHE_FILE", "/tmp/ntex2mqtt_cache.json")


def load_cache() -> Optional[dict]:
    try:
        with open(CACHE_FILE, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError):
        return None


def save_cache(cache: dict) -> bool:
    try:
        with open(CACHE_FILE, "w", encoding="utf-8") as fh:
            json.dump(cache, fh)
        return True
    except OSError:
        return False


def delete_cache() -> None:
    try:
        os.unlink(CACHE_FILE)
    except OSError:
        pass