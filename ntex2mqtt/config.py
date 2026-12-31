"""Configuration loading and validation (ported from src/config.ts + config_schema.json).

Reads, in order of preference:
  1. ``/data/options.json``  — the Home Assistant add-on options file.
  2. ``./config.yml``        — a YAML file for standalone Docker use.

The JSON Schema from the original is reimplemented as explicit validation so we
keep the same defaults and produce the same friendly error messages without a
heavy validation dependency.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any

OPTIONS_JSON = "/data/options.json"
CONFIG_YML = "config.yml"

HOME_ASSISTANT_ARM_TYPES = (
    "armed_away",
    "armed_custom_bypass",
    "armed_home",
    "armed_night",
    "armed_vacation",
)

LOG_LEVELS = ("trace", "debug", "panel", "info", "warning", "error")


class ConfigError(Exception):
    pass


def _default_config() -> dict:
    return {
        "texecom": {"host": "", "udl_password": "1234", "port": 10001},
        "mqtt": {
            "host": "localhost",
            "port": None,
            "prefix": "texecom2mqtt",
            "username": "",
            "password": "",
            "client_id": "texecom2mqtt",
            "keepalive": 60,
            "clean": True,
            "retain": True,
            "retain_log": False,
            "qos": 0,
            "ca": None,
            "cert": None,
            "key": None,
            "reject_unauthorized": None,
        },
        "homeassistant": {"discovery": False, "prefix": "homeassistant"},
        "zones": [],
        "areas": [],
        "log": "info",
        "cache": False,
    }


def _apply_defaults(cfg: dict) -> dict:
    base = _default_config()
    for section in ("texecom", "mqtt", "homeassistant"):
        user_section = cfg.get(section) or {}
        if not isinstance(user_section, dict):
            raise ConfigError(f"'{section}' must be a mapping")
        for key, default in base[section].items():
            if key in user_section and user_section[key] is not None:
                base[section][key] = user_section[key]
    for key in ("zones", "areas"):
        value = cfg.get(key)
        if value is not None:
            if not isinstance(value, list):
                raise ConfigError(f"'{key}' must be a list")
            base[key] = value
    if "log" in cfg and cfg["log"] is not None:
        base["log"] = cfg["log"]
    if "cache" in cfg and cfg["cache"] is not None:
        base["cache"] = bool(cfg["cache"])
    return base


def _validate(cfg: dict) -> None:
    if not cfg["texecom"]["host"]:
        raise ConfigError("texecom.host is required (the panel IP address or hostname)")
    host = cfg["texecom"]["host"]
    if not isinstance(host, str):
        raise ConfigError("texecom.host must be a string")
    port = cfg["texecom"]["port"]
    if not isinstance(port, int) or not (1 <= port <= 65535):
        raise ConfigError(f"texecom.port must be an integer 1-65535, got {port!r}")
    if cfg["log"] not in LOG_LEVELS:
        raise ConfigError(f"log must be one of {', '.join(LOG_LEVELS)}, got {cfg['log']!r}")
    qos = cfg["mqtt"]["qos"]
    if qos not in (0, 1, 2):
        raise ConfigError(f"mqtt.qos must be 0, 1 or 2, got {qos!r}")
    for arm_field in ("full_arm", "part_arm_1", "part_arm_2", "part_arm_3"):
        for area in cfg["areas"]:
            value = area.get(arm_field)
            if value is not None and value not in HOME_ASSISTANT_ARM_TYPES:
                raise ConfigError(
                    f"areas[{area.get('id')}].{arm_field} must be one of "
                    f"{', '.join(HOME_ASSISTANT_ARM_TYPES)}, got {value!r}"
                )
    for area in cfg["areas"]:
        if "id" not in area:
            raise ConfigError("each area requires an 'id'")
    for zone in cfg["zones"]:
        if "id" not in zone:
            raise ConfigError("each zone requires an 'id'")


def load_config(path_options: str = OPTIONS_JSON, path_yaml: str = CONFIG_YML) -> dict:
    """Load and validate configuration. Raises :class:`ConfigError` on problems."""
    raw: Any = None
    source = None
    if os.path.exists(path_options):
        try:
            with open(path_options, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
            source = path_options
        except (OSError, json.JSONDecodeError) as exc:
            raise ConfigError(f"error reading {path_options}: {exc}") from exc
    elif os.path.exists(path_yaml):
        try:
            import yaml  # PyYAML
        except ImportError as exc:
            raise ConfigError(f"PyYAML is required to read {path_yaml}: {exc}") from exc
        try:
            with open(path_yaml, "r", encoding="utf-8") as fh:
                raw = yaml.safe_load(fh)
            source = path_yaml
        except (OSError, yaml.YAMLError) as exc:
            raise ConfigError(f"error reading {path_yaml}: {exc}") from exc
    else:
        raise ConfigError(f"could not find config file (looked for {path_options} and {path_yaml})")

    if raw is None:
        raise ConfigError(f"config file {source} is empty")
    if not isinstance(raw, dict):
        raise ConfigError(f"config file {source} must contain a mapping at the top level")

    cfg = _apply_defaults(raw)
    _validate(cfg)
    if not cfg["mqtt"]["retain"]:
        # Same advisory the original logs; not fatal.
        print("WARNING: MQTT messages are not set to be retained; this may lead to unexpected behaviour", file=sys.stderr)
    return cfg


# ---------------------------------------------------------------------------
# Config-item matching (ported from src/config.ts)
# ---------------------------------------------------------------------------


def _match_config_item(item_id: Any, ids) -> bool:
    if isinstance(item_id, str):
        item_id = item_id.lower()
    return item_id in ids


def match_area(config_id: Any, area_id: str, slug: str, number: int) -> bool:
    return _match_config_item(config_id, [area_id.lower(), slug, number, str(number)])


def match_zone(config_id: Any, slug: str, number: int) -> bool:
    return _match_config_item(config_id, [slug, number, str(number)])


def valid_area_ids(areas) -> list:
    out = []
    for area in areas:
        out.extend([str(area["number"]), area["original_slug"], area["id"].lower()])
    return out


def valid_zone_ids(zones) -> list:
    out = []
    for zone in zones:
        out.extend([str(zone["number"]), zone["original_slug"]])
    return out


def find_area(areas, config_id: Any):
    for area in areas:
        if match_area(config_id, area["id"], area["original_slug"], area["number"]):
            return area
    return None


def find_zone(zones, config_id: Any):
    for zone in zones:
        if match_zone(config_id, zone["original_slug"], zone["number"]):
            return zone
    return None