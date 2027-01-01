"""Home Assistant MQTT discovery (ported from src/homeassistant/*).

Publishes discovery configs for each area (as ``alarm_control_panel``) and each
zone (as ``binary_sensor``), and removes discovery topics for zones or areas that
no longer exist.
"""

from __future__ import annotations

import asyncio
import json

from .protocol import ZoneType
from .util import slugify

HA_ARM_KEY_BY_NAME = {
    "armed_night": "payload_arm_night",
    "armed_away": "payload_arm_away",
    "armed_home": "payload_arm_home",
    "armed_custom_bypass": "payload_arm_custom_bypass",
    "armed_vacation": "payload_arm_vacation",
}


def panel_slug(prefix: str) -> str:
    return prefix.replace("/", "-")


def area_base(ha_prefix: str, mqtt_prefix: str) -> str:
    return f"{ha_prefix}/alarm_control_panel/{panel_slug(mqtt_prefix)}"


def zone_base(ha_prefix: str, mqtt_prefix: str) -> str:
    return f"{ha_prefix}/binary_sensor/{panel_slug(mqtt_prefix)}"


def area_topic(ha_prefix: str, mqtt_prefix: str, name: str) -> str:
    return f"{area_base(ha_prefix, mqtt_prefix)}/{slugify(name)}/config"


def zone_topic(ha_prefix: str, mqtt_prefix: str, name: str) -> str:
    return f"{zone_base(ha_prefix, mqtt_prefix)}/{slugify(name)}/config"


def entity_id(mqtt_prefix: str, kind: str, slug: str) -> str:
    return f"{mqtt_prefix}.{kind}.{slug}"


def get_device_class(zone: dict) -> str:
    ha = zone.get("home_assistant") or {}
    if ha.get("device_class"):
        return ha["device_class"]
    parts = zone["name"].lower().split(" ")
    if "pir" in parts:
        return "motion"
    if "window" in parts:
        return "window"
    if "door" in parts:
        return "door"
    if "shock" in parts:
        return "vibration"
    zone_type = zone.get("type")
    if zone_type in (ZoneType.ENTRY_EXIT_1, ZoneType.ENTRY_EXIT_2):
        return "door"
    if zone_type == ZoneType.FIRE:
        return "smoke"
    if zone_type == ZoneType.TWENTY_FOUR_HOUR_GAS:
        return "gas"
    if zone_type in (
        ZoneType.PA_AUDIBLE,
        ZoneType.PA_SILENT,
        ZoneType.CONFIRMED_PA_AUDIBLE,
        ZoneType.CONFIRMED_PA_SILENT,
    ):
        return "safety"
    return "motion"


def build_area_discovery(area: dict, mqtt_prefix: str, topics) -> dict:
    ha = dict(area.get("home_assistant") or {})
    # The options schema (and the OG) keep these at the area top level; a
    # nested "home_assistant" dict stays supported as a fallback.
    for key in (
        "full_arm",
        "part_arm_1",
        "part_arm_2",
        "part_arm_3",
        "code",
        "code_arm_required",
        "code_disarm_required",
    ):
        if key in area:
            ha[key] = area[key]
    full_arm = ha.get("full_arm")
    part_arm_1 = ha.get("part_arm_1")
    part_arm_2 = ha.get("part_arm_2")
    part_arm_3 = ha.get("part_arm_3")
    options = {k: ha[k] for k in ("code", "code_arm_required", "code_disarm_required") if k in ha}
    if isinstance(options.get("code"), (int, float)):
        options["code"] = str(options["code"])

    template_values = {
        "in_entry": "pending",
        "in_exit": "arming",
        "disarmed": "disarmed",
        "triggered": "triggered",
    }
    if full_arm:
        template_values["full_armed"] = full_arm
    if part_arm_1:
        template_values["part_armed_1"] = part_arm_1
    if part_arm_2:
        template_values["part_armed_2"] = part_arm_2
    if part_arm_3:
        template_values["part_armed_3"] = part_arm_3

    discovery = {
        **options,
        "name": area["name"],
        "state_topic": topics.area(area["slug"]),
        "command_topic": topics.area_command(area["slug"]),
        "unique_id": entity_id(mqtt_prefix, "area", area["slug"]),
        "value_template": f"{{% set values = {json.dumps(template_values)} %}}{{{{ values[value_json.status] }}}}",
        "payload_disarm": "disarm",
        "json_attributes_topic": topics.power(),
    }

    # Map each panel arm command to the HA arm mode the user assigned it to.
    ha_arm_to_panel_command = {}
    if full_arm:
        ha_arm_to_panel_command[full_arm] = "full_arm"
    if part_arm_1:
        ha_arm_to_panel_command[part_arm_1] = "part_arm_1"
    if part_arm_2:
        ha_arm_to_panel_command[part_arm_2] = "part_arm_2"
    if part_arm_3:
        ha_arm_to_panel_command[part_arm_3] = "part_arm_3"
    for ha_name, payload_key in HA_ARM_KEY_BY_NAME.items():
        payload = ha_arm_to_panel_command.get(ha_name)
        if payload:
            discovery[payload_key] = payload
    return discovery


def build_zone_discovery(zone: dict, mqtt_prefix: str, topics) -> dict:
    state_topic = topics.zone(zone["slug"])
    return {
        "name": zone["name"],
        "state_topic": state_topic,
        "payload_on": "1",
        "payload_off": "0",
        "value_template": "{{ value_json.status }}",
        "device_class": get_device_class(zone),
        "unique_id": entity_id(mqtt_prefix, "zone", zone["slug"]),
        "json_attributes_topic": state_topic,
        "json_attributes_template": (
            "{{ {'zone_number': value_json.number, 'zone_type': value_json.type, "
            "'areas': value_json.areas} | tojson }}"
        ),
    }


async def publish_discovery(config: dict, panel, mqtt) -> None:
    """Publish (and prune) HA discovery configs for the current areas/zones."""
    if not config["homeassistant"].get("discovery"):
        return
    ha_prefix = config["homeassistant"]["prefix"]
    mqtt_prefix = mqtt.get_prefix()
    device = panel.device or {}
    base = {
        "availability_topic": mqtt.topics.status(),
        "qos": mqtt.get_qos(),
        "device": {
            "name": f"Texecom {device.get('model', '')}",
            "identifiers": device.get("serial_number", ""),
            "manufacturer": "Texecom",
            "model": device.get("model", ""),
            "sw_version": device.get("firmware_version", ""),
        },
    }

    published: set = getattr(mqtt, "_published_discovery_topics", None)
    if published is None:
        published = set()
        mqtt._published_discovery_topics = published

    current_area_topics = {area_topic(ha_prefix, mqtt_prefix, a["name"]) for a in panel.areas}
    current_zone_topics = {zone_topic(ha_prefix, mqtt_prefix, z["name"]) for z in panel.zones}
    current = current_area_topics | current_zone_topics

    tasks = []
    for area in panel.areas:
        discovery = {**build_area_discovery(area, mqtt_prefix, mqtt.topics), **base}
        tasks.append(mqtt.publish_async(area_topic(ha_prefix, mqtt_prefix, area["name"]), discovery))
    for zone in panel.zones:
        discovery = {**build_zone_discovery(zone, mqtt_prefix, mqtt.topics), **base}
        tasks.append(mqtt.publish_async(zone_topic(ha_prefix, mqtt_prefix, zone["name"]), discovery))

    for stale in published - current:
        mqtt.delete(stale)

    if tasks:
        await asyncio.gather(*tasks)
    mqtt._published_discovery_topics = current