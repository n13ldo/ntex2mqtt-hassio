"""State publisher: panel state -> MQTT, and MQTT commands -> panel.

Ported from the original ``src/mqtt/mqtt.ts`` publish handlers and the command
routing in ``src/homeassistant/homeassistant.ts`` / ``src/index.ts``.
"""

from __future__ import annotations

from datetime import datetime, timezone

from . import config as config_mod
from . import discovery as discovery_mod
from .descriptions import LOG_EVENT_TYPE_DESCRIPTIONS, ZONE_TYPE_DESCRIPTIONS
from .protocol import AreaState, LogEventType, MQTTAreaCommandValues, ZoneState
from .util import join_with_or


class StatePublisher:
    def __init__(self, config: dict, panel, mqtt, log, version: str) -> None:
        self.config = config
        self.panel = panel
        self.mqtt = mqtt
        self.log = log
        self.version = version
        self._active_topics: set[str] = set()

    # -- wiring --------------------------------------------------------------

    def wire(self) -> None:
        self.panel.on("area_update", self.publish_area_status)
        self.panel.on("zone_update", self.publish_zone_status)
        self.panel.on("panel_update", self.publish_panel_status)
        self.panel.on("log_event", self.publish_log_event)
        self.panel.on("load_data", self.on_load_data)
        self.mqtt.add_message_handler(self.handle_message)

    async def on_load_data(self) -> None:
        # Full republish of all zone/area state, config topic, discovery, and
        # warnings about config entries that no longer match the panel.
        for zone in self.panel.zones:
            await self.publish_zone_status(zone)
        for area in self.panel.areas:
            await self.publish_area_status(area)
        await self.publish_config()
        await discovery_mod.publish_discovery(self.config, self.panel, self.mqtt)
        self._warn_unknown_config_items()

    async def publish_config(self) -> None:
        device = self.panel.device or {}
        await self.mqtt.publish_async(
            self.mqtt.topics.config(),
            {
                "version": self.version,
                "log_level": self.config["log"].lower(),
                "model": device.get("model"),
                "firmware_version": device.get("firmware_version"),
                "serial_number": device.get("serial_number"),
            },
        )

    def _warn_unknown_config_items(self) -> None:
        valid_areas = join_with_or(config_mod.valid_area_ids(self.panel.areas))
        valid_zones = join_with_or(config_mod.valid_zone_ids(self.panel.zones))
        for area_config in self.config["areas"]:
            if config_mod.find_area(self.panel.areas, area_config["id"]) is None:
                self.log.warning("Unknown area in config '%s', expected: %s", area_config["id"], valid_areas)
        for zone_config in self.config["zones"]:
            if config_mod.find_zone(self.panel.zones, zone_config["id"]) is None:
                self.log.warning("Unknown zone in config '%s', expected: %s", zone_config["id"], valid_zones)

    # -- state publishing ----------------------------------------------------

    async def publish_area_status(self, area: dict) -> None:
        payload = {"id": area["id"], "name": area["name"], "number": area["number"]}
        status = area["status"]
        if status == AreaState.ARMED:
            payload["status"] = "full_armed"
        elif status == AreaState.PART_ARMED:
            payload["status"] = f"part_armed_{area.get('part_arm')}"
        elif status == AreaState.DISARMED:
            payload["status"] = "disarmed"
        elif status == AreaState.IN_ALARM:
            payload["status"] = "triggered"
            last = area.get("last_active_zone")
            if last:
                payload["last_active_zone"] = {"name": last["name"], "number": last["number"]}
        elif status == AreaState.IN_ENTRY:
            payload["status"] = "in_entry"
        elif status == AreaState.IN_EXIT:
            payload["status"] = "in_exit"
        await self.mqtt.publish_async(self.mqtt.topics.area(area["slug"]), payload)

    async def publish_zone_status(self, zone: dict) -> None:
        await self.mqtt.publish_async(
            self.mqtt.topics.zone(zone["slug"]),
            {
                "name": zone["name"],
                "number": zone["number"],
                "areas": [area["id"] for area in zone["areas"]],
                "status": 1 if zone["status"] == ZoneState.ACTIVE else 0,
                "type": ZONE_TYPE_DESCRIPTIONS.get(zone["type"], str(zone["type"])),
            },
        )

    async def publish_panel_status(self) -> None:
        await self.mqtt.publish_async(self.mqtt.topics.status(), "online")
        await self.mqtt.publish_async(
            self.mqtt.topics.power(),
            {
                "battery_charging_current": self.panel.battery_charging_current,
                "battery_voltage": self.panel.battery_voltage,
                "panel_current": self.panel.panel_current,
                "panel_voltage": self.panel.panel_voltage,
            },
        )

    async def publish_log_event(self, event: dict, entity=None) -> None:
        event_type = event["type"]
        message = {
            "type": LogEventType(event_type).name if event_type in LogEventType.__members__.values() else str(event_type),
            "description": LOG_EVENT_TYPE_DESCRIPTIONS.get(event_type, f"Unknown Panel Event ({event_type})"),
            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "areas": [a["id"] for a in self.panel.areas if (event["areas"] & a["number"]) > 0],
            "parameter": event["parameter"],
            "groupType": event["group_type"],
        }
        if entity:
            message["entity"] = entity
        await self.mqtt.publish_async(self.mqtt.topics.log(), message, retain=self.config["mqtt"]["retain_log"])

    # -- incoming MQTT commands ----------------------------------------------

    async def handle_message(self, topic: str, payload: bytes) -> None:
        self._active_topics.add(topic)
        text = payload.decode("utf-8", errors="replace")
        if topic == self.mqtt.topics.text():
            await self.panel.set_text(text)
            return
        if topic == self.mqtt.topics.datetime():
            await self._set_datetime(text)
            return
        for area in self.panel.areas:
            if topic != self.mqtt.topics.area_command(area["slug"]):
                continue
            await self._area_command(area, text)
            return
        self.log.debug("ignored message on %s", topic)

    async def _set_datetime(self, text: str) -> None:
        from datetime import datetime as dt

        try:
            # Accept ISO-8601 (the documented payload format).
            parsed = dt.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            self.log.warning("could not parse datetime payload: %r", text)
            return
        await self.panel.set_datetime(parsed)

    async def _area_command(self, area: dict, command: str) -> None:
        if command == MQTTAreaCommandValues.FULL_ARM:
            await self.panel.arm(area, 0)  # ArmType.FULL_ARM
        elif command == MQTTAreaCommandValues.PART_ARM_1:
            await self.panel.arm(area, 1)
        elif command == MQTTAreaCommandValues.PART_ARM_2:
            await self.panel.arm(area, 2)
        elif command == MQTTAreaCommandValues.PART_ARM_3:
            await self.panel.arm(area, 3)
        elif command == MQTTAreaCommandValues.DISARM:
            await self.panel.disarm(area)
        else:
            self.log.warning("Unknown command '%s' for area %s", command, area["name"])