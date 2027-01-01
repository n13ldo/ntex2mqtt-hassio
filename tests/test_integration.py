"""End-to-end integration tests: PanelClient against a simulated panel, and the
state publisher against a fake MQTT sink. Run: python tests/test_integration.py
"""

import asyncio
import os
import socket
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

from ntex2mqtt.log import create_logger
from ntex2mqtt.panel import PanelClient
from ntex2mqtt.protocol import (
    ARM_STATE_CHECK_SECONDS,
    AreaState,
    Command,
    LogEventGroupType,
    LogEventType,
    ZoneState,
    ZoneType,
)
from ntex2mqtt.publisher import StatePublisher
from ntex2mqtt.topics import Topics
from fake_panel import FakePanel, SERIAL

PASS = 0
FAIL = 0


def check(name, cond):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ok   {name}")
    else:
        FAIL += 1
        print(f"  FAIL {name}")


def make_config(
    port: int,
    *,
    cache: bool = False,
    zones: list | None = None,
    areas: list | None = None,
) -> dict:
    return {
        "texecom": {"host": "127.0.0.1", "port": port, "udl_password": "1234"},
        "mqtt": {
            "host": "localhost", "port": None, "prefix": "texecom2mqtt",
            "username": "", "password": "", "client_id": "ntex2mqtt",
            "keepalive": 60, "clean": True, "retain": True, "retain_log": False,
            "qos": 0, "ca": None, "cert": None, "key": None, "reject_unauthorized": None,
        },
        "homeassistant": {"discovery": False, "prefix": "homeassistant"},
        "zones": zones or [], "areas": areas or [], "log": "warning", "cache": cache,
    }


class FakeMqtt:
    def __init__(self, config):
        self.config = config["mqtt"]
        self.topics = Topics(self.config["prefix"])
        self.published: list[tuple[str, object]] = []
        self._handlers: list = []

    def add_message_handler(self, handler):
        self._handlers.append(handler)

    def get_qos(self):
        return self.config["qos"]

    def get_prefix(self):
        return self.config["prefix"]

    def publish(self, topic, payload, retain=None, qos=None):
        self.published.append((topic, payload))

    async def publish_async(self, topic, payload, retain=None, qos=None):
        self.published.append((topic, payload))

    def delete(self, topic):
        self.published.append((topic, ""))

    async def deliver(self, topic, payload):
        for handler in self._handlers:
            result = handler(topic, payload)
            if asyncio.iscoroutine(result):
                await result


def zone_defs():
    return {
        1: (ZoneType.ENTRY_EXIT_1, [1], "Front Door"),
        2: (ZoneType.FIRE, [1], "Hallway Smoke"),
        3: (ZoneType.ENTRY_EXIT_2, [2], "Back Door"),
        4: (ZoneType.TWENTY_FOUR_HOUR_SILENT, [2], "Lounge PIR"),
    }


async def test_panel_cycle():
    print("panel cycle:")
    model = FakePanel(zones=12, area_names=("Downstairs", "Upstairs"), zone_defs=zone_defs())
    port = await model.start()
    panel = PanelClient(make_config(port), create_logger("warning"))
    panel.wire_event_handlers()

    check("connect", await panel.connect())
    check("serial number", panel.tmp_serial_number == SERIAL)
    check("serial number decodes as the digit text", panel._serial_text() == "1234567")
    check("login", await panel.login("1234"))
    await panel.initialize()

    check("device model", panel.device["model"] == "Premier Elite 12")
    check("device zones", panel.device["zones"] == 12)
    check("device firmware", panel.device["firmware_version"] == "V5.02.01LS1")
    check("two areas", len(panel.areas) == 2)
    check("area A id", panel.areas[0]["id"] == "A")
    check("area A name", panel.areas[0]["name"] == "Downstairs")
    check("area B id", panel.areas[1]["id"] == "B")
    check("four used zones", len(panel.zones) == 4)
    zone1 = panel._get_zone(1)
    check("zone 1 name", zone1["name"] == "Front Door")
    check("zone 1 type", zone1["type"] == ZoneType.ENTRY_EXIT_1)
    check("zone 1 in area A", zone1["areas"][0]["id"] == "A")
    check("zone 1 secure", zone1["status"] == ZoneState.SECURE)
    check("areas start disarmed", all(a["status"] == AreaState.DISARMED for a in panel.areas))

    area1 = panel.areas[0]
    check("arm", await panel.arm(area1, 0))
    check("disarm", await panel.disarm(area1))
    check("set text", await panel.set_text("Hello"))

    from ntex2mqtt.config import _default_config
    check("default prefix is ntex2mqtt", _default_config()["mqtt"]["prefix"] == "ntex2mqtt")
    check("default client_id is ntex2mqtt", _default_config()["mqtt"]["client_id"] == "ntex2mqtt")

    cmds = [c for c, _ in model.received]
    check("sent Login", Command.LOGIN in cmds)
    check("sent GetPanelIdentification", Command.GET_PANEL_IDENTIFICATION in cmds)
    check("sent GetAreaText", Command.GET_AREA_TEXT in cmds)
    check("sent GetZoneDetails", Command.GET_ZONE_DETAILS in cmds)
    check("sent GetZoneState", Command.GET_ZONE_STATE in cmds)
    check("sent GetAreaFlags", Command.GET_AREA_FLAGS in cmds)
    check("sent SetEventMessages", Command.SET_EVENT_MESSAGES in cmds)
    check("sent GetSystemPower", Command.GET_SYSTEM_POWER in cmds)
    check("sent SetDateTime on init", Command.SET_DATE_TIME in cmds)
    check("sent ArmArea", Command.ARM_AREA in cmds)
    check("sent DisarmArea", Command.DISARM_AREA in cmds)
    check("sent SetLCDDisplay", Command.SET_LCD_DISPLAY in cmds)

    await panel.close()
    await model.stop()


async def test_publisher():
    print("publisher:")
    model = FakePanel(zones=12, area_names=("Downstairs", "Upstairs"), zone_defs=zone_defs())
    port = await model.start()
    config = make_config(port)
    panel = PanelClient(config, create_logger("warning"))
    panel.wire_event_handlers()
    mqtt = FakeMqtt(config)
    publisher = StatePublisher(config, panel, mqtt, create_logger("warning"), "1.0.0")
    publisher.wire()

    await panel.connect()
    await panel.login("1234")
    await panel.initialize()

    topics = [t for t, _ in mqtt.published]
    check("published area state", any(t.startswith("texecom2mqtt/area/") for t in topics))
    check("published zone state", any(t.startswith("texecom2mqtt/zone/") for t in topics))
    check("published config topic", "texecom2mqtt/config" in topics)

    area = panel.areas[0]
    area["status"] = AreaState.ARMED
    await publisher.publish_area_status(area)
    area_payloads = [p for t, p in mqtt.published if t == mqtt.topics.area(area["slug"])]
    check("armed area publishes full_armed", bool(area_payloads) and area_payloads[-1]["status"] == "full_armed")

    # An incoming MQTT command should drive the panel.
    await mqtt.deliver(mqtt.topics.area_command(area["slug"]), b"full_arm")
    cmds = [c for c, _ in model.received]
    check("mqtt command reaches panel", Command.ARM_AREA in cmds)

    # Text command.
    await mqtt.deliver(mqtt.topics.text(), b"Goodnight")
    cmds = [c for c, _ in model.received]
    check("text command reaches panel", Command.SET_LCD_DISPLAY in cmds)

    # A panel log event is published exactly once, with its entity attached.
    log_before = len([1 for t, _ in mqtt.published if t == mqtt.topics.log()])
    await panel.handle_log_event(
        {
            "type": int(LogEventType.ARM_FAILED),
            "group_type": int(LogEventGroupType.NOT_REPORTED),
            "areas": 1,
            "parameter": 1,
        }
    )
    log_publishes = [p for t, p in mqtt.published if t == mqtt.topics.log()]
    check("log event published exactly once", len(log_publishes) == log_before + 1)
    check(
        "log event carries zone entity",
        bool(log_publishes) and log_publishes[-1].get("entity", {}).get("zone_id") == "front_door",
    )

    await panel.close()
    await model.stop()


async def test_backports():
    """The five guards backported from texecom2mqtt 1.3.1 (branch 1.0.1-131)."""
    print("1.3.1 backports:")
    model = FakePanel(zones=12, area_names=("Downstairs", "Upstairs"), zone_defs=zone_defs())
    port = await model.start()

    # -- feature 1: TCP keepalive on the panel socket
    panel = PanelClient(make_config(port), create_logger("warning"))
    panel.wire_event_handlers()
    check("backport panel connects", await panel.connect())
    sock = panel._writer.transport.get_extra_info("socket")
    check("TCP keepalive enabled on panel socket", bool(sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE)))
    await panel.login("1234")
    await panel.initialize()

    # -- feature 2: unknown area state is skipped, known states still apply
    area1 = panel.areas[0]
    before = area1["status"]
    await panel.handle_area_event({"area_number": area1["number"], "area_state": 99})
    check("unknown area state ignored", area1["status"] == before)
    await panel.handle_area_event({"area_number": area1["number"], "area_state": int(AreaState.IN_EXIT)})
    check("known area state still applied", area1["status"] == AreaState.IN_EXIT)

    # -- feature 3: priority alarm restore refreshes area states
    area1["status"] = AreaState.ARMED
    await panel.handle_log_event(
        {
            "type": int(LogEventType.GUARD),
            "group_type": int(LogEventGroupType.PRIORITY_ALARM_RESTORE),
            "areas": 1,
            "parameter": 2,
        }
    )
    check("priority alarm restore refreshes areas", area1["status"] == AreaState.DISARMED)

    # -- feature 4: muting events on shutdown completes against a live panel
    await panel.mute_events()
    check("mute_events completes", True)
    await panel.close()

    # -- feature 5: cache stores raw data and re-applies config overrides
    cache_file = os.path.join(tempfile.mkdtemp(prefix="ntex2mqtt-test-"), "cache.json")
    os.environ["NTEX2MQTT_CACHE_FILE"] = cache_file
    cfg_a = make_config(port, cache=True, zones=[{"id": "front_door", "name": "Entrance"}])
    panel_a = PanelClient(cfg_a, create_logger("warning"))
    panel_a.wire_event_handlers()
    check("panel A connects", await panel_a.connect())
    await panel_a.login("1234")
    await panel_a.initialize()
    check("cache file written", os.path.exists(cache_file))
    check("panel A applied its override", panel_a._get_zone(1)["name"] == "Entrance")

    cfg_b = make_config(
        port, cache=True, zones=[{"id": "front_door", "name": "PORCH", "device_class": "motion"}]
    )
    panel_b = PanelClient(cfg_b, create_logger("warning"))
    check("panel B loads from cache", await panel_b.connect())
    zb = panel_b._get_zone(1)
    check("cached zone re-applies NEW override", zb["name"] == "PORCH")
    check("cached zone device_class updated", zb["home_assistant"]["device_class"] == "motion")
    check("cached areas rebuilt", [a["id"] for a in panel_b.areas] == ["A", "B"])
    check("cached zones rebuilt", len(panel_b.zones) == 4)
    check("cached zone area links intact", any(a["id"] == "A" for a in zb["areas"]))
    await panel_a.close()
    await panel_b.close()
    os.environ.pop("NTEX2MQTT_CACHE_FILE", None)
    await model.stop()


async def test_serial_greeting():
    """The real panel emits an unsolicited greeting after TCP accept; the
    serial fetch must scan past it instead of slicing the first chunk."""
    print("serial with unsolicited greeting:")
    model = FakePanel(
        zones=12,
        area_names=("Downstairs", "Upstairs"),
        zone_defs=zone_defs(),
        greeting=b"WELCOME\r\n",
    )
    port = await model.start()
    panel = PanelClient(make_config(port), create_logger("warning"))
    check("connect past greeting", await panel.connect())
    check("serial extracted past greeting", panel._serial_text() == "1234567")
    await panel.close()
    await model.stop()


def test_area_discovery_fields():
    """Area discovery must read code/arm fields from the area top level
    (the options schema and the OG keep them there), not only from a
    nested home_assistant dict; the nested form stays supported."""
    from ntex2mqtt.discovery import build_area_discovery

    topics = Topics("ntex2mqtt")
    area = {
        "id": "house", "name": "House", "slug": "house",
        "full_arm": "armed_away", "part_arm_1": "armed_night",
        "code": "1234",
        "code_arm_required": False, "code_disarm_required": False,
    }
    d = build_area_discovery(area, "ntex2mqtt", topics)
    check("top-level code_arm_required honoured", d.get("code_arm_required") is False)
    check("top-level code honoured", d.get("code") == "1234")
    check("top-level arm mapping", '"full_armed": "armed_away"' in d["value_template"])
    nested = {"id": "x", "name": "X", "slug": "x",
              "home_assistant": {"full_arm": "armed_home", "code_arm_required": True}}
    d2 = build_area_discovery(nested, "ntex2mqtt", topics)
    check("nested fallback still works",
          d2.get("code_arm_required") is True
          and '"full_armed": "armed_home"' in d2["value_template"])


async def test_ack_without_events_refreshes():
    print("ack without events:")
    model = FakePanel(zones=12, area_names=("Downstairs", "Upstairs"), zone_defs=zone_defs())
    port = await model.start()
    panel = PanelClient(make_config(port), create_logger("warning"))
    panel.wire_event_handlers()
    check("connect", await panel.connect())
    check("login", await panel.login("1234"))
    await panel.initialize()
    area1 = panel.areas[0]
    check("arm acks", await panel.arm(area1, 0))
    # The fake panel ACKs arms but never emits an area event, exactly like
    # the live session that went deaf: the watcher must drop the connection
    # once the grace window expires so the next connect resubscribes.
    await asyncio.sleep(ARM_STATE_CHECK_SECONDS + 1)
    check("deaf session refreshed", not panel.is_connected())
    await panel.close()
    await model.stop()


async def main():
    await test_panel_cycle()
    await test_publisher()
    await test_backports()
    await test_serial_greeting()
    await test_ack_without_events_refreshes()
    test_area_discovery_fields()
    print(f"\n{PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))