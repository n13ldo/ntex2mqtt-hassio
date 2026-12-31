"""End-to-end integration tests: PanelClient against a simulated panel, and the
state publisher against a fake MQTT sink. Run: python tests/test_integration.py
"""

import asyncio
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

from ntex2mqtt.log import create_logger
from ntex2mqtt.panel import PanelClient
from ntex2mqtt.protocol import AreaState, Command, ZoneState, ZoneType
from ntex2mqtt.publisher import StatePublisher
from ntex2mqtt.topics import Topics
from fake_panel import FakePanel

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


def make_config(port: int) -> dict:
    return {
        "texecom": {"host": "127.0.0.1", "port": port, "udl_password": "1234"},
        "mqtt": {
            "host": "localhost", "port": None, "prefix": "texecom2mqtt",
            "username": "", "password": "", "client_id": "ntex2mqtt",
            "keepalive": 60, "clean": True, "retain": True, "retain_log": False,
            "qos": 0, "ca": None, "cert": None, "key": None, "reject_unauthorized": None,
        },
        "homeassistant": {"discovery": False, "prefix": "homeassistant"},
        "zones": [], "areas": [], "log": "warning", "cache": False,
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
    check("serial number", panel.tmp_serial_number == b"TX2SN01")
    check("serial number decodes as ASCII text", panel._serial_text() == "TX2SN01")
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

    cmds = [c for c, _ in model.received]
    check("sent Login", Command.LOGIN in cmds)
    check("sent GetPanelIdentification", Command.GET_PANEL_IDENTIFICATION in cmds)
    check("sent GetAreaText", Command.GET_AREA_TEXT in cmds)
    check("sent GetZoneDetails", Command.GET_ZONE_DETAILS in cmds)
    check("sent GetZoneState", Command.GET_ZONE_STATE in cmds)
    check("sent GetAreaFlags", Command.GET_AREA_FLAGS in cmds)
    check("sent SetEventMessages", Command.SET_EVENT_MESSAGES in cmds)
    check("sent GetSystemPower", Command.GET_SYSTEM_POWER in cmds)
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

    await panel.close()
    await model.stop()


async def main():
    await test_panel_cycle()
    await test_publisher()
    print(f"\n{PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))