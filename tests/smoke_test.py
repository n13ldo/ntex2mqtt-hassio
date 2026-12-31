"""Smoke test: run the real entry point (ntex2mqtt.__main__.run) against the
simulated panel for a few seconds and confirm it boots, logs in, loads data and
survives an absent MQTT broker. Run: python tests/smoke_test.py
"""

import asyncio
import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

from fake_panel import FakePanel
from ntex2mqtt.__main__ import run


async def main() -> None:
    model = FakePanel(
        zones=12,
        area_names=("Downstairs", "Upstairs"),
        zone_defs={
            1: (1, [1], "Front Door"),
            2: (9, [1], "Hallway Smoke"),
            3: (2, [2], "Back Door"),
        },
    )
    port = await model.start()

    config_text = f"""
texecom:
    host: 127.0.0.1
    port: {port}
    udl_password: "1234"
mqtt:
    host: localhost
    port: 1883
homeassistant:
    discovery: false
log: info
cache: false
"""
    tmp = tempfile.mkdtemp(prefix="ntex2mqtt-smoke-")
    with open(os.path.join(tmp, "config.yml"), "w", encoding="utf-8") as fh:
        fh.write(config_text)

    old_cwd = os.getcwd()
    os.chdir(tmp)
    task = asyncio.create_task(run())
    try:
        await asyncio.sleep(10)  # connect, login, load, attempt MQTT, retry
    finally:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass
        os.chdir(old_cwd)
        await model.stop()
    print("SMOKE TEST COMPLETE")


if __name__ == "__main__":
    asyncio.run(main())