"""nTex2mqtt entry point and resilience supervisor.

The original texecom2mqtt exited the process on the first panel disconnect, MQTT
close, or unhandled promise rejection, leaning on the Home Assistant watchdog to
restart it. This supervisor instead keeps the process alive:

* The panel session runs in a loop that reconnects with exponential backoff.
* The MQTT connection self-heals independently (see :mod:`mqtt_service`).
* Unhandled task exceptions are logged, not fatal.
* SIGINT/SIGTERM shut down gracefully.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys

from . import VERSION
from .config import ConfigError, load_config
from .log import create_logger
from .mqtt_service import MqttService
from .panel import PanelClient, PanelError
from .publisher import StatePublisher
from .topics import Topics

MAX_BACKOFF_SECONDS = 60


async def _panel_session(config: dict, panel: PanelClient, log) -> bool:
    """One connect -> login -> initialize -> run-until-disconnect cycle.

    Returns True when the session reached "Application ready", so the run
    loop can tell a healthy session from a connect-time failure and reset
    the reconnect backoff accordingly.
    """
    if not await panel.connect():
        raise PanelError("could not connect to panel")
    if not await panel.login(config["texecom"]["udl_password"]):
        raise PanelError("could not log in to panel")
    await panel.initialize()
    # Block until the panel connection drops.
    await panel.wait_disconnected()
    return True


async def _mqtt_connect(mqtt: MqttService, log) -> None:
    try:
        await mqtt.connect()
    except Exception as exc:  # noqa: BLE001
        log.warning("initial MQTT connect failed: %s (will keep retrying)", exc)


async def run() -> int:
    try:
        config = load_config()
    except ConfigError as exc:
        log = create_logger("info")
        log.error("Configuration error: %s", exc)
        return 1

    log = create_logger(config["log"])
    log.info("Starting nTex2mqtt v%s ...", VERSION)

    panel = PanelClient(config, log)
    panel.wire_event_handlers()
    mqtt = MqttService(config, log, Topics(config["mqtt"]["prefix"]), loop=asyncio.get_running_loop())
    publisher = StatePublisher(config, panel, mqtt, log, VERSION)
    publisher.wire()

    # When MQTT (re)connects, republish current state so subscribers stay fresh.
    async def resync() -> None:
        if panel.init_complete:
            log.info("Re-syncing state after MQTT (re)connect")
            await publisher.on_load_data()
            await publisher.publish_panel_status()

    mqtt.add_on_connect_callback(resync)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, ValueError):
            pass  # some platforms/loops do not support this

    # MQTT is self-healing; start it in the background.
    mqtt_task = asyncio.create_task(_mqtt_connect(mqtt, log))

    try:
        backoff = 1
        while not stop.is_set():
            session_task = asyncio.create_task(_panel_session(config, panel, log))
            stop_waiter = asyncio.create_task(stop.wait())
            done, pending = await asyncio.wait(
                {session_task, stop_waiter}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

            if stop.is_set():
                session_task.cancel()
                await asyncio.gather(session_task, return_exceptions=True)
                break

            if not session_task.cancelled():
                exc = session_task.exception()
                if exc is not None:
                    log.warning("Panel session ended: %s", exc)
                else:
                    log.info("Panel disconnected")
                    if session_task.result():
                        # A session that reached ready is proof the panel is
                        # well; don't carry the backoff into its next hiccup.
                        backoff = 1

            await panel.close()

            if stop.is_set():
                break
            log.info("Reconnecting to panel in %ss", backoff)
            try:
                await asyncio.wait_for(stop.wait(), timeout=backoff)
                break
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
    finally:
        # Always release resources, including on cancellation. Mute the panel's
        # event stream first (1.3.1 backport) so it goes quiet during shutdown.
        await panel.mute_events()
        await panel.close()
        await mqtt.close()
        mqtt_task.cancel()
        await asyncio.gather(mqtt_task, return_exceptions=True)
        log.info("Stopped")
    return 0


def _install_exception_handler(loop: asyncio.AbstractEventLoop) -> None:
    def _on_exception(_loop, context) -> None:
        logger = logging.getLogger("ntex2mqtt")
        message = context.get("message")
        exception = context.get("exception")
        logger.error("Unhandled exception: %s", message)
        if exception is not None:
            logger.error("Traceback:", exc_info=exception)

    loop.set_exception_handler(_on_exception)


def main() -> None:
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    _install_exception_handler(loop)
    try:
        exit_code = loop.run_until_complete(run())
    except KeyboardInterrupt:
        exit_code = 0
    finally:
        try:
            loop.close()
        except Exception:  # noqa: BLE001
            pass
    sys.exit(exit_code)


if __name__ == "__main__":
    main()