"""MQTT service built on paho-mqtt with automatic reconnection.

Design goals (fixing the original's behaviour):

* The original exits the whole process when the MQTT connection closes. Here the
  connection is self-healing: on any drop we reconnect with exponential backoff
  and re-announce, without tearing down the panel session.
* A retained ``offline`` will is published so subscribers immediately learn the
  app went away, and ``online`` is published on every (re)connect.
* On (re)connect the app can request a full resync so late-joining or
  reconnecting subscribers get current state.
* Messages are dispatched to handlers on the asyncio event loop via
  ``run_coroutine_threadsafe``.
"""

from __future__ import annotations

import asyncio
import ssl
import threading
from typing import Callable, Optional

import paho.mqtt.client as mqtt

from .topics import Topics

OFFLINE = "offline"
ONLINE = "online"
MAX_BACKOFF_SECONDS = 60


def parse_mqtt_host(host: str) -> tuple[str, Optional[int]]:
    """Split an optional ``mqtt://host:port`` string into (host, port)."""
    host = host.replace("mqtt://", "").replace("mqtts://", "")
    parts = host.split(":")
    if len(parts) == 1:
        return parts[0], None
    try:
        return parts[0], int(parts[1])
    except ValueError:
        return parts[0], None


class MqttService:
    def __init__(self, config: dict, log, topics: Topics, loop: Optional[asyncio.AbstractEventLoop] = None) -> None:
        self.config = config["mqtt"]
        self.log = log
        self.topics = topics
        self._loop = loop
        self._client: Optional[mqtt.Client] = None
        self._connected = False
        self._closing = False
        self._connect_future: Optional[asyncio.Future] = None
        self._reconnect_timer: Optional[threading.Timer] = None
        self._backoff = 1
        self._message_handlers: list[Callable] = []
        self._on_connect_callbacks: list[Callable] = []
        self._port: Optional[int] = None

    # -- registration --------------------------------------------------------

    def add_message_handler(self, handler: Callable) -> None:
        self._message_handlers.append(handler)

    def add_on_connect_callback(self, callback: Callable) -> None:
        self._on_connect_callbacks.append(callback)

    @property
    def connected(self) -> bool:
        return self._connected

    def get_qos(self) -> int:
        return self.config["qos"]

    def get_prefix(self) -> str:
        return self.config["prefix"]

    # -- connection ----------------------------------------------------------

    def _build_client(self) -> tuple[mqtt.Client, str, int]:
        host, port = parse_mqtt_host(self.config["host"] or "localhost")
        if not port:
            port = self.config["port"] or (8883 if self.config.get("ca") else 1883)
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=self.config["client_id"],
            clean_session=self.config["clean"],
            protocol=mqtt.MQTTv311,
        )
        client.will_set(self.topics.status(), OFFLINE, retain=self.config["retain"], qos=self.config["qos"])
        if self.config.get("username"):
            client.username_pw_set(self.config["username"], self.config.get("password") or None)
        if self.config.get("ca") or self.config.get("cert") or self.config.get("key"):
            client.tls_set(
                ca_certs=self.config.get("ca") or None,
                certfile=self.config.get("cert") or None,
                keyfile=self.config.get("key") or None,
                tls_version=ssl.PROTOCOL_TLS_CLIENT,
            )
            reject = self.config.get("reject_unauthorized")
            client.tls_insecure_set(False if (reject is None or reject) else not reject)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        return client, host, port

    async def connect(self, timeout: float = 10.0) -> bool:
        """Start the MQTT connection. Returns once connected or on first failure.

        Even on failure the service keeps retrying in the background.
        """
        self._closing = False
        try:
            client, host, port = self._build_client()
        except Exception as exc:  # noqa: BLE001
            self.log.error("could not build MQTT client: %s", exc)
            return False
        self._client = client
        self._port = port
        self._connect_future = asyncio.get_event_loop().create_future()
        try:
            # paho's connect() is synchronous; run it off the event loop so a
            # slow or unreachable broker cannot stall the panel session.
            await asyncio.get_event_loop().run_in_executor(
                None, lambda: client.connect(host, port, keepalive=self.config["keepalive"])
            )
        except Exception as exc:  # noqa: BLE001
            self.log.error("MQTT connect to %s:%s failed: %s", host, port, exc)
            self._schedule_reconnect()
            return False
        client.loop_start()
        try:
            await asyncio.wait_for(asyncio.shield(self._connect_future), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            self.log.warning("MQTT connect to %s:%s timed out; will keep retrying", host, port)
            return False

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure if hasattr(reason_code, "is_failure") else reason_code != 0:
            self.log.error("MQTT broker refused connection: %s", reason_code)
            self._schedule_reconnect()
            return
        self._connected = True
        self._backoff = 1
        self.log.info(
            "Connected to MQTT broker %s:%s (retain=%s, clean=%s, client_id=%s, qos=%s)",
            self.config["host"],
            self._port,
            self.config["retain"],
            self.config["clean"],
            self.config["client_id"],
            self.config["qos"],
        )
        # Subscribe to everything under our prefix (commands, text, datetime).
        client.subscribe(f"{self.config['prefix']}/#", qos=self.config["qos"])
        self._publish_sync(self.topics.status(), ONLINE)
        if self._connect_future and not self._connect_future.done():
            if self._loop:
                self._loop.call_soon_threadsafe(self._resolve_connect_future)
        for callback in self._on_connect_callbacks:
            try:
                result = callback()
                if self._loop and asyncio.iscoroutine(result):
                    asyncio.run_coroutine_threadsafe(result, self._loop)
            except Exception:  # noqa: BLE001
                self.log.exception("on_connect callback failed")

    def _resolve_connect_future(self) -> None:
        if self._connect_future and not self._connect_future.done():
            self._connect_future.set_result(True)

    def _on_disconnect(self, client, userdata, flags, reason_code, properties) -> None:
        self._connected = False
        if self._closing:
            return
        self.log.warning("MQTT disconnected (%s); reconnecting", reason_code)
        self._schedule_reconnect()

    def _schedule_reconnect(self) -> None:
        if self._closing or self._reconnect_timer is not None:
            return
        delay = self._backoff
        self._backoff = min(self._backoff * 2, MAX_BACKOFF_SECONDS)
        self.log.debug("reconnecting to MQTT in %ss", delay)

        def _reconnect() -> None:
            self._reconnect_timer = None
            if self._closing or self._client is None:
                return
            try:
                self._client.reconnect()
                self._client.loop_start()
            except Exception as exc:  # noqa: BLE001
                self.log.warning("MQTT reconnect failed: %s", exc)
                self._schedule_reconnect()

        self._reconnect_timer = threading.Timer(delay, _reconnect)
        self._reconnect_timer.daemon = True
        self._reconnect_timer.start()

    def _on_message(self, client, userdata, message) -> None:
        topic = message.topic
        payload = message.payload
        if self._loop:
            asyncio.run_coroutine_threadsafe(self._dispatch_message(topic, payload), self._loop)

    async def _dispatch_message(self, topic: str, payload: bytes) -> None:
        for handler in self._message_handlers:
            try:
                result = handler(topic, payload)
                if asyncio.iscoroutine(result):
                    await result
            except Exception:  # noqa: BLE001
                self.log.exception("message handler failed for %s", topic)

    # -- publishing ----------------------------------------------------------

    def _publish_sync(self, topic: str, payload, retain: Optional[bool] = None, qos: Optional[int] = None) -> None:
        if self._client is None or not self._connected:
            return
        if not isinstance(payload, (str, bytes)):
            import json

            payload = json.dumps(payload)
        self._client.publish(
            topic,
            payload,
            qos=self.config["qos"] if qos is None else qos,
            retain=self.config["retain"] if retain is None else retain,
        )

    def publish(self, topic: str, payload, retain: Optional[bool] = None, qos: Optional[int] = None) -> None:
        """Publish a message (fire-and-forget). Safe to call when disconnected."""
        self._publish_sync(topic, payload, retain, qos)

    async def publish_async(self, topic: str, payload, retain: Optional[bool] = None, qos: Optional[int] = None) -> None:
        """Async convenience wrapper around :meth:`publish`."""
        self._publish_sync(topic, payload, retain, qos)

    def delete(self, topic: str) -> None:
        """Retained-message delete by publishing an empty retained message."""
        self._publish_sync(topic, "", retain=self.config["retain"])

    async def close(self) -> None:
        self._closing = True
        self._connected = False
        if self._reconnect_timer is not None:
            self._reconnect_timer.cancel()
            self._reconnect_timer = None
        if self._client is not None:
            try:
                self._publish_sync(self.topics.status(), OFFLINE)
                self._client.loop_stop()
                self._client.disconnect()
            except Exception:  # noqa: BLE001
                pass
            self._client = None