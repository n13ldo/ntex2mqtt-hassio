"""Panel client: TCP connection, framed request/response, state tracking.

Ported from the original ``src/panel.ts`` + ``src/texecom/texecom.ts`` with a
resilience-first redesign:

* The original tore the connection down (and exited the process) on the first
  corrupt frame, NAK, timeout or socket event. Here, corrupt frames are logged
  and the stream resynchronises, and disconnects surface as an event so the
  supervisor can reconnect instead of exiting.
* Every event handler is invoked through :meth:`PanelClient.emit`, which catches
  per-handler exceptions, so one bad handler cannot kill the app (the original
  relied on ``unhandledRejection`` -> ``process.exit(1)``).
* Command/response matching uses the panel's sequence byte, with the original's
  timeout (3.5 s) and retry count (5).
"""

from __future__ import annotations

import asyncio
import socket
import time
from datetime import datetime
from typing import Awaitable, Callable, Optional

from . import cache as cache_mod
from . import config as config_mod
from .cache import save_cache
from .descriptions import ARM_TYPE_DESCRIPTIONS, ZONE_TYPE_DESCRIPTIONS, area_status
from .protocol import (
    AreaFlag,
    AreaState,
    ArmType,
    Command,
    EventType,
    ForcedDisconnect,
    FrameDecoder,
    LogEventGroupType,
    LogEventType,
    MessageFrame,
    ResponseFrame,
    CorruptFrame,
    ZoneState,
    ZoneType,
    CMD_RETRIES,
    CMD_RESPONSE_ACK,
    CMD_RESPONSE_NAK,
    CMD_TIMEOUT_SECONDS,
    ARM_STATE_CHECK_SECONDS,
    area_count,
    area_identifier,
    create_arm_input,
    create_disarm_or_reset_input,
    create_get_area_flags_input,
    create_get_area_text_input,
    create_get_zone_details_input,
    create_get_zone_state_input,
    create_get_user_input,
    create_set_date_input,
    create_set_event_messages_input,
    create_set_lcd_display_input,
    parse_area_event,
    parse_log_event,
    parse_output_event,
    parse_user_event,
    parse_zone_event,
    t_area_size,
    t_zone_num_size,
)
from .util import normalize, round2, slugify

CONNECT_TIMEOUT_SECONDS = 60
POST_CONNECT_SLEEP_SECONDS = 2  # original sleeps 2s after TCP connect
KEEPALIVE_SECONDS = 30
MAX_ZONES_PER_REQUEST = 168

# Event message subscription bitmask used by the original: 2|4|8|16|32.
EVENT_MESSAGES = 2 | 4 | 8 | 16 | 32


class CommandTimeout(Exception):
    pass


class PanelError(Exception):
    pass


class PanelClient:
    def __init__(self, config: dict, log) -> None:
        self.config = config
        self.log = log
        self.areas: list[dict] = []
        self.zones: list[dict] = []
        self.users: list[dict] = []
        self.device: Optional[dict] = None
        self.tmp_serial_number: Optional[bytes] = None
        self.battery_charging_current = 0
        self.battery_voltage = 0
        self.panel_current = 0
        self.panel_voltage = 0
        self.init_complete = False
        self.last_active_zones: dict[int, int] = {}
        self.last_part_arm: Optional[int] = None

        self._callbacks: dict[str, list[Callable]] = {}
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._decoder = FrameDecoder()
        self._read_task: Optional[asyncio.Task] = None
        self._keepalive_task: Optional[asyncio.Task] = None
        self._next_sequence = 0
        self._sent_commands: dict[int, dict] = {}
        self._disconnect_event = asyncio.Event()

    # -- event plumbing -----------------------------------------------------

    def on(self, event: str, callback: Callable) -> None:
        self._callbacks.setdefault(event, []).append(callback)

    async def emit(self, event: str, *args) -> None:
        for callback in list(self._callbacks.get(event, [])):
            try:
                result = callback(*args)
                if asyncio.iscoroutine(result) or asyncio.isfuture(result):
                    await result
            except Exception:  # noqa: BLE001 - a bad handler must not kill us
                self.log.exception("error in %s handler", event)

    # -- low-level connection ------------------------------------------------

    async def connect(self) -> bool:
        host = self.config["texecom"]["host"]
        port = self.config["texecom"]["port"]
        self.log.info("Connecting to panel %s:%s", host, port)
        try:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=CONNECT_TIMEOUT_SECONDS
            )
        except (OSError, asyncio.TimeoutError) as exc:
            self.log.error("Could not connect to panel: %s", exc)
            return False
        self._disconnect_event.clear()
        self._enable_tcp_keepalive()
        self.log.info("Connected to panel, sleeping %ss...", POST_CONNECT_SLEEP_SECONDS)
        await asyncio.sleep(POST_CONNECT_SLEEP_SECONDS)

        # Optional cache: reuse previously stored zone/area/user data.
        if self.config["cache"]:
            cached = cache_mod.load_cache()
            if cached:
                self.log.debug("Fetched data from cache")
                self.device = cached.get("device")
                self.users = cached.get("users", [])
                # Rebuild zones/areas from the raw cached panel data through
                # the same config-override path as a live fetch, so config
                # changes take effect with cache: true (1.3.1 backport).
                self.areas = [
                    self._build_area(a.get("panel_name", ""), a["number"])
                    for a in cached.get("areas", [])
                ]
                self.zones = [
                    self._build_zone(
                        z.get("panel_name", ""),
                        z["number"],
                        z["type"],
                        z.get("areas", []),
                        self.areas,
                    )
                    for z in cached.get("zones", [])
                ]
                self._read_task = asyncio.create_task(self._read_loop())
                return True

        # Fetch the serial number (raw hello) before the framed read loop starts,
        # so the serial response is not consumed by the frame decoder.
        self.tmp_serial_number = await self.get_serial_number()
        if self.tmp_serial_number is None:
            self.log.error("Could not fetch serial number")
            return False
        self._read_task = asyncio.create_task(self._read_loop())
        return True

    def _enable_tcp_keepalive(self) -> None:
        """Enable TCP keepalive on the panel socket (10 s idle).

        Backport of 1.3.1's ``socket.setKeepAlive(true, 10000)``: a dead
        connection (panel or network dropping without a FIN) is detected by
        the kernel instead of waiting on the next command timeout.
        """
        try:
            sock = self._writer.transport.get_extra_info("socket")
            if sock is None:
                return
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            for option, value in (
                (getattr(socket, "TCP_KEEPIDLE", None), 10),
                (getattr(socket, "TCP_KEEPINTVL", None), 10),
                (getattr(socket, "TCP_KEEPCNT", None), 3),
            ):
                if option is not None:
                    sock.setsockopt(socket.IPPROTO_TCP, option, value)
        except OSError:
            self.log.debug("could not enable TCP keepalive on panel socket")

    async def get_serial_number(self) -> Optional[bytes]:
        """Fetch the serial number: the raw ``03 5A A2`` hello, first command.

        The real panel emits an unsolicited greeting right after TCP accept,
        so the first read can return greeting + response (or the greeting
        alone). Scan the accumulated bytes for the 11-byte response —
        ``0B 5A .. <serial(7)> ..`` — and take the serial from it, skipping
        anything in front (the original sliced the first chunk blindly and
        picked up the greeting's bytes instead).
        """
        self.log.debug("Fetching serial number")
        buf = bytearray()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 5
        try:
            self._writer.write(bytes([0x03, 0x5A, 0xA2]))
            await self._writer.drain()
            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                data = await asyncio.wait_for(self._reader.read(256), timeout=remaining)
                if not data:
                    break
                buf.extend(data)
                idx = buf.find(bytes([0x0B, 0x5A]))
                if idx >= 0 and len(buf) - idx >= 11:
                    return bytes(buf[idx + 3 : idx + 10])
        except OSError as exc:
            self.log.error("Serial number request failed: %s", exc)
            return None
        except asyncio.TimeoutError:
            self.log.warning("Serial number response timed out (got %d bytes)", len(buf))
            return None
        self.log.warning("No serial number response within 5s (got %d bytes)", len(buf))
        return None

    async def login(self, password: str) -> bool:
        self.log.info("Logging in to panel")
        try:
            payload = await self.send_command(Command.LOGIN, password.encode("utf-8"))
        except (CommandTimeout, PanelError, OSError) as exc:
            self.log.error("Login command failed: %s", exc)
            return False
        if not is_ack(payload):
            self.log.error("Could not log in to panel (non-ACK response)")
            return False
        self.log.info("Successfully logged in to panel")
        return True

    # -- command transport ---------------------------------------------------

    def _next_seq(self) -> int:
        seq = self._next_sequence
        self._next_sequence = (self._next_sequence + 1) % 256
        return seq

    async def send_command(self, command: int, body: bytes = b"") -> bytes:
        if self._writer is None:
            raise PanelError("not connected")
        seq = self._next_seq()
        frame = create_command_frame(seq, command, body)
        future: asyncio.Future = asyncio.get_event_loop().create_future()
        self._sent_commands[seq] = {"future": future, "command": command}
        self._writer.write(frame)
        await self._writer.drain()
        self.log.log(5, "TX seq=%d cmd=%d body=%s", seq, command, body.hex(" ") or "-")
        last_error: Optional[Exception] = None
        for attempt in range(1, CMD_RETRIES + 1):
            try:
                return await asyncio.wait_for(future, timeout=CMD_TIMEOUT_SECONDS)
            except asyncio.TimeoutError:
                last_error = CommandTimeout(f"command {command} seq {seq} timed out")
                self.log.debug("Command %s timed out (attempt %d, seq %d)", command, attempt, seq)
                if attempt < CMD_RETRIES:
                    self._writer.write(frame)
                    await self._writer.drain()
        self._sent_commands.pop(seq, None)
        raise last_error if last_error else PanelError(f"command {command} failed")

    def _resolve_response(self, frame: ResponseFrame) -> None:
        entry = self._sent_commands.get(frame.sequence)
        if entry is None:
            self.log.warning("unexpected response for sequence %d (may have timed out)", frame.sequence)
            return
        if entry["command"] != frame.command_type:
            self.log.warning(
                "response command mismatch for sequence %d: expected %d, got %d",
                frame.sequence,
                entry["command"],
                frame.command_type,
            )
        entry["future"].set_result(frame.payload)
        self._sent_commands.pop(frame.sequence, None)

    async def _handle_frame(self, frame) -> None:
        self.log.log(5, "RX %s", frame)
        if isinstance(frame, ResponseFrame):
            self._resolve_response(frame)
        elif isinstance(frame, MessageFrame):
            await self._dispatch_message(frame.event_type, frame.event_data)
        elif isinstance(frame, ForcedDisconnect):
            self.log.warning("panel forcibly dropped the connection ('+++'); reconnecting")
            self._trigger_disconnect()
        elif isinstance(frame, CorruptFrame):
            self.log.warning("corrupt frame from panel: %s", frame.reason)

    async def _dispatch_message(self, event_type: int, event_data: bytes) -> None:
        try:
            if event_type == EventType.ZONE:
                await self.emit("zone_event", parse_zone_event(event_data))
            elif event_type == EventType.AREA:
                await self.emit("area_event", parse_area_event(event_data))
            elif event_type == EventType.LOG:
                # Raw protocol event; the handler turns it into the processed
                # "log_event" (with entity) that the publisher consumes.
                await self.emit("panel_log_event", parse_log_event(event_data))
            elif event_type == EventType.USER:
                await self.emit("user_event", parse_user_event(event_data))
            elif event_type == EventType.OUTPUT:
                await self.emit("output_event", parse_output_event(event_data))
            else:
                self.log.debug("ignoring message event type %d", event_type)
        except ValueError as exc:
            # Malformed event payload (e.g. unknown log length): log, keep going.
            self.log.warning("could not parse event type %d: %s", event_type, exc)

    async def _read_loop(self) -> None:
        try:
            while True:
                data = await self._reader.read(4096)
                if not data:
                    self.log.debug("panel socket closed")
                    break
                for frame in self._decoder.feed(data):
                    await self._handle_frame(frame)
        except (OSError, asyncio.IncompleteReadError) as exc:
            self.log.debug("panel read loop ended: %s", exc)
        except asyncio.CancelledError:
            raise
        finally:
            self._disconnect_event.set()
            await self.emit("disconnected")

    def _trigger_disconnect(self) -> None:
        if self._writer is not None:
            try:
                self._writer.close()
            except OSError:
                pass

    def is_connected(self) -> bool:
        return self._writer is not None and not self._disconnect_event.is_set()

    async def wait_disconnected(self) -> None:
        if self._read_task is not None:
            try:
                await self._read_task
            except asyncio.CancelledError:
                pass

    async def mute_events(self) -> None:
        """Stop the panel streaming events during graceful shutdown.

        1.3.1 backport of ``end()``: ``setEventMessages(0)`` before closing so
        the panel goes quiet while we disconnect. Bounded by a short timeout so
        a half-dead session cannot delay shutdown.
        """
        if not (self.init_complete and self.is_connected()):
            return
        try:
            await asyncio.wait_for(self.set_event_messages(0), timeout=2.0)
        except asyncio.TimeoutError:
            self.log.debug("timed out muting panel event messages")

    async def close(self) -> None:
        self.init_complete = False
        if self._keepalive_task is not None:
            self._keepalive_task.cancel()
            self._keepalive_task = None
        if self._read_task is not None:
            self._read_task.cancel()
            try:
                await self._read_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self._read_task = None
        if self._writer is not None:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except (OSError, AttributeError):
                pass
            self._writer = None
            self._reader = None
        self._decoder.reset()
        self._sent_commands.clear()

    # -- high-level protocol operations --------------------------------------

    async def get_panel_identification(self) -> dict:
        payload = await self.send_command(Command.GET_PANEL_IDENTIFICATION)
        text = payload.decode("utf-8", errors="replace").replace("\0", " ").strip()
        parts = text.split(" ")
        parts = [p for p in parts if p]
        if len(parts) >= 2:
            panel_type = "Premier Elite" if parts[0] == "Elite" else parts[0]
            try:
                zones = int(parts[1])
            except ValueError:
                zones = 0
            firmware = parts[-1]
        else:
            panel_type, zones, firmware = "Unknown", 0, text
        return {"panel_type": panel_type, "zones": zones, "firmware_version": firmware}

    async def load_initial_data(self) -> None:
        cache_mod.delete_cache()
        all_areas = await self._get_all_areas()
        zones = await self._get_all_zones(all_areas)
        self.zones = zones
        area_set = {}
        for zone in zones:
            for area in zone["areas"]:
                area_set[area["id"]] = area
        self.areas = sorted(area_set.values(), key=lambda a: a["id"])
        self.users = []

    def _build_area(self, panel_name: str, number: int) -> dict:
        """Create an area dict from raw panel data, applying config overrides.

        Shared by the live-fetch and cache-rebuild paths so cached data is
        always re-merged with the current configuration (1.3.1 backport:
        ``createAreaFromPanelArea``).
        """
        number_of_areas = area_count(self.device["zones"])
        area_id = area_identifier(number_of_areas, number)
        name = panel_name if panel_name else f"Area {area_id}"
        area_slug = slugify(name)
        override = next(
            (a for a in self.config["areas"] if config_mod.match_area(a["id"], area_id, area_slug, number)),
            None,
        )
        if override and override.get("name"):
            name = override["name"]
        home_assistant = {}
        if override:
            for key in (
                "full_arm", "part_arm_1", "part_arm_2", "part_arm_3",
                "code", "code_arm_required", "code_disarm_required",
            ):
                if key in override:
                    home_assistant[key] = override[key]
        return {
            "id": area_id,
            "original_slug": area_slug,
            "panel_name": panel_name,
            "name": name,
            "number": number,
            "slug": slugify(name),
            "status": AreaState.DISARMED,
            "part_arm": None,
            "last_active_zone": None,
            "home_assistant": home_assistant,
        }

    def _build_zone(
        self, panel_name: str, number: int, zone_type: int, area_numbers: list, areas: list
    ) -> dict:
        """Create a zone dict from raw panel data, applying config overrides.

        Shared by the live-fetch and cache-rebuild paths (1.3.1 backport:
        ``createZoneFromPanelZone``).
        """
        name = panel_name if panel_name else f"Zone {number}"
        base_slug = slugify(name)
        override = next(
            (z for z in self.config["zones"] if config_mod.match_zone(z["id"], base_slug, number)),
            None,
        )
        if override and override.get("name"):
            name = override["name"]
        home_assistant = {}
        if override and override.get("device_class"):
            home_assistant["device_class"] = override["device_class"]
        return {
            "original_slug": base_slug,
            "panel_name": panel_name,
            "number": number,
            "name": name,
            "type": zone_type,
            "areas": [a for a in areas if a["number"] in area_numbers],
            "home_assistant": home_assistant,
            "slug": slugify(name),
            "status": ZoneState.SECURE,
        }

    async def _get_all_areas(self) -> list[dict]:
        number_of_areas = area_count(self.device["zones"])
        loop_count = (number_of_areas + 7) // 8
        areas = []
        for i in range(1, loop_count + 1):
            end = i * 8
            start = end - 7
            fetch = number_of_areas % 8 if end > number_of_areas else 8
            result = await self.send_command(
                Command.GET_AREA_TEXT, create_get_area_text_input(start, fetch)
            )
            for j in range(fetch):
                panel_name = normalize(result[j * 16 : (j + 1) * 16])
                number = start + j
                area = self._build_area(panel_name, number)
                areas.append(area)
                self.log.info("Fetched Area %s: %s", area["id"], area["name"])
        return areas

    async def _get_all_zones(self, all_areas: list[dict]) -> list[dict]:
        zones = []
        size = t_area_size(self.device["zones"])
        for number in range(1, self.device["zones"] + 1):
            result = await self.send_command(
                Command.GET_ZONE_DETAILS, create_get_zone_details_input(self.device["zones"], number)
            )
            zone_type = result[0]
            if zone_type == ZoneType.NOT_USED:
                continue
            area_numbers = []
            for j in range(size):
                bitmap = result[size - j]
                for k in range(8):
                    if bitmap & (1 << k):
                        area_numbers.append(k + 1 + j * 8)
            panel_name = normalize(result[size + 1 :])
            zone = self._build_zone(panel_name, number, zone_type, area_numbers, all_areas)
            zones.append(zone)
            area_ids = ", ".join(a["id"] for a in zone["areas"])
            self.log.info(
                "Fetched Zone %d: %s (Type: %s; Areas: %s)",
                number,
                zone["name"],
                ZONE_TYPE_DESCRIPTIONS.get(zone_type, str(zone_type)),
                area_ids,
            )
        return zones

    async def set_event_messages(self, messages: int) -> bool:
        try:
            payload = await self.send_command(Command.SET_EVENT_MESSAGES, create_set_event_messages_input(messages))
        except (CommandTimeout, PanelError, OSError) as exc:
            self.log.error("setEventMessages failed: %s", exc)
            return False
        return is_ack(payload)

    async def fetch_system_power(self) -> None:
        try:
            payload = await self.send_command(Command.GET_SYSTEM_POWER)
        except (CommandTimeout, PanelError, OSError) as exc:
            self.log.warning("could not get system power: %s", exc)
            raise
        if is_nak(payload):
            self.log.warning("panel returned NAK response when getting power")
            self._trigger_disconnect()
            return
        if len(payload) < 5:
            self.log.warning("unexpected power response length %d", len(payload))
            return
        ref_v, sys_v, bat_v, sys_i, bat_i = payload[0], payload[1], payload[2], payload[3], payload[4]
        panel_voltage = round2(13.7 + (sys_v - ref_v) * 0.07)
        battery_voltage = round2(13.7 + (bat_v - ref_v) * 0.07)
        if panel_voltage:
            self.panel_voltage = panel_voltage
        if battery_voltage:
            self.battery_voltage = battery_voltage
        if sys_i > 0:
            self.panel_current = round2(sys_i * 9)
        if bat_i > 0:
            self.battery_charging_current = round2(bat_i * 9)
        await self.emit("panel_update")

    async def refresh_data(self) -> None:
        await self._update_zone_states()
        await self._update_area_states()
        await self.emit("load_data")

    async def _update_zone_states(self) -> None:
        self.log.info("Updating all zone states...")
        total = self.device["zones"]
        request_count = (total + MAX_ZONES_PER_REQUEST - 1) // MAX_ZONES_PER_REQUEST
        for i in range(request_count):
            start_zone = i * MAX_ZONES_PER_REQUEST + 1
            zone_count = total - i * MAX_ZONES_PER_REQUEST if i == request_count - 1 else MAX_ZONES_PER_REQUEST
            result = await self.send_command(
                Command.GET_ZONE_STATE,
                create_get_zone_state_input(total, start_zone, zone_count),
            )
            for j in range(zone_count):
                if j >= len(result):
                    break
                from .protocol import parse_zone_bitmap

                bitmap = parse_zone_bitmap(result[j])
                zone = self._get_zone(start_zone + j)
                if zone:
                    zone["status"] = bitmap["zone_state"]

    def _get_area_bitmap_flag(self, area: dict, flag_index: int, flags: bytes) -> bool:
        area_index = area["number"] - 1
        size = t_area_size(self.device["zones"])
        offset = flag_index * size
        word = int.from_bytes(flags[offset : offset + size], "little")
        return bool(word & (1 << area_index))

    async def _get_area_flags(self, start: int, count: int) -> bytes:
        size = t_area_size(self.device["zones"])
        payload = await self.send_command(Command.GET_AREA_FLAGS, create_get_area_flags_input(start, count))
        expected = count * size
        if len(payload) < expected:
            payload = payload + b"\x00" * (expected - len(payload))
        elif len(payload) > expected:
            payload = payload[:expected]
        return payload

    async def _update_area_states(self) -> None:
        self.log.info("Updating all area states...")
        size = t_area_size(self.device["zones"])
        max_flag = 30 if size == 8 else 72
        flags = await self._get_area_flags(0, max_flag)
        part_arm_flags = await self._get_area_flags(50, 3) if size == 8 else None
        for area in self.areas:
            flag_array = [self._get_area_bitmap_flag(area, i, flags) for i in range(max_flag)]
            if flag_array[AreaFlag.ALARM]:
                area["status"] = AreaState.IN_ALARM
            elif (
                flag_array[AreaFlag.ARMED]
                or flag_array[AreaFlag.FULL_ARMED]
                or flag_array[AreaFlag.PART_ARMED]
                or flag_array[AreaFlag.FORCE_ARMED]
            ):
                if part_arm_flags is not None:
                    p1 = self._get_area_bitmap_flag(area, 0, part_arm_flags)
                    p2 = self._get_area_bitmap_flag(area, 1, part_arm_flags)
                    p3 = self._get_area_bitmap_flag(area, 2, part_arm_flags)
                else:
                    p1 = flag_array[AreaFlag.PART_ARM_1]
                    p2 = flag_array[AreaFlag.PART_ARM_2]
                    p3 = flag_array[AreaFlag.PART_ARM_3]
                area["part_arm"] = 1 if p1 else 2 if p2 else 3 if p3 else None
                area["status"] = AreaState.PART_ARMED if area["part_arm"] else AreaState.ARMED
            else:
                area["status"] = AreaState.DISARMED
                area["part_arm"] = None

    # -- area/zone lookup ----------------------------------------------------

    def _get_zone(self, number: int):
        return next((z for z in self.zones if z["number"] == number), None)

    def _get_area(self, number: int):
        return next((a for a in self.areas if a["number"] == number), None)

    # -- arm/disarm/reset ----------------------------------------------------

    async def arm(self, area: dict, arm_type: int) -> bool:
        if area["status"] in (AreaState.PART_ARMED, AreaState.ARMED):
            await self.disarm(area)
        self.log.info("Remotely arming %s to %s", area["name"], ARM_TYPE_DESCRIPTIONS.get(arm_type, arm_type))
        try:
            payload = await self.send_command(
                Command.ARM_AREA, create_arm_input(self.device["zones"], area["number"] - 1, arm_type)
            )
        except (CommandTimeout, PanelError, OSError) as exc:
            self.log.warning("could not arm %s: %s", area["name"], exc)
            self._trigger_disconnect()
            return False
        if not is_ack(payload):
            self.log.warning("could not arm %s (non-ACK)", area["name"])
            self._trigger_disconnect()
            return False
        asyncio.get_running_loop().create_task(self._watch_state_change(area, "arm"))
        return True

    async def disarm(self, area: dict) -> bool:
        if area["status"] == AreaState.IN_ALARM:
            await self.reset(area)
        self.log.info("Remotely disarming %s", area["name"])
        try:
            payload = await self.send_command(
                Command.DISARM_AREA, create_disarm_or_reset_input(self.device["zones"], area["number"] - 1)
            )
        except (CommandTimeout, PanelError, OSError) as exc:
            self.log.warning("could not disarm %s: %s", area["name"], exc)
            self._trigger_disconnect()
            return False
        if not is_ack(payload):
            self.log.warning("could not disarm %s (non-ACK)", area["name"])
            self._trigger_disconnect()
            return False
        asyncio.get_running_loop().create_task(self._watch_state_change(area, "disarm"))
        return True

    async def _watch_state_change(self, area: dict, what: str) -> None:
        """Self-heal: the panel can ACK a command and then stop streaming
        events (observed live: arms ACKed but no area state ever arrived,
        leaving the app deaf until a restart). If the area state has not
        moved within the grace window, drop the session so the next connect
        re-makes the event subscription."""
        before = area["status"]
        try:
            await asyncio.sleep(ARM_STATE_CHECK_SECONDS)
        except asyncio.CancelledError:
            return
        if not self.is_connected() or area["status"] != before:
            return
        self.log.warning(
            "panel ACKed %s for %s but reported no state change; refreshing session",
            what,
            area["name"],
        )
        self._trigger_disconnect()

    async def reset(self, area: dict) -> bool:
        self.log.info("Remotely resetting %s", area["name"])
        try:
            payload = await self.send_command(
                Command.RESET_AREA, create_disarm_or_reset_input(self.device["zones"], area["number"] - 1)
            )
        except (CommandTimeout, PanelError, OSError) as exc:
            self.log.warning("could not reset %s: %s", area["name"], exc)
            self._trigger_disconnect()
            return False
        return is_ack(payload)

    async def set_text(self, text: str) -> bool:
        self.log.info("Setting LCD display text to %s", text)
        try:
            payload = await self.send_command(Command.SET_LCD_DISPLAY, create_set_lcd_display_input(text))
        except (CommandTimeout, PanelError, OSError) as exc:
            self.log.warning("could not set panel text: %s", exc)
            self._trigger_disconnect()
            return False
        return is_ack(payload)

    async def set_datetime(self, dt) -> bool:
        self.log.info("Setting date/time to %s", dt.isoformat())
        try:
            payload = await self.send_command(
                Command.SET_DATE_TIME,
                create_set_date_input(dt.day, dt.month, dt.year, dt.hour, dt.minute, dt.second),
            )
        except (CommandTimeout, PanelError, OSError) as exc:
            self.log.warning("could not set panel date: %s", exc)
            self._trigger_disconnect()
            return False
        return is_ack(payload)

    async def get_user(self, user_id: int) -> dict:
        cached = next((u for u in self.users if u["id"] == user_id), None)
        if cached:
            return cached
        if user_id == 0:
            user = {"id": user_id, "name": "Engineer"}
        else:
            result = await self.send_command(Command.GET_USER, create_get_user_input(self.device["zones"], user_id))
            user = {"id": user_id, "name": normalize(result[:8])}
        self.users.append(user)
        return user

    # -- event handlers (wired in __main__) ----------------------------------

    async def handle_area_event(self, event: dict) -> None:
        if not self.init_complete:
            return
        area = self._get_area(event["area_number"])
        if not area:
            return
        try:
            status = AreaState(event["area_state"])
        except ValueError:
            # 1.3.1 backport: the panel can send an area state this build
            # doesn't know about; skip it rather than corrupt area state.
            self.log.warning(
                "ignoring unknown area state %r for area %s",
                event["area_state"],
                area["name"],
            )
            return
        part_arm = self.last_part_arm if status == AreaState.PART_ARMED else None
        last_active = self._get_zone(self.last_active_zones.get(area["number"])) if area["number"] in self.last_active_zones else None
        if (
            area["status"] == status
            and area["part_arm"] == part_arm
            and area["last_active_zone"] is last_active
        ):
            return
        area["status"] = status
        area["part_arm"] = part_arm
        area["last_active_zone"] = last_active
        extra = f" (last active zone: {last_active['name']})" if status == AreaState.IN_ALARM and last_active else ""
        self.log.info("%s status changed to %s%s", area["name"], area_status(area), extra)
        await self.emit("area_update", area)

    async def handle_zone_event(self, event: dict) -> None:
        if not self.init_complete:
            return
        zone = self._get_zone(event["zone_number"])
        if not zone or zone["status"] == event.get("zone_state"):
            return
        zone["status"] = event["zone_state"]
        await self.emit("zone_update", zone)

    async def handle_user_event(self, event: dict) -> None:
        if not self.init_complete:
            return
        from .descriptions import USER_STATE_DESCRIPTIONS

        self.log.panel(
            "User %s logged in by %s",
            event["user_number"],
            USER_STATE_DESCRIPTIONS.get(event["user_state"], event["user_state"]),
        )

    async def handle_output_event(self, event: dict) -> None:
        if not self.init_complete:
            return
        self.log.panel("Output state changed %s: %s", event.get("location"), event.get("state"))

    async def handle_log_event(self, event: dict) -> None:
        if not self.init_complete:
            return
        from .descriptions import LOG_EVENT_TYPE_DESCRIPTIONS

        areas = [a for a in self.areas if (event["areas"] & a["number"]) > 0]
        area_ids = ", ".join(a["id"] for a in areas)
        params = f"(Areas: {area_ids}; " if area_ids else "("
        params += f"Parameter: {event['parameter']}; Group: {event['group_type']})"
        description = LOG_EVENT_TYPE_DESCRIPTIONS.get(event["type"], f"Unknown Panel Event ({event['type']})")
        self.log.panel("%s %s", description, params)

        entity = None
        etype = event["type"]
        group = event["group_type"]
        if etype in (
            LogEventType.ENTRY_EXIT_1, LogEventType.ENTRY_EXIT_2, LogEventType.GUARD,
            LogEventType.GUARD_ACCESS, LogEventType.TWENTY_FOUR_HOUR_AUDIBLE,
            LogEventType.TWENTY_FOUR_HOUR_SILENT, LogEventType.PA_AUDIBLE, LogEventType.PA_SILENT,
            LogEventType.FIRE, LogEventType.MEDICAL, LogEventType.TWENTY_FOUR_HOUR_GAS,
            LogEventType.AUXILIARY, LogEventType.TAMPER, LogEventType.EXIT_TERMINATOR,
            LogEventType.MOMENT_KEY, LogEventType.LATCH_KEY, LogEventType.SECURITY,
            LogEventType.OMIT_KEY, LogEventType.CUSTOM, LogEventType.CONFIRMED_PA_AUDIBLE,
            LogEventType.CONFIRMED_PA_SILENT,
        ):
            if group in (LogEventGroupType.ALARM, LogEventGroupType.TAMPER_ALARM, LogEventGroupType.FIRE_ALARM):
                zone = self._get_zone(event["parameter"])
                if zone:
                    alarm_type = "tamper" if group == LogEventGroupType.TAMPER_ALARM else "alarm"
                    self.log.info("Zone %s in %s", zone["name"], alarm_type)
                    for area in zone["areas"]:
                        self.last_active_zones[area["number"]] = event["parameter"]
            # 1.3.1 backport: refresh area state after a fire alarm ends *or*
            # a priority alarm restores — not just fire events — so the alarm
            # entity always recovers.
            if group in (LogEventGroupType.FIRE_ALARM_END, LogEventGroupType.PRIORITY_ALARM_RESTORE):
                await self._update_area_states()
                await self.emit("load_data")
        elif etype in (LogEventType.PART_ARM_1, LogEventType.QUICK_PART_ARM_1, LogEventType.REMOTE_PART_ARM_1):
            self.last_part_arm = 1
        elif etype in (LogEventType.PART_ARM_2, LogEventType.QUICK_PART_ARM_2, LogEventType.REMOTE_PART_ARM_2):
            self.last_part_arm = 2
        elif etype in (LogEventType.PART_ARM_3, LogEventType.QUICK_PART_ARM_3, LogEventType.REMOTE_PART_ARM_3):
            self.last_part_arm = 3
        elif etype == LogEventType.INSTALLER_PROGRAMMING_END:
            self.log.info("Re-loading zone and area data")
            await self.load_initial_data()
            await self.refresh_data()
        elif etype in (LogEventType.ARM_FAILED, LogEventType.AUTO_OPEN_CLOSE):
            await self._update_area_states()
            await self.emit("load_data")

        if etype == LogEventType.ARM_FAILED:
            zone = self._get_zone(event["parameter"])
            if zone:
                entity = {"zone_id": zone["slug"], "zone_name": zone["name"]}
        elif etype == LogEventType.USER_CODE:
            try:
                user = await self.get_user(event["parameter"])
                entity = {"user_id": user["id"], "user_name": user["name"]}
            except (CommandTimeout, PanelError, OSError) as exc:
                self.log.warning("could not fetch user for log event: %s", exc)

        await self.emit("log_event", event, entity)

    # -- keepalive ------------------------------------------------------------

    async def _keepalive_loop(self) -> None:
        while True:
            await asyncio.sleep(KEEPALIVE_SECONDS)
            try:
                self.log.debug("Updating system power...")
                await self.fetch_system_power()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                self.log.warning("keepalive failed (%s); reconnecting", exc)
                self._trigger_disconnect()
                return

    def _start_keepalive(self) -> None:
        self._keepalive_task = asyncio.create_task(self._keepalive_loop())

    # -- full initialisation -------------------------------------------------

    def _serial_text(self) -> str:
        """The serial number as text.

        The panel encodes the serial as one byte per decimal digit — the
        live panel's serial 1047262 arrives as ``01 00 04 07 02 06 02``.
        The original app joined the byte values as decimal strings
        (``data.subarray(3, data.length - 1).join("")``) to render it;
        decoding the bytes as ASCII instead produced seven control
        characters and a device identifier of raw bytes.
        """
        return "".join(str(b) for b in (self.tmp_serial_number or b""))

    async def initialize(self) -> None:
        if self.device is None:
            self.log.info("Serial number: %s", self._serial_text())
            identification = await self.get_panel_identification()
            self.device = {
                "firmware_version": identification["firmware_version"],
                "model": f"{identification['panel_type']} {identification['zones']}",
                "serial_number": self._serial_text(),
                "zones": identification["zones"],
            }
            self.log.info("Panel: %s (%s)", self.device["model"], self.device["firmware_version"])
            await self.load_initial_data()
            if self.config["cache"]:
                # Store raw panel data only; config overrides are re-applied
                # on every load (1.3.1 backport), so cache: true no longer
                # freezes stale names/mappings.
                if save_cache(
                    {
                        "users": self.users,
                        "device": self.device,
                        "areas": [
                            {"panel_name": a.get("panel_name", ""), "number": a["number"]}
                            for a in self.areas
                        ],
                        "zones": [
                            {
                                "panel_name": z.get("panel_name", ""),
                                "number": z["number"],
                                "type": z["type"],
                                "areas": [a["number"] for a in z["areas"]],
                            }
                            for z in self.zones
                        ],
                    }
                ):
                    self.log.debug("Saved cache data to disk")
                else:
                    self.log.warning("Error saving cache data to disk")
        else:
            self.log.info("Serial number: %s", self.device.get("serial_number"))
            self.log.info("Panel: %s (%s)", self.device["model"], self.device["firmware_version"])

        # Keep the panel's clock right on every (re)connect: the original
        # relied on an external MQTT push (texecom2mqtt/datetime, e.g. a
        # 03:00 automation) instead. The host clock is NTP-synced, so the
        # panel never drifts more than one session.
        if not await self.set_datetime(datetime.now()):
            self.log.warning("could not set panel date/time; continuing")

        if not await self.set_event_messages(EVENT_MESSAGES):
            self.log.error("Could not set event messages")
            self._trigger_disconnect()
            return
        await self.fetch_system_power()
        await self.refresh_data()
        self.log.info("Application ready")
        self.init_complete = True
        self._start_keepalive()

    def wire_event_handlers(self) -> None:
        self.on("area_event", self.handle_area_event)
        self.on("zone_event", self.handle_zone_event)
        self.on("panel_log_event", self.handle_log_event)
        self.on("user_event", self.handle_user_event)
        self.on("output_event", self.handle_output_event)


def is_ack(payload: bytes) -> bool:
    return len(payload) >= 1 and payload[0] == CMD_RESPONSE_ACK


def is_nak(payload: bytes) -> bool:
    return len(payload) == 1 and payload[0] == CMD_RESPONSE_NAK


def create_command_frame(sequence: int, command: int, body: bytes = b"") -> bytes:
    from .protocol import create_command

    return create_command(sequence, command, body)