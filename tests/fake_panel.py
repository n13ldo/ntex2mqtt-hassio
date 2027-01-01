"""A simulated Texecom Premier Elite panel for integration testing.

Implements just enough of the wire protocol for the NTEX2MQTT client to perform a
full connect -> serial -> login -> identification -> area/zone load -> event
subscription -> power refresh cycle, plus arm/disarm/text commands.
"""

from __future__ import annotations

import asyncio

# One byte per decimal digit, like the real panel: serial "1234567"
# arrives as 01 02 03 04 05 06 07.
SERIAL = bytes([1, 2, 3, 4, 5, 6, 7])


class FakePanel:
    def __init__(
        self,
        zones: int = 12,
        area_names=("Downstairs", "Upstairs"),
        zone_defs: dict | None = None,
        greeting: bytes = b"",
    ) -> None:
        self.zones = zones
        self.area_names = list(area_names)
        self.zone_defs = zone_defs or {}
        self.greeting = greeting
        self.received: list[tuple[int, bytes]] = []
        self.server: asyncio.Server | None = None
        self.port: int | None = None
        self._writers: list[asyncio.StreamWriter] = []

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self.port

    async def stop(self) -> None:
        if self.server is not None:
            self.server.close()
            for writer in list(self._writers):
                try:
                    writer.close()
                except OSError:
                    pass
            try:
                await asyncio.wait_for(self.server.wait_closed(), timeout=5)
            except asyncio.TimeoutError:
                pass
            self.server = None

    # -- server --------------------------------------------------------------

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buffer = bytearray()
        hello_done = False
        self._writers.append(writer)
        try:
            if self.greeting:
                # The real panel emits an unsolicited greeting right after
                # TCP accept; it lands in the client's first read.
                writer.write(self.greeting)
                await writer.drain()
            while True:
                data = await reader.read(4096)
                if not data:
                    break
                buffer.extend(data)
                if not hello_done:
                    if len(buffer) >= 3 and buffer[0] == 0x03 and buffer[1] == 0x5A:
                        writer.write(self._serial_response())
                        await writer.drain()
                        del buffer[0:3]
                        hello_done = True
                while len(buffer) >= 4:
                    if buffer[0] != ord("t"):
                        del buffer[0:1]
                        continue
                    length = buffer[2]
                    if length < 4 or len(buffer) < length:
                        break
                    frame = bytes(buffer[0:length])
                    del buffer[0:length]
                    await self._handle_frame(frame, writer)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            if writer in self._writers:
                self._writers.remove(writer)
            try:
                writer.close()
            except OSError:
                pass

    def _serial_response(self) -> bytes:
        # The client extracts data[3:-1]; make that exactly SERIAL.
        return bytes([0x0B, 0x5A, 0x00]) + SERIAL + bytes([0x00])

    def _area_size(self) -> int:
        from ntex2mqtt.protocol import t_area_size

        return t_area_size(self.zones)

    def _zone_details(self, zone: int) -> bytes:
        size = self._area_size()
        zdef = self.zone_defs.get(zone)
        if zdef is None:
            return bytes([0]) + b"\x00" * size  # NotUsed
        zone_type, area_numbers, name = zdef
        bitmap = bytearray(size)
        for a in area_numbers:
            idx = a - 1
            bitmap[idx // 8] |= 1 << (idx % 8)
        return bytes([zone_type]) + bytes(bitmap) + name.encode().ljust(16, b"\x00")[:16]

    async def _handle_frame(self, frame: bytes, writer: asyncio.StreamWriter) -> None:
        seq = frame[3]
        cmd = frame[4]
        body = frame[5:-1]
        self.received.append((cmd, body))
        if cmd == 22:  # GetPanelIdentification
            text = f"Elite {self.zones} V5.02.01LS1".encode()
            await self._respond(writer, seq, cmd, text.ljust(32, b"\x00"))
        elif cmd == 34:  # GetAreaText
            start, count = body[0], body[1]
            out = b""
            for j in range(count):
                idx = start - 1 + j
                name = self.area_names[idx] if 0 <= idx < len(self.area_names) else ""
                out += name.encode().ljust(16, b"\x00")[:16]
            await self._respond(writer, seq, cmd, out)
        elif cmd == 3:  # GetZoneDetails
            zone = body[0] if len(body) == 1 else int.from_bytes(body[:2], "little")
            await self._respond(writer, seq, cmd, self._zone_details(zone))
        elif cmd == 2:  # GetZoneState
            size = 2 if self.zones > 256 else 1
            zone_count = body[size]
            await self._respond(writer, seq, cmd, bytes(zone_count))
        elif cmd == 11:  # GetAreaFlags
            start, count = body[0], body[1]
            await self._respond(writer, seq, cmd, bytes(count * self._area_size()))
        elif cmd == 25:  # GetSystemPower
            await self._respond(writer, seq, cmd, bytes([0x80, 0x80, 0x80, 0x00, 0x00]))
        elif cmd == 27:  # GetUser
            await self._respond(writer, seq, cmd, b"User".ljust(8, b"\x00"))
        else:
            # Login, arm/disarm/reset, set text/date, set event messages: ACK.
            await self._respond(writer, seq, cmd, b"\x06")

    async def _respond(self, writer: asyncio.StreamWriter, seq: int, cmd_echo: int, payload: bytes) -> None:
        from ntex2mqtt.crc8 import crc8

        length = 6 + len(payload)
        buf = bytearray(length)
        buf[0] = ord("t")
        buf[1] = ord("R")
        buf[2] = length
        buf[3] = seq
        buf[4] = cmd_echo
        buf[5 : 5 + len(payload)] = payload
        buf[length - 1] = crc8(buf[0 : length - 1])
        writer.write(bytes(buf))
        await writer.drain()