"""Texecom Premier Elite wire protocol.

Every frame on the wire is a length-prefixed message:

    Command  (app -> panel):  't' 'C' <len> <seq> <cmd> <body...> <crc8>
    Response (panel -> app):  't' 'R' <len> <seq> <cmd> <payload...> <crc8>
    Message  (panel -> app):  't' 'M' <len> <seq> <event> <event data...> <crc8>

``len`` is the total frame length including the header and CRC byte. The CRC is
CRC-8 (poly 0x85, init 0xFF, non-reflected) over all preceding bytes. This was
recovered from the shipped texecom2mqtt binary and cross-checked against the
independent Go reference implementation.

The single exception is the very first command after connecting (the serial
number fetch), which is the raw 3-byte frame ``03 5A A2`` and whose response is
not a ``t``-framed message. That is handled by the panel client, not here.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import IntEnum

from .crc8 import crc8

HEADER_START = ord("t")  # 't'
CMD_TIMEOUT_SECONDS = 3.5  # original CMD_TIMEOUT = 3500 ms
CMD_RETRIES = 5  # original CMD_RETRIES
ARM_STATE_CHECK_SECONDS = 12  # grace for the panel to report the new area state
CMD_RESPONSE_ACK = 0x06
CMD_RESPONSE_NAK = 0x15

# Number of areas per panel model (zone count -> area count).
AREA_MAP = {12: 2, 24: 2, 48: 4, 64: 4, 88: 8, 168: 16, 640: 64}


class HeaderType(IntEnum):
    COMMAND = ord("C")
    RESPONSE = ord("R")
    MESSAGE = ord("M")


class Command(IntEnum):
    LOGIN = 1
    GET_ZONE_STATE = 2
    GET_ZONE_DETAILS = 3
    OMIT_ZONE = 4
    UNOMIT_ZONE = 5
    ARM_AREA = 6
    GET_PROTOCOL_VERSION = 7
    DISARM_AREA = 8
    RESET_AREA = 9
    GET_SYSTEM_FLAGS = 10
    GET_AREA_FLAGS = 11
    SEND_KEY_PRESS = 12
    GET_LCD_DISPLAY = 13
    SET_LCD_DISPLAY = 14
    GET_PANEL_IDENTIFICATION = 22
    SET_DATE_TIME = 24
    GET_SYSTEM_POWER = 25
    GET_USER = 27
    GET_AREA_TEXT = 34
    SET_EVENT_MESSAGES = 37


class EventType(IntEnum):
    DEBUG = 0
    ZONE = 1
    AREA = 2
    OUTPUT = 3
    USER = 4
    LOG = 5


class UserState(IntEnum):
    CODE_ENTERED = 0
    TAG_PRESENTED = 1


class AreaState(IntEnum):
    DISARMED = 0
    IN_EXIT = 1
    IN_ENTRY = 2
    ARMED = 3
    PART_ARMED = 4
    IN_ALARM = 5


class ZoneState(IntEnum):
    SECURE = 0
    ACTIVE = 1
    TAMPERED = 2
    SHORT = 3


class ZoneType(IntEnum):
    NOT_USED = 0
    ENTRY_EXIT_1 = 1
    ENTRY_EXIT_2 = 2
    GUARD = 3
    GUARD_ACCESS = 4
    TWENTY_FOUR_HOUR_AUDIBLE = 5
    TWENTY_FOUR_HOUR_SILENT = 6
    PA_AUDIBLE = 7
    PA_SILENT = 8
    FIRE = 9
    MEDICAL = 10
    TWENTY_FOUR_HOUR_GAS = 11
    AUXILIARY = 12
    TAMPER = 13
    EXIT_TERMINATOR = 14
    MOMENT_KEY = 15
    LATCH_KEY = 16
    SECURITY = 17
    OMIT_KEY = 18
    CUSTOM = 19
    CONFIRMED_PA_AUDIBLE = 20
    CONFIRMED_PA_SILENT = 21


class ArmType(IntEnum):
    FULL_ARM = 0
    PART_ARM_1 = 1
    PART_ARM_2 = 2
    PART_ARM_3 = 3


class LogEventType(IntEnum):
    ENTRY_EXIT_1 = 1
    ENTRY_EXIT_2 = 2
    GUARD = 3
    GUARD_ACCESS = 4
    TWENTY_FOUR_HOUR_AUDIBLE = 5
    TWENTY_FOUR_HOUR_SILENT = 6
    PA_AUDIBLE = 7
    PA_SILENT = 8
    FIRE = 9
    MEDICAL = 10
    TWENTY_FOUR_HOUR_GAS = 11
    AUXILIARY = 12
    TAMPER = 13
    EXIT_TERMINATOR = 14
    MOMENT_KEY = 15
    LATCH_KEY = 16
    SECURITY = 17
    OMIT_KEY = 18
    CUSTOM = 19
    CONFIRMED_PA_AUDIBLE = 20
    CONFIRMED_PA_SILENT = 21
    KEYPAD_MEDICAL = 22
    KEYPAD_FIRE = 23
    KEYPAD_AUDIBLE_PA = 24
    KEYPAD_SILENT_PA = 25
    DURESS_CODE_ALARM = 26
    ALARM_ACTIVE = 27
    BELL_ACTIVE = 28
    REARM = 29
    VERIFIED_CROSS_ZONE_ALARM = 30
    USER_CODE = 31
    EXIT_STARTED = 32
    EXIT_ERROR = 33
    ENTRY_STARTED = 34
    PART_ARM_SUITE = 35
    ARMED_WITH_LINE_FAULT = 36
    OPEN_CLOSE = 37
    PART_ARMED = 38
    AUTO_OPEN_CLOSE = 39
    AUTO_ARM_DEFERRED = 40
    OPEN_AFTER_ALARM = 41
    REMOTE_OPEN_CLOSE = 42
    QUICK_ARM = 43
    RECENT_CLOSING = 44
    RESET_AFTER_ALARM = 45
    POWER_OP_FAULT = 46
    AC_FAIL = 47
    LOW_BATTERY = 48
    SYSTEM_POWER_UP = 49
    MAINS_OVER_VOLTAGE = 50
    TELEPHONE_LINE_FAULT = 51
    FAIL_TO_COMMUNICATE = 52
    DOWNLOAD_START = 53
    DOWNLOAD_END = 54
    LOG_CAPACITY_ALERT = 55
    DATE_CHANGED = 56
    TIME_CHANGED = 57
    INSTALLER_PROGRAMMING_START = 58
    INSTALLER_PROGRAMMING_END = 59
    PANEL_BOX_TAMPER = 60
    BELL_TAMPER = 61
    AUXILIARY_TAMPER = 62
    EXPANDER_TAMPER = 63
    KEYPAD_TAMPER = 64
    EXPANDER_TROUBLE = 65
    REMOTE_KEYPAD_TROUBLE = 66
    FIRE_ZONE_TAMPER = 67
    ZONE_TAMPER = 68
    KEYPAD_LOCKOUT = 69
    CODE_TAMPER_ALARM = 70
    SOAK_TEST_ALARM = 71
    MANUAL_TEST_TRANSMISSION = 72
    AUTOMATIC_TEST_TRANSMISSION = 73
    USER_WALK_TEST_START_END = 74
    NVM_DEFAULTS_LOADED = 75
    FIRST_KNOCK = 76
    DOOR_ACCESS = 77
    PART_ARM_1 = 78
    PART_ARM_2 = 79
    PART_ARM_3 = 80
    AUTO_ARMING_STARTED = 81
    CONFIRMED_ALARM = 82
    PROX_TAG = 83
    ACCESS_CODE_CHANGED_DELETED = 84
    ARM_FAILED = 85
    LOG_CLEARED = 86
    ID_LOOP_SHORTED = 87
    COMMUNICATION_PORT = 88
    TAG_SYSTEM_EXIT_BATTERY_OK = 89
    TAG_SYSTEM_EXIT_BATTERY_LOW = 90
    TAG_SYSTEM_ENTRY_BATTERY_OK = 91
    TAG_SYSTEM_ENTRY_BATTERY_LOW = 92
    MICROPHONE_ACTIVATED = 93
    AVC_CLEARED_DOWN = 94
    MONITORED_ALARM = 95
    EXPANDER_LOW_VOLTAGE = 96
    SUPERVISION_FAULT = 97
    PA_FROM_REMOTE_FOB = 98
    RF_DEVICE_LOW_BATTERY = 99
    SITE_DATA_CHANGED = 100
    RADIO_JAMMING = 101
    TEST_CALL_PASSED = 102
    TEST_CALL_FAILED = 103
    ZONE_FAULT = 104
    ZONE_MASKED = 105
    FAULTS_OVERRIDDEN = 106
    PSU_AC_FAIL = 107
    PSU_BATTERY_FAIL = 108
    PSU_LOW_OUTPUT_FAIL = 109
    PSU_TAMPER = 110
    DOOR_ACCESS_2 = 111
    CIE_RESET = 112
    REMOTE_COMMAND = 113
    USER_ADDED = 114
    USER_DELETED = 115
    CONFIRMED_PA = 116
    USER_ACKNOWLEDGED = 117
    POWER_UNIT_FAILURE = 118
    BATTERY_CHARGER_FAULT = 119
    CONFIRMED_INTRUDER = 120
    GSM_TAMPER = 121
    RADIO_CONFIG_FAILURE = 122
    QUICK_PART_ARM_1 = 204
    QUICK_PART_ARM_2 = 205
    QUICK_PART_ARM_3 = 206
    REMOTE_PART_ARM_1 = 207
    REMOTE_PART_ARM_2 = 208
    REMOTE_PART_ARM_3 = 209


class LogEventGroupType(IntEnum):
    NOT_REPORTED = 0
    PRIORITY_ALARM = 1
    PRIORITY_ALARM_RESTORE = 2
    ALARM = 3
    RESTORE = 4
    OPEN = 5
    CLOSE = 6
    BYPASSED = 7
    UNBYPASSED = 8
    MAINTENANCE_ALARM = 9
    MAINTENANCE_RESTORE = 10
    TAMPER_ALARM = 11
    TAMPER_RESTORE = 12
    TEST_START = 13
    TEST_END = 14
    DISARMED = 15
    ARMED = 16
    TESTED = 17
    STARTED = 18
    ENDED = 19
    FAULT = 20
    OMITTED = 21
    REINSTATED = 22
    STOPPED = 23
    START = 24
    DELETED = 25
    ACTIVE = 26
    NOT_USED = 27
    CHANGED = 28
    LOW_BATTERY = 29
    RADIO = 30
    DEACTIVATED = 31
    ADDED = 32
    BAD_ACTION = 33
    PA_TIMER_RESET = 34
    PA_ZONE_LOCKOUT = 35
    FIRE_ALARM = 129
    FIRE_ALARM_END = 130


class AreaFlag(IntEnum):
    """Bit positions of the per-area flag buffer returned by GetAreaFlags."""

    ALARM = 0
    ARMED = 21
    FULL_ARMED = 22
    PART_ARMED = 23
    FORCE_ARMED = 26
    PART_ARM_1 = 50
    PART_ARM_2 = 51
    PART_ARM_3 = 52


OUTPUT_LOCATIONS = [
    "panel",
    "digi",
    "digi_channel_low_8",
    "digi_channel_high_8",
    "redcare",
    "custom_1",
    "custom_2",
    "custom_3",
    "custom_4",
    "x10",
]


class MQTTAreaCommandValues:
    """Payloads accepted on an area's ``command`` topic."""

    FULL_ARM = "full_arm"
    PART_ARM_1 = "part_arm_1"
    PART_ARM_2 = "part_arm_2"
    PART_ARM_3 = "part_arm_3"
    DISARM = "disarm"


# ---------------------------------------------------------------------------
# Sizing helpers
# ---------------------------------------------------------------------------


def area_count(number_of_zones: int) -> int:
    return AREA_MAP.get(number_of_zones, 2)


def t_area_size(number_of_zones: int) -> int:
    """Width in bytes of the area bitmap for a panel with ``number_of_zones``."""
    return math.ceil(area_count(number_of_zones) / 8)


def t_zone_num_size(number_of_zones: int) -> int:
    """Zone-number field width: 2 bytes above 256 zones, else 1."""
    return 2 if number_of_zones > 256 else 1


def area_identifier(number_of_areas: int, area_number: int) -> str:
    """Human area id such as ``A`` or ``1A`` for large panels."""
    if number_of_areas > 24:
        quadrant = math.ceil(area_number / 16)
        num = 16 if area_number % 16 == 0 else area_number % 16
        return f"{quadrant}{chr(64 + num)}"
    return chr(64 + area_number)


# ---------------------------------------------------------------------------
# Outbound frame construction
# ---------------------------------------------------------------------------


def create_command(sequence: int, command: int, body: bytes = b"") -> bytes:
    length = 6 + len(body)
    buf = bytearray(length)
    buf[0] = HEADER_START
    buf[1] = HeaderType.COMMAND
    buf[2] = length
    buf[3] = sequence & 0xFF
    buf[4] = command & 0xFF
    buf[5 : 5 + len(body)] = body
    buf[length - 1] = crc8(buf[0 : length - 1])
    return bytes(buf)


def _write_area_bitmap(size: int, area_index: int, buf: bytearray, offset: int) -> None:
    bitmap = 1 << area_index
    if size == 8:
        buf[offset : offset + 8] = bitmap.to_bytes(8, "little", signed=True)
    else:
        buf[offset : offset + size] = bitmap.to_bytes(size, "little")


def create_get_zone_state_input(number_of_zones: int, start_zone: int, zone_count: int) -> bytes:
    size = t_zone_num_size(number_of_zones)
    return start_zone.to_bytes(size, "little") + bytes([zone_count])


def create_get_zone_details_input(number_of_zones: int, zone: int) -> bytes:
    size = t_zone_num_size(number_of_zones)
    return zone.to_bytes(size, "little")


def create_arm_input(number_of_zones: int, area_index: int, arm_type: int) -> bytes:
    size = t_area_size(number_of_zones)
    buf = bytearray(size + 1)
    buf[0] = arm_type & 0xFF
    _write_area_bitmap(size, area_index, buf, 1)
    return bytes(buf)


def create_disarm_or_reset_input(number_of_zones: int, area_index: int) -> bytes:
    size = t_area_size(number_of_zones)
    buf = bytearray(size)
    _write_area_bitmap(size, area_index, buf, 0)
    return bytes(buf)


def create_get_user_input(number_of_zones: int, user: int) -> bytes:
    size = t_zone_num_size(number_of_zones)
    return user.to_bytes(size, "little")


def create_get_area_flags_input(start: int, count: int) -> bytes:
    return bytes([start, count])


def create_get_area_text_input(start: int, count: int) -> bytes:
    return bytes([start, count])


def create_set_event_messages_input(messages: int) -> bytes:
    return (messages & 0xFFFF).to_bytes(2, "little")


def create_set_date_input(day: int, month: int, year: int, hour: int, minute: int, second: int) -> bytes:
    # Mirrors luxon toFormat("d M yy H m s"): day, month, 2-digit year, H, m, s.
    return bytes([day, month, year % 100, hour, minute, second])


def create_set_lcd_display_input(text: str) -> bytes:
    padded = text[:32].ljust(32, " ")
    return padded.encode("utf-8")


# ---------------------------------------------------------------------------
# Inbound frame parsing
# ---------------------------------------------------------------------------


@dataclass
class SerialResponse:
    data: bytes


@dataclass
class ResponseFrame:
    sequence: int
    command_type: int
    payload: bytes


@dataclass
class MessageFrame:
    event_type: int
    event_data: bytes


@dataclass
class ForcedDisconnect:
    pass


@dataclass
class CorruptFrame:
    reason: str
    raw: bytes


class FrameDecoder:
    """Incremental, fault-tolerant decoder for ``t``-framed panel messages.

    Unlike the original (which tore the connection down on the first corrupt
    frame), this resynchronises by dropping a single byte and scanning on, so a
    single bad byte does not kill the session. Corrupt frames are reported for
    logging but do not, by themselves, disconnect.
    """

    def __init__(self) -> None:
        self._buffer = bytearray()

    def reset(self) -> None:
        self._buffer.clear()

    def feed(self, data: bytes) -> list:
        self._buffer.extend(data)
        results: list = []
        while True:
            # The panel signals a forced disconnect with a leading "+++".
            if len(self._buffer) >= 3 and bytes(self._buffer[0:3]) == b"+++":
                results.append(ForcedDisconnect())
                del self._buffer[0:3]
                continue
            if len(self._buffer) < 4:
                break
            if self._buffer[0] != HEADER_START:
                results.append(
                    CorruptFrame(
                        f"unexpected start 0x{self._buffer[0]:02x}, expected 't'",
                        bytes(self._buffer[0:12]),
                    )
                )
                del self._buffer[0:1]
                continue
            length = self._buffer[2]
            if length < 4:
                results.append(CorruptFrame(f"length {length} too small", bytes(self._buffer[0:12])))
                del self._buffer[0:1]
                continue
            sequence = self._buffer[3]
            if len(self._buffer) < length:
                break  # need more bytes
            message = bytes(self._buffer[0:length])
            del self._buffer[0:length]
            if crc8(message[0 : length - 1]) != message[length - 1]:
                # The whole frame has already been consumed above; a bad CRC
                # here means the length or payload was corrupt. Resync onward.
                results.append(CorruptFrame(f"invalid CRC (message: {message.hex()})", message))
                continue
            header_type = message[1]
            body = message[4 : length - 1]
            if header_type == HeaderType.MESSAGE:
                if len(body) >= 1:
                    results.append(MessageFrame(event_type=body[0], event_data=body[1:]))
                else:
                    results.append(CorruptFrame("message frame without event type", message))
            elif header_type == HeaderType.RESPONSE:
                if len(body) >= 1:
                    results.append(ResponseFrame(sequence=sequence, command_type=body[0], payload=body[1:]))
                else:
                    results.append(CorruptFrame("response frame without command echo", message))
            # Command frames ('C') are not expected from the panel; ignore.
        return results


# ---------------------------------------------------------------------------
# Event payload parsers
# ---------------------------------------------------------------------------


def parse_zone_bitmap(zone_bitmap: int) -> dict:
    return {
        "zone_state": zone_bitmap & 0x03,
        "zone_fault": bool(zone_bitmap & (1 << 2)),
        "failed_test": bool(zone_bitmap & (1 << 3)),
        "alarmed": bool(zone_bitmap & (1 << 4)),
        "manual_bypassed": bool(zone_bitmap & (1 << 5)),
        "auto_bypassed": bool(zone_bitmap & (1 << 6)),
        "zone_masked": bool(zone_bitmap & (1 << 7)),
    }


def parse_zone_event(data: bytes) -> dict:
    if len(data) == 3:
        zone_number = int.from_bytes(data[0:2], "little")
        zone_bitmap = data[2]
    else:
        zone_number = data[0]
        zone_bitmap = data[1]
    return {"zone_number": zone_number, **parse_zone_bitmap(zone_bitmap)}


def parse_area_event(data: bytes) -> dict:
    return {"area_number": data[0], "area_state": data[1]}


def parse_log_event(data: bytes) -> dict:
    event_type = data[0]
    group_type = data[1]
    if len(data) == 8:
        parameter = data[2]
        areas = data[3]
        timestamp_buf = data[4:8]
    elif len(data) == 9:
        parameter = data[2]
        areas = data[3] + (data[8] << 8)
        timestamp_buf = data[4:8]
    elif len(data) in (10, 16):
        # Elite 640 occasionally emits 16-byte log events whose tail is zeroed.
        parameter = data[2] + (data[3] << 8)
        areas = data[4] + (data[5] << 8)
        timestamp_buf = data[6:10]
    else:
        raise ValueError(f"unknown log event length {len(data)}: {data.hex()}")
    timestamp_int = (
        timestamp_buf[0]
        + (timestamp_buf[1] << 8)
        + (timestamp_buf[2] << 16)
        + (timestamp_buf[3] << 24)
    )
    seconds = timestamp_int & 63
    minutes = (timestamp_int >> 6) & 63
    month = (timestamp_int >> 12) & 15
    hours = (timestamp_int >> 16) & 31
    day = (timestamp_int >> 21) & 31
    year = 2000 + ((timestamp_int >> 26) & 63)
    return {
        "timestamp": (year, month, day, hours, minutes, seconds),
        "areas": areas,
        "type": event_type,
        "group_type": group_type,
        "parameter": parameter,
    }


def parse_user_event(data: bytes) -> dict:
    if len(data) == 2:
        return {"user_number": data[0], "user_state": data[1]}
    if len(data) == 3:
        return {"user_number": int.from_bytes(data[0:2], "little"), "user_state": data[2]}
    raise ValueError(f"unknown user event length {len(data)}")


def parse_output_event(data: bytes) -> dict:
    location = data[0]
    state = data[1]
    if location < len(OUTPUT_LOCATIONS):
        return {"location": OUTPUT_LOCATIONS[location], "state": state}
    if (location & 0x0F) == 0:
        return {"location": "keypad", "network": location >> 4, "state": state}
    return {"location": "expander", "network": location >> 4, "expander": location & 0x0F, "state": state}