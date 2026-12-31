"""Unit tests for the NTEX2MQTT protocol layer. Run: python tests/test_protocol.py"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ntex2mqtt import crc8 as crc8_mod
from ntex2mqtt.protocol import (
    Command,
    CorruptFrame,
    FrameDecoder,
    ForcedDisconnect,
    MessageFrame,
    ResponseFrame,
    area_identifier,
    create_arm_input,
    create_command,
    create_disarm_or_reset_input,
    create_get_zone_details_input,
    create_get_zone_state_input,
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


def build_response(seq, cmd_echo, payload):
    length = 6 + len(payload)
    buf = bytearray(length)
    buf[0] = ord("t")
    buf[1] = ord("R")
    buf[2] = length
    buf[3] = seq
    buf[4] = cmd_echo
    buf[5 : 5 + len(payload)] = payload
    buf[length - 1] = crc8_mod.crc8(buf[0 : length - 1])
    return bytes(buf)


def build_message(seq, event_type, event_data):
    length = 6 + len(event_data)
    buf = bytearray(length)
    buf[0] = ord("t")
    buf[1] = ord("M")
    buf[2] = length
    buf[3] = seq
    buf[4] = event_type
    buf[5 : 5 + len(event_data)] = event_data
    buf[length - 1] = crc8_mod.crc8(buf[0 : length - 1])
    return bytes(buf)


def test_crc8():
    print("crc8:")
    check("empty == 0xFF (init)", crc8_mod.crc8(b"") == 0xFF)
    # The APRO hello uses an additive checksum (sum == 0xFF), a different scheme.
    hello = bytes([0x03, 0x5A, 0xA2])
    check("hello additive checksum == 0xFF", sum(hello) & 0xFF == 0xFF)
    # CRC property over a command frame.
    frame = create_command(0, Command.LOGIN, b"1234")
    check("command frame crc verifies", crc8_mod.crc8(frame[:-1]) == frame[-1])
    # A single flipped bit must break the CRC.
    broken = bytearray(frame)
    broken[5] ^= 0x01
    check("crc detects corruption", crc8_mod.crc8(broken[:-1]) != broken[-1])


def test_command_frame():
    print("command frame:")
    frame = create_command(7, Command.ARM_AREA, b"\x00\x01")
    check("start byte 't'", frame[0] == ord("t"))
    check("type byte 'C'", frame[1] == ord("C"))
    check("length byte == len(frame)", frame[2] == len(frame))
    check("sequence byte", frame[3] == 7)
    check("command byte", frame[4] == Command.ARM_AREA)
    check("body present", frame[5:7] == b"\x00\x01")
    check("crc verifies", crc8_mod.crc8(frame[:-1]) == frame[-1])
    check("length == 6 + body", frame[2] == 6 + 2)


def test_decoder():
    print("frame decoder:")
    dec = FrameDecoder()
    # A valid response frame parses.
    frames = dec.feed(build_response(3, Command.ARM_AREA, b"\x06"))
    check("response parsed", len(frames) == 1 and isinstance(frames[0], ResponseFrame))
    check("response sequence", frames[0].sequence == 3)
    check("response command echo", frames[0].command_type == Command.ARM_AREA)
    check("response payload", frames[0].payload == b"\x06")
    # A valid message frame parses.
    frames = dec.feed(build_message(0, 1, bytes([2, 3])))
    check("message parsed", len(frames) == 1 and isinstance(frames[0], MessageFrame))
    check("message event type", frames[0].event_type == 1)
    check("message event data", frames[0].event_data == bytes([2, 3]))
    # Split across two feeds.
    dec2 = FrameDecoder()
    frame = build_response(1, Command.LOGIN, b"\x06")
    check("partial first feed yields nothing", dec2.feed(frame[:4]) == [])
    frames = dec2.feed(frame[4:])
    check("second feed completes", len(frames) == 1 and isinstance(frames[0], ResponseFrame))
    # "+++" forced disconnect.
    dec3 = FrameDecoder()
    frames = dec3.feed(b"+++")
    check("+++ forced disconnect", len(frames) == 1 and isinstance(frames[0], ForcedDisconnect))
    # Garbage before a valid frame is skipped (resync), valid frame still parsed.
    dec4 = FrameDecoder()
    frames = dec4.feed(b"\x00\x01\x02" + build_response(9, Command.LOGIN, b"\x06"))
    check("resyncs past garbage", any(isinstance(f, ResponseFrame) and f.sequence == 9 for f in frames))
    # Bad CRC is reported but does not crash the decoder.
    dec5 = FrameDecoder()
    bad = bytearray(build_response(2, Command.LOGIN, b"\x06"))
    bad[-1] ^= 0xFF
    frames = dec5.feed(bytes(bad))
    check("bad crc reported", any(isinstance(f, CorruptFrame) for f in frames))


def test_event_parsers():
    print("event parsers:")
    # 1-byte zone event form. 0x15 = state 1, fault(bit2), alarmed(bit4).
    ev = parse_zone_event(bytes([5, 0x15]))
    check("zone event number", ev["zone_number"] == 5)
    check("zone event state bits", ev["zone_state"] == 1 and ev["zone_fault"] is True)
    # 2-byte zone event form.
    ev = parse_zone_event(bytes([0x05, 0x00, 0x10]))
    check("zone event 16-bit number", ev["zone_number"] == 5)
    check("zone event 16-bit alarmed", ev["alarmed"] is True)
    # Area event.
    ev = parse_area_event(bytes([2, 3]))
    check("area event", ev["area_number"] == 2 and ev["area_state"] == 3)
    # Log event (8-byte form) round-trip.
    timestamp_int = 45 | (30 << 6) | (6 << 12) | (10 << 16) | (15 << 21) | (24 << 26)
    log_buf = bytes([9, 3, 5, 0x03]) + timestamp_int.to_bytes(4, "little")
    ev = parse_log_event(log_buf)
    check("log event type", ev["type"] == 9)
    check("log event group", ev["group_type"] == 3)
    check("log event parameter", ev["parameter"] == 5)
    check("log event areas", ev["areas"] == 0x03)
    check("log event timestamp", ev["timestamp"] == (2024, 6, 15, 10, 30, 45))
    # 9-byte log form (extended area mask).
    log_buf9 = bytes([9, 3, 5, 0x03, 0, 0, 0, 0, 0x01])
    ev = parse_log_event(log_buf9)
    check("log event 9-byte areas", ev["areas"] == 0x03 + (0x01 << 8))
    # User events.
    ev = parse_user_event(bytes([7, 1]))
    check("user event 2-byte", ev["user_number"] == 7 and ev["user_state"] == 1)
    ev = parse_user_event(bytes([0x07, 0x00, 1]))
    check("user event 3-byte", ev["user_number"] == 7 and ev["user_state"] == 1)
    # Output events.
    ev = parse_output_event(bytes([0, 1]))
    check("output event panel", ev["location"] == "panel" and ev["state"] == 1)
    ev = parse_output_event(bytes([0x10, 1]))
    check("output event keypad", ev["location"] == "keypad" and ev["network"] == 1)
    ev = parse_output_event(bytes([0x11, 1]))
    check("output event expander", ev["location"] == "expander" and ev["expander"] == 1)


def test_input_builders():
    print("input builders:")
    check("t_area_size 48 zones == 1", t_area_size(48) == 1)
    check("t_area_size 88 zones == 1", t_area_size(88) == 1)
    check("t_area_size 168 zones == 2", t_area_size(168) == 2)
    check("t_area_size 640 zones == 8", t_area_size(640) == 8)
    check("t_zone_num_size 48 == 1", t_zone_num_size(48) == 1)
    check("t_zone_num_size 640 == 2", t_zone_num_size(640) == 2)
    check("area_identifier small", area_identifier(4, 1) == "A")
    check("area_identifier 24+1", area_identifier(64, 17) == "2A")
    arm = create_arm_input(48, 0, 0)  # full arm, area index 0
    check("arm input length", len(arm) == 2)
    check("arm input arm type byte", arm[0] == 0)
    check("arm input bitmap", arm[1] == 0x01)
    disarm = create_disarm_or_reset_input(48, 0)
    check("disarm input bitmap", disarm == b"\x01")
    check("get zone state input", create_get_zone_state_input(48, 1, 3) == bytes([1, 3]))
    check("get zone details input", create_get_zone_details_input(48, 5) == bytes([5]))
    check("set event messages input", create_set_event_messages_input(62) == bytes([62, 0]))
    check("set date input", create_set_date_input(15, 6, 2024, 10, 30, 45) == bytes([15, 6, 24, 10, 30, 45]))
    lcd = create_set_lcd_display_input("hi")
    check("lcd input padded to 32", len(lcd) == 32 and lcd[:2] == b"hi" and lcd[-1] == ord(" "))


def main():
    test_crc8()
    test_command_frame()
    test_decoder()
    test_event_parsers()
    test_input_builders()
    print(f"\n{PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())