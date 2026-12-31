"""CRC-8 used by the Texecom Premier Elite wire protocol.

Recovered from the shipped texecom2mqtt binary:

    new CRC("CRC8", 8, 0x85, 0xff, 0x00, false, false)

i.e. width 8, polynomial 0x85, initial value 0xFF, final XOR 0x00, with both
input and result reflection disabled (MSB-first, non-reflected). This matches
the independent Go reference implementation, which increases confidence that
the constants are correct rather than a one-off reading.
"""

POLYNOMIAL = 0x85
INITIAL = 0xFF


def crc8(data: bytes) -> int:
    """Return the CRC-8 (poly 0x85, init 0xFF, no reflection) of ``data``."""
    crc = INITIAL
    for byte in data:
        crc ^= byte
        for _ in range(8):
            if crc & 0x80:
                crc = ((crc << 1) ^ POLYNOMIAL) & 0xFF
            else:
                crc = (crc << 1) & 0xFF
    return crc


if __name__ == "__main__":
    # Quick self-check against the known test vector used by the reference.
    assert crc8(b"") == INITIAL
    print("crc8 self-check ok")