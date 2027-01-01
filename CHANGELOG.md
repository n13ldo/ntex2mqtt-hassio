# Changelog — nTex2mqtt

## 1.0.7 (2027-01-01)

A live session could stop streaming events while the panel still ACKed
arm/disarm commands: the command succeeded on the wire but the area state
never moved, so the alarm stayed ``disarmed`` until the add-on was
restarted. The area state is now watched for a short grace window after
every ACK, and a session that never reports a change is dropped so the
reconnect re-makes the event subscription. The reconnect backoff also
resets after a session that reached "Application ready", so a healthy
panel no longer inherits a 60 s deaf window for its next hiccup. Panel
frames are logged at trace level.

## 1.0.6 (2027-01-01)

Area discovery read the arm-mapping and code fields only from a nested
``home_assistant`` dict, but the options schema (and the OG) keep them at
the area top level — so the published alarm panel ignored
``code_arm_required: false`` (HA demanded a code on every arm) and lost
the full/part-arm state names. Both shapes are now honoured.

## 1.0.5 (2027-01-01)

Adds the app icon (transparent-background PNG, 512 px) shown for the add-on
in Home Assistant; mapped from repository.json so the store listing picks
it up too. No runtime change.

## 1.0.4 (2027-01-01)

The serial response encodes the serial as one byte per decimal digit (the
live panel's 1047262 arrives as ``01 00 04 07 02 06 02``); decoding the
bytes as ASCII produced seven control characters and a device identifier
of raw bytes. The serial text now joins the byte values as decimal
strings, exactly as the original app did, so the identifier is the ASCII
serial again.

## 1.0.3 (2027-01-01)

The real panel emits an unsolicited greeting right after TCP accept, so the
serial fetch's first read returned the greeting's bytes instead of the
11-byte serial response — the MQTT device identifier became seven raw bytes
(`01 00 04 07 02 06 02`) instead of the ASCII serial `1047262`. The fetch now
scans the accumulated bytes for the `0B 5A` response and extracts the serial
from it, skipping anything in front. The simulated panel gained a greeting
option and a regression test covers it.

## 1.0.2 (2026-12-31)

nTex2mqtt now presents itself as **ntex2mqtt** everywhere in HA instead of
masquerading under the old addon's name. The default MQTT topic prefix and
client id are `ntex2mqtt`, so topics, discovery unique ids
(`ntex2mqtt.zone.*`, `ntex2mqtt.area.*`) and broker identity are all its own.
Discovery device identity is unchanged (panel serial `1047262`, device name
"Texecom Premier Elite 24"), so entity ids survive the switch — but remove
the old texecom2mqtt entities (their retained topics) before the first run,
or the identical device+name pairing creates `_2`-suffixed duplicates.
Inbound topic consumers (the `texecom2mqtt/datetime` script, the
`texecom2mqtt/log` Node-RED flow) must be repointed to the new prefix.

It also keeps the panel's clock right on every connect/reconnect
(`SetDateTime` from the host's NTP-synced clock), so the nightly
`03:00` datetime push is no longer required — the existing script keeps
working unchanged and simply becomes a redundant (harmless) extra sync.

## 1.0.1 (2026-12-31)

Backports from texecom2mqtt 1.3.1 (branch `1.0.1-131`). Investigating why
1.3.1 was *less* reliable than 1.2.3 showed its serialised command queue
could deadlock behind a truncated frame and it ignored clean TCP closes —
both froze the app silently while staying "running". The rebuild already
avoids those failure modes by construction, so these five protocol-level
guards fold in on top without changing the topic layout or resilience model:

-   **TCP keepalive** (10 s idle, 3 probes) on the panel socket, so a dead
    connection is detected by the kernel instead of waiting on command
    timeouts.
-   **Unknown area state guard** — an area event carrying a state the enum
    doesn't know is logged and skipped instead of corrupting area state.
-   **Area-state refresh on priority alarm restore** — in addition to fire
    alarm end, so the alarm entity recovers after either.
-   **Mute panel events on graceful shutdown** — `setEventMessages(0)`
    before closing, bounded by a 2 s timeout so a half-dead session cannot
    delay shutdown.
-   **Cache re-applies config overrides** — the cache now stores raw panel
    data (panel name, number, type, area links) and rebuilds zones/areas
    through the same config-override path on every load, so config changes
    take effect with `cache: true` without clearing the cache.

## 1.0.0 (2026-12-31)

First release of **nTex2mqtt**, an independent Python rebuild of Daniel
Chesterton's `texecom2mqtt` (last shipped as v1.2.3; source went private under
an NDA with Texecom). The wire protocol was recovered by extracting the
compiled JavaScript from the shipped v1.2.3 Docker image and cross-checking it
against an independent open-source implementation.

### Behaviour parity

Identical to texecom2mqtt 1.2.3 apart from the fixes below:

-   Same MQTT topic layout (`texecom2mqtt/zone/*`, `area/*`, `log`, `power`,
    `status`, `config`, `text`, `datetime`) and the same Home Assistant
    discovery payloads, unique ids and device block — so entities and
    dashboards carry over unchanged when switching between the two add-ons.
-   Same configuration schema and defaults — options can be mirrored 1:1
    between texecom2mqtt and nTex2mqtt.
-   Same protocol: `'t' + type + length + sequence + command + body + CRC-8`
    framing, CRC-8 (poly 0x85, init 0xFF), the `03 5A A2` serial hello,
    30 s keepalive, event-message subscriptions and area/zone state machine.
-   Confirmed against live hardware (Premier Elite 24, V6.05.03LS1): the
    serial number is returned as ASCII text at offset 3 of the 11-byte
    response.

### Fixes and improvements over texecom2mqtt 1.2.3

-   **No more crash-and-restart cycles.** The original called
    `process.exit(1)` on any panel disconnect, MQTT close or unhandled
    rejection and relied on the add-on watchdog. nTex2mqtt reconnects the
    panel with exponential backoff (1 s → 60 s) and keeps running.
-   **Corrupt frames no longer kill the session.** A bad CRC or unexpected
    start byte is logged and the stream re-synchronises. (The 1.2.3 crash of
    2026-12-31 19:40 was exactly this: one garbled frame → exit → a restart
    storm against the panel's single-connection ComIP.)
-   **Gentler on the ComIP module.** Because reconnects back off instead of
    looping every ~3 s, the panel has time to release the previous session,
    which was the root cause of the "Command serial timed out 5 times"
    restart loops.
-   **MQTT self-heals independently** of the panel connection, publishes a
    retained `offline` will, and re-syncs full state on every (re)connect.
-   **Non-blocking MQTT connect** — a slow or unreachable broker no longer
    stalls the panel session.
-   **Isolated event handlers** — one bad panel message cannot take the app
    down.
-   **Graceful shutdown** on SIGINT/SIGTERM.
-   Verified with 94 automated tests (protocol unit tests + end-to-end tests
    against a simulated panel) plus a Docker build/run check.