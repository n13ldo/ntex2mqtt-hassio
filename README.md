# nTex2mqtt

A Home Assistant add-on that connects to a **Texecom Premier Elite** alarm panel
and exposes it over MQTT, with Home Assistant auto-discovery.

nTex2mqtt is an independent Python rebuild of Daniel Chesterton's
[`texecom2mqtt`](https://github.com/dchesterton/texecom2mqtt-hassio) (v1.2.3 —
the source went private under an NDA with Texecom). The wire protocol was
recovered by extracting the compiled JavaScript from the shipped v1.2.3 Docker
image and cross-checked against an independent open-source implementation and
live hardware.

> Requires a Premier Elite panel (not Premier) with v4+ firmware and a ComIP,
> ComWifi or SmartCom connection.

## Why?

The original exits the whole process on the first panel disconnect, MQTT close
or unhandled rejection, and leans on the add-on watchdog to restart it — hence
the *"Texecom2mqtt not running, started."* notifications. nTex2mqtt keeps the
process alive instead:

-   The panel session **reconnects with exponential backoff** (1 s → 60 s).
-   **Corrupt frames are logged and skipped**, not fatal — the stream
    re-synchronises.
-   Reconnects **back off instead of looping every ~3 s**, giving the panel's
    single-connection ComIP time to release the previous session (the root
    cause of the serial-number restart storms).
-   **MQTT self-heals** independently, publishes a retained `offline` will and
    re-syncs state on every (re)connect.
-   Every event handler is isolated; one bad panel message can't kill the app.

Everything else — discovery payload shapes, defaults, config schema — is
**identical to texecom2mqtt 1.2.3**. From v1.0.2 nTex2mqtt presents itself as
`ntex2mqtt` rather than masquerading under the old name: the default topic
prefix and MQTT client id are `ntex2mqtt`, and discovery unique ids become
`ntex2mqtt.zone.*` / `ntex2mqtt.area.*`. Entity ids still survive the switch,
because the discovery device (panel serial) and entity names are unchanged —
but remove the old texecom2mqtt entities first (see below). See
`CHANGELOG.md` for the full list.

## Install

Two ways to get nTex2mqtt onto your Home Assistant:

1.  **Add-on store repository** (recommended): Settings → Apps → Add-on store →
    ⋮ → **Repositories**, add `https://github.com/n13ldo/ntex2mqtt-hassio`, then
    install **nTex2mqtt** from it.
2.  **Local apps folder**: copy this folder into your Home Assistant's
    **`local_apps`** folder (e.g. via the Samba share), e.g.
    `local_apps/ntex2mqtt/`. The folder name doesn't matter; the add-on slug
    comes from `config.json` (`ntex2mqtt`).

Either way the supervisor builds the image on the device (a minute or two on an
HA Yellow). Then fill in the Configuration tab — the schema is identical to
texecom2mqtt's, so an existing config can be copied 1:1 — and start the app.

## Already using texecom2mqtt?

Everything in this section only applies if the original is still installed:
keep it available so you can switch back and compare, but run one app at a
time, because the panel's ComIP module only serves one client at a time.

1.  **Mirror the config**: open texecom2mqtt's Configuration tab and copy its
    options into nTex2mqtt's (the schema is identical, so it's a 1:1 copy —
    panel host, UDL password, MQTT broker details, area mappings).
2.  **Clear the old entities, then run one at a time.** Before starting
    nTex2mqtt for the first time, delete texecom2mqtt's retained topics (its
    state topics and the `homeassistant/*/texecom2mqtt/*/config` discovery
    configs) — otherwise the identical device+name pairing creates `_2`-suffixed
    duplicates instead of reusing the existing entity ids. After that, stop
    texecom2mqtt and start nTex2mqtt (or vice versa): entity ids, dashboards
    and automations carry over unchanged.

> The defaults already differ (`ntex2mqtt` vs `texecom2mqtt` for client id and
> prefix), so the two apps won't kick each other off the broker — the ComIP
> single-connection limit is the only reason to run one at a time.

The **watchdog** is no longer needed for nTex2mqtt (it reconnects on its own),
but leaving it enabled is harmless.

## Standalone Docker

```bash
docker build -t ntex2mqtt .
docker run -d -v $PWD/config.yml:/app/config.yml --name ntex2mqtt ntex2mqtt
```

See `config.example.yml` for the full option set (same schema as
texecom2mqtt's; prefix and client id default to `ntex2mqtt`).

## Configuration

Same schema and defaults as texecom2mqtt 1.2.3, except the topic prefix and
client id default to `ntex2mqtt`. Key points:

| Option | Default | Description |
|---|---|---|
| `texecom.host` | *(required)* | Panel IP address or hostname |
| `texecom.udl_password` | `1234` | UDL password (not the arm/disarm code) |
| `texecom.port` | `10001` | Panel TCP port |
| `mqtt.host` | `localhost` (`core-mosquitto` in the add-on) | Broker host |
| `mqtt.prefix` | `ntex2mqtt` | Topic prefix |
| `mqtt.client_id` | `ntex2mqtt` | MQTT client id |
| `homeassistant.discovery` | `false` (`true` in the add-on) | HA discovery |
| `log` | `info` | `trace`/`debug`/`panel`/`info`/`warning`/`error` |
| `cache` | `false` | Cache zone/area data between restarts |
| `areas` / `zones` | `[]` | Rename entities, map arm types, set device classes |

## MQTT topics

Under the `ntex2mqtt` prefix (v1.0.2+): `ntex2mqtt/status`, `.../config`,
`.../power`, `.../area/<slug>` (+ `/command`), `.../zone/<slug>`, `.../log`,
`.../text`, `.../datetime`. Payload shapes are identical to texecom2mqtt's.

## Development & tests

```bash
pip install -r requirements.txt
python tests/test_protocol.py      # protocol unit tests
python tests/test_integration.py   # end-to-end tests vs a simulated panel
python tests/smoke_test.py         # boots the real entry point
```

The suite includes a simulated panel (`tests/fake_panel.py`) that speaks the
recovered protocol, so the whole connect → login → state-load → command cycle
is verified without hardware.