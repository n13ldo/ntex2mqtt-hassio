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

Everything else — topics, discovery payloads, unique ids, defaults, config
schema — is **identical to texecom2mqtt 1.2.3**, so entities, dashboards and
automations carry over unchanged. See `CHANGELOG.md` for the full list.

## Install alongside texecom2mqtt

nTex2mqtt is designed to sit next to the original so you can switch between
them and compare:

1.  Copy this folder into your Home Assistant's **`local_apps`** folder (e.g.
    via the Samba share), the same way texecom2mqtt was added — e.g.
    `local_apps/ntex2mqtt/`. The folder name doesn't matter; the add-on slug
    comes from `config.json` (`ntex2mqtt`).
2.  Go to **Settings → Apps → Add-on store**. Under **Local apps** you'll see
    **nTex2mqtt**. Click **Install** (the supervisor builds the image on the
    device — a minute or two on an HA Yellow).
3.  **Mirror the config**: open texecom2mqtt's Configuration tab and copy its
    options into nTex2mqtt's (the schema is identical, so it's a 1:1 copy —
    panel host, UDL password, MQTT broker details, area mappings).
4.  **Run one at a time.** The panel's ComIP module only serves one client at
    a time, so stop texecom2mqtt and start nTex2mqtt (or vice versa). Because
    both use the same topic prefix and discovery unique ids, the entities and
    dashboard stay exactly the same when you switch.

> If you ever want both running simultaneously, give nTex2mqtt a different
> `mqtt.client_id` (and ideally `mqtt.prefix`) in its own config — otherwise
> the two clients share an id and kick each other off the broker.

The **watchdog** is no longer needed for nTex2mqtt (it reconnects on its own),
but leaving it enabled is harmless.

## Standalone Docker

```bash
docker build -t ntex2mqtt .
docker run -d -v $PWD/config.yml:/app/config.yml --name ntex2mqtt ntex2mqtt
```

See `config.example.yml` for the full option set (identical to texecom2mqtt's).

## Configuration

Identical schema and defaults to texecom2mqtt 1.2.3 — see its README for the
full option reference. Key points:

| Option | Default | Description |
|---|---|---|
| `texecom.host` | *(required)* | Panel IP address or hostname |
| `texecom.udl_password` | `1234` | UDL password (not the arm/disarm code) |
| `texecom.port` | `10001` | Panel TCP port |
| `mqtt.host` | `localhost` (`core-mosquitto` in the add-on) | Broker host |
| `mqtt.prefix` | `texecom2mqtt` | Topic prefix |
| `mqtt.client_id` | `texecom2mqtt` | MQTT client id |
| `homeassistant.discovery` | `false` (`true` in the add-on) | HA discovery |
| `log` | `info` | `trace`/`debug`/`panel`/`info`/`warning`/`error` |
| `cache` | `false` | Cache zone/area data between restarts |
| `areas` / `zones` | `[]` | Rename entities, map arm types, set device classes |

## MQTT topics

Identical to texecom2mqtt: `texecom2mqtt/status`, `.../config`, `.../power`,
`.../area/<slug>` (+ `/command`), `.../zone/<slug>`, `.../log`, `.../text`,
`.../datetime`.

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