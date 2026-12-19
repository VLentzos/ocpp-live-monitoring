# OCPP Live Monitoring Pipeline

> **⚠️ Demo / simulation only — not connected to any real system.**
> Everything in this repository runs against **synthetic data** produced by
> the included simulator (`simulator.py`). No real charging stations, no
> real company infrastructure, and no real credentials, tokens, or customer
> data are included or required anywhere in this repo. Clone it, run the
> quickstart below, and you'll see it working end-to-end on made-up traffic
> in under a minute.

A live monitoring pipeline that sits **between charging-station hardware and
the cloud platform**, ingesting real-time OCPP messages and meter values
(incoming and outgoing) and flagging anomalies as they happen — plus a
simulator that generates realistic OCPP traffic to exercise it.

Standard library only — no third-party dependencies (a minimal WebSocket
implementation is included, since OCPP-J runs over WebSocket and pulling in a
package for that alone seemed unnecessary for a demo pipeline).

> Uses synthetic/simulated charging stations. Connecting to real charging
> hardware or a real cloud platform is a later, separate step.

---

## Executive Summary

The top of the Live tab shows four business-facing numbers instead of raw
logs - meant to be read in a meeting, not analysed:

- **Fleet Health** - a single 0-100 score (100 = clean, right now). Each
  critical anomaly **from the last hour** costs 6 points, each warning costs
  2 - simple and explainable on purpose. It recovers naturally as old
  anomalies age out of that hour-long window, rather than accumulating
  forever - this is meant to reflect current state, not a permanent scar
  from anything that ever happened.
- **Financial Impact Flagged** - an estimated EUR value for every
  energy-related anomaly caught (a meter spike/regression, an implausible
  OCPI session, a mismatched CDR), using a configurable price
  (`--price-per-kwh`, default €0.35). This turns "we caught a meter
  regression" into "we flagged approximately €X in potential billing
  fraud/error" - the number a CEO actually wants.
- **Energy Monitored** - total kWh and sessions processed, fleet-wide.
- **Active Now** - stations (and, in roaming mode, partners) currently online.

All four are computed live from the same detection rules already described
below - nothing new is tracked, this is just a business-readable view of it.

## Architecture

Chosen at startup via `--mode` - three ways to run this monitor:

| `--mode` | What it monitors | Ingestion open |
|---|---|---|
| `cpo` (default) | An entire CPO's fleet over OCPP | Direct OCPP (WebSocket) + Log Forwarding (`/api/ingest`), any `cp_id` |
| `roaming` | A roaming relationship over OCPI | `POST /api/ocpi/ingest` only - OCPP is fully closed |
| `single` | Exactly one charger | Same as `cpo`, but every event is checked against `--single-cp-id`; anything else is rejected and logged as `unexpected_device` |

`roaming` mode really does close the OCPP door, not just leave it unused - a
raw socket connection attempt to the WS port gets refused, confirmed by
testing. All three modes share the same dashboard, webhook, and Statistics
tab; use the Scope filter (top of the Live tab) to narrow the view to one
station or partner id, or leave it empty for the full stream.

**Switching mode without a restart.** `--mode` also has a live counterpart:
`POST /api/mode` (or clicking the mode badge in the header) switches between
`cpo`/`roaming`/`single` while the process keeps running. This genuinely
opens and closes the WebSocket port to match - not just a label change -
confirmed by testing an actual socket connection attempt immediately after
switching. Requires the configured auth token, and every switch is logged as
a `mode_changed` anomaly for an audit trail, since it's a security-relevant
action. Note that `--disable-websocket`/`--disable-api-ingest` are
startup-only overrides; a live mode switch resets to that mode's default
doors rather than preserving them.

```bash
curl -X POST http://localhost:8090/api/mode \
  -H "Authorization: Bearer <token>" -d '{"mode": "roaming"}'
curl -X POST http://localhost:8090/api/mode \
  -H "Authorization: Bearer <token>" -d '{"mode": "single", "single_cp_id": "CP-001"}'
```

Relatedly, `POST /api/single-cp-id` (or the "Change target charger" button,
shown only in `--mode single`) retargets which one charger is accepted
without switching mode or touching any sockets - useful when you want to
keep monitoring one device at a time but point it at a different one.

Two independent ways in, one detection engine:

```
 [Direct OCPP]                                          monitor_server.py
 EV charging station(s)   OCPP-J / WebSocket    ─────▶  ingest + validation
 (real hardware, or the                                 + anomaly detection
  simulator)                                                    │
                                                                 ▼
 [Log Forwarding]                                       live HTTP dashboard
 External platform         POST /api/ingest     ─────▶  (poll-based, browser)
 (e.g. an existing OCPP    (JSON, HTTP)                          │
  backend forwarding its                                        ▼
  own captured traffic,                                  webhook / API
  or a log shipper)                                    (forward detections
                                                          onward, e.g. into
                                                          Parity Platform)
```

**Direct OCPP** — `monitor_server.py` plays the role of the Central System /
cloud platform endpoint: charge points connect to it over WebSocket, exactly
as they would connect to a real cloud backend. This is what the simulator
uses.

**Log Forwarding** — `POST /api/ingest` accepts the same OCPP events as plain
JSON over HTTP instead, for cases where the source isn't a WebSocket-speaking
charge point at all: an existing platform (e.g. Parity's own EV Loader
backend) forwarding its already-captured OCPP traffic here, or a script
tailing logs and relaying them. See "Integrating this into a larger
platform" below for the exact request shape.

Both paths converge on the exact same validation, station-state tracking, and
detection rules - a station's `source` field (`websocket` or `api`, shown as
a badge on its dashboard card) records which door it came in through, purely
for visibility; nothing about the detection logic differs between them.

**Closing whichever door you don't need.** Both paths are open by default,
but each can be switched off entirely - not just left unused - to reduce
attack surface: `--disable-api-ingest` if every source is a real
WebSocket-speaking charge point, or `--disable-websocket` if every source
forwards via `/api/ingest` instead. When disabled, that port genuinely isn't
listening (confirmed with a raw connection attempt: `Connection refused`,
not just an application-level reject) - and the server refuses to start if
you disable both, since at least one ingestion path has to be open.

---

## Quickstart

The server requires an explicit authentication choice before it will start —
this is a deliberate secure-by-default design, not an oversight.

```bash
# 1) Start the monitor (OCPP endpoint + dashboard), with a shared auth token
python3 monitor_server.py --ws-port 9000 --http-port 8090 --auth-token <a-secret-you-pick>
# charge points connect to ws://<host>:9000/ocpp/<CP_ID>
# dashboard: http://<host>:8090/

# 2) In another terminal, start the simulator with the same token
python3 simulator.py --host localhost --port 9000 --stations 8 \
    --misbehave-fraction 0.3 --auth-token <the-same-secret>
```

For a quick local-only demo with no credentials, pass `--no-auth` on the
server instead (do not use this once anything real is connected).

---

## Integrating this into a larger platform

This is written so a developer can plug it into an existing backend (e.g.
Parity Platform / EV Loader) without modifying the detection engine itself:

**Feeding data in without a WebSocket OCPP connection.** `POST /api/ingest`
accepts OCPP events as plain JSON over HTTP, running through the exact same
validation and detection rules as a live WebSocket connection - it's an
alternative front door, not a separate pipeline. Useful when the source isn't
a WebSocket-speaking charge point at all - a log shipper, a script tailing an
existing backend's logs and forwarding them here, or a tunnel (ngrok, same
pattern used for the MISP feed elsewhere in this project) exposing this
endpoint so an external system can reach it during a demo/pilot.

```bash
curl -X POST http://<host>:8090/api/ingest \
  -H "Authorization: Bearer <token>" -H "Content-Type: application/json" \
  -d '{"cp_id": "CP-001", "events": [
        {"action": "Authorize", "payload": {"idTag": "TAG-1"}},
        {"action": "StartTransaction", "payload": {"connectorId": 1, "idTag": "TAG-1", "meterStart": 0}},
        {"action": "MeterValues", "payload": {"connectorId": 1, "transactionId": 1,
          "meterValue": [{"sampledValue": [{"value": "1200", "unit": "Wh"}]}]}}
      ]}'
```

A single event also works without the `events` wrapper: `{"cp_id": "CP-001",
"action": "Heartbeat", "payload": {}}`. Auth uses the same tokens as the
WebSocket side (`--auth-token` / `--auth-file`) via `Authorization: Bearer
<token>` - a station (or whatever is forwarding on its behalf) authenticates
as the `cp_id` it claims to be, same as over WebSocket. Every event is
still run through `validate_message()`, rate limiting, and the full anomaly
detection - this is a different door into the same house, not a shortcut
around any of it. Rate limiting for this endpoint uses a separate, much
higher threshold than WebSocket connection attempts (600 requests/minute per
IP vs 20 connections/minute) - a WS connection is one persistent session per
station, but one forwarding platform legitimately relays many stations'
individual events from a single source IP.

**Testing an entire fleet through Log Forwarding.** `simulator.py --transport
api --api-url http://<host>:8090` runs the same multi-station simulation as
the default WebSocket mode - same misbehaviour patterns, same fleet size -
but sends every event through `POST /api/ingest` instead of a live WebSocket
connection, so you can demo or test "everything arrives via Log Forwarding"
end to end without connecting anything over WebSocket at all:

```bash
python3 monitor_server.py --http-port 8090 --auth-token <secret> --disable-websocket
python3 simulator.py --transport api --api-url http://localhost:8090 \
    --stations 8 --misbehave-fraction 0.3 --auth-token <secret>
```

**Real-time forwarding (the main integration point).** Pass `--webhook-url
<url>` (or set `OCPP_WEBHOOK_URL`) and every anomaly is POSTed there as JSON
the moment it's detected:
```json
{"ts": "2026-08-12T00:17:36Z", "cp_id": "CP-003", "type": "unauthorized_start",
 "severity": "critical", "message": "StartTransaction with idTag 'TAG-4517' "
 "not preceded by a matching Authorize", "details": {"txn_id": 1003}}
```
Point this at an internal endpoint that files it into whatever incident/alert
system Parity already uses, rather than having another service poll us.

**Pull-based alternative.** `GET /api/status` returns the full current
snapshot (`charge_points` + `anomalies`) as JSON at any time - useful for a
dashboard embed or a periodic sync instead of a live webhook.

**Secrets via environment variables.** `OCPP_AUTH_TOKEN`, `OCPP_AUTH_FILE`,
and `OCPP_WEBHOOK_URL` are all read from the environment if the matching
`--flag` isn't passed, so secrets don't need to appear on the command line
(which is otherwise visible via `ps`/`docker inspect`) - the recommended way
to run this in production or in a container.

**Container-ready.** A minimal `Dockerfile` is included; `docker stop` (SIGTERM)
is handled for a clean shutdown instead of a forced kill.
```bash
docker build -t ocpp-monitor .
docker run -e OCPP_AUTH_TOKEN=<secret> -p 9000:9000 -p 8090:8090 ocpp-monitor
```

**cp_id is the integration key.** Every anomaly and station record is keyed
by `cp_id` (the charge point identity from the OCPP URL / auth username) -
correlate that against Parity's own station registry to attach an anomaly to
a real customer/site/contract.

---

## Security

Four things are implemented so this can move toward real deployment rather
than staying a demo:

**Authentication.** The server requires `--auth-token <secret>` (one shared
secret for every station) or `--auth-file credentials.json` (a per-station
mapping, `{"CP-001": "token1", ...}`) before it will start; `--no-auth` is
available but must be passed explicitly, and is only meant for a local demo.
A station authenticates via HTTP Basic Auth during the WebSocket handshake,
using its charge point ID as the username — a station can only authenticate
as itself. Failed handshakes are rejected with `401` **and** logged as an
`auth_failed` critical anomaly, so attempted unauthorised connections show up
in the same feed as everything else.

**Rate limiting.** Each source IP is capped at 20 connection attempts per
minute; exceeding that (or repeated authentication failures - 5 in a minute)
triggers a 5-minute block, logged as a `rate_limited` anomaly. This was
tested against an actual connection flood (25 rapid attempts): exactly 20
succeeded, 5 were blocked, as designed.

**Input validation.** Every incoming OCPP message is checked — action must be
one of the known/supported actions, required fields must be present, strings
are length-capped, and numeric fields (meter/energy values) must fall within
a sane range — before it touches any station state. Anything malformed is
rejected with a proper OCPP `CALLERROR` response and logged as a
`protocol_violation` warning, instead of being trusted or crashing the
handler. This was adversarially tested, not just designed: a deliberately
malformed message (deeply nested JSON, intended to crash the parser) was
caught and now degrades gracefully into a logged `protocol_violation` instead
of an unhandled error. A hard cap on WebSocket frame size (1 MB) also guards
against a client claiming an absurd payload length.

**TLS (wss://).** Pass `--tls --cert <cert.pem> --key <key.pem>` to serve the
OCPP endpoint over TLS instead of plaintext. For local testing, generate a
self-signed pair with the built-in helper:

```bash
python3 monitor_server.py --gen-cert         # writes cert.pem + key.pem
python3 monitor_server.py --tls --cert cert.pem --key key.pem --auth-token <secret>
python3 simulator.py --host localhost --port 9000 --tls --insecure-skip-verify \
    --auth-token <secret>   # --insecure-skip-verify is for self-signed certs only
```

For a real deployment, use a certificate from a real CA (or your internal
PKI) and drop `--insecure-skip-verify` on the client side so the certificate
is actually verified. This was tested against a plaintext client hitting a
TLS-only server - the connection is refused and the server keeps running
normally for legitimate clients.

**What this has NOT had, and should before real hardware/billing depend on
it:** an independent security review by someone other than whoever wrote it,
and validation against the full OCPP 1.6 / 2.0.1 message schemas rather than
the pragmatic subset checked here. The testing above is real (each control
was adversarially exercised, not just implemented), but it's still one
person's testing of their own code.

Open the dashboard in a browser: a grid of charge points (status, current
transaction/energy) and a live anomaly feed, both refreshing automatically.

---

## What the simulator sends

Each simulated station follows a realistic session lifecycle: `BootNotification`
→ `StatusNotification(Available)` → periodic `Heartbeat` → `Authorize` →
`StartTransaction` → repeated `MeterValues` while "charging" (energy
increasing) → `StopTransaction` → `StatusNotification(Available)` → repeat.

`--misbehave-fraction` controls what fraction of stations exhibit an
anomalous pattern instead (mirrors how `generate_logs.py` plants attack
episodes for the MISP pipeline), so the detection rules have something real to
catch:

| Pattern | What it does |
|---|---|
| `unauthorized_start` | Sends `StartTransaction` without a preceding `Authorize`. |
| `meter_spike` | One `MeterValues` reading jumps implausibly (~40x a normal step). |
| `meter_regression` | A `MeterValues` reading goes backwards. |
| `frozen_meter` | Energy stops advancing for several samples while "charging". |
| `rapid_cycle` | Starts a new transaction almost immediately after stopping one. |
| `recurring_fault` | Repeated `StatusNotification(Faulted, GroundFailure)`. |
| `frequent_reboot` | Sends several `BootNotification`s in quick succession. |

---

## Roaming / OCPI mode

`--mode roaming` monitors a roaming relationship instead of a fleet: OCPI
(Open Charge Point Interface) is the protocol used between a CPO and a
roaming partner (an eMSP or a hub), and unlike OCPP it's plain REST - there's
no persistent connection, every event is one `POST /api/ocpi/ingest` call,
scoped by `partner_id` rather than `cp_id`.

```bash
python3 monitor_server.py --http-port 8090 --auth-token <secret> --mode roaming

curl -X POST http://localhost:8090/api/ocpi/ingest \
  -H "Authorization: Bearer <secret>" -H "Content-Type: application/json" \
  -d '{"partner_id": "EMSP-ACME", "events": [
        {"module": "session", "data": {"id": "S1", "kwh": 14.2, "auth_id": "TOKEN-1"}},
        {"module": "cdr", "data": {"id": "C1", "total_energy": 14.2,
          "total_cost": {"incl_vat": 6.30}}}
      ]}'
```

Detection rules, mirroring the OCPP set but for roaming-specific risks:

- **ocpi_session_energy_spike** (critical) - a session reports more than 300
  kWh, implausible for one charging session.
- **ocpi_cdr_mismatch** (warning) - a CDR's cost implies a price per kWh
  outside a sane range (€0.05-€2.00) - possible billing tamper or a
  misconfigured tariff.
- **ocpi_rapid_sessions** (warning) - the same partner + auth token starts a
  new session within 8s of the previous one - possible token replay/abuse
  across the roaming link.

Auth, rate limiting, and input validation work the same way as the OCPP side
- a partner authenticates as itself via `Authorization: Bearer <token>`, and
a wrong/missing token is rejected and logged as `auth_failed`.



Alongside the live view, the dashboard has a **Statistics** tab that
aggregates energy delivered (and session/anomaly counts) over a chosen time
interval, and compares each period to a **seasonal baseline** — the
historically expected value for that same recurring calendar position — so
you can see whether a period is actually unusual, not just "different from
yesterday."

**Interval options:** `1min`, `5min`, `10min`, `hourly`, `daily`, `weekly`,
`yearly` — pick any of them via `GET /api/stats?interval=<one of these>`, or
the buttons in the dashboard's Statistics tab.

**What "correcting for seasonality" means here, per interval:**

| Interval | Seasonal baseline is the average for... |
|---|---|
| `1min` / `5min` / `10min` / `hourly` | ...this same time-of-day slot, across all history (captures the daily charging curve - e.g. morning/evening peaks). |
| `daily` | ...this same day-of-week, across all history (captures the weekly pattern - e.g. weekdays busier than weekends). |
| `weekly` | ...this same week-of-year, across all history (captures annual cycles - meaningful once multiple years of history exist). |
| `yearly` (shown as monthly buckets) | ...this same calendar month, across all history (same idea, at the coarsest grain). |

Each bucket in the API response includes both the raw value and the
baseline, so "correcting for seasonality" is just `energy_wh -
seasonal_baseline_wh` (also precomputed as `deviation_pct`) - a period 40%
above its seasonal baseline is flagged very differently from one that's
merely 40% above the previous period, which could just be normal daily
rhythm.

**Where the data comes from.** Every completed charging session
(`StopTransaction`) is recorded with its delivered energy and timestamp -
that's the same mechanism whether it's a real session or a simulated one, so
no separate "statistics feed" exists to keep in sync with reality.

**Backfill for an immediate demo.** Live sessions in a short demo obviously
can't show weekly or yearly patterns on their own. `--backfill-days N`
(default 60) generates N days of synthetic historical sessions with a
realistic built-in daily peak (morning/evening) and weekly pattern (weekday >
weekend) at startup, purely so the Statistics tab has real patterns to
display and correct for immediately. Set `--backfill-days 0` to disable it,
or raise it (e.g. `--backfill-days 800`) to also populate meaningful
week-of-year / month-of-year baselines for the `weekly`/`yearly` views - with
the default 60 days, those two views will show real numbers but a thin (often
single-sample) seasonal baseline, since they need a longer span to have
repeats of the same calendar position.

**Automatic alerts on unexpected deviations.** A background check runs every
5 minutes and looks at the most recently *completed* hour and day (never the
current, still-forming one - that always looks artificially low simply
because it isn't over yet). If a completed period is more than 50% off its
seasonal baseline (with at least 3 sessions, to avoid alerting on near-empty
noise), it's logged as a `seasonal_deviation` anomaly - `warning` at 50%+,
`critical` at 100%+ - straight into the same anomaly feed and webhook as
every other detection rule, so an unusual hour or day shows up automatically
without anyone needing to watch the Statistics tab. Each period only ever
alerts once. Tested with a controlled spike (5x the seasonal baseline): a
critical alert fired immediately, and a repeat check correctly did not
duplicate it.

---

## Detection rules (`monitor_server.py`)

- **unauthorized_start** (critical) — `StartTransaction` not preceded by a
  matching `Authorize` within the last 60s.
- **meter_spike** (critical) — energy increase in one `MeterValues` interval
  exceeds a realistic-charging-rate threshold.
- **meter_regression** (critical) — energy reading decreases (tamper/reset).
- **frozen_meter** (warning) — energy reading unchanged across several samples
  while a transaction is active.
- **meter_mismatch** (warning) — `StopTransaction`'s reported total disagrees
  with what `MeterValues` tracked during the session.
- **rapid_cycle** (warning) — a new transaction starts within seconds of the
  previous one stopping.
- **recurring_fault** (warning) — 3+ fault status notifications within 10
  minutes.
- **frequent_reboot** (warning) — 3+ `BootNotification`s within 5 minutes.
- **missing_heartbeat** (warning) — no message received from a station for
  over 60s (checked by a background sweep, so silent/dead connections are
  caught even with no new incoming traffic).

Detection is behavioural — based on message sequences and value changes over
time — not on any single message in isolation.

---

## Integrations registry, Alerts → Events workflow, and NIS2 drafts

The dashboard opens on a **company picker**: one card per registered
integration (plus an "All" full-fleet card), each scoping the dashboard to
that partner's charge points/partners when you enter it. There is no
separate "Integrations" tab inside the dashboard anymore — a dashed **"+"
card** on the picker itself opens an "Add integration" modal (partner name,
category `cpo` / `emsp` / `single_charger`, endpoint URL, an optional
**charge point / partner ID match** field, an auth token, and the admin
token that authorizes the change). The submitted auth token is **not** kept
in plaintext past the request that registered it; only its last 4
characters are stored, so operators can recognise which credential is on
file. Registering one is bookkeeping and an audit trail for "what talks to
this monitor", not a new network door by itself — those are still
controlled by `--mode` / `--disable-*` at startup. Same thing from the API:

```
curl -X POST http://<host>:8090/api/integrations \
  -H "Authorization: Bearer <admin-token>" -H "Content-Type: application/json" \
  -d '{"name":"chris_evloader","category":"cpo",
       "endpoint_url":"https://evloader.example/api","auth_token":"...",
       "cp_match":"evloader-cp-"}'
```

**Attributing charge points/alerts to the right card**: a real charge-point
or partner id is usually a short token (`Magenta-CP-01`), not a company's
full display name (`Magenta Austria`), so scoping the dashboard to a
company can't just look for the company name inside the id. Each
integration therefore carries a derived `cp_patterns` list — its own name,
the first word of that name, plus anything typed into `cp_match`
(comma-separated) when it was registered — and the dashboard matches a
charge point / partner / alert to a company if any of that company's
patterns appears in its id (or, for system/audit-trail entries, in the
message text). Fill in `cp_match` with your real id prefix/token when
registering an integration whose ids don't start with (part of) the
company name, so its picker card, Live tab, Alerts, Events and the network
map all attribute correctly once you scope into it.

Two tabs inside the dashboard build on top of the detection engine above:

- **Alerts** — every detected anomaly starts here, awaiting triage. Each row
  has two actions: **Insignificant** (dismissed, no further action) or
  **Escalate to Event**. Endpoints: `POST /api/alerts/<id>/insignificant`,
  `POST /api/alerts/<id>/escalate` (both admin-token protected, both
  idempotent — escalating or dismissing an already-triaged alert returns
  `409`, not a duplicate).
- **Events** — created by escalating an alert. Each event carries a status —
  `active` / `solved` / `false_alarm` — settable via
  `POST /api/events/<id>/status`, and a **Create NIS2 document** button that
  drafts an EU NIS2-style incident notification (entity, affected asset,
  classification, description, and the Art. 23 24h/72h reporting-timeline
  reminder) via `POST /api/events/<id>/nis2`. The draft is a starting point
  for the security team to complete and review — not a submission-ready
  filing.

All of the above ship in `/api/status` too (`integrations`, `events`, and
`triage` on each anomaly), so the dashboard's usual 1.5s poll keeps every tab
live without extra requests. All three collections (integrations, alerts,
events, including generated NIS2 drafts) are mirrored to a small SQLite file
and reloaded on startup — see **Persistence** below.

### Raw log filters

The raw stream (Live tab → "Show raw stream") has its own filter row:

- **Event type** — a dropdown populated from the distinct message kinds
  actually seen (`StartTransaction`, `MeterValues`, `ocpi_cdr`, …).
- **Device / partner id** — free-text, matched the same way the picker's
  company selection scopes charge point/partner ids (there is no separate
  Scope box anymore — entering a company card from the picker sets the
  scope for the whole dashboard).

Both filters apply client-side against the already-polled `/api/status`
snapshot, so they update instantly with no extra request.

### Persistence

`INTEGRATIONS`, `ALERT_STATE`, and `EVENTS` (including any generated NIS2
document) are mirrored to a SQLite file as they change and reloaded at
startup, so a restart, crash, or `docker restart`/redeploy no longer loses
a customer-facing demo's state. Controlled by two flags:

- `--db <path>` — where to keep it (default `ocpp_monitor.db` in the
  working directory).
- `--no-persist` — disable persistence entirely (in-memory only, lost on
  restart) — for a quick, throwaway local test.

### Deploying this publicly (customer demo / production)

See [`deploy/DEPLOY.md`](deploy/DEPLOY.md) for the full runbook: systemd
service (auto-restart), nginx + Let's Encrypt (real HTTPS), and a checklist
of what to do before pointing a real domain at it. Short version: never run
with `--no-auth` and never bind the HTTP dashboard directly to the public
internet — put it behind a reverse proxy on 127.0.0.1 like the runbook
does.

---

## Files

| File | Purpose |
|---|---|
| `ws_common.py` | Minimal WebSocket protocol (handshake + text frames), stdlib only. |
| `monitor_server.py` | OCPP WebSocket ingestion, anomaly detection, HTTP dashboard. |
| `simulator.py` | Simulated charging stations generating realistic (and anomalous) OCPP traffic. |
| `static/stage3d.js` | 3D fleet view (three.js, low-poly chargers and cars) used by the dashboard. Falls back to the 2D view if WebGL is unavailable. |
| `static/three.module.min.js` | three.js r170 (MIT), served locally - the dashboard needs no internet access. |
| `static/fonts/` | Poppins (SIL OFL), self-hosted. |

## Requirements

Python 3.8+. Standard library only on the server side; the dashboard's 3D view uses the bundled three.js in `static/` (no CDN, no install step).

## Notes on real-world integration

Real charging-station hardware and cloud platforms speak OCPP the same way
(WebSocket, JSON arrays per the OCPP-J profile), so `monitor_server.py` can in
principle sit as a passive tap or a proxy between real charge points and a
real Central System with no protocol changes. What would need attention before
connecting to anything real: authentication (OCPP supports Basic Auth / TLS
client certs, not implemented here), the two OCPP versions in the wild
(1.6-J vs 2.0.1 have different message shapes), and tuning the detection
thresholds against real fleet behaviour rather than simulated defaults.
