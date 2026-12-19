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

## Architecture

```
 EV charging          OCPP-J / WebSocket           monitor_server.py
 station(s)   ───────────────────────────▶   ingest + anomaly detection
 (simulator)     BootNotification, Heartbeat,          │
                 Authorize, StartTransaction,           ▼
                 MeterValues, StopTransaction,   live HTTP dashboard
                 StatusNotification              (poll-based, in-browser)
```

`monitor_server.py` plays the role of the Central System / cloud platform
endpoint: charge points connect to it over WebSocket, exactly as they would
connect to a real cloud backend. Every message is parsed, per-station state is
tracked in memory, and a set of rules flags suspicious patterns in real time.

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

## Files

| File | Purpose |
|---|---|
| `ws_common.py` | Minimal WebSocket protocol (handshake + text frames), stdlib only. |
| `monitor_server.py` | OCPP WebSocket ingestion, anomaly detection, HTTP dashboard. |
| `simulator.py` | Simulated charging stations generating realistic (and anomalous) OCPP traffic. |

## Requirements

Python 3.8+. Standard library only.

## Notes on real-world integration

Real charging-station hardware and cloud platforms speak OCPP the same way
(WebSocket, JSON arrays per the OCPP-J profile), so `monitor_server.py` can in
principle sit as a passive tap or a proxy between real charge points and a
real Central System with no protocol changes. What would need attention before
connecting to anything real: authentication (OCPP supports Basic Auth / TLS
client certs, not implemented here), the two OCPP versions in the wild
(1.6-J vs 2.0.1 have different message shapes), and tuning the detection
thresholds against real fleet behaviour rather than simulated defaults.
