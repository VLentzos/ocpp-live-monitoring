#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
monitor_server.py  -  Live OCPP monitoring pipeline.

Sits where a Central System would sit, between charging-station hardware and
the cloud platform: charge points connect over WebSocket (OCPP-J, as in
OCPP 1.6), send BootNotification / Heartbeat / Authorize / StartTransaction /
MeterValues / StopTransaction / StatusNotification, and this server ingests
every message in real time, tracks per-station state, and flags anomalies.

Two servers run in this one process:
  - an OCPP WebSocket server (charge points connect here)
  - a small HTTP dashboard (poll-based; open it in a browser)

Standard library only - no third-party dependencies.

Usage:
    python3 monitor_server.py --ws-port 9000 --http-port 8090
    # charge points connect to ws://<host>:9000/ocpp/<CP_ID>
    # dashboard: http://<host>:8090/
"""
import argparse, hmac, json, math, os, re, secrets, signal, socketserver, sqlite3, subprocess, sys, threading, time
import urllib.error, urllib.parse, urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import ws_common as ws

# --------------------------------------------------------------------------
# Session-energy history, for the Statistics tab. Separate from STATIONS /
# ANOMALIES since it only needs one number per completed charging session
# (delivered energy) plus its timestamp.
# --------------------------------------------------------------------------
HISTORY = []            # list of (epoch_seconds, energy_wh)
HISTORY_LOCK = threading.Lock()
MAX_HISTORY_POINTS = 300_000

# --------------------------------------------------------------------------
# Executive summary: translates technical findings into business terms - an
# estimated financial impact (potential billing fraud/error caught) and a
# single Fleet Health Score, for a CEO-level view rather than a log feed.
# --------------------------------------------------------------------------
PRICE_PER_KWH = 0.35   # EUR/kWh used only to estimate impact of flagged
                       # energy discrepancies - set via --price-per-kwh
FINANCIAL_IMPACT_EUR = 0.0
ENERGY_FLAGGED_WH = 0.0
_exec_lock = threading.Lock()

# --------------------------------------------------------------------------
# Raw event stream: every accepted OCPP/OCPI message, not just the ones that
# turn into anomalies. The anomaly feed alone can't answer "what has this
# device actually been saying?" - a normal Heartbeat or MeterValues leaves no
# trace anywhere else. Most useful in --mode single, where there's exactly
# one device to watch closely, but available in every mode.
# --------------------------------------------------------------------------
RAW_EVENTS = []
RAW_LOCK = threading.Lock()
MAX_RAW_EVENTS = 500


def record_raw_event(source, entity_id, kind, summary):
    entry = {"ts": now_iso(), "source": source, "id": entity_id,
             "kind": kind, "summary": summary}
    with RAW_LOCK:
        RAW_EVENTS.append(entry)
        if len(RAW_EVENTS) > MAX_RAW_EVENTS:
            del RAW_EVENTS[: len(RAW_EVENTS) - MAX_RAW_EVENTS]


# --------------------------------------------------------------------------
# Integrations registry: named upstream/downstream integrations (a CPO
# backend, an eMSP/roaming partner, a single-charger feed) that an admin
# registers from the dashboard - partner name, category, endpoint URL, auth
# token. This is a directory of what this monitor talks to / is talked to
# by; it is bookkeeping and an audit trail, not itself a new network door
# (those stay controlled by --mode / --disable-* at startup). The auth
# token is never stored in plaintext past the request that submitted it -
# only its last 4 characters are kept, for operators to recognize which
# credential is on file without this registry becoming a second place
# secrets can leak from.
# --------------------------------------------------------------------------
INTEGRATIONS = {}          # integration_id -> record
INTEGRATIONS_LOCK = threading.Lock()
_next_integration_id = [1]
INTEGRATION_CATEGORIES = ("cpo", "emsp", "single_charger")


def _derive_cp_patterns(name, cp_match):
    """Build the list of lowercase substrings used to attribute a charge
    point / partner id (or an audit-log anomaly's message) to this
    integration. Always includes the integration's own name, plus - since
    real charge-point ids are usually short tokens rather than the full
    company name (e.g. "Magenta-CP-01" for "Magenta Austria") - the first
    alphanumeric token of the name, and any extra patterns the admin typed
    in explicitly (comma-separated) when registering the integration."""
    patterns = {name.strip().lower()}
    words = name.strip().lower().split()
    if words:
        # Trim only leading/trailing punctuation so an internal apostrophe or
        # hyphen survives (e.g. "O'Brien Energy" -> "o'brien", not "o").
        first_token = re.sub(r"^[^a-z0-9]+|[^a-z0-9]+$", "", words[0])
        if first_token:
            patterns.add(first_token)
    if cp_match:
        for tok in cp_match.split(","):
            tok = tok.strip().lower()
            if tok:
                patterns.add(tok)
    return sorted(patterns)


def _new_integration(name, category, endpoint_url, auth_token, added_by, cp_match=None):
    iid = f"int-{_next_integration_id[0]}"
    _next_integration_id[0] += 1
    return iid, {
        "id": iid, "name": name, "category": category,
        "endpoint_url": endpoint_url,
        "auth_token_last4": (auth_token[-4:] if auth_token and len(auth_token) >= 4
                              else ("set" if auth_token else None)),
        "created_at": now_iso(), "added_by": added_by,
        # Used by the dashboard to attribute charge points / partners /
        # anomalies to this integration when a company is selected on the
        # picker - see the "cp_patterns" comment on the dashboard's
        # scopePatterns() for the client-side half of this.
        "cp_patterns": _derive_cp_patterns(name, cp_match),
    }


# --------------------------------------------------------------------------
# Alerts -> Events workflow. Every anomaly is born as an "alert" awaiting
# triage (ALERT_STATE, keyed by the anomaly's id): an analyst marks it
# Insignificant (dismissed, no further action) or Escalates it to an Event.
# Events then move through a simple lifecycle - Active -> Solved / False
# alarm - and can have a NIS2 incident-notification draft generated from
# them for the compliance team to review.
# --------------------------------------------------------------------------
ALERT_STATE = {}            # anomaly id -> "open" | "insignificant" | "escalated"
EVENTS = {}                  # event_id -> record
_events_lock = threading.Lock()
_next_event_id = [1]
EVENT_STATUSES = ("active", "solved", "false_alarm")


def _new_event(alert_id, cp_id, atype, message, severity, created_by):
    eid = _next_event_id[0]
    _next_event_id[0] += 1
    return eid, {
        "id": eid, "alert_id": alert_id, "cp_id": cp_id, "type": atype,
        "message": message, "severity": severity,
        "status": "active", "created_at": now_iso(), "created_by": created_by,
        "status_changed_at": None,
        "nis2_document": None, "nis2_generated_at": None,
    }


# --------------------------------------------------------------------------
# Persistence. Everything above (INTEGRATIONS, ALERT_STATE, EVENTS) and the
# ANOMALIES feed below live in memory during normal operation for speed, but
# are mirrored to a durable key-value store so a restart (crash, `docker
# restart`, a redeploy) does not wipe out a customer's integrations, open
# alerts, and escalated events with their NIS2 drafts. Two interchangeable
# backends, picked at startup:
#   - Supabase (Postgres via its REST/PostgREST API) - shared, survives the
#     local machine disappearing entirely, reachable from anywhere. Talked
#     to with plain stdlib urllib (see _supabase_request), not the
#     supabase-py SDK, so this file stays dependency-free.
#   - local SQLite file (default/fallback) - zero setup, good enough for a
#     single-machine demo.
# Either way it's used purely as a flat key-value store (one row per
# collection, JSON-encoded) rather than a relational schema - this dataset
# is small and the simplicity means the same _db_save/_db_load calls work
# unchanged regardless of backend. Disabled entirely when --no-persist is
# passed.
# --------------------------------------------------------------------------
_db_conn = None       # sqlite3 connection, when using the SQLite backend
_db_lock = threading.Lock()
_SUPABASE = None      # {"url": ..., "key": ...} when using the Supabase backend


def _supabase_request(method, path, body=None):
    """Minimal PostgREST client over stdlib urllib - `path` starts with
    '/rest/v1/...'. Raises on a network error or a non-2xx response (with
    the response body, if any, folded into the error message so a bad
    table/schema shows up clearly instead of a bare HTTP error)."""
    req = urllib.request.Request(
        _SUPABASE["url"] + path, method=method,
        data=json.dumps(body).encode("utf-8") if body is not None else None,
        headers={
            "apikey": _SUPABASE["key"],
            "Authorization": f"Bearer {_SUPABASE['key']}",
            "Content-Type": "application/json",
            "Prefer": "resolution=merge-duplicates,return=minimal",
        })
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = resp.read()
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")
        raise RuntimeError(f"Supabase {method} {path} -> HTTP {e.code}: {detail}") from None
    return json.loads(data) if data else None


def _db_connect(path, supabase_url=None, supabase_key=None):
    global _db_conn, _SUPABASE
    if supabase_url and supabase_key:
        _SUPABASE = {"url": supabase_url.rstrip("/"), "key": supabase_key}
        # Fail fast and clearly at startup rather than silently losing every
        # write later - a misconfigured URL/key or a missing table should
        # stop the server, not look like persistence is working.
        try:
            _supabase_request("GET", "/rest/v1/kv?limit=1&select=key")
        except Exception as e:
            sys.exit(
                f"Could not reach the Supabase 'kv' table: {e}\n"
                "Create it once via the Supabase dashboard -> SQL Editor:\n"
                "  create table if not exists kv (\n"
                "    key text primary key,\n"
                "    value jsonb not null,\n"
                "    updated_at timestamptz not null default now()\n"
                "  );")
        return
    if not path:
        return
    _db_conn = sqlite3.connect(path, check_same_thread=False)
    _db_conn.execute("CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    _db_conn.commit()


def _db_save(key, value):
    if _SUPABASE is not None:
        with _db_lock:
            try:
                _supabase_request("POST", "/rest/v1/kv?on_conflict=key",
                                  body=[{"key": key, "value": value}])
            except Exception as e:
                print(f"[WARNING] Supabase write failed for '{key}': {e}")
        return
    if _db_conn is None:
        return
    with _db_lock:
        _db_conn.execute(
            "INSERT INTO kv(key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, json.dumps(value)))
        _db_conn.commit()


def _db_load(key, default):
    if _SUPABASE is not None:
        with _db_lock:
            try:
                rows = _supabase_request(
                    "GET", f"/rest/v1/kv?key=eq.{urllib.parse.quote(key, safe='')}&select=value")
            except Exception as e:
                print(f"[WARNING] Supabase read failed for '{key}': {e}")
                return default
        return rows[0]["value"] if rows else default
    if _db_conn is None:
        return default
    with _db_lock:
        row = _db_conn.execute("SELECT value FROM kv WHERE key = ?", (key,)).fetchone()
    return json.loads(row[0]) if row else default


def _save_integrations():
    _db_save("integrations", INTEGRATIONS)
    _db_save("next_integration_id", _next_integration_id[0])


def _save_anomalies():
    _db_save("anomalies", ANOMALIES)
    _db_save("next_anomaly_id", _next_anomaly_id[0])
    _db_save("alert_state", {str(k): v for k, v in ALERT_STATE.items()})


def _save_events():
    _db_save("events", {str(k): v for k, v in EVENTS.items()})
    _db_save("next_event_id", _next_event_id[0])


def load_persisted_state():
    """Called once at startup, after _db_connect(): repopulates the in-memory
    collections from the last snapshot on disk, if any."""
    INTEGRATIONS.update(_db_load("integrations", {}))
    _next_integration_id[0] = _db_load("next_integration_id", _next_integration_id[0])

    loaded_anomalies = _db_load("anomalies", None)
    if loaded_anomalies is not None:
        ANOMALIES[:] = loaded_anomalies
    _next_anomaly_id[0] = _db_load("next_anomaly_id", _next_anomaly_id[0])
    for k, v in _db_load("alert_state", {}).items():
        ALERT_STATE[int(k)] = v

    for k, v in _db_load("events", {}).items():
        EVENTS[int(k)] = v
    _next_event_id[0] = _db_load("next_event_id", _next_event_id[0])


def generate_nis2_document(ev):
    """Draft an EU NIS2-style incident notification, structured after the
    early-warning / incident-notification fields in NIS2 Art. 23. This is a
    starting point for the security/compliance team to review and complete,
    not a submission-ready filing."""
    sev_map = {"critical": "Significant incident (high severity)",
               "warning": "Incident under assessment (medium severity)"}
    classification = sev_map.get(ev["severity"], "Incident under assessment")
    return (
        "NIS2 INCIDENT NOTIFICATION - DRAFT\n"
        "====================================\n\n"
        "Entity: Parity Platform I.K.E.\n"
        "Sector: Energy (EV charging infrastructure)\n"
        f"Document generated: {now_iso()}\n\n"
        f"Event reference: #{ev['id']} (from alert #{ev['alert_id']})\n"
        f"Affected asset / charge point: {ev['cp_id']}\n"
        f"Detected: {ev['created_at']}\n"
        f"Classification: {classification}\n"
        f"Anomaly type: {ev['type']}\n\n"
        "Description:\n"
        f"  {ev['message']}\n\n"
        "Impact assessment:\n"
        "  [To be completed by the security team - service availability,\n"
        "   data integrity, financial impact, affected users/customers.]\n\n"
        "Initial mitigation / containment actions taken:\n"
        "  [To be completed by the security team.]\n\n"
        f"Status at time of writing: {ev['status']}\n\n"
        "Notes:\n"
        "  This draft was generated automatically from the OCPP monitoring\n"
        "  platform's event record and requires review before submission to\n"
        "  the competent CSIRT / authority per Art. 23 timelines (early\n"
        "  warning within 24h, incident notification within 72h).\n"
    )



def record_financial_impact(eur, wh=0.0):
    global FINANCIAL_IMPACT_EUR, ENERGY_FLAGGED_WH
    with _exec_lock:
        FINANCIAL_IMPACT_EUR += max(0.0, eur)
        ENERGY_FLAGGED_WH += max(0.0, wh)


HEALTH_WINDOW_S = 3600  # only anomalies from the last hour affect Fleet Health,
                        # so a fleet that was having issues but has been clean
                        # since actually recovers - a live score, not a
                        # permanent scar from anything that ever happened.


# Administrative/audit-trail log entries - written via add_anomaly() so every
# config change is visible in the Alerts feed, but they describe an operator
# action, not a fleet problem, so they must not move the Fleet Health score
# (adding an integration or escalating an alert would otherwise look like a
# charging incident).
AUDIT_ANOMALY_TYPES = {"integration_added", "mode_changed", "single_target_changed",
                        "event_created"}


def compute_fleet_health():
    """100 = clean fleet right now; each critical/warning anomaly from the
    last hour pulls the score down. Simple and explainable on purpose - this
    is meant to be quoted in a sentence, not analysed. Recovers naturally as
    old anomalies age out of the window. Administrative audit-log entries
    (AUDIT_ANOMALY_TYPES) are excluded - they are not fleet issues."""
    cutoff = time.time() - HEALTH_WINDOW_S
    with LOCK:
        recent = []
        for a in ANOMALIES:
            if a["type"] in AUDIT_ANOMALY_TYPES:
                continue
            try:
                ts = datetime.strptime(a["ts"], "%Y-%m-%dT%H:%M:%SZ") \
                    .replace(tzinfo=timezone.utc).timestamp()
                if ts >= cutoff:
                    recent.append(a)
            except ValueError:
                pass
        crit = sum(1 for a in recent if a["severity"] == "critical")
        warn = sum(1 for a in recent if a["severity"] == "warning")
    return max(0, round(100 - crit * 6 - warn * 2)), crit, warn



def record_session_energy(ts_epoch, energy_wh):
    if energy_wh is None or energy_wh <= 0:
        return
    with HISTORY_LOCK:
        HISTORY.append((ts_epoch, energy_wh))
        if len(HISTORY) > MAX_HISTORY_POINTS:
            del HISTORY[: len(HISTORY) - MAX_HISTORY_POINTS]


def backfill_history(days, seed=42):
    """Populate HISTORY with synthetic historical sessions exhibiting a
    realistic intraday shape (morning + evening charging peaks) and weekly
    shape (weekday commuter charging > weekend). This exists purely so the
    Statistics tab has real seasonal patterns to show and correct for
    immediately, rather than needing days/weeks of real traffic to
    accumulate first. Real deployments simply let real sessions build this
    same history over time - `record_session_energy()` is the same call
    either way.
    """
    import random as _random
    rnd = _random.Random(seed)
    now = time.time()
    t = now - days * 86400
    count = 0
    while t < now:
        dt = datetime.fromtimestamp(t, tz=timezone.utc)
        hour = dt.hour + dt.minute / 60
        weekday = dt.weekday()  # 0=Monday
        intraday = (0.25 + 0.9 * math.exp(-((hour - 8) ** 2) / 8)
                   + 1.0 * math.exp(-((hour - 18.5) ** 2) / 10))
        weekly = 1.0 if weekday < 5 else 0.55
        expected_sessions_per_hour = 2.5 * intraday * weekly
        if rnd.random() < expected_sessions_per_hour / 60:  # loop steps 60s
            energy = max(500, rnd.gauss(9000, 3000)) * (0.6 + 0.4 * intraday)
            record_session_energy(t, energy)
            count += 1
        t += 60
    print(f"Backfilled {count} synthetic historical sessions over {days} days "
          f"(daily + weekly seasonality baked in) for the Statistics tab.")


# --------------------------------------------------------------------------
# Statistics aggregation: bucket history into the requested interval and
# compute a seasonal baseline for each bucket, so callers can see both the
# raw value and how it compares to the "expected" value for that recurring
# calendar position (time-of-day, weekday, week-of-year, or month).
# --------------------------------------------------------------------------
FINE_INTERVALS = {"1min": (60, 60), "5min": (300, 60), "10min": (600, 48), "hourly": (3600, 48)}
CALENDAR_INTERVALS = {"daily", "weekly", "yearly"}
ALL_INTERVALS = list(FINE_INTERVALS) + sorted(CALENDAR_INTERVALS)


def _season_key_fine(epoch_ts, bucket_size):
    """Time-of-day slot - captures intraday seasonality for sub-daily views."""
    return int(epoch_ts % 86400) // bucket_size


def build_stats_series(interval):
    now = time.time()
    with HISTORY_LOCK:
        hist = list(HISTORY)
    with LOCK:
        anomaly_ts = []
        for a in ANOMALIES:
            try:
                anomaly_ts.append(datetime.strptime(a["ts"], "%Y-%m-%dT%H:%M:%SZ")
                                  .replace(tzinfo=timezone.utc).timestamp())
            except ValueError:
                pass

    buckets = []

    if interval in FINE_INTERVALS:
        size, n = FINE_INTERVALS[interval]
        season_totals = defaultdict(list)
        for ts, val in hist:
            season_totals[_season_key_fine(ts, size)].append(val)
        # Clock-aligned bucket boundaries (exact multiples of `size` since the
        # epoch), not "size seconds before whenever this function happens to
        # be called" - otherwise repeated calls a few seconds apart produce
        # slightly different boundaries for what should be the same period,
        # and callers that dedup by label (e.g. the seasonal-deviation alert)
        # would never recognize a repeat as the same period.
        current_start = (int(now) // size) * size
        for i in range(n - 1, -1, -1):
            b_start = current_start - i * size
            b_end = b_start + size
            vals = [v for ts, v in hist if b_start <= ts < b_end]
            acount = sum(1 for t in anomaly_ts if b_start <= t < b_end)
            base_vals = season_totals.get(_season_key_fine(b_start, size), [])
            baseline = sum(base_vals) / len(base_vals) if base_vals else None
            actual = sum(vals)
            label = datetime.fromtimestamp(b_start, tz=timezone.utc).strftime(
                "%H:%M" if size < 3600 else "%a %H:%M")
            buckets.append(_bucket(label, b_start, actual, len(vals), acount, baseline))
        return buckets

    # Calendar intervals: aggregate history into period totals first, then
    # compute the seasonal baseline from the recurring calendar position.
    if interval == "daily":
        period_key = lambda ts: datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
        season_key = lambda ts: datetime.fromtimestamp(ts, tz=timezone.utc).weekday()  # weekday
        n_periods, period_s = 30, 86400
    elif interval == "weekly":
        period_key = lambda ts: "%d-W%02d" % datetime.fromtimestamp(ts, tz=timezone.utc).isocalendar()[:2]
        season_key = lambda ts: datetime.fromtimestamp(ts, tz=timezone.utc).isocalendar()[1]  # week-of-year
        n_periods, period_s = 12, 7 * 86400
    else:  # yearly -> monthly buckets, season key = calendar month
        period_key = lambda ts: datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m")
        season_key = lambda ts: datetime.fromtimestamp(ts, tz=timezone.utc).month
        n_periods, period_s = 12, 30 * 86400  # approximate, only used for windowing anomalies

    period_totals, period_counts = defaultdict(float), defaultdict(int)
    for ts, val in hist:
        k = period_key(ts)
        period_totals[k] += val
        period_counts[k] += 1
    season_totals = defaultdict(list)
    for ts, val in hist:
        season_totals[season_key(ts)].append(val)
    # pre-aggregate period totals by season key so the baseline for a given
    # period is the average of OTHER periods' totals sharing that season key
    season_period_totals = defaultdict(list)
    for k, total in period_totals.items():
        rep_ts = next(ts for ts, _ in hist if period_key(ts) == k)
        season_period_totals[season_key(rep_ts)].append(total)

    for i in range(n_periods - 1, -1, -1):
        b_start = now - i * period_s
        k = period_key(b_start)
        actual = period_totals.get(k, 0.0)
        sk = season_key(b_start)
        base_list = season_period_totals.get(sk, [])
        baseline = sum(base_list) / len(base_list) if base_list else None
        acount = sum(1 for t in anomaly_ts if period_key(t) == k) if False else \
            sum(1 for t in anomaly_ts if abs(t - b_start) < period_s and period_key(t) == k)
        buckets.append(_bucket(k, b_start, actual, period_counts.get(k, 0), acount, baseline))
    return buckets


def _bucket(label, start, actual, sessions, anomalies, baseline):
    dev = ((actual - baseline) / baseline * 100) if baseline else None
    return {"label": label, "start": start, "energy_wh": round(actual, 1),
            "sessions": sessions, "anomalies": anomalies,
            "seasonal_baseline_wh": round(baseline, 1) if baseline is not None else None,
            "deviation_pct": round(dev, 1) if dev is not None else None}

# --------------------------------------------------------------------------
# Webhook: forward every anomaly to another system in real time (the actual
# integration point for plugging this into a larger platform).
# --------------------------------------------------------------------------
WEBHOOK_URL = None
API_INGEST_ENABLED = True  # set from --disable-api-ingest in main()

# --------------------------------------------------------------------------
# Monitoring mode: chosen once at startup, decides which ingestion paths are
# open and (for "single") which one device this instance is scoped to.
#   cpo     - monitor an entire CPO's fleet over OCPP (WebSocket + /api/ingest,
#             as before). Any cp_id is accepted.
#   roaming - monitor a roaming/OCPI relationship instead of OCPP: OCPP is
#             fully closed, only POST /api/ocpi/ingest is open, scoped by
#             partner (eMSP/CPO on the other side of the roaming link).
#   single  - monitor exactly one charger. OCPP stays open (WS + API) but
#             every event is checked against SINGLE_CP_ID; anything else is
#             rejected and logged - a report from an unexpected device on a
#             single-charger-scoped monitor is itself worth flagging.
# --------------------------------------------------------------------------
MODE = "cpo"
SINGLE_CP_ID = None

# Live-switchable WS server state, and the connection params needed to
# (re)start it - filled in once by main(), then read/mutated by
# start_ws_server()/stop_ws_server() when the mode is changed at runtime via
# POST /api/mode.
_mode_lock = threading.Lock()
_ws = {"srv": None, "scheme": "ws"}
_ws_params = {"host": "0.0.0.0", "port": 9000, "tls": False, "cert": "cert.pem", "key": "key.pem"}


def start_ws_server():
    """Start the Direct OCPP WebSocket server if it isn't already running."""
    if _ws["srv"] is not None:
        return
    p = _ws_params
    if p["tls"]:
        srv = TLSThreadingTCPServer((p["host"], p["port"]), OcppHandler, p["cert"], p["key"])
        _ws["scheme"] = "wss"
    else:
        srv = socketserver.ThreadingTCPServer((p["host"], p["port"]), OcppHandler)
        _ws["scheme"] = "ws"
    srv.daemon_threads = True
    _ws["srv"] = srv
    threading.Thread(target=srv.serve_forever, daemon=True).start()


def stop_ws_server():
    """Stop and fully release the Direct OCPP WebSocket server, if running."""
    srv = _ws["srv"]
    if srv is None:
        return
    _ws["srv"] = None
    def _stop():
        srv.shutdown()
        srv.server_close()  # release the port, not just stop the accept loop
    threading.Thread(target=_stop, daemon=True).start()


def apply_mode(new_mode, new_single_cp_id=None):
    """Switch the live mode: opens/closes the WS server and toggles the API
    ingestion doors to match, then updates the globals. Call with _mode_lock
    held by the caller (the /api/mode handler)."""
    global MODE, SINGLE_CP_ID, API_INGEST_ENABLED
    if new_mode == "roaming":
        stop_ws_server()
        API_INGEST_ENABLED = False
    else:  # cpo or single
        start_ws_server()
        API_INGEST_ENABLED = True
    MODE = new_mode
    if new_mode == "single":
        SINGLE_CP_ID = new_single_cp_id
    else:
        SINGLE_CP_ID = None


def send_webhook(entry):
    if not WEBHOOK_URL:
        return
    def _post():
        try:
            body = json.dumps(entry).encode("utf-8")
            req = urllib.request.Request(WEBHOOK_URL, data=body, method="POST",
                                         headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=5).read()
        except Exception as ex:
            print(f"Webhook delivery failed: {ex}")
    threading.Thread(target=_post, daemon=True).start()


# --------------------------------------------------------------------------
# Rate limiting - protects the OCPP endpoint from connection floods and
# authentication brute-forcing before this is exposed beyond a local demo.
# --------------------------------------------------------------------------
RATE_WINDOW_S = 60
RATE_MAX_CONNECTS = 20      # per source IP per window - new WS connections
RATE_MAX_API_REQUESTS = 600  # per source IP per window - /api/ingest events.
                             # Deliberately much higher than RATE_MAX_CONNECTS:
                             # a WS "connection" is one persistent session per
                             # station, but one API request is a single event,
                             # and a legitimate forwarding platform may be
                             # relaying many stations' traffic from one IP.
RATE_MAX_AUTH_FAILS = 5     # per source IP per window before a temporary block
BLOCK_SECONDS = 300

_rate_lock = threading.Lock()
_connect_times = defaultdict(list)
_api_request_times = defaultdict(list)
_auth_fail_times = defaultdict(list)
_blocked_until = {}


def _prune(times, now):
    return [t for t in times if now - t < RATE_WINDOW_S]


def rate_limit_check(ip):
    """Returns True if this new WebSocket connection attempt is allowed."""
    now = time.time()
    with _rate_lock:
        until = _blocked_until.get(ip)
        if until and now < until:
            return False
        elif until:
            del _blocked_until[ip]
        _connect_times[ip] = _prune(_connect_times[ip], now) + [now]
        if len(_connect_times[ip]) > RATE_MAX_CONNECTS:
            _blocked_until[ip] = now + BLOCK_SECONDS
            return False
    return True


def api_rate_limit_check(ip):
    """Returns True if this /api/ingest request is allowed (separate, higher
    threshold than WebSocket connections - see RATE_MAX_API_REQUESTS)."""
    now = time.time()
    with _rate_lock:
        until = _blocked_until.get(ip)
        if until and now < until:
            return False
        elif until:
            del _blocked_until[ip]
        _api_request_times[ip] = _prune(_api_request_times[ip], now) + [now]
        if len(_api_request_times[ip]) > RATE_MAX_API_REQUESTS:
            _blocked_until[ip] = now + BLOCK_SECONDS
            return False
    return True


def record_auth_failure(ip):
    now = time.time()
    with _rate_lock:
        _auth_fail_times[ip] = _prune(_auth_fail_times[ip], now) + [now]
        blocked_now = len(_auth_fail_times[ip]) > RATE_MAX_AUTH_FAILS
        if blocked_now:
            _blocked_until[ip] = now + BLOCK_SECONDS
    return blocked_now

# --------------------------------------------------------------------------
# Authentication (set up by main() before the server starts)
# --------------------------------------------------------------------------
AUTH = {"tokens": None, "shared": None}  # tokens: {cp_id: token}; shared: single token for all


def check_auth(username, password, path):
    """HTTP Basic Auth check run during the WebSocket handshake. `username`
    is expected to be the charge point identity (matches the path), so a
    station can only authenticate as itself."""
    cp_id = path.rstrip("/").rsplit("/", 1)[-1]
    if username != cp_id:
        return False
    if AUTH["tokens"] is not None:
        expected = AUTH["tokens"].get(cp_id)
    else:
        expected = AUTH["shared"]
    if not expected:
        return False
    return hmac.compare_digest(password or "", expected)


# --------------------------------------------------------------------------
# Input validation for incoming OCPP CALLs - reject anything malformed
# before it touches station state, instead of trusting client input.
# --------------------------------------------------------------------------
ALLOWED_ACTIONS = {
    "BootNotification", "Heartbeat", "Authorize", "StartTransaction",
    "MeterValues", "StopTransaction", "StatusNotification",
}
MAX_STRING_LEN = 200
MAX_NUMERIC = 10_000_000  # generous upper bound for meter/energy values (Wh)


def _valid_str(v, max_len=MAX_STRING_LEN):
    return isinstance(v, str) and 0 < len(v) <= max_len


def _valid_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and -1 <= v <= MAX_NUMERIC


def validate_message(action, payload):
    """Returns None if valid, else a short error string."""
    if action not in ALLOWED_ACTIONS:
        return f"unknown or unsupported action '{action}'"
    if not isinstance(payload, dict):
        return "payload must be a JSON object"

    if action == "BootNotification":
        if "chargePointVendor" in payload and not _valid_str(payload["chargePointVendor"]):
            return "chargePointVendor must be a short string"
        if "chargePointModel" in payload and not _valid_str(payload["chargePointModel"]):
            return "chargePointModel must be a short string"
    elif action == "Authorize":
        if not _valid_str(payload.get("idTag", "")):
            return "idTag must be a non-empty short string"
    elif action == "StartTransaction":
        if not _valid_str(payload.get("idTag", "")):
            return "idTag must be a non-empty short string"
        if "meterStart" in payload and not _valid_num(payload["meterStart"]):
            return "meterStart must be a sane number"
    elif action == "MeterValues":
        for mv in payload.get("meterValue", []):
            if not isinstance(mv, dict):
                return "meterValue entries must be objects"
            for sv in mv.get("sampledValue", []):
                if not isinstance(sv, dict) or "value" not in sv:
                    return "sampledValue entries must include 'value'"
                try:
                    val = float(sv["value"])
                except (TypeError, ValueError):
                    return "sampledValue.value must be numeric"
                if not (-1 <= val <= MAX_NUMERIC):
                    return "sampledValue.value out of accepted range"
    elif action == "StopTransaction":
        if "meterStop" in payload and not _valid_num(payload["meterStop"]):
            return "meterStop must be a sane number"
    elif action == "StatusNotification":
        if "status" in payload and not _valid_str(payload["status"], 50):
            return "status must be a short string"
    return None


# --------------------------------------------------------------------------
# OCPI (roaming) ingestion - parallel system to the OCPP one above, for
# --mode roaming. OCPI is a REST protocol used between a CPO and a roaming
# partner (an eMSP or a hub), so unlike OCPP there is no WebSocket connection
# to speak of - every OCPI event arrives as one POST /api/ocpi/ingest call,
# scoped by partner_id rather than cp_id.
# --------------------------------------------------------------------------
OCPI_PARTNERS = {}       # partner_id -> partner record (see _new_partner)
OCPI_MODULES = {"session", "cdr", "location", "tariff"}
OCPI_SESSION_MAX_KWH = 300       # a single session above this is implausible
OCPI_MIN_EUR_PER_KWH = 0.05      # CDR cost per kWh outside this range is a
OCPI_MAX_EUR_PER_KWH = 2.00      # billing anomaly (fraud or bad tariff config)
OCPI_RAPID_SESSION_WINDOW_S = 8   # same partner+auth_id, new session this soon
                                  # after the previous one -> suspicious


def _new_partner(partner_id):
    return {"partner_id": partner_id, "status": "Online", "last_seen": now_iso(),
            "session_count": 0, "cdr_count": 0,
            "last_session_start": {}}  # auth_id -> epoch seconds


def validate_ocpi_message(module, data):
    """Returns None if valid, else a short error string."""
    if module not in OCPI_MODULES:
        return f"unknown or unsupported OCPI module '{module}'"
    if not isinstance(data, dict):
        return "data must be a JSON object"

    if module == "session":
        if not _valid_str(data.get("id", "")):
            return "session id must be a non-empty short string"
        if "kwh" in data and not _valid_num(data["kwh"]):
            return "kwh must be a sane number"
        if "auth_id" in data and not _valid_str(data["auth_id"]):
            return "auth_id must be a short string"
    elif module == "cdr":
        if not _valid_str(data.get("id", "")):
            return "cdr id must be a non-empty short string"
        if "total_energy" in data and not _valid_num(data["total_energy"]):
            return "total_energy must be a sane number"
        cost = data.get("total_cost")
        if cost is not None:
            if not isinstance(cost, dict) or "incl_vat" not in cost:
                return "total_cost must be an object with 'incl_vat'"
            if not _valid_num(cost["incl_vat"]):
                return "total_cost.incl_vat must be a sane number"
    elif module in ("location", "tariff"):
        if not _valid_str(data.get("id", "")):
            return f"{module} id must be a non-empty short string"
    return None


def handle_ocpi_message(partner_id, module, data):
    """Update partner state, run OCPI detectors, return an ack payload."""
    with LOCK:
        p = OCPI_PARTNERS.setdefault(partner_id, _new_partner(partner_id))
        p["last_seen"] = now_iso()
        p["status"] = "Online"
    summary = data.get("id", "")
    if module == "session" and "kwh" in data:
        summary += f" · {data['kwh']} kWh"
    elif module == "cdr" and isinstance(data.get("total_cost"), dict):
        summary += f" · €{data['total_cost'].get('incl_vat','?')}"
    record_raw_event("ocpi", partner_id, module, summary)

    if module == "session":
        kwh = data.get("kwh")
        auth_id = data.get("auth_id")
        with LOCK:
            p["session_count"] += 1
            rapid = False
            if auth_id:
                last = p["last_session_start"].get(auth_id)
                if last is not None and time.time() - last < OCPI_RAPID_SESSION_WINDOW_S:
                    rapid = True
                p["last_session_start"][auth_id] = time.time()
        if isinstance(kwh, (int, float)) and kwh > OCPI_SESSION_MAX_KWH:
            impact_eur, impact_wh = kwh * PRICE_PER_KWH, kwh * 1000
            add_anomaly(f"partner:{partner_id}", "ocpi_session_energy_spike", "critical",
                       f"OCPI session '{data.get('id')}' reports {kwh:.0f} kWh - "
                       "implausible for a single session", session_id=data.get("id"), kwh=kwh,
                       impact_eur=round(impact_eur, 2), impact_wh=round(impact_wh, 1))
            record_financial_impact(impact_eur, impact_wh)
        if rapid:
            add_anomaly(f"partner:{partner_id}", "ocpi_rapid_sessions", "warning",
                       f"New session for auth token '{auth_id}' started within "
                       f"{OCPI_RAPID_SESSION_WINDOW_S}s of a previous one via partner "
                       f"'{partner_id}'", auth_id=auth_id)
        return {"status": "accepted"}

    if module == "cdr":
        with LOCK:
            p["cdr_count"] += 1
        energy = data.get("total_energy")
        cost = data.get("total_cost") or {}
        incl_vat = cost.get("incl_vat")
        if isinstance(energy, (int, float)) and isinstance(incl_vat, (int, float)) and energy > 0:
            per_kwh = incl_vat / energy
            if per_kwh < OCPI_MIN_EUR_PER_KWH or per_kwh > OCPI_MAX_EUR_PER_KWH:
                fair_price = (OCPI_MIN_EUR_PER_KWH + OCPI_MAX_EUR_PER_KWH) / 2
                impact_eur, impact_wh = abs(incl_vat - energy * fair_price), energy * 1000
                add_anomaly(f"partner:{partner_id}", "ocpi_cdr_mismatch", "warning",
                           f"CDR '{data.get('id')}' implies {per_kwh:.2f}/kWh "
                           f"({incl_vat:.2f} for {energy:.1f} kWh) - outside the expected "
                           "tariff range, possible billing tamper or misconfiguration",
                           cdr_id=data.get("id"), per_kwh=round(per_kwh, 3),
                           impact_eur=round(impact_eur, 2), impact_wh=round(impact_wh, 1))
                record_financial_impact(impact_eur, impact_wh)
        return {"status": "accepted"}

    return {"status": "accepted"}  # location/tariff - tracked, no rule yet

# --------------------------------------------------------------------------
# Shared state (thread-safe via LOCK)
# --------------------------------------------------------------------------
LOCK = threading.Lock()
STATIONS = {}      # cp_id -> station record (see _new_station)
ANOMALIES = []      # rolling list of anomaly dicts, most recent last
MAX_ANOMALIES = 400
NEXT_TXN_ID = [1000]

HEARTBEAT_TIMEOUT_S = 60           # no message for this long -> Offline
METER_INTERVAL_MAX_WH = 9000        # > this much energy in one interval -> spike
                                     # (well above what even a 350 kW DC fast
                                     # charger delivers in a typical ~60s
                                     # MeterValues interval - tunable)
RAPID_CYCLE_WINDOW_S = 8            # start within this long after a stop -> suspicious
FROZEN_METER_REPEATS = 4            # this many unchanged readings while charging -> frozen


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _new_station(cp_id, source="unknown"):
    return {
        "cp_id": cp_id, "status": "Connecting", "vendor": None, "model": None,
        "source": source,  # "websocket" (Direct OCPP) or "api" (Log Forwarding)
        "last_seen": now_iso(), "boot_count": 0, "boot_times": [],
        "connector_status": "Unknown", "fault_times": [],
        "last_authorized_tag": None, "last_authorized_at": None,
        "transaction": None,   # active transaction dict, or None
        "last_stop_at": None, "rapid_cycles": 0,
    }


_next_anomaly_id = [1]


def add_anomaly(cp_id, kind, severity, message, **details):
    aid = _next_anomaly_id[0]
    _next_anomaly_id[0] += 1
    entry = {"id": aid, "ts": now_iso(), "cp_id": cp_id, "type": kind,
              "severity": severity, "message": message, "details": details}
    with LOCK:
        ANOMALIES.append(entry)
        ALERT_STATE[aid] = "open"
        if len(ANOMALIES) > MAX_ANOMALIES:
            del ANOMALIES[: len(ANOMALIES) - MAX_ANOMALIES]
    _save_anomalies()
    print(f"[{severity.upper()}] {cp_id}: {message}")
    send_webhook(entry)


def _energy_wh(payload):
    """Pull the Energy.Active.Import.Register sample (Wh) out of a
    MeterValues payload, if present."""
    for mv in payload.get("meterValue", []):
        for sv in mv.get("sampledValue", []):
            if sv.get("measurand", "Energy.Active.Import.Register") \
                    == "Energy.Active.Import.Register":
                try:
                    return float(sv.get("value"))
                except (TypeError, ValueError):
                    continue
    return None


# --------------------------------------------------------------------------
# OCPP message handling -> detection rules
# --------------------------------------------------------------------------
def _summarize_ocpp(action, payload):
    """One-line human summary of an OCPP message, for the raw stream."""
    if action == "MeterValues":
        for mv in payload.get("meterValue", []):
            for sv in mv.get("sampledValue", []):
                if "value" in sv:
                    return f"{sv['value']} {sv.get('unit','Wh')}"
    if action == "StartTransaction":
        return f"idTag={payload.get('idTag','?')}"
    if action == "StopTransaction":
        return f"meterStop={payload.get('meterStop','?')}"
    if action == "StatusNotification":
        return f"{payload.get('status','?')} ({payload.get('errorCode','NoError')})"
    if action == "BootNotification":
        return f"{payload.get('chargePointVendor','?')} {payload.get('chargePointModel','')}"
    return ""


def handle_message(cp_id, action, payload):
    """Update station state for one incoming OCPP CALL, run detectors, and
    return the CALLRESULT payload to send back."""
    with LOCK:
        st = STATIONS.setdefault(cp_id, _new_station(cp_id))
        st["last_seen"] = now_iso()
        st["status"] = "Online"
    record_raw_event("ocpp", cp_id, action, _summarize_ocpp(action, payload))

    if action == "BootNotification":
        with LOCK:
            st["vendor"] = payload.get("chargePointVendor")
            st["model"] = payload.get("chargePointModel")
            st["boot_count"] += 1
            st["boot_times"].append(time.time())
            st["boot_times"] = [t for t in st["boot_times"] if time.time() - t < 300]
            reboots = len(st["boot_times"])
        if reboots >= 3:
            add_anomaly(cp_id, "frequent_reboot", "warning",
                       f"{reboots} BootNotifications within 5 minutes - possible flapping "
                       "connection or spoofed identity")
        return {"status": "Accepted", "currentTime": now_iso(), "interval": 300}

    if action == "Heartbeat":
        return {"currentTime": now_iso()}

    if action == "Authorize":
        with LOCK:
            st["last_authorized_tag"] = payload.get("idTag")
            st["last_authorized_at"] = time.time()
        return {"idTagInfo": {"status": "Accepted"}}

    if action == "StartTransaction":
        with LOCK:
            NEXT_TXN_ID[0] += 1
            txn_id = NEXT_TXN_ID[0]
            authorized_recently = (st["last_authorized_at"] is not None
                                   and time.time() - st["last_authorized_at"] < 60
                                   and st["last_authorized_tag"] == payload.get("idTag"))
            rapid = (st["last_stop_at"] is not None
                    and time.time() - st["last_stop_at"] < RAPID_CYCLE_WINDOW_S)
            st["transaction"] = {
                "id": txn_id, "id_tag": payload.get("idTag"),
                "meter_start": payload.get("meterStart", 0),
                "last_energy_wh": payload.get("meterStart", 0),
                "started_at": time.time(), "frozen_repeats": 0,
            }
        if not authorized_recently:
            add_anomaly(cp_id, "unauthorized_start", "critical",
                       f"StartTransaction with idTag '{payload.get('idTag')}' "
                       "not preceded by a matching Authorize", txn_id=txn_id)
        if rapid:
            with LOCK:
                st["rapid_cycles"] += 1
                cycles = st["rapid_cycles"]
            add_anomaly(cp_id, "rapid_cycle", "warning",
                       f"New transaction started only "
                       f"{time.time()-st['last_stop_at']:.1f}s after the previous stop "
                       f"({cycles} rapid cycles so far)", txn_id=txn_id)
        return {"transactionId": txn_id, "idTagInfo": {"status": "Accepted"}}

    if action == "MeterValues":
        wh = _energy_wh(payload)
        with LOCK:
            txn = st["transaction"]
            if txn is not None and wh is not None:
                delta = wh - txn["last_energy_wh"]
                if delta < 0:
                    reg = True
                elif delta == 0:
                    txn["frozen_repeats"] += 1
                    reg = False
                else:
                    txn["frozen_repeats"] = 0
                    reg = False
                spike = delta > METER_INTERVAL_MAX_WH
                frozen = txn["frozen_repeats"] >= FROZEN_METER_REPEATS
                txn["last_energy_wh"] = wh
            else:
                reg = spike = frozen = False
                delta = None
        if reg:
            impact_eur = abs(delta) / 1000 * PRICE_PER_KWH
            add_anomaly(cp_id, "meter_regression", "critical",
                       f"Meter reading decreased by {abs(delta):.0f} Wh - possible "
                       "tamper or reset", energy_wh=wh, delta_wh=delta,
                       impact_eur=round(impact_eur, 2), impact_wh=round(abs(delta), 1))
            record_financial_impact(impact_eur, abs(delta))
        if spike:
            impact_eur = delta / 1000 * PRICE_PER_KWH
            add_anomaly(cp_id, "meter_spike", "critical",
                       f"Meter jumped {delta:.0f} Wh in one interval - implausible "
                       "charging rate", energy_wh=wh, delta_wh=delta,
                       impact_eur=round(impact_eur, 2), impact_wh=round(delta, 1))
            record_financial_impact(impact_eur, delta)
        if frozen:
            add_anomaly(cp_id, "frozen_meter", "warning",
                       "Meter reading unchanged across multiple samples while "
                       "charging - possible billing/measurement fault", energy_wh=wh)
        return {}

    if action == "StopTransaction":
        with LOCK:
            txn = st["transaction"]
            st["transaction"] = None
            st["last_stop_at"] = time.time()
            meter_stop = payload.get("meterStop")
            mismatch = None
            delivered = None
            if txn is not None:
                delivered = (meter_stop - txn["meter_start"]) if meter_stop is not None \
                    else (txn["last_energy_wh"] - txn["meter_start"])
                if meter_stop is not None:
                    reported = meter_stop - txn["meter_start"]
                    tracked = txn["last_energy_wh"] - txn["meter_start"]
                    if tracked and abs(reported - tracked) > max(500, 0.1 * abs(tracked)):
                        mismatch = (reported, tracked)
        if delivered:
            record_session_energy(time.time(), delivered)
        if mismatch:
            add_anomaly(cp_id, "meter_mismatch", "warning",
                       f"StopTransaction reports {mismatch[0]:.0f} Wh delivered but "
                       f"MeterValues tracked {mismatch[1]:.0f} Wh", 
                       reported_wh=mismatch[0], tracked_wh=mismatch[1])
        return {"idTagInfo": {"status": "Accepted"}}

    if action == "StatusNotification":
        error_code = payload.get("errorCode", "NoError")
        status = payload.get("status", "Unknown")
        with LOCK:
            st["connector_status"] = status
            if error_code != "NoError":
                st["fault_times"].append(time.time())
                st["fault_times"] = [t for t in st["fault_times"] if time.time() - t < 600]
                faults = len(st["fault_times"])
            else:
                faults = 0
        if faults >= 3:
            add_anomaly(cp_id, "recurring_fault", "warning",
                       f"{faults} fault status notifications ('{error_code}') within "
                       "10 minutes", error_code=error_code)
        return {}

    return {}  # unknown action - ack with empty payload rather than erroring


# --------------------------------------------------------------------------
# Background sweep: detect stations that went silent
# --------------------------------------------------------------------------
def sweep_loop(stop_event):
    while not stop_event.is_set():
        time.sleep(10)
        cutoff = time.time() - HEARTBEAT_TIMEOUT_S
        with LOCK:
            stale = []
            for cp_id, st in STATIONS.items():
                if st["status"] == "Online":
                    last = datetime.strptime(st["last_seen"], "%Y-%m-%dT%H:%M:%SZ")
                    last = last.replace(tzinfo=timezone.utc).timestamp()
                    if last < cutoff:
                        st["status"] = "Offline"
                        stale.append(cp_id)
        for cp_id in stale:
            add_anomaly(cp_id, "missing_heartbeat", "warning",
                       f"No message received for over {HEARTBEAT_TIMEOUT_S}s - "
                       "station considered offline")


# --------------------------------------------------------------------------
# Statistics alerts: turn "this period is unusual vs its seasonal baseline"
# into a real alert in the same feed as everything else, instead of only a
# coloured bar in the Statistics tab. Only fully COMPLETED periods are
# checked (the current, still-forming period always looks "low" simply
# because it isn't over yet - that's not an anomaly).
# --------------------------------------------------------------------------
STATS_CHECK_INTERVALS = ["hourly", "daily"]
DEVIATION_WARN_PCT = 50     # +/- this much off baseline -> warning
DEVIATION_CRIT_PCT = 100    # +/- this much off baseline -> critical
MIN_SESSIONS_FOR_ALERT = 3  # don't alert on a near-empty period, too noisy

_alerted_periods = set()   # (interval, label) already alerted - avoid repeats
_stats_alert_lock = threading.Lock()


def stats_alert_check():
    for interval in STATS_CHECK_INTERVALS:
        buckets = build_stats_series(interval)
        if len(buckets) < 2:
            continue
        b = buckets[-2]  # the most recently COMPLETED period
        key = (interval, b["label"])
        with _stats_alert_lock:
            if key in _alerted_periods:
                continue
        if b["deviation_pct"] is None or b["sessions"] < MIN_SESSIONS_FOR_ALERT:
            continue
        dev = b["deviation_pct"]
        if abs(dev) < DEVIATION_WARN_PCT:
            continue
        severity = "critical" if abs(dev) >= DEVIATION_CRIT_PCT else "warning"
        direction = "above" if dev > 0 else "below"
        add_anomaly("fleet", "seasonal_deviation", severity,
                   f"{interval.capitalize()} energy for {b['label']} was {abs(dev):.0f}% "
                   f"{direction} its seasonal baseline "
                   f"({b['energy_wh']/1000:.1f} kWh vs expected "
                   f"{b['seasonal_baseline_wh']/1000:.1f} kWh)",
                   interval=interval, period=b["label"], actual_wh=b["energy_wh"],
                   baseline_wh=b["seasonal_baseline_wh"], deviation_pct=dev)
        with _stats_alert_lock:
            _alerted_periods.add(key)
            if len(_alerted_periods) > 5000:
                _alerted_periods.clear()  # simple cap for a long-running process


def stats_alert_loop(stop_event, check_every_s=300):
    while not stop_event.is_set():
        time.sleep(check_every_s)
        try:
            stats_alert_check()
        except Exception as ex:
            print(f"stats_alert_check error: {ex}")


# --------------------------------------------------------------------------
# OCPP WebSocket server (one thread per charge point connection)
# --------------------------------------------------------------------------
class OcppHandler(socketserver.BaseRequestHandler):
    def handle(self):
        ip = self.client_address[0]
        if not rate_limit_check(ip):
            print(f"Rate-limited connection attempt from {ip} - closing")
            try:
                self.request.close()
            except OSError:
                pass
            return

        auth_fn = check_auth if (AUTH["tokens"] is not None or AUTH["shared"] is not None) else None
        try:
            reader, path, _username = ws.server_handshake(self.request, check_auth=auth_fn)
        except Exception as ex:
            print(f"WS handshake rejected from {self.client_address}: {ex}")
            if "unauthorized" in str(ex):
                add_anomaly("unknown", "auth_failed", "critical",
                           f"Rejected WebSocket handshake from {ip} "
                           "- invalid or missing credentials")
                if record_auth_failure(ip):
                    add_anomaly("unknown", "rate_limited", "critical",
                               f"{ip} temporarily blocked after repeated authentication "
                               f"failures ({BLOCK_SECONDS}s)")
            return
        cp_id = path.rstrip("/").rsplit("/", 1)[-1] or f"unknown-{self.client_address[1]}"
        if MODE == "single" and cp_id != SINGLE_CP_ID:
            add_anomaly(cp_id, "unexpected_device", "critical",
                       f"Rejected WebSocket connection from '{cp_id}' - this monitor is "
                       f"scoped to a single charger ('{SINGLE_CP_ID}') via --mode single")
            try:
                self.request.close()
            except OSError:
                pass
            print(f"Rejected unexpected device '{cp_id}' (--mode single expects only "
                  f"'{SINGLE_CP_ID}')")
            return
        with LOCK:
            st = STATIONS.setdefault(cp_id, _new_station(cp_id, source="websocket"))
            st["status"] = "Online"
            st["source"] = "websocket"  # Direct OCPP
        print(f"Charge point connected: {cp_id} ({self.client_address[0]})")

        try:
            while True:
                opcode, payload = ws.read_frame(reader)
                if opcode is None:
                    break
                if opcode != 0x1:  # only handle text frames
                    continue
                try:
                    msg = json.loads(payload.decode("utf-8"))
                except (json.JSONDecodeError, RecursionError, UnicodeDecodeError,
                        MemoryError, ValueError):
                    add_anomaly(cp_id, "protocol_violation", "warning",
                               "Received frame that is not valid/parseable JSON")
                    continue
                if not isinstance(msg, list) or not msg:
                    add_anomaly(cp_id, "protocol_violation", "warning",
                               "Received malformed OCPP-J message (not a non-empty array)")
                    continue
                if msg[0] == 2 and len(msg) >= 4:   # CALL: [2, uniqueId, action, payload]
                    _, unique_id, action, action_payload = msg[0], msg[1], msg[2], msg[3]
                    err = validate_message(action, action_payload if isinstance(action_payload, dict) else {})
                    if err:
                        add_anomaly(cp_id, "protocol_violation", "warning",
                                   f"Rejected {action}: {err}")
                        reply = json.dumps([4, unique_id, "FormationViolation", err, {}])
                        self.request.sendall(ws.encode_frame(reply, mask=False))
                        continue
                    try:
                        result = handle_message(cp_id, action, action_payload or {})
                    except Exception as ex:
                        result = {}
                        print(f"Error handling {action} from {cp_id}: {ex}")
                    reply = json.dumps([3, unique_id, result])
                    self.request.sendall(ws.encode_frame(reply, mask=False))
                # CALLRESULT/CALLERROR from the station are ignored - our
                # server never sends CALLs of its own in this demo.
        except (ConnectionError, OSError):
            pass
        finally:
            with LOCK:
                if cp_id in STATIONS:
                    STATIONS[cp_id]["status"] = "Disconnected"
            print(f"Charge point disconnected: {cp_id}")


# --------------------------------------------------------------------------
# HTTP dashboard (poll-based; simple and dependency-free)
# --------------------------------------------------------------------------
DASHBOARD_HTML = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>OCPP Live Monitor &middot; Parity Platform</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect x='3' y='3' width='26' height='26' rx='3' fill='%23fff' stroke='%23111' stroke-width='3'/%3E%3Crect x='3' y='3' width='26' height='13' rx='2' fill='%23111'/%3E%3C/svg%3E">
<style>
 @font-face{font-family:'Poppins';font-weight:400;font-style:normal;font-display:swap;src:url(/static/fonts/poppins-latin-400-normal.woff2) format('woff2')}
 @font-face{font-family:'Poppins';font-weight:500;font-style:normal;font-display:swap;src:url(/static/fonts/poppins-latin-500-normal.woff2) format('woff2')}
 @font-face{font-family:'Poppins';font-weight:600;font-style:normal;font-display:swap;src:url(/static/fonts/poppins-latin-600-normal.woff2) format('woff2')}
 @font-face{font-family:'Poppins';font-weight:700;font-style:normal;font-display:swap;src:url(/static/fonts/poppins-latin-700-normal.woff2) format('woff2')}
</style>
<style>
 :root{--bg:#f7f7f9;--card:#ffffff;--ink:#141414;--mut:#6b7280;--line:#e9e9ec;
       --dark:#0f0f10;--accent:#f5821f;--accent2:#3d3de0;
       --ok:#1a9c5c;--warn:#d98a12;--crit:#e0442b;--off:#9aa1ab}
 *{box-sizing:border-box}
 body{margin:0;background:
      radial-gradient(circle at 15% 0%, rgba(245,130,31,.05), transparent 40%),
      radial-gradient(circle at 85% 15%, rgba(61,61,224,.05), transparent 40%),
      var(--bg);
      color:var(--ink);font:14px/1.55 'Poppins',system-ui,Segoe UI,Roboto,Arial;
      min-height:100vh}
 header{position:relative;padding:16px 28px;border-bottom:1px solid var(--line);
        background:#fff;display:flex;align-items:center;gap:14px;overflow:hidden}
 header::before{content:'';position:absolute;top:0;left:0;right:0;height:3px;
        background:linear-gradient(90deg,var(--accent),var(--accent2),var(--accent))}
 header .logo{width:24px;height:24px;border-radius:7px;display:inline-block;
        background:linear-gradient(135deg,var(--dark),#2a2a2c);position:relative}
 header .logo::after{content:'';position:absolute;inset:0;border-radius:7px;
        box-shadow:0 0 12px rgba(245,130,31,.5);opacity:.7}
 header h1{font-size:17px;margin:0;font-weight:700;letter-spacing:-.01em}
 header .sub{color:var(--mut);font-size:12px;margin-left:2px}
 .modebadge{margin-left:auto;display:flex;align-items:center;gap:6px;
        background:linear-gradient(135deg,#fff4e8,#eef0ff);border:1px solid var(--line);
        border-radius:999px;padding:5px 14px;font-size:11px;font-weight:600;
        letter-spacing:.04em;text-transform:uppercase;color:var(--dark)}
 .modebadge .pip{width:7px;height:7px;border-radius:50%;background:var(--accent);
        box-shadow:0 0 8px var(--accent);animation:pulse 2s ease-in-out infinite}
 main{max-width:1200px;margin:0 auto;padding:24px 20px 60px}
 h2{font-size:12px;color:var(--mut);text-transform:uppercase;letter-spacing:.08em;
    font-weight:600;margin:26px 0 12px}
 .grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:12px}
 .cp{background:var(--card);border:1px solid var(--line);border-radius:14px;
     padding:14px 16px;box-shadow:0 1px 3px rgba(20,20,20,.04);
     transition:transform .15s ease,box-shadow .15s ease,border-color .15s ease}
 .cp:hover{transform:translateY(-2px);box-shadow:0 8px 20px rgba(20,20,20,.08);
     border-color:#f0d9c0}
 .cp .id{font-weight:600;font-size:14px}
 .dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:7px;
      position:relative}
 .dot.online{background:var(--ok);box-shadow:0 0 0 0 rgba(26,156,92,.5);
      animation:pulse-ring 2s ease-out infinite}
 .dot.offline{background:var(--off)} .dot.disconnected{background:var(--crit)}
 .dot.connecting{background:var(--warn)}
 @keyframes pulse-ring{0%{box-shadow:0 0 0 0 rgba(26,156,92,.45)}
      70%{box-shadow:0 0 0 6px rgba(26,156,92,0)}100%{box-shadow:0 0 0 0 rgba(26,156,92,0)}}
 @keyframes pulse{0%,100%{opacity:1;transform:scale(1)}50%{opacity:.4;transform:scale(.8)}}
 .cp .row{display:flex;justify-content:space-between;color:var(--mut);
          font-size:12px;margin-top:5px}
 .execgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));
    gap:12px;margin-bottom:22px}
 .kpi{position:relative;overflow:hidden;background:linear-gradient(160deg,#fff,#fcfaf7);
    border:1px solid var(--line);border-radius:16px;padding:16px 18px;
    box-shadow:0 1px 3px rgba(20,20,20,.05)}
 .kpi::before{content:'';position:absolute;top:-30%;right:-20%;width:90px;height:90px;
    border-radius:50%;background:radial-gradient(circle,rgba(245,130,31,.10),transparent 70%)}
 .kpi .label{color:var(--mut);font-size:11px;text-transform:uppercase;letter-spacing:.06em;
    font-weight:600}
 .kpi .value{font-size:28px;font-weight:700;letter-spacing:-.02em;margin-top:4px;
    color:var(--dark);font-variant-numeric:tabular-nums}
 .kpi .value.money{color:var(--accent)}
 .kpi .value.health-good{color:var(--ok)}
 .kpi .value.health-bad{color:var(--crit)}
 .kpi .sub{color:var(--mut);font-size:11px;margin-top:4px}
 .feed{display:flex;flex-direction:column;gap:7px}
 .a{border-left:3px solid var(--warn);background:#fff;border:1px solid var(--line);
    border-left-width:3px;border-radius:8px;padding:9px 13px;font-size:13px}
 .a.critical{border-left-color:var(--crit)}
 .a .meta{color:var(--mut);font-size:11px;margin-top:3px}
 .empty{color:var(--mut);font-style:italic}
 .stat{display:inline-block;background:#f4f4f5;border:1px solid var(--line);
       border-radius:20px;padding:2px 10px;font-size:11px;margin-left:8px;color:var(--mut)}
 .src-ws{background:#eef0ff;border-color:#c9cdf7;color:var(--accent2)}
 .src-api{background:#fff2e4;border-color:#f6c894;color:var(--accent)}
 .tabs{display:flex;gap:8px;margin-bottom:10px}
 .tabbtn{background:#fff;border:1px solid var(--line);color:var(--mut);
    border-radius:999px;padding:7px 18px;font:inherit;font-weight:500;cursor:pointer;
    transition:all .15s ease}
 .tabbtn:hover{border-color:#d8d8dc}
 .tabbtn.active{background:linear-gradient(135deg,var(--dark),#232326);color:#fff;
    border-color:var(--dark);box-shadow:0 4px 12px rgba(15,15,16,.2)}
 .hide{display:none}
 .ivbtn{background:#fff;border:1px solid var(--line);color:var(--mut);
    border-radius:999px;padding:5px 14px;font:inherit;font-size:12px;font-weight:500;
    cursor:pointer;transition:all .15s ease}
 .ivbtn:hover{border-color:#f0d9c0}
 .ivbtn.active{background:linear-gradient(135deg,var(--accent),#ff9d3f);color:#fff;
    border-color:var(--accent);box-shadow:0 3px 10px rgba(245,130,31,.3)}
 .ivrow{display:flex;gap:6px;flex-wrap:wrap;margin-bottom:14px}
 .chartwrap{background:var(--card);border:1px solid var(--line);border-radius:14px;
    padding:16px;box-shadow:0 1px 3px rgba(20,20,20,.04)}
 table.stats{width:100%;border-collapse:collapse;font-size:12px;margin-top:12px}
 table.stats th{text-align:left;color:var(--mut);font-weight:600;padding:6px 8px;
    border-bottom:1px solid var(--line);text-transform:uppercase;font-size:10px;letter-spacing:.04em}
 table.stats td{padding:6px 8px;border-bottom:1px solid #f0f0f1}
 .dev-up{color:var(--accent);font-weight:600} .dev-down{color:var(--accent2);font-weight:600}
 .cp.clickable{cursor:pointer}
 .modal-overlay{display:none;position:fixed;inset:0;background:rgba(15,15,16,.45);
    z-index:50;align-items:center;justify-content:center;backdrop-filter:blur(2px)}
 .modal-overlay.open{display:flex}
 .modal{background:#fff;border-radius:16px;max-width:520px;width:92%;max-height:82vh;
    overflow:auto;padding:24px 26px;position:relative;box-shadow:0 20px 60px rgba(0,0,0,.25)}
 .modal-close{position:absolute;top:14px;right:16px;background:none;border:none;
    font-size:22px;color:var(--mut);cursor:pointer;line-height:1}
 .dtitle{font-size:18px;font-weight:700;margin-bottom:14px}
 .drows{display:flex;flex-direction:column;gap:2px}
 .drow{display:flex;justify-content:space-between;padding:7px 0;
    border-bottom:1px solid #f0f0f1;font-size:13px}
 .drow span{color:var(--mut)}
 .rowactions{display:flex;gap:6px;margin-top:8px}
 .btn-sm{background:#fff;border:1px solid var(--line);color:var(--ink);
    border-radius:8px;padding:5px 11px;font:inherit;font-size:11px;font-weight:500;
    cursor:pointer;transition:all .15s ease}
 .btn-sm:hover{border-color:#c9c9cd;background:#f7f7f8}
 .btn-sm.primary{background:var(--dark);color:#fff;border-color:var(--dark)}
 .btn-sm.primary:hover{background:#232326}
 .btn-sm.good{color:var(--ok);border-color:#bfe4cf}
 .btn-sm.bad{color:var(--crit);border-color:#f3c6bc}
 .badge{display:inline-block;border-radius:999px;padding:2px 10px;font-size:10px;
    font-weight:600;text-transform:uppercase;letter-spacing:.03em}
 .badge.active{background:#fff2e4;color:var(--accent)}
 .badge.solved{background:#e8f7ef;color:var(--ok)}
 .badge.false_alarm{background:#f1f1f3;color:var(--mut)}
 .badge.insignificant{background:#f1f1f3;color:var(--mut)}
 .badge.escalated{background:#fdeceb;color:var(--crit)}
 .badge.open{background:#fff2e4;color:var(--accent)}
 .badge.cat-cpo{background:#eef0ff;color:var(--accent2)}
 .badge.cat-emsp{background:#fff2e4;color:var(--accent)}
 .badge.cat-single_charger{background:#f4f0ff;color:#7c3de0}
 .card{background:var(--card);border:1px solid var(--line);border-radius:14px;
    padding:14px 16px;box-shadow:0 1px 3px rgba(20,20,20,.04);margin-bottom:10px}
 .card .top{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}
 .form{background:var(--card);border:1px solid var(--line);border-radius:14px;
    padding:18px 20px;margin-bottom:20px;max-width:520px}
 .form label{display:block;font-size:11px;color:var(--mut);text-transform:uppercase;
    letter-spacing:.04em;font-weight:600;margin:12px 0 5px}
 .form label:first-child{margin-top:0}
 .form input,.form select{width:100%;border:1px solid var(--line);border-radius:8px;
    padding:8px 11px;font:inherit;font-size:13px}
 .filterrow{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:12px;align-items:center}
 .filterrow input,.filterrow select{border:1px solid var(--line);border-radius:999px;
    padding:5px 14px;font:inherit;font-size:12px}
 .nis2box{white-space:pre-wrap;font-family:ui-monospace,Menlo,Consolas,monospace;
    font-size:11.5px;background:#fafafa;border:1px solid var(--line);border-radius:10px;
    padding:14px;margin-top:10px;max-height:320px;overflow:auto}

 /* ---- Company picker (landing screen) ---- */
 .picker.hide{display:none}
 .picker{min-height:100vh;display:flex;flex-direction:column;align-items:center;
    padding:64px 20px 60px;
    background:
      radial-gradient(circle at 20% 10%, rgba(245,130,31,.10), transparent 45%),
      radial-gradient(circle at 80% 0%, rgba(61,61,224,.10), transparent 45%),
      radial-gradient(circle at 50% 100%, rgba(124,61,224,.06), transparent 50%),
      var(--dark)}
 .picker-head{text-align:center;margin-bottom:44px;max-width:640px}
 .picker-head .logo{width:34px;height:34px;border-radius:10px;display:inline-block;
    background:linear-gradient(135deg,#fff,#dcdce6);position:relative;margin-bottom:18px;
    box-shadow:0 0 24px rgba(255,255,255,.25)}
 .picker-head h1{color:#fff;font-size:30px;font-weight:700;letter-spacing:-.02em;margin:0 0 10px}
 .picker-head p{color:#9a9aa5;font-size:14px;line-height:1.6;margin:0}
 .picker-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));
    gap:16px;max-width:980px;width:100%}
 .picker-card{position:relative;overflow:hidden;background:rgba(255,255,255,.05);
    border:1px solid rgba(255,255,255,.10);border-radius:20px;padding:22px 22px 20px;
    cursor:pointer;backdrop-filter:blur(16px);-webkit-backdrop-filter:blur(16px);
    transition:transform .2s cubic-bezier(.2,.8,.2,1),border-color .2s ease,background .2s ease}
 .picker-card:hover{transform:translateY(-4px);border-color:rgba(255,255,255,.22);
    background:rgba(255,255,255,.08)}
 .picker-card::after{content:'';position:absolute;top:-40%;right:-30%;width:140px;height:140px;
    border-radius:50%;background:radial-gradient(circle,var(--pcol,rgba(245,130,31,.18)),transparent 70%);
    pointer-events:none}
 .picker-avatar{width:46px;height:46px;border-radius:14px;display:flex;align-items:center;
    justify-content:center;font-weight:700;font-size:16px;color:#fff;margin-bottom:16px;
    background:var(--pgrad,linear-gradient(135deg,var(--accent),#ff9d3f));
    box-shadow:0 6px 18px -4px var(--pshadow,rgba(245,130,31,.5))}
 .picker-card h3{color:#fff;font-size:16px;font-weight:600;margin:0 0 4px;letter-spacing:-.01em}
 .picker-card .pmeta{color:#9a9aa5;font-size:12px;margin:0 0 14px;word-break:break-all}
 .picker-card .pfoot{display:flex;align-items:center;justify-content:space-between}
 .picker-card .enter{color:#fff;font-size:12px;font-weight:600;opacity:.55;
    display:flex;align-items:center;gap:4px;transition:opacity .2s ease}
 .picker-card:hover .enter{opacity:1}
 .picker-empty{color:#75757f;font-size:13px;text-align:center;max-width:380px;line-height:1.6}
 .backbtn{background:rgba(255,255,255,.08);border:1px solid var(--line);color:var(--mut);
    border-radius:999px;padding:6px 16px 6px 12px;font:inherit;font-size:12px;font-weight:500;
    cursor:pointer;display:inline-flex;align-items:center;gap:5px;margin-right:6px}
 .backbtn:hover{border-color:#c9c9cd;color:var(--ink)}
 .companyband{background:linear-gradient(135deg,#fff4e8,#eef0ff);border:1px solid var(--line);
    border-radius:999px;padding:5px 14px;font-size:11px;font-weight:600;color:var(--dark);
    letter-spacing:.02em}

 /* ---- Animated grid backdrop behind the picker ---- */
 .picker{position:relative;overflow:hidden}
 .picker::before{content:'';position:absolute;inset:-10%;pointer-events:none;z-index:0;
    background-image:
      linear-gradient(rgba(255,255,255,.035) 1px, transparent 1px),
      linear-gradient(90deg, rgba(255,255,255,.035) 1px, transparent 1px);
    background-size:42px 42px;animation:gridpan 44s linear infinite}
 @keyframes gridpan{from{background-position:0 0}to{background-position:420px 420px}}
 .picker-head, .picker-grid{position:relative;z-index:1}

 /* ---- Picker card 3D tilt + live sparkline/pulse extras ---- */
 .picker-grid{perspective:1200px}
 .picker-card{transition:transform .12s ease,border-color .2s ease,background .2s ease}
 .picker-card .cardfoot{display:flex;align-items:center;justify-content:space-between;
    margin-top:10px;color:#9a9aa5;font-size:11px}
 .live-pulse{display:inline-block;width:7px;height:7px;border-radius:50%;background:#ff7b72;
    margin-right:5px;box-shadow:0 0 0 0 rgba(255,123,114,.6);animation:pulse-ring-crit 1.5s ease-out infinite}
 @keyframes pulse-ring-crit{0%{box-shadow:0 0 0 0 rgba(255,123,114,.55)}
    70%{box-shadow:0 0 0 7px rgba(255,123,114,0)}100%{box-shadow:0 0 0 0 rgba(255,123,114,0)}}

 /* ---- Skeleton shimmer (before first /api/status response lands) ---- */
 .skel{background:linear-gradient(90deg,rgba(255,255,255,.06) 25%,rgba(255,255,255,.12) 37%,
    rgba(255,255,255,.06) 63%);background-size:400% 100%;animation:shimmer 1.4s ease infinite;
    border-radius:8px}
 @keyframes shimmer{0%{background-position:100% 0}100%{background-position:0 0}}
 .skel-card{height:150px;border-radius:20px;background:rgba(255,255,255,.05);
    border:1px solid rgba(255,255,255,.08);overflow:hidden;position:relative}
 .skel-card::after{content:'';position:absolute;inset:0;
    background:linear-gradient(90deg,transparent,rgba(255,255,255,.06),transparent);
    background-size:200% 100%;animation:shimmer 1.4s ease infinite}
 .kpi.skel-card{height:78px;border:1px solid var(--line);background:#f4f4f5}

 /* ---- Live network map (dark "ops" panel insert on the light dashboard) ---- */
 .orbitwrap{background:#0b0d10;border:1px solid #1c2128;border-radius:16px;
    padding:18px 20px 14px;margin-bottom:22px}
 .orbitwrap h2{margin:0 0 6px;color:#8b949e}
 .orbitwrap .empty{color:#5b6472}

 /* ---- Terminal-style raw stream ---- */
 .terminal{background:#0b0d10;border:1px solid #1c2128;border-radius:14px;
    padding:12px 16px;font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12px;
    color:#9be9a8;max-height:420px;overflow:auto}
 .terminal .tline{opacity:0;animation:termIn .3s ease forwards;padding:3px 0;
    border-bottom:1px dashed rgba(255,255,255,.05)}
 .terminal .tline:last-child{border-bottom:none}
 .terminal .ts{color:#5b6472;margin-right:8px}
 .terminal .tag{color:#58a6ff;margin-left:8px}
 .terminal .tline.crit{color:#ff7b72}
 .terminal .tline.warn{color:#f0b429}
 .terminal .empty{color:#5b6472;font-style:italic}
 @keyframes termIn{from{opacity:0;transform:translateY(-3px)}to{opacity:1;transform:translateY(0)}}

 /* ---- Command palette (Ctrl+K) ---- */
 .cmdk-overlay{display:none;position:fixed;inset:0;background:rgba(10,10,12,.55);
    backdrop-filter:blur(3px);z-index:80;padding-top:12vh}
 .cmdk-overlay.open{display:block}
 .cmdk-box{max-width:560px;margin:0 auto;background:#15161a;border:1px solid rgba(255,255,255,.12);
    border-radius:14px;overflow:hidden;box-shadow:0 20px 60px rgba(0,0,0,.5)}
 .cmdk-input{width:100%;box-sizing:border-box;padding:16px 18px;font:15px 'Poppins',inherit;
    background:transparent;border:none;color:#fff;outline:none;border-bottom:1px solid rgba(255,255,255,.08)}
 .cmdk-results{max-height:320px;overflow:auto}
 .cmdk-item{padding:10px 18px;color:#c9c9d1;cursor:pointer;font-size:13px;
    display:flex;justify-content:space-between;align-items:center}
 .cmdk-item:hover,.cmdk-item.sel{background:rgba(255,255,255,.07);color:#fff}
 .cmdk-hint{padding:8px 18px;color:#5b6472;font-size:11px;border-top:1px solid rgba(255,255,255,.06)}

 /* ================= Parity Platform theme (light, Poppins, orange + indigo) ================= */
 :root{--bg:#f6fafd;--card:#fff;--ink:#111;--mut:#667085;--line:#e6eaf0;--dark:#111;
       --accent:#f59a1f;--accent2:#4f5bd9;--sky:#e8f4fd;--sky2:#bfe0f6;--slate:#4f4d4d;
       --ok:#16a34a;--warn:#d98a12;--crit:#e5483a;--off:#9aa1ab}
 body{background:radial-gradient(circle at 12% -5%,rgba(191,224,246,.55),transparent 42%),
      radial-gradient(circle at 92% 8%,rgba(245,154,31,.07),transparent 38%),var(--bg)}
 header{position:sticky;top:0;z-index:20;background:rgba(255,255,255,.88);
      backdrop-filter:blur(12px);-webkit-backdrop-filter:blur(12px);border-bottom:1px solid var(--line);flex-wrap:wrap}
 header::before{background:linear-gradient(90deg,var(--accent),var(--accent2))}
 header .logo,.picker-head .logo{width:22px;height:22px;border-radius:2px;border:2.5px solid #111;
      background:linear-gradient(#111 50%,#fff 50%);box-shadow:none}
 header .logo::after{display:none}
 .wordmark{font-weight:300;font-size:22px;letter-spacing:.06em;line-height:1;margin-left:-4px;margin-right:6px}
 header h1{font-size:14px;font-weight:600;color:var(--mut);padding-left:14px;border-left:1px solid var(--line)}
 .modebadge{color:#111;box-shadow:0 6px 16px -8px rgba(17,24,39,.3);white-space:nowrap}
 header .sub,header .meta{font-size:12px}
 .tabbtn{border-radius:999px;padding:8px 20px}
 .tabbtn.active{background:var(--accent2);border-color:var(--accent2);color:#fff;box-shadow:0 10px 22px -8px rgba(79,91,217,.6)}
 .ivbtn.active{background:var(--accent);border-color:var(--accent);box-shadow:0 8px 18px -8px rgba(245,154,31,.7)}
 .cp,.chartwrap,.card,.form,.kpi{border:1px solid var(--line);border-radius:20px;
      box-shadow:0 10px 30px -18px rgba(17,24,39,.18)}
 .cp:hover{border-color:#ffd9a3;box-shadow:0 18px 36px -18px rgba(245,154,31,.45)}
 .kpi{background:#fff}
 .kpi::before{background:radial-gradient(circle,rgba(191,224,246,.55),transparent 70%)}
 .kpi .value.money{color:var(--accent)}
 .a{border-radius:14px;box-shadow:0 6px 20px -16px rgba(17,24,39,.3)}
 .btn-sm.primary{background:var(--accent2);border-color:var(--accent2)}
 .btn-sm.primary:hover{background:#4049c2}
 .sev{display:inline-block;border-radius:999px;padding:1px 9px;font-size:10px;font-weight:600;
      text-transform:uppercase;letter-spacing:.04em;background:#eef0f4;color:#555}
 .sev.critical{background:#fdeceb;color:#b3301f}.sev.warning{background:#fff4de;color:#a86a00}
 .sev.info{background:#eaf2ff;color:#2f55c4}
 .chartlegend{color:var(--mut);font-size:11.5px;margin-top:8px;display:flex;flex-wrap:wrap;gap:4px 0}
 .dev-up{color:var(--accent)} .dev-down{color:var(--accent2)}
 .src-ws{background:#eef0ff;border-color:#c9cdf7;color:var(--accent2)}
 .src-api{background:#fff4e2;border-color:#f6d6a4;color:#b86e00}
 .badge.cat-cpo{background:#eef0ff;color:var(--accent2)}

 /* landing (light) */
 .picker{background:linear-gradient(180deg,#e6f3fd 0%,#f6fafd 420px,#fff 100%)}
 .picker::before{background-image:linear-gradient(rgba(79,91,217,.045) 1px,transparent 1px),
      linear-gradient(90deg,rgba(79,91,217,.045) 1px,transparent 1px)}
 .picker-head .logo{width:30px;height:30px;margin-bottom:18px;border-width:3px}
 .picker-head h1{color:#111;font-size:46px;font-weight:600;letter-spacing:-.035em;line-height:1.1}
 .picker-head p{color:#555;font-size:15px}
 .picker-card{background:#fff;border:1px solid var(--line);border-radius:24px;
      box-shadow:0 14px 34px -22px rgba(17,24,39,.35);backdrop-filter:none;-webkit-backdrop-filter:none}
 .picker-card:hover{background:#fff;border-color:#ffd9a3;box-shadow:0 24px 44px -22px rgba(245,154,31,.5)}
 .picker-card h3{color:#111}.picker-card .pmeta{color:var(--mut)}
 .picker-card .enter{color:#111}.picker-card .cardfoot{color:var(--mut)}
 .picker-card .spark{color:var(--accent2)}
 .picker-card.dark{background:var(--slate);border-color:var(--slate)}
 .picker-card.dark h3,.picker-card.dark .enter{color:#fff}
 .picker-card.dark .pmeta,.picker-card.dark .cardfoot{color:#d9d8d8}
 .picker-card.dark .spark{color:#fff}
 .picker-card.dark .picker-avatar{background:rgba(255,255,255,.16);box-shadow:none}
 .picker-card.add{border-style:dashed;border-color:#c9d3e0;display:flex;align-items:center;justify-content:center;
      min-height:150px;box-shadow:none;background:rgba(255,255,255,.6);color:#444}
 .picker-avatar.plus{margin:0 auto 10px;font-size:26px;background:#fff;color:var(--accent);
      border:1.5px dashed var(--accent);box-shadow:none}
 .picker-empty{color:var(--mut)}
 .orbitwrap{background:#fff;border:1px solid var(--line);border-radius:24px;
      box-shadow:0 14px 34px -22px rgba(17,24,39,.3)}
 .orbitwrap h2{color:var(--mut)} .orbitwrap .empty{color:var(--mut)}
 .orbitwrap svg{background:linear-gradient(180deg,#f4f9fe,#fff);border-radius:16px}
 .skel-card{background:#edf2f7;border:1px solid var(--line)}
 .backbtn{background:#fff;border:1px solid var(--line);color:#333}
 .companyband{background:#eef0ff;color:var(--accent2);border-color:#d6daf7}

 /* 3D stage */
 .stagebox{display:none;position:relative;overflow:hidden;border-radius:28px;width:100%;
      background:linear-gradient(180deg,#d9edfb 0%,#eef7fd 62%,#fff 100%);
      box-shadow:0 24px 50px -28px rgba(79,91,217,.45);border:1px solid #d7e8f6}
 .stagebox.ready{display:block}
 .stagebox.hero{max-width:980px;height:360px;margin-bottom:26px;z-index:1}
 .stagebox.fleet{height:400px;margin-bottom:6px}
 .no3d .stagebox{display:none!important}
 .stage-tip{display:none;position:absolute;z-index:3;pointer-events:none;background:#111;color:#fff;
      border-radius:12px;padding:8px 12px;font-size:12px;line-height:1.5;box-shadow:0 12px 30px rgba(0,0,0,.28);max-width:240px}
 .stage-labels{position:absolute;inset:0;pointer-events:none;overflow:hidden}
 .stage-label{position:absolute;left:0;top:0;background:rgba(255,255,255,.94);border:1px solid var(--line);
      border-radius:999px;padding:1px 10px;font-size:10.5px;font-weight:600;color:#111;white-space:nowrap;
      box-shadow:0 4px 10px -4px rgba(17,24,39,.25)}
 .stage-label.alert{background:#fdeceb;border-color:#f3c6bc;color:#b3301f}
 .stage-label.off{color:#8a919c}
 .stagehint{position:absolute;right:16px;bottom:12px;font-size:11px;color:var(--mut);pointer-events:none}
 .stage-legend{position:absolute;left:16px;bottom:12px;display:flex;gap:14px;font-size:11px;color:#444;
      background:rgba(255,255,255,.75);backdrop-filter:blur(6px);padding:5px 12px;border-radius:999px;z-index:2}
 .stage-legend span{display:inline-flex;align-items:center;gap:6px}
 .stage-legend i{width:9px;height:9px;border-radius:50%;display:inline-block}
 @media (prefers-reduced-motion:reduce){.picker::before{animation:none}}
 @media (max-width:700px){.picker-head h1{font-size:30px}.stagebox.hero{height:260px}.stagebox.fleet{height:300px}.stagehint{display:none}}
</style></head><body>

<div id="companyPicker" class="picker">
  <div class="picker-head">
    <span class="logo"></span>
    <h1>Which integration do you want to see?</h1>
    <p>Pick a partner to jump straight into its live view, or open the full fleet
       overview across every connected charge point.</p>
  </div>
  <div id="heroStage" class="stagebox hero"></div>
  <div id="networkMap" class="orbitwrap" style="max-width:980px;width:100%;margin-bottom:28px"></div>
  <div class="picker-grid" id="pickerGrid">
    <div class="skel-card"></div><div class="skel-card"></div><div class="skel-card"></div>
  </div>
</div>

<div id="dashboardApp" class="hide">
<header><span class="logo"></span><span class="wordmark">PARITY</span><h1>OCPP Live Monitor</h1>
 <button class="backbtn" onclick="showPicker()">&larr; Companies</button>
 <span id="companyBand" class="companyband hide"></span>
 <span class="sub" id="headerSub">charge points &rarr; central system &rarr; anomaly detection</span>
 <span id="counts" class="sub" style="margin-left:10px"></span>
 <button id="retargetBtn" class="tabbtn hide" onclick="retargetSingle()"
   style="font-size:11px;padding:5px 12px;margin-left:8px">Change target charger</button>
 <span id="modeBadge" class="modebadge" style="cursor:pointer" onclick="changeMode()"
   title="Click to switch mode"><span class="pip"></span><span id="modeText">cpo</span></span>
 <button class="backbtn" onclick="openCmdk()" title="Quick jump (Ctrl/Cmd+K)"
   style="margin-left:8px;margin-right:0">&#8984;K Jump to...</button>
</header>
<main>
 <div class="tabs">
   <button class="tabbtn active" id="tabLiveBtn" onclick="showTab('live')">Live</button>
   <button class="tabbtn" id="tabAlertsBtn" onclick="showTab('alerts')">Alerts</button>
   <button class="tabbtn" id="tabEventsBtn" onclick="showTab('events')">Events</button>
   <button class="tabbtn" id="tabStatsBtn" onclick="showTab('stats')">Statistics</button>
 </div>

 <div id="tabLive">
   <div id="execSummary" class="execgrid">
     <div class="kpi skel-card"></div><div class="kpi skel-card"></div>
     <div class="kpi skel-card"></div><div class="kpi skel-card"></div>
   </div>
   <h2>Fleet view</h2>
   <div id="fleetStage" class="stagebox fleet">
     <div class="stage-legend"><span><i style="background:#1fb56a"></i>Available</span>
       <span><i style="background:#4f5bd9"></i>Charging</span><span><i style="background:#9aa1ab"></i>Offline</span>
       <span><i style="background:#e5483a"></i>Open alert</span></div>
     <div class="stagehint">drag to rotate &middot; hover for details &middot; click to open</div>
   </div>
   <h2>Charge points</h2>
   <div id="cps" class="grid"></div>
   <h2 id="partnersHeader" class="hide">Roaming partners (OCPI)</h2>
   <div id="partners" class="grid hide"></div>
   <div class="ivrow" style="align-items:center;margin-top:22px">
     <button class="tabbtn" id="rawToggleBtn" onclick="toggleRaw()" style="font-size:12px;padding:5px 14px">
       Show raw stream</button>
   </div>
   <div id="rawSection" class="hide">
     <h2>Raw stream <span style="text-transform:none;letter-spacing:0;font-weight:400">
       &mdash; every accepted message (OCPP + OCPI), not just anomalies</span></h2>
     <div class="filterrow">
       <span style="color:var(--mut);font-size:12px">Filter:</span>
       <select id="rawEventFilter" onchange="tick()"><option value="">All event types</option></select>
       <input id="rawDeviceFilter" type="text" placeholder="Device / partner id" oninput="tick()"
         style="min-width:180px">
     </div>
     <div id="rawFeed" class="terminal"></div>
   </div>
 </div>

 <div id="tabAlerts" class="hide">
   <h2>Alerts <span style="text-transform:none;letter-spacing:0;font-weight:400">
     &mdash; every detected anomaly, awaiting triage</span></h2>
   <div id="alertsFeed" class="feed"></div>
 </div>

 <div id="tabEvents" class="hide">
   <h2>Events <span style="text-transform:none;letter-spacing:0;font-weight:400">
     &mdash; alerts escalated for investigation</span></h2>
   <div class="ivrow" id="eventStatusRow">
     <button class="ivbtn active" data-status="" onclick="setEventStatusFilter('')">All</button>
     <button class="ivbtn" data-status="active" onclick="setEventStatusFilter('active')">Active</button>
     <button class="ivbtn" data-status="solved" onclick="setEventStatusFilter('solved')">Solved</button>
     <button class="ivbtn" data-status="false_alarm" onclick="setEventStatusFilter('false_alarm')">False alarm</button>
   </div>
   <div id="eventsFeed" class="feed"></div>
 </div>

 <div id="tabStats" class="hide">
   <h2>Statistical averages &middot; seasonality-corrected</h2>
   <div class="ivrow" id="ivrow"></div>
   <div class="chartwrap"><div id="chart"></div></div>
   <table class="stats" id="statsTable"></table>
 </div>
</main>
<script>
function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}

// ---- Small shared helpers ----
// Scoping to a company is a match against a *list* of lowercase patterns,
// not just the company's display name - real charge-point / partner ids are
// usually short tokens ("Magenta-CP-01"), not the full company name
// ("Magenta Austria"), so matching only the name silently hid every real
// station/alert/event for that company. The server derives this pattern
// list per integration (its own name, the first word of its name, plus
// whatever the admin typed into "Charge point / partner ID match" when
// registering it) and sends it back as integration.cp_patterns; see
// scopePatterns() below for how a company name is turned into that list.
function scopePatterns(name){
  if (!name) return [];
  const integ = (LAST_DATA && LAST_DATA.integrations || []).find(i => i.name === name);
  if (integ && Array.isArray(integ.cp_patterns) && integ.cp_patterns.length){
    return integ.cp_patterns.map(p => String(p).toLowerCase());
  }
  return [name.toLowerCase()]; // fallback for integrations persisted before cp_patterns existed
}
// Anomalies/events created by the system itself (adding an integration,
// escalating an alert, ...) carry cp_id "system", not a real charge point -
// so matching on cp_id alone never attributes them to the company they are
// actually about. Also checking the message text (which names the company,
// e.g. "New integration registered: 'test_partner' ...") fixes that.
// `patterns` is an array from scopePatterns(); an empty array means "no
// scope" (matches everything), same as the old falsy-scope behavior.
function anomalyMatchesScope(a, patterns){
  if (!patterns || !patterns.length) return true;
  const hay = ((a.cp_id||'') + ' ' + (a.message||'')).toLowerCase();
  return patterns.some(p => p && hay.includes(p));
}

// Smoothly tweens a number display instead of letting it jump between polls -
// reads/writes el.dataset.val so repeated calls ease from the last value.
function animateNumber(el, to, opts){
  if (!el) return;
  opts = opts || {};
  const decimals = opts.decimals || 0, prefix = opts.prefix || '', suffix = opts.suffix || '';
  const duration = opts.duration || 600;
  const from = parseFloat(el.dataset.val || '0') || 0;
  el.dataset.val = to;
  if (Math.abs(to - from) < Math.pow(10, -decimals) / 2){
    el.textContent = prefix + to.toLocaleString(undefined,
      {minimumFractionDigits:decimals, maximumFractionDigits:decimals}) + suffix;
    return;
  }
  const start = performance.now();
  (function step(now){
    const t = Math.min(1, (now - start) / duration);
    const eased = 1 - Math.pow(1 - t, 3);
    const cur = from + (to - from) * eased;
    el.textContent = prefix + cur.toLocaleString(undefined,
      {minimumFractionDigits:decimals, maximumFractionDigits:decimals}) + suffix;
    if (t < 1) requestAnimationFrame(step);
  })(start);
}

// Buckets a scoped set of anomalies into hourly counts over the last N hours
// and returns a tiny inline SVG sparkline - a glance at recent alert volume
// right on the picker card, before you even enter that company.
function sparklineSvg(anomalies, patterns, buckets){
  buckets = buckets || 16;
  const now = Date.now(), bucketMs = 3600 * 1000;
  const counts = new Array(buckets).fill(0);
  (anomalies || []).forEach(a=>{
    if (!anomalyMatchesScope(a, patterns)) return;
    const t = Date.parse(a.ts);
    if (isNaN(t)) return;
    const idx = buckets - 1 - Math.floor((now - t) / bucketMs);
    if (idx >= 0 && idx < buckets) counts[idx]++;
  });
  const max = Math.max(1, ...counts);
  const w = 132, h = 28;
  const stepX = w / (buckets - 1);
  const pts = counts.map((c,i)=>`${(i*stepX).toFixed(1)},${(h - (c/max)*(h-5) - 2).toFixed(1)}`).join(' ');
  return `<svg class="spark" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" style="display:block;overflow:visible">
    <polyline points="${pts}" fill="none" stroke="currentColor" stroke-opacity=".8" stroke-width="1.8"
      stroke-linejoin="round" stroke-linecap="round"/>
  </svg>`;
}

// ---- Company picker (landing screen) ----
let CURRENT_COMPANY = null;
function initials(name){
  const parts = name.replace(/[_\-]+/g,' ').trim().split(/\s+/).slice(0,2);
  return parts.map(w=>w[0]).join('').toUpperCase() || '?';
}
const CARD_THEMES = {
  cpo: {grad:'linear-gradient(135deg,#4f5bd9,#7480ee)', shadow:'rgba(79,91,217,.40)', glow:'rgba(79,91,217,.14)'},
  emsp: {grad:'linear-gradient(135deg,#f59a1f,#ffb84d)', shadow:'rgba(245,154,31,.40)', glow:'rgba(245,154,31,.16)'},
  single_charger: {grad:'linear-gradient(135deg,#7c3de0,#b57cf0)', shadow:'rgba(124,61,224,.45)', glow:'rgba(124,61,224,.18)'},
};
const CAT_LABEL = {cpo:'CPO', emsp:'eMSP / roaming', single_charger:'Single charger'};

function cardExtras(d, patterns){
  const alerts = (d.anomalies||[]).filter(a=>(a.triage||'open')==='open' && anomalyMatchesScope(a, patterns));
  const hasCritical = alerts.some(a=>a.severity==='critical');
  const spark = sparklineSvg(d.anomalies||[], patterns);
  return `<div class="cardfoot">
      <span>${hasCritical ? '<span class="live-pulse"></span>' : ''}${alerts.length} open alert${alerts.length===1?'':'s'}</span>
    </div>${spark}`;
}
function renderPicker(d){
  const grid = document.getElementById('pickerGrid');
  if (!grid) return;
  const integrations = d.integrations || [];
  const totalCps = Object.keys(d.charge_points||{}).length;
  const totalPartners = Object.keys(d.partners||{}).length;
  let html = `<div class="picker-card dark" onclick="enterCompany(null)">
      <div class="picker-avatar">ALL</div>
      <h3>Full fleet overview</h3>
      <div class="pmeta">${totalCps} charge point${totalCps===1?'':'s'}${totalPartners?` &middot; ${totalPartners} roaming partner${totalPartners===1?'':'s'}`:''}</div>
      <div class="pfoot"><span></span><span class="enter">Enter &rarr;</span></div>
      ${cardExtras(d, [])}
    </div>`;
  html += integrations.map(i=>{
    const th = CARD_THEMES[i.category] || CARD_THEMES.cpo;
    let host = i.endpoint_url;
    try{ host = new URL(i.endpoint_url).host || host; }catch(e){}
    // Company name goes into a data attribute, not an inline onclick string -
    // a name containing an apostrophe (e.g. "O'Brien Energy") would otherwise
    // break the generated JS and leave the card dead. The click listener is
    // attached below, after the grid is in the DOM.
    return `<div class="picker-card" style="--pgrad:${th.grad};--pshadow:${th.shadow};--pcol:${th.glow}"
        data-company="${esc(i.name)}">
      <div class="picker-avatar">${esc(initials(i.name))}</div>
      <h3>${esc(i.name)}</h3>
      <div class="pmeta">${esc(host)}</div>
      <div class="pfoot"><span class="stat" style="margin-left:0">${esc(CAT_LABEL[i.category]||i.category)}</span>
        <span class="enter">Enter &rarr;</span></div>
      ${cardExtras(d, scopePatterns(i.name))}
    </div>`;
  }).join('');
  html += `<div class="picker-card add" onclick="showAddIntegrationModal()">
      <div style="text-align:center">
        <div class="picker-avatar plus">+</div>
        <div style="font-size:13px;font-weight:600">Add integration</div>
      </div>
    </div>`;
  if (!integrations.length){
    html += `<div class="picker-empty" style="grid-column:1/-1;margin-top:10px">
      No integrations registered yet &mdash; click "+ Add integration" above to register your first partner.</div>`;
  }
  grid.innerHTML = html;
  grid.querySelectorAll('.picker-card').forEach(card=>{
    card.addEventListener('mousemove', e=>{
      const r = card.getBoundingClientRect();
      const px = (e.clientX - r.left) / r.width - 0.5;
      const py = (e.clientY - r.top) / r.height - 0.5;
      card.style.transform = `translateY(-4px) rotateX(${(-py*7).toFixed(2)}deg) rotateY(${(px*7).toFixed(2)}deg)`;
    });
    card.addEventListener('mouseleave', ()=>{ card.style.transform = ''; });
    if (card.dataset.company !== undefined){
      card.addEventListener('click', ()=> enterCompany(card.dataset.company));
    }
  });
}
function showPicker(){
  document.getElementById('companyPicker').classList.remove('hide');
  document.getElementById('dashboardApp').classList.add('hide');
}
function enterCompany(name){
  CURRENT_COMPANY = name;
  document.getElementById('companyPicker').classList.add('hide');
  document.getElementById('dashboardApp').classList.remove('hide');
  const band = document.getElementById('companyBand');
  const sub = document.getElementById('headerSub');
  // The mode badge (cpo/roaming/single) is a server-wide setting - it opens
  // or closes network doors for every integration at once, not just the one
  // being viewed. Changing it only makes sense from the full-fleet view, so
  // it's hidden while scoped into a specific company to avoid the false
  // impression that it applies to just that company.
  document.getElementById('modeBadge').classList.toggle('hide', !!name);
  if (name){
    band.textContent = name; band.classList.remove('hide');
    sub.textContent = `scoped to "${name}" — matches charge point / partner ids containing this name`;
  } else {
    band.classList.add('hide');
    sub.textContent = 'charge points → central system → anomaly detection (mode switch below applies to the whole server)';
  }
  showTab('live');
  tick();
}

// ---- Add-integration modal (opened from the "+" card on the picker) ----
function showAddIntegrationModal(){
  document.getElementById('modalBody').innerHTML = `
    <div class="dtitle">Add integration</div>
    <div class="form" style="max-width:none;padding:0;border:none;box-shadow:none;margin:0">
      <label>Partner name</label>
      <input id="intName" type="text" placeholder="e.g. chris_evloader">
      <label>Category</label>
      <select id="intCategory">
        <option value="cpo">CPO</option>
        <option value="emsp">eMSP / roaming partner</option>
        <option value="single_charger">Single charger</option>
      </select>
      <label>Endpoint URL</label>
      <input id="intUrl" type="text" placeholder="https://...">
      <label>Charge point / partner ID match <span style="font-weight:400;color:var(--mut)">(optional)</span></label>
      <input id="intCpMatch" type="text" placeholder="e.g. magenta-cp-, magenta_">
      <div style="font-size:11px;color:var(--mut);margin:-6px 0 10px">
        Comma-separated prefixes/tokens found in this partner's charge point or partner ids -
        used to attribute its stations, alerts and events to this card once you scope into it.
        Defaults to the partner name if left blank.</div>
      <label>Auth token</label>
      <input id="intToken" type="text" placeholder="Bearer token for this integration">
      <label>Your admin token (to authorize this change)</label>
      <input id="intAdminToken" type="text" placeholder="required">
      <div class="rowactions" style="margin-top:16px">
        <button class="btn-sm primary" onclick="addIntegration()">Add integration</button>
      </div>
      <div id="intError" style="color:var(--crit);font-size:12px;margin-top:8px"></div>
    </div>`;
  document.getElementById('modalOverlay').classList.add('open');
}
async function addIntegration(){
  const name = document.getElementById('intName').value.trim();
  const category = document.getElementById('intCategory').value;
  const endpoint_url = document.getElementById('intUrl').value.trim();
  const cp_match = document.getElementById('intCpMatch').value.trim();
  const auth_token = document.getElementById('intToken').value.trim();
  const token = document.getElementById('intAdminToken').value.trim();
  const err = document.getElementById('intError');
  if (!name || !endpoint_url || !token){ err.textContent = 'Name, endpoint URL, and admin token are required.'; return; }
  const r = await fetch('/api/integrations', {method:'POST',
    headers:{'Content-Type':'application/json','Authorization':'Bearer '+token},
    body: JSON.stringify({name, category, endpoint_url, auth_token: auth_token || null,
                          cp_match: cp_match || null})});
  const d = await r.json();
  if (!r.ok){ err.textContent = 'Error: '+(d.error||r.status); return; }
  closeDetail();
  tick();
}

const TABS = ['live','alerts','events','stats'];
function showTab(t){
  TABS.forEach(x=>{
    document.getElementById('tab'+cap(x)).classList.toggle('hide', t!==x);
    document.getElementById('tab'+cap(x)+'Btn').classList.toggle('active', t===x);
  });
  if (t==='stats') loadStats();
  if (LAST_DATA) renderAlerts(LAST_DATA); // refresh triage-dependent tabs immediately
  if (LAST_DATA) renderEvents(LAST_DATA);
}
function cap(s){ return s==='live'?'Live':s==='alerts'?'Alerts':s==='events'?'Events':'Stats'; }
// ---- Executive summary KPIs: built once, then eased between values so a
// number glides instead of jumping on every 1.5s poll. ----
// Mirrors the server's AUDIT_ANOMALY_TYPES (monitor_server.py) - operator
// actions (adding an integration, escalating an alert, ...) are not fleet
// problems and must not move the Fleet Health score or count as an
// incident, scoped or not.
const AUDIT_ANOMALY_TYPES = new Set(['integration_added', 'mode_changed',
                                     'single_target_changed', 'event_created']);
const HEALTH_WINDOW_MS = 3600 * 1000; // matches HEALTH_WINDOW_S server-side
// The Exec Summary tiles previously always showed whole-fleet numbers, even
// while scoped into a single company - misleading in a client demo (a
// customer sees €X impact and 0 charge points for their own card in the
// same screen). Health/critical/warning and the flagged financial impact
// can be recomputed correctly for the scope from the already-filtered
// anomaly list (each now carries its own impact_eur/impact_wh - see
// add_anomaly() call sites in monitor_server.py); Active Now uses the
// already-scoped cps/partners lists. Energy Monitored (total kWh/sessions)
// can't be scoped today - the session-history log isn't tagged per charge
// point - so it stays whole-fleet and is labelled as such rather than
// showing a number that looks like it belongs to just this company.
function computeScopedSummary(d, patterns, cps, partners){
  const base = d.summary || {};
  if (!patterns.length) return {...base, scoped: false};
  const cutoff = Date.now() - HEALTH_WINDOW_MS;
  let crit = 0, warn = 0, impactEur = 0, impactWh = 0;
  (d.anomalies || []).forEach(a=>{
    if (AUDIT_ANOMALY_TYPES.has(a.type) || !anomalyMatchesScope(a, patterns)) return;
    const det = a.details || {};
    if (typeof det.impact_eur === 'number') impactEur += det.impact_eur;
    if (typeof det.impact_wh === 'number') impactWh += det.impact_wh;
    const t = Date.parse(a.ts);
    if (!isNaN(t) && t >= cutoff){
      if (a.severity === 'critical') crit++;
      else if (a.severity === 'warning') warn++;
    }
  });
  return {
    scoped: true,
    health_score: Math.max(0, Math.round(100 - crit * 6 - warn * 2)),
    critical_count: crit, warning_count: warn,
    financial_impact_eur: Math.round(impactEur * 100) / 100,
    energy_flagged_kwh: Math.round(impactWh / 10) / 100,
    total_energy_kwh: base.total_energy_kwh || 0, total_sessions: base.total_sessions || 0,
    active_stations: cps.filter(c=>(c.status||'').toLowerCase()==='online').length,
    active_partners: partners.filter(p=>(p.status||'').toLowerCase()==='online').length,
  };
}
const EXEC_RING_CIRC = 2 * Math.PI * 23;
function renderExecSummary(s){
  const el = document.getElementById('execSummary');
  if (!el.dataset.built){
    el.innerHTML = `
      <div class="kpi" style="display:flex;align-items:center;gap:14px">
        <svg width="54" height="54" viewBox="0 0 54 54" style="flex:none;transform:rotate(-90deg)">
          <circle cx="27" cy="27" r="23" fill="none" stroke="var(--line)" stroke-width="5"/>
          <circle id="healthRing" cx="27" cy="27" r="23" fill="none" stroke="var(--ok)" stroke-width="5"
            stroke-linecap="round" stroke-dasharray="${EXEC_RING_CIRC.toFixed(1)}"
            stroke-dashoffset="0" style="transition:stroke-dashoffset .6s ease,stroke .3s ease"/>
        </svg>
        <div><div class="label">Fleet Health</div>
          <div class="value" id="feHealth">100%</div>
          <div class="sub" id="feHealthSub">0 critical &middot; 0 warning</div></div>
      </div>
      <div class="kpi"><div class="label">Financial Impact Flagged</div>
        <div class="value money" id="feMoney">&euro;0.00</div>
        <div class="sub" id="feMoneySub">0.0 kWh in flagged discrepancies</div></div>
      <div class="kpi"><div class="label">Energy Monitored</div>
        <div class="value" id="feEnergy">0</div>
        <div class="sub" id="feEnergySub">kWh across 0 sessions</div></div>
      <div class="kpi"><div class="label">Active Now</div>
        <div class="value" id="feActive">0</div>
        <div class="sub" id="feActiveSub">stations online</div></div>`;
    el.dataset.built = '1';
  }
  const pct = Math.max(0, Math.min(100, s.health_score ?? 100));
  const healthClass = pct >= 85 ? 'health-good' : pct < 60 ? 'health-bad' : '';
  const ring = document.getElementById('healthRing');
  ring.style.strokeDashoffset = (EXEC_RING_CIRC * (1 - pct/100)).toFixed(1);
  ring.style.stroke = pct >= 85 ? 'var(--ok)' : pct < 60 ? 'var(--crit)' : 'var(--warn)';
  const feHealth = document.getElementById('feHealth');
  feHealth.className = 'value ' + healthClass;
  animateNumber(feHealth, pct, {suffix:'%'});
  document.getElementById('feHealthSub').textContent =
    `${s.critical_count||0} critical · ${s.warning_count||0} warning`;
  animateNumber(document.getElementById('feMoney'), s.financial_impact_eur||0, {decimals:2, prefix:'€'});
  document.getElementById('feMoneySub').textContent =
    `${(s.energy_flagged_kwh||0).toFixed(1)} kWh in flagged discrepancies`;
  animateNumber(document.getElementById('feEnergy'), s.total_energy_kwh||0, {decimals:0});
  document.getElementById('feEnergySub').textContent = `kWh across ${s.total_sessions||0} sessions`
    + (s.scoped ? ' (whole fleet)' : '');
  const feActive = document.getElementById('feActive');
  if (s.active_partners){
    feActive.textContent = `${s.active_stations||0} / ${s.active_partners}`;
    document.getElementById('feActiveSub').textContent = 'stations / partners online';
  } else {
    animateNumber(feActive, s.active_stations||0, {decimals:0});
    document.getElementById('feActiveSub').textContent = 'stations online';
  }
}

// ---- Live network map: a hub-and-spoke view of every registered
// integration, with a small moving pulse along each link standing in for
// live data flow, and a ring alarm around any node with an open critical
// alert - a glance at "is this being watched right now". ----
function renderNetworkMap(d){
  const el = document.getElementById('networkMap');
  if (!el) return;
  const integrations = d.integrations || [];
  const w = 760, h = 240, cx = w/2, cy = h/2, r = 88;
  const n = integrations.length;
  let lines = '', pulses = '', nodes = '';
  integrations.forEach((i, idx)=>{
    const angle = (idx / Math.max(n, 1)) * 2 * Math.PI - Math.PI/2;
    const x = (cx + r * Math.cos(angle)).toFixed(1), y = (cy + r * Math.sin(angle)).toFixed(1);
    const patterns = scopePatterns(i.name);
    const open = (d.anomalies||[]).filter(a=>(a.triage||'open')==='open' && anomalyMatchesScope(a, patterns));
    const hasCrit = open.some(a=>a.severity==='critical');
    const hasWarn = open.some(a=>a.severity==='warning');
    const color = hasCrit ? '#ff7b72' : hasWarn ? '#f0b429' : '#3fb950';
    lines += `<line x1="${cx}" y1="${cy}" x2="${x}" y2="${y}" stroke="${color}" stroke-opacity=".35" stroke-width="1.5"/>`;
    pulses += `<circle r="3" fill="${color}"><animateMotion dur="${(2.2+(idx%3)*.4).toFixed(1)}s"
      repeatCount="indefinite" path="M${cx},${cy} L${x},${y}"/></circle>`;
    // data-company, not an inline onclick with an interpolated name - see the
    // matching comment in renderPicker() for why (apostrophe in the name
    // would otherwise break the generated JS and leave the node dead).
    nodes += `<g style="cursor:pointer" data-company="${esc(i.name)}">
      <circle cx="${x}" cy="${y}" r="20" fill="#15161a" stroke="${color}" stroke-width="2"/>
      <text x="${x}" y="${(parseFloat(y)+4).toFixed(1)}" text-anchor="middle" font-size="10"
        fill="#e6e6ea" font-weight="600" font-family="Poppins,sans-serif">${esc(initials(i.name))}</text>
      ${hasCrit ? `<circle cx="${x}" cy="${y}" r="20" fill="none" stroke="#ff7b72" stroke-width="1.5">
        <animate attributeName="r" values="20;30;20" dur="1.6s" repeatCount="indefinite"/>
        <animate attributeName="opacity" values=".7;0;.7" dur="1.6s" repeatCount="indefinite"/>
      </circle>` : ''}
    </g>`;
  });
  el.innerHTML = `<h2 style="margin-top:0">Live network</h2>
    <svg viewBox="0 0 ${w} ${h}" style="width:100%;height:${n?220:140}px;display:block">
      ${lines}
      <circle cx="${cx}" cy="${cy}" r="30" fill="#1c1c1f" stroke="#3d3de0" stroke-width="2"/>
      <text x="${cx}" y="${cy-3}" text-anchor="middle" font-size="10" fill="#e6e6ea"
        font-weight="700" font-family="Poppins,sans-serif">PARITY</text>
      <text x="${cx}" y="${cy+10}" text-anchor="middle" font-size="8" fill="#8b949e"
        font-family="Poppins,sans-serif">monitor</text>
      ${pulses}
      ${nodes}
    </svg>
    ${n===0 ? '<div class="empty">No integrations registered yet &mdash; add one from the company picker and it will appear here as a live node.</div>' : ''}`;
  el.querySelectorAll('[data-company]').forEach(g=>{
    g.addEventListener('click', ()=> enterCompany(g.dataset.company));
  });
}

let LAST_DATA = null;
async function tick(){
  const r = await fetch('/api/status'); const d = await r.json();
  LAST_DATA = d;
  renderPicker(d);
  renderNetworkMap(d);
  const patterns = scopePatterns(CURRENT_COMPANY);
  let cps = Object.values(d.charge_points).sort((a,b)=>a.cp_id.localeCompare(b.cp_id));
  let partners = Object.values(d.partners||{}).sort((a,b)=>a.partner_id.localeCompare(b.partner_id));
  let anomalies = [...d.anomalies];
  if (patterns.length){
    cps = cps.filter(c=>patterns.some(p=>c.cp_id.toLowerCase().includes(p)));
    partners = partners.filter(p=>patterns.some(pp=>p.partner_id.toLowerCase().includes(pp)));
    anomalies = anomalies.filter(a=>anomalyMatchesScope(a, patterns));
  }
  document.getElementById('counts').textContent =
    `${cps.length} stations` + (partners.length?` · ${partners.length} partners`:'') +
    ` · ${anomalies.length} anomalies` + (patterns.length?' (filtered)':'');
  document.getElementById('modeText').textContent = d.mode || 'cpo';
  // Same reasoning as the mode badge: retargeting the single-charger mode is
  // also a server-wide setting, so only offer it from the full-fleet view.
  document.getElementById('retargetBtn').classList.toggle('hide', d.mode !== 'single' || !!CURRENT_COMPANY);
  const modeColors = {cpo:['#eef0ff','#c9cdf7',getComputedStyle(document.documentElement).getPropertyValue('--accent2')],
                       roaming:['#fff2e4','#f6c894',getComputedStyle(document.documentElement).getPropertyValue('--accent')],
                       single:['#f4f0ff','#dcc9f7','#7c3de0']};
  const mc = modeColors[d.mode] || modeColors.cpo;
  const badge = document.getElementById('modeBadge');
  badge.style.background = `linear-gradient(135deg, ${mc[0]}, #ffffff)`;
  badge.style.borderColor = mc[1];
  badge.querySelector('.pip').style.background = mc[2];
  badge.querySelector('.pip').style.boxShadow = `0 0 8px ${mc[2]}`;

  renderExecSummary(computeScopedSummary(d, patterns, cps, partners));
  LAST_CPS = cps; updateStages(d, cps);
  document.getElementById('cps').innerHTML = cps.map(c=>{
    const st=(c.status||'').toLowerCase();
    const live = st==='online';
    const dotCls = live ? 'online' : (st==='connecting' ? 'connecting' : 'offline');
    const txn = c.transaction ? `Txn #${c.transaction.id} · ${((c.transaction.last_energy_wh-c.transaction.meter_start)/1000).toFixed(2)} kWh` : 'idle';
    const srcLabel = c.source==='api' ? 'Log Forwarding' : c.source==='websocket' ? 'Direct OCPP' : '';
    const srcClass = c.source==='api' ? 'src-api' : 'src-ws';
    // data-cp, not an inline onclick with an interpolated id - same
    // apostrophe-safety reasoning as the picker card / network map node.
    return `<div class="cp clickable" data-cp="${esc(c.cp_id)}"><div class="id"><span class="dot ${dotCls}"></span>${esc(c.cp_id)}
      ${srcLabel?`<span class="stat ${srcClass}">${srcLabel}</span>`:''}</div>
      <div class="row"><span>${live ? esc(c.status) : (st==='connecting' ? 'Connecting' : 'Offline')}</span><span>${live ? esc(c.connector_status||'') : '&mdash;'}</span></div>
      <div class="row"><span>${live ? esc(txn) : '&mdash;'}</span></div>
      <div class="row"><span>${esc(c.vendor||'')} ${esc(c.model||'')}</span></div></div>`;
  }).join('') || '<div class="empty">No charge points connected yet.</div>';
  document.getElementById('cps').querySelectorAll('.clickable[data-cp]').forEach(el=>{
    el.addEventListener('click', ()=> showDetail('station', el.dataset.cp));
  });

  const showPartners = partners.length > 0 || d.mode === 'roaming';
  document.getElementById('partnersHeader').classList.toggle('hide', !showPartners);
  document.getElementById('partners').classList.toggle('hide', !showPartners);
  if (showPartners){
    document.getElementById('partners').innerHTML = partners.map(p=>{
      const st=(p.status||'').toLowerCase();
      return `<div class="cp clickable" data-partner="${esc(p.partner_id)}"><div class="id"><span class="dot ${st}"></span>${esc(p.partner_id)}
        <span class="stat src-api">OCPI</span></div>
        <div class="row"><span>${esc(p.status)}</span><span>${p.session_count||0} sessions</span></div>
        <div class="row"><span>${p.cdr_count||0} CDRs</span></div></div>`;
    }).join('') || '<div class="empty">No roaming partners connected yet.</div>';
    document.getElementById('partners').querySelectorAll('.clickable[data-partner]').forEach(el=>{
      el.addEventListener('click', ()=> showDetail('partner', el.dataset.partner));
    });
  }

  // Raw stream: every accepted OCPP/OCPI message, scoped the same way,
  // plus its own dedicated event-type / device filters.
  if (d.mode === 'single' && !RAW_AUTO_OPENED){ RAW_AUTO_OPENED = true; toggleRaw(true); }
  let rawEvents = d.raw_events || [];
  if (patterns.length) rawEvents = rawEvents.filter(e => patterns.some(p=>e.id.toLowerCase().includes(p)));
  const evSel = document.getElementById('rawEventFilter');
  const kinds = [...new Set((d.raw_events||[]).map(e=>e.kind))].sort();
  const prevKind = evSel.value;
  evSel.innerHTML = '<option value="">All event types</option>' +
    kinds.map(k=>`<option value="${esc(k)}">${esc(k)}</option>`).join('');
  evSel.value = kinds.includes(prevKind) ? prevKind : '';
  const devFilter = (document.getElementById('rawDeviceFilter').value || '').trim().toLowerCase();
  if (evSel.value) rawEvents = rawEvents.filter(e => e.kind === evSel.value);
  if (devFilter) rawEvents = rawEvents.filter(e => e.id.toLowerCase().includes(devFilter));
  const rawList = [...rawEvents].reverse().slice(0,80);
  document.getElementById('rawFeed').innerHTML = rawList.map((e,i)=>
    `<div class="tline" style="animation-delay:${Math.min(i,20)*15}ms">
     <span class="ts">${esc(e.ts)}</span>${esc(e.id)} <span class="tag">${esc(e.kind)}</span>${e.summary?' &middot; '+esc(e.summary):''}
     <span class="tag" style="color:${e.source==='ocpi'?'#a5b4fc':'#7ee787'}">${e.source.toUpperCase()}</span></div>`
  ).join('') || '<div class="empty">No raw events yet.</div>';

  renderAlerts(d);
  renderEvents(d);
}

// ---- Alerts tab: every anomaly, awaiting triage ----
function renderAlerts(d){
  const el = document.getElementById('alertsFeed');
  if (!el) return;
  const patterns = scopePatterns(CURRENT_COMPANY);
  const allAlerts = [...(d.anomalies||[])].filter(a=>anomalyMatchesScope(a, patterns)).reverse();
  const alerts = allAlerts.slice(0, ALERT_LIMIT);
  const more = allAlerts.length - alerts.length;
  el.innerHTML = alerts.map(a=>{
    const triage = a.triage || 'open';
    return `<div class="a ${a.severity}">
      <div class="top"><div><b>${esc(a.cp_id)}</b> &middot; ${esc(a.message)}
        <span class="stat">${esc(a.type)}</span></div>
        <span class="badge ${esc(triage)}">${esc(triage)}</span></div>
      <div class="meta">#${a.id} &middot; ${esc(fmtTs(a.ts))} &middot; <span class="sev ${esc(a.severity)}">${esc(a.severity)}</span></div>
      ${triage==='open' ? `<div class="rowactions">
        <button class="btn-sm" onclick="alertAction(${a.id},'insignificant')">Insignificant</button>
        <button class="btn-sm primary" onclick="alertAction(${a.id},'escalate')">Escalate to Event</button>
      </div>` : ''}
    </div>`;
  }).join('') || `<div class="empty">${patterns.length ? 'No alerts for this company.' : 'No alerts yet.'}</div>`;
  if (more > 0){
    el.innerHTML += `<div style="text-align:center;margin-top:8px"><button class="tabbtn" onclick="ALERT_LIMIT+=25;renderAlerts(LAST_DATA)">Show 25 more (${more} older)</button></div>`;
  }
}
let ALERT_LIMIT = 25;
function fmtTs(iso){
  const t = Date.parse(iso);
  if (isNaN(t)) return String(iso == null ? '' : iso);
  return new Date(t).toLocaleString(undefined, {day:'2-digit', month:'short', year:'numeric',
    hour:'2-digit', minute:'2-digit', second:'2-digit'});
}
async function alertAction(id, action){
  const token = ADMIN_TOKEN || (ADMIN_TOKEN = prompt('Admin token (required to confirm this change):'));
  if (!token) return;
  const r = await fetch(`/api/alerts/${id}/${action}`, {method:'POST',
    headers:{'Content-Type':'application/json','Authorization':'Bearer '+token}, body:'{}'});
  if (!r.ok){ const d = await r.json().catch(()=>({})); alert('Error: '+(d.error||r.status)); ADMIN_TOKEN=null; return; }
  tick();
}
let ADMIN_TOKEN = null;

// ---- Events tab: alerts escalated for investigation ----
const TYPED_NIS2 = new Set();
let EVENT_STATUS_FILTER = '';
function setEventStatusFilter(status){
  EVENT_STATUS_FILTER = status;
  document.querySelectorAll('#eventStatusRow .ivbtn').forEach(b=>
    b.classList.toggle('active', b.dataset.status === status));
  if (LAST_DATA) renderEvents(LAST_DATA);
}
function renderEvents(d){
  const el = document.getElementById('eventsFeed');
  if (!el) return;
  // The whole feed is rebuilt from scratch on every ~1.5s poll, which would
  // otherwise reset the scroll position of any open, scrollable NIS2 box
  // back to the top mid-read. Capture it here and restore it below.
  const scrollPos = {};
  el.querySelectorAll('.nis2box[id]').forEach(box=>{ scrollPos[box.id] = box.scrollTop; });
  const patterns = scopePatterns(CURRENT_COMPANY);
  let events = [...(d.events||[])].filter(ev=>anomalyMatchesScope(ev, patterns));
  if (EVENT_STATUS_FILTER) events = events.filter(ev=>ev.status === EVENT_STATUS_FILTER);
  events = events.reverse();
  el.innerHTML = events.map(ev=>{
    const nis2Html = ev.nis2_document
      ? `<div class="nis2box" id="nis2-${ev.id}">${TYPED_NIS2.has(ev.id) ? esc(ev.nis2_document) : ''}</div>`
      : '';
    return `<div class="a ${ev.severity}">
      <div class="top"><div><b>${esc(ev.cp_id)}</b> &middot; ${esc(ev.message)}
        <span class="stat">${esc(ev.type)}</span></div>
        <span class="badge ${esc(ev.status)}">${esc(ev.status.replace('_',' '))}</span></div>
      <div class="meta">Event #${ev.id} (from alert #${ev.alert_id}) &middot; opened ${esc(fmtTs(ev.created_at))}</div>
      <div class="rowactions">
        <button class="btn-sm good" onclick="eventStatus(${ev.id},'active')">Mark Active</button>
        <button class="btn-sm good" onclick="eventStatus(${ev.id},'solved')">Mark Solved</button>
        <button class="btn-sm bad" onclick="eventStatus(${ev.id},'false_alarm')">False Alarm</button>
        <button class="btn-sm primary" onclick="genNis2(${ev.id})">Create NIS2 document</button>
      </div>
      ${nis2Html}
    </div>`;
  }).join('') || `<div class="empty">${EVENT_STATUS_FILTER || patterns.length
    ? 'No events match this filter.' : 'No events yet — escalate an alert to create one.'}</div>`;
  // Type out any NIS2 draft that just appeared for the first time; later
  // polls render it as plain text (via TYPED_NIS2) so it does not re-type
  // itself on every 1.5s refresh.
  events.forEach(ev=>{
    if (ev.nis2_document && !TYPED_NIS2.has(ev.id)){
      TYPED_NIS2.add(ev.id);
      typewriteInto(document.getElementById('nis2-'+ev.id), ev.nis2_document);
    }
  });
  Object.keys(scrollPos).forEach(id=>{
    const box = document.getElementById(id);
    if (box) box.scrollTop = scrollPos[id];
  });
}
function typewriteInto(el, text){
  if (!el) return;
  let i = 0;
  const timer = setInterval(()=>{
    i += 10;
    el.textContent = text.slice(0, i);
    if (i >= text.length){ el.textContent = text; clearInterval(timer); }
  }, 12);
}
async function eventStatus(id, status){
  const token = ADMIN_TOKEN || (ADMIN_TOKEN = prompt('Admin token (required to confirm this change):'));
  if (!token) return;
  const r = await fetch(`/api/events/${id}/status`, {method:'POST',
    headers:{'Content-Type':'application/json','Authorization':'Bearer '+token},
    body: JSON.stringify({status})});
  if (!r.ok){ const d = await r.json().catch(()=>({})); alert('Error: '+(d.error||r.status)); ADMIN_TOKEN=null; return; }
  tick();
}
async function genNis2(id){
  const token = ADMIN_TOKEN || (ADMIN_TOKEN = prompt('Admin token (required to confirm this change):'));
  if (!token) return;
  const r = await fetch(`/api/events/${id}/nis2`, {method:'POST',
    headers:{'Content-Type':'application/json','Authorization':'Bearer '+token}, body:'{}'});
  if (!r.ok){ const d = await r.json().catch(()=>({})); alert('Error: '+(d.error||r.status)); ADMIN_TOKEN=null; return; }
  tick();
}

let RAW_AUTO_OPENED = false;
function toggleRaw(forceOpen){
  const sec = document.getElementById('rawSection');
  const open = forceOpen === true ? true : sec.classList.contains('hide');
  sec.classList.toggle('hide', !open);
  document.getElementById('rawToggleBtn').textContent = open ? 'Hide raw stream' : 'Show raw stream';
}
async function retargetSingle(){
  const newId = prompt('Charge point ID to monitor from now on:');
  if (!newId) return;
  const token = prompt('Auth token (required to confirm this change):');
  if (!token) return;
  const r = await fetch('/api/single-cp-id', {method:'POST',
    headers:{'Content-Type':'application/json','Authorization':'Bearer '+token},
    body: JSON.stringify({cp_id: newId})});
  const d = await r.json();
  if (r.ok) alert('Now monitoring: '+d.single_cp_id); else alert('Error: '+(d.error||r.status));
  tick();
}
async function changeMode(){
  const m = prompt('New mode - one of: cpo, roaming, single');
  if (!m || !['cpo','roaming','single'].includes(m)) { if(m) alert('Must be cpo, roaming, or single'); return; }
  let body = {mode: m};
  if (m === 'single'){
    const id = prompt('Charge point ID to scope this monitor to:');
    if (!id) return;
    body.single_cp_id = id;
  }
  const token = prompt('Auth token (required to confirm this change):');
  if (!token) return;
  const r = await fetch('/api/mode', {method:'POST',
    headers:{'Content-Type':'application/json','Authorization':'Bearer '+token},
    body: JSON.stringify(body)});
  const d = await r.json();
  if (r.ok) alert('Mode switched to: '+d.mode); else alert('Error: '+(d.error||r.status));
  tick();
}
// ---- 3D stages (Parity-style low-poly chargers, served locally from /static) ----
let HERO = null, FLEET = null, LAST_CPS = [];
function stageItem(c, openRecent){
  const st = (c.status||'').toLowerCase(), online = st === 'online';
  const mine = openRecent.filter(a=>a.cp_id === c.cp_id);
  const alert = mine.some(a=>a.severity==='critical') ? 'critical' : mine.length ? 'warning' : 'none';
  const kwh = c.transaction ? ((c.transaction.last_energy_wh - c.transaction.meter_start)/1000) : 0;
  const tip = `<b>${esc(c.cp_id)}</b><br>${online ? esc(c.status) : 'Offline'}`
    + (online && c.transaction ? ` &middot; charging ${kwh.toFixed(2)} kWh` : '')
    + (c.vendor ? `<br><span style="opacity:.7">${esc(c.vendor)} ${esc(c.model||'')}</span>` : '')
    + (mine.length ? `<br><span style="color:#ff9b8d">${mine.length} open alert${mine.length>1?'s':''}</span>` : '');
  return {id:c.cp_id, status: online ? 'online' : 'offline', charging: !!c.transaction, alert, tip};
}
const HERO_DEMO = [
  {id:'demo-1', status:'online', charging:true, alert:'none', tip:'', decor:true},
  {id:'demo-2', status:'online', charging:false, alert:'none', tip:'', decor:true},
  {id:'demo-3', status:'online', charging:true, alert:'none', tip:'', decor:true},
];
function updateStages(d, cps){
  if (!HERO && !FLEET) return;
  const cutoff = Date.now() - HEALTH_WINDOW_MS;
  const openRecent = (d.anomalies||[]).filter(a=>!AUDIT_ANOMALY_TYPES.has(a.type)
    && (a.triage||'open')==='open' && Date.parse(a.ts) >= cutoff);
  if (FLEET) FLEET.update(cps.map(c=>stageItem(c, openRecent)));
  if (HERO){
    const all = Object.values(d.charge_points||{}).sort((a,b)=>a.cp_id.localeCompare(b.cp_id)).slice(0,4);
    const items = all.map(c=>({...stageItem(c, openRecent), tip:''}));
    for (let i=items.length;i<3;i++) items.push(HERO_DEMO[i]);
    HERO.update(items);
  }
}
function initStages(){
  try{
    const hero = document.getElementById('heroStage'), fleet = document.getElementById('fleetStage');
    HERO = ParityStage.create(hero, {mode:'hero'}); hero.classList.add('ready');
    FLEET = ParityStage.create(fleet, {mode:'fleet', onSelect: id=>showDetail('station', id)}); fleet.classList.add('ready');
    if (LAST_DATA) updateStages(LAST_DATA, LAST_CPS);
    else updateStages({charge_points:{}, anomalies:[]}, []);
  }catch(e){
    document.body.classList.add('no3d'); console.warn('3D stage disabled:', e);
  }
}
if (window.ParityStage) initStages(); else document.addEventListener('parity-stage-ready', initStages, {once:true});
setTimeout(()=>{ if (!window.ParityStage) document.body.classList.add('no3d'); }, 6000);

tick(); setInterval(tick, 1500);

// ---- Statistics tab ----
const INTERVALS = [["1min","1 min"],["5min","5 min"],["10min","10 min"],
  ["hourly","Hourly"],["daily","Daily"],["weekly","Weekly"],["yearly","Yearly"]];
let currentInterval = "daily";
document.getElementById('ivrow').innerHTML = INTERVALS.map(([k,label])=>
  `<button class="ivbtn ${k===currentInterval?'active':''}" data-iv="${k}" onclick="setInterval2('${k}')">${label}</button>`
).join('');
function setInterval2(k){
  currentInterval = k;
  document.querySelectorAll('.ivbtn').forEach(b=>b.classList.toggle('active', b.dataset.iv===k));
  loadStats();
}
async function loadStats(){
  const r = await fetch('/api/stats?interval='+currentInterval);
  const d = await r.json();
  renderChart(d.buckets);
  renderTable(d.buckets);
}
function niceMax(v){
  const p = Math.pow(10, Math.floor(Math.log10(Math.max(v, 1))));
  const f = v / p;
  return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10) * p;
}
function renderChart(buckets){
  const w=1000,h=320,padL=64,padR=16,padT=14,padB=38;
  const vals = buckets.map(b=>b.energy_wh);
  const bases = buckets.map(b=>b.seasonal_baseline_wh||0);
  const max = niceMax(Math.max(1, ...vals, ...bases));
  const innerH = h-padT-padB, innerW = w-padL-padR;
  const bw = innerW/Math.max(1,buckets.length);
  const yOf = v => padT + innerH - (v/max)*innerH;
  let grid='', bars='', line='', xl='';
  for (let i=0;i<=4;i++){
    const v = max*i/4, y = yOf(v);
    const kwh = v/1000;
    grid += `<line x1="${padL}" y1="${y}" x2="${w-padR}" y2="${y}" stroke="#eceff4" ${i?'stroke-dasharray="3,4"':''}/>`
         +  `<text x="${padL-10}" y="${y+4}" text-anchor="end" font-size="11" fill="#667085">${kwh>=10?kwh.toFixed(0):kwh.toFixed(1)}</text>`;
  }
  grid += `<text x="14" y="${padT+innerH/2}" font-size="11" fill="#667085" transform="rotate(-90 14 ${padT+innerH/2})" text-anchor="middle">kWh delivered</text>`;
  const step = Math.max(1, Math.ceil(buckets.length/8));
  buckets.forEach((b,i)=>{
    const x = padL + i*bw;
    const bh = (b.energy_wh/max)*innerH;
    const dev = b.deviation_pct;
    const color = dev==null ? '#d4d4d8' : (dev>15 ? '#f59a1f' : dev<-15 ? '#4f5bd9' : '#1fb56a');
    const devTxt = dev==null ? 'no baseline yet' : (dev>0?'+':'')+dev+'% vs baseline';
    bars += `<rect x="${x+1}" y="${yOf(b.energy_wh)}" width="${Math.max(1,bw-2)}" height="${bh}" fill="${color}" rx="3">`
          + `<title>${esc(b.label)}: ${(b.energy_wh/1000).toFixed(2)} kWh (${devTxt})</title></rect>`;
    if (b.seasonal_baseline_wh!=null){
      line += (line?'L':'M') + (x+bw/2) + ',' + yOf(b.seasonal_baseline_wh) + ' ';
    }
    if ((i % step === 0 && buckets.length-1-i >= step/2) || i === buckets.length-1){
      xl += `<text x="${x+bw/2}" y="${h-padB+18}" text-anchor="middle" font-size="10.5" fill="#667085">${esc(String(b.label).slice(0,12))}</text>`;
    }
  });
  const lg = (c,t)=>`<span style="display:inline-flex;align-items:center;gap:6px;margin-right:16px"><i style="width:10px;height:10px;border-radius:3px;background:${c};display:inline-block"></i>${t}</span>`;
  document.getElementById('chart').innerHTML =
    `<svg viewBox="0 0 ${w} ${h}" style="width:100%;height:320px">
       ${grid}
       <line x1="${padL}" y1="${padT+innerH}" x2="${w-padR}" y2="${padT+innerH}" stroke="#cfd5de"/>
       ${bars}
       <path d="${line}" fill="none" stroke="#111" stroke-width="2" stroke-dasharray="4,3"/>
       ${xl}
     </svg>
     <div class="chartlegend">
       ${lg('#1fb56a','Within &plusmn;15% of baseline')}${lg('#f59a1f','More than 15% above baseline')}${lg('#4f5bd9','More than 15% below baseline')}
       <span style="display:inline-flex;align-items:center;gap:6px"><i style="width:18px;border-top:2px dashed #111;display:inline-block"></i>Seasonal baseline (expected value for this recurring time slot)</span>
     </div>`;
}
function renderTable(buckets){
  const rows = [...buckets].reverse().slice(0,20).map(b=>{
    const devClass = b.deviation_pct==null?'':(b.deviation_pct>0?'dev-up':'dev-down');
    const dev = b.deviation_pct==null ? '—' : (b.deviation_pct>0?'+':'')+b.deviation_pct+'%';
    return `<tr><td>${esc(b.label)}</td><td>${(b.energy_wh/1000).toFixed(2)} kWh</td>
      <td>${b.seasonal_baseline_wh==null?'—':(b.seasonal_baseline_wh/1000).toFixed(2)+' kWh'}</td>
      <td class="${devClass}">${dev}</td><td>${b.sessions}</td><td>${b.anomalies}</td></tr>`;
  }).join('');
  document.getElementById('statsTable').innerHTML =
    `<tr><th>Period</th><th>Actual</th><th>Seasonal baseline</th><th>Deviation</th>
     <th>Sessions</th><th>Anomalies</th></tr>${rows}`;
}

// ---- Detail modal (click a charge point or partner card) ----
function showDetail(kind, id){
  if (!LAST_DATA) return;
  const item = kind==='station' ? LAST_DATA.charge_points[id] : LAST_DATA.partners[id];
  if (!item) return;
  const own = LAST_DATA.anomalies.filter(a=>a.cp_id === (kind==='partner' ? `partner:${id}` : id));
  let rows = '';
  if (kind === 'station'){
    rows = `
      <div class="drow"><span>Status</span><b>${esc(item.status)}</b></div>
      <div class="drow"><span>Connector</span><b>${(item.status||'').toLowerCase()==='online' ? esc(item.connector_status||'—') : '—'}</b></div>
      <div class="drow"><span>Source</span><b>${item.source==='api'?'Log Forwarding':'Direct OCPP'}</b></div>
      <div class="drow"><span>Vendor / Model</span><b>${esc(item.vendor||'—')} ${esc(item.model||'')}</b></div>
      <div class="drow"><span>Last seen</span><b>${item.last_seen ? esc(fmtTs(item.last_seen)) : '—'}</b></div>
      <div class="drow"><span>Boot count</span><b>${item.boot_count||0}</b></div>
      <div class="drow"><span>Rapid cycles</span><b>${item.rapid_cycles||0}</b></div>
      ${item.transaction ? `<div class="drow"><span>Active txn</span><b>#${item.transaction.id} &middot; ${((item.transaction.last_energy_wh-item.transaction.meter_start)/1000).toFixed(2)} kWh</b></div>` : ''}`;
  } else {
    rows = `
      <div class="drow"><span>Status</span><b>${esc(item.status)}</b></div>
      <div class="drow"><span>Last seen</span><b>${esc(item.last_seen||'—')}</b></div>
      <div class="drow"><span>Sessions</span><b>${item.session_count||0}</b></div>
      <div class="drow"><span>CDRs</span><b>${item.cdr_count||0}</b></div>`;
  }
  const anomalyRows = own.length ? own.slice().reverse().map(a=>
    `<div class="a ${a.severity}" style="margin-top:6px"><b>${esc(a.type)}</b> &middot; ${esc(a.message)}
     <div class="meta">${esc(fmtTs(a.ts))} &middot; <span class="sev ${esc(a.severity)}">${esc(a.severity)}</span></div></div>`).join('')
    : '<div class="empty">No anomalies for this ' + (kind==='station'?'station':'partner') + '.</div>';
  document.getElementById('modalBody').innerHTML = `
    <div class="dtitle">${esc(id)} <span class="stat ${kind==='partner'?'src-api':''}">${kind==='partner'?'OCPI partner':'Charge point'}</span></div>
    <div class="drows">${rows}</div>
    <h2 style="margin-top:18px">Anomalies for this ${kind==='station'?'charger':'partner'}</h2>
    ${anomalyRows}`;
  document.getElementById('modalOverlay').classList.add('open');
}
function closeDetail(){ document.getElementById('modalOverlay').classList.remove('open'); }

// ---- Command palette (Ctrl/Cmd+K): quick jump to a company, charge point,
// or roaming partner without hunting through tabs. ----
let CMDK_ITEMS = [], CMDK_SEL = 0;
document.addEventListener('keydown', e=>{
  if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k'){
    e.preventDefault(); openCmdk();
  } else if (e.key === 'Escape'){
    closeCmdk();
  }
});
function openCmdk(){
  document.getElementById('cmdkOverlay').classList.add('open');
  const inp = document.getElementById('cmdkInput');
  inp.value = '';
  cmdkFilter();
  setTimeout(()=>inp.focus(), 10);
}
function closeCmdk(){ document.getElementById('cmdkOverlay').classList.remove('open'); }
function cmdkFilter(){
  const q = document.getElementById('cmdkInput').value.trim().toLowerCase();
  const items = [{label:'Full fleet overview', kind:'company', target:null}];
  ((LAST_DATA && LAST_DATA.integrations) || []).forEach(i=>
    items.push({label:i.name, kind:'integration', target:i.name}));
  if (LAST_DATA){
    Object.keys(LAST_DATA.charge_points||{}).forEach(id=>
      items.push({label:id, kind:'charge point', target:id, detail:'station'}));
    Object.keys(LAST_DATA.partners||{}).forEach(id=>
      items.push({label:id, kind:'partner', target:id, detail:'partner'}));
  }
  CMDK_ITEMS = q ? items.filter(it=>it.label.toLowerCase().includes(q)) : items;
  CMDK_SEL = 0;
  renderCmdk();
}
function renderCmdk(){
  document.getElementById('cmdkResults').innerHTML = CMDK_ITEMS.slice(0,30).map((it,i)=>
    `<div class="cmdk-item ${i===CMDK_SEL?'sel':''}" onmousedown="cmdkGo(${i})">
      <span>${esc(it.label)}</span><span style="color:#5b6472;font-size:11px">${esc(it.kind)}</span>
    </div>`).join('') || '<div class="cmdk-item" style="color:#5b6472;cursor:default">No matches</div>';
}
function cmdkKey(e){
  if (e.key === 'ArrowDown'){ e.preventDefault(); CMDK_SEL = Math.min(CMDK_ITEMS.length-1, CMDK_SEL+1); renderCmdk(); }
  else if (e.key === 'ArrowUp'){ e.preventDefault(); CMDK_SEL = Math.max(0, CMDK_SEL-1); renderCmdk(); }
  else if (e.key === 'Enter'){ e.preventDefault(); cmdkGo(CMDK_SEL); }
}
function cmdkGo(i){
  const it = CMDK_ITEMS[i];
  if (!it) return;
  closeCmdk();
  if (it.kind === 'company') enterCompany(null);
  else if (it.kind === 'integration') enterCompany(it.target);
  else if (it.detail){
    enterCompany(CURRENT_COMPANY); // stay in current scope, just switch to Live + open the detail
    showTab('live');
    setTimeout(()=>showDetail(it.detail, it.target), 50);
  }
}
</script>
</div><!-- /#dashboardApp -->
<script type="module" src="/static/stage3d.js"></script>
<div id="modalOverlay" class="modal-overlay" onclick="if(event.target===this)closeDetail()">
  <div class="modal">
    <button class="modal-close" onclick="closeDetail()">&times;</button>
    <div id="modalBody"></div>
  </div>
</div>
<div id="cmdkOverlay" class="cmdk-overlay" onclick="if(event.target===this)closeCmdk()">
  <div class="cmdk-box">
    <input id="cmdkInput" class="cmdk-input" autocomplete="off"
      placeholder="Jump to a company, charge point, or partner..."
      oninput="cmdkFilter()" onkeydown="cmdkKey(event)">
    <div id="cmdkResults" class="cmdk-results"></div>
    <div class="cmdk-hint">&uarr;&darr; to navigate &middot; Enter to open &middot; Esc to close
      &middot; Ctrl/Cmd+K to reopen</div>
  </div>
</div>
</body></html>"""


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json"):
        data = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _send_static(self, rel):
        """Serve a file from ./static (fonts, three.js, stage3d.js). Read-only,
        confined to that folder; anything else is a 404."""
        import re as _re
        if not _re.fullmatch(r"[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)?", rel) or ".." in rel:
            return self._send(404, '{"error": "not found"}')
        base = os.path.realpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "static"))
        full = os.path.realpath(os.path.join(base, rel))
        if not full.startswith(base + os.sep) or not os.path.isfile(full):
            return self._send(404, '{"error": "not found"}')
        ctype = {".js": "text/javascript; charset=utf-8", ".woff2": "font/woff2",
                 ".txt": "text/plain; charset=utf-8"}.get(os.path.splitext(full)[1].lower())
        if ctype is None:
            return self._send(404, '{"error": "not found"}')
        with open(full, "rb") as fh:
            data = fh.read()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "public, max-age=3600")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            self._send(200, DASHBOARD_HTML, "text/html; charset=utf-8")
        elif self.path.startswith("/static/"):
            self._send_static(self.path[len("/static/"):].split("?", 1)[0])
        elif self.path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
        elif self.path == "/api/status":
            with LOCK:
                anomalies_list = []
                for a in ANOMALIES:
                    ad = dict(a)
                    ad["triage"] = ALERT_STATE.get(a["id"], "open")
                    anomalies_list.append(ad)
                snapshot = {"charge_points": {k: dict(v) for k, v in STATIONS.items()},
                            "anomalies": anomalies_list,
                            "partners": {k: dict(v) for k, v in OCPI_PARTNERS.items()},
                            "mode": MODE, "single_cp_id": SINGLE_CP_ID}
            with RAW_LOCK:
                snapshot["raw_events"] = list(RAW_EVENTS)
            with _events_lock:
                snapshot["events"] = list(EVENTS.values())
            with INTEGRATIONS_LOCK:
                snapshot["integrations"] = list(INTEGRATIONS.values())
            for cp in snapshot["charge_points"].values():
                cp.pop("boot_times", None)
                cp.pop("fault_times", None)
            for p in snapshot["partners"].values():
                p.pop("last_session_start", None)
            health, crit, warn = compute_fleet_health()
            with _exec_lock:
                impact, flagged_wh = FINANCIAL_IMPACT_EUR, ENERGY_FLAGGED_WH
            with HISTORY_LOCK:
                total_kwh = sum(v for _, v in HISTORY) / 1000
                total_sessions = len(HISTORY)
            snapshot["summary"] = {
                "health_score": health, "critical_count": crit, "warning_count": warn,
                "financial_impact_eur": round(impact, 2),
                "energy_flagged_kwh": round(flagged_wh / 1000, 2),
                "total_energy_kwh": round(total_kwh, 1), "total_sessions": total_sessions,
                "active_stations": sum(1 for s in snapshot["charge_points"].values()
                                       if s["status"] == "Online"),
                "active_partners": sum(1 for p in snapshot["partners"].values()
                                       if p["status"] == "Online"),
            }
            self._send(200, json.dumps(snapshot))
        elif self.path.startswith("/api/stats"):
            from urllib.parse import urlparse, parse_qs
            qs = parse_qs(urlparse(self.path).query)
            interval = qs.get("interval", ["hourly"])[0]
            if interval not in ALL_INTERVALS:
                self._send(400, json.dumps({"error": f"interval must be one of {ALL_INTERVALS}"}))
                return
            self._send(200, json.dumps({"interval": interval, "buckets": build_stats_series(interval)}))
        else:
            self._send(404, json.dumps({"error": "not found"}))

    def do_POST(self):
        if self.path == "/api/ingest":
            self._do_ocpp_ingest()
        elif self.path == "/api/ocpi/ingest":
            self._do_ocpi_ingest()
        elif self.path == "/api/single-cp-id":
            self._do_set_single_cp_id()
        elif self.path == "/api/mode":
            self._do_set_mode()
        elif self.path == "/api/integrations":
            self._do_add_integration()
        elif re.match(r"^/api/alerts/\d+/insignificant$", self.path):
            self._do_alert_insignificant(int(self.path.split("/")[3]))
        elif re.match(r"^/api/alerts/\d+/escalate$", self.path):
            self._do_alert_escalate(int(self.path.split("/")[3]))
        elif re.match(r"^/api/events/\d+/status$", self.path):
            self._do_event_status(int(self.path.split("/")[3]))
        elif re.match(r"^/api/events/\d+/nis2$", self.path):
            self._do_event_nis2(int(self.path.split("/")[3]))
        else:
            self._send(404, json.dumps({"error": "not found"}))

    # ---- shared admin-auth + body helpers for the write endpoints below ----
    def _admin_authorized(self):
        """Same bearer-token check used for /api/mode: requires one of the
        configured auth tokens when auth is configured at all (it always is,
        unless the server was started with --no-auth)."""
        if AUTH["shared"] is None and AUTH["tokens"] is None:
            return True
        auth_header = self.headers.get("Authorization", "")
        token = auth_header[7:] if auth_header.lower().startswith("bearer ") else None
        if not token:
            return False
        if AUTH["shared"] and hmac.compare_digest(token, AUTH["shared"]):
            return True
        if AUTH["tokens"] and any(hmac.compare_digest(token, v) for v in AUTH["tokens"].values()):
            return True
        return False

    def _read_json_body(self):
        n = int(self.headers.get("Content-Length", 0))
        try:
            return json.loads(self.rfile.read(n).decode("utf-8")) if n else {}
        except json.JSONDecodeError:
            return None

    # ---- Integrations registry ----
    def _do_add_integration(self):
        if not self._admin_authorized():
            self._send(401, json.dumps({"error": "unauthorized"})); return
        body = self._read_json_body()
        if body is None:
            self._send(400, json.dumps({"error": "invalid JSON body"})); return
        name = body.get("name")
        category = body.get("category")
        endpoint_url = body.get("endpoint_url")
        auth_token = body.get("auth_token")
        cp_match = body.get("cp_match")
        if not name or not isinstance(name, str) or len(name) > 100:
            self._send(400, json.dumps({"error": "name (string) is required"})); return
        if category not in INTEGRATION_CATEGORIES:
            self._send(400, json.dumps({"error": f"category must be one of {INTEGRATION_CATEGORIES}"})); return
        if not endpoint_url or not isinstance(endpoint_url, str) or len(endpoint_url) > 300:
            self._send(400, json.dumps({"error": "endpoint_url (string) is required"})); return
        if auth_token is not None and (not isinstance(auth_token, str) or len(auth_token) > 200):
            self._send(400, json.dumps({"error": "auth_token must be a string"})); return
        if cp_match is not None and (not isinstance(cp_match, str) or len(cp_match) > 300):
            self._send(400, json.dumps({"error": "cp_match must be a string"})); return
        iid, rec = _new_integration(name, category, endpoint_url, auth_token,
                                    self.client_address[0], cp_match)
        with INTEGRATIONS_LOCK:
            INTEGRATIONS[iid] = rec
        _save_integrations()
        add_anomaly("system", "integration_added", "warning",
                   f"New integration registered: '{name}' ({category}) -> {endpoint_url} "
                   f"by {self.client_address[0]}")
        self._send(200, json.dumps(rec))

    # ---- Alerts triage ----
    def _do_alert_insignificant(self, aid):
        if not self._admin_authorized():
            self._send(401, json.dumps({"error": "unauthorized"})); return
        with LOCK:
            if aid not in ALERT_STATE:
                self._send(404, json.dumps({"error": "alert not found"})); return
            if ALERT_STATE[aid] != "open":
                self._send(409, json.dumps({"error": f"alert #{aid} is already '{ALERT_STATE[aid]}'"})); return
            ALERT_STATE[aid] = "insignificant"
        _save_anomalies()
        self._send(200, json.dumps({"id": aid, "triage": "insignificant"}))

    def _do_alert_escalate(self, aid):
        if not self._admin_authorized():
            self._send(401, json.dumps({"error": "unauthorized"})); return
        body = self._read_json_body() or {}
        with LOCK:
            if aid not in ALERT_STATE:
                self._send(404, json.dumps({"error": "alert not found"})); return
            if ALERT_STATE[aid] != "open":
                self._send(409, json.dumps({"error": f"alert #{aid} is already '{ALERT_STATE[aid]}'"})); return
            src = next((a for a in ANOMALIES if a["id"] == aid), None)
        cp_id = (src or {}).get("cp_id") or body.get("cp_id") or "unknown"
        atype = (src or {}).get("type") or body.get("type") or "unknown"
        message = (src or {}).get("message") or body.get("message") or ""
        severity = (src or {}).get("severity") or body.get("severity") or "warning"
        eid, rec = _new_event(aid, cp_id, atype, message, severity, self.client_address[0])
        with _events_lock:
            EVENTS[eid] = rec
        _save_events()
        with LOCK:
            ALERT_STATE[aid] = "escalated"
        add_anomaly("system", "event_created", "warning",
                   f"Alert #{aid} escalated to Event #{eid} ({cp_id}: {message}) "
                   f"by {self.client_address[0]}")
        self._send(200, json.dumps(rec))

    # ---- Events lifecycle + NIS2 ----
    def _do_event_status(self, eid):
        if not self._admin_authorized():
            self._send(401, json.dumps({"error": "unauthorized"})); return
        body = self._read_json_body()
        if body is None:
            self._send(400, json.dumps({"error": "invalid JSON body"})); return
        status = body.get("status")
        if status not in EVENT_STATUSES:
            self._send(400, json.dumps({"error": f"status must be one of {EVENT_STATUSES}"})); return
        with _events_lock:
            if eid not in EVENTS:
                self._send(404, json.dumps({"error": "event not found"})); return
            EVENTS[eid]["status"] = status
            EVENTS[eid]["status_changed_at"] = now_iso()
            rec = dict(EVENTS[eid])
        _save_events()
        self._send(200, json.dumps(rec))

    def _do_event_nis2(self, eid):
        if not self._admin_authorized():
            self._send(401, json.dumps({"error": "unauthorized"})); return
        with _events_lock:
            if eid not in EVENTS:
                self._send(404, json.dumps({"error": "event not found"})); return
            ev = dict(EVENTS[eid])
        doc = generate_nis2_document(ev)
        with _events_lock:
            EVENTS[eid]["nis2_document"] = doc
            EVENTS[eid]["nis2_generated_at"] = now_iso()
        _save_events()
        self._send(200, json.dumps({"id": eid, "nis2_document": doc}))

    def _do_set_mode(self):
        """Switch cpo/roaming/single at runtime: opens/closes the WS server
        and the API doors to match, so this genuinely changes which network
        surface is open - not just a label. Requires the configured auth
        token, and every change is logged as an anomaly for an audit trail,
        since this is a security-relevant action."""
        if not self._admin_authorized():
            self._send(401, json.dumps({"error": "unauthorized"}))
            return
        n = int(self.headers.get("Content-Length", 0))
        try:
            body = json.loads(self.rfile.read(n).decode("utf-8")) if n else {}
        except json.JSONDecodeError:
            self._send(400, json.dumps({"error": "invalid JSON body"}))
            return
        new_mode = body.get("mode")
        if new_mode not in ("cpo", "roaming", "single"):
            self._send(400, json.dumps({"error": "mode must be cpo, roaming, or single"}))
            return
        new_single_id = body.get("single_cp_id")
        if new_mode == "single" and not new_single_id:
            self._send(400, json.dumps({"error": "single_cp_id is required for --mode single"}))
            return
        with _mode_lock:
            old_mode = MODE
            apply_mode(new_mode, new_single_id)
        add_anomaly("system", "mode_changed", "warning",
                   f"Monitoring mode switched from '{old_mode}' to '{new_mode}'"
                   + (f" (scoped to '{new_single_id}')" if new_mode == "single" else "")
                   + f" via the dashboard by {self.client_address[0]}")
        self._send(200, json.dumps({"mode": MODE, "single_cp_id": SINGLE_CP_ID}))

    def _do_set_single_cp_id(self):
        """Change which one charger --mode single accepts, without a
        restart. Does not touch which network ports are open - that stays
        fixed at startup by design. Requires a valid admin token, same as
        every other admin action (add integration, escalate an alert, ...) -
        previously this endpoint only accepted the token mapped to the
        *current* SINGLE_CP_ID in per-station-token mode, which meant an
        otherwise-valid admin token for a different charge point was
        rejected here; that inconsistency is fixed by using the same check
        as everywhere else."""
        global SINGLE_CP_ID
        if MODE != "single":
            self._send(403, json.dumps({"error": "only available in --mode single"}))
            return
        if not self._admin_authorized():
            self._send(401, json.dumps({"error": "unauthorized"}))
            return
        n = int(self.headers.get("Content-Length", 0))
        try:
            body = json.loads(self.rfile.read(n).decode("utf-8")) if n else {}
        except json.JSONDecodeError:
            self._send(400, json.dumps({"error": "invalid JSON body"}))
            return
        new_id = body.get("cp_id")
        if not new_id or not isinstance(new_id, str) or len(new_id) > 100:
            self._send(400, json.dumps({"error": "cp_id (string) is required"}))
            return
        old_id = SINGLE_CP_ID
        SINGLE_CP_ID = new_id
        add_anomaly(new_id, "single_target_changed", "warning",
                   f"Monitor retargeted from '{old_id}' to '{new_id}' via the dashboard "
                   f"(--mode single) by {self.client_address[0]}")
        self._send(200, json.dumps({"single_cp_id": SINGLE_CP_ID}))

    def _do_ocpp_ingest(self):
        if MODE == "roaming":
            self._send(403, json.dumps({"error": "OCPP ingestion is disabled in "
                                                  "--mode roaming (use /api/ocpi/ingest)"}))
            return
        if not API_INGEST_ENABLED:
            self._send(403, json.dumps({"error": "log forwarding is disabled on this server "
                                                  "(--disable-api-ingest)"}))
            return

        ip = self.client_address[0]
        if not api_rate_limit_check(ip):
            self._send(429, json.dumps({"error": "rate limited - too many requests"}))
            return

        n = int(self.headers.get("Content-Length", 0))
        try:
            body = json.loads(self.rfile.read(n).decode("utf-8")) if n else {}
        except json.JSONDecodeError:
            self._send(400, json.dumps({"error": "invalid JSON body"}))
            return

        cp_id = body.get("cp_id")
        if not cp_id or not isinstance(cp_id, str) or len(cp_id) > 100:
            self._send(400, json.dumps({"error": "cp_id (string) is required"}))
            return
        if MODE == "single" and cp_id != SINGLE_CP_ID:
            add_anomaly(cp_id, "unexpected_device", "critical",
                       f"Rejected /api/ingest from '{cp_id}' - this monitor is scoped to "
                       f"a single charger ('{SINGLE_CP_ID}') via --mode single")
            self._send(403, json.dumps({"error": f"this monitor only accepts '{SINGLE_CP_ID}'"}))
            return
        with LOCK:
            st = STATIONS.setdefault(cp_id, _new_station(cp_id, source="api"))
            st["source"] = "api"  # Log Forwarding (from an external platform)

        auth_header = self.headers.get("Authorization", "")
        token = auth_header[7:] if auth_header.lower().startswith("bearer ") else None
        if AUTH["tokens"] is not None or AUTH["shared"] is not None:
            expected = AUTH["tokens"].get(cp_id) if AUTH["tokens"] is not None else AUTH["shared"]
            if not expected or not token or not hmac.compare_digest(token, expected):
                if record_auth_failure(ip):
                    add_anomaly("unknown", "rate_limited", "critical",
                               f"{ip} temporarily blocked after repeated API authentication "
                               f"failures ({BLOCK_SECONDS}s)")
                add_anomaly(cp_id, "auth_failed", "critical",
                           f"Rejected /api/ingest request from {ip} for '{cp_id}' "
                           "- invalid or missing bearer token")
                self._send(401, json.dumps({"error": "unauthorized"}))
                return

        # Accept either one event {"action":..,"payload":..} or a batch
        # {"events":[{"action":..,"payload":..}, ...]} in the same POST -
        # this is the "forward whatever comes in the log" ingestion path,
        # an alternative to a live WebSocket OCPP connection: point a log
        # shipper, a tunnel (e.g. ngrok) receiving a real backend's traffic,
        # or a one-off script at this endpoint instead of speaking OCPP-J.
        events = body.get("events")
        if events is None:
            events = [{"action": body.get("action"), "payload": body.get("payload") or {}}]
        if not isinstance(events, list) or not events:
            self._send(400, json.dumps({"error": "events must be a non-empty list"}))
            return

        results = []
        for ev in events:
            action = ev.get("action") if isinstance(ev, dict) else None
            payload = ev.get("payload") if isinstance(ev, dict) else None
            if not isinstance(payload, dict):
                payload = {}
            err = validate_message(action, payload)
            if err:
                add_anomaly(cp_id, "protocol_violation", "warning", f"[/api/ingest] Rejected {action}: {err}")
                results.append({"action": action, "accepted": False, "error": err})
                continue
            try:
                result = handle_message(cp_id, action, payload)
                results.append({"action": action, "accepted": True, "result": result})
            except Exception as ex:
                results.append({"action": action, "accepted": False, "error": str(ex)})

        self._send(200, json.dumps({"cp_id": cp_id, "results": results}))

    def _do_ocpi_ingest(self):
        if MODE != "roaming":
            self._send(403, json.dumps({"error": "OCPI ingestion is only available in "
                                                  "--mode roaming"}))
            return

        ip = self.client_address[0]
        if not api_rate_limit_check(ip):
            self._send(429, json.dumps({"error": "rate limited - too many requests"}))
            return

        n = int(self.headers.get("Content-Length", 0))
        try:
            body = json.loads(self.rfile.read(n).decode("utf-8")) if n else {}
        except json.JSONDecodeError:
            self._send(400, json.dumps({"error": "invalid JSON body"}))
            return

        partner_id = body.get("partner_id")
        if not partner_id or not isinstance(partner_id, str) or len(partner_id) > 100:
            self._send(400, json.dumps({"error": "partner_id (string) is required"}))
            return

        auth_header = self.headers.get("Authorization", "")
        token = auth_header[7:] if auth_header.lower().startswith("bearer ") else None
        if AUTH["tokens"] is not None or AUTH["shared"] is not None:
            expected = AUTH["tokens"].get(partner_id) if AUTH["tokens"] is not None else AUTH["shared"]
            if not expected or not token or not hmac.compare_digest(token, expected):
                if record_auth_failure(ip):
                    add_anomaly("unknown", "rate_limited", "critical",
                               f"{ip} temporarily blocked after repeated OCPI authentication "
                               f"failures ({BLOCK_SECONDS}s)")
                add_anomaly(f"partner:{partner_id}", "auth_failed", "critical",
                           f"Rejected /api/ocpi/ingest request from {ip} for partner "
                           f"'{partner_id}' - invalid or missing bearer token")
                self._send(401, json.dumps({"error": "unauthorized"}))
                return

        events = body.get("events")
        if events is None:
            events = [{"module": body.get("module"), "data": body.get("data") or {}}]
        if not isinstance(events, list) or not events:
            self._send(400, json.dumps({"error": "events must be a non-empty list"}))
            return

        results = []
        for ev in events:
            module = ev.get("module") if isinstance(ev, dict) else None
            data = ev.get("data") if isinstance(ev, dict) else None
            if not isinstance(data, dict):
                data = {}
            err = validate_ocpi_message(module, data)
            if err:
                add_anomaly(f"partner:{partner_id}", "protocol_violation", "warning",
                           f"[/api/ocpi/ingest] Rejected {module}: {err}")
                results.append({"module": module, "accepted": False, "error": err})
                continue
            try:
                result = handle_ocpi_message(partner_id, module, data)
                results.append({"module": module, "accepted": True, "result": result})
            except Exception as ex:
                results.append({"module": module, "accepted": False, "error": str(ex)})

        self._send(200, json.dumps({"partner_id": partner_id, "results": results}))


class TLSThreadingTCPServer(socketserver.ThreadingTCPServer):
    """A ThreadingTCPServer that wraps each accepted connection in TLS."""
    allow_reuse_address = True

    def __init__(self, addr, handler, certfile, keyfile):
        super().__init__(addr, handler)
        self.ssl_context = ws.make_server_ssl_context(certfile, keyfile)

    def get_request(self):
        newsocket, addr = self.socket.accept()
        conn = self.ssl_context.wrap_socket(newsocket, server_side=True)
        return conn, addr


def gen_self_signed_cert(certfile="cert.pem", keyfile="key.pem"):
    """Generate a local self-signed cert+key via the system's openssl, for
    local wss:// testing. Not a substitute for a CA-issued certificate."""
    cmd = ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
           "-keyout", keyfile, "-out", certfile, "-days", "365",
           "-subj", "/CN=localhost"]
    try:
        subprocess.run(cmd, check=True, capture_output=True)
    except FileNotFoundError:
        sys.exit("openssl not found - install it, or supply your own --cert/--key.")
    except subprocess.CalledProcessError as ex:
        sys.exit(f"openssl failed: {ex.stderr.decode(errors='replace')}")
    print(f"Generated {certfile} and {keyfile} (self-signed, 365 days, CN=localhost).")
    print(f"Start the server with: --tls --cert {certfile} --key {keyfile}")


def main():
    global WEBHOOK_URL
    ap = argparse.ArgumentParser(description="Live OCPP monitoring pipeline")
    ap.add_argument("--ws-host", default="0.0.0.0")
    ap.add_argument("--ws-port", type=int, default=9000)
    ap.add_argument("--http-host", default="127.0.0.1")
    ap.add_argument("--http-port", type=int, default=8090)
    ap.add_argument("--auth-token", default=os.environ.get("OCPP_AUTH_TOKEN"),
                    help="shared secret every station authenticates with (username=its CP_ID). "
                         "Falls back to the OCPP_AUTH_TOKEN env var - prefer that in production "
                         "so the secret doesn't appear in `ps` output.")
    ap.add_argument("--auth-file", default=os.environ.get("OCPP_AUTH_FILE"),
                    help="JSON file mapping cp_id -> per-station token, e.g. "
                         '{"CP-001": "s3cret1"} - takes priority over --auth-token. '
                         "Falls back to the OCPP_AUTH_FILE env var.")
    ap.add_argument("--no-auth", action="store_true",
                    help="explicitly disable authentication (local demo only)")
    ap.add_argument("--tls", action="store_true", help="serve the OCPP endpoint over wss://")
    ap.add_argument("--cert", default="cert.pem")
    ap.add_argument("--key", default="key.pem")
    ap.add_argument("--gen-cert", action="store_true",
                    help="generate a local self-signed cert+key and exit")
    ap.add_argument("--webhook-url", default=os.environ.get("OCPP_WEBHOOK_URL"),
                    help="POST every anomaly here as JSON in real time - the integration "
                         "point for forwarding detections into another platform/service. "
                         "Falls back to the OCPP_WEBHOOK_URL env var.")
    ap.add_argument("--backfill-days", type=int, default=60,
                    help="synthetic historical sessions to generate at startup, giving the "
                         "Statistics tab real daily/weekly seasonality to show immediately "
                         "(default 60; use 0 to disable, or increase e.g. to 800 for "
                         "multi-year weekly/monthly seasonality to become meaningful)")
    ap.add_argument("--stats-check-interval", type=int, default=300,
                    help="how often (seconds) to check completed periods for seasonal "
                         "deviation alerts (default 300; lower this for quick testing, "
                         "e.g. --stats-check-interval 15)")
    ap.add_argument("--disable-websocket", action="store_true",
                    help="do not open the Direct OCPP WebSocket endpoint at all - use this "
                         "if every source will forward data via /api/ingest instead, to "
                         "close that door entirely rather than just leaving it unused")
    ap.add_argument("--disable-api-ingest", action="store_true",
                    help="do not accept POST /api/ingest - use this if every source is a "
                         "real WebSocket-speaking charge point, to close the Log Forwarding "
                         "door entirely rather than just leaving it unused")
    ap.add_argument("--mode", choices=["cpo", "roaming", "single"], default="cpo",
                    help="cpo (default) = monitor a fleet over OCPP (WebSocket + "
                         "/api/ingest, any cp_id). roaming = monitor via OCPI instead - "
                         "OCPP is fully closed, only POST /api/ocpi/ingest is open, "
                         "scoped by roaming partner. single = monitor exactly one "
                         "charger over OCPP (needs --single-cp-id); any other device "
                         "is rejected and logged.")
    ap.add_argument("--single-cp-id", default=None,
                    help="the one charge point ID this monitor accepts, required with "
                         "--mode single")
    ap.add_argument("--price-per-kwh", type=float, default=0.35,
                    help="EUR/kWh used to estimate the financial impact of flagged energy "
                         "discrepancies, shown in the Executive Summary (default 0.35)")
    ap.add_argument("--db", default=os.environ.get("OCPP_DB_PATH", "ocpp_monitor.db"),
                    help="SQLite file that persists integrations, alerts and events across "
                         "restarts (default: ocpp_monitor.db in the working directory). "
                         "Ignored when --supabase-url/--supabase-key are set. Falls back to "
                         "the OCPP_DB_PATH env var.")
    ap.add_argument("--supabase-url", default=os.environ.get("SUPABASE_URL"),
                    help="Supabase project URL (https://xxxx.supabase.co) - when given together "
                         "with --supabase-key, persistence uses Supabase/Postgres instead of "
                         "the local SQLite file. Falls back to the SUPABASE_URL env var. "
                         "Requires a 'kv' table - see the error message at startup for the "
                         "one-time SQL to create it.")
    ap.add_argument("--supabase-key", default=os.environ.get("SUPABASE_KEY"),
                    help="Supabase service_role/secret key (Settings -> API in the Supabase "
                         "dashboard - the privileged 'secret'/service_role key, never the "
                         "public/anon/publishable one). Prefer the SUPABASE_KEY env var over "
                         "this flag so it doesn't end up in shell history.")
    ap.add_argument("--no-persist", action="store_true",
                    help="do not read or write any persistence backend - integrations/alerts/"
                         "events live only in memory and are lost on restart (local demo only).")
    a = ap.parse_args()

    if a.gen_cert:
        gen_self_signed_cert(a.cert, a.key)
        return

    if a.mode == "single" and not a.single_cp_id:
        sys.exit("--mode single requires --single-cp-id <CP_ID>")

    global MODE, SINGLE_CP_ID, PRICE_PER_KWH
    MODE = a.mode
    SINGLE_CP_ID = a.single_cp_id
    PRICE_PER_KWH = a.price_per_kwh

    if a.disable_websocket and a.disable_api_ingest and MODE != "roaming":
        sys.exit("Refusing to start with both --disable-websocket and --disable-api-ingest - "
                 "at least one ingestion path must be open.")

    global API_INGEST_ENABLED
    API_INGEST_ENABLED = not a.disable_api_ingest and MODE != "roaming"

    if a.no_persist:
        print("Persistence: DISABLED (--no-persist) - integrations/alerts/events will be "
              "lost on restart. Do not use this for a customer-facing deployment.")
    elif bool(a.supabase_url) != bool(a.supabase_key):
        sys.exit("--supabase-url and --supabase-key (or SUPABASE_URL/SUPABASE_KEY) must be "
                 "given together.")
    else:
        _db_connect(a.db, a.supabase_url, a.supabase_key)
        load_persisted_state()
        if _SUPABASE is not None:
            print(f"Persistence: Supabase at {_SUPABASE['url']} "
                  f"({len(INTEGRATIONS)} integration(s), {len(ANOMALIES)} alert(s), "
                  f"{len(EVENTS)} event(s) restored)")
        else:
            print(f"Persistence: SQLite state file at {os.path.abspath(a.db)} "
                  f"({len(INTEGRATIONS)} integration(s), {len(ANOMALIES)} alert(s), "
                  f"{len(EVENTS)} event(s) restored)")

    if a.backfill_days > 0:
        backfill_history(a.backfill_days)

    print(f"Monitoring mode: {MODE}" + (f" (scoped to '{SINGLE_CP_ID}')" if MODE == "single" else ""))

    WEBHOOK_URL = a.webhook_url
    if WEBHOOK_URL:
        print(f"Webhook: forwarding every anomaly to {WEBHOOK_URL}")

    if a.auth_file:
        with open(a.auth_file, encoding="utf-8") as fh:
            AUTH["tokens"] = json.load(fh)
        print(f"Authentication: per-station tokens loaded from {a.auth_file} "
              f"({len(AUTH['tokens'])} stations)")
    elif a.auth_token:
        AUTH["shared"] = a.auth_token
        print("Authentication: shared token (every station must authenticate with it)")
    elif a.no_auth:
        print("Authentication: DISABLED (--no-auth) - do not use this outside a local demo.")
    else:
        sys.exit("Refusing to start without authentication.\n"
                 "Pass --auth-token <secret> (or OCPP_AUTH_TOKEN env var), "
                 "--auth-file <credentials.json> (or OCPP_AUTH_FILE env var), "
                 "or explicitly --no-auth for a local-only demo.")

    ws_srv = None
    if MODE == "roaming":
        print("Direct OCPP: DISABLED (--mode roaming) - only /api/ocpi/ingest accepts data.")
    elif a.disable_websocket:
        print("Direct OCPP: DISABLED (--disable-websocket) - only /api/ingest accepts data.")
    else:
        _ws_params.update(host=a.ws_host, port=a.ws_port, tls=a.tls, cert=a.cert, key=a.key)
        try:
            start_ws_server()
        except FileNotFoundError:
            sys.exit(f"Certificate/key not found ({a.cert} / {a.key}). "
                     f"Generate one with: python3 monitor_server.py --gen-cert")
        ws_srv = _ws["srv"]
        if not a.tls:
            print("TLS: DISABLED (plain ws://) - use --tls before connecting real equipment.")

    if MODE == "roaming":
        print("Log Forwarding (OCPP): DISABLED (--mode roaming) - use /api/ocpi/ingest.")
    elif a.disable_api_ingest:
        print("Log Forwarding: DISABLED (--disable-api-ingest) - only Direct OCPP accepts data.")

    http_srv = ThreadingHTTPServer((a.http_host, a.http_port), DashboardHandler)
    http_srv.daemon_threads = True

    stop_event = threading.Event()
    threading.Thread(target=sweep_loop, args=(stop_event,), daemon=True).start()
    threading.Thread(target=stats_alert_loop, args=(stop_event, a.stats_check_interval),
                     daemon=True).start()

    def _shutdown(signum=None, frame=None):
        # Called from the SIGTERM handler (docker stop / systemd). shutdown()
        # must NOT be called from the same thread that is blocked in
        # serve_forever() - a classic deadlock - so it runs in new threads;
        # the signal handler then returns control to serve_forever(), which
        # notices the shutdown flag and exits.
        print("\nShutting down...")
        stop_event.set()
        stop_ws_server()
        threading.Thread(target=http_srv.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)

    if ws_srv is not None:
        print(f"OCPP WebSocket endpoint: {_ws['scheme']}://<host>:{a.ws_port}/ocpp/<CP_ID>")
    if MODE == "roaming":
        print(f"OCPI ingestion endpoint: http://<host>:{a.http_port}/api/ocpi/ingest")
    print(f"Dashboard:               http://{a.http_host}:{a.http_port}/")
    print("Mode can also be switched live via POST /api/mode (see README).")
    print("Press Ctrl+C to stop.")
    try:
        http_srv.serve_forever()
    except KeyboardInterrupt:
        # http_srv's own loop has already exited at this point (that's how
        # KeyboardInterrupt unwinds it) - only the still-running ws_srv
        # thread needs stopping here.
        print("\nStopped.")
        stop_event.set()
        stop_ws_server()


if __name__ == "__main__":
    main()
