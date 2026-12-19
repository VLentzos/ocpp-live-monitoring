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
import argparse, hmac, json, os, secrets, signal, socketserver, subprocess, sys, threading, time
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import ws_common as ws

# --------------------------------------------------------------------------
# Webhook: forward every anomaly to another system in real time (the actual
# integration point for plugging this into a larger platform).
# --------------------------------------------------------------------------
WEBHOOK_URL = None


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
RATE_MAX_CONNECTS = 20      # per source IP per window
RATE_MAX_AUTH_FAILS = 5     # per source IP per window before a temporary block
BLOCK_SECONDS = 300

_rate_lock = threading.Lock()
_connect_times = defaultdict(list)
_auth_fail_times = defaultdict(list)
_blocked_until = {}


def _prune(times, now):
    return [t for t in times if now - t < RATE_WINDOW_S]


def rate_limit_check(ip):
    """Returns True if this connection attempt is allowed."""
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


def _new_station(cp_id):
    return {
        "cp_id": cp_id, "status": "Connecting", "vendor": None, "model": None,
        "last_seen": now_iso(), "boot_count": 0, "boot_times": [],
        "connector_status": "Unknown", "fault_times": [],
        "last_authorized_tag": None, "last_authorized_at": None,
        "transaction": None,   # active transaction dict, or None
        "last_stop_at": None, "rapid_cycles": 0,
    }


def add_anomaly(cp_id, kind, severity, message, **details):
    entry = {"ts": now_iso(), "cp_id": cp_id, "type": kind,
              "severity": severity, "message": message, "details": details}
    with LOCK:
        ANOMALIES.append(entry)
        if len(ANOMALIES) > MAX_ANOMALIES:
            del ANOMALIES[: len(ANOMALIES) - MAX_ANOMALIES]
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
def handle_message(cp_id, action, payload):
    """Update station state for one incoming OCPP CALL, run detectors, and
    return the CALLRESULT payload to send back."""
    with LOCK:
        st = STATIONS.setdefault(cp_id, _new_station(cp_id))
        st["last_seen"] = now_iso()
        st["status"] = "Online"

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
            add_anomaly(cp_id, "meter_regression", "critical",
                       f"Meter reading decreased by {abs(delta):.0f} Wh - possible "
                       "tamper or reset", energy_wh=wh, delta_wh=delta)
        if spike:
            add_anomaly(cp_id, "meter_spike", "critical",
                       f"Meter jumped {delta:.0f} Wh in one interval - implausible "
                       "charging rate", energy_wh=wh, delta_wh=delta)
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
            if txn is not None and meter_stop is not None:
                reported = meter_stop - txn["meter_start"]
                tracked = txn["last_energy_wh"] - txn["meter_start"]
                if tracked and abs(reported - tracked) > max(500, 0.1 * abs(tracked)):
                    mismatch = (reported, tracked)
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
        with LOCK:
            STATIONS.setdefault(cp_id, _new_station(cp_id))["status"] = "Online"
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
<title>OCPP Live Monitor</title>
<style>
 :root{--bg:#0f1720;--card:#182533;--ink:#e6edf3;--mut:#8fa3b8;--line:#243447;
       --ok:#2ea043;--warn:#d29922;--crit:#f85149;--off:#5b6b7c}
 *{box-sizing:border-box}
 body{margin:0;background:var(--bg);color:var(--ink);
      font:14px/1.5 system-ui,Segoe UI,Roboto,Arial}
 header{padding:16px 24px;border-bottom:1px solid var(--line);background:#0c131b;
        display:flex;align-items:baseline;gap:14px}
 header h1{font-size:17px;margin:0}
 header .sub{color:var(--mut);font-size:12px}
 main{max-width:1200px;margin:0 auto;padding:20px}
 h2{font-size:13px;color:var(--mut);text-transform:uppercase;letter-spacing:.06em;
    margin:22px 0 10px}
 .grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:12px}
 .cp{background:var(--card);border:1px solid var(--line);border-radius:10px;
     padding:12px 14px}
 .cp .id{font-weight:700;font-size:14px}
 .dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:6px}
 .dot.online{background:var(--ok)} .dot.offline{background:var(--off)}
 .dot.disconnected{background:var(--crit)} .dot.connecting{background:var(--warn)}
 .cp .row{display:flex;justify-content:space-between;color:var(--mut);
          font-size:12px;margin-top:4px}
 .feed{display:flex;flex-direction:column;gap:6px}
 .a{border-left:3px solid var(--warn);background:#0c131b;border-radius:6px;
    padding:8px 12px;font-size:13px}
 .a.critical{border-left-color:var(--crit)}
 .a .meta{color:var(--mut);font-size:11px;margin-top:2px}
 .empty{color:var(--mut);font-style:italic}
 .stat{display:inline-block;background:#0c131b;border:1px solid var(--line);
       border-radius:20px;padding:2px 10px;font-size:11px;margin-left:8px}
</style></head><body>
<header><h1>OCPP Live Monitor</h1>
 <span class="sub">charge points &rarr; central system &rarr; anomaly detection</span>
 <span id="counts" class="sub"></span></header>
<main>
 <h2>Charge points</h2>
 <div id="cps" class="grid"></div>
 <h2>Anomaly feed</h2>
 <div id="feed" class="feed"></div>
</main>
<script>
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));}
async function tick(){
  const r = await fetch('/api/status'); const d = await r.json();
  const cps = Object.values(d.charge_points).sort((a,b)=>a.cp_id.localeCompare(b.cp_id));
  document.getElementById('counts').textContent =
    `${cps.length} stations · ${d.anomalies.length} anomalies`;
  document.getElementById('cps').innerHTML = cps.map(c=>{
    const st=(c.status||'').toLowerCase();
    const txn = c.transaction ? `Txn #${c.transaction.id} · ${((c.transaction.last_energy_wh-c.transaction.meter_start)/1000).toFixed(2)} kWh` : 'idle';
    return `<div class="cp"><div class="id"><span class="dot ${st}"></span>${esc(c.cp_id)}</div>
      <div class="row"><span>${esc(c.status)}</span><span>${esc(c.connector_status||'')}</span></div>
      <div class="row"><span>${esc(txn)}</span></div>
      <div class="row"><span>${esc(c.vendor||'')} ${esc(c.model||'')}</span></div></div>`;
  }).join('') || '<div class="empty">No charge points connected yet.</div>';
  const anomalies = [...d.anomalies].reverse().slice(0,60);
  document.getElementById('feed').innerHTML = anomalies.map(a=>
    `<div class="a ${a.severity}"><b>${esc(a.cp_id)}</b> &middot; ${esc(a.message)}
     <span class="stat">${esc(a.type)}</span>
     <div class="meta">${esc(a.ts)} &middot; ${esc(a.severity)}</div></div>`
  ).join('') || '<div class="empty">No anomalies detected yet.</div>';
}
tick(); setInterval(tick, 1500);
</script></body></html>"""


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

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            self._send(200, DASHBOARD_HTML, "text/html; charset=utf-8")
        elif self.path == "/api/status":
            with LOCK:
                snapshot = {"charge_points": {k: dict(v) for k, v in STATIONS.items()},
                            "anomalies": list(ANOMALIES)}
            for cp in snapshot["charge_points"].values():
                cp.pop("boot_times", None)
                cp.pop("fault_times", None)
            self._send(200, json.dumps(snapshot))
        else:
            self._send(404, json.dumps({"error": "not found"}))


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
    a = ap.parse_args()

    if a.gen_cert:
        gen_self_signed_cert(a.cert, a.key)
        return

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

    if a.tls:
        try:
            ws_srv = TLSThreadingTCPServer((a.ws_host, a.ws_port), OcppHandler, a.cert, a.key)
        except FileNotFoundError:
            sys.exit(f"Certificate/key not found ({a.cert} / {a.key}). "
                     f"Generate one with: python3 monitor_server.py --gen-cert")
        scheme = "wss"
    else:
        ws_srv = socketserver.ThreadingTCPServer((a.ws_host, a.ws_port), OcppHandler)
        scheme = "ws"
        print("TLS: DISABLED (plain ws://) - use --tls before connecting real equipment.")
    ws_srv.daemon_threads = True

    http_srv = ThreadingHTTPServer((a.http_host, a.http_port), DashboardHandler)
    http_srv.daemon_threads = True

    stop_event = threading.Event()
    threading.Thread(target=sweep_loop, args=(stop_event,), daemon=True).start()
    threading.Thread(target=ws_srv.serve_forever, daemon=True).start()

    def _shutdown(signum=None, frame=None):
        # Called from the SIGTERM handler (docker stop / systemd). shutdown()
        # must NOT be called from the same thread that is blocked in
        # serve_forever() - a classic deadlock - so it runs in new threads;
        # the signal handler then returns control to serve_forever(), which
        # notices the shutdown flag and exits.
        print("\nShutting down...")
        stop_event.set()
        threading.Thread(target=ws_srv.shutdown, daemon=True).start()
        threading.Thread(target=http_srv.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)

    print(f"OCPP WebSocket endpoint: {scheme}://<host>:{a.ws_port}/ocpp/<CP_ID>")
    print(f"Dashboard:               http://{a.http_host}:{a.http_port}/")
    print("Press Ctrl+C to stop.")
    try:
        http_srv.serve_forever()
    except KeyboardInterrupt:
        # http_srv's own loop has already exited at this point (that's how
        # KeyboardInterrupt unwinds it) - only the still-running ws_srv
        # thread needs stopping here.
        print("\nStopped.")
        stop_event.set()
        ws_srv.shutdown()


if __name__ == "__main__":
    main()
